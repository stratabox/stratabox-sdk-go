package stratabox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type responseTelemetry struct {
	RetryCount          int
	PlacementRetries    int
	HasPlacementRetries bool
	AutoResumed         bool
	HasAutoResumed      bool
	AutoResumeMs        uint64
	HasAutoResumeMs     bool
}

type requestOptions struct {
	query           url.Values
	body            any
	opTimeout       time.Duration
	explicitTimeout bool
	addGrace        bool
	defaultEdgeID   string
	idempotentBody  bool
	telemetry       *responseTelemetry
}

type streamRequestOptions struct {
	query           url.Values
	contentType     string
	bodyFactory     func() (io.ReadCloser, int64, error)
	opTimeout       time.Duration
	explicitTimeout bool
	addGrace        bool
	defaultEdgeID   string
	maxRetries      int
}

func parseBoolHeader(raw string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "yes":
		return true, true
	case "false", "0", "no":
		return false, true
	default:
		return false, false
	}
}

func parseNonNegIntHeader(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}

func parseUint64Header(raw string) (uint64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func captureResponseTelemetry(retryCount int, headers http.Header) responseTelemetry {
	meta := responseTelemetry{
		RetryCount: retryCount,
	}
	if headers == nil {
		return meta
	}
	if v, ok := parseNonNegIntHeader(headers.Get(headerPlacementRetries)); ok {
		meta.PlacementRetries = v
		meta.HasPlacementRetries = true
	}
	if v, ok := parseBoolHeader(headers.Get(headerAutoResumed)); ok {
		meta.AutoResumed = v
		meta.HasAutoResumed = true
	}
	if v, ok := parseUint64Header(headers.Get(headerAutoResumeMs)); ok {
		meta.AutoResumeMs = v
		meta.HasAutoResumeMs = true
	}
	return meta
}

func applyResponseTelemetry(dst any, respBody []byte, meta responseTelemetry) {
	switch v := dst.(type) {
	case *ExecResult:
		if v == nil {
			return
		}
		if meta.HasAutoResumed || meta.HasAutoResumeMs {
			var probe struct {
				AutoResumed  *bool   `json:"auto_resumed"`
				AutoResumeMs *uint64 `json:"auto_resume_ms"`
			}
			if len(respBody) > 0 {
				_ = json.Unmarshal(respBody, &probe)
			}
			if probe.AutoResumed == nil && meta.HasAutoResumed {
				v.AutoResumed = meta.AutoResumed
			}
			if probe.AutoResumeMs == nil && meta.HasAutoResumeMs {
				v.AutoResumeMs = meta.AutoResumeMs
			}
		}
		v.RetryCount = meta.RetryCount
	case *SandboxInfo:
		if v == nil {
			return
		}
		v.RetryCount = meta.RetryCount
		if meta.HasPlacementRetries {
			v.PlacementRetries = meta.PlacementRetries
		}
	case *FnCallResult:
		if v == nil {
			return
		}
		v.RetryCount = meta.RetryCount
		if meta.HasPlacementRetries {
			v.PlacementRetries = meta.PlacementRetries
		}
	}
}

func (c *Client) effectiveAttemptTimeout(opTimeout time.Duration, explicitTimeout, addGrace bool) time.Duration {
	if explicitTimeout && opTimeout > 0 {
		if addGrace {
			return opTimeout + DefaultTimeoutGrace
		}
		return opTimeout
	}
	if opTimeout > 0 {
		if c.customTimeout {
			return c.timeout
		}
		if addGrace {
			return opTimeout + DefaultTimeoutGrace
		}
		return opTimeout
	}
	return c.timeout
}

func isTransportRetryable(method, path string, idempotentBody bool) bool {
	switch strings.ToUpper(method) {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	}
	if path == routeSandboxes || path == routeFnCallInvoke {
		return true
	}
	if strings.HasSuffix(path, "/pause") || strings.HasSuffix(path, "/resume") {
		return true
	}
	return idempotentBody
}

func (c *Client) shouldRetryStatus(status int) bool {
	_, ok := c.retryStatuses[status]
	return ok
}

func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	if secs, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(secs) && !math.IsInf(secs, 0) && secs >= 0 {
		return time.Duration(secs * float64(time.Second)), true
	}
	if t, err := http.ParseTime(s); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

func (c *Client) computeBackoffDelay(attempt int, retryAfter string) time.Duration {
	if d, ok := parseRetryAfter(retryAfter, time.Now()); ok {
		return d
	}
	if c.retryBaseDelay <= 0 || c.retryMaxDelay <= 0 {
		return 0
	}
	base := float64(c.retryBaseDelay)
	maxD := float64(c.retryMaxDelay)
	mult := math.Pow(2, float64(attempt))
	capDelay := base * mult
	if math.IsInf(capDelay, 0) || math.IsNaN(capDelay) || capDelay > maxD {
		capDelay = maxD
	}
	jittered := capDelay * (0.5 + 0.5*rand.Float64())
	return time.Duration(jittered)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func wrapContextError(method, path, defaultEdgeID string, ctxErr error) error {
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return newTransportTimeoutError(
			fmt.Sprintf("%s %s timed out: %v", method, path, ctxErr),
			defaultEdgeID,
			ctxErr,
		)
	}
	return fmt.Errorf("stratabox: %s %s: %w", method, path, ctxErr)
}
