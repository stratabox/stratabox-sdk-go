package stratabox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientTransportTimeoutDistinctFromServerTimeout(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			time.Sleep(150 * time.Millisecond)
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
		case "/v1/layers/upload":
			_, _ = io.ReadAll(r.Body)
			time.Sleep(150 * time.Millisecond)
			writeJSON(w, http.StatusOK, LayerInfo{LayerID: "ws:slow", Kind: LayerKindWorkspace})
		case "/v1/sandboxes/srv-504":
			writeJSON(w, http.StatusGatewayTimeout, map[string]any{
				"code":    "TIMEOUT",
				"message": "command timed out on server",
			})
		case "/v1/sandboxes/srv-408":
			w.WriteHeader(http.StatusRequestTimeout)
			_, _ = w.Write([]byte("Request Timeout"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, WithTimeout(40*time.Millisecond), WithMaxRetries(0))
	ctx := context.Background()

	_, err := client.Healthz(ctx)
	if err == nil {
		t.Fatal("expected transport timeout error on Healthz")
	}
	if !errors.Is(err, ErrTransportTimeout) || !errors.Is(err, ErrTransport) {
		t.Fatalf("expected ErrTransportTimeout & ErrTransport, got %v", err)
	}
	if errors.Is(err, ErrTimeout) {
		t.Fatalf("client HTTP timeout must not match server-side ErrTimeout: %v", err)
	}
	var tte *TransportTimeoutError
	if !errors.As(err, &tte) || tte.StatusCode != 504 || tte.Code != ErrorCodeTimeout {
		t.Fatalf("expected *TransportTimeoutError, got %T (%v)", err, err)
	}

	_, err = client.UploadLayerStream(ctx, "ws:slow", bytes.NewReader([]byte("payload")))
	if !errors.Is(err, ErrTransportTimeout) || errors.Is(err, ErrTimeout) {
		t.Fatalf("stream upload timeout expected ErrTransportTimeout (not ErrTimeout), got %v", err)
	}

	fastClient := NewClient(srv.URL, WithTimeout(2*time.Second), WithMaxRetries(0))
	_, err = fastClient.GetSandbox(ctx, "srv-504")
	if !errors.Is(err, ErrTimeout) || errors.Is(err, ErrTransportTimeout) || errors.Is(err, ErrTransport) {
		t.Fatalf("server 504 expected ErrTimeout only, got %v", err)
	}

	_, err = fastClient.GetSandbox(ctx, "srv-408")
	if !errors.Is(err, ErrTimeout) || errors.Is(err, ErrTransportTimeout) || errors.Is(err, ErrTransport) {
		t.Fatalf("server 408 expected ErrTimeout only, got %v", err)
	}
}

func TestRetryBackoff429And503WithRetryAfter(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), `"base:default"`) {
			t.Errorf("attempt %d missing JSON body: %q", n, string(body))
		}
		if n == 1 {
			w.Header().Set("Retry-After", "0.02")
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"code":    "RESOURCE_EXHAUSTED",
				"message": "edge busy",
				"edge_id": "edge-01",
			})
			return
		}
		if n == 2 {
			w.Header().Set("Retry-After", "0.01")
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"code":    "QUOTA_EXCEEDED",
				"message": "throttled",
			})
			return
		}
		writeJSON(w, http.StatusOK, sampleSandboxInfo("stratabox-edge-02-ctr-abcdef12", BackendContainer, SandboxStateRunning))
	}))
	defer srv.Close()

	client := NewClient(srv.URL, WithMaxRetries(3), WithRetryBackoff(5*time.Millisecond, 50*time.Millisecond))
	start := time.Now()
	sbx, err := client.RunContainer(context.Background(), &ContainerRunArgs{BaseLayer: "base:default"})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expected retry recovery, got error: %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3", attempts.Load())
	}
	if elapsed < 25*time.Millisecond {
		t.Fatalf("expected Retry-After delays (>= 25ms), elapsed = %s", elapsed)
	}
	if sbx.EdgeID() != "edge-02" {
		t.Fatalf("unexpected edge_id: %s", sbx.EdgeID())
	}
	if sbx.Info().RetryCount != 2 {
		t.Fatalf("RetryCount = %d, want 2", sbx.Info().RetryCount)
	}
}

func TestRetryExhaustionAndContextCancellation(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"code":    "RESOURCE_EXHAUSTED",
			"message": "all edges full",
			"edge_id": "edge-tight",
		})
	}))
	defer srv.Close()

	c := NewClient(srv.URL, WithMaxRetries(2), WithRetryBackoff(2*time.Millisecond, 5*time.Millisecond))
	_, err := c.RunContainer(context.Background(), nil)
	if !errors.Is(err, ErrResourceExhausted) {
		t.Fatalf("expected ErrResourceExhausted, got %v", err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.EdgeID != "edge-tight" {
		t.Fatalf("expected APIError with edge-tight, got %+v", apiErr)
	}
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3", attempts.Load())
	}

	srvSlow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "60")
		writeJSON(w, http.StatusTooManyRequests, map[string]any{"code": "QUOTA_EXCEEDED", "message": "wait"})
	}))
	defer srvSlow.Close()

	cSlow := NewClient(srvSlow.URL, WithMaxRetries(4))
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = cSlow.Healthz(ctx)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("expected error on cancelled backoff")
	}
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrTransportTimeout) || !errors.Is(err, ErrTransport) {
		t.Fatalf("expected DeadlineExceeded & ErrTransportTimeout, got %v", err)
	}
	if errors.Is(err, ErrTimeout) {
		t.Fatalf("client-side deadline exceeded must not match server-side ErrTimeout: %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("backoff sleep did not abort on ctx cancel (elapsed=%s)", elapsed)
	}
}

func TestP99LatencyTelemetryHeadersAndRetries(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-02-ctr-deadbeef00112233"
	var (
		createAttempts  atomic.Int32
		refreshAttempts atomic.Int32
		fnCallAttempts  atomic.Int32
		execRetryCalls  atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			if req["task_id"] == "bad-headers" {
				w.Header().Set("X-StrataBox-Placement-Retries", "-5")
				writeJSON(w, http.StatusOK, sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning))
				return
			}
			if createAttempts.Add(1) == 1 {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{
					"code":    "RESOURCE_EXHAUSTED",
					"message": "edge-tight full",
					"edge_id": "edge-tight",
				})
				return
			}
			w.Header().Set("X-StrataBox-Placement-Retries", "2")
			writeJSON(w, http.StatusOK, sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+sbxID:
			n := refreshAttempts.Add(1)
			if n == 2 {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{
					"code":    "RESOURCE_EXHAUSTED",
					"message": "transient refresh overload",
				})
				return
			}
			info := sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning)
			info.PauseCount = 3
			info.AutoPauseCount = 2
			info.ResumeCount = 3
			info.AutoResumeCount = 2
			info.ReclaimedBytes = 128 * 1024 * 1024
			info.TotalPausedMs = 45_000
			writeJSON(w, http.StatusOK, info)

		case r.Method == http.MethodPost && r.URL.Path == "/v1/fncall/invoke":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			if req["task_id"] == "zero-retries" {
				w.Header().Set("X-StrataBox-Placement-Retries", "0")
				writeJSON(w, http.StatusOK, FnCallResult{
					ExitCode: 0, Stdout: "ok\n", RunDurationMS: 2, WarmHit: true, EdgeID: "edge-01",
				})
				return
			}
			n := fnCallAttempts.Add(1)
			if n == 1 {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"code": "RESOURCE_EXHAUSTED", "message": "busy"})
				return
			}
			if n == 2 {
				writeJSON(w, http.StatusTooManyRequests, map[string]any{"code": "QUOTA_EXCEEDED", "message": "slow down"})
				return
			}
			w.Header().Set("X-StrataBox-Placement-Retries", "3")
			writeJSON(w, http.StatusOK, FnCallResult{
				ExitCode: 0, Stdout: "42\n", CompileDurationMS: 1, RunDurationMS: 4, WarmHit: false, EdgeID: "edge-02",
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/exec":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			switch req["cmd"] {
			case "json-and-headers":
				w.Header().Set("X-StrataBox-Auto-Resumed", "true")
				w.Header().Set("X-StrataBox-Auto-Resume-Ms", "47")
				writeJSON(w, http.StatusOK, map[string]any{
					"exit_code":         0,
					"stdout":            "woke\n",
					"stderr":            "",
					"truncated":         false,
					"duration_ms":       55,
					"replayed_from_log": false,
					"auto_resumed":      true,
					"auto_resume_ms":    47,
				})
			case "header-fallback":
				w.Header().Set("X-StrataBox-Auto-Resumed", "true")
				w.Header().Set("X-StrataBox-Auto-Resume-Ms", "38")
				writeJSON(w, http.StatusOK, map[string]any{
					"exit_code":         0,
					"stdout":            "from-headers\n",
					"stderr":            "",
					"truncated":         false,
					"duration_ms":       40,
					"replayed_from_log": false,
				})
			case "json-precedence":
				w.Header().Set("X-StrataBox-Auto-Resumed", "false")
				w.Header().Set("X-StrataBox-Auto-Resume-Ms", "999")
				writeJSON(w, http.StatusOK, map[string]any{
					"exit_code":         0,
					"stdout":            "json-wins\n",
					"stderr":            "",
					"truncated":         false,
					"duration_ms":       25,
					"replayed_from_log": false,
					"auto_resumed":      true,
					"auto_resume_ms":    19,
				})
			case "partial-fallback":
				w.Header().Set("X-StrataBox-Auto-Resume-Ms", "25")
				writeJSON(w, http.StatusOK, map[string]any{
					"exit_code":         0,
					"stdout":            "partial\n",
					"stderr":            "",
					"truncated":         false,
					"duration_ms":       30,
					"replayed_from_log": false,
					"auto_resumed":      true,
				})
			case "retry-then-header":
				if execRetryCalls.Add(1) == 1 {
					writeJSON(w, http.StatusServiceUnavailable, map[string]any{
						"code":    "RESOURCE_EXHAUSTED",
						"message": "edge temporarily unavailable",
					})
					return
				}
				w.Header().Set("X-StrataBox-Auto-Resumed", "1")
				w.Header().Set("X-StrataBox-Auto-Resume-Ms", "64")
				writeJSON(w, http.StatusOK, map[string]any{
					"exit_code":         0,
					"stdout":            "retried\n",
					"stderr":            "",
					"truncated":         false,
					"duration_ms":       70,
					"replayed_from_log": false,
				})
			case "malformed-headers":
				w.Header().Set("X-StrataBox-Auto-Resumed", "maybe")
				w.Header().Set("X-StrataBox-Auto-Resume-Ms", "not-a-number")
				writeJSON(w, http.StatusOK, map[string]any{
					"exit_code":         0,
					"stdout":            "clean\n",
					"stderr":            "",
					"truncated":         false,
					"duration_ms":       5,
					"replayed_from_log": false,
				})
			default:
				t.Errorf("unexpected exec cmd: %v", req["cmd"])
				w.WriteHeader(http.StatusBadRequest)
			}

		default:
			t.Errorf("unhandled request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	client := NewClient(srv.URL, WithMaxRetries(3), WithRetryBackoff(1*time.Millisecond, 5*time.Millisecond))

	sbx, err := client.RunContainer(ctx, &ContainerRunArgs{BaseLayer: "base:default"})
	if err != nil {
		t.Fatalf("RunContainer: %v", err)
	}
	info := sbx.Info()
	if info.RetryCount != 1 || info.PlacementRetries != 2 {
		t.Fatalf("create SandboxInfo telemetry = (RetryCount=%d, PlacementRetries=%d), want (1, 2)",
			info.RetryCount, info.PlacementRetries)
	}

	ref1, err := sbx.Refresh(ctx)
	if err != nil {
		t.Fatalf("Refresh #1: %v", err)
	}
	if ref1.RetryCount != 0 || ref1.PlacementRetries != 2 || sbx.Info().PlacementRetries != 2 {
		t.Fatalf("Refresh #1 telemetry = %+v, want RetryCount=0 PlacementRetries=2", ref1)
	}
	if ref1.PauseCount != 3 || ref1.AutoPauseCount != 2 || ref1.ResumeCount != 3 ||
		ref1.AutoResumeCount != 2 || ref1.ReclaimedBytes != 128*1024*1024 || ref1.TotalPausedMs != 45_000 {
		t.Fatalf("Refresh #1 pause telemetry mismatch: %+v", ref1)
	}

	ref2, err := sbx.Refresh(ctx)
	if err != nil {
		t.Fatalf("Refresh #2: %v", err)
	}
	if ref2.RetryCount != 1 || ref2.PlacementRetries != 2 {
		t.Fatalf("Refresh #2 telemetry = (RetryCount=%d, PlacementRetries=%d), want (1, 2)",
			ref2.RetryCount, ref2.PlacementRetries)
	}

	badSbx, err := client.RunContainer(ctx, &ContainerRunArgs{BaseLayer: "base:default", TaskID: "bad-headers"})
	if err != nil {
		t.Fatalf("RunContainer(bad-headers): %v", err)
	}
	if badSbx.Info().PlacementRetries != 0 || badSbx.Info().RetryCount != 0 {
		t.Fatalf("bad header expected (0, 0), got %+v", badSbx.Info())
	}

	fnRes, err := client.RunFnCall(ctx, &FnCallArgs{Language: "python", Code: "print(42)"})
	if err != nil {
		t.Fatalf("RunFnCall: %v", err)
	}
	if fnRes.RetryCount != 2 || fnRes.PlacementRetries != 3 {
		t.Fatalf("FnCallResult telemetry = (RetryCount=%d, PlacementRetries=%d), want (2, 3)",
			fnRes.RetryCount, fnRes.PlacementRetries)
	}
	fnZero, err := client.RunFnCall(ctx, &FnCallArgs{Language: "python", Code: "print(1)", TaskID: "zero-retries"})
	if err != nil {
		t.Fatalf("RunFnCall(zero-retries): %v", err)
	}
	if fnZero.RetryCount != 0 || fnZero.PlacementRetries != 0 {
		t.Fatalf("FnCallResult(zero-retries) telemetry = (RetryCount=%d, PlacementRetries=%d), want (0, 0)",
			fnZero.RetryCount, fnZero.PlacementRetries)
	}

	r1, err := sbx.RunShell(ctx, "json-and-headers")
	if err != nil || !r1.AutoResumed || r1.AutoResumeMs != 47 || r1.RetryCount != 0 {
		t.Fatalf("ExecResult(json-and-headers) = %+v, err=%v", r1, err)
	}
	r2, err := sbx.RunShell(ctx, "header-fallback")
	if err != nil || !r2.AutoResumed || r2.AutoResumeMs != 38 || r2.RetryCount != 0 {
		t.Fatalf("ExecResult(header-fallback) = %+v, err=%v", r2, err)
	}
	r3, err := sbx.RunShell(ctx, "json-precedence")
	if err != nil || !r3.AutoResumed || r3.AutoResumeMs != 19 || r3.RetryCount != 0 {
		t.Fatalf("ExecResult(json-precedence) = %+v, err=%v", r3, err)
	}
	r4, err := sbx.RunShell(ctx, "partial-fallback")
	if err != nil || !r4.AutoResumed || r4.AutoResumeMs != 25 || r4.RetryCount != 0 {
		t.Fatalf("ExecResult(partial-fallback) = %+v, err=%v", r4, err)
	}
	r5, err := sbx.RunShell(ctx, "retry-then-header")
	if err != nil || !r5.AutoResumed || r5.AutoResumeMs != 64 || r5.RetryCount != 1 {
		t.Fatalf("ExecResult(retry-then-header) = %+v, err=%v", r5, err)
	}
	r6, err := sbx.RunShell(ctx, "malformed-headers")
	if err != nil || r6.AutoResumed || r6.AutoResumeMs != 0 || r6.RetryCount != 0 {
		t.Fatalf("ExecResult(malformed-headers) = %+v, err=%v", r6, err)
	}
}
