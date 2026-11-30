package stratabox

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func (s *Sandbox) openBinaryDownloadStream(
	ctx context.Context,
	controlRouteTmpl string,
	edgeRouteTmpl string,
	path string,
	accept string,
	offset *uint64,
	maxBytes *uint64,
	directEdge bool,
	explicitTicket *TransferTicketResponse,
	opTimeout time.Duration,
	explicitTimeout bool,
) (*RawByteStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(path) == "" {
		return nil, newInvalidArgumentError("path must not be empty")
	}
	if opTimeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", opTimeout))
	}

	targetBaseURL, ticketHdr, usedCached, err := s.resolveStreamTarget(
		ctx,
		controlRouteTmpl,
		edgeRouteTmpl,
		directEdge,
		explicitTicket,
	)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("path", path)
	if offset != nil {
		q.Set("offset", strconv.FormatUint(*offset, 10))
	}
	if maxBytes != nil {
		q.Set("max_bytes", strconv.FormatUint(*maxBytes, 10))
	}
	fullURL := targetBaseURL + "?" + q.Encode()

	attemptTimeout := s.client.effectiveAttemptTimeout(opTimeout, explicitTimeout, explicitTimeout)
	maxRetries := s.client.maxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}
	edgeID := s.EdgeID()

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			s.client.lastRetryCount.Store(int64(attempt))
			return nil, wrapContextError(http.MethodGet, targetBaseURL, edgeID, err)
		}

		reqCtx := ctx
		var cancel context.CancelFunc
		if attemptTimeout > 0 {
			reqCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
		}

		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, fullURL, nil)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			return nil, newInvalidArgumentError(fmt.Sprintf("build request GET %s: %v", fullURL, err))
		}
		req.Header.Set("Accept", accept)
		req.Header.Set("Accept-Encoding", "identity")
		if s.client.token != "" {
			req.Header.Set("Authorization", "Bearer "+s.client.token)
		}
		if ticketHdr != "" {
			req.Header.Set(HeaderTransferTicket, ticketHdr)
		}

		resp, err := s.client.httpClient.Do(req)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			if ctx.Err() != nil {
				s.client.lastRetryCount.Store(int64(attempt))
				return nil, wrapContextError(http.MethodGet, targetBaseURL, edgeID, ctx.Err())
			}
			if isTimeoutError(err) {
				s.client.lastRetryCount.Store(int64(attempt))
				return nil, newTransportTimeoutError(fmt.Sprintf("GET %s timed out: %v", targetBaseURL, err), edgeID, err)
			}
			if attempt < maxRetries {
				delay := s.client.computeBackoffDelay(attempt, "")
				if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
					s.client.lastRetryCount.Store(int64(attempt))
					return nil, wrapContextError(http.MethodGet, targetBaseURL, edgeID, sleepErr)
				}
				continue
			}
			s.client.lastRetryCount.Store(int64(attempt))
			return nil, newTransportError(fmt.Sprintf("GET %s transport error: %v", targetBaseURL, err), edgeID, err)
		}

		if s.client.shouldRetryStatus(resp.StatusCode) && attempt < maxRetries {
			retryAfter := resp.Header.Get("Retry-After")
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if cancel != nil {
				cancel()
			}
			delay := s.client.computeBackoffDelay(attempt, retryAfter)
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				s.client.lastRetryCount.Store(int64(attempt))
				return nil, wrapContextError(http.MethodGet, targetBaseURL, edgeID, sleepErr)
			}
			continue
		}

		s.client.lastRetryCount.Store(int64(attempt))

		if resp.StatusCode >= 400 {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			_ = resp.Body.Close()
			if cancel != nil {
				cancel()
			}
			if resp.StatusCode == http.StatusUnauthorized && usedCached {
				s.invalidateCachedTicket()
			}
			return nil, errorFromWire(resp.StatusCode, errBody, edgeID)
		}

		meta := captureResponseTelemetry(attempt, resp.Header)
		s.noteDataOpTelemetry(meta)

		return &RawByteStream{
			body:          resp.Body,
			ctx:           ctx,
			cancel:        cancel,
			edgeID:        edgeID,
			label:         "GET " + targetBaseURL,
			AutoResumed:   meta.AutoResumed,
			AutoResumeMs:  meta.AutoResumeMs,
			RetryCount:    attempt,
			ContentLength: resp.ContentLength,
		}, nil
	}

	return nil, &APIError{
		Code:       ErrorCodeInternal,
		StatusCode: http.StatusInternalServerError,
		Message:    fmt.Sprintf("GET %s exhausted retry loop unexpectedly", targetBaseURL),
		EdgeID:     edgeID,
	}
}

// DownloadFileStream opens a zero-copy raw binary stream for path inside the sandbox
// (GET /v1/sandboxes/{id}/files/raw?path=...).
//
// When opts.DirectEdge is true (or opts.TransferTicket is set), streams directly from
// {edge_endpoint}/v1/edge/sandboxes/{id}/files/raw with x-stratabox-transfer-ticket.
func (s *Sandbox) DownloadFileStream(ctx context.Context, path string, opts *RawFileDownloadOptions) (*RawByteStream, error) {
	var (
		offset          *uint64
		maxBytes        *uint64
		directEdge      bool
		explicitTicket  *TransferTicketResponse
		opTimeout       time.Duration
		explicitTimeout bool
	)
	if opts != nil {
		offset = opts.Offset
		maxBytes = opts.MaxBytes
		directEdge = opts.DirectEdge
		explicitTicket = opts.TransferTicket
		opTimeout = opts.Timeout
		explicitTimeout = opts.Timeout > 0
	}
	return s.openBinaryDownloadStream(
		ctx,
		routeSandboxFileRaw,
		routeEdgeSandboxFileRaw,
		path,
		"application/octet-stream",
		offset,
		maxBytes,
		directEdge,
		explicitTicket,
		opTimeout,
		explicitTimeout,
	)
}

// DownloadTarStream opens a zero-copy raw .tar.gz stream for directory path inside the sandbox
// (GET /v1/sandboxes/{id}/files/tar_stream?path=...).
//
// When opts.DirectEdge is true (or opts.TransferTicket is set), streams directly from
// {edge_endpoint}/v1/edge/sandboxes/{id}/files/tar_stream with x-stratabox-transfer-ticket.
func (s *Sandbox) DownloadTarStream(ctx context.Context, path string, opts *RawTarDownloadOptions) (*RawByteStream, error) {
	var (
		directEdge      bool
		explicitTicket  *TransferTicketResponse
		opTimeout       time.Duration
		explicitTimeout bool
	)
	if opts != nil {
		directEdge = opts.DirectEdge
		explicitTicket = opts.TransferTicket
		opTimeout = opts.Timeout
		explicitTimeout = opts.Timeout > 0
	}
	return s.openBinaryDownloadStream(
		ctx,
		routeSandboxTarStream,
		routeEdgeSandboxTarStream,
		path,
		"application/gzip",
		nil,
		nil,
		directEdge,
		explicitTicket,
		opTimeout,
		explicitTimeout,
	)
}
