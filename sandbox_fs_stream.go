package stratabox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const ticketRefreshSkewMs uint64 = 5_000

type transferTicketWire struct {
	TTLSecs *uint64             `json:"ttl_secs,omitempty"`
	Scope   TransferTicketScope `json:"scope,omitempty"`
}

// TransferTicketOption configures Sandbox.CreateTransferTicket and Client.CreateTransferTicket.
type TransferTicketOption func(*transferTicketWire)

// WithTicketTTLSecs sets an optional TTL override in seconds (>= 1) on the minted ticket.
func WithTicketTTLSecs(ttlSecs uint64) TransferTicketOption {
	return func(w *transferTicketWire) {
		v := ttlSecs
		w.TTLSecs = &v
	}
}

// WithTicketScope sets the capability scope ("read", "write", or "read_write") on the minted ticket.
func WithTicketScope(scope TransferTicketScope) TransferTicketOption {
	return func(w *transferTicketWire) {
		w.Scope = scope
	}
}

func (c *Client) createTransferTicketImpl(ctx context.Context, sandboxID, defaultEdgeID string, opts []TransferTicketOption) (*TransferTicketResponse, TransferTicketScope, error) {
	cleanID := strings.TrimSpace(sandboxID)
	if cleanID == "" {
		return nil, "", newInvalidArgumentError("sandbox_id must not be empty")
	}

	var payload transferTicketWire
	for _, opt := range opts {
		if opt != nil {
			opt(&payload)
		}
	}
	if payload.TTLSecs != nil && *payload.TTLSecs == 0 {
		return nil, "", newInvalidArgumentError("ttl_secs must be >= 1")
	}
	effectiveScope := TransferTicketScopeReadWrite
	if payload.Scope != "" {
		norm, err := ParseTransferTicketScope(string(payload.Scope))
		if err != nil {
			return nil, "", err
		}
		payload.Scope = norm
		effectiveScope = norm
	}

	edgeID := defaultEdgeID
	if edgeID == "" {
		edgeID, _ = ExtractEdgeID(cleanID)
	}
	path := fmt.Sprintf(routeSandboxTransferTicket, url.PathEscape(cleanID))
	var out TransferTicketResponse
	if err := c.doJSON(ctx, http.MethodPost, path, requestOptions{
		body:          payload,
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, "", err
	}
	out.EdgeEndpoint = strings.TrimRight(strings.TrimSpace(out.EdgeEndpoint), "/")
	return &out, effectiveScope, nil
}

// CreateTransferTicket mints a short-lived HMAC-SHA256 direct-edge transfer ticket for sandboxID
// (POST /v1/sandboxes/{id}/transfer_ticket).
func (c *Client) CreateTransferTicket(ctx context.Context, sandboxID string, opts ...TransferTicketOption) (*TransferTicketResponse, error) {
	ticket, _, err := c.createTransferTicketImpl(ctx, sandboxID, "", opts)
	return ticket, err
}

// CreateTransferTicket mints and caches a short-lived HMAC-SHA256 direct-edge transfer ticket
// for this sandbox (POST /v1/sandboxes/{id}/transfer_ticket).
func (s *Sandbox) CreateTransferTicket(ctx context.Context, opts ...TransferTicketOption) (*TransferTicketResponse, error) {
	ticket, scope, err := s.client.createTransferTicketImpl(ctx, s.ID(), s.EdgeID(), opts)
	if err != nil {
		return nil, err
	}
	if scope == TransferTicketScopeReadWrite {
		cp := *ticket
		s.mu.Lock()
		s.cachedTicket = &cp
		s.mu.Unlock()
	}
	return ticket, nil
}

func (s *Sandbox) resolveStreamTarget(
	ctx context.Context,
	controlRouteTmpl string,
	edgeRouteTmpl string,
	directEdge bool,
	explicitTicket *TransferTicketResponse,
) (targetURL string, ticketHeader string, usedCachedTicket bool, err error) {
	escapedID := url.PathEscape(s.ID())
	if explicitTicket != nil {
		base := strings.TrimRight(strings.TrimSpace(explicitTicket.EdgeEndpoint), "/")
		if base == "" {
			return "", "", false, newInvalidArgumentError("transfer_ticket.edge_endpoint must not be empty")
		}
		if strings.TrimSpace(explicitTicket.Ticket) == "" {
			return "", "", false, newInvalidArgumentError("transfer_ticket.ticket must not be empty")
		}
		return base + fmt.Sprintf(edgeRouteTmpl, escapedID), explicitTicket.Ticket, false, nil
	}

	if directEdge {
		nowMs := uint64(time.Now().UnixMilli())
		s.mu.RLock()
		var cached *TransferTicketResponse
		if s.cachedTicket != nil {
			cp := *s.cachedTicket
			cached = &cp
		}
		s.mu.RUnlock()

		var ticket *TransferTicketResponse
		if cached != nil && cached.EdgeEndpoint != "" && cached.Ticket != "" && !cached.IsExpiredAt(nowMs, ticketRefreshSkewMs) {
			ticket = cached
		} else {
			minted, mintErr := s.CreateTransferTicket(ctx)
			if mintErr != nil {
				return "", "", false, mintErr
			}
			ticket = minted
		}
		base := strings.TrimRight(strings.TrimSpace(ticket.EdgeEndpoint), "/")
		return base + fmt.Sprintf(edgeRouteTmpl, escapedID), ticket.Ticket, true, nil
	}

	if s.client.endpoint == "" {
		return "", "", false, newInvalidArgumentError("client endpoint must not be empty")
	}
	return s.client.endpoint + fmt.Sprintf(controlRouteTmpl, escapedID), "", false, nil
}

func (s *Sandbox) invalidateCachedTicket() {
	s.mu.Lock()
	s.cachedTicket = nil
	s.mu.Unlock()
}

// RawByteStream streams raw binary response bytes in O(1) memory without Base64 overhead.
// Callers must always call Close when finished reading to release the underlying HTTP connection.
type RawByteStream struct {
	body      io.ReadCloser
	ctx       context.Context
	cancel    context.CancelFunc
	edgeID    string
	label     string
	closeOnce sync.Once
	closeErr  error

	// AutoResumed reports whether x-stratabox-auto-resumed indicated transparent auto-resume.
	AutoResumed bool
	// AutoResumeMs reports transparent auto-resume latency from x-stratabox-auto-resume-ms.
	AutoResumeMs uint64
	// RetryCount reports the number of client-side retries performed when opening this stream.
	RetryCount int
	// ContentLength reports the HTTP Content-Length (-1 when chunked/unknown).
	ContentLength int64
}

// Read reads raw bytes from the underlying HTTP response stream.
func (r *RawByteStream) Read(p []byte) (int, error) {
	if r == nil || r.body == nil {
		return 0, io.EOF
	}
	n, err := r.body.Read(p)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err
	}
	if r.ctx != nil && r.ctx.Err() == context.Canceled {
		return n, fmt.Errorf("stratabox: %s: %w", r.label, r.ctx.Err())
	}
	if isTimeoutError(err) || (r.ctx != nil && errors.Is(r.ctx.Err(), context.DeadlineExceeded)) {
		return n, newTransportTimeoutError(fmt.Sprintf("%s timed out while streaming body: %v", r.label, err), r.edgeID, err)
	}
	return n, newTransportError(fmt.Sprintf("%s transport error while streaming body: %v", r.label, err), r.edgeID, err)
}

// Close closes the underlying HTTP response body and releases any per-request timer.
func (r *RawByteStream) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		if r.body != nil {
			r.closeErr = r.body.Close()
		}
		if r.cancel != nil {
			r.cancel()
		}
	})
	return r.closeErr
}

// ReadAll drains the entire stream into memory and closes it.
func (r *RawByteStream) ReadAll() ([]byte, error) {
	if r == nil {
		return nil, newInvalidArgumentError("nil RawByteStream")
	}
	defer func() { _ = r.Close() }()
	return io.ReadAll(r)
}

// WriteToPath streams all bytes directly to localPath on disk in O(1) memory and closes the stream.
func (r *RawByteStream) WriteToPath(localPath string) (int64, error) {
	if r == nil {
		return 0, newInvalidArgumentError("nil RawByteStream")
	}
	defer func() { _ = r.Close() }()
	if strings.TrimSpace(localPath) == "" {
		return 0, newInvalidArgumentError("localPath must not be empty")
	}
	if parent := filepath.Dir(localPath); parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return 0, fmt.Errorf("stratabox: create parent directory %q: %w", parent, err)
		}
	}
	f, err := os.Create(localPath)
	if err != nil {
		return 0, fmt.Errorf("stratabox: create local file %q: %w", localPath, err)
	}
	n, copyErr := io.Copy(f, r)
	closeErr := f.Close()
	if copyErr != nil {
		return n, copyErr
	}
	if closeErr != nil {
		return n, fmt.Errorf("stratabox: close local file %q: %w", localPath, closeErr)
	}
	return n, nil
}

// UploadFileStream streams raw binary bytes directly from r into path inside the sandbox
// without buffering in RAM (PUT /v1/sandboxes/{id}/files/raw).
//
// When opts.DirectEdge is true (or opts.TransferTicket is provided), uploads directly to
// {edge_endpoint}/v1/edge/sandboxes/{id}/files/raw with x-stratabox-transfer-ticket.
func (s *Sandbox) UploadFileStream(ctx context.Context, path string, r io.Reader, opts *RawFileUploadOptions) (*FileWriteResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(path) == "" {
		return nil, newInvalidArgumentError("path must not be empty")
	}
	if r == nil {
		return nil, newInvalidArgumentError("upload reader must not be nil")
	}

	createParents := true
	var mode *uint32
	appendFlag := false
	directEdge := false
	var explicitTicket *TransferTicketResponse
	var opTimeout time.Duration
	explicitTimeout := false

	if opts != nil {
		if opts.Timeout < 0 {
			return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", opts.Timeout))
		}
		if opts.Timeout > 0 {
			opTimeout = opts.Timeout
			explicitTimeout = true
		}
		if opts.CreateParents != nil {
			createParents = *opts.CreateParents
		} else if opts.CreateDirs != nil {
			createParents = *opts.CreateDirs
		}
		mode = opts.Mode
		appendFlag = opts.Append
		directEdge = opts.DirectEdge
		explicitTicket = opts.TransferTicket
	}

	targetBaseURL, ticketHdr, usedCached, err := s.resolveStreamTarget(
		ctx,
		routeSandboxFileRaw,
		routeEdgeSandboxFileRaw,
		directEdge,
		explicitTicket,
	)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("path", path)
	if createParents {
		q.Set("create_parents", "true")
	} else {
		q.Set("create_parents", "false")
	}
	if appendFlag {
		q.Set("append", "true")
	}
	if mode != nil {
		q.Set("mode", strconv.FormatUint(uint64(*mode), 10))
	}
	fullURL := targetBaseURL + "?" + q.Encode()

	attemptTimeout := s.client.effectiveAttemptTimeout(opTimeout, explicitTimeout, explicitTimeout)
	reqCtx := ctx
	var cancel context.CancelFunc
	if attemptTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
		defer cancel()
	}

	edgeID := s.EdgeID()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, fullURL, r)
	if err != nil {
		return nil, newInvalidArgumentError(fmt.Sprintf("build request PUT %s: %v", fullURL, err))
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/octet-stream")
	if s.client.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.client.token)
	}
	if ticketHdr != "" {
		req.Header.Set(HeaderTransferTicket, ticketHdr)
	}

	resp, err := s.client.httpClient.Do(req)
	s.client.lastRetryCount.Store(0)
	if err != nil {
		if ctx.Err() != nil {
			return nil, wrapContextError(http.MethodPut, targetBaseURL, edgeID, ctx.Err())
		}
		if isTimeoutError(err) {
			return nil, newTransportTimeoutError(fmt.Sprintf("PUT %s timed out: %v", targetBaseURL, err), edgeID, err)
		}
		return nil, newTransportError(fmt.Sprintf("PUT %s transport error: %v", targetBaseURL, err), edgeID, err)
	}
	respBody, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		if ctx.Err() != nil {
			return nil, wrapContextError(http.MethodPut, targetBaseURL, edgeID, ctx.Err())
		}
		if isTimeoutError(readErr) {
			return nil, newTransportTimeoutError(fmt.Sprintf("PUT %s timed out reading response: %v", targetBaseURL, readErr), edgeID, readErr)
		}
		return nil, newTransportError(fmt.Sprintf("PUT %s read response error: %v", targetBaseURL, readErr), edgeID, readErr)
	}

	if resp.StatusCode >= 400 {
		if resp.StatusCode == http.StatusUnauthorized && usedCached {
			s.invalidateCachedTicket()
		}
		return nil, errorFromWire(resp.StatusCode, respBody, edgeID)
	}

	meta := captureResponseTelemetry(0, resp.Header)
	s.noteDataOpTelemetry(meta)

	var out FileWriteResponse
	if err := json.Unmarshal(respBody, &out); err != nil {
		return nil, &APIError{
			Code:       ErrorCodeInternal,
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("decode response for PUT %s: %v", targetBaseURL, err),
			EdgeID:     edgeID,
			Err:        err,
		}
	}
	return &out, nil
}
