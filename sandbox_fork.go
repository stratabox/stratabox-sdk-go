package stratabox

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ForkOption configures Sandbox.Fork and Sandbox.ForkGroup.
type ForkOption func(*ForkSandboxRequest)

// WithForkRestoreMode sets the snapshot restoration backend ("auto", "file", or "uffd").
func WithForkRestoreMode(mode SnapshotRestoreMode) ForkOption {
	return func(r *ForkSandboxRequest) {
		r.RestoreMode = mode
	}
}

// WithForkTTLSecs sets an optional running TTL override in seconds on forked clones.
func WithForkTTLSecs(ttlSecs uint64) ForkOption {
	return func(r *ForkSandboxRequest) {
		v := ttlSecs
		r.TTLSecs = &v
	}
}

// WithForkAutoPauseIdleSecs sets an optional idle auto-pause timeout in seconds on forked clones.
func WithForkAutoPauseIdleSecs(secs uint64) ForkOption {
	return func(r *ForkSandboxRequest) {
		v := secs
		r.AutoPauseIdleSecs = &v
	}
}

// WithForkLabels sets metadata labels applied to the intermediate snapshot and forked clones.
func WithForkLabels(labels map[string]string) ForkOption {
	return func(r *ForkSandboxRequest) {
		if len(labels) == 0 {
			return
		}
		if r.Labels == nil {
			r.Labels = make(map[string]string, len(labels))
		}
		for k, v := range labels {
			r.Labels[k] = v
		}
	}
}

// WithForkLabel sets a single key=value label on the fork request.
func WithForkLabel(key, value string) ForkOption {
	return func(r *ForkSandboxRequest) {
		if r.Labels == nil {
			r.Labels = make(map[string]string, 1)
		}
		r.Labels[key] = value
	}
}

// WithForkTimeout overrides the fork creation timeout (defaults to DefaultCreateTimeout 120s).
func WithForkTimeout(d time.Duration) ForkOption {
	return func(r *ForkSandboxRequest) {
		r.Timeout = d
	}
}

func normalizeForkRequest(req ForkSandboxRequest) (ForkSandboxRequest, time.Duration, bool, error) {
	if req.Count < 1 || req.Count > 128 {
		return ForkSandboxRequest{}, 0, false, newInvalidArgumentError(
			fmt.Sprintf("fork count must be in 1..=128, got %d", req.Count),
		)
	}
	out := ForkSandboxRequest{
		Count:  req.Count,
		Labels: cloneMap(req.Labels),
	}
	if req.RestoreMode != "" {
		norm, err := ParseSnapshotRestoreMode(string(req.RestoreMode))
		if err != nil {
			return ForkSandboxRequest{}, 0, false, err
		}
		out.RestoreMode = norm
	}
	if req.TTLSecs != nil {
		v := *req.TTLSecs
		out.TTLSecs = &v
	}
	if req.AutoPauseIdleSecs != nil {
		v := *req.AutoPauseIdleSecs
		out.AutoPauseIdleSecs = &v
	}

	opTimeout := DefaultCreateTimeout
	explicitTimeout := false
	if req.Timeout < 0 {
		return ForkSandboxRequest{}, 0, false, newInvalidArgumentError(
			fmt.Sprintf("fork timeout must be non-negative, got %s", req.Timeout),
		)
	}
	if req.Timeout > 0 {
		opTimeout = req.Timeout
		explicitTimeout = true
	}
	return out, opTimeout, explicitTimeout, nil
}

func (c *Client) forkSandboxImpl(ctx context.Context, sandboxID, defaultEdgeID string, req ForkSandboxRequest) (*ForkSandboxResponse, []*Sandbox, error) {
	cleanID := strings.TrimSpace(sandboxID)
	if cleanID == "" {
		return nil, nil, newInvalidArgumentError("sandbox_id must not be empty")
	}
	wireReq, opTimeout, explicitTimeout, err := normalizeForkRequest(req)
	if err != nil {
		return nil, nil, err
	}

	edgeFallback := defaultEdgeID
	if edgeFallback == "" {
		edgeFallback, _ = ExtractEdgeID(cleanID)
	}

	path := fmt.Sprintf(routeSandboxFork, url.PathEscape(cleanID))
	var resp ForkSandboxResponse
	var meta responseTelemetry
	if err := c.doJSON(ctx, http.MethodPost, path, requestOptions{
		body:            wireReq,
		opTimeout:       opTimeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
		defaultEdgeID:   edgeFallback,
		telemetry:       &meta,
	}, &resp); err != nil {
		return nil, nil, err
	}

	if resp.ParentID == "" {
		resp.ParentID = cleanID
	}

	handles := make([]*Sandbox, len(resp.Sandboxes))
	resolvedInfos := make([]SandboxInfo, len(resp.Sandboxes))
	for i, item := range resp.Sandboxes {
		item.RetryCount = meta.RetryCount
		if meta.HasPlacementRetries {
			item.PlacementRetries = meta.PlacementRetries
		}
		sbx, err := newSandbox(c, item)
		if err != nil {
			return nil, nil, err
		}
		handles[i] = sbx
		resolvedInfos[i] = sbx.Info()
	}
	resp.Sandboxes = resolvedInfos
	return &resp, handles, nil
}

// ForkSandbox forks 1..=128 parallel clone sandboxes from sandboxID
// (POST /v1/sandboxes/{id}/fork) and returns the full wire metadata.
func (c *Client) ForkSandbox(ctx context.Context, sandboxID string, req ForkSandboxRequest) (*ForkSandboxResponse, error) {
	resp, _, err := c.forkSandboxImpl(ctx, sandboxID, "", req)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// Fork spawns count (1..=128) parallel clone sandboxes from this sandbox's live state
// (POST /v1/sandboxes/{id}/fork) and returns live Sandbox handles.
func (s *Sandbox) Fork(ctx context.Context, count int, opts ...ForkOption) ([]*Sandbox, error) {
	req := ForkSandboxRequest{Count: count}
	for _, opt := range opts {
		if opt != nil {
			opt(&req)
		}
	}
	_, handles, err := s.client.forkSandboxImpl(ctx, s.ID(), s.EdgeID(), req)
	if err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return handles, nil
}

// ForkRaw spawns parallel clone sandboxes from this sandbox (POST /v1/sandboxes/{id}/fork)
// and returns the full ForkSandboxResponse metadata (ParentID, SnapshotID, Sandboxes, DurationMS).
func (s *Sandbox) ForkRaw(ctx context.Context, req ForkSandboxRequest) (*ForkSandboxResponse, error) {
	resp, _, err := s.client.forkSandboxImpl(ctx, s.ID(), s.EdgeID(), req)
	if err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return resp, nil
}

// ForkGroup spawns count (1..=128) parallel clone sandboxes from this sandbox and
// wraps them in a SandboxGroup for batch execution (RunShellAll, WriteFileAll, StopAll, Close).
func (s *Sandbox) ForkGroup(ctx context.Context, count int, opts ...ForkOption) (*SandboxGroup, error) {
	handles, err := s.Fork(ctx, count, opts...)
	if err != nil {
		return nil, err
	}
	return &SandboxGroup{Sandboxes: handles}, nil
}
