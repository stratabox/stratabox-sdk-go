package stratabox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Sandbox is a concurrency-safe handle to a live StrataBox Container, MicroVM,
// or FullVM sandbox.
type Sandbox struct {
	client *Client

	mu           sync.RWMutex
	info         SandboxInfo
	edgeID       string
	backend      BackendKind
	stopped      bool
	cachedTicket *TransferTicketResponse
}

func newSandbox(client *Client, info SandboxInfo) (*Sandbox, error) {
	serverEdgeID := strings.TrimSpace(info.EdgeID)
	var serverBackend BackendKind
	hasServerBackend := false
	if info.Backend != "" {
		if parsed, err := ParseBackendKind(string(info.Backend)); err == nil {
			serverBackend = parsed
			hasServerBackend = true
		}
	}

	edgeID := serverEdgeID
	backend := serverBackend

	if edgeID == "" || !hasServerBackend {
		parsed, err := ParseSandboxID(info.SandboxID)
		if err != nil {
			if edgeID == "" {
				return nil, err
			}
		} else {
			if edgeID == "" {
				edgeID = parsed.EdgeID
			}
			if !hasServerBackend {
				backend = parsed.Backend
				hasServerBackend = true
			}
		}
	}
	if !hasServerBackend {
		backend = BackendContainer
	}
	if info.EdgeID == "" && edgeID != "" {
		info.EdgeID = edgeID
	}
	if info.Backend == "" {
		info.Backend = backend
	}

	return &Sandbox{
		client:  client,
		info:    info.Clone(),
		edgeID:  edgeID,
		backend: backend,
		stopped: info.State == SandboxStateStopped,
	}, nil
}

// ID returns the canonical sandbox identifier (stratabox-<edge_id>-<backend_code>-<uid>).
func (s *Sandbox) ID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.info.SandboxID
}

// EdgeID returns the owning edge_id (server-provided first, falling back to
// parsing SandboxID).
func (s *Sandbox) EdgeID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.edgeID
}

// Backend returns the sandbox execution backend.
func (s *Sandbox) Backend() BackendKind {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.backend
}

// State returns the last observed sandbox lifecycle state.
func (s *Sandbox) State() SandboxState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.info.State
}

// Info returns a snapshot copy of the cached SandboxInfo metadata.
func (s *Sandbox) Info() SandboxInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.info.Clone()
}

func (s *Sandbox) isStopped() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stopped || s.info.State == SandboxStateStopped
}

func (s *Sandbox) markStopped() {
	s.mu.Lock()
	s.stopped = true
	s.info.State = SandboxStateStopped
	s.mu.Unlock()
}

func (s *Sandbox) noteActiveDataOp() {
	s.mu.Lock()
	if s.info.State == SandboxStatePaused {
		s.info.State = SandboxStateRunning
	}
	s.mu.Unlock()
}

func (s *Sandbox) noteDataOpTelemetry(meta responseTelemetry) {
	if meta.HasAutoResumed && !meta.AutoResumed {
		return
	}
	s.noteActiveDataOp()
}

func (s *Sandbox) sandboxRoute(template string) (string, string) {
	s.mu.RLock()
	id := s.info.SandboxID
	edge := s.edgeID
	s.mu.RUnlock()
	return fmt.Sprintf(template, url.PathEscape(id)), edge
}

// Refresh fetches the latest SandboxInfo from GET /v1/sandboxes/{id}.
func (s *Sandbox) Refresh(ctx context.Context) (*SandboxInfo, error) {
	path, edgeID := s.sandboxRoute(routeSandboxByID)
	var info SandboxInfo
	var meta responseTelemetry
	if err := s.client.doJSON(ctx, http.MethodGet, path, requestOptions{
		defaultEdgeID: edgeID,
		telemetry:     &meta,
	}, &info); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if !meta.HasPlacementRetries && info.PlacementRetries == 0 && s.info.PlacementRetries > 0 {
		info.PlacementRetries = s.info.PlacementRetries
	}
	s.info = info.Clone()
	if info.EdgeID != "" {
		s.edgeID = info.EdgeID
	}
	if info.State == SandboxStateStopped {
		s.stopped = true
	}
	snapshot := s.info.Clone()
	s.mu.Unlock()
	return &snapshot, nil
}

// Pause freezes sandbox processes and reclaims memory (POST /v1/sandboxes/{id}/pause).
func (s *Sandbox) Pause(ctx context.Context) (*PauseResult, error) {
	route, edgeID := s.sandboxRoute(routeSandboxPause)
	var out PauseResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          struct{}{},
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.info.State = out.State
	s.mu.Unlock()
	return &out, nil
}

// Resume prefetches evicted pages and unfreezes the sandbox (POST /v1/sandboxes/{id}/resume).
func (s *Sandbox) Resume(ctx context.Context) (*ResumeResult, error) {
	route, edgeID := s.sandboxRoute(routeSandboxResume)
	var out ResumeResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          struct{}{},
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.info.State = out.State
	s.mu.Unlock()
	return &out, nil
}

// PackDiff scrubs residual build data and packs the sandbox's writable upperdir
// into a new immutable EROFS layer (POST /v1/sandboxes/{id}/pack_diff).
func (s *Sandbox) PackDiff(ctx context.Context, req *PackDiffRequest) (*PackDiffResult, error) {
	payload := PackDiffRequest{
		LayerKind: LayerKindWorkspace,
	}
	if req != nil {
		payload = *req
		if payload.LayerKind == "" {
			payload.LayerKind = LayerKindWorkspace
		} else {
			norm, err := ParseLayerKind(string(payload.LayerKind))
			if err != nil {
				return nil, err
			}
			payload.LayerKind = norm
		}
		payload.ScrubPaths = cloneSlice(req.ScrubPaths)
	}
	route, edgeID := s.sandboxRoute(routeSandboxPackDiff)
	var out PackDiffResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          payload,
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CreateSnapshot captures a reusable full or incremental VM snapshot of this sandbox
// (POST /v1/sandboxes/{id}/snapshots).
func (s *Sandbox) CreateSnapshot(ctx context.Context, req *CreateSnapshotRequest) (*CreateSnapshotResult, error) {
	payload, opTimeout, explicitTimeout, err := buildCreateSnapshotPayload(req)
	if err != nil {
		return nil, err
	}

	route, edgeID := s.sandboxRoute(routeSandboxSnapshots)
	var out CreateSnapshotResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:            payload,
		opTimeout:       opTimeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
		defaultEdgeID:   edgeID,
	}, &out); err != nil {
		return nil, err
	}
	if !payload.KeepRunning {
		s.mu.Lock()
		s.info.State = SandboxStatePaused
		s.mu.Unlock()
	}
	return &out, nil
}

// UpdateNetworkRules updates the sandbox's egress allowlist (PATCH /v1/sandboxes/{id}/network_rules).
func (s *Sandbox) UpdateNetworkRules(ctx context.Context, rules map[string]bool, customAllowlist []string) (*UpdateNetworkRulesResult, error) {
	wireRules := make(map[string]bool, len(rules))
	for k, v := range rules {
		wireRules[k] = v
	}
	wireAllowlist := make([]string, len(customAllowlist))
	copy(wireAllowlist, customAllowlist)

	route, edgeID := s.sandboxRoute(routeSandboxNetworkRules)
	var out UpdateNetworkRulesResult
	if err := s.client.doJSON(ctx, http.MethodPatch, route, requestOptions{
		body: updateNetworkRulesWire{
			NetworkRules:           wireRules,
			CustomNetworkAllowlist: wireAllowlist,
		},
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.info.NetworkRules = cloneMap(out.NetworkRules)
	s.info.CustomNetworkAllowlist = cloneSlice(out.CustomNetworkAllowlist)
	s.mu.Unlock()
	return &out, nil
}

// Stop terminates the sandbox and reclaims its resources (DELETE /v1/sandboxes/{id}).
func (s *Sandbox) Stop(ctx context.Context) (*StopSandboxResult, error) {
	route, edgeID := s.sandboxRoute(routeSandboxByID)
	var out StopSandboxResult
	if err := s.client.doJSON(ctx, http.MethodDelete, route, requestOptions{
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.info.State = out.State
	s.stopped = true
	s.mu.Unlock()
	return &out, nil
}

// Close implements io.Closer by stopping the sandbox if it is not already stopped,
// ignoring ErrNotFound.
func (s *Sandbox) Close() error {
	if s == nil || s.isStopped() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := s.Stop(ctx)
	if errors.Is(err, ErrNotFound) {
		s.markStopped()
		return nil
	}
	return err
}
