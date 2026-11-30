package stratabox

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

type execWire struct {
	SessionID      string            `json:"session_id"`
	Cmd            string            `json:"cmd"`
	Cwd            string            `json:"cwd,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	User           string            `json:"user,omitempty"`
	TimeoutMS      uint64            `json:"timeout_ms"`
	MaxOutputBytes int               `json:"max_output_bytes"`
	Background     bool              `json:"background"`
	Stdin          *string           `json:"stdin,omitempty"`
	RolloutID      string            `json:"rollout_id,omitempty"`
	StepSeq        *uint64           `json:"step_seq,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
}

// RunShell executes a stateful shell command inside chronus (POST /v1/sandboxes/{id}/exec).
func (s *Sandbox) RunShell(ctx context.Context, cmd string, opts ...ExecOption) (*ExecResult, error) {
	cfg := execConfig{
		sessionID:      DefaultSessionID,
		timeout:        DefaultExecTimeout,
		maxOutputBytes: DefaultMaxStdoutBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.sessionID == "" {
		cfg.sessionID = DefaultSessionID
	}
	if cfg.maxOutputBytes < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("max_output_bytes must be non-negative, got %d", cfg.maxOutputBytes))
	}
	if cfg.maxOutputBytes == 0 {
		cfg.maxOutputBytes = DefaultMaxStdoutBytes
	}
	timeoutMS, err := durationToMS(cfg.timeout)
	if err != nil {
		return nil, err
	}
	if timeoutMS == 0 {
		cfg.timeout = DefaultExecTimeout
		timeoutMS = DefaultExecTimeoutMS
	}

	payload := execWire{
		SessionID:      cfg.sessionID,
		Cmd:            cmd,
		Cwd:            cfg.cwd,
		Env:            cloneMap(cfg.env),
		User:           cfg.user,
		TimeoutMS:      timeoutMS,
		MaxOutputBytes: cfg.maxOutputBytes,
		Background:     cfg.background,
		Stdin:          cfg.stdin,
		RolloutID:      cfg.rolloutID,
		StepSeq:        cfg.stepSeq,
		IdempotencyKey: cfg.idempotencyKey,
	}

	path, edgeID := s.sandboxRoute(routeSandboxExec)
	var out ExecResult
	err = s.client.doJSON(ctx, http.MethodPost, path, requestOptions{
		body:            payload,
		opTimeout:       cfg.timeout,
		explicitTimeout: cfg.explicitTime,
		addGrace:        true,
		defaultEdgeID:   edgeID,
		idempotentBody:  cfg.idempotencyKey != "",
	}, &out)
	if err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// HTTPRequest issues an HTTP request inside the sandbox network namespace
// (POST /v1/sandboxes/{id}/http).
func (s *Sandbox) HTTPRequest(ctx context.Context, req *HTTPProxyRequest) (*HTTPProxyResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("HTTPProxyRequest must not be nil")
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	timeout := DefaultHTTPProxyTimeout
	explicitTimeout := false
	timeoutMS := DefaultHTTPProxyTimeoutMS
	if req.Timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
	}
	if req.Timeout > 0 {
		ms, err := durationToMS(req.Timeout)
		if err != nil {
			return nil, err
		}
		timeout = req.Timeout
		timeoutMS = ms
		explicitTimeout = true
	}

	payload := httpProxyWire{
		Method:    method,
		URL:       req.URL,
		Headers:   cloneMap(req.Headers),
		TimeoutMS: timeoutMS,
	}
	if req.Body != nil {
		b64 := base64.StdEncoding.EncodeToString(req.Body)
		payload.BodyB64 = &b64
	}

	route, edgeID := s.sandboxRoute(routeSandboxHTTPProxy)
	var out HTTPProxyResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:            payload,
		opTimeout:       timeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
		defaultEdgeID:   edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// CloseSession closes a chronus session and kills its process group
// (POST /v1/sandboxes/{id}/sessions/{session_id}/close).
func (s *Sandbox) CloseSession(ctx context.Context, sessionID string) (*CloseSessionResult, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, newInvalidArgumentError("session_id must not be empty")
	}
	s.mu.RLock()
	id := s.info.SandboxID
	edgeID := s.edgeID
	s.mu.RUnlock()

	route := fmt.Sprintf(routeSandboxSessionClose, url.PathEscape(id), url.PathEscape(sessionID))
	var out CloseSessionResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          struct{}{},
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}
