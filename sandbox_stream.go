package stratabox

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// StreamStart starts an interactive streaming command (POST /v1/sandboxes/{id}/stream/start).
func (s *Sandbox) StreamStart(ctx context.Context, req *StreamStartRequest) (*StreamStartResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("StreamStartRequest must not be nil")
	}
	payload := *req
	if payload.SessionID == "" {
		payload.SessionID = DefaultSessionID
	}
	if payload.MaxOutputBytes < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("max_output_bytes must be non-negative, got %d", payload.MaxOutputBytes))
	}
	if payload.MaxOutputBytes == 0 {
		payload.MaxOutputBytes = DefaultMaxStdoutBytes
	}
	payload.Env = cloneMap(req.Env)

	route, edgeID := s.sandboxRoute(routeSandboxStreamStart)
	var out StreamStartResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          payload,
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// StreamInput writes stdin bytes (and/or EOF) to an active stream
// (POST /v1/sandboxes/{id}/stream/input).
func (s *Sandbox) StreamInput(ctx context.Context, req *StreamInputRequest) (*StreamInputResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("StreamInputRequest must not be nil")
	}
	payload := streamInputWire{
		StreamID: req.StreamID,
		DataB64:  base64.StdEncoding.EncodeToString(req.Data),
		EOF:      req.EOF,
	}
	route, edgeID := s.sandboxRoute(routeSandboxStreamInput)
	var out StreamInputResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          payload,
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// StreamPoll polls output and exit frames from an active stream
// (POST /v1/sandboxes/{id}/stream/poll).
func (s *Sandbox) StreamPoll(ctx context.Context, req *StreamPollRequest) (*StreamPollResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("StreamPollRequest must not be nil")
	}
	route, edgeID := s.sandboxRoute(routeSandboxStreamPoll)
	opts := requestOptions{
		body:          req,
		defaultEdgeID: edgeID,
	}
	if req.WaitMS != nil && *req.WaitMS > 0 {
		opts.opTimeout = time.Duration(*req.WaitMS) * time.Millisecond
		opts.explicitTimeout = true
		opts.addGrace = true
	}

	var out StreamPollResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, opts, &out); err != nil {
		return nil, err
	}
	if out.Frames == nil {
		out.Frames = []StreamFrame{}
	}
	s.noteActiveDataOp()
	return &out, nil
}

// StreamKill terminates an active interactive stream and its process group
// (POST /v1/sandboxes/{id}/stream/kill). Signal defaults to 9 (SIGKILL) and must be > 0.
func (s *Sandbox) StreamKill(ctx context.Context, streamID string, signal ...int32) (*StreamKillResult, error) {
	if strings.TrimSpace(streamID) == "" {
		return nil, newInvalidArgumentError("stream_id must not be empty")
	}
	sig := int32(9)
	if len(signal) > 0 {
		sig = signal[0]
		if sig <= 0 {
			return nil, newInvalidArgumentError(fmt.Sprintf("signal must be a positive integer, got %d", sig))
		}
	}

	route, edgeID := s.sandboxRoute(routeSandboxStreamKill)
	var out StreamKillResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body: StreamKillRequest{
			StreamID: streamID,
			Signal:   sig,
		},
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// StreamShell starts an interactive stream, optionally delivers stdin, and invokes
// onFrame for every output or exit StreamFrame in order. If ctx is cancelled, the
// stream times out, or onFrame returns an error before the stream exits, StreamShell
// sends a best-effort StreamKill unless req.KillOnCancel is explicitly false.
func (s *Sandbox) StreamShell(ctx context.Context, req *StreamShellRequest, onFrame func(StreamFrame) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		return newInvalidArgumentError("StreamShellRequest must not be nil")
	}
	if req.Timeout < 0 {
		return newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
	}

	started, err := s.StreamStart(ctx, &StreamStartRequest{
		SessionID:      req.SessionID,
		Cmd:            req.Cmd,
		Cwd:            req.Cwd,
		Env:            req.Env,
		User:           req.User,
		PTY:            req.PTY,
		MaxOutputBytes: req.MaxOutputBytes,
	})
	if err != nil {
		return err
	}

	killOnCancel := true
	if req.KillOnCancel != nil {
		killOnCancel = *req.KillOnCancel
	}
	completed := false
	defer func() {
		if killOnCancel && !completed {
			killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_, _ = s.StreamKill(killCtx, started.StreamID)
			cancel()
		}
	}()

	if req.Stdin != nil {
		stdinEOF := true
		if req.StdinEOF != nil {
			stdinEOF = *req.StdinEOF
		}
		if _, err := s.StreamInput(ctx, &StreamInputRequest{
			StreamID: started.StreamID,
			Data:     req.Stdin,
			EOF:      stdinEOF,
		}); err != nil {
			return err
		}
	}

	waitMS := req.WaitMS
	if waitMS == 0 {
		waitMS = 500
	}
	pollInterval := req.PollInterval
	if pollInterval == 0 {
		pollInterval = 10 * time.Millisecond
	}

	var deadline time.Time
	hasDeadline := false
	timeout := req.Timeout
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
		hasDeadline = true
	}

	var lastSeq *uint64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		effectiveWait := waitMS
		if hasDeadline {
			rem := time.Until(deadline)
			if rem <= 0 {
				return &APIError{
					Code:       ErrorCodeTimeout,
					StatusCode: http.StatusGatewayTimeout,
					Message:    fmt.Sprintf("stream %q exceeded timeout of %s", started.StreamID, timeout),
					EdgeID:     s.EdgeID(),
				}
			}
			remMS := uint64(rem.Milliseconds())
			if remMS < 1 {
				remMS = 1
			}
			if remMS < effectiveWait {
				effectiveWait = remMS
			}
		}

		batch, err := s.StreamPoll(ctx, &StreamPollRequest{
			StreamID: started.StreamID,
			AfterSeq: lastSeq,
			WaitMS:   &effectiveWait,
		})
		if err != nil {
			return err
		}

		sawExit := false
		for _, frame := range batch.Frames {
			if lastSeq != nil && frame.Seq <= *lastSeq {
				continue
			}
			seqCopy := frame.Seq
			lastSeq = &seqCopy
			if frame.Channel == StreamChannelExit {
				sawExit = true
			}
			if onFrame != nil {
				if cbErr := onFrame(frame); cbErr != nil {
					return cbErr
				}
			}
		}

		if batch.Done || sawExit {
			completed = true
			return nil
		}

		if len(batch.Frames) == 0 && pollInterval > 0 {
			sleepDur := pollInterval
			if hasDeadline {
				rem := time.Until(deadline)
				if rem <= 0 {
					return &APIError{
						Code:       ErrorCodeTimeout,
						StatusCode: http.StatusGatewayTimeout,
						Message:    fmt.Sprintf("stream %q exceeded timeout of %s", started.StreamID, timeout),
						EdgeID:     s.EdgeID(),
					}
				}
				if rem < sleepDur {
					sleepDur = rem
				}
			}
			if err := sleepWithContext(ctx, sleepDur); err != nil {
				return err
			}
		}
	}
}
