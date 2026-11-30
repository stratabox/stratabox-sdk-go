package stratabox

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PtySession is a full-duplex RFC 6455 WebSocket PTY session (GET /v1/sandboxes/{id}/pty).
//
// Write methods (SendStdin, Resize, SendSignal, SendEOF) are protected by an internal
// write mutex and may be called concurrently from separate goroutines alongside a
// reader goroutine calling NextEvent.
type PtySession struct {
	sandboxID string
	edgeID    string
	wsPath    string
	conn      net.Conn

	readMu     sync.Mutex
	br         *bufio.Reader
	done       bool
	hasFrag    bool
	fragOpcode byte
	fragBuf    []byte

	writeMu   sync.Mutex
	closeSent bool

	stateMu     sync.RWMutex
	exitCode    int
	hasExitCode bool
	closed      bool
}

func connectPTYSession(ctx context.Context, client *Client, sandboxID, defaultEdgeID string, opts []PtyOption) (*PtySession, error) {
	cleanID := strings.TrimSpace(sandboxID)
	if cleanID == "" {
		return nil, newInvalidArgumentError("sandbox_id must not be empty")
	}

	cfg := PtyConnectOptions{
		Cmd:            "/bin/sh",
		Cols:           80,
		Rows:           24,
		ConnectTimeout: DefaultExecTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if !cfg.colsSet && cfg.Cols == 0 {
		cfg.Cols = 80
	}
	if !cfg.rowsSet && cfg.Rows == 0 {
		cfg.Rows = 24
	}
	if cfg.Cols < 1 || cfg.Cols > 65535 {
		return nil, newInvalidArgumentError(fmt.Sprintf("cols must be in 1..=65535, got %d", cfg.Cols))
	}
	if cfg.Rows < 1 || cfg.Rows > 65535 {
		return nil, newInvalidArgumentError(fmt.Sprintf("rows must be in 1..=65535, got %d", cfg.Rows))
	}
	if cfg.ConnectTimeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("connect_timeout must be non-negative, got %s", cfg.ConnectTimeout))
	}

	usePTY := true
	if cfg.PTY != nil {
		usePTY = *cfg.PTY
	}

	q := url.Values{}
	if !cfg.OmitCmd && cfg.Cmd != "" {
		q.Set("cmd", cfg.Cmd)
	}
	q.Set("cols", strconv.Itoa(cfg.Cols))
	q.Set("rows", strconv.Itoa(cfg.Rows))
	if cfg.Cwd != "" {
		q.Set("cwd", cfg.Cwd)
	}
	if usePTY {
		q.Set("pty", "true")
	} else {
		q.Set("pty", "false")
	}
	if cfg.User != "" {
		q.Set("user", cfg.User)
	}
	if len(cfg.Env) > 0 {
		rawEnv, err := json.Marshal(cfg.Env)
		if err != nil {
			return nil, newInvalidArgumentError(fmt.Sprintf("failed encoding PTY env map: %v", err))
		}
		q.Set("env_b64", base64.RawURLEncoding.EncodeToString(rawEnv))
	}

	edgeID := defaultEdgeID
	if edgeID == "" {
		edgeID, _ = ExtractEdgeID(cleanID)
	}
	wsPath := fmt.Sprintf(routeSandboxPTYWS, url.PathEscape(cleanID))

	conn, br, err := dialAndUpgradeWS(ctx, client, wsPath, q, cfg.ConnectTimeout, edgeID)
	if err != nil {
		return nil, err
	}

	return &PtySession{
		sandboxID: cleanID,
		edgeID:    edgeID,
		wsPath:    wsPath,
		conn:      conn,
		br:        br,
	}, nil
}

// ConnectPTY opens an interactive full-duplex WebSocket PTY session to sandboxID
// (GET /v1/sandboxes/{id}/pty).
func (c *Client) ConnectPTY(ctx context.Context, sandboxID string, opts ...PtyOption) (*PtySession, error) {
	return connectPTYSession(ctx, c, sandboxID, "", opts)
}

// ConnectPTY opens an interactive full-duplex WebSocket PTY session to this sandbox
// (GET /v1/sandboxes/{id}/pty).
func (s *Sandbox) ConnectPTY(ctx context.Context, opts ...PtyOption) (*PtySession, error) {
	sess, err := connectPTYSession(ctx, s.client, s.ID(), s.EdgeID(), opts)
	if err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return sess, nil
}

// SandboxID returns the sandbox identifier bound to this PTY session.
func (p *PtySession) SandboxID() string {
	return p.sandboxID
}

// ExitCode returns the remote PTY process exit code and true once a PtyEventExit
// frame has been received, or (0, false) while still running.
func (p *PtySession) ExitCode() (int, bool) {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()
	return p.exitCode, p.hasExitCode
}

func (p *PtySession) isClosed() bool {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()
	return p.closed
}

func (p *PtySession) sendFrame(ctx context.Context, opcode byte, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return wrapContextError("WS", p.wsPath, p.edgeID, err)
	}

	frame, err := encodeMaskedWSFrame(opcode, payload)
	if err != nil {
		return newTransportError(fmt.Sprintf("encode WebSocket frame: %v", err), p.edgeID, err)
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	if p.isClosed() {
		return newTransportError("WebSocket PTY session is closed", p.edgeID, net.ErrClosed)
	}

	if dl, ok := ctx.Deadline(); ok {
		_ = p.conn.SetWriteDeadline(dl)
	} else {
		_ = p.conn.SetWriteDeadline(time.Time{})
	}

	var afterDone chan struct{}
	var stop func() bool
	if ctx.Done() != nil {
		afterDone = make(chan struct{})
		stop = context.AfterFunc(ctx, func() {
			_ = p.conn.SetWriteDeadline(time.Now())
			close(afterDone)
		})
	}
	defer func() {
		if stop != nil && !stop() {
			<-afterDone
		}
		if ctx.Err() == nil && !p.isClosed() {
			_ = p.conn.SetWriteDeadline(time.Time{})
		}
	}()

	written := 0
	for written < len(frame) {
		n, wErr := p.conn.Write(frame[written:])
		written += n
		if wErr != nil {
			if ctx.Err() != nil {
				return wrapContextError("WS", p.wsPath, p.edgeID, ctx.Err())
			}
			if isTimeoutError(wErr) {
				return newTransportTimeoutError(fmt.Sprintf("WebSocket PTY write timed out: %v", wErr), p.edgeID, wErr)
			}
			return newTransportError(fmt.Sprintf("WebSocket PTY write failed: %v", wErr), p.edgeID, wErr)
		}
	}
	return nil
}

// SendStdin sends raw stdin bytes over a masked binary (0x2) WebSocket frame.
func (p *PtySession) SendStdin(ctx context.Context, data []byte) error {
	return p.sendFrame(ctx, wsOpBinary, data)
}

// Resize updates the remote PTY window dimensions ({"type":"resize","cols":...,"rows":...}).
func (p *PtySession) Resize(ctx context.Context, cols, rows int) error {
	if cols < 1 || cols > 65535 || rows < 1 || rows > 65535 {
		return newInvalidArgumentError(fmt.Sprintf("cols and rows must be in 1..=65535, got %dx%d", cols, rows))
	}
	msg, err := json.Marshal(struct {
		Type string `json:"type"`
		Cols int    `json:"cols"`
		Rows int    `json:"rows"`
	}{
		Type: "resize",
		Cols: cols,
		Rows: rows,
	})
	if err != nil {
		return err
	}
	return p.sendFrame(ctx, wsOpText, msg)
}

// SendSignal sends a POSIX signal (> 0) to the remote PTY foreground process group
// ({"type":"signal","signal":...}).
func (p *PtySession) SendSignal(ctx context.Context, sig int) error {
	if sig <= 0 {
		return newInvalidArgumentError(fmt.Sprintf("signal must be a positive integer, got %d", sig))
	}
	msg, err := json.Marshal(struct {
		Type   string `json:"type"`
		Signal int    `json:"signal"`
	}{
		Type:   "signal",
		Signal: sig,
	})
	if err != nil {
		return err
	}
	return p.sendFrame(ctx, wsOpText, msg)
}

// SendEOF signals stdin EOF to the remote PTY or pipe ({"type":"eof"}).
func (p *PtySession) SendEOF(ctx context.Context) error {
	return p.sendFrame(ctx, wsOpText, []byte(`{"type":"eof"}`))
}

func (p *PtySession) sendCloseBestEffort() {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.closeSent {
		return
	}
	p.closeSent = true
	frame, err := encodeMaskedWSFrame(wsOpClose, nil)
	if err != nil {
		return
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = p.conn.Write(frame)
	_ = p.conn.SetWriteDeadline(time.Time{})
}

// Close sends a WebSocket Close frame (if not already sent) and closes the underlying connection.
func (p *PtySession) Close() error {
	p.stateMu.Lock()
	alreadyClosed := p.closed
	p.closed = true
	p.stateMu.Unlock()
	if alreadyClosed {
		return nil
	}
	p.sendCloseBestEffort()
	err := p.conn.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}
