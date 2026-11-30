package stratabox

import "time"

// PtyConnectOptions configures an interactive WebSocket PTY connection (GET /v1/sandboxes/{id}/pty).
type PtyConnectOptions struct {
	Cmd            string
	OmitCmd        bool
	Cols           int
	Rows           int
	Cwd            string
	User           string
	Env            map[string]string
	PTY            *bool
	ConnectTimeout time.Duration

	colsSet bool
	rowsSet bool
}

// PtyOption configures Sandbox.ConnectPTY and Client.ConnectPTY.
type PtyOption func(*PtyConnectOptions)

// WithPtyCmd sets the command launched inside the PTY (defaults to "/bin/sh").
func WithPtyCmd(cmd string) PtyOption {
	return func(o *PtyConnectOptions) {
		o.Cmd = cmd
		o.OmitCmd = false
	}
}

// WithoutPtyCmd omits the cmd query parameter so the server uses its login shell default.
func WithoutPtyCmd() PtyOption {
	return func(o *PtyConnectOptions) {
		o.Cmd = ""
		o.OmitCmd = true
	}
}

// WithPtySize sets the initial terminal dimensions (cols x rows, each 1..=65535).
func WithPtySize(cols, rows int) PtyOption {
	return func(o *PtyConnectOptions) {
		o.Cols = cols
		o.Rows = rows
		o.colsSet = true
		o.rowsSet = true
	}
}

// WithPtyCols sets the initial terminal column width (1..=65535, default 80).
func WithPtyCols(cols int) PtyOption {
	return func(o *PtyConnectOptions) {
		o.Cols = cols
		o.colsSet = true
	}
}

// WithPtyRows sets the initial terminal row height (1..=65535, default 24).
func WithPtyRows(rows int) PtyOption {
	return func(o *PtyConnectOptions) {
		o.Rows = rows
		o.rowsSet = true
	}
}

// WithPtyCwd sets the initial working directory inside the sandbox.
func WithPtyCwd(cwd string) PtyOption {
	return func(o *PtyConnectOptions) {
		o.Cwd = cwd
	}
}

// WithPtyUser sets the user identity inside the sandbox.
func WithPtyUser(user string) PtyOption {
	return func(o *PtyConnectOptions) {
		o.User = user
	}
}

// WithPtyEnv merges environment variable overrides passed via env_b64 into the PTY process.
func WithPtyEnv(env map[string]string) PtyOption {
	return func(o *PtyConnectOptions) {
		if len(env) == 0 {
			return
		}
		if o.Env == nil {
			o.Env = make(map[string]string, len(env))
		}
		for k, v := range env {
			o.Env[k] = v
		}
	}
}

// WithPtyEnvVar sets a single environment variable override passed via env_b64 into the PTY process.
func WithPtyEnvVar(key, value string) PtyOption {
	return func(o *PtyConnectOptions) {
		if o.Env == nil {
			o.Env = make(map[string]string, 1)
		}
		o.Env[key] = value
	}
}

// WithPtyEnabled controls whether a pseudo-terminal is allocated (default true).
func WithPtyEnabled(enabled bool) PtyOption {
	return func(o *PtyConnectOptions) {
		v := enabled
		o.PTY = &v
	}
}

// WithPtyConnectTimeout sets the timeout for TCP/TLS connection and HTTP 101 WebSocket upgrade.
func WithPtyConnectTimeout(d time.Duration) PtyOption {
	return func(o *PtyConnectOptions) {
		o.ConnectTimeout = d
	}
}

// WithPtyOptions copies fields from a PtyConnectOptions struct.
func WithPtyOptions(opts PtyConnectOptions) PtyOption {
	return func(o *PtyConnectOptions) {
		*o = opts
		if opts.Cols != 0 {
			o.colsSet = true
		}
		if opts.Rows != 0 {
			o.rowsSet = true
		}
	}
}

// PtyEvent is a sealed event interface yielded by PtySession.NextEvent.
// Concrete types are PtyEventOutput, PtyEventExit, and PtyEventError.
type PtyEvent interface {
	isPtyEvent()
}

// PtyEventOutput carries raw stdout/stderr bytes from a binary WebSocket frame.
type PtyEventOutput struct {
	Data []byte
}

func (PtyEventOutput) isPtyEvent() {}

// PtyEventExit reports remote PTY process exit ({"type":"exit","exit_code":...}).
type PtyEventExit struct {
	ExitCode int
}

func (PtyEventExit) isPtyEvent() {}

// PtyEventError reports a server-emitted PTY control error ({"type":"error","message":...}).
type PtyEventError struct {
	Message string
}

func (PtyEventError) isPtyEvent() {}

// Error returns the PTY control error message.
func (e PtyEventError) Error() string {
	return e.Message
}
