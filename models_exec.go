package stratabox

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// FnCallArgs holds stateless FnCall invocation arguments (POST /v1/fncall/invoke).
type FnCallArgs struct {
	Language             string
	Code                 string
	Files                map[string]string
	BinaryFiles          map[string][]byte
	FilesB64             map[string]string
	CompileCmd           string
	RunCmd               string
	Stdin                *string
	UseWarmPython        bool
	GPUMode              GPUMode
	Timeout              time.Duration
	MaxOutputBytes       int
	ProjectID            string
	TaskID               string
	Env                  map[string]string
	ReturnWorkspaceFiles bool
}

type fnCallInvokeWire struct {
	Language             string            `json:"language"`
	Code                 string            `json:"code"`
	Files                map[string]string `json:"files,omitempty"`
	FilesB64             map[string]string `json:"files_b64,omitempty"`
	CompileCmd           string            `json:"compile_cmd,omitempty"`
	RunCmd               string            `json:"run_cmd,omitempty"`
	Stdin                *string           `json:"stdin,omitempty"`
	UseWarmPython        bool              `json:"use_warm_python"`
	GPUMode              GPUMode           `json:"gpu_mode"`
	TimeoutMS            uint64            `json:"timeout_ms"`
	MaxOutputBytes       int               `json:"max_output_bytes"`
	ProjectID            string            `json:"project_id,omitempty"`
	TaskID               string            `json:"task_id,omitempty"`
	Env                  map[string]string `json:"env,omitempty"`
	ReturnWorkspaceFiles bool              `json:"return_workspace_files"`
}

func (a *FnCallArgs) toWire() (*fnCallInvokeWire, time.Duration, bool, error) {
	if a == nil {
		return nil, 0, false, newInvalidArgumentError("FnCallArgs must not be nil")
	}

	lang := a.Language
	if lang == "" {
		lang = "python"
	}

	gpuMode := GPUModeNone
	if a.GPUMode != "" {
		parsed, err := ParseGPUMode(string(a.GPUMode))
		if err != nil {
			return nil, 0, false, err
		}
		gpuMode = parsed
	}

	timeout := DefaultExecTimeout
	explicitTimeout := false
	timeoutMS := DefaultExecTimeoutMS
	if a.Timeout < 0 {
		return nil, 0, false, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", a.Timeout))
	}
	if a.Timeout > 0 {
		ms, err := durationToMS(a.Timeout)
		if err != nil {
			return nil, 0, false, err
		}
		timeout = a.Timeout
		timeoutMS = ms
		explicitTimeout = true
	}

	maxOutput := a.MaxOutputBytes
	if maxOutput < 0 {
		return nil, 0, false, newInvalidArgumentError(fmt.Sprintf("max_output_bytes must be non-negative, got %d", maxOutput))
	}
	if maxOutput == 0 {
		maxOutput = DefaultMaxStdoutBytes
	}

	var b64Files map[string]string
	if len(a.FilesB64) > 0 || len(a.BinaryFiles) > 0 {
		b64Files = make(map[string]string, len(a.FilesB64)+len(a.BinaryFiles))
		for k, v := range a.FilesB64 {
			b64Files[k] = v
		}
		for k, raw := range a.BinaryFiles {
			b64Files[k] = base64.StdEncoding.EncodeToString(raw)
		}
	}

	wire := &fnCallInvokeWire{
		Language:             lang,
		Code:                 a.Code,
		Files:                cloneMap(a.Files),
		FilesB64:             b64Files,
		CompileCmd:           a.CompileCmd,
		RunCmd:               a.RunCmd,
		Stdin:                a.Stdin,
		UseWarmPython:        a.UseWarmPython,
		GPUMode:              gpuMode,
		TimeoutMS:            timeoutMS,
		MaxOutputBytes:       maxOutput,
		ProjectID:            a.ProjectID,
		TaskID:               a.TaskID,
		Env:                  cloneMap(a.Env),
		ReturnWorkspaceFiles: a.ReturnWorkspaceFiles,
	}
	return wire, timeout, explicitTimeout, nil
}

// ExecResult is the result of Sandbox.RunShell.
type ExecResult struct {
	ExitCode        int32   `json:"exit_code"`
	Stdout          string  `json:"stdout"`
	Stderr          string  `json:"stderr"`
	Truncated       bool    `json:"truncated"`
	DurationMS      uint64  `json:"duration_ms"`
	ReplayedFromLog bool    `json:"replayed_from_log"`
	BackgroundPID   *uint32 `json:"background_pid,omitempty"`
	AutoResumed     bool    `json:"auto_resumed"`
	AutoResumeMs    uint64  `json:"auto_resume_ms"`
	RetryCount      int     `json:"retry_count,omitempty"`
}

// OK reports whether the command exited with status 0.
func (r *ExecResult) OK() bool {
	return r != nil && r.ExitCode == 0
}

// FnCallResult is the result of Client.RunFnCall.
type FnCallResult struct {
	ExitCode          int32             `json:"exit_code"`
	Stdout            string            `json:"stdout"`
	Stderr            string            `json:"stderr"`
	Truncated         bool              `json:"truncated"`
	CompileDurationMS uint64            `json:"compile_duration_ms"`
	RunDurationMS     uint64            `json:"run_duration_ms"`
	WarmHit           bool              `json:"warm_hit"`
	EdgeID            string            `json:"edge_id"`
	OutputFilesB64    map[string]string `json:"output_files_b64,omitempty"`
	OutputFiles       map[string][]byte `json:"-"`
	RetryCount        int               `json:"retry_count,omitempty"`
	PlacementRetries  int               `json:"placement_retries,omitempty"`
}

// UnmarshalJSON decodes FnCallResult and base64-decodes output_files_b64 into OutputFiles.
func (r *FnCallResult) UnmarshalJSON(data []byte) error {
	type alias FnCallResult
	var raw alias
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.OutputFilesB64 == nil {
		raw.OutputFilesB64 = map[string]string{}
	}
	decoded := make(map[string][]byte, len(raw.OutputFilesB64))
	for k, b64 := range raw.OutputFilesB64 {
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return fmt.Errorf("stratabox: decode fncall output_files_b64[%q]: %w", k, err)
		}
		decoded[k] = b
	}
	*r = FnCallResult(raw)
	r.OutputFiles = decoded
	return nil
}

// DecodedOutputFiles returns a copy of the decoded workspace output files.
func (r *FnCallResult) DecodedOutputFiles() (map[string][]byte, error) {
	if r == nil {
		return map[string][]byte{}, nil
	}
	if len(r.OutputFiles) > 0 {
		out := make(map[string][]byte, len(r.OutputFiles))
		for k, v := range r.OutputFiles {
			cp := make([]byte, len(v))
			copy(cp, v)
			out[k] = cp
		}
		return out, nil
	}
	out := make(map[string][]byte, len(r.OutputFilesB64))
	for k, b64 := range r.OutputFilesB64 {
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("stratabox: decode fncall output_files_b64[%q]: %w", k, err)
		}
		out[k] = b
	}
	return out, nil
}

// OK reports whether the FnCall invocation exited with status 0.
func (r *FnCallResult) OK() bool {
	return r != nil && r.ExitCode == 0
}

// DurationMS returns total execution duration (compile + run) in milliseconds.
func (r *FnCallResult) DurationMS() uint64 {
	if r == nil {
		return 0
	}
	return r.CompileDurationMS + r.RunDurationMS
}

// HTTPProxyRequest configures an in-sandbox HTTP proxy call (Sandbox.HTTPRequest).
type HTTPProxyRequest struct {
	Method  string
	URL     string
	Headers map[string]string
	Body    []byte
	Timeout time.Duration
}

type httpProxyWire struct {
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers,omitempty"`
	BodyB64   *string           `json:"body_b64,omitempty"`
	TimeoutMS uint64            `json:"timeout_ms"`
}

// HTTPProxyResult holds the response from Sandbox.HTTPRequest.
type HTTPProxyResult struct {
	Status  uint16            `json:"status"`
	Headers map[string]string `json:"headers"`
	BodyB64 string            `json:"body_b64"`
	Body    []byte            `json:"-"`
}

// UnmarshalJSON decodes HTTPProxyResult and base64-decodes body_b64 into Body.
func (r *HTTPProxyResult) UnmarshalJSON(data []byte) error {
	type alias HTTPProxyResult
	var raw alias
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	decoded, err := base64.StdEncoding.DecodeString(raw.BodyB64)
	if err != nil {
		return fmt.Errorf("stratabox: decode http proxy body_b64: %w", err)
	}
	*r = HTTPProxyResult(raw)
	r.Body = decoded
	return nil
}

// Text returns the response body as a UTF-8 string.
func (r *HTTPProxyResult) Text() string {
	if r == nil {
		return ""
	}
	return string(r.Body)
}

// DecodeJSON unmarshals the response body as JSON into dst.
func (r *HTTPProxyResult) DecodeJSON(dst any) error {
	if r == nil {
		return newInvalidArgumentError("nil HTTPProxyResult")
	}
	return json.Unmarshal(r.Body, dst)
}

// StreamStartRequest starts an interactive stream inside a sandbox.
type StreamStartRequest struct {
	SessionID      string            `json:"session_id"`
	Cmd            string            `json:"cmd"`
	Cwd            string            `json:"cwd,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	User           string            `json:"user,omitempty"`
	PTY            bool              `json:"pty"`
	MaxOutputBytes int               `json:"max_output_bytes"`
}

// StreamStartResult identifies a newly started interactive stream.
type StreamStartResult struct {
	StreamID  string `json:"stream_id"`
	SessionID string `json:"session_id"`
}

// StreamInputRequest sends stdin bytes (and/or EOF) to an active stream.
type StreamInputRequest struct {
	StreamID string
	Data     []byte
	EOF      bool
}

type streamInputWire struct {
	StreamID string `json:"stream_id"`
	DataB64  string `json:"data_b64"`
	EOF      bool   `json:"eof"`
}

// StreamInputResult acknowledges stdin delivery.
type StreamInputResult struct {
	Accepted bool `json:"accepted"`
}

// StreamPollRequest polls output frames from an active stream.
type StreamPollRequest struct {
	StreamID string  `json:"stream_id"`
	AfterSeq *uint64 `json:"after_seq,omitempty"`
	WaitMS   *uint64 `json:"wait_ms,omitempty"`
}

// StreamFrame is a single interactive output or exit frame from StreamPoll.
type StreamFrame struct {
	Seq      uint64        `json:"seq"`
	Channel  StreamChannel `json:"channel"`
	DataB64  *string       `json:"data_b64,omitempty"`
	Data     []byte        `json:"-"`
	ExitCode *int32        `json:"exit_code,omitempty"`
	EOF      bool          `json:"eof"`
}

// UnmarshalJSON decodes a StreamFrame and base64-decodes data_b64 into Data.
func (f *StreamFrame) UnmarshalJSON(data []byte) error {
	type alias StreamFrame
	var raw alias
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*f = StreamFrame(raw)
	if raw.DataB64 != nil {
		decoded, err := base64.StdEncoding.DecodeString(*raw.DataB64)
		if err != nil {
			return fmt.Errorf("stratabox: decode stream frame data_b64: %w", err)
		}
		f.Data = decoded
	}
	return nil
}

// Text returns the decoded frame payload as a string.
func (f StreamFrame) Text() string {
	return string(f.Data)
}

// StreamPollResult holds a batch of polled stream frames.
type StreamPollResult struct {
	StreamID  string        `json:"stream_id"`
	Frames    []StreamFrame `json:"frames"`
	Done      bool          `json:"done"`
	Truncated bool          `json:"truncated"`
}

// StreamKillRequest terminates an active interactive stream and its process group.
type StreamKillRequest struct {
	StreamID string `json:"stream_id"`
	Signal   int32  `json:"signal"`
}

// StreamKillResult acknowledges interactive stream termination.
type StreamKillResult struct {
	StreamID string `json:"stream_id"`
	Killed   bool   `json:"killed"`
}

// StreamShellRequest configures Sandbox.StreamShell.
type StreamShellRequest struct {
	SessionID      string
	Cmd            string
	Cwd            string
	Env            map[string]string
	User           string
	PTY            bool
	MaxOutputBytes int
	Stdin          []byte
	StdinEOF       *bool
	WaitMS         uint64
	PollInterval   time.Duration
	Timeout        time.Duration
	KillOnCancel   *bool
}

// CloseSessionResult summarizes a closed chronus shell session.
type CloseSessionResult struct {
	SessionID       string `json:"session_id"`
	Closed          bool   `json:"closed"`
	KilledProcesses int    `json:"killed_processes"`
}
