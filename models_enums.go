package stratabox

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Ptr returns a pointer to v for optional request fields.
func Ptr[T any](v T) *T {
	return &v
}

func durationToMS(d time.Duration) (uint64, error) {
	if d < 0 {
		return 0, newInvalidArgumentError(fmt.Sprintf("duration must be non-negative, got %s", d))
	}
	if d == 0 {
		return 0, nil
	}
	ms := d.Milliseconds()
	if ms < 1 {
		return 1, nil
	}
	return uint64(ms), nil
}

func cloneSlice[T any](in []T) []T {
	if len(in) == 0 {
		return nil
	}
	out := make([]T, len(in))
	copy(out, in)
	return out
}

func cloneMap[K comparable, V any](in map[K]V) map[K]V {
	if len(in) == 0 {
		return nil
	}
	out := make(map[K]V, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// BackendKind identifies a StrataBox sandbox runtime backend.
type BackendKind string

const (
	BackendFnCall    BackendKind = "fncall"
	BackendContainer BackendKind = "container"
	BackendMicroVM   BackendKind = "microvm"
	BackendFullVM    BackendKind = "fullvm"
)

// ShortCode returns the compact code embedded in canonical SandboxIDs
// ("fn", "ctr", "uvm", or "vm").
func (b BackendKind) ShortCode() string {
	switch b {
	case BackendFnCall:
		return "fn"
	case BackendContainer:
		return "ctr"
	case BackendMicroVM:
		return "uvm"
	case BackendFullVM:
		return "vm"
	default:
		return string(b)
	}
}

// ParseBackendKind parses a short code ("fn", "ctr", "uvm", "vm") or a
// backend name ("fncall", "container", "microvm", "fullvm").
func ParseBackendKind(raw string) (BackendKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "fn", "fncall", "fn_call":
		return BackendFnCall, nil
	case "ctr", "container":
		return BackendContainer, nil
	case "uvm", "microvm", "micro_vm":
		return BackendMicroVM, nil
	case "vm", "fullvm", "full_vm":
		return BackendFullVM, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("unknown backend %q", raw))
	}
}

// UnmarshalJSON normalizes BackendKind aliases into canonical values.
func (b *BackendKind) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	parsed, err := ParseBackendKind(s)
	if err != nil {
		return err
	}
	*b = parsed
	return nil
}

// QoSClass represents StrataBox's CPU Quality-of-Service class.
type QoSClass string

const (
	QoSLS QoSClass = "LS"
	QoSBE QoSClass = "BE"
)

// ParseQoSClass normalizes a QoSClass string ("LS" or "BE").
func ParseQoSClass(raw string) (QoSClass, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "LS":
		return QoSLS, nil
	case "BE":
		return QoSBE, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("qos_class must be 'LS' or 'BE', got %q", raw))
	}
}

// UnmarshalJSON normalizes QoSClass values into uppercase identifiers.
func (q *QoSClass) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	parsed, err := ParseQoSClass(s)
	if err != nil {
		return err
	}
	*q = parsed
	return nil
}

// SandboxState represents the lifecycle state of a stateful sandbox.
type SandboxState string

const (
	SandboxStateCreating SandboxState = "CREATING"
	SandboxStateRunning  SandboxState = "RUNNING"
	SandboxStatePaused   SandboxState = "PAUSED"
	SandboxStateStopping SandboxState = "STOPPING"
	SandboxStateStopped  SandboxState = "STOPPED"
	SandboxStateFailed   SandboxState = "FAILED"
)

// IsTerminal reports whether the sandbox is in a terminal state (STOPPED or FAILED).
func (s SandboxState) IsTerminal() bool {
	return s == SandboxStateStopped || s == SandboxStateFailed
}

// ParseSandboxState normalizes a SandboxState string.
func ParseSandboxState(raw string) (SandboxState, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "CREATING":
		return SandboxStateCreating, nil
	case "RUNNING":
		return SandboxStateRunning, nil
	case "PAUSED":
		return SandboxStatePaused, nil
	case "STOPPING":
		return SandboxStateStopping, nil
	case "STOPPED":
		return SandboxStateStopped, nil
	case "FAILED":
		return SandboxStateFailed, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("unknown sandbox state %q", raw))
	}
}

// UnmarshalJSON normalizes SandboxState strings into uppercase values.
func (s *SandboxState) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParseSandboxState(raw)
	if err != nil {
		return err
	}
	*s = parsed
	return nil
}

// LayerKind classifies composable immutable layers.
type LayerKind string

const (
	LayerKindBase      LayerKind = "base"
	LayerKindWorkspace LayerKind = "workspace"
	LayerKindToolkit   LayerKind = "toolkit"
)

// ParseLayerKind normalizes a LayerKind string ("base", "workspace", or "toolkit").
func ParseLayerKind(raw string) (LayerKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "base":
		return LayerKindBase, nil
	case "workspace":
		return LayerKindWorkspace, nil
	case "toolkit":
		return LayerKindToolkit, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("layer_kind must be 'base', 'workspace', or 'toolkit', got %q", raw))
	}
}

// UnmarshalJSON normalizes LayerKind values.
func (k *LayerKind) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParseLayerKind(raw)
	if err != nil {
		return err
	}
	*k = parsed
	return nil
}

// GPUMode configures GPU execution mode for stateful sandboxes and FnCall workers.
type GPUMode string

// GpuMode is an alias for GPUMode.
type GpuMode = GPUMode

const (
	GPUModeNone         GPUMode = "none"
	GPUModeShared       GPUMode = "shared"
	GPUModeExclusiveMIG GPUMode = "exclusive_mig"

	GpuModeNone         GpuMode = GPUModeNone
	GpuModeShared       GpuMode = GPUModeShared
	GpuModeExclusiveMIG GpuMode = GPUModeExclusiveMIG
)

// ParseGPUMode normalizes a GPUMode string ("none", "shared", or "exclusive_mig").
func ParseGPUMode(raw string) (GPUMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "none":
		return GPUModeNone, nil
	case "shared":
		return GPUModeShared, nil
	case "exclusive_mig", "mig":
		return GPUModeExclusiveMIG, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("gpu_mode must be 'none', 'shared', or 'exclusive_mig', got %q", raw))
	}
}

// ParseGpuMode is an alias for ParseGPUMode.
func ParseGpuMode(raw string) (GpuMode, error) {
	return ParseGPUMode(raw)
}

// UnmarshalJSON normalizes GPUMode values.
func (g *GPUMode) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if strings.TrimSpace(raw) == "" {
		*g = GPUModeNone
		return nil
	}
	parsed, err := ParseGPUMode(raw)
	if err != nil {
		return err
	}
	*g = parsed
	return nil
}
