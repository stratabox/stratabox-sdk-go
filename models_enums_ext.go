package stratabox

import (
	"encoding/json"
	"fmt"
	"strings"
)

// StreamChannel identifies the channel of an interactive StreamFrame.
type StreamChannel string

const (
	StreamChannelStdin  StreamChannel = "stdin"
	StreamChannelStdout StreamChannel = "stdout"
	StreamChannelStderr StreamChannel = "stderr"
	StreamChannelExit   StreamChannel = "exit"
	StreamChannelError  StreamChannel = "error"
)

// UnmarshalJSON normalizes StreamChannel values.
func (c *StreamChannel) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*c = StreamChannel(strings.ToLower(strings.TrimSpace(raw)))
	return nil
}

// Permission represents an IAM permission wire identifier.
type Permission string

const (
	PermissionCreate           Permission = "create"
	PermissionDelete           Permission = "delete"
	PermissionPause            Permission = "pause"
	PermissionPackDiff         Permission = "pack_diff"
	PermissionManageSubproject Permission = "manage_subproject"
	PermissionUpdateNetwork    Permission = "update_network"
	PermissionFnCall           Permission = "fn_call"
)

// ParsePermission normalizes an IAM Permission string (including "fncall" -> "fn_call").
func ParsePermission(raw string) (Permission, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "create":
		return PermissionCreate, nil
	case "delete":
		return PermissionDelete, nil
	case "pause":
		return PermissionPause, nil
	case "pack_diff":
		return PermissionPackDiff, nil
	case "manage_subproject":
		return PermissionManageSubproject, nil
	case "update_network":
		return PermissionUpdateNetwork, nil
	case "fn_call", "fncall":
		return PermissionFnCall, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("unknown IAM permission %q", raw))
	}
}

// UnmarshalJSON normalizes IAM Permission aliases.
func (p *Permission) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParsePermission(raw)
	if err != nil {
		return err
	}
	*p = parsed
	return nil
}

// FileChangeKind represents an OverlayFS upperdir file modification kind.
type FileChangeKind string

const (
	FileChangeAdded     FileChangeKind = "added"
	FileChangeModified  FileChangeKind = "modified"
	FileChangeDeleted   FileChangeKind = "deleted"
	FileChangeOpaqueDir FileChangeKind = "opaque_dir"
)

// ParseFileChangeKind normalizes a FileChangeKind string.
func ParseFileChangeKind(raw string) (FileChangeKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "added":
		return FileChangeAdded, nil
	case "modified":
		return FileChangeModified, nil
	case "deleted":
		return FileChangeDeleted, nil
	case "opaque_dir":
		return FileChangeOpaqueDir, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("unknown file change kind %q", raw))
	}
}

// UnmarshalJSON normalizes FileChangeKind values.
func (c *FileChangeKind) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParseFileChangeKind(raw)
	if err != nil {
		return err
	}
	*c = parsed
	return nil
}

// SnapshotKind identifies VM snapshot granularity ("full" or "diff").
type SnapshotKind string

const (
	SnapshotKindFull SnapshotKind = "full"
	SnapshotKindDiff SnapshotKind = "diff"
)

// ParseSnapshotKind normalizes a SnapshotKind string ("full" or "diff").
func ParseSnapshotKind(raw string) (SnapshotKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "full":
		return SnapshotKindFull, nil
	case "diff":
		return SnapshotKindDiff, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("snapshot_kind must be 'full' or 'diff', got %q", raw))
	}
}

// UnmarshalJSON normalizes SnapshotKind values.
func (k *SnapshotKind) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParseSnapshotKind(raw)
	if err != nil {
		return err
	}
	*k = parsed
	return nil
}

// SnapshotRestoreMode selects the memory restoration backend for VM snapshot resume, clone, or fork.
type SnapshotRestoreMode string

const (
	SnapshotRestoreModeAuto SnapshotRestoreMode = "auto"
	SnapshotRestoreModeFile SnapshotRestoreMode = "file"
	SnapshotRestoreModeUffd SnapshotRestoreMode = "uffd"

	SnapshotRestoreAuto SnapshotRestoreMode = SnapshotRestoreModeAuto
	SnapshotRestoreFile SnapshotRestoreMode = SnapshotRestoreModeFile
	SnapshotRestoreUFFD SnapshotRestoreMode = SnapshotRestoreModeUffd
)

// ParseSnapshotRestoreMode normalizes a SnapshotRestoreMode string ("auto", "file", or "uffd").
func ParseSnapshotRestoreMode(raw string) (SnapshotRestoreMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "auto":
		return SnapshotRestoreModeAuto, nil
	case "file":
		return SnapshotRestoreModeFile, nil
	case "uffd":
		return SnapshotRestoreModeUffd, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("snapshot_restore_mode must be 'auto', 'file', or 'uffd', got %q", raw))
	}
}

// UnmarshalJSON normalizes SnapshotRestoreMode values.
func (m *SnapshotRestoreMode) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParseSnapshotRestoreMode(raw)
	if err != nil {
		return err
	}
	*m = parsed
	return nil
}

// TransferTicketScope specifies capability scope on a direct-edge HMAC transfer ticket.
type TransferTicketScope string

const (
	TransferTicketScopeRead      TransferTicketScope = "read"
	TransferTicketScopeWrite     TransferTicketScope = "write"
	TransferTicketScopeReadWrite TransferTicketScope = "read_write"
)

// ParseTransferTicketScope normalizes a TransferTicketScope string.
func ParseTransferTicketScope(raw string) (TransferTicketScope, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "read":
		return TransferTicketScopeRead, nil
	case "write":
		return TransferTicketScopeWrite, nil
	case "read_write", "rw", "exec", "all":
		return TransferTicketScopeReadWrite, nil
	default:
		return "", newInvalidArgumentError(fmt.Sprintf("transfer_ticket scope must be 'read', 'write', or 'read_write', got %q", raw))
	}
}
