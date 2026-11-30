package stratabox

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// FileReadResult holds metadata and decoded bytes returned by Sandbox.ReadFileInfo.
type FileReadResult struct {
	Path       string `json:"path"`
	ContentB64 string `json:"content_b64"`
	Data       []byte `json:"-"`
	SizeBytes  uint64 `json:"size_bytes"`
	Truncated  bool   `json:"truncated"`
}

// UnmarshalJSON decodes FileReadResult and base64-decodes content_b64 into Data.
func (r *FileReadResult) UnmarshalJSON(data []byte) error {
	type alias FileReadResult
	var raw alias
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	decoded, err := base64.StdEncoding.DecodeString(raw.ContentB64)
	if err != nil {
		return fmt.Errorf("stratabox: decode file content_b64: %w", err)
	}
	*r = FileReadResult(raw)
	r.Data = decoded
	return nil
}

// FileWriteResult reports bytes written by Sandbox.WriteFile, UploadFilePath, and UploadFileStream.
type FileWriteResult struct {
	Path         string `json:"path"`
	BytesWritten uint64 `json:"bytes_written"`
}

// FileWriteResponse is an alias for FileWriteResult.
type FileWriteResponse = FileWriteResult

// FileEntry describes a single entry returned by Sandbox.ListFiles.
type FileEntry struct {
	Name         string `json:"name"`
	Path         string `json:"path"`
	IsDir        bool   `json:"is_dir"`
	IsSymlink    bool   `json:"is_symlink"`
	SizeBytes    uint64 `json:"size_bytes"`
	Mode         uint32 `json:"mode"`
	ModifiedAtMS uint64 `json:"modified_at_ms"`
}

// FileListResult holds directory entries returned by Sandbox.ListFiles.
type FileListResult struct {
	Path    string      `json:"path"`
	Entries []FileEntry `json:"entries"`
}

// FileStatResult holds stat metadata returned by Sandbox.StatFile.
type FileStatResult struct {
	Path         string `json:"path"`
	Exists       bool   `json:"exists"`
	IsDir        bool   `json:"is_dir"`
	IsFile       bool   `json:"is_file"`
	IsSymlink    bool   `json:"is_symlink"`
	SizeBytes    uint64 `json:"size_bytes"`
	Mode         uint32 `json:"mode"`
	UID          uint32 `json:"uid"`
	GID          uint32 `json:"gid"`
	ModifiedAtMS uint64 `json:"modified_at_ms"`
}

// FileDeleteResult reports the outcome of Sandbox.DeleteFile.
type FileDeleteResult struct {
	Path    string `json:"path"`
	Deleted bool   `json:"deleted"`
}

// BatchFileWriteResult reports the outcome of Sandbox.WriteFiles, UploadTar, and UploadDir.
type BatchFileWriteResult struct {
	FilesWritten int    `json:"files_written"`
	BytesWritten uint64 `json:"bytes_written"`
}

// DownloadTarResult holds the directory tar archive payload returned by Sandbox.DownloadTar.
type DownloadTarResult struct {
	TarB64     string `json:"tar_b64"`
	FileCount  uint64 `json:"file_count"`
	TotalBytes uint64 `json:"total_bytes"`
}

// TarBytes decodes TarB64 into raw .tar or .tar.gz archive bytes.
func (r *DownloadTarResult) TarBytes() ([]byte, error) {
	if r == nil {
		return nil, newInvalidArgumentError("nil DownloadTarResult")
	}
	raw, err := base64.StdEncoding.DecodeString(r.TarB64)
	if err != nil {
		return nil, fmt.Errorf("stratabox: decode download_tar tar_b64: %w", err)
	}
	return raw, nil
}

// ModifiedFileEntry describes a single OverlayFS upperdir diff entry.
type ModifiedFileEntry struct {
	Path      string         `json:"path"`
	Change    FileChangeKind `json:"change"`
	SizeBytes uint64         `json:"size_bytes"`
}

// Kind returns the OverlayFS file change kind.
func (m ModifiedFileEntry) Kind() FileChangeKind {
	return m.Change
}

type listModifiedFilesResponse struct {
	Files []ModifiedFileEntry `json:"files"`
}

// TransferTicketResponse holds a short-lived HMAC-SHA256 direct-edge transfer ticket
// returned by Sandbox.CreateTransferTicket (POST /v1/sandboxes/{id}/transfer_ticket).
type TransferTicketResponse struct {
	SandboxID    string `json:"sandbox_id"`
	EdgeEndpoint string `json:"edge_endpoint"`
	Ticket       string `json:"ticket"`
	ExpiresAtMs  uint64 `json:"expires_at_ms"`
}

// TransferTicket is an alias for TransferTicketResponse.
type TransferTicket = TransferTicketResponse

// IsExpiredAt reports whether ExpiresAtMs > 0 and nowMs + skewMs >= ExpiresAtMs.
func (t *TransferTicketResponse) IsExpiredAt(nowMs, skewMs uint64) bool {
	if t == nil || t.ExpiresAtMs == 0 {
		return false
	}
	if nowMs > ^uint64(0)-skewMs {
		return true
	}
	return nowMs+skewMs >= t.ExpiresAtMs
}

// IsExpired reports whether the ticket has expired relative to current wall-clock time.
func (t *TransferTicketResponse) IsExpired() bool {
	nowMs := uint64(time.Now().UnixMilli())
	return t.IsExpiredAt(nowMs, 0)
}

// RawFileUploadOptions configures Sandbox.UploadFileStream (PUT .../files/raw).
// When CreateParents is nil, parent directories are created automatically (default true).
type RawFileUploadOptions struct {
	Mode           *uint32
	CreateParents  *bool
	CreateDirs     *bool
	Append         bool
	DirectEdge     bool
	TransferTicket *TransferTicketResponse
	Timeout        time.Duration
}

// RawFileDownloadOptions configures Sandbox.DownloadFileStream (GET .../files/raw).
type RawFileDownloadOptions struct {
	Offset         *uint64
	MaxBytes       *uint64
	DirectEdge     bool
	TransferTicket *TransferTicketResponse
	Timeout        time.Duration
}

// RawTarDownloadOptions configures Sandbox.DownloadTarStream (GET .../files/tar_stream).
type RawTarDownloadOptions struct {
	DirectEdge     bool
	TransferTicket *TransferTicketResponse
	Timeout        time.Duration
}
