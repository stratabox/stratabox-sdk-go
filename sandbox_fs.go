package stratabox

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
)

type fileReadWire struct {
	Path     string  `json:"path"`
	Offset   *uint64 `json:"offset,omitempty"`
	MaxBytes *int    `json:"max_bytes,omitempty"`
}

// ReadFileInfo reads a single chunk of a file from the sandbox and returns
// metadata plus decoded bytes (POST /v1/sandboxes/{id}/files/read).
func (s *Sandbox) ReadFileInfo(ctx context.Context, path string, opts ...FileReadOption) (*FileReadResult, error) {
	var cfg fileReadConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.maxBytes != nil && *cfg.maxBytes < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("max_bytes must be non-negative, got %d", *cfg.maxBytes))
	}
	payload := fileReadWire{
		Path:     path,
		Offset:   cfg.offset,
		MaxBytes: cfg.maxBytes,
	}
	route, edgeID := s.sandboxRoute(routeSandboxFileRead)
	var out FileReadResult
	var meta responseTelemetry
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          payload,
		defaultEdgeID: edgeID,
		telemetry:     &meta,
	}, &out); err != nil {
		return nil, err
	}
	s.noteDataOpTelemetry(meta)
	return &out, nil
}

// ReadFile reads raw bytes from path inside the sandbox (POST /v1/sandboxes/{id}/files/read).
//
// Automatically paginates via offset when files exceed the chunk size (default 16 MiB)
// or when the server returns Truncated=true.
func (s *Sandbox) ReadFile(ctx context.Context, path string, opts ...FileReadOption) ([]byte, error) {
	cfg := fileReadConfig{
		chunkSize: DefaultFileReadChunkBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.chunkSize <= 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("chunk_size must be a positive integer, got %d", cfg.chunkSize))
	}
	if cfg.maxBytes != nil {
		if *cfg.maxBytes < 0 {
			return nil, newInvalidArgumentError(fmt.Sprintf("max_bytes must be non-negative, got %d", *cfg.maxBytes))
		}
		if *cfg.maxBytes == 0 {
			return []byte{}, nil
		}
	}

	var cursor uint64
	if cfg.offset != nil {
		cursor = *cfg.offset
	}

	var chunks [][]byte
	totalRead := 0

	for {
		var reqMax int
		if cfg.maxBytes != nil {
			remaining := *cfg.maxBytes - totalRead
			if remaining <= 0 {
				break
			}
			reqMax = remaining
			if reqMax > cfg.chunkSize {
				reqMax = cfg.chunkSize
			}
		} else {
			reqMax = cfg.chunkSize
		}

		var readOpts []FileReadOption
		if cursor > 0 || cfg.offset != nil {
			readOpts = append(readOpts, WithOffset(cursor))
		}
		readOpts = append(readOpts, WithMaxBytes(reqMax))

		res, err := s.ReadFileInfo(ctx, path, readOpts...)
		if err != nil {
			return nil, err
		}
		if len(res.Data) > 0 {
			chunks = append(chunks, res.Data)
			totalRead += len(res.Data)
			cursor += uint64(len(res.Data))
		}

		if cfg.maxBytes != nil && totalRead >= *cfg.maxBytes {
			break
		}
		if !res.Truncated || len(res.Data) == 0 {
			break
		}
	}

	if len(chunks) == 0 {
		return []byte{}, nil
	}
	if len(chunks) == 1 {
		return chunks[0], nil
	}
	out := make([]byte, 0, totalRead)
	for _, ch := range chunks {
		out = append(out, ch...)
	}
	return out, nil
}

// ReadText reads a UTF-8 text file from path inside the sandbox.
func (s *Sandbox) ReadText(ctx context.Context, path string, opts ...FileReadOption) (string, error) {
	data, err := s.ReadFile(ctx, path, opts...)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

type fileWriteWire struct {
	Path       string  `json:"path"`
	ContentB64 string  `json:"content_b64"`
	Mode       *uint32 `json:"mode,omitempty"`
	CreateDirs bool    `json:"create_dirs"`
	Append     bool    `json:"append"`
}

// WriteFile writes raw bytes to path inside the sandbox (POST /v1/sandboxes/{id}/files/write).
//
// Payloads larger than the configured chunk size (default 16 MiB via DefaultFileWriteChunkBytes,
// configurable with WithWriteChunkSize) are split into sequential chunks using append=true
// on subsequent chunks.
func (s *Sandbox) WriteFile(ctx context.Context, path string, data []byte, opts ...FileWriteOption) (*FileWriteResult, error) {
	cfg := fileWriteConfig{
		createDirs: true,
		chunkSize:  DefaultFileWriteChunkBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.chunkSize <= 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("chunk_size must be a positive integer, got %d", cfg.chunkSize))
	}
	if cfg.timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", cfg.timeout))
	}

	route, edgeID := s.sandboxRoute(routeSandboxFileWrite)
	sendChunk := func(chunk []byte, appendFlag bool) (*FileWriteResult, error) {
		payload := fileWriteWire{
			Path:       path,
			ContentB64: base64.StdEncoding.EncodeToString(chunk),
			Mode:       cfg.mode,
			CreateDirs: cfg.createDirs,
			Append:     appendFlag,
		}
		var meta responseTelemetry
		reqOpts := requestOptions{
			body:          payload,
			defaultEdgeID: edgeID,
			telemetry:     &meta,
		}
		if cfg.explicitTime && cfg.timeout > 0 {
			reqOpts.opTimeout = cfg.timeout
			reqOpts.explicitTimeout = true
			reqOpts.addGrace = true
		}
		var out FileWriteResult
		if err := s.client.doJSON(ctx, http.MethodPost, route, reqOpts, &out); err != nil {
			return nil, err
		}
		s.noteDataOpTelemetry(meta)
		return &out, nil
	}

	if len(data) <= cfg.chunkSize {
		return sendChunk(data, cfg.append)
	}

	var totalWritten uint64
	lastPath := path
	for offset := 0; offset < len(data); offset += cfg.chunkSize {
		end := offset + cfg.chunkSize
		if end > len(data) {
			end = len(data)
		}
		appendFlag := true
		if offset == 0 {
			appendFlag = cfg.append
		}
		res, err := sendChunk(data[offset:end], appendFlag)
		if err != nil {
			return nil, err
		}
		lastPath = res.Path
		totalWritten += res.BytesWritten
	}
	return &FileWriteResult{
		Path:         lastPath,
		BytesWritten: totalWritten,
	}, nil
}

// ListFiles lists directory entries at path inside the sandbox (POST /v1/sandboxes/{id}/files/list).
func (s *Sandbox) ListFiles(ctx context.Context, path string) (*FileListResult, error) {
	route, edgeID := s.sandboxRoute(routeSandboxFileList)
	var out FileListResult
	var meta responseTelemetry
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          map[string]string{"path": path},
		defaultEdgeID: edgeID,
		telemetry:     &meta,
	}, &out); err != nil {
		return nil, err
	}
	if out.Entries == nil {
		out.Entries = []FileEntry{}
	}
	s.noteDataOpTelemetry(meta)
	return &out, nil
}

// StatFile inspects file or directory metadata at path inside the sandbox
// (POST /v1/sandboxes/{id}/files/stat).
func (s *Sandbox) StatFile(ctx context.Context, path string) (*FileStatResult, error) {
	route, edgeID := s.sandboxRoute(routeSandboxFileStat)
	var out FileStatResult
	var meta responseTelemetry
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          map[string]string{"path": path},
		defaultEdgeID: edgeID,
		telemetry:     &meta,
	}, &out); err != nil {
		return nil, err
	}
	s.noteDataOpTelemetry(meta)
	return &out, nil
}

type fileDeleteWire struct {
	Path      string `json:"path"`
	Recursive bool   `json:"recursive"`
}

// DeleteFile deletes a file or directory inside the sandbox (POST /v1/sandboxes/{id}/files/delete).
func (s *Sandbox) DeleteFile(ctx context.Context, path string, recursive bool) (*FileDeleteResult, error) {
	route, edgeID := s.sandboxRoute(routeSandboxFileDelete)
	var out FileDeleteResult
	var meta responseTelemetry
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          fileDeleteWire{Path: path, Recursive: recursive},
		defaultEdgeID: edgeID,
		telemetry:     &meta,
	}, &out); err != nil {
		return nil, err
	}
	s.noteDataOpTelemetry(meta)
	return &out, nil
}

// ListModifiedFiles lists all files added, modified, or deleted in the sandbox's
// OverlayFS upperdir (GET /v1/sandboxes/{id}/diff_files).
func (s *Sandbox) ListModifiedFiles(ctx context.Context) ([]ModifiedFileEntry, error) {
	route, edgeID := s.sandboxRoute(routeSandboxDiffFiles)
	var resp listModifiedFilesResponse
	var meta responseTelemetry
	if err := s.client.doJSON(ctx, http.MethodGet, route, requestOptions{
		opTimeout:     DefaultExecTimeout,
		addGrace:      true,
		defaultEdgeID: edgeID,
		telemetry:     &meta,
	}, &resp); err != nil {
		return nil, err
	}
	s.noteDataOpTelemetry(meta)
	if resp.Files == nil {
		return []ModifiedFileEntry{}, nil
	}
	return resp.Files, nil
}
