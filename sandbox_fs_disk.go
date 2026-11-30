package stratabox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// UploadFilePath streams a local file from disk into remotePath inside the sandbox
// using sequential chunked WriteFile calls.
func (s *Sandbox) UploadFilePath(ctx context.Context, localPath, remotePath string, opts ...FileWriteOption) (*FileWriteResult, error) {
	if strings.TrimSpace(localPath) == "" {
		return nil, newInvalidArgumentError("localPath must not be empty")
	}
	if strings.TrimSpace(remotePath) == "" {
		return nil, newInvalidArgumentError("remotePath must not be empty")
	}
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

	f, err := os.Open(localPath)
	if err != nil {
		return nil, fmt.Errorf("stratabox: open local file %q: %w", localPath, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stratabox: stat local file %q: %w", localPath, err)
	}
	if info.IsDir() {
		return nil, newInvalidArgumentError(fmt.Sprintf("local path %q is a directory", localPath))
	}

	buf := make([]byte, cfg.chunkSize)
	var totalWritten uint64
	lastPath := remotePath
	chunkIndex := 0

	buildChunkOpts := func(appendMode bool) []FileWriteOption {
		co := []FileWriteOption{
			WithCreateDirs(cfg.createDirs),
			WithAppend(appendMode),
			WithWriteChunkSize(cfg.chunkSize),
		}
		if cfg.mode != nil {
			co = append(co, WithFileMode(*cfg.mode))
		}
		if cfg.explicitTime {
			co = append(co, WithFileTimeout(cfg.timeout))
		}
		return co
	}

	for {
		n, readErr := io.ReadFull(f, buf)
		if n > 0 {
			appendMode := cfg.append
			if chunkIndex > 0 {
				appendMode = true
			}
			res, err := s.WriteFile(ctx, remotePath, buf[:n], buildChunkOpts(appendMode)...)
			if err != nil {
				return nil, err
			}
			lastPath = res.Path
			totalWritten += res.BytesWritten
			chunkIndex++
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			if chunkIndex == 0 {
				res, err := s.WriteFile(ctx, remotePath, []byte{}, buildChunkOpts(cfg.append)...)
				if err != nil {
					return nil, err
				}
				lastPath = res.Path
				totalWritten += res.BytesWritten
			}
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("stratabox: read local file %q: %w", localPath, readErr)
		}
	}

	return &FileWriteResult{
		Path:         lastPath,
		BytesWritten: totalWritten,
	}, nil
}

// DownloadFilePath streams remotePath from the sandbox directly to localPath on disk.
// The local file is created only after the first remote read succeeds, so a missing
// remote file does not create a local file.
func (s *Sandbox) DownloadFilePath(ctx context.Context, remotePath, localPath string, opts ...FileReadOption) (int64, error) {
	if strings.TrimSpace(remotePath) == "" {
		return 0, newInvalidArgumentError("remotePath must not be empty")
	}
	if strings.TrimSpace(localPath) == "" {
		return 0, newInvalidArgumentError("localPath must not be empty")
	}
	cfg := fileReadConfig{
		chunkSize: DefaultFileReadChunkBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.chunkSize <= 0 {
		return 0, newInvalidArgumentError(fmt.Sprintf("chunk_size must be a positive integer, got %d", cfg.chunkSize))
	}

	first, err := s.ReadFileInfo(ctx, remotePath, WithMaxBytes(cfg.chunkSize))
	if err != nil {
		return 0, err
	}

	if parent := filepath.Dir(localPath); parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return 0, fmt.Errorf("stratabox: create parent directory %q: %w", parent, err)
		}
	}

	f, err := os.Create(localPath)
	if err != nil {
		return 0, fmt.Errorf("stratabox: create local file %q: %w", localPath, err)
	}

	var totalBytes int64
	var cursor uint64
	res := first

	for {
		if len(res.Data) > 0 {
			n, writeErr := f.Write(res.Data)
			if writeErr != nil {
				_ = f.Close()
				return totalBytes, fmt.Errorf("stratabox: write local file %q: %w", localPath, writeErr)
			}
			totalBytes += int64(n)
			cursor += uint64(len(res.Data))
		}
		if !res.Truncated || len(res.Data) == 0 {
			break
		}
		res, err = s.ReadFileInfo(ctx, remotePath, WithOffset(cursor), WithMaxBytes(cfg.chunkSize))
		if err != nil {
			_ = f.Close()
			return totalBytes, err
		}
	}

	if err := f.Close(); err != nil {
		return totalBytes, fmt.Errorf("stratabox: close local file %q: %w", localPath, err)
	}
	return totalBytes, nil
}
