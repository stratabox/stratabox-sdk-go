package stratabox

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

type batchFileWriteWire struct {
	Files   []fileWriteWire `json:"files,omitempty"`
	TarB64  string          `json:"tar_b64,omitempty"`
	DestDir string          `json:"dest_dir,omitempty"`
}

// WriteFiles writes multiple files in a single HTTP request
// (POST /v1/sandboxes/{id}/files/batch_write).
func (s *Sandbox) WriteFiles(ctx context.Context, files map[string][]byte, opts ...FileWriteOption) (*BatchFileWriteResult, error) {
	cfg := fileWriteConfig{
		createDirs: true,
		timeout:    DefaultExecTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", cfg.timeout))
	}

	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	entries := make([]fileWriteWire, 0, len(paths))
	for _, p := range paths {
		entries = append(entries, fileWriteWire{
			Path:       p,
			ContentB64: base64.StdEncoding.EncodeToString(files[p]),
			Mode:       cfg.mode,
			CreateDirs: cfg.createDirs,
			Append:     cfg.append,
		})
	}

	route, edgeID := s.sandboxRoute(routeSandboxFilesBatch)
	var out BatchFileWriteResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:            batchFileWriteWire{Files: entries},
		opTimeout:       cfg.timeout,
		explicitTimeout: cfg.explicitTime,
		addGrace:        true,
		defaultEdgeID:   edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// UploadTar extracts raw .tar or .tar.gz archive bytes into destDir inside the sandbox
// (POST /v1/sandboxes/{id}/files/batch_write). If destDir is empty, defaults to "/workspace".
func (s *Sandbox) UploadTar(ctx context.Context, archiveBytes []byte, destDir string) (*BatchFileWriteResult, error) {
	if destDir == "" {
		destDir = "/workspace"
	}
	payload := batchFileWriteWire{
		TarB64:  base64.StdEncoding.EncodeToString(archiveBytes),
		DestDir: destDir,
	}
	route, edgeID := s.sandboxRoute(routeSandboxFilesBatch)
	var out BatchFileWriteResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:          payload,
		opTimeout:     DefaultExecTimeout,
		addGrace:      true,
		defaultEdgeID: edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// UploadDir packs localDir into a .tar.gz archive and extracts it into destDir inside the sandbox.
func (s *Sandbox) UploadDir(ctx context.Context, localDir, destDir string) (*BatchFileWriteResult, error) {
	archiveBytes, err := PackDirToTarGz(localDir)
	if err != nil {
		return nil, err
	}
	return s.UploadTar(ctx, archiveBytes, destDir)
}

type downloadTarWire struct {
	SourceDir string `json:"source_dir"`
}

// DownloadTar downloads sourceDir from the sandbox as a tar.gz archive payload
// (POST /v1/sandboxes/{id}/files/download_tar).
func (s *Sandbox) DownloadTar(ctx context.Context, sourceDir string, opts ...DownloadTarOption) (*DownloadTarResult, error) {
	if strings.TrimSpace(sourceDir) == "" {
		return nil, newInvalidArgumentError("source_dir must not be empty")
	}
	cfg := downloadTarConfig{
		timeout: DefaultExecTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", cfg.timeout))
	}

	route, edgeID := s.sandboxRoute(routeSandboxFilesDownloadTar)
	var out DownloadTarResult
	if err := s.client.doJSON(ctx, http.MethodPost, route, requestOptions{
		body:            downloadTarWire{SourceDir: sourceDir},
		opTimeout:       cfg.timeout,
		explicitTimeout: cfg.explicitTime,
		addGrace:        true,
		defaultEdgeID:   edgeID,
	}, &out); err != nil {
		return nil, err
	}
	s.noteActiveDataOp()
	return &out, nil
}

// DownloadDir downloads sourceDir from the sandbox via DownloadTar and extracts
// it into destDir using SafeExtractTarBytes.
func (s *Sandbox) DownloadDir(ctx context.Context, sourceDir, destDir string, opts ...DownloadTarOption) (*DownloadTarResult, error) {
	if strings.TrimSpace(sourceDir) == "" {
		return nil, newInvalidArgumentError("source_dir must not be empty")
	}
	if strings.TrimSpace(destDir) == "" {
		return nil, newInvalidArgumentError("dest_dir must not be empty")
	}
	res, err := s.DownloadTar(ctx, sourceDir, opts...)
	if err != nil {
		return nil, err
	}
	raw, err := res.TarBytes()
	if err != nil {
		return nil, err
	}
	if err := SafeExtractTarBytes(raw, destDir); err != nil {
		return nil, err
	}
	return res, nil
}
