package stratabox

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// encodeLayerIDPath preserves ASCII alphanumerics and "-_.~/:" while
// percent-encoding all other bytes in a layer ID path segment.
func encodeLayerIDPath(layerID string) (string, error) {
	clean := strings.TrimSpace(layerID)
	clean = strings.TrimLeft(clean, "/")
	if clean == "" {
		return "", newInvalidArgumentError("layer_id must not be empty")
	}
	var b strings.Builder
	b.Grow(len(clean))
	for i := 0; i < len(clean); i++ {
		ch := clean[i]
		isSafe := (ch >= 'a' && ch <= 'z') ||
			(ch >= 'A' && ch <= 'Z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '-' || ch == '_' || ch == '.' || ch == '~' || ch == '/' || ch == ':'
		if isSafe {
			b.WriteByte(ch)
		} else {
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return fmt.Sprintf(routeLayerByID, b.String()), nil
}

// ListLayers lists immutable layers available across healthy edges (GET /v1/layers).
func (c *Client) ListLayers(ctx context.Context, filter *ListLayersFilter) ([]LayerInfo, error) {
	q := url.Values{}
	if filter != nil {
		if filter.Kind != "" {
			norm, err := ParseLayerKind(string(filter.Kind))
			if err != nil {
				return nil, err
			}
			q.Set("kind", string(norm))
		}
		if filter.Prefix != "" {
			q.Set("prefix", filter.Prefix)
		}
	}
	var resp listLayersResponse
	if err := c.doJSON(ctx, http.MethodGet, routeLayers, requestOptions{query: q}, &resp); err != nil {
		return nil, err
	}
	if resp.Layers == nil {
		return []LayerInfo{}, nil
	}
	return resp.Layers, nil
}

// GetLayer fetches metadata for a single immutable layer (GET /v1/layers/{id}).
func (c *Client) GetLayer(ctx context.Context, layerID string) (*LayerInfo, error) {
	path, err := encodeLayerIDPath(layerID)
	if err != nil {
		return nil, err
	}
	var out LayerInfo
	if err := c.doJSON(ctx, http.MethodGet, path, requestOptions{}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// LayerExists checks whether an immutable layer exists via HEAD /v1/layers/{id}.
// Returns (false, nil) when the server responds with 404 NOT_FOUND.
func (c *Client) LayerExists(ctx context.Context, layerID string) (bool, error) {
	path, err := encodeLayerIDPath(layerID)
	if err != nil {
		return false, err
	}
	err = c.doJSON(ctx, http.MethodHead, path, requestOptions{}, nil)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// DeleteLayer deletes an immutable layer across healthy edges (DELETE /v1/layers/{id}).
func (c *Client) DeleteLayer(ctx context.Context, layerID string) (*DeleteLayerResult, error) {
	path, err := encodeLayerIDPath(layerID)
	if err != nil {
		return nil, err
	}
	var out DeleteLayerResult
	if err := c.doJSON(ctx, http.MethodDelete, path, requestOptions{}, &out); err != nil {
		return nil, err
	}
	if out.DeletedEdges == nil {
		out.DeletedEdges = []string{}
	}
	return &out, nil
}

// UploadLayerDir packs a local directory into a deterministic .tar.gz archive
// and uploads it as an immutable layer (POST /v1/layers).
func (c *Client) UploadLayerDir(ctx context.Context, layerID, dirPath string, opts ...UploadLayerOption) (*LayerInfo, error) {
	if strings.TrimSpace(layerID) == "" {
		return nil, newInvalidArgumentError("layer_id must not be empty")
	}
	archiveBytes, err := PackDirToTarGz(dirPath)
	if err != nil {
		return nil, err
	}
	return c.UploadLayerArchive(ctx, layerID, archiveBytes, opts...)
}

// UploadLayerArchive uploads raw .tar or .tar.gz archive bytes as an immutable
// layer (POST /v1/layers).
func (c *Client) UploadLayerArchive(ctx context.Context, layerID string, archiveBytes []byte, opts ...UploadLayerOption) (*LayerInfo, error) {
	if strings.TrimSpace(layerID) == "" {
		return nil, newInvalidArgumentError("layer_id must not be empty")
	}
	cfg := uploadLayerConfig{
		kind:      LayerKindWorkspace,
		format:    LayerFormatRootfsTar,
		overwrite: true,
		timeout:   DefaultCreateTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	kind, err := ParseLayerKind(string(cfg.kind))
	if err != nil {
		return nil, err
	}
	if cfg.timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("upload timeout must be non-negative, got %s", cfg.timeout))
	}

	payload := uploadLayerWire{
		LayerID:    layerID,
		Kind:       kind,
		ArchiveB64: base64.StdEncoding.EncodeToString(archiveBytes),
		Overwrite:  cfg.overwrite,
	}
	var out LayerInfo
	err = c.doJSON(ctx, http.MethodPost, routeLayers, requestOptions{
		body:            payload,
		opTimeout:       cfg.timeout,
		explicitTimeout: cfg.explicitTime,
		addGrace:        true,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ImportOCILayer imports an OCI image ("docker:<ref>", local OCI dir, or tarball on edge host)
// as an immutable base layer (POST /v1/layers/import_oci).
func (c *Client) ImportOCILayer(ctx context.Context, req *ImportOCILayerRequest) (*LayerInfo, error) {
	if req == nil {
		return nil, newInvalidArgumentError("ImportOCILayerRequest must not be nil")
	}
	if strings.TrimSpace(req.LayerID) == "" {
		return nil, newInvalidArgumentError("layer_id must not be empty")
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		return nil, newInvalidArgumentError("source must not be empty")
	}
	if req.Timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
	}

	overwrite := true
	if req.Overwrite != nil {
		overwrite = *req.Overwrite
	}
	pullIfMissing := true
	if req.PullIfMissing != nil {
		pullIfMissing = *req.PullIfMissing
	}

	opTimeout := DefaultLayerUploadTimeout
	explicitTimeout := false
	if req.Timeout > 0 {
		opTimeout = req.Timeout
		explicitTimeout = true
	}

	payload := importOCILayerWire{
		LayerID:       req.LayerID,
		Source:        source,
		ImageRef:      req.ImageRef,
		MultiDevice:   req.MultiDevice,
		Overwrite:     overwrite,
		PullIfMissing: pullIfMissing,
	}
	var out LayerInfo
	if err := c.doJSON(ctx, http.MethodPost, routeLayersImportOCI, requestOptions{
		body:            payload,
		opTimeout:       opTimeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
	}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func resolveStreamUploadParams(layerID string, opts []UploadLayerOption) (url.Values, uploadLayerConfig, error) {
	if strings.TrimSpace(layerID) == "" {
		return nil, uploadLayerConfig{}, newInvalidArgumentError("layer_id must not be empty")
	}
	cfg := uploadLayerConfig{
		kind:      LayerKindWorkspace,
		format:    LayerFormatRootfsTar,
		overwrite: true,
		timeout:   DefaultLayerUploadTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	kind, err := ParseLayerKind(string(cfg.kind))
	if err != nil {
		return nil, uploadLayerConfig{}, err
	}
	normFormat := strings.ToLower(strings.TrimSpace(cfg.format))
	if normFormat != LayerFormatRootfsTar && normFormat != LayerFormatOCITar {
		return nil, uploadLayerConfig{}, newInvalidArgumentError(
			fmt.Sprintf("format must be %q or %q, got %q", LayerFormatRootfsTar, LayerFormatOCITar, cfg.format),
		)
	}
	if cfg.timeout < 0 {
		return nil, uploadLayerConfig{}, newInvalidArgumentError(fmt.Sprintf("upload timeout must be non-negative, got %s", cfg.timeout))
	}

	q := url.Values{}
	q.Set("layer_id", layerID)
	q.Set("kind", string(kind))
	q.Set("format", normFormat)
	if cfg.overwrite {
		q.Set("overwrite", "true")
	} else {
		q.Set("overwrite", "false")
	}
	return q, cfg, nil
}

// UploadLayerStream streams a .tar/.tar.gz or OCI tar archive directly from body
// to POST /v1/layers/upload without buffering the archive into memory.
//
// Because an arbitrary io.Reader cannot be rewound, UploadLayerStream does not
// retry failed requests. Use UploadLayerFile when automatic retries are needed.
func (c *Client) UploadLayerStream(ctx context.Context, layerID string, body io.Reader, opts ...UploadLayerOption) (*LayerInfo, error) {
	if body == nil {
		return nil, newInvalidArgumentError("stream body reader must not be nil")
	}
	q, cfg, err := resolveStreamUploadParams(layerID, opts)
	if err != nil {
		return nil, err
	}

	var out LayerInfo
	err = c.doStreamJSON(ctx, http.MethodPost, routeLayersUpload, streamRequestOptions{
		query:       q,
		contentType: "application/octet-stream",
		bodyFactory: func() (io.ReadCloser, int64, error) {
			if rc, ok := body.(io.ReadCloser); ok {
				return rc, -1, nil
			}
			return io.NopCloser(body), -1, nil
		},
		opTimeout:       cfg.timeout,
		explicitTimeout: cfg.explicitTime,
		addGrace:        true,
		maxRetries:      0,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// UploadLayerFile streams a local .tar/.tar.gz or OCI tar file from disk to
// POST /v1/layers/upload with retry support on transient 429/503 responses.
func (c *Client) UploadLayerFile(ctx context.Context, layerID, filePath string, opts ...UploadLayerOption) (*LayerInfo, error) {
	if strings.TrimSpace(filePath) == "" {
		return nil, newInvalidArgumentError("file path must not be empty")
	}
	q, cfg, err := resolveStreamUploadParams(layerID, opts)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("stratabox: stat layer archive %q: %w", filePath, err)
	}
	if info.IsDir() {
		return nil, newInvalidArgumentError(fmt.Sprintf("source path %q must be a file, not a directory", filePath))
	}

	var out LayerInfo
	err = c.doStreamJSON(ctx, http.MethodPost, routeLayersUpload, streamRequestOptions{
		query:       q,
		contentType: "application/octet-stream",
		bodyFactory: func() (io.ReadCloser, int64, error) {
			f, openErr := os.Open(filePath)
			if openErr != nil {
				return nil, -1, fmt.Errorf("stratabox: open layer archive %q: %w", filePath, openErr)
			}
			st, statErr := f.Stat()
			if statErr != nil {
				_ = f.Close()
				return nil, -1, fmt.Errorf("stratabox: stat layer archive %q: %w", filePath, statErr)
			}
			return f, st.Size(), nil
		},
		opTimeout:       cfg.timeout,
		explicitTimeout: cfg.explicitTime,
		addGrace:        true,
		maxRetries:      c.maxRetries,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}
