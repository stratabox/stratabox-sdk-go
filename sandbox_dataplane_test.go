package stratabox

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDataPlaneLayersStreamingChunkingAndSnapshots(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-01-uvm-11223344aabbccdd"
	goodArchive := buildTestTar(t, true, []tarSpecEntry{
		{typeflag: tar.TypeDir, name: "logs", mode: 0o755},
		{typeflag: tar.TypeReg, name: "logs/out.txt", data: []byte("TAR_DL_OK\n"), mode: 0o644},
		{typeflag: tar.TypeReg, name: "script.sh", data: []byte("#!/bin/sh\necho hi\n"), mode: 0o755},
	})

	var (
		mu              sync.Mutex
		filesStore      = map[string][]byte{}
		writeAppends    []bool
		killedStreams   []StreamKillRequest
		uploadAttempts  atomic.Int32
		streamPollCount atomic.Int32
	)
	const serverReadCap = 700

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			writeJSON(w, http.StatusOK, sampleSandboxInfo(sbxID, BackendMicroVM, SandboxStateRunning))

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/exec":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			writeJSON(w, http.StatusOK, ExecResult{
				ExitCode: 0,
				Stdout:   fmt.Sprintf("timeout_ms=%.0f", req["timeout_ms"].(float64)),
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/pause":
			writeJSON(w, http.StatusOK, PauseResult{SandboxID: sbxID, State: SandboxStatePaused, ReclaimedBytes: 1024})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/download_tar":
			var req map[string]string
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["source_dir"] != "/workspace/out" {
				writeJSON(w, http.StatusNotFound, map[string]any{"code": "NOT_FOUND", "message": "missing dir"})
				return
			}
			writeJSON(w, http.StatusOK, DownloadTarResult{
				TarB64:     base64.StdEncoding.EncodeToString(goodArchive),
				FileCount:  2,
				TotalBytes: uint64(len(goodArchive)),
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/write":
			var req struct {
				Path       string `json:"path"`
				ContentB64 string `json:"content_b64"`
				Append     bool   `json:"append"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			raw, _ := base64.StdEncoding.DecodeString(req.ContentB64)
			mu.Lock()
			writeAppends = append(writeAppends, req.Append)
			if req.Append {
				filesStore[req.Path] = append(filesStore[req.Path], raw...)
			} else {
				cp := make([]byte, len(raw))
				copy(cp, raw)
				filesStore[req.Path] = cp
			}
			mu.Unlock()
			writeJSON(w, http.StatusOK, FileWriteResult{Path: req.Path, BytesWritten: uint64(len(raw))})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/read":
			var req struct {
				Path     string  `json:"path"`
				Offset   *uint64 `json:"offset"`
				MaxBytes *int    `json:"max_bytes"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			data, ok := filesStore[req.Path]
			mu.Unlock()
			if !ok {
				writeJSON(w, http.StatusNotFound, map[string]any{"code": "NOT_FOUND", "message": "file not found"})
				return
			}
			off := 0
			if req.Offset != nil {
				off = int(*req.Offset)
			}
			if off > len(data) {
				off = len(data)
			}
			limit := serverReadCap
			if req.MaxBytes != nil && *req.MaxBytes < limit {
				limit = *req.MaxBytes
			}
			end := off + limit
			if end > len(data) {
				end = len(data)
			}
			slice := data[off:end]
			writeJSON(w, http.StatusOK, map[string]any{
				"path":        req.Path,
				"content_b64": base64.StdEncoding.EncodeToString(slice),
				"size_bytes":  len(slice),
				"truncated":   end < len(data),
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/stream/start":
			writeJSON(w, http.StatusOK, StreamStartResult{StreamID: "st-99", SessionID: "default"})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/stream/poll":
			n := streamPollCount.Add(1)
			b64 := base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("chunk-%d\n", n)))
			writeJSON(w, http.StatusOK, map[string]any{
				"stream_id": "st-99",
				"done":      false,
				"frames": []map[string]any{
					{"seq": n, "channel": "stdout", "data_b64": b64, "eof": false},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/stream/kill":
			var req StreamKillRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			killedStreams = append(killedStreams, req)
			mu.Unlock()
			writeJSON(w, http.StatusOK, StreamKillResult{StreamID: req.StreamID, Killed: true})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/import_oci":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["overwrite"] != true || req["pull_if_missing"] != true || req["multi_device"] != true {
				t.Errorf("unexpected import_oci body: %+v", req)
			}
			writeJSON(w, http.StatusOK, LayerInfo{
				LayerID:   req["layer_id"].(string),
				Kind:      LayerKindBase,
				SizeBytes: 2048,
				SHA256:    strings.Repeat("c", 64),
				EdgeIDs:   []string{"edge-01"},
				OCIConfig: &OCIRuntimeConfig{WorkingDir: "/testbed", Env: map[string]string{"LANG": "C.UTF-8"}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers/upload":
			q := r.URL.Query()
			if r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Errorf("expected application/octet-stream, got %q", r.Header.Get("Content-Type"))
			}
			raw, _ := io.ReadAll(r.Body)
			if q.Get("layer_id") == "base:retry-file" && uploadAttempts.Add(1) == 1 {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"code": "RESOURCE_EXHAUSTED", "message": "busy"})
				return
			}
			if q.Get("overwrite") == "false" && q.Get("layer_id") == "base:conflict" {
				writeJSON(w, http.StatusConflict, map[string]any{"code": "ALREADY_EXISTS", "message": "exists"})
				return
			}
			sum := sha256.Sum256(raw)
			info := LayerInfo{
				LayerID:   q.Get("layer_id"),
				Kind:      LayerKind(q.Get("kind")),
				SizeBytes: uint64(len(raw)),
				SHA256:    hex.EncodeToString(sum[:]),
				EdgeIDs:   []string{"edge-01"},
			}
			if q.Get("format") == LayerFormatOCITar {
				info.OCIConfig = &OCIRuntimeConfig{WorkingDir: "/app", Env: map[string]string{"PYTHONUNBUFFERED": "1"}}
			}
			writeJSON(w, http.StatusOK, info)

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/snapshots":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			writeJSON(w, http.StatusOK, CreateSnapshotResult{
				Snapshot: SnapshotInfo{
					SnapshotID:      "snap-01",
					SourceSandboxID: sbxID,
					EdgeID:          "edge-01",
					Backend:         BackendMicroVM,
					SnapshotKind:    SnapshotKind(req["snapshot_kind"].(string)),
					MemSizeBytes:    256 * 1024 * 1024,
					MemoryLimitMB:   256,
					CPUCoresLimit:   2,
					CreatedAtMS:     1700000000000,
					Labels:          map[string]string{"step": "1"},
				},
				DurationMS: 18,
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/snapshots":
			writeJSON(w, http.StatusOK, map[string]any{
				"snapshots": []SnapshotInfo{{SnapshotID: "snap-01", SourceSandboxID: sbxID, EdgeID: "edge-01", Backend: BackendMicroVM, SnapshotKind: SnapshotKindFull}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/snapshots/snap-01":
			writeJSON(w, http.StatusOK, SnapshotInfo{SnapshotID: "snap-01", SourceSandboxID: sbxID, EdgeID: "edge-01", Backend: BackendMicroVM, SnapshotKind: SnapshotKindFull})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshots/snap-01/clone":
			writeJSON(w, http.StatusOK, sampleSandboxInfo("stratabox-edge-01-uvm-99999999", BackendMicroVM, SandboxStateRunning))

		case r.Method == http.MethodDelete && r.URL.Path == "/v1/snapshots/snap-01":
			writeJSON(w, http.StatusOK, DeleteSnapshotResult{SnapshotID: "snap-01", Deleted: true})

		default:
			t.Errorf("unhandled request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	client := NewClient(srv.URL, WithMaxRetries(2), WithRetryBackoff(2*time.Millisecond, 10*time.Millisecond))
	sbx, err := client.RunMicroVM(ctx, &MicroVMRunArgs{BaseLayer: "base:microvm"})
	if err != nil {
		t.Fatal(err)
	}

	rZero, err := sbx.RunShell(ctx, "echo zero", WithExecTimeout(0))
	if err != nil || rZero.Stdout != fmt.Sprintf("timeout_ms=%d", DefaultExecTimeoutMS) {
		t.Fatalf("WithExecTimeout(0) got %+v, err=%v", rZero, err)
	}

	if _, err := sbx.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	dlRes, err := sbx.DownloadTar(ctx, "/workspace/out", WithDownloadTimeout(10*time.Second))
	if err != nil || dlRes.FileCount != 2 || sbx.State() != SandboxStateRunning {
		t.Fatalf("DownloadTar = %+v, state=%s, err=%v", dlRes, sbx.State(), err)
	}
	rawTar, err := dlRes.TarBytes()
	if err != nil || !bytes.Equal(rawTar, goodArchive) {
		t.Fatalf("TarBytes mismatch: len=%d err=%v", len(rawTar), err)
	}
	extractDest := filepath.Join(t.TempDir(), "out")
	if _, err := sbx.DownloadDir(ctx, "/workspace/out", extractDest); err != nil {
		t.Fatalf("DownloadDir failed: %v", err)
	}
	gotFile, err := os.ReadFile(filepath.Join(extractDest, "logs", "out.txt"))
	if err != nil || string(gotFile) != "TAR_DL_OK\n" {
		t.Fatalf("DownloadDir extracted file = %q, %v", gotFile, err)
	}
	if _, err := sbx.DownloadTar(ctx, "   "); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty source_dir expected ErrInvalidArgument, got %v", err)
	}

	large := make([]byte, 3*1024+17)
	for i := range large {
		large[i] = byte((i*37 + 3) % 256)
	}
	mu.Lock()
	writeAppends = nil
	mu.Unlock()
	wRes, err := sbx.WriteFile(ctx, "/workspace/large.bin", large, WithFileMode(0o755), WithWriteChunkSize(1024))
	if err != nil || wRes.BytesWritten != uint64(len(large)) {
		t.Fatalf("chunked WriteFile = %+v, %v", wRes, err)
	}
	mu.Lock()
	gotAppends := append([]bool(nil), writeAppends...)
	mu.Unlock()
	if !reflect.DeepEqual(gotAppends, []bool{false, true, true, true}) {
		t.Fatalf("chunked WriteFile appends = %v, want [false true true true]", gotAppends)
	}

	extra := bytes.Repeat([]byte("X"), 2500)
	mu.Lock()
	writeAppends = nil
	mu.Unlock()
	if _, err := sbx.WriteFile(ctx, "/workspace/large.bin", extra, WithAppend(true), WithWriteChunkSize(1024)); err != nil {
		t.Fatalf("append WriteFile failed: %v", err)
	}
	mu.Lock()
	gotAppends2 := append([]bool(nil), writeAppends...)
	mu.Unlock()
	if !reflect.DeepEqual(gotAppends2, []bool{true, true, true}) {
		t.Fatalf("append multi-chunk appends = %v, want [true true true]", gotAppends2)
	}

	fullExpected := append(append([]byte(nil), large...), extra...)
	gotFull, err := sbx.ReadFile(ctx, "/workspace/large.bin", WithReadChunkSize(1024))
	if err != nil || !bytes.Equal(gotFull, fullExpected) {
		t.Fatalf("paginated ReadFile mismatch: got %d bytes, want %d, err=%v", len(gotFull), len(fullExpected), err)
	}
	gotSlice, err := sbx.ReadFile(ctx, "/workspace/large.bin", WithOffset(100), WithMaxBytes(1800), WithReadChunkSize(1024))
	if err != nil || !bytes.Equal(gotSlice, fullExpected[100:1900]) {
		t.Fatalf("paginated ReadFile slice mismatch: len=%d err=%v", len(gotSlice), err)
	}
	gotEmptySlice, err := sbx.ReadFile(ctx, "/workspace/large.bin", WithMaxBytes(0))
	if err != nil || len(gotEmptySlice) != 0 {
		t.Fatalf("max_bytes=0 expected empty slice, got %d, %v", len(gotEmptySlice), err)
	}

	tmp := t.TempDir()
	srcDisk := filepath.Join(tmp, "src.bin")
	if err := os.WriteFile(srcDisk, large, 0o644); err != nil {
		t.Fatal(err)
	}
	if upF, err := sbx.UploadFilePath(ctx, srcDisk, "/workspace/disk.bin", WithWriteChunkSize(1024)); err != nil || upF.BytesWritten != uint64(len(large)) {
		t.Fatalf("UploadFilePath = %+v, %v", upF, err)
	}
	dstDisk := filepath.Join(tmp, "nested", "dst.bin")
	dlN, err := sbx.DownloadFilePath(ctx, "/workspace/disk.bin", dstDisk, WithReadChunkSize(1024))
	if err != nil || dlN != int64(len(large)) {
		t.Fatalf("DownloadFilePath = %d, %v", dlN, err)
	}
	gotDisk, _ := os.ReadFile(dstDisk)
	if !bytes.Equal(gotDisk, large) {
		t.Fatalf("DownloadFilePath content mismatch")
	}

	stray := filepath.Join(tmp, "stray.bin")
	if _, err := sbx.DownloadFilePath(ctx, "/workspace/does-not-exist", stray); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing remote DownloadFilePath expected ErrNotFound, got %v", err)
	}
	if _, statErr := os.Stat(stray); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("missing remote file created stray local file")
	}

	zeroSrc := filepath.Join(tmp, "zero.bin")
	_ = os.WriteFile(zeroSrc, nil, 0o644)
	if up0, err := sbx.UploadFilePath(ctx, zeroSrc, "/workspace/zero.bin"); err != nil || up0.BytesWritten != 0 {
		t.Fatalf("0-byte UploadFilePath = %+v, %v", up0, err)
	}
	zeroDst := filepath.Join(tmp, "zero_out.bin")
	if n0, err := sbx.DownloadFilePath(ctx, "/workspace/zero.bin", zeroDst); err != nil || n0 != 0 {
		t.Fatalf("0-byte DownloadFilePath = %d, %v", n0, err)
	}

	sk, err := sbx.StreamKill(ctx, "st-99")
	if err != nil || !sk.Killed {
		t.Fatalf("StreamKill default = %+v, %v", sk, err)
	}
	if _, err := sbx.StreamKill(ctx, "st-99", 15); err != nil {
		t.Fatalf("StreamKill SIGTERM: %v", err)
	}
	if _, err := sbx.StreamKill(ctx, ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty stream_id expected ErrInvalidArgument")
	}
	if _, err := sbx.StreamKill(ctx, "st-99", 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("signal=0 expected ErrInvalidArgument")
	}

	stopErr := errors.New("stop early")
	err = sbx.StreamShell(ctx, &StreamShellRequest{Cmd: "yes", WaitMS: 10}, func(f StreamFrame) error {
		return stopErr
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("StreamShell expected stopErr, got %v", err)
	}
	mu.Lock()
	killCount := len(killedStreams)
	mu.Unlock()
	if killCount < 3 || killedStreams[0].Signal != 9 || killedStreams[1].Signal != 15 {
		t.Fatalf("expected StreamKill calls (9, 15, cancel-9), got %+v", killedStreams)
	}

	imp, err := client.ImportOCILayer(ctx, &ImportOCILayerRequest{
		LayerID:     "base:py312",
		Source:      "docker:python:3.12-slim",
		ImageRef:    "python:3.12-slim",
		MultiDevice: true,
	})
	if err != nil || imp.OCIConfig == nil || imp.OCIConfig.WorkingDir != "/testbed" {
		t.Fatalf("ImportOCILayer = %+v, %v", imp, err)
	}

	pr, pw := io.Pipe()
	streamPayload := bytes.Repeat([]byte("OCI-BLOCK-"), 5000)
	go func() {
		for off := 0; off < len(streamPayload); off += 4096 {
			end := off + 4096
			if end > len(streamPayload) {
				end = len(streamPayload)
			}
			_, _ = pw.Write(streamPayload[off:end])
		}
		_ = pw.Close()
	}()
	streamInfo, err := client.UploadLayerStream(
		ctx,
		"base:streamed",
		pr,
		WithLayerKind(LayerKindBase),
		WithLayerFormat(LayerFormatOCITar),
		WithOverwrite(true),
	)
	if err != nil || streamInfo.SizeBytes != uint64(len(streamPayload)) || streamInfo.OCIConfig == nil || streamInfo.OCIConfig.WorkingDir != "/app" {
		t.Fatalf("UploadLayerStream = %+v, %v", streamInfo, err)
	}
	if _, err := client.UploadLayerStream(ctx, "base:badfmt", bytes.NewReader(nil), WithLayerFormat("zip")); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("bad format expected ErrInvalidArgument, got %v", err)
	}

	layerFile := filepath.Join(tmp, "layer.tar")
	if err := os.WriteFile(layerFile, streamPayload, 0o644); err != nil {
		t.Fatal(err)
	}
	fileInfo, err := client.UploadLayerFile(ctx, "base:retry-file", layerFile, WithLayerKind(LayerKindBase), WithLayerFormat(LayerFormatOCITar))
	if err != nil || fileInfo.SizeBytes != uint64(len(streamPayload)) || uploadAttempts.Load() != 2 || client.LastRetryCount() != 1 {
		t.Fatalf("UploadLayerFile retry = %+v, attempts=%d, lastRetry=%d, err=%v", fileInfo, uploadAttempts.Load(), client.LastRetryCount(), err)
	}
	if _, err := client.UploadLayerFile(ctx, "base:conflict", layerFile, WithOverwrite(false)); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("UploadLayerFile conflict expected ErrAlreadyExists, got %v", err)
	}

	createdSnap, err := sbx.CreateSnapshot(ctx, &CreateSnapshotRequest{
		SnapshotID:   "snap-01",
		SnapshotKind: SnapshotKindFull,
		KeepRunning:  Ptr(true),
		Labels:       map[string]string{"step": "1"},
	})
	if err != nil || createdSnap.Snapshot.SnapshotID != "snap-01" || createdSnap.DurationMS != 18 {
		t.Fatalf("CreateSnapshot = %+v, %v", createdSnap, err)
	}
	snaps, err := client.ListSnapshots(ctx)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("ListSnapshots = %+v, %v", snaps, err)
	}
	gotSnap, err := client.GetSnapshot(ctx, "snap-01")
	if err != nil || gotSnap.SnapshotID != "snap-01" {
		t.Fatalf("GetSnapshot = %+v, %v", gotSnap, err)
	}
	clonedSbx, err := client.CloneSnapshot(ctx, "snap-01", &CloneSnapshotRequest{
		RestoreMode: SnapshotRestoreModeUffd,
		QoSClass:    QoSLS,
	})
	if err != nil || clonedSbx.ID() != "stratabox-edge-01-uvm-99999999" {
		t.Fatalf("CloneSnapshot = %+v, %v", clonedSbx, err)
	}
	delSnap, err := client.DeleteSnapshot(ctx, "snap-01")
	if err != nil || !delSnap.Deleted {
		t.Fatalf("DeleteSnapshot = %+v, %v", delSnap, err)
	}
}
