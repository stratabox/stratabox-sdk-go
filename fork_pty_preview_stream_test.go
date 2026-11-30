package stratabox

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunArgsGpuModeKnowledgeCutoffAndBlockedRepos(t *testing.T) {
	t.Parallel()

	// Verify defaults across CreateSandboxRequest, ContainerRunArgs, MicroVMRunArgs, FullVMRunArgs.
	for name, build := range map[string]func() (*createSandboxWire, error){
		"CreateSandboxRequest": func() (*createSandboxWire, error) {
			w, _, _, err := (&CreateSandboxRequest{}).toWire()
			return w, err
		},
		"ContainerRunArgs": func() (*createSandboxWire, error) {
			w, _, _, err := (&ContainerRunArgs{}).toWire()
			return w, err
		},
		"MicroVMRunArgs": func() (*createSandboxWire, error) {
			w, _, _, err := (&MicroVMRunArgs{}).toWire()
			return w, err
		},
		"FullVMRunArgs": func() (*createSandboxWire, error) {
			w, _, _, err := (&FullVMRunArgs{}).toWire()
			return w, err
		},
	} {
		wire, err := build()
		if err != nil {
			t.Fatalf("%s default toWire: %v", name, err)
		}
		raw, _ := json.Marshal(wire)
		var doc map[string]any
		_ = json.Unmarshal(raw, &doc)
		if doc["gpu_mode"] != "none" {
			t.Fatalf("%s expected default gpu_mode='none', got %v", name, doc["gpu_mode"])
		}
		for _, omitted := range []string{"gpu_count", "knowledge_cutoff", "blocked_repos"} {
			if _, exists := doc[omitted]; exists {
				t.Fatalf("%s expected %q omitted by default, got %v", name, omitted, doc[omitted])
			}
		}
	}

	// Verify functional options & explicit fields across RunContainer / RunFullVM / CreateSandbox.
	var captured []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		captured = append(captured, body)

		info := sampleSandboxInfo("stratabox-edge-gpu-ctr-11223344", BackendContainer, SandboxStateRunning)
		info.GpuMode = GpuModeExclusiveMIG
		info.AllocatedGpus = []string{"MIG-GPU-0", "MIG-GPU-1"}
		info.KnowledgeCutoff = "2025-03-01"
		info.BlockedRepos = []string{"django/django", "https://github.com/pallets/flask.git"}
		info.RestoreMode = "uffd"
		writeJSON(w, http.StatusOK, info)
	}))
	defer srv.Close()

	client := NewClient(srv.URL)
	ctx := context.Background()

	sbx, err := client.RunContainer(
		ctx,
		&ContainerRunArgs{BaseLayer: "base:cuda"},
		WithGpuMode(GpuModeExclusiveMIG),
		WithGpuCount(2),
		WithKnowledgeCutoff(" 2025-03-01 "),
		WithBlockedRepos(" django/django ", "", "https://github.com/pallets/flask.git"),
	)
	if err != nil {
		t.Fatalf("RunContainer with GPU and cutoff options failed: %v", err)
	}

	if len(captured) != 1 {
		t.Fatalf("expected 1 create request, got %d", len(captured))
	}
	req := captured[0]
	if req["gpu_mode"] != "exclusive_mig" || req["gpu_count"] != float64(2) || req["knowledge_cutoff"] != "2025-03-01" {
		t.Fatalf("unexpected create payload: %+v", req)
	}
	wantRepos := []any{"django/django", "https://github.com/pallets/flask.git"}
	if !reflect.DeepEqual(req["blocked_repos"], wantRepos) {
		t.Fatalf("blocked_repos = %+v, want %+v", req["blocked_repos"], wantRepos)
	}

	info := sbx.Info()
	if info.GpuMode != GpuModeExclusiveMIG ||
		!reflect.DeepEqual(info.AllocatedGpus, []string{"MIG-GPU-0", "MIG-GPU-1"}) ||
		info.KnowledgeCutoff != "2025-03-01" ||
		!reflect.DeepEqual(info.BlockedRepos, []string{"django/django", "https://github.com/pallets/flask.git"}) ||
		info.RestoreMode != "uffd" {
		t.Fatalf("SandboxInfo policy fields mismatch: %+v", info)
	}
	// Mutating returned slice must not mutate Sandbox's internal state.
	info.AllocatedGpus[0] = "MUTATED"
	info.BlockedRepos[0] = "MUTATED"
	if sbx.Info().AllocatedGpus[0] != "MIG-GPU-0" || sbx.Info().BlockedRepos[0] != "django/django" {
		t.Fatalf("Sandbox.Info() did not deep-copy AllocatedGpus/BlockedRepos")
	}

	// Also verify CreateSandbox and RunFullVM aliases.
	if _, err := client.CreateSandbox(ctx, &CreateSandboxRequest{
		Backend:         BackendMicroVM,
		GpuMode:         GpuModeShared,
		GpuCount:        Ptr[uint32](1),
		KnowledgeCutoff: "2024-12-31T00:00:00Z",
		BlockedRepos:    []string{"org/secret"},
	}); err != nil {
		t.Fatalf("CreateSandbox failed: %v", err)
	}
	if _, err := client.RunFullVM(ctx, &FullVMRunArgs{GpuMode: GpuModeNone}); err != nil {
		t.Fatalf("RunFullVM failed: %v", err)
	}

	// Validation errors.
	if _, err := client.RunContainer(ctx, nil, WithGpuCount(0)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for gpu_count=0, got %v", err)
	}
	if _, err := client.RunContainer(ctx, nil, WithKnowledgeCutoff("   ")); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for whitespace knowledge_cutoff, got %v", err)
	}
	if _, err := client.RunContainer(ctx, &ContainerRunArgs{GpuMode: GpuMode("invalid")}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for invalid gpu_mode, got %v", err)
	}
}

func TestSnapshotsAndParallelUniverseFork(t *testing.T) {
	t.Parallel()

	const parentID = "stratabox-edge-01-uvm-parent001"
	var lastForkBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			info := sampleSandboxInfo(parentID, BackendMicroVM, SandboxStatePaused)
			writeJSON(w, http.StatusOK, info)

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+parentID+"/snapshots":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			writeJSON(w, http.StatusOK, CreateSnapshotResult{
				Snapshot: SnapshotInfo{
					SnapshotID:      "snap-client-01",
					SourceSandboxID: parentID,
					EdgeID:          "edge-01",
					Backend:         BackendMicroVM,
					SnapshotKind:    SnapshotKindFull,
				},
				DurationMS: 14,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshots/snap-client-01/clone":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["restore_mode"] != string(SnapshotRestoreUFFD) {
				t.Errorf("expected clone restore_mode=uffd, got %v", req["restore_mode"])
			}
			cloned := sampleSandboxInfo("stratabox-edge-01-uvm-cloned01", BackendMicroVM, SandboxStateRunning)
			cloned.RestoreMode = "uffd"
			writeJSON(w, http.StatusOK, cloned)

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+parentID+"/fork":
			_ = json.NewDecoder(r.Body).Decode(&lastForkBody)
			count := int(lastForkBody["count"].(float64))
			rm, _ := lastForkBody["restore_mode"].(string)
			if rm == "" {
				rm = "uffd"
			}
			clones := make([]SandboxInfo, count)
			for i := 0; i < count; i++ {
				cid := fmt.Sprintf("stratabox-edge-01-uvm-fork%04d", i)
				info := sampleSandboxInfo(cid, BackendMicroVM, SandboxStateRunning)
				info.RestoreMode = rm
				clones[i] = info
			}
			w.Header().Set("X-StrataBox-Placement-Retries", "2")
			writeJSON(w, http.StatusOK, ForkSandboxResponse{
				ParentID:   parentID,
				SnapshotID: "snap-fork-auto-1",
				Sandboxes:  clones,
				DurationMS: 19,
			})

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/exec"):
			writeJSON(w, http.StatusOK, ExecResult{ExitCode: 0, Stdout: "FORK_OK\n"})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/sandboxes/"):
			sid := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/")
			writeJSON(w, http.StatusOK, StopSandboxResult{SandboxID: sid, State: SandboxStateStopped})

		default:
			t.Errorf("unexpected route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL)
	ctx := context.Background()

	parent, err := client.RunMicroVM(ctx, nil)
	if err != nil {
		t.Fatalf("RunMicroVM: %v", err)
	}

	// Client.CreateSnapshot + Client.CloneSnapshot with SnapshotRestoreUFFD alias.
	snapRes, err := client.CreateSnapshot(ctx, parent.ID(), &CreateSnapshotRequest{
		SnapshotID:   "snap-client-01",
		SnapshotKind: SnapshotKindFull,
	})
	if err != nil || snapRes.Snapshot.SnapshotID != "snap-client-01" {
		t.Fatalf("Client.CreateSnapshot failed: %+v, %v", snapRes, err)
	}
	clonedSbx, err := client.CloneSnapshot(ctx, "snap-client-01", &CloneSnapshotRequest{
		RestoreMode: SnapshotRestoreUFFD,
	})
	if err != nil || clonedSbx.Info().RestoreMode != "uffd" {
		t.Fatalf("CloneSnapshot failed: %+v, %v", clonedSbx, err)
	}

	// Sandbox.Fork with options + SandboxGroup integration.
	clones, err := parent.Fork(
		ctx,
		3,
		WithForkRestoreMode(SnapshotRestoreUFFD),
		WithForkTTLSecs(600),
		WithForkAutoPauseIdleSecs(45),
		WithForkLabel("rollout", "batch-7"),
	)
	if err != nil {
		t.Fatalf("parent.Fork failed: %v", err)
	}
	if len(clones) != 3 {
		t.Fatalf("len(clones) = %d, want 3", len(clones))
	}
	if parent.State() != SandboxStateRunning {
		t.Fatalf("expected paused parent to noteActiveDataOp -> RUNNING, got %s", parent.State())
	}
	if lastForkBody["restore_mode"] != "uffd" ||
		lastForkBody["ttl_secs"] != float64(600) ||
		lastForkBody["auto_pause_idle_secs"] != float64(45) {
		t.Fatalf("unexpected fork wire payload: %+v", lastForkBody)
	}
	labelsMap, _ := lastForkBody["labels"].(map[string]any)
	if labelsMap["rollout"] != "batch-7" {
		t.Fatalf("unexpected fork labels: %+v", lastForkBody["labels"])
	}
	for i, c := range clones {
		if c.Info().RestoreMode != "uffd" || c.Info().PlacementRetries != 2 {
			t.Fatalf("clone[%d] info mismatch: %+v", i, c.Info())
		}
	}

	grp := NewSandboxGroup(clones...)
	execRes, err := grp.RunShellAll(ctx, &GroupExecRequest{Command: "echo FORK_OK"}, WithFailOnError(true))
	if err != nil || len(execRes) != 3 {
		t.Fatalf("NewSandboxGroup(clones...).RunShellAll failed: %v", err)
	}
	if err := grp.Close(); err != nil {
		t.Fatalf("grp.Close failed: %v", err)
	}

	// ForkRaw and Client.ForkSandbox.
	rawFork, err := parent.ForkRaw(ctx, ForkSandboxRequest{Count: 2, RestoreMode: SnapshotRestoreFile})
	if err != nil || rawFork.SnapshotID != "snap-fork-auto-1" || len(rawFork.Sandboxes) != 2 {
		t.Fatalf("ForkRaw failed: %+v, %v", rawFork, err)
	}
	forkGrp, err := rawFork.IntoGroup(client)
	if err != nil || forkGrp.Len() != 2 {
		t.Fatalf("ForkSandboxResponse.IntoGroup failed: %v", err)
	}
	_ = forkGrp.Close()

	// Validation: count outside 1..=128 and invalid restore_mode.
	if _, err := parent.Fork(ctx, 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for count=0, got %v", err)
	}
	if _, err := parent.Fork(ctx, 129); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for count=129, got %v", err)
	}
	if _, err := client.ForkSandbox(ctx, parent.ID(), ForkSandboxRequest{Count: 1, RestoreMode: "invalid"}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for bad restore_mode, got %v", err)
	}
}

func TestPreviewURLFormattingAndDomainResolution(t *testing.T) {
	const sbxID = "stratabox-edge-01-ctr-abcd1234"
	t.Setenv(EnvStrataBoxPreviewDomain, "")

	cDefault := NewClient("http://127.0.0.1:18080")
	sbx, err := newSandbox(cDefault, sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning))
	if err != nil {
		t.Fatal(err)
	}

	u1, err := sbx.PreviewURL(8000)
	if err != nil || u1 != "http://8000-"+sbxID+".sandbox.localhost:18080" {
		t.Fatalf("default PreviewURL = (%q, %v)", u1, err)
	}

	u2, err := sbx.PreviewURLWithDomain(8000, "sandbox.yourdomain.com")
	if err != nil || u2 != "https://8000-"+sbxID+".sandbox.yourdomain.com" {
		t.Fatalf("explicit domain PreviewURLWithDomain = (%q, %v)", u2, err)
	}

	u3, err := sbx.PreviewURLWithDomain(8000, ".sandbox.localhost/")
	if err != nil || u3 != "http://8000-"+sbxID+".sandbox.localhost:18080" {
		t.Fatalf("localhost PreviewURLWithDomain = (%q, %v)", u3, err)
	}

	u4, err := sbx.PreviewURLWithDomain(3000, "http://preview.dev.local:9090")
	if err != nil || u4 != "http://3000-"+sbxID+".preview.dev.local:9090" {
		t.Fatalf("scheme+port PreviewURLWithDomain = (%q, %v)", u4, err)
	}

	// Client-level WithPreviewDomain & STRATABOX_PREVIEW_DOMAIN resolution.
	t.Setenv(EnvStrataBoxPreviewDomain, "env.preview.internal")
	cEnv := NewClient("https://api.corp.internal")
	uEnv, err := cEnv.PreviewURL(sbxID, 5173)
	if err != nil || uEnv != "https://5173-"+sbxID+".env.preview.internal" {
		t.Fatalf("env PreviewURL = (%q, %v)", uEnv, err)
	}

	cOpt := NewClient("http://10.0.0.5:80", WithPreviewDomain("opt.preview.internal"))
	uOpt, err := cOpt.PreviewURL(sbxID, 8080)
	if err != nil || uOpt != "http://8080-"+sbxID+".opt.preview.internal" {
		t.Fatalf("WithPreviewDomain (default port 80 omitted) = (%q, %v)", uOpt, err)
	}

	if _, err := sbx.PreviewURL(0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for port=0, got %v", err)
	}
	if _, err := sbx.PreviewURL(70000); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for port=70000, got %v", err)
	}
	if _, err := sbx.PreviewURLWithDomain(8000, "   "); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for blank domain, got %v", err)
	}
}

func TestDirectEdgeHMACTicketAndZeroCopyFileStreaming(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-direct-ctr-99887766"
	hmacSecret := []byte("super-secret-edge-hmac-key")

	signTicket := func(id string, expMs uint64) string {
		mac := hmac.New(sha256.New, hmacSecret)
		fmt.Fprintf(mac, "%s:%d", id, expMs)
		return fmt.Sprintf("sbxt1.%s.%d.%s", id, expMs, hex.EncodeToString(mac.Sum(nil)))
	}
	verifyTicket := func(tok, wantID string) bool {
		parts := strings.Split(tok, ".")
		if len(parts) != 4 || parts[0] != "sbxt1" || parts[1] != wantID {
			return false
		}
		expMs, err := strconv.ParseUint(parts[2], 10, 64)
		if err != nil || uint64(time.Now().UnixMilli()) > expMs {
			return false
		}
		return hmac.Equal([]byte(tok), []byte(signTicket(wantID, expMs)))
	}

	var (
		mu            sync.Mutex
		edgeFiles     = map[string][]byte{}
		ticketMints   atomic.Int32
		edgeHits      atomic.Int32
		nextTicketTTL atomic.Int64
		failFirstEdge atomic.Bool
	)
	nextTicketTTL.Store(60_000)

	var gzipTarBuf bytes.Buffer
	gz := gzip.NewWriter(&gzipTarBuf)
	_, _ = gz.Write([]byte("RAW_TAR_GZ_STREAM_PAYLOAD"))
	_ = gz.Close()
	rawTarGzBytes := gzipTarBuf.Bytes()

	edgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		edgeHits.Add(1)
		ticket := r.Header.Get(HeaderTransferTicket)
		if !verifyTicket(ticket, sbxID) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"code":    "UNAUTHORIZED",
				"message": "invalid or expired transfer ticket",
			})
			return
		}

		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/v1/edge/sandboxes/"+sbxID+"/files/raw":
			p := r.URL.Query().Get("path")
			if r.URL.Query().Get("create_parents") != "true" || r.URL.Query().Get("mode") != "493" {
				t.Errorf("unexpected raw upload query: %s", r.URL.RawQuery)
			}
			data, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read upload stream: %v", err)
			}
			mu.Lock()
			if r.URL.Query().Get("append") == "true" {
				edgeFiles[p] = append(edgeFiles[p], data...)
			} else {
				edgeFiles[p] = data
			}
			mu.Unlock()
			w.Header().Set("X-StrataBox-Auto-Resumed", "false")
			writeJSON(w, http.StatusOK, FileWriteResponse{Path: p, BytesWritten: uint64(len(data))})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/edge/sandboxes/"+sbxID+"/files/raw":
			if failFirstEdge.CompareAndSwap(true, false) {
				w.Header().Set("Retry-After", "0.01")
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{
					"code":    "RESOURCE_EXHAUSTED",
					"message": "transient edge busy",
				})
				return
			}
			p := r.URL.Query().Get("path")
			mu.Lock()
			content, ok := edgeFiles[p]
			mu.Unlock()
			if !ok {
				writeJSON(w, http.StatusNotFound, map[string]any{"code": "NOT_FOUND", "message": "missing"})
				return
			}
			if offStr := r.URL.Query().Get("offset"); offStr != "" {
				off, _ := strconv.Atoi(offStr)
				content = content[off:]
			}
			if maxStr := r.URL.Query().Get("max_bytes"); maxStr != "" {
				mx, _ := strconv.Atoi(maxStr)
				if mx < len(content) {
					content = content[:mx]
				}
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-StrataBox-Auto-Resumed", "false")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(content)

		case r.Method == http.MethodGet && r.URL.Path == "/v1/edge/sandboxes/"+sbxID+"/files/tar_stream":
			if r.Header.Get("Accept-Encoding") != "identity" {
				t.Errorf("expected Accept-Encoding: identity, got %q", r.Header.Get("Accept-Encoding"))
			}
			w.Header().Set("Content-Type", "application/gzip")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-StrataBox-Auto-Resumed", "true")
			w.Header().Set("X-StrataBox-Auto-Resume-Ms", "9")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(rawTarGzBytes)

		default:
			t.Errorf("unexpected edge route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer edgeSrv.Close()

	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			writeJSON(w, http.StatusOK, sampleSandboxInfo(sbxID, BackendContainer, SandboxStatePaused))

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/transfer_ticket":
			ticketMints.Add(1)
			expMs := uint64(time.Now().UnixMilli() + nextTicketTTL.Load())
			writeJSON(w, http.StatusOK, TransferTicketResponse{
				SandboxID:    sbxID,
				EdgeEndpoint: edgeSrv.URL + "/",
				Ticket:       signTicket(sbxID, expMs),
				ExpiresAtMs:  expMs,
			})

		case strings.Contains(r.URL.Path, "/files/raw") || strings.Contains(r.URL.Path, "/files/tar_stream"):
			t.Errorf("DirectEdge request unexpectedly hit Control plane: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)

		default:
			t.Errorf("unexpected control route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer controlSrv.Close()

	client := NewClient(controlSrv.URL)
	ctx := context.Background()

	sbx, err := client.RunContainer(ctx, nil)
	if err != nil {
		t.Fatalf("RunContainer: %v", err)
	}

	// Stream via io.Pipe to prove zero-copy unbuffered upload directly to Edge.
	pr, pw := io.Pipe()
	payload := bytes.Repeat([]byte("ZERO_COPY_EDGE_"), 4096)
	go func() {
		for i := 0; i < len(payload); i += 1024 {
			_, _ = pw.Write(payload[i : i+1024])
		}
		_ = pw.Close()
	}()

	wr, err := sbx.UploadFileStream(ctx, "/workspace/model.bin", pr, &RawFileUploadOptions{
		Mode:       Ptr[uint32](0o755),
		DirectEdge: true,
	})
	if err != nil {
		t.Fatalf("UploadFileStream(DirectEdge) failed: %v", err)
	}
	if wr.BytesWritten != uint64(len(payload)) {
		t.Fatalf("BytesWritten = %d, want %d", wr.BytesWritten, len(payload))
	}
	// Frozen-FS returned x-stratabox-auto-resumed: false, so PAUSED state must be preserved.
	if sbx.State() != SandboxStatePaused {
		t.Fatalf("expected PAUSED state preserved when AutoResumed=false, got %s", sbx.State())
	}

	// DownloadFileStream reuses cached ticket (ticketMints stays 1) and retries transient 503.
	failFirstEdge.Store(true)
	dlStream, err := sbx.DownloadFileStream(ctx, "/workspace/model.bin", &RawFileDownloadOptions{
		Offset:     Ptr[uint64](15),
		MaxBytes:   Ptr[uint64](30),
		DirectEdge: true,
	})
	if err != nil {
		t.Fatalf("DownloadFileStream(DirectEdge) failed: %v", err)
	}
	if dlStream.AutoResumed || dlStream.RetryCount != 1 {
		t.Fatalf("unexpected DownloadFileStream telemetry: AutoResumed=%v RetryCount=%d", dlStream.AutoResumed, dlStream.RetryCount)
	}
	sliceBytes, err := dlStream.ReadAll()
	if err != nil || !bytes.Equal(sliceBytes, payload[15:45]) {
		t.Fatalf("DownloadFileStream slice mismatch: got %q, err=%v", sliceBytes, err)
	}
	if ticketMints.Load() != 1 {
		t.Fatalf("expected cached transfer ticket reuse (1 mint), got %d", ticketMints.Load())
	}

	// Simulate near-expiry (< 5s skew) -> automatic ticket refresh on DownloadTarStream.
	sbx.mu.Lock()
	sbx.cachedTicket.ExpiresAtMs = uint64(time.Now().UnixMilli() + 2000)
	sbx.mu.Unlock()

	tarStream, err := sbx.DownloadTarStream(ctx, "/workspace", &RawTarDownloadOptions{DirectEdge: true})
	if err != nil {
		t.Fatalf("DownloadTarStream(DirectEdge) failed: %v", err)
	}
	if !tarStream.AutoResumed || tarStream.AutoResumeMs != 9 || sbx.State() != SandboxStateRunning {
		t.Fatalf("expected AutoResumed=true (9ms) & state RUNNING, got auto=%v ms=%d state=%s",
			tarStream.AutoResumed, tarStream.AutoResumeMs, sbx.State())
	}
	dstTarPath := filepath.Join(t.TempDir(), "ws.tar.gz")
	nWritten, err := tarStream.WriteToPath(dstTarPath)
	if err != nil || nWritten != int64(len(rawTarGzBytes)) {
		t.Fatalf("WriteToPath failed: n=%d want=%d err=%v", nWritten, len(rawTarGzBytes), err)
	}
	if ticketMints.Load() != 2 || edgeHits.Load() < 3 {
		t.Fatalf("expected 2 ticket mints after skew refresh and >=3 edge hits, got mints=%d hits=%d",
			ticketMints.Load(), edgeHits.Load())
	}
}
