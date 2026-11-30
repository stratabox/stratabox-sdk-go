package stratabox

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSandboxGroupConcurrencyOrderAndRollback(t *testing.T) {
	t.Parallel()

	var (
		inflight    atomic.Int32
		maxInflight atomic.Int32
		seq         atomic.Int32
		mu          sync.Mutex
		stoppedIDs  = map[string]bool{}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			cur := inflight.Add(1)
			for {
				prev := maxInflight.Load()
				if cur <= prev || maxInflight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inflight.Add(-1)

			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			taskID, _ := req["task_id"].(string)

			time.Sleep(10 * time.Millisecond)

			if taskID == "boom" {
				writeJSON(w, http.StatusForbidden, map[string]any{
					"code":    "FORBIDDEN",
					"message": "denied task",
				})
				return
			}

			n := seq.Add(1)
			bk, _ := ParseBackendKind(fmt.Sprint(req["backend"]))
			id, _ := FormatSandboxID("edge-01", bk, fmt.Sprintf("uid%04d", n))
			info := sampleSandboxInfo(id, bk, SandboxStateRunning)
			info.TaskID = taskID
			writeJSON(w, http.StatusOK, info)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/pause"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/"), "/pause")
			writeJSON(w, http.StatusOK, PauseResult{SandboxID: id, State: SandboxStatePaused, ReclaimedBytes: 1024})

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/resume"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/"), "/resume")
			writeJSON(w, http.StatusOK, ResumeResult{SandboxID: id, State: SandboxStateRunning, DurationMS: 5})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/sandboxes/"):
			id := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/")
			mu.Lock()
			stoppedIDs[id] = true
			mu.Unlock()
			writeJSON(w, http.StatusOK, StopSandboxResult{SandboxID: id, State: SandboxStateStopped})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	client := NewClient(srv.URL, WithMaxRetries(0))

	group, err := client.RunContainerGroup(ctx, &ContainerRunArgs{TaskID: "ok"}, 8, WithConcurrency(3))
	if err != nil {
		t.Fatalf("RunContainerGroup: %v", err)
	}
	if group.Len() != 8 {
		t.Fatalf("group.Len() = %d, want 8", group.Len())
	}
	if maxInflight.Load() > 3 {
		t.Fatalf("maxInflight = %d exceeded concurrency limit 3", maxInflight.Load())
	}

	pRes, err := group.PauseAll(ctx, WithConcurrency(3))
	if err != nil || len(pRes) != 8 {
		t.Fatalf("PauseAll = %d, %v", len(pRes), err)
	}
	rRes, err := group.ResumeAll(ctx, WithConcurrency(3))
	if err != nil || len(rRes) != 8 {
		t.Fatalf("ResumeAll = %d, %v", len(rRes), err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close: %v", err)
	}
	for _, s := range group.Sandboxes {
		if s.State() != SandboxStateStopped {
			t.Fatalf("expected stopped state for %s, got %s", s.ID(), s.State())
		}
	}

	hetero, err := client.RunSandboxGroup(ctx, []*SandboxRunArgs{
		{Backend: BackendContainer, TaskID: "t0"},
		{Backend: BackendMicroVM, TaskID: "t1"},
		{Backend: BackendFullVM, TaskID: "t2"},
	})
	if err != nil {
		t.Fatalf("RunSandboxGroup: %v", err)
	}
	if hetero.Sandboxes[0].Backend() != BackendContainer ||
		hetero.Sandboxes[1].Backend() != BackendMicroVM ||
		hetero.Sandboxes[2].Backend() != BackendFullVM ||
		hetero.Sandboxes[1].Info().TaskID != "t1" {
		t.Fatalf("heterogeneous group did not preserve order/backends")
	}
	_, _ = hetero.StopAll(ctx)

	mu.Lock()
	stoppedBefore := len(stoppedIDs)
	mu.Unlock()

	_, err = client.RunSandboxGroup(ctx, []*SandboxRunArgs{
		{Backend: BackendContainer, TaskID: "survivor-1"},
		{Backend: BackendContainer, TaskID: "survivor-2"},
		{Backend: BackendContainer, TaskID: "boom"},
	}, WithConcurrency(1))
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden on partial failure, got %v", err)
	}
	mu.Lock()
	stoppedAfter := len(stoppedIDs)
	mu.Unlock()
	if stoppedAfter-stoppedBefore != 2 {
		t.Fatalf("expected 2 survivors rolled back on error, got %d", stoppedAfter-stoppedBefore)
	}

	emptyUVM, err := client.RunMicroVMGroup(ctx, nil, 0)
	if err != nil || emptyUVM.Len() != 0 {
		t.Fatalf("RunMicroVMGroup(0) = %v, %v", emptyUVM, err)
	}
	emptyVM, err := client.RunVMGroup(ctx, nil, 0)
	if err != nil || emptyVM.Len() != 0 {
		t.Fatalf("RunVMGroup(0) = %v, %v", emptyVM, err)
	}
	if _, err := client.RunContainerGroup(ctx, nil, -1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative count expected ErrInvalidArgument, got %v", err)
	}
}

func TestSandboxGroupBatchOpsMetadataAndIsolation(t *testing.T) {
	t.Parallel()

	var (
		mu           sync.Mutex
		seq          atomic.Int32
		inFlight     atomic.Int32
		peakFlight   atomic.Int32
		failIDs      = map[string]bool{}
		execPayloads = map[string]map[string]any{}
		written      = map[string][]byte{}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			n := seq.Add(1)
			id, _ := FormatSandboxID("edge-01", BackendContainer, fmt.Sprintf("grp%04d", n))
			writeJSON(w, http.StatusOK, sampleSandboxInfo(id, BackendContainer, SandboxStateRunning))

		case strings.HasPrefix(r.URL.Path, "/v1/sandboxes/"):
			rest := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/")
			parts := strings.SplitN(rest, "/", 2)
			sbxID := parts[0]
			action := ""
			if len(parts) == 2 {
				action = parts[1]
			}

			cur := inFlight.Add(1)
			for {
				prev := peakFlight.Load()
				if cur <= prev || peakFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			defer inFlight.Add(-1)

			mu.Lock()
			shouldFail := failIDs[sbxID]
			mu.Unlock()
			if shouldFail && r.Method != http.MethodDelete {
				writeJSON(w, http.StatusBadGateway, map[string]any{
					"code":    "SANDBOX_FAILED",
					"message": "simulated failure on " + sbxID,
					"edge_id": "edge-01",
				})
				return
			}

			switch {
			case action == "" && r.Method == http.MethodGet:
				writeJSON(w, http.StatusOK, sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning))
			case action == "" && r.Method == http.MethodDelete:
				writeJSON(w, http.StatusOK, StopSandboxResult{SandboxID: sbxID, State: SandboxStateStopped})
			case action == "exec" && r.Method == http.MethodPost:
				var req map[string]any
				_ = json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				execPayloads[sbxID] = req
				mu.Unlock()
				writeJSON(w, http.StatusOK, ExecResult{ExitCode: 0, Stdout: fmt.Sprintf("%s:%v", sbxID, req["cmd"])})
			case action == "files/write" && r.Method == http.MethodPost:
				var req struct {
					Path       string `json:"path"`
					ContentB64 string `json:"content_b64"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				raw, _ := base64.StdEncoding.DecodeString(req.ContentB64)
				mu.Lock()
				written[sbxID+":"+req.Path] = raw
				mu.Unlock()
				writeJSON(w, http.StatusOK, FileWriteResult{Path: req.Path, BytesWritten: uint64(len(raw))})
			case action == "network_rules" && r.Method == http.MethodPatch:
				var req updateNetworkRulesWire
				_ = json.NewDecoder(r.Body).Decode(&req)
				writeJSON(w, http.StatusOK, UpdateNetworkRulesResult{
					SandboxID:              sbxID,
					NetworkRules:           req.NetworkRules,
					CustomNetworkAllowlist: req.CustomNetworkAllowlist,
				})
			case action == "diff_files" && r.Method == http.MethodGet:
				writeJSON(w, http.StatusOK, map[string]any{
					"files": []ModifiedFileEntry{{Path: "/workspace/" + sbxID, Change: FileChangeAdded, SizeBytes: 7}},
				})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	client := NewClient(srv.URL, WithMaxRetries(0))
	group, err := client.RunContainerGroup(ctx, &ContainerRunArgs{BaseLayer: "base:default"}, 4, WithConcurrency(4))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = group.Close() }()

	peakFlight.Store(0)
	resBroad, err := group.RunShellAll(ctx, &GroupExecRequest{
		Command:        "echo hi",
		SessionID:      "sess-g",
		Cwd:            "/workspace",
		Env:            map[string]string{"K": "V"},
		User:           "nobody",
		Timeout:        12 * time.Second,
		MaxOutputBytes: 4096,
		Background:     true,
		Stdin:          Ptr("in"),
		RolloutID:      "r-shared",
		StepSeq:        Ptr[uint64](9),
		IdempotencyKey: "idem-shared",
	}, WithConcurrency(2))
	if err != nil || len(resBroad) != 4 {
		t.Fatalf("RunShellAll broadcast = %d, %v", len(resBroad), err)
	}
	if peakFlight.Load() > 2 {
		t.Fatalf("RunShellAll exceeded concurrency limit 2: peak=%d", peakFlight.Load())
	}
	for i, item := range resBroad {
		if !item.OK() || item.Value.Stdout != group.Sandboxes[i].ID()+":echo hi" {
			t.Fatalf("resBroad[%d] = %+v", i, item)
		}
		mu.Lock()
		p := execPayloads[group.Sandboxes[i].ID()]
		mu.Unlock()
		if p["session_id"] != "sess-g" || p["cwd"] != "/workspace" || p["user"] != "nobody" ||
			p["max_output_bytes"] != float64(4096) || p["background"] != true ||
			p["stdin"] != "in" || p["rollout_id"] != "r-shared" ||
			p["step_seq"] != float64(9) || p["idempotency_key"] != "idem-shared" {
			t.Fatalf("exec metadata not forwarded for [%d]: %+v", i, p)
		}
	}

	resPer, err := group.RunShellAll(ctx, &GroupExecRequest{
		Commands:        []string{"c0", "c1", "c2", "c3"},
		RolloutIDs:      []string{"r0", "r1", "r2", "r3"},
		StepSeqs:        []*uint64{Ptr[uint64](1), Ptr[uint64](2), Ptr[uint64](3), Ptr[uint64](4)},
		IdempotencyKeys: []string{"k0", "k1", "k2", "k3"},
		Stdins:          []*string{Ptr("s0"), nil, Ptr("s2"), nil},
	})
	if err != nil || len(resPer) != 4 {
		t.Fatalf("RunShellAll per-sandbox failed: %v", err)
	}
	for i := range group.Sandboxes {
		mu.Lock()
		p := execPayloads[group.Sandboxes[i].ID()]
		mu.Unlock()
		if p["cmd"] != fmt.Sprintf("c%d", i) || p["rollout_id"] != fmt.Sprintf("r%d", i) ||
			p["step_seq"] != float64(i+1) || p["idempotency_key"] != fmt.Sprintf("k%d", i) {
			t.Fatalf("per-sandbox metadata mismatch at [%d]: %+v", i, p)
		}
	}

	if _, err := group.RunShellAll(ctx, &GroupExecRequest{Commands: []string{"only-one"}}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for Commands length mismatch, got %v", err)
	}
	if _, err := group.RunShellAll(ctx, &GroupExecRequest{Command: "x", RolloutIDs: []string{"only-one"}}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for RolloutIDs length mismatch, got %v", err)
	}

	if wRes, err := group.WriteFileAll(ctx, &GroupWriteFileRequest{
		Path: "/tmp/shared.txt", Data: []byte("hello"), Mode: Ptr[uint32](0o644),
	}); err != nil || len(wRes) != 4 || !wRes[0].OK() {
		t.Fatalf("WriteFileAll broadcast failed: %+v, %v", wRes, err)
	}
	if wRes, err := group.WriteFileAll(ctx, &GroupWriteFileRequest{
		Paths:    []string{"/tmp/0", "/tmp/1", "/tmp/2", "/tmp/3"},
		DataList: [][]byte{[]byte("d0"), []byte("d1"), []byte("d2"), []byte("d3")},
	}); err != nil || len(wRes) != 4 {
		t.Fatalf("WriteFileAll per-sandbox failed: %v", err)
	}
	mu.Lock()
	if string(written[group.Sandboxes[2].ID()+":/tmp/2"]) != "d2" {
		mu.Unlock()
		t.Fatalf("WriteFileAll per-sandbox content mismatch")
	}
	mu.Unlock()

	netBroad, err := group.UpdateNetworkRulesAll(ctx, &GroupNetworkRulesRequest{
		NetworkRules:    map[string]bool{"pypi": false},
		CustomAllowlist: []string{"1.1.1.1:443"},
	})
	if err != nil || len(netBroad) != 4 || netBroad[0].Value.NetworkRules["pypi"] != false {
		t.Fatalf("UpdateNetworkRulesAll broadcast failed: %+v, %v", netBroad, err)
	}
	netPer, err := group.UpdateNetworkRulesAll(ctx, &GroupNetworkRulesRequest{
		NetworkRulesList: []map[string]bool{{"pypi": true}, {"pypi": false}, {}, {"npm": true}},
		CustomAllowlists: [][]string{{"10.0.0.1:80"}, {}, {"0.0.0.0/0"}, {}},
	})
	if err != nil || !reflect.DeepEqual(netPer[0].Value.CustomNetworkAllowlist, []string{"10.0.0.1:80"}) || !reflect.DeepEqual(netPer[2].Value.CustomNetworkAllowlist, []string{"0.0.0.0/0"}) {
		t.Fatalf("UpdateNetworkRulesAll per-sandbox failed: %+v, %v", netPer, err)
	}

	mu.Lock()
	failIDs[group.Sandboxes[1].ID()] = true
	mu.Unlock()

	isolatedExec, err := group.RunShellAll(ctx, &GroupExecRequest{Command: "echo partial"})
	if err != nil {
		t.Fatalf("default isolated RunShellAll should return nil top-level err, got %v", err)
	}
	if !errors.Is(isolatedExec[1].Err, ErrSandboxFailed) || !isolatedExec[0].OK() || !isolatedExec[2].OK() {
		t.Fatalf("RunShellAll isolation mismatch: %+v", isolatedExec)
	}
	if _, err := group.RunShellAll(ctx, &GroupExecRequest{Command: "echo fail"}, WithFailOnError(true)); !errors.Is(err, ErrSandboxFailed) {
		t.Fatalf("WithFailOnError(true) expected ErrSandboxFailed, got %v", err)
	}

	isolatedRefresh, err := group.RefreshAll(ctx)
	if err != nil || !errors.Is(isolatedRefresh[1].Err, ErrSandboxFailed) || !isolatedRefresh[0].OK() {
		t.Fatalf("RefreshAll isolation mismatch: %+v, %v", isolatedRefresh, err)
	}

	isolatedDiffs, err := group.ListModifiedFilesAll(ctx)
	if err != nil || !errors.Is(isolatedDiffs[1].Err, ErrSandboxFailed) || !isolatedDiffs[0].OK() || len(isolatedDiffs[0].Value) != 1 {
		t.Fatalf("ListModifiedFilesAll isolation mismatch: %+v, %v", isolatedDiffs, err)
	}

	empty := &SandboxGroup{}
	if r, err := empty.RunShellAll(ctx, &GroupExecRequest{Command: "echo ok"}); err != nil || len(r) != 0 {
		t.Fatalf("empty RunShellAll = %v, %v", r, err)
	}
	if _, err := empty.RunShellAll(ctx, &GroupExecRequest{Commands: []string{"extra"}}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty RunShellAll with non-empty Commands expected ErrInvalidArgument")
	}
}
