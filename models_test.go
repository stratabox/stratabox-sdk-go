package stratabox

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestRunArgsNewWireFieldsAndValidation(t *testing.T) {
	t.Parallel()

	checkDefaults := func(name string, w *createSandboxWire) {
		t.Helper()
		raw, err := json.Marshal(w)
		if err != nil {
			t.Fatalf("%s marshal: %v", name, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s unmarshal: %v", name, err)
		}
		if doc["apply_oci_config"] != true {
			t.Fatalf("%s expected apply_oci_config=true, got %v", name, doc["apply_oci_config"])
		}
		if doc["cpu_cores_limit"] != float64(4) || doc["cpu_millicores"] != float64(4000) {
			t.Fatalf("%s unexpected cpu defaults: cores=%v millicores=%v", name, doc["cpu_cores_limit"], doc["cpu_millicores"])
		}
		for _, omitted := range []string{"init_dirs", "dns_servers", "scratch_quota_mb", "from_snapshot_id", "snapshot_restore_mode"} {
			if _, exists := doc[omitted]; exists {
				t.Fatalf("%s expected %q omitted when empty, got %v", name, omitted, doc[omitted])
			}
		}
	}

	w1, _, _, err := (&CreateSandboxArgs{}).toWire()
	if err != nil {
		t.Fatal(err)
	}
	checkDefaults("CreateSandboxArgs", w1)
	w2, _, _, err := (&ContainerRunArgs{}).toWire()
	if err != nil {
		t.Fatal(err)
	}
	checkDefaults("ContainerRunArgs", w2)
	w3, _, _, err := (&MicroVMRunArgs{}).toWire()
	if err != nil {
		t.Fatal(err)
	}
	checkDefaults("MicroVMRunArgs", w3)
	w4, _, _, err := (&VMRunArgs{}).toWire()
	if err != nil {
		t.Fatal(err)
	}
	checkDefaults("VMRunArgs", w4)

	explicitWire, _, _, err := (&MicroVMRunArgs{
		CPUCoresLimit:       8,
		CPUMillicores:       Ptr[uint32](2500),
		ScratchQuotaMB:      Ptr[uint64](1024),
		DNSServers:          []string{"1.1.1.1", " 8.8.8.8 "},
		ApplyOCIConfig:      Ptr(false),
		InitDirs:            []string{"/logs/agent", "  ", "/artifacts"},
		FromSnapshotID:      "snap-base-1",
		SnapshotRestoreMode: SnapshotRestoreMode("UFFD"),
	}).toWire()
	if err != nil {
		t.Fatalf("explicit MicroVMRunArgs.toWire failed: %v", err)
	}
	if explicitWire.CPUCoresLimit != 3 || explicitWire.CPUMillicores == nil || *explicitWire.CPUMillicores != 2500 {
		t.Fatalf("cpu_millicores resolution mismatch: cores=%d mc=%v", explicitWire.CPUCoresLimit, explicitWire.CPUMillicores)
	}
	if explicitWire.ScratchQuotaMB == nil || *explicitWire.ScratchQuotaMB != 1024 {
		t.Fatalf("scratch_quota_mb mismatch: %v", explicitWire.ScratchQuotaMB)
	}
	if !reflect.DeepEqual(explicitWire.DNSServers, []string{"1.1.1.1", "8.8.8.8"}) {
		t.Fatalf("dns_servers mismatch: %v", explicitWire.DNSServers)
	}
	if explicitWire.ApplyOCIConfig != false {
		t.Fatalf("apply_oci_config expected false")
	}
	if !reflect.DeepEqual(explicitWire.InitDirs, []string{"/logs/agent", "/artifacts"}) {
		t.Fatalf("init_dirs mismatch: %v", explicitWire.InitDirs)
	}
	if explicitWire.FromSnapshotID != "snap-base-1" || explicitWire.SnapshotRestoreMode != SnapshotRestoreModeUffd {
		t.Fatalf("snapshot fields mismatch: id=%q mode=%q", explicitWire.FromSnapshotID, explicitWire.SnapshotRestoreMode)
	}

	if _, _, _, err := (&ContainerRunArgs{CPUMillicores: Ptr[uint32](0)}).toWire(); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("cpu_millicores=0 expected ErrInvalidArgument, got %v", err)
	}
	if _, _, _, err := (&MicroVMRunArgs{SnapshotRestoreMode: SnapshotRestoreMode("bogus")}).toWire(); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid snapshot_restore_mode expected ErrInvalidArgument, got %v", err)
	}
}

func TestOCIRuntimeConfigFnCallOutputFilesPauseFallbackAndFleetFnCallTelemetry(t *testing.T) {
	t.Parallel()

	var layer LayerInfo
	if err := json.Unmarshal([]byte(`{
		"layer_id": "base:py312",
		"kind": "base",
		"size_bytes": 1024,
		"sha256": "deadbeef",
		"edge_ids": ["edge-01"],
		"oci_config": {
			"env": ["PATH=/usr/bin:/bin", "FOO=bar=baz", "EMPTY="],
			"working_dir": "/testbed",
			"user": "1000:1000",
			"entrypoint": ["/bin/sh", "-c"],
			"cmd": ["pytest"],
			"labels": {"maintainer": "stratabox"},
			"architecture": "amd64",
			"os": "linux"
		}
	}`), &layer); err != nil {
		t.Fatalf("unmarshal LayerInfo with oci_config: %v", err)
	}
	if layer.OCIConfig == nil || layer.OCIConfig.WorkingDir != "/testbed" || layer.OCIConfig.User != "1000:1000" {
		t.Fatalf("unexpected OCIConfig: %+v", layer.OCIConfig)
	}
	wantEnv := map[string]string{"PATH": "/usr/bin:/bin", "FOO": "bar=baz", "EMPTY": ""}
	if !reflect.DeepEqual(layer.OCIConfig.Env, wantEnv) {
		t.Fatalf("OCIConfig.Env = %+v, want %+v", layer.OCIConfig.Env, wantEnv)
	}

	var legacyPause PauseResult
	if err := json.Unmarshal([]byte(`{"sandbox_id":"stratabox-e1-ctr-1","state":"PAUSED","reclaimed_bytes":8192}`), &legacyPause); err != nil {
		t.Fatalf("unmarshal legacy PauseResult: %v", err)
	}
	if legacyPause.ReclaimedBytes != 8192 || legacyPause.CgroupReclaimedBytes != 8192 || legacyPause.AdvisedVMABytes != 0 {
		t.Fatalf("unexpected legacy PauseResult: %+v", legacyPause)
	}
	var splitPause PauseResult
	if err := json.Unmarshal([]byte(`{"sandbox_id":"stratabox-e1-ctr-1","state":"PAUSED","reclaimed_bytes":8192,"cgroup_reclaimed_bytes":4096,"advised_vma_bytes":4096}`), &splitPause); err != nil {
		t.Fatalf("unmarshal split PauseResult: %v", err)
	}
	if splitPause.CgroupReclaimedBytes != 4096 || splitPause.AdvisedVMABytes != 4096 {
		t.Fatalf("unexpected split PauseResult: %+v", splitPause)
	}

	fnWire, _, _, err := (&FnCallArgs{
		Language:             "bash",
		RunCmd:               "echo hi",
		Env:                  map[string]string{"HARBOR_TRIAL": "t-1"},
		ReturnWorkspaceFiles: true,
	}).toWire()
	if err != nil {
		t.Fatal(err)
	}
	if !fnWire.ReturnWorkspaceFiles || fnWire.Env["HARBOR_TRIAL"] != "t-1" {
		t.Fatalf("unexpected fnCallInvokeWire: %+v", fnWire)
	}

	var fnRes FnCallResult
	if err := json.Unmarshal([]byte(`{
		"exit_code": 0, "stdout": "ok", "stderr": "", "truncated": false,
		"compile_duration_ms": 0, "run_duration_ms": 3, "warm_hit": true, "edge_id": "edge-01",
		"output_files_b64": {"logs/reward.txt": "`+base64.StdEncoding.EncodeToString([]byte("1.0\n"))+`"}
	}`), &fnRes); err != nil {
		t.Fatalf("unmarshal FnCallResult: %v", err)
	}
	if string(fnRes.OutputFiles["logs/reward.txt"]) != "1.0\n" {
		t.Fatalf("FnCallResult.OutputFiles mismatch: %+v", fnRes.OutputFiles)
	}
	decoded, err := fnRes.DecodedOutputFiles()
	if err != nil || string(decoded["logs/reward.txt"]) != "1.0\n" {
		t.Fatalf("DecodedOutputFiles mismatch: %+v, %v", decoded, err)
	}

	var fleet FleetSnapshot
	if err := json.Unmarshal([]byte(`{
		"version": 7, "timestamp_ms": 1700000000000, "on_prem_utilization": 0.5,
		"total_fncall_warm_hits": 42, "total_fncall_invocations": 50,
		"edges": [{
			"edge_id": "edge-01", "healthy": true, "endpoint": "http://127.0.0.1:9001",
			"fncall_warm_pool": 4, "fncall_warm_hits": 42, "fncall_invocations": 50,
			"host_resources": {
				"host_cpu_utilization": 0.35, "mem_available_mb": 12000, "mem_total_mb": 16000,
				"swap_free_mb": 1000, "swap_total_mb": 2000, "disk_available_mb": 50000,
				"disk_total_mb": 100000, "inode_free_pct": 94.5
			}
		}]
	}`), &fleet); err != nil {
		t.Fatalf("unmarshal FleetSnapshot: %v", err)
	}
	if fleet.TotalFnCallWarmHits != 42 || fleet.TotalFnCallInvocations != 50 {
		t.Fatalf("Fleet FnCall telemetry mismatch: %+v", fleet)
	}
	e := fleet.Edges[0]
	if e.FnCallWarmPool != 4 || e.FnCallWarmHits != 42 || e.FnCallInvocations != 50 {
		t.Fatalf("Edge FnCall telemetry mismatch: %+v", e)
	}
	if e.HostResources == nil || e.HostResources.MemAvailableMB != 12000 || e.HostResources.InodeFreePct != 94.5 {
		t.Fatalf("Edge HostResources mismatch: %+v", e.HostResources)
	}

	unlim := UnlimitedProjectQuotas()
	if unlim.MaxCPUCores == 0 || unlim.MaxMemoryMB == 0 || len(unlim.MaxSandboxesPerBackend) != 4 {
		t.Fatalf("unexpected UnlimitedProjectQuotas: %+v", unlim)
	}
}

func TestAutoPauseAndFleetMemorySavingsTelemetry(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/watcher/fleet":
			writeJSON(w, http.StatusOK, map[string]any{
				"version":                      12,
				"timestamp_ms":                 1700000123456,
				"on_prem_utilization":          0.42,
				"total_paused_sandboxes":       5,
				"total_auto_pause_count":       14,
				"total_auto_resume_count":      9,
				"total_reclaimed_bytes":        1_610_612_736,
				"total_paused_gib_hours_saved": 3.75,
				"edges": []map[string]any{
					{
						"edge_id":                "edge-01",
						"healthy":                true,
						"endpoint":               "http://127.0.0.1:9001",
						"active_sandboxes":       4,
						"max_sandboxes":          16,
						"paused_sandboxes":       3,
						"auto_pause_count":       10,
						"auto_resume_count":      7,
						"reclaimed_bytes_total":  1_073_741_824,
						"paused_gib_hours_saved": 2.5,
						"memory_used_mb":         2048,
						"memory_total_mb":        16384,
						"cpu_utilization":        0.25,
						"timestamp_ms":           1700000123456,
					},
					{
						"edge_id":                "edge-02",
						"healthy":                true,
						"endpoint":               "http://127.0.0.1:9002",
						"active_sandboxes":       2,
						"max_sandboxes":          16,
						"paused_sandboxes":       2,
						"auto_pause_count":       4,
						"auto_resume_count":      2,
						"reclaimed_bytes_total":  536_870_912,
						"paused_gib_hours_saved": 1.25,
						"memory_used_mb":         1024,
						"memory_total_mb":        16384,
						"cpu_utilization":        0.15,
						"timestamp_ms":           1700000123456,
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL)
	fleet, err := client.GetFleet(context.Background())
	if err != nil {
		t.Fatalf("GetFleet: %v", err)
	}
	if fleet.TotalPausedSandboxes != 5 ||
		fleet.TotalAutoPauseCount != 14 ||
		fleet.TotalAutoResumeCount != 9 ||
		fleet.TotalReclaimedBytes != 1_610_612_736 ||
		fleet.TotalPausedGiBHoursSaved != 3.75 {
		t.Fatalf("FleetSnapshot memory-savings mismatch: %+v", fleet)
	}
	if len(fleet.Edges) != 2 {
		t.Fatalf("len(fleet.Edges) = %d, want 2", len(fleet.Edges))
	}
	e0 := fleet.Edges[0]
	if e0.PausedSandboxes != 3 ||
		e0.AutoPauseCount != 10 ||
		e0.AutoResumeCount != 7 ||
		e0.ReclaimedBytesTotal != 1_073_741_824 ||
		e0.PausedGiBHoursSaved != 2.5 {
		t.Fatalf("EdgeHeartbeatSnapshot[0] mismatch: %+v", e0)
	}
	e1 := fleet.Edges[1]
	if e1.PausedSandboxes != 2 ||
		e1.AutoPauseCount != 4 ||
		e1.AutoResumeCount != 2 ||
		e1.ReclaimedBytesTotal != 536_870_912 ||
		e1.PausedGiBHoursSaved != 1.25 {
		t.Fatalf("EdgeHeartbeatSnapshot[1] mismatch: %+v", e1)
	}

	var legacyInfo SandboxInfo
	if err := json.Unmarshal([]byte(`{"sandbox_id":"stratabox-edge-01-ctr-12345678","edge_id":"edge-01","backend":"container","state":"RUNNING"}`), &legacyInfo); err != nil {
		t.Fatalf("unmarshal legacy SandboxInfo: %v", err)
	}
	if legacyInfo.PauseCount != 0 || legacyInfo.AutoPauseCount != 0 || legacyInfo.ResumeCount != 0 ||
		legacyInfo.AutoResumeCount != 0 || legacyInfo.ReclaimedBytes != 0 || legacyInfo.TotalPausedMs != 0 ||
		legacyInfo.RetryCount != 0 || legacyInfo.PlacementRetries != 0 {
		t.Fatalf("expected zero defaults on legacy SandboxInfo, got %+v", legacyInfo)
	}

	fullInfo := SandboxInfo{
		SandboxID:        "stratabox-edge-01-ctr-12345678",
		EdgeID:           "edge-01",
		Backend:          BackendContainer,
		State:            SandboxStatePaused,
		PauseCount:       5,
		AutoPauseCount:   4,
		ResumeCount:      3,
		AutoResumeCount:  2,
		ReclaimedBytes:   64 * 1024 * 1024,
		TotalPausedMs:    12_345,
		RetryCount:       1,
		PlacementRetries: 2,
	}
	cloned := fullInfo.Clone()
	if cloned.PauseCount != 5 || cloned.AutoPauseCount != 4 || cloned.ResumeCount != 3 ||
		cloned.AutoResumeCount != 2 || cloned.ReclaimedBytes != 64*1024*1024 ||
		cloned.TotalPausedMs != 12_345 || cloned.RetryCount != 1 || cloned.PlacementRetries != 2 {
		t.Fatalf("SandboxInfo.Clone() dropped telemetry fields: %+v", cloned)
	}
}

func TestErgonomicHelpersKindAndStoppedCount(t *testing.T) {
	t.Parallel()

	for _, kind := range []FileChangeKind{
		FileChangeAdded,
		FileChangeModified,
		FileChangeDeleted,
		FileChangeOpaqueDir,
	} {
		entry := ModifiedFileEntry{Path: "/workspace/x", Change: kind, SizeBytes: 12}
		if entry.Kind() != kind {
			t.Fatalf("ModifiedFileEntry{Change:%q}.Kind() = %q", kind, entry.Kind())
		}
	}

	if got := (BatchStopResult{}).StoppedCount(); got != 0 {
		t.Fatalf("empty BatchStopResult.StoppedCount() = %d, want 0", got)
	}
	res := &BatchStopResult{
		StoppedIDs: []string{"s1", "s2", "s3"},
		Failed:     map[string]string{"s4": "timeout"},
	}
	if got := res.StoppedCount(); got != 3 {
		t.Fatalf("BatchStopResult.StoppedCount() = %d, want 3", got)
	}
}

func TestPtyEnvAndSnapshotPlacementParity(t *testing.T) {
	t.Parallel()

	var opts PtyConnectOptions
	WithPtyEnv(map[string]string{"A": "1"})(&opts)
	WithPtyEnvVar("B", "2")(&opts)
	if opts.Env["A"] != "1" || opts.Env["B"] != "2" {
		t.Fatalf("WithPtyEnv/WithPtyEnvVar = %+v", opts.Env)
	}

	var snap SnapshotInfo
	if err := json.Unmarshal([]byte(`{"snapshot_id":"snap-1","source_sandbox_id":"sbx-1","edge_id":"edge-01","project_id":"proj-a","backend":"microvm","snapshot_kind":"full"}`), &snap); err != nil {
		t.Fatalf("unmarshal SnapshotInfo: %v", err)
	}
	if snap.ProjectID != "proj-a" {
		t.Fatalf("SnapshotInfo.ProjectID = %q, want proj-a", snap.ProjectID)
	}

	gpuCount := uint32(2)
	sel := PlacementSelectRequest{
		Backend:            BackendMicroVM,
		GpuMode:            GpuModeExclusiveMIG,
		GpuCount:           &gpuCount,
		RequiredSnapshotID: "snap-1",
	}
	rawSel, err := json.Marshal(sel)
	if err != nil {
		t.Fatalf("marshal PlacementSelectRequest: %v", err)
	}
	var decodedSel map[string]any
	if err := json.Unmarshal(rawSel, &decodedSel); err != nil {
		t.Fatalf("unmarshal PlacementSelectRequest: %v", err)
	}
	if decodedSel["gpu_mode"] != "exclusive_mig" || decodedSel["gpu_count"] != float64(2) || decodedSel["required_snapshot_id"] != "snap-1" {
		t.Fatalf("PlacementSelectRequest JSON = %+v", decodedSel)
	}
}
