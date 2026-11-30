package stratabox_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	stratabox "github.com/stratabox/stratabox-sdk-go"
)

func liveClient(t *testing.T) *stratabox.Client {
	t.Helper()
	endpoint := strings.TrimSpace(os.Getenv(stratabox.EnvStrataBoxEndpoint))
	if endpoint == "" {
		t.Skip("set STRATABOX_ENDPOINT to run live cluster integration tests")
	}
	return stratabox.NewDefaultClient()
}

func TestLiveCluster(t *testing.T) {
	client := liveClient(t)
	ctx := context.Background()
	runSuffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)

	t.Run("HealthzAndFleet", func(t *testing.T) {
		health, err := client.Healthz(ctx)
		if err != nil {
			t.Fatalf("Healthz failed: %v", err)
		}
		if health["status"] != "ok" {
			t.Fatalf("unexpected healthz status: %v", health)
		}

		fleet, err := client.GetFleet(ctx)
		if err != nil {
			t.Fatalf("GetFleet failed: %v", err)
		}
		if len(fleet.Edges) == 0 {
			t.Fatalf("expected at least 1 healthy edge in fleet")
		}
	})

	t.Run("FnCall", func(t *testing.T) {
		// Warm Python fast path
		r1, err := client.RunFnCall(ctx, &stratabox.FnCallArgs{
			Language:      "python",
			Code:          "import math\nprint(math.factorial(7))",
			UseWarmPython: true,
			TaskID:        "go-e2e-fncall-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("RunFnCall warm failed: %v", err)
		}
		if !r1.OK() || strings.TrimSpace(r1.Stdout) != "5040" {
			t.Fatalf("unexpected warm FnCall output: %+v", r1)
		}

		// Standard subprocess with auxiliary file, env, stdin & workspace output file capture
		r2, err := client.RunFnCall(ctx, &stratabox.FnCallArgs{
			Language: "python",
			Code: "import os, sys; sys.path.insert(0, '.')\n" +
				"import helper\n" +
				"val = helper.add(int(sys.stdin.read().strip()), int(os.environ['ADD_VAL']))\n" +
				"open('answer.txt', 'w').write(str(val))\n" +
				"print(val)",
			Files: map[string]string{
				"helper.py": "def add(a, b):\n    return a + b\n",
			},
			Env:                  map[string]string{"ADD_VAL": "19"},
			Stdin:                stratabox.Ptr("23\n"),
			ReturnWorkspaceFiles: true,
			UseWarmPython:        false,
		})
		if err != nil {
			t.Fatalf("RunFnCall subprocess failed: %v", err)
		}
		if !r2.OK() || strings.TrimSpace(r2.Stdout) != "42" {
			t.Fatalf("unexpected subprocess FnCall output: %+v", r2)
		}
		if string(r2.OutputFiles["answer.txt"]) != "42" {
			t.Fatalf("expected OutputFiles[answer.txt]=42, got %+v", r2.OutputFiles)
		}

		// Watcher polls edge heartbeats asynchronously (default 500ms); wait briefly for telemetry sync.
		var fleet *stratabox.FleetSnapshot
		deadline := time.Now().Add(3 * time.Second)
		for {
			fleet, err = client.GetFleet(ctx)
			if err != nil {
				t.Fatalf("GetFleet after FnCall failed: %v", err)
			}
			if fleet.TotalFnCallInvocations >= 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected TotalFnCallInvocations >= 2 within 3s, got %d", fleet.TotalFnCallInvocations)
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	t.Run("LayerUploadStreamExistsListMountAndDelete", func(t *testing.T) {
		layerDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(layerDir, "workspace", "go_layer", "nested"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(layerDir, "workspace", "go_layer", "hello.txt"), []byte("GO_SDK_LAYER_OK\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(layerDir, "workspace", "go_layer", "nested", "run.sh"), []byte("#!/bin/sh\necho GO_SCRIPT_OK\n"), 0o755); err != nil {
			t.Fatal(err)
		}

		layerID := fmt.Sprintf("ws/go-sdk-e2e-%s:v1", runSuffix)
		streamLayerID := fmt.Sprintf("ws/go-sdk-stream-%s:v1", runSuffix)
		t.Cleanup(func() {
			_, _ = client.DeleteLayer(context.Background(), layerID)
			_, _ = client.DeleteLayer(context.Background(), streamLayerID)
		})

		exists, err := client.LayerExists(ctx, layerID)
		if err != nil || exists {
			t.Fatalf("expected layer %q not to exist before upload: exists=%v err=%v", layerID, exists, err)
		}

		uploaded, err := client.UploadLayerDir(ctx, layerID, layerDir, stratabox.WithLayerKind(stratabox.LayerKindWorkspace))
		if err != nil {
			t.Fatalf("UploadLayerDir failed: %v", err)
		}
		if uploaded.LayerID != layerID || uploaded.SizeBytes == 0 || len(uploaded.SHA256) != 64 {
			t.Fatalf("unexpected uploaded LayerInfo: %+v", uploaded)
		}

		// Also test streaming upload via POST /v1/layers/upload.
		tarBytes, err := stratabox.PackDirToTarGz(layerDir)
		if err != nil {
			t.Fatalf("PackDirToTarGz failed: %v", err)
		}
		streamed, err := client.UploadLayerStream(
			ctx,
			streamLayerID,
			bytes.NewReader(tarBytes),
			stratabox.WithLayerKind(stratabox.LayerKindWorkspace),
			stratabox.WithLayerFormat(stratabox.LayerFormatRootfsTar),
		)
		if err != nil || streamed.LayerID != streamLayerID || streamed.SizeBytes == 0 {
			t.Fatalf("UploadLayerStream failed: %+v, %v", streamed, err)
		}
		if _, err := client.DeleteLayer(ctx, streamLayerID); err != nil {
			t.Fatalf("DeleteLayer(streamLayerID) failed: %v", err)
		}

		exists, err = client.LayerExists(ctx, layerID)
		if err != nil || !exists {
			t.Fatalf("expected layer %q to exist after upload: exists=%v err=%v", layerID, exists, err)
		}

		// Duplicate upload with overwrite=false must return 409 ErrAlreadyExists.
		_, err = client.UploadLayerDir(ctx, layerID, layerDir, stratabox.WithLayerKind(stratabox.LayerKindWorkspace), stratabox.WithOverwrite(false))
		if !errors.Is(err, stratabox.ErrAlreadyExists) {
			t.Fatalf("expected ErrAlreadyExists on duplicate upload with overwrite=false, got %v", err)
		}

		fetched, err := client.GetLayer(ctx, layerID)
		if err != nil || fetched.LayerID != layerID {
			t.Fatalf("GetLayer failed: %+v, %v", fetched, err)
		}

		listed, err := client.ListLayers(ctx, &stratabox.ListLayersFilter{
			Kind:   stratabox.LayerKindWorkspace,
			Prefix: "ws/go-sdk-e2e-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("ListLayers failed: %v", err)
		}
		found := false
		for _, item := range listed {
			if item.LayerID == layerID {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("uploaded layer %q not found in ListLayers: %+v", layerID, listed)
		}

		sbx, err := client.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:       "base:default",
			WorkspaceLayers: []string{layerID},
			InitDirs:        []string{"/workspace/init_logs", "/workspace/init_artifacts"},
			MemoryLimitMB:   256,
			CPUCoresLimit:   1,
			TaskID:          "go-e2e-layer-mount-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("RunContainer with uploaded layer failed: %v", err)
		}
		defer sbx.Close()

		res, err := sbx.RunShell(ctx, "test -d /workspace/init_logs && test -d /workspace/init_artifacts && cat /workspace/go_layer/hello.txt && /workspace/go_layer/nested/run.sh")
		if err != nil || !res.OK() {
			t.Fatalf("RunShell on mounted layer + InitDirs failed: %+v, %v", res, err)
		}
		if !strings.Contains(res.Stdout, "GO_SDK_LAYER_OK") || !strings.Contains(res.Stdout, "GO_SCRIPT_OK") {
			t.Fatalf("unexpected layer mount stdout: %q", res.Stdout)
		}

		// WriteFiles (added + modified lowerdir file) + Append + DownloadDir + Upload/DownloadFilePath + DeleteFile + ListModifiedFiles
		bw, err := sbx.WriteFiles(ctx, map[string][]byte{
			"/workspace/added.txt":          []byte("added_from_go\n"),
			"/workspace/go_layer/hello.txt": []byte("MODIFIED_IN_UPPERDIR\n"),
		})
		if err != nil || bw.FilesWritten != 2 {
			t.Fatalf("WriteFiles failed: %+v, %v", bw, err)
		}
		if _, err := sbx.WriteFile(ctx, "/workspace/added.txt", []byte("appended_line\n"), stratabox.WithAppend(true)); err != nil {
			t.Fatalf("WriteFile append failed: %v", err)
		}

		dlDir := filepath.Join(t.TempDir(), "dl_out")
		if _, err := sbx.DownloadDir(ctx, "/workspace/go_layer", dlDir); err != nil {
			t.Fatalf("DownloadDir failed: %v", err)
		}
		gotExtracted, err := os.ReadFile(filepath.Join(dlDir, "hello.txt"))
		if err != nil || string(gotExtracted) != "MODIFIED_IN_UPPERDIR\n" {
			t.Fatalf("DownloadDir extracted content mismatch: %q, %v", gotExtracted, err)
		}

		localSrc := filepath.Join(t.TempDir(), "upload.bin")
		diskPayload := bytes.Repeat([]byte("GO_DISK_STREAM_"), 256)
		if err := os.WriteFile(localSrc, diskPayload, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := sbx.UploadFilePath(ctx, localSrc, "/workspace/init_artifacts/disk.bin", stratabox.WithWriteChunkSize(1024)); err != nil {
			t.Fatalf("UploadFilePath failed: %v", err)
		}
		localDst := filepath.Join(t.TempDir(), "downloaded.bin")
		if n, err := sbx.DownloadFilePath(ctx, "/workspace/init_artifacts/disk.bin", localDst, stratabox.WithReadChunkSize(1024)); err != nil || n != int64(len(diskPayload)) {
			t.Fatalf("DownloadFilePath failed: n=%d err=%v", n, err)
		}
		gotDisk, _ := os.ReadFile(localDst)
		if !bytes.Equal(gotDisk, diskPayload) {
			t.Fatalf("DownloadFilePath payload mismatch")
		}

		// StreamStart + StreamKill
		st, err := sbx.StreamStart(ctx, &stratabox.StreamStartRequest{Cmd: "sleep 30"})
		if err != nil {
			t.Fatalf("StreamStart failed: %v", err)
		}
		if sk, err := sbx.StreamKill(ctx, st.StreamID); err != nil || !sk.Killed {
			t.Fatalf("StreamKill failed: %+v, %v", sk, err)
		}

		if _, err := sbx.DeleteFile(ctx, "/workspace/go_layer/nested/run.sh", false); err != nil {
			t.Fatalf("DeleteFile lowerdir failed: %v", err)
		}

		diffs, err := sbx.ListModifiedFiles(ctx)
		if err != nil {
			t.Fatalf("ListModifiedFiles failed: %v", err)
		}
		byPath := make(map[string]stratabox.FileChangeKind, len(diffs))
		for _, d := range diffs {
			if d.Kind() != d.Change {
				t.Fatalf("ModifiedFileEntry.Kind()=%q != Change=%q for %s", d.Kind(), d.Change, d.Path)
			}
			byPath[d.Path] = d.Kind()
		}
		if byPath["/workspace/added.txt"] != stratabox.FileChangeAdded {
			t.Fatalf("expected /workspace/added.txt added, got %+v", byPath)
		}
		if byPath["/workspace/go_layer/hello.txt"] != stratabox.FileChangeModified {
			t.Fatalf("expected /workspace/go_layer/hello.txt modified, got %+v", byPath)
		}
		if byPath["/workspace/go_layer/nested/run.sh"] != stratabox.FileChangeDeleted {
			t.Fatalf("expected /workspace/go_layer/nested/run.sh deleted, got %+v", byPath)
		}

		if err := sbx.Close(); err != nil {
			t.Fatalf("sbx.Close failed: %v", err)
		}

		delRes, err := client.DeleteLayer(ctx, layerID)
		if err != nil || !delRes.Deleted {
			t.Fatalf("DeleteLayer failed: %+v, %v", delRes, err)
		}
		exists, err = client.LayerExists(ctx, layerID)
		if err != nil || exists {
			t.Fatalf("expected layer %q to be deleted: exists=%v err=%v", layerID, exists, err)
		}
	})

	t.Run("PauseAndTransparentAutoResume", func(t *testing.T) {
		sbx, err := client.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
			TaskID:        "go-e2e-pause-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("RunContainer failed: %v", err)
		}
		defer sbx.Close()

		if _, err := sbx.WriteFile(ctx, "/tmp/persist.txt", []byte("ALIVE_AFTER_PAUSE")); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		pauseRes, err := sbx.Pause(ctx)
		if err != nil || pauseRes.State != stratabox.SandboxStatePaused {
			t.Fatalf("Pause failed: %+v, %v", pauseRes, err)
		}
		if sbx.State() != stratabox.SandboxStatePaused {
			t.Fatalf("expected local state PAUSED, got %s", sbx.State())
		}

		// RunShell while paused exercises server-side auto-resume.
		execRes, err := sbx.RunShell(ctx, "cat /tmp/persist.txt && echo ''")
		if err != nil || !execRes.OK() || strings.TrimSpace(execRes.Stdout) != "ALIVE_AFTER_PAUSE" {
			t.Fatalf("auto-resume RunShell failed: %+v, %v", execRes, err)
		}
		if !execRes.AutoResumed || execRes.RetryCount != 0 {
			t.Fatalf("expected auto-resume telemetry (AutoResumed=true, RetryCount=0), got %+v", execRes)
		}
		if sbx.State() != stratabox.SandboxStateRunning {
			t.Fatalf("expected local state RUNNING after auto-resume, got %s", sbx.State())
		}
		info, err := sbx.Refresh(ctx)
		if err != nil || info.State != stratabox.SandboxStateRunning {
			t.Fatalf("Refresh after auto-resume failed: %+v, %v", info, err)
		}
		if info.PauseCount < 1 || info.AutoResumeCount < 1 {
			t.Fatalf("expected PauseCount>=1 and AutoResumeCount>=1 after pause+auto-resume, got %+v", info)
		}
	})

	t.Run("RunContainerGroupAndBatchOps", func(t *testing.T) {
		group, err := client.RunContainerGroup(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
			TaskID:        "go-e2e-group-" + runSuffix,
		}, 3, stratabox.WithConcurrency(3))
		if err != nil {
			t.Fatalf("RunContainerGroup failed: %v", err)
		}
		defer group.Close()

		if group.Len() != 3 {
			t.Fatalf("group.Len() = %d, want 3", group.Len())
		}

		// WriteFileAll per-sandbox contents
		wResults, err := group.WriteFileAll(ctx, &stratabox.GroupWriteFileRequest{
			Path:     "/workspace/idx.txt",
			DataList: [][]byte{[]byte("GRP_0\n"), []byte("GRP_1\n"), []byte("GRP_2\n")},
		}, stratabox.WithConcurrency(3), stratabox.WithFailOnError(true))
		if err != nil || len(wResults) != 3 {
			t.Fatalf("WriteFileAll failed: %d, %v", len(wResults), err)
		}

		// RunShellAll with per-sandbox rollout metadata
		execResults, err := group.RunShellAll(ctx, &stratabox.GroupExecRequest{
			Command:         "cat /workspace/idx.txt",
			RolloutIDs:      []string{"r0", "r1", "r2"},
			StepSeqs:        []*uint64{stratabox.Ptr[uint64](1), stratabox.Ptr[uint64](2), stratabox.Ptr[uint64](3)},
			IdempotencyKeys: []string{"go-k0-" + runSuffix, "go-k1-" + runSuffix, "go-k2-" + runSuffix},
		}, stratabox.WithConcurrency(3), stratabox.WithFailOnError(true))
		if err != nil || len(execResults) != 3 {
			t.Fatalf("RunShellAll failed: %d, %v", len(execResults), err)
		}
		for i, r := range execResults {
			if !r.OK() || !r.Value.OK() || strings.TrimSpace(r.Value.Stdout) != fmt.Sprintf("GRP_%d", i) {
				t.Fatalf("group[%d] RunShellAll mismatch: %+v", i, r)
			}
		}

		// UpdateNetworkRulesAll + ListModifiedFilesAll + RefreshAll
		if netRes, err := group.UpdateNetworkRulesAll(ctx, &stratabox.GroupNetworkRulesRequest{
			NetworkRules: map[string]bool{"pypi": false},
		}, stratabox.WithFailOnError(true)); err != nil || len(netRes) != 3 {
			t.Fatalf("UpdateNetworkRulesAll failed: %d, %v", len(netRes), err)
		}
		if diffRes, err := group.ListModifiedFilesAll(ctx, stratabox.WithFailOnError(true)); err != nil || len(diffRes) != 3 {
			t.Fatalf("ListModifiedFilesAll failed: %d, %v", len(diffRes), err)
		}
		if refRes, err := group.RefreshAll(ctx, stratabox.WithFailOnError(true)); err != nil || len(refRes) != 3 {
			t.Fatalf("RefreshAll failed: %d, %v", len(refRes), err)
		}

		if pRes, err := group.PauseAll(ctx); err != nil || len(pRes) != 3 {
			t.Fatalf("PauseAll failed: %d, %v", len(pRes), err)
		}
		if rRes, err := group.ResumeAll(ctx); err != nil || len(rRes) != 3 {
			t.Fatalf("ResumeAll failed: %d, %v", len(rRes), err)
		}
		if sRes, err := group.StopAll(ctx); err != nil || len(sRes) != 3 {
			t.Fatalf("StopAll failed: %d, %v", len(sRes), err)
		}
	})

	t.Run("ListSandboxesAndStopProjectSandboxes", func(t *testing.T) {
		projectID := "proj-go-e2e-" + runSuffix
		t.Cleanup(func() {
			_, _ = client.StopProjectSandboxes(context.Background(), projectID)
		})

		created, err := client.CreateProject(ctx, &stratabox.CreateProjectRequest{
			ProjectID: projectID,
			Name:      "Go SDK Live E2E Project",
			Quotas: stratabox.ProjectQuotas{
				MaxCPUCores:       4,
				MaxMemoryMB:       2048,
				MaxSandboxesTotal: 2,
				MaxSandboxesPerBackend: map[stratabox.BackendKind]uint32{
					stratabox.BackendContainer: 2,
				},
			},
			Permissions: []stratabox.Permission{
				stratabox.PermissionCreate,
				stratabox.PermissionDelete,
				stratabox.PermissionPause,
			},
			IssueInitialToken: true,
		})
		if err != nil {
			t.Fatalf("CreateProject failed: %v", err)
		}
		if created.InitialToken == "" {
			t.Fatalf("expected non-empty InitialToken")
		}

		// Disable retries on 429 so the quota saturation assertion fails fast.
		projClient := stratabox.NewClient(
			client.Endpoint(),
			stratabox.WithToken(created.InitialToken),
			stratabox.WithRetryStatuses(503),
		)

		sbxA, err := projClient.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
			TaskID:        "go-ops-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("RunContainer A failed: %v", err)
		}
		sbxB, err := projClient.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
			TaskID:        "go-ops-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("RunContainer B failed: %v", err)
		}

		// 3rd container exceeds project quota (2/2) -> 429 ErrQuotaExceeded.
		_, err = projClient.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
		})
		if !errors.Is(err, stratabox.ErrQuotaExceeded) {
			t.Fatalf("expected ErrQuotaExceeded at 2/2 quota, got %v", err)
		}

		listed, err := client.ListSandboxes(ctx, &stratabox.ListSandboxesFilter{ProjectID: projectID})
		if err != nil {
			t.Fatalf("ListSandboxes failed: %v", err)
		}
		if len(listed) != 2 {
			t.Fatalf("ListSandboxes returned %d items, want 2", len(listed))
		}

		stopped, err := client.StopProjectSandboxes(ctx, projectID)
		if err != nil {
			t.Fatalf("StopProjectSandboxes failed: %v", err)
		}
		if stopped.StoppedCount() != 2 || len(stopped.StoppedIDs) != 2 || len(stopped.Failed) != 0 {
			t.Fatalf("unexpected StopProjectSandboxes result: %+v", stopped)
		}
		wantStopped := map[string]bool{sbxA.ID(): true, sbxB.ID(): true}
		for _, sid := range stopped.StoppedIDs {
			if !wantStopped[sid] {
				t.Fatalf("unexpected stopped sandbox id: %s", sid)
			}
		}

		listedAfter, err := client.ListSandboxes(ctx, &stratabox.ListSandboxesFilter{ProjectID: projectID})
		if err != nil || len(listedAfter) != 0 {
			t.Fatalf("expected 0 sandboxes after StopProjectSandboxes, got %d, err=%v", len(listedAfter), err)
		}

		sbxC, err := projClient.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
		})
		if err != nil {
			t.Fatalf("RunContainer after quota release failed: %v", err)
		}
		defer sbxC.Close()
	})

	t.Run("LocalCluster", func(t *testing.T) {
		cluster, err := stratabox.StartLocalCluster(ctx, &stratabox.LocalClusterConfig{
			Edges:          1,
			StartupTimeout: 30 * time.Second,
		})
		if err != nil {
			t.Fatalf("StartLocalCluster failed: %v", err)
		}
		defer cluster.Close()

		if !cluster.IsRunning() || cluster.PID() <= 0 || cluster.Endpoint() == "" {
			t.Fatalf("unexpected LocalCluster state: running=%v pid=%d endpoint=%q",
				cluster.IsRunning(), cluster.PID(), cluster.Endpoint())
		}
		if cluster.ReadyManifest() == nil {
			t.Fatalf("expected non-nil ReadyManifest")
		}

		lcClient := cluster.Client()
		health, err := lcClient.Healthz(ctx)
		if err != nil || health["status"] != "ok" {
			t.Fatalf("LocalCluster Healthz failed: %+v, %v", health, err)
		}

		sbx, err := lcClient.RunContainer(ctx, &stratabox.ContainerRunArgs{
			BaseLayer:     "base:default",
			MemoryLimitMB: 256,
			CPUCoresLimit: 1,
			TaskID:        "go-local-cluster-" + runSuffix,
		})
		if err != nil {
			t.Fatalf("LocalCluster RunContainer failed: %v", err)
		}
		res, err := sbx.RunShell(ctx, "echo LOCAL_CLUSTER_GO_OK")
		_ = sbx.Close()
		if err != nil || !res.OK() || strings.TrimSpace(res.Stdout) != "LOCAL_CLUSTER_GO_OK" {
			t.Fatalf("LocalCluster RunShell failed: %+v, %v", res, err)
		}

		if err := cluster.Close(); err != nil {
			t.Fatalf("LocalCluster Close failed: %v", err)
		}
		if cluster.IsRunning() {
			t.Fatalf("expected LocalCluster.IsRunning() == false after Close()")
		}
	})

	t.Run("ForkPTYPreviewAndDirectEdgeStreams", func(t *testing.T) {
		parent, err := client.RunContainer(
			ctx,
			&stratabox.ContainerRunArgs{
				BaseLayer:       "base:default",
				MemoryLimitMB:   256,
				CPUCoresLimit:   1,
				GpuMode:         stratabox.GpuModeNone,
				KnowledgeCutoff: "2025-03-01",
				BlockedRepos:    []string{"django/django"},
				TaskID:          "go-e2e-stream-" + runSuffix,
			},
		)
		if err != nil {
			t.Fatalf("RunContainer with policy fields failed: %v", err)
		}
		defer parent.Close()

		info := parent.Info()
		if info.KnowledgeCutoff != "2025-03-01" || len(info.BlockedRepos) != 1 || info.BlockedRepos[0] != "django/django" {
			t.Fatalf("unexpected SandboxInfo policy fields: %+v", info)
		}

		// Stateless PreviewURL & PreviewURLWithDomain
		previewDefault, err := parent.PreviewURL(8000)
		if err != nil || !strings.Contains(previewDefault, "8000-"+parent.ID()+".sandbox.localhost") {
			t.Fatalf("unexpected default PreviewURL: %q, %v", previewDefault, err)
		}
		previewCustom, err := parent.PreviewURLWithDomain(8000, "sandbox.example.com")
		if err != nil || previewCustom != "https://8000-"+parent.ID()+".sandbox.example.com" {
			t.Fatalf("unexpected custom PreviewURLWithDomain: %q, %v", previewCustom, err)
		}

		// Zero-copy raw binary upload & download + Direct-Edge HMAC transfer ticket
		ticket, err := parent.CreateTransferTicket(ctx)
		if err != nil || ticket.Ticket == "" || ticket.EdgeEndpoint == "" {
			t.Fatalf("CreateTransferTicket failed: %+v, %v", ticket, err)
		}
		rawPayload := bytes.Repeat([]byte("GO_RAW_EDGE_STREAM_"), 512)
		wr, err := parent.UploadFileStream(ctx, "/workspace/streamed.bin", bytes.NewReader(rawPayload), &stratabox.RawFileUploadOptions{
			Mode:       stratabox.Ptr[uint32](0o644),
			DirectEdge: true,
		})
		if err != nil || wr.BytesWritten != uint64(len(rawPayload)) {
			t.Fatalf("UploadFileStream(DirectEdge) failed: %+v, %v", wr, err)
		}

		dlStream, err := parent.DownloadFileStream(ctx, "/workspace/streamed.bin", &stratabox.RawFileDownloadOptions{
			DirectEdge: true,
		})
		if err != nil {
			t.Fatalf("DownloadFileStream(DirectEdge) failed: %v", err)
		}
		gotRaw, err := dlStream.ReadAll()
		if err != nil || !bytes.Equal(gotRaw, rawPayload) {
			t.Fatalf("DownloadFileStream payload mismatch: len=%d want=%d err=%v", len(gotRaw), len(rawPayload), err)
		}

		tarStream, err := parent.DownloadTarStream(ctx, "/workspace", &stratabox.RawTarDownloadOptions{
			DirectEdge: true,
		})
		if err != nil {
			t.Fatalf("DownloadTarStream(DirectEdge) failed: %v", err)
		}
		tarBytes, err := tarStream.ReadAll()
		if err != nil || len(tarBytes) == 0 {
			t.Fatalf("DownloadTarStream returned empty payload: len=%d err=%v", len(tarBytes), err)
		}
		extractDir := filepath.Join(t.TempDir(), "tar_stream_out")
		if err := stratabox.SafeExtractTarBytes(tarBytes, extractDir); err != nil {
			t.Fatalf("SafeExtractTarBytes on DownloadTarStream failed: %v", err)
		}

		// Interactive Full-Duplex WebSocket PTY
		ptyCtx, cancelPty := context.WithTimeout(ctx, 15*time.Second)
		defer cancelPty()
		pty, err := parent.ConnectPTY(
			ptyCtx,
			stratabox.WithPtyCmd("/bin/sh"),
			stratabox.WithPtySize(100, 30),
			stratabox.WithPtyCwd("/workspace"),
		)
		if err != nil {
			t.Fatalf("ConnectPTY failed: %v", err)
		}
		defer pty.Close()

		if err := pty.Resize(ptyCtx, 120, 40); err != nil {
			t.Fatalf("pty.Resize failed: %v", err)
		}
		if err := pty.SendStdin(ptyCtx, []byte("echo GO_PTY_WS_OK && exit 0\n")); err != nil {
			t.Fatalf("pty.SendStdin failed: %v", err)
		}

		var ptyOut strings.Builder
		var sawExit bool
		for {
			ev, err := pty.NextEvent(ptyCtx)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("pty.NextEvent failed: %v", err)
			}
			switch e := ev.(type) {
			case stratabox.PtyEventOutput:
				ptyOut.Write(e.Data)
			case stratabox.PtyEventExit:
				sawExit = true
				if e.ExitCode != 0 {
					t.Fatalf("unexpected PTY exit code %d", e.ExitCode)
				}
			case stratabox.PtyEventError:
				t.Fatalf("unexpected PTY error event: %s", e.Message)
			}
			if sawExit {
				break
			}
		}
		if !strings.Contains(ptyOut.String(), "GO_PTY_WS_OK") {
			t.Fatalf("expected GO_PTY_WS_OK in PTY output, got %q", ptyOut.String())
		}

		// Parallel Universe Fork -> verify forked sandboxes inherit /workspace/streamed.bin.
		clones, err := parent.Fork(ctx, 2, stratabox.WithForkRestoreMode(stratabox.SnapshotRestoreAuto))
		if err != nil {
			t.Fatalf("parent.Fork(2) failed: %v", err)
		}
		forkGroup := stratabox.NewSandboxGroup(clones...)
		defer forkGroup.Close()

		forkExec, err := forkGroup.RunShellAll(ctx, &stratabox.GroupExecRequest{
			Command: "wc -c < /workspace/streamed.bin",
		}, stratabox.WithFailOnError(true))
		if err != nil || len(forkExec) != 2 {
			t.Fatalf("forkGroup.RunShellAll failed: %v", err)
		}
		for i, r := range forkExec {
			if strings.TrimSpace(r.Value.Stdout) != fmt.Sprintf("%d", len(rawPayload)) {
				t.Fatalf("forked clone[%d] file size = %q, want %d", i, r.Value.Stdout, len(rawPayload))
			}
		}
	})
}
