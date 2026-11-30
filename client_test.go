package stratabox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultConstantsAndZeroArgEnvResolution(t *testing.T) {
	if DefaultEndpoint != "http://127.0.0.1:18080" || DefaultStrataBoxEndpoint != "http://127.0.0.1:18080" {
		t.Fatalf("unexpected DefaultEndpoint: %q", DefaultEndpoint)
	}
	if DefaultToken != "stratabox-root-token" || DefaultStrataBoxToken != DefaultRootToken {
		t.Fatalf("unexpected DefaultToken: %q", DefaultToken)
	}
	if EnvStrataBoxEndpoint != "STRATABOX_ENDPOINT" || EnvStrataBoxToken != "STRATABOX_TOKEN" {
		t.Fatalf("unexpected env constants")
	}
	if DefaultFileWriteChunkBytes != 16*1024*1024 || DefaultFileReadChunkBytes != 16*1024*1024 {
		t.Fatalf("unexpected chunk size defaults")
	}

	t.Setenv("STRATABOX_ENDPOINT", "")
	t.Setenv("STRATABOX_TOKEN", "")

	cZero := NewDefaultClient()
	if cZero.Endpoint() != "http://127.0.0.1:18080" || cZero.Token() != "stratabox-root-token" {
		t.Fatalf("NewDefaultClient() = (%q, %q)", cZero.Endpoint(), cZero.Token())
	}
	cEnvEmpty := NewClientFromEnv()
	if cEnvEmpty.Endpoint() != "http://127.0.0.1:18080" || cEnvEmpty.Token() != "stratabox-root-token" {
		t.Fatalf("NewClientFromEnv() = (%q, %q)", cEnvEmpty.Endpoint(), cEnvEmpty.Token())
	}
	cBlank := NewClient("")
	if cBlank.Endpoint() != "http://127.0.0.1:18080" || cBlank.Token() != "stratabox-root-token" {
		t.Fatalf("NewClient(\"\") = (%q, %q)", cBlank.Endpoint(), cBlank.Token())
	}

	t.Setenv("STRATABOX_ENDPOINT", "   \t ")
	t.Setenv("STRATABOX_TOKEN", "\n  ")
	cWS := NewDefaultClient()
	if cWS.Endpoint() != "http://127.0.0.1:18080" || cWS.Token() != "stratabox-root-token" {
		t.Fatalf("whitespace env fallback = (%q, %q)", cWS.Endpoint(), cWS.Token())
	}

	var seenAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer srv.Close()

	t.Setenv("STRATABOX_ENDPOINT", "  "+srv.URL+"/  ")
	t.Setenv("STRATABOX_TOKEN", "  env-secret-tok  ")

	cEnv := NewClientFromEnv()
	if cEnv.Endpoint() != srv.URL || cEnv.Token() != "env-secret-tok" {
		t.Fatalf("env resolution = (%q, %q), want (%q, %q)", cEnv.Endpoint(), cEnv.Token(), srv.URL, "env-secret-tok")
	}
	if _, err := cEnv.Healthz(context.Background()); err != nil {
		t.Fatalf("Healthz via env client failed: %v", err)
	}
	if seenAuth != "Bearer env-secret-tok" {
		t.Fatalf("Authorization header = %q, want %q", seenAuth, "Bearer env-secret-tok")
	}

	cExp := NewClient("http://127.0.0.1:28080/", WithToken("explicit-tok"))
	if cExp.Endpoint() != "http://127.0.0.1:28080" || cExp.Token() != "explicit-tok" {
		t.Fatalf("explicit args = (%q, %q)", cExp.Endpoint(), cExp.Token())
	}
	cOpt := NewDefaultClient(WithEndpoint("http://127.0.0.1:28081/"), WithToken("opt-tok"))
	if cOpt.Endpoint() != "http://127.0.0.1:28081" || cOpt.Token() != "opt-tok" {
		t.Fatalf("WithEndpoint/WithToken = (%q, %q)", cOpt.Endpoint(), cOpt.Token())
	}

	cNoAuth := NewClient(srv.URL, WithToken(""))
	if cNoAuth.Token() != "" {
		t.Fatalf("expected empty token for WithToken(\"\"), got %q", cNoAuth.Token())
	}
	seenAuth = "sentinel"
	if _, err := cNoAuth.Healthz(context.Background()); err != nil {
		t.Fatalf("Healthz without auth failed: %v", err)
	}
	if seenAuth != "" {
		t.Fatalf("expected empty Authorization header with WithToken(\"\"), got %q", seenAuth)
	}
}

func TestClientTransportDefaultsAndOptions(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer srv.Close()

	c := NewClient(srv.URL, WithMaxConnections(512, 128))
	tr, ok := c.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", c.httpClient.Transport)
	}
	if tr.Proxy != nil {
		t.Fatalf("expected Proxy to be nil by default")
	}
	if tr.MaxConnsPerHost != 512 || tr.MaxIdleConns != 512 || tr.MaxIdleConnsPerHost != 128 {
		t.Fatalf("unexpected transport limits: MaxConnsPerHost=%d MaxIdleConns=%d MaxIdleConnsPerHost=%d",
			tr.MaxConnsPerHost, tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}

	health, err := c.Healthz(context.Background())
	if err != nil {
		t.Fatalf("Healthz failed despite HTTP_PROXY set: %v", err)
	}
	if health["status"] != "ok" {
		t.Fatalf("unexpected healthz response: %v", health)
	}

	cProxy := NewClient(srv.URL, WithProxyFromEnvironment(true))
	trProxy := cProxy.httpClient.Transport.(*http.Transport)
	if trProxy.Proxy == nil {
		t.Fatalf("expected Proxy to be non-nil when WithProxyFromEnvironment(true)")
	}
}

func TestAllClientAndSandboxEndpoints(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-01-ctr-aabbccdd11223344"
	srv := newFullMockServer(t, sbxID)
	defer srv.Close()

	ctx := context.Background()
	client := NewClient(srv.URL, WithToken("test-token-123"))

	h, err := client.Healthz(ctx)
	if err != nil || h["status"] != "ok" {
		t.Fatalf("Healthz = %v, %v", h, err)
	}

	sbx, err := client.RunContainer(ctx, &ContainerRunArgs{
		BaseLayer:       "base:default",
		MemoryLimitMB:   512,
		CPUCoresLimit:   2,
		IdleAutoPauseMS: Ptr[uint64](1500),
		TaskID:          "task-1",
	})
	if err != nil {
		t.Fatalf("RunContainer: %v", err)
	}
	if sbx.ID() != sbxID || sbx.EdgeID() != "edge-01" || sbx.Backend() != BackendContainer {
		t.Fatalf("unexpected sandbox identity: id=%s edge=%s backend=%s", sbx.ID(), sbx.EdgeID(), sbx.Backend())
	}
	if sbx.Info().IdleAutoPauseMS == nil || *sbx.Info().IdleAutoPauseMS != 1500 {
		t.Fatalf("expected IdleAutoPauseMS=1500, got %v", sbx.Info().IdleAutoPauseMS)
	}

	if uvm, err := client.RunMicroVM(ctx, &MicroVMRunArgs{EnableDockerDisk: true}); err != nil || uvm.Backend() != BackendMicroVM {
		t.Fatalf("RunMicroVM = %v, %v", uvm, err)
	}
	if vm, err := client.RunVM(ctx, nil); err != nil || vm.Backend() != BackendFullVM {
		t.Fatalf("RunVM = %v, %v", vm, err)
	}
	if uni, err := client.RunSandbox(ctx, &SandboxRunArgs{Backend: BackendMicroVM, BaseLayer: "base:default"}); err != nil || uni.Backend() != BackendMicroVM {
		t.Fatalf("RunSandbox = %v, %v", uni, err)
	}

	fetched, err := client.GetSandbox(ctx, sbxID)
	if err != nil || fetched.ID() != sbxID {
		t.Fatalf("GetSandbox: %v, %v", fetched, err)
	}
	list, err := client.ListSandboxes(ctx, &ListSandboxesFilter{
		ProjectID: "proj-a", State: SandboxStateRunning, Backend: BackendContainer, TaskID: "t1", IncludeStopped: true,
	})
	if err != nil || len(list) != 1 {
		t.Fatalf("ListSandboxes = %v, %v", list, err)
	}
	batchStop, err := client.StopProjectSandboxes(ctx, "proj-a")
	if err != nil || len(batchStop.StoppedIDs) != 1 || batchStop.StoppedCount() != 1 {
		t.Fatalf("StopProjectSandboxes = %v, %v", batchStop, err)
	}

	fnRes, err := client.RunFnCall(ctx, &FnCallArgs{
		Language:      "python",
		Code:          "print(42)",
		Files:         map[string]string{"a.py": "X=1"},
		BinaryFiles:   map[string][]byte{"b.bin": {1, 2, 3}},
		Stdin:         Ptr("in\n"),
		UseWarmPython: true,
		GPUMode:       GPUModeShared,
	})
	if err != nil || !fnRes.OK() || fnRes.DurationMS() != 4 || !fnRes.WarmHit {
		t.Fatalf("RunFnCall = %+v, %v", fnRes, err)
	}

	if _, err := sbx.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	execRes, err := sbx.RunShell(ctx, "echo hi",
		WithSessionID("sess-1"),
		WithCwd("/tmp"),
		WithEnv(map[string]string{"FOO": "bar"}),
		WithUser("root"),
		WithExecTimeout(10*time.Second),
		WithMaxOutputBytes(1024),
		WithBackground(true),
		WithStdin("hello"),
		WithRolloutID("roll-7"),
		WithStepSeq(1),
		WithIdempotencyKey("k1"),
	)
	if err != nil || !execRes.OK() || execRes.BackgroundPID == nil || *execRes.BackgroundPID != 4321 {
		t.Fatalf("RunShell = %+v, %v", execRes, err)
	}

	if wRes, err := sbx.WriteFile(ctx, "/workspace/a.txt", []byte("hello"), WithFileMode(0o644), WithCreateDirs(true)); err != nil || wRes.BytesWritten != 5 {
		t.Fatalf("WriteFile = %+v, %v", wRes, err)
	}
	if raw, err := sbx.ReadFile(ctx, "/workspace/a.txt", WithOffset(0), WithMaxBytes(64)); err != nil || string(raw) != "hello bytes" {
		t.Fatalf("ReadFile = %q, %v", raw, err)
	}
	if txt, err := sbx.ReadText(ctx, "/workspace/a.txt"); err != nil || txt != "hello bytes" {
		t.Fatalf("ReadText = %q, %v", txt, err)
	}
	if bw, err := sbx.WriteFiles(ctx, map[string][]byte{"/workspace/1": []byte("a"), "/workspace/2": []byte("b")}); err != nil || bw.FilesWritten != 2 {
		t.Fatalf("WriteFiles = %+v, %v", bw, err)
	}
	localDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(localDir, "f.txt"), []byte("tar-data"), 0o644)
	if ud, err := sbx.UploadDir(ctx, localDir, "/workspace/dir"); err != nil || ud.FilesWritten != 2 {
		t.Fatalf("UploadDir = %+v, %v", ud, err)
	}
	if ut, err := sbx.UploadTar(ctx, []byte("tarbytes"), ""); err != nil || ut.BytesWritten != 8 {
		t.Fatalf("UploadTar = %+v, %v", ut, err)
	}
	if fl, err := sbx.ListFiles(ctx, "/workspace"); err != nil || len(fl.Entries) != 1 {
		t.Fatalf("ListFiles = %+v, %v", fl, err)
	}
	if st, err := sbx.StatFile(ctx, "/workspace/a.txt"); err != nil || !st.Exists || !st.IsFile {
		t.Fatalf("StatFile = %+v, %v", st, err)
	}
	if del, err := sbx.DeleteFile(ctx, "/workspace/a.txt", false); err != nil || !del.Deleted {
		t.Fatalf("DeleteFile = %+v, %v", del, err)
	}
	if diffs, err := sbx.ListModifiedFiles(ctx); err != nil || len(diffs) != 2 || diffs[0].Change != FileChangeAdded || diffs[0].Kind() != FileChangeAdded || diffs[1].Change != FileChangeDeleted || diffs[1].Kind() != FileChangeDeleted {
		t.Fatalf("ListModifiedFiles = %+v, %v", diffs, err)
	}

	httpRes, err := sbx.HTTPRequest(ctx, &HTTPProxyRequest{
		Method: "post", URL: "http://127.0.0.1:8080/ping", Headers: map[string]string{"A": "B"}, Body: []byte("hi"), Timeout: 5 * time.Second,
	})
	if err != nil || httpRes.Status != 200 {
		t.Fatalf("HTTPRequest = %+v, %v", httpRes, err)
	}
	var parsed map[string]bool
	if err := httpRes.DecodeJSON(&parsed); err != nil || !parsed["pong"] {
		t.Fatalf("HTTPRequest DecodeJSON = %v, %v", parsed, err)
	}

	ss, err := sbx.StreamStart(ctx, &StreamStartRequest{Cmd: "cat"})
	if err != nil || ss.StreamID != "str-1" {
		t.Fatalf("StreamStart = %+v, %v", ss, err)
	}
	if si, err := sbx.StreamInput(ctx, &StreamInputRequest{StreamID: "str-1", Data: []byte("hi\n"), EOF: true}); err != nil || !si.Accepted {
		t.Fatalf("StreamInput = %+v, %v", si, err)
	}
	sp, err := sbx.StreamPoll(ctx, &StreamPollRequest{StreamID: "str-1", AfterSeq: Ptr[uint64](0), WaitMS: Ptr[uint64](100)})
	if err != nil || !sp.Done || len(sp.Frames) != 2 || sp.Frames[0].Text() != "stream-out\n" || *sp.Frames[1].ExitCode != 0 {
		t.Fatalf("StreamPoll = %+v, %v", sp, err)
	}
	if cs, err := sbx.CloseSession(ctx, "sess-1"); err != nil || !cs.Closed || cs.KilledProcesses != 2 {
		t.Fatalf("CloseSession = %+v, %v", cs, err)
	}

	pr, err := sbx.Pause(ctx)
	if err != nil || pr.State != SandboxStatePaused || sbx.State() != SandboxStatePaused {
		t.Fatalf("Pause = %+v, state=%s, err=%v", pr, sbx.State(), err)
	}
	if _, err := sbx.StatFile(ctx, "/workspace/a.txt"); err != nil {
		t.Fatalf("StatFile while paused: %v", err)
	}
	if sbx.State() != SandboxStateRunning {
		t.Fatalf("expected auto-resume to update local state to RUNNING, got %s", sbx.State())
	}
	if _, err := sbx.Pause(ctx); err != nil {
		t.Fatalf("second Pause: %v", err)
	}
	if rr, err := sbx.Resume(ctx); err != nil || rr.State != SandboxStateRunning || sbx.State() != SandboxStateRunning {
		t.Fatalf("Resume = %+v, state=%s, err=%v", rr, sbx.State(), err)
	}

	if pd, err := sbx.PackDiff(ctx, &PackDiffRequest{LayerID: "ws/snap:v1", ScrubPaths: []string{"/root/.cache"}}); err != nil || pd.ScrubbedEntries != 3 {
		t.Fatalf("PackDiff = %+v, %v", pd, err)
	}
	if nr, err := sbx.UpdateNetworkRules(ctx, map[string]bool{"pypi": false}, []string{"10.0.0.1:443"}); err != nil || nr.NetworkRules["pypi"] != false {
		t.Fatalf("UpdateNetworkRules = %+v, %v", nr, err)
	}
	if stopRes, err := sbx.Stop(ctx); err != nil || stopRes.State != SandboxStateStopped || sbx.State() != SandboxStateStopped {
		t.Fatalf("Stop = %+v, %v", stopRes, err)
	}
	if err := sbx.Close(); err != nil {
		t.Fatalf("Close after Stop: %v", err)
	}
	if _, err := client.StopSandbox(ctx, sbxID); err != nil {
		t.Fatalf("StopSandbox: %v", err)
	}

	if layers, err := client.ListLayers(ctx, &ListLayersFilter{Kind: LayerKindWorkspace, Prefix: "ws/"}); err != nil || len(layers) != 1 {
		t.Fatalf("ListLayers = %+v, %v", layers, err)
	}
	if up, err := client.UploadLayerDir(ctx, "ws/demo:v1", localDir, WithLayerKind(LayerKindWorkspace)); err != nil || up.LayerID != "ws/demo:v1" {
		t.Fatalf("UploadLayerDir = %+v, %v", up, err)
	}
	if _, err := client.UploadLayerArchive(ctx, "ws/demo:v1", []byte("tar"), WithOverwrite(false)); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("UploadLayerArchive overwrite=false expected ErrAlreadyExists, got %v", err)
	}
	if gl, err := client.GetLayer(ctx, "ws/demo:v1"); err != nil || gl.LayerID != "ws/demo:v1" {
		t.Fatalf("GetLayer = %+v, %v", gl, err)
	}
	if ok, err := client.LayerExists(ctx, "ws/demo:v1"); err != nil || !ok {
		t.Fatalf("LayerExists existing = %v, %v", ok, err)
	}
	if ok, err := client.LayerExists(ctx, "ws/missing:v1"); err != nil || ok {
		t.Fatalf("LayerExists missing = %v, %v", ok, err)
	}
	if dl, err := client.DeleteLayer(ctx, "ws/demo:v1"); err != nil || !dl.Deleted {
		t.Fatalf("DeleteLayer = %+v, %v", dl, err)
	}

	cp, err := client.CreateProject(ctx, &CreateProjectRequest{
		ProjectID:         "proj-a",
		Name:              "Team A",
		Quotas:            ProjectQuotas{MaxCPUCores: 8, MaxMemoryMB: 4096, MaxSandboxesTotal: 4, MaxSandboxesPerBackend: map[BackendKind]uint32{BackendContainer: 4}},
		Permissions:       []Permission{PermissionCreate, PermissionDelete},
		IssueInitialToken: true,
	})
	if err != nil || cp.InitialToken != "tok-initial" {
		t.Fatalf("CreateProject = %+v, %v", cp, err)
	}
	if gp, err := client.GetProject(ctx, "proj-a"); err != nil || gp.ProjectID != "proj-a" {
		t.Fatalf("GetProject = %+v, %v", gp, err)
	}
	if upq, err := client.UpdateProjectQuotas(ctx, "proj-a", &ProjectQuotas{MaxCPUCores: 16, MaxMemoryMB: 8192, MaxSandboxesTotal: 8}); err != nil || upq.Quotas.MaxCPUCores != 16 {
		t.Fatalf("UpdateProjectQuotas = %+v, %v", upq, err)
	}
	if tok, err := client.IssueToken(ctx, &IssueTokenRequest{ProjectID: "proj-a", Principal: "worker", Permissions: []Permission{PermissionCreate}, TTLSecs: Ptr[uint64](600)}); err != nil || tok.Token != "tok-scoped" {
		t.Fatalf("IssueToken = %+v, %v", tok, err)
	}
	fleet, err := client.GetFleet(ctx)
	if err != nil || len(fleet.Edges) != 1 || fleet.Edges[0].LoadRatio() != 0.2 {
		t.Fatalf("GetFleet = %+v, %v", fleet, err)
	}
	if reg, err := client.RegisterEdge(ctx, &RegisterEdgeRequest{EdgeID: "edge-02", Endpoint: "http://127.0.0.1:9002"}); err != nil || !reg.Registered {
		t.Fatalf("RegisterEdge = %+v, %v", reg, err)
	}
	if sel, err := client.SelectPlacement(ctx, &PlacementSelectRequest{Backend: BackendContainer, MemoryLimitMB: 512, CPUCoresLimit: 1}); err != nil || sel.EdgeID != "edge-01" {
		t.Fatalf("SelectPlacement = %+v, %v", sel, err)
	}
}
