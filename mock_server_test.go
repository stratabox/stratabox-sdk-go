package stratabox

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func sampleSandboxInfo(id string, backend BackendKind, state SandboxState) SandboxInfo {
	edge, _ := ExtractEdgeID(id)
	if edge == "" {
		edge = "edge-01"
	}
	return SandboxInfo{
		SandboxID:      id,
		EdgeID:         edge,
		Backend:        backend,
		State:          state,
		ProjectID:      "root",
		QoSClass:       QoSBE,
		MemoryLimitMB:  512,
		CPUCoresLimit:  2,
		TTLRunningStop: 300,
		TTLMaxLifetime: 14400,
		InitUser:       "root",
		BaseLayer:      "base:default",
		CreatedAtMS:    1700000000000,
		LastActiveAtMS: 1700000000000,
	}
}

func newFullMockServer(t *testing.T, sbxID string) *httptest.Server {
	t.Helper()

	var mu sync.Mutex
	seen := map[string]int{}
	record := func(key string) {
		mu.Lock()
		seen[key]++
		mu.Unlock()
	}

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			if got := r.Header.Get("Authorization"); got != "Bearer test-token-123" {
				writeJSON(w, http.StatusUnauthorized, map[string]any{
					"code":    "UNAUTHORIZED",
					"message": "bad token: " + got,
				})
				return
			}
		}

		body, _ := io.ReadAll(r.Body)
		record(r.Method + " " + r.URL.Path)

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/healthz":
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": "1.0"})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			var req map[string]any
			if err := json.Unmarshal(body, &req); err != nil {
				t.Errorf("unmarshal create sandbox: %v", err)
			}
			for k, v := range req {
				if v == nil {
					t.Errorf("create sandbox field %q serialized as null", k)
				}
			}
			backendStr, _ := req["backend"].(string)
			bk, _ := ParseBackendKind(backendStr)
			id, _ := FormatSandboxID("edge-01", bk, "aabbccdd11223344")
			info := sampleSandboxInfo(id, bk, SandboxStateRunning)
			if base, ok := req["base_layer"].(string); ok {
				info.BaseLayer = base
			}
			if tid, ok := req["task_id"].(string); ok {
				info.TaskID = tid
			}
			if idle, ok := req["idle_auto_pause_ms"].(float64); ok {
				u := uint64(idle)
				info.IdleAutoPauseMS = &u
			}
			writeJSON(w, http.StatusOK, info)

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes":
			if r.URL.Query().Get("project_id") != "proj-a" ||
				r.URL.Query().Get("state") != "RUNNING" ||
				r.URL.Query().Get("backend") != "container" ||
				r.URL.Query().Get("task_id") != "t1" ||
				r.URL.Query().Get("include_stopped") != "true" {
				t.Errorf("unexpected list sandboxes query: %s", r.URL.RawQuery)
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"sandboxes": []SandboxInfo{sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning)},
			})

		case r.Method == http.MethodDelete && r.URL.Path == "/v1/sandboxes":
			if r.URL.Query().Get("project_id") != "proj-a" {
				t.Errorf("unexpected batch stop query: %s", r.URL.RawQuery)
			}
			writeJSON(w, http.StatusOK, BatchStopResult{
				StoppedIDs: []string{sbxID},
				Failed:     map[string]string{},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+sbxID:
			writeJSON(w, http.StatusOK, sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning))

		case r.Method == http.MethodDelete && r.URL.Path == "/v1/sandboxes/"+sbxID:
			writeJSON(w, http.StatusOK, StopSandboxResult{SandboxID: sbxID, State: SandboxStateStopped})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/exec":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			if req["session_id"] != "sess-1" || req["cmd"] != "echo hi" || req["cwd"] != "/tmp" || req["user"] != "root" || req["rollout_id"] != "roll-7" || req["idempotency_key"] != "k1" {
				t.Errorf("unexpected exec payload: %v", req)
			}
			pid := uint32(4321)
			writeJSON(w, http.StatusOK, ExecResult{
				ExitCode:        0,
				Stdout:          "hi\n",
				Stderr:          "",
				DurationMS:      12,
				ReplayedFromLog: false,
				BackgroundPID:   &pid,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/write":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			decoded, _ := base64.StdEncoding.DecodeString(req["content_b64"].(string))
			writeJSON(w, http.StatusOK, FileWriteResult{
				Path:         req["path"].(string),
				BytesWritten: uint64(len(decoded)),
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/read":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			payload := []byte("hello bytes")
			writeJSON(w, http.StatusOK, map[string]any{
				"path":        req["path"],
				"content_b64": base64.StdEncoding.EncodeToString(payload),
				"size_bytes":  len(payload),
				"truncated":   false,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/batch_write":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			if files, ok := req["files"].([]any); ok && len(files) > 0 {
				writeJSON(w, http.StatusOK, BatchFileWriteResult{FilesWritten: len(files), BytesWritten: 10})
			} else if tb64, ok := req["tar_b64"].(string); ok && tb64 != "" {
				raw, _ := base64.StdEncoding.DecodeString(tb64)
				writeJSON(w, http.StatusOK, BatchFileWriteResult{FilesWritten: 2, BytesWritten: uint64(len(raw))})
			} else {
				writeJSON(w, http.StatusBadRequest, map[string]any{"code": "INVALID_ARGUMENT", "message": "empty batch"})
			}

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/list":
			writeJSON(w, http.StatusOK, FileListResult{
				Path: "/workspace",
				Entries: []FileEntry{
					{Name: "a.txt", Path: "/workspace/a.txt", SizeBytes: 5, Mode: 0o644},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/stat":
			writeJSON(w, http.StatusOK, FileStatResult{
				Path: "/workspace/a.txt", Exists: true, IsFile: true, SizeBytes: 5, Mode: 0o644,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/delete":
			writeJSON(w, http.StatusOK, FileDeleteResult{Path: "/workspace/a.txt", Deleted: true})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+sbxID+"/diff_files":
			writeJSON(w, http.StatusOK, map[string]any{
				"files": []ModifiedFileEntry{
					{Path: "/workspace/new.py", Change: FileChangeAdded, SizeBytes: 42},
					{Path: "/etc/old.conf", Change: FileChangeDeleted, SizeBytes: 0},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/http":
			respBytes := []byte(`{"pong":true}`)
			writeJSON(w, http.StatusOK, map[string]any{
				"status":   200,
				"headers":  map[string]string{"X-Test": "1"},
				"body_b64": base64.StdEncoding.EncodeToString(respBytes),
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/stream/start":
			writeJSON(w, http.StatusOK, StreamStartResult{StreamID: "str-1", SessionID: "default"})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/stream/input":
			writeJSON(w, http.StatusOK, StreamInputResult{Accepted: true})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/stream/poll":
			b64 := base64.StdEncoding.EncodeToString([]byte("stream-out\n"))
			ec := int32(0)
			writeJSON(w, http.StatusOK, map[string]any{
				"stream_id": "str-1",
				"done":      true,
				"truncated": false,
				"frames": []map[string]any{
					{"seq": 1, "channel": "stdout", "data_b64": b64, "eof": false},
					{"seq": 2, "channel": "exit", "exit_code": ec, "eof": true},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/sessions/sess-1/close":
			writeJSON(w, http.StatusOK, CloseSessionResult{SessionID: "sess-1", Closed: true, KilledProcesses: 2})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/pause":
			writeJSON(w, http.StatusOK, PauseResult{
				SandboxID: sbxID, State: SandboxStatePaused,
				ReclaimedBytes: 4096, CgroupReclaimedBytes: 4096, AdvisedVMABytes: 8192,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/resume":
			writeJSON(w, http.StatusOK, ResumeResult{
				SandboxID: sbxID, State: SandboxStateRunning, AutoResumed: false, DurationMS: 9,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/"+sbxID+"/pack_diff":
			writeJSON(w, http.StatusOK, PackDiffResult{
				LayerID: "ws/snap:v1", LayerKind: LayerKindWorkspace, SizeBytes: 2048, ScrubbedEntries: 3,
			})

		case r.Method == http.MethodPatch && r.URL.Path == "/v1/sandboxes/"+sbxID+"/network_rules":
			writeJSON(w, http.StatusOK, UpdateNetworkRulesResult{
				SandboxID:              sbxID,
				NetworkRules:           map[string]bool{"pypi": false},
				CustomNetworkAllowlist: []string{"10.0.0.1:443"},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/fncall/invoke":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			if req["use_warm_python"] != true || req["gpu_mode"] != "shared" {
				t.Errorf("unexpected fncall payload: %v", req)
			}
			writeJSON(w, http.StatusOK, FnCallResult{
				ExitCode: 0, Stdout: "42\n", CompileDurationMS: 1, RunDurationMS: 3, WarmHit: true, EdgeID: "edge-01",
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/layers":
			if r.URL.Query().Get("kind") != "workspace" || r.URL.Query().Get("prefix") != "ws/" {
				t.Errorf("unexpected list layers query: %s", r.URL.RawQuery)
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"layers": []LayerInfo{{LayerID: "ws/demo:v1", Kind: LayerKindWorkspace, SizeBytes: 123, SHA256: strings.Repeat("a", 64), EdgeIDs: []string{"edge-01"}}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/layers":
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			if ov, ok := req["overwrite"].(bool); ok && !ov {
				writeJSON(w, http.StatusConflict, map[string]any{
					"code":    "ALREADY_EXISTS",
					"message": "layer already exists",
				})
				return
			}
			writeJSON(w, http.StatusOK, LayerInfo{
				LayerID: req["layer_id"].(string), Kind: LayerKindWorkspace, SizeBytes: 512, SHA256: strings.Repeat("b", 64), EdgeIDs: []string{"edge-01"},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/layers/ws/demo:v1":
			writeJSON(w, http.StatusOK, LayerInfo{
				LayerID: "ws/demo:v1", Kind: LayerKindWorkspace, SizeBytes: 512, SHA256: strings.Repeat("b", 64), EdgeIDs: []string{"edge-01"},
			})

		case r.Method == http.MethodHead && r.URL.Path == "/v1/layers/ws/demo:v1":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodHead && r.URL.Path == "/v1/layers/ws/missing:v1":
			w.WriteHeader(http.StatusNotFound)

		case r.Method == http.MethodDelete && r.URL.Path == "/v1/layers/ws/demo:v1":
			writeJSON(w, http.StatusOK, DeleteLayerResult{LayerID: "ws/demo:v1", Deleted: true, DeletedEdges: []string{"edge-01"}})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/iam/projects":
			writeJSON(w, http.StatusOK, CreateProjectResult{
				Project: Project{
					ProjectID: "proj-a", Name: "Team A",
					Permissions: []Permission{PermissionCreate, PermissionDelete},
					Quotas:      ProjectQuotas{MaxCPUCores: 8, MaxMemoryMB: 4096, MaxSandboxesTotal: 4},
				},
				InitialToken: "tok-initial",
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/iam/projects/proj-a":
			writeJSON(w, http.StatusOK, Project{
				ProjectID: "proj-a", Name: "Team A",
				Quotas: ProjectQuotas{MaxCPUCores: 8, MaxMemoryMB: 4096, MaxSandboxesTotal: 4},
			})

		case r.Method == http.MethodPatch && r.URL.Path == "/v1/iam/projects/proj-a/quotas":
			writeJSON(w, http.StatusOK, Project{
				ProjectID: "proj-a", Name: "Team A",
				Quotas: ProjectQuotas{MaxCPUCores: 16, MaxMemoryMB: 8192, MaxSandboxesTotal: 8},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/iam/tokens":
			writeJSON(w, http.StatusOK, IssueTokenResult{
				Token: "tok-scoped", TokenID: "tid-1",
				Auth: AuthContext{TokenID: "tid-1", Principal: "worker", ProjectID: "proj-a", Permissions: []Permission{PermissionCreate}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/watcher/fleet":
			writeJSON(w, http.StatusOK, FleetSnapshot{
				Version: 5, TimestampMS: 1700000000000, OnPremUtilization: 0.25,
				Edges: []EdgeHeartbeatSnapshot{{
					EdgeID: "edge-01", Healthy: true, Endpoint: "http://127.0.0.1:9001",
					ActiveSandboxes: 2, MaxSandboxes: 10, MemoryUsedMB: 1024, MemoryTotalMB: 4096, CPUUtilization: 0.3,
				}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/watcher/edges/register":
			writeJSON(w, http.StatusOK, RegisterEdgeResult{Registered: true, FleetSize: 2})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/placement/select":
			writeJSON(w, http.StatusOK, PlacementSelectResult{EdgeID: "edge-01", Endpoint: "http://127.0.0.1:9001", EffectiveLoad: 0.2})

		default:
			t.Errorf("unhandled request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}
