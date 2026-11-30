# StrataBox Go SDK (`stratabox-sdk-go`)

**Official, zero-dependency idiomatic Go SDK for [StrataBox](https://github.com/stratabox/stratabox) — high-density, composable elastic sandbox infrastructure for agentic RL and large-scale evaluation.**

[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](go.mod)
[![Zero Dependencies](https://img.shields.io/badge/Dependencies-0%20(stdlib%20only)-brightgreen.svg)](go.mod)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

[English](README.md) | [简体中文](README_CN.md)

---

## Highlights

- **Zero External Dependencies**: Built solely on the Go 1.22+ standard library (`net`, `crypto/tls`, `crypto/sha1`, `crypto/rand`, `net/http`, `encoding/json`, `archive/tar`, `compress/gzip`, `math/rand/v2`).
- **Complete StrataBox REST & WebSocket Support**: Covers `FnCall`, `Container`, `MicroVM` (Firecracker), and `FullVM` (QEMU/KVM) backends, parallel-universe `Fork` (`1..=128` UFFD/file clones), full-duplex RFC 6455 WebSocket `ConnectPTY`, stateless wildcard `PreviewURL`, zero-copy binary streaming (`UploadFileStream`, `DownloadFileStream`, `DownloadTarStream`) with Direct-Edge HMAC transfer tickets (`CreateTransferTicket`), GPU/MIG scheduling (`GpuMode`, `GpuCount`, `AllocatedGpus`), L7 temporal evaluation guards (`KnowledgeCutoff`, `BlockedRepos`), composable immutable layers (`ImportOCILayer`, `UploadLayerStream` / `UploadLayerFile`), `DownloadTar` / `DownloadDir` with Zip-Slip protection, VM snapshots & clone, in-sandbox HTTP proxy, pause/auto-resume, `pack_diff`, live eBPF/`nftables` firewall rules, multi-level IAM, and Watcher/Placement APIs.
- **Environment Resolution & Local Cluster**: `NewDefaultClient()` / `NewClientFromEnv()` resolve `STRATABOX_ENDPOINT` (default `http://127.0.0.1:18080`), `STRATABOX_TOKEN` (default `stratabox-root-token`), and `STRATABOX_PREVIEW_DOMAIN` (default `sandbox.localhost`), and `StartLocalCluster` manages an ephemeral local `stratabox-daemon cluster`.
- **Context-First & Concurrency-Safe**: Every network method accepts `context.Context` first. `*Client` and `*Sandbox` are safe for concurrent goroutine use (`go test -race` verified).
- **Resilient HTTP Transport**: Disables ambient `HTTP_PROXY` by default, configures a high-concurrency connection pool (`1024` max / `256` keep-alive per host), implements equal-jitter exponential backoff with `Retry-After` and `ctx.Done()` support for `429`/`503`, and separates client-side `TransportTimeoutError` (`ErrTransportTimeout`) from server-side `504 TIMEOUT` (`ErrTimeout`).
- **Batch Rollouts (`*SandboxGroup`)**: Bounded-concurrency worker semaphore, deterministic order preservation, automatic rollback (`WithCleanupOnError(true)`), and per-sandbox error-isolated batch operations (`RunShellAll`, `WriteFileAll`, `RefreshAll`, `UpdateNetworkRulesAll`, `ListModifiedFilesAll`, `PauseAll`, `ResumeAll`, `StopAll`, `Close`).

---

## Installation

```bash
go get github.com/stratabox/stratabox-sdk-go
```

```go
import stratabox "github.com/stratabox/stratabox-sdk-go"
```

---

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	stratabox "github.com/stratabox/stratabox-sdk-go"
)

func main() {
	ctx := context.Background()

	// Zero-arg auto-resolution:
	//   STRATABOX_ENDPOINT -> http://127.0.0.1:18080
	//   STRATABOX_TOKEN    -> stratabox-root-token
	client := stratabox.NewDefaultClient()

	sbx, err := client.RunContainer(ctx, &stratabox.ContainerRunArgs{
		BaseLayer:       "base:default",
		MemoryLimitMB:   512,
		CPUMillicores:   stratabox.Ptr[uint32](1500), // 1.5 vCPU
		QoSClass:        stratabox.QoSLS,
		IdleAutoPauseMS: stratabox.Ptr[uint64](60_000),
		InitDirs:        []string{"/workspace/logs", "/workspace/artifacts"},
		TaskID:          "quickstart",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer sbx.Close()

	// Write multiple files in a single atomic request
	_, err = sbx.WriteFiles(ctx, map[string][]byte{
		"/workspace/app.py": []byte("print('hello from stratabox')\n"),
	})
	if err != nil {
		log.Fatal(err)
	}

	// Run stateful shell commands inside chronus
	res, err := sbx.RunShell(ctx, "python3 /workspace/app.py",
		stratabox.WithSessionID("default"),
		stratabox.WithCwd("/workspace"),
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("exit=%d stdout=%q\n", res.ExitCode, res.Stdout)

	// Safely download & extract a sandbox directory (Zip-Slip / symlink protected)
	if _, err := sbx.DownloadDir(ctx, "/workspace", "./downloaded-workspace"); err != nil {
		log.Fatal(err)
	}

	// Inspect OverlayFS upperdir mutations
	diffs, err := sbx.ListModifiedFiles(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, d := range diffs {
		fmt.Printf("[%s] %s (%d bytes)\n", d.Change, d.Path, d.SizeBytes)
	}
}
```

---

## Core Workflows

### Ephemeral Local Cluster (`LocalCluster`)

```go
cluster, err := stratabox.StartLocalCluster(ctx, &stratabox.LocalClusterConfig{
	Edges: 2, // auto-discovers stratabox-daemon and static musl stratabox-agent
})
if err != nil {
	log.Fatal(err)
}
defer cluster.Close() // SIGTERM -> 5s grace -> SIGKILL process group + temp cleanup

client := cluster.Client()
sbx, err := client.RunContainer(ctx, nil)
```

### Unified & Backend-Specific Launchers

```go
// Switch backends seamlessly via RunSandbox (CreateSandboxArgs alias)
uvm, err := client.RunSandbox(ctx, &stratabox.CreateSandboxArgs{
	Backend:        stratabox.BackendMicroVM,
	BaseLayer:      "base:default",
	MemoryLimitMB:  256,
	CPUCoresLimit:  2,
	ScratchQuotaMB: stratabox.Ptr[uint64](2048),
	DNSServers:     []string{"1.1.1.1"},
	ApplyOCIConfig: stratabox.Ptr(true),
})

// Or use dedicated helpers: RunContainer / RunMicroVM / RunVM
vm, err := client.RunVM(ctx, &stratabox.VMRunArgs{
	BaseLayer:     "base:fullvm",
	MemoryLimitMB: 512,
	CPUCoresLimit: 2,
})

// Stateless sub-5ms FnCall fast path with env & workspace output capture
fnRes, err := client.RunFnCall(ctx, &stratabox.FnCallArgs{
	Language:             "python",
	Code:                 "import os; open('out.txt','w').write(os.environ['GREETING']); print('ok')",
	Env:                  map[string]string{"GREETING": "hello"},
	ReturnWorkspaceFiles: true,
	UseWarmPython:        true,
	GPUMode:              stratabox.GPUModeNone,
})
// fnRes.OutputFiles["out.txt"] == []byte("hello")
```

### Batch Rollouts with `SandboxGroup`

```go
group, err := client.RunContainerGroup(
	ctx,
	&stratabox.ContainerRunArgs{
		BaseLayer:     "base:default",
		MemoryLimitMB: 256,
		CPUCoresLimit: 1,
	},
	16,
	stratabox.WithConcurrency(8),
	stratabox.WithCleanupOnError(true),
)
if err != nil {
	return err
}
defer group.Close()

// Broadcast or per-sandbox shell execution with full ExecRequest metadata & error isolation
execResults, err := group.RunShellAll(ctx, &stratabox.GroupExecRequest{
	Command:        "pytest -q",
	Cwd:            "/workspace",
	RolloutID:      "rollout-42",
	StepSeq:        stratabox.Ptr[uint64](1),
	MaxOutputBytes: 1024 * 1024,
}, stratabox.WithConcurrency(8))
for _, r := range execResults {
	if !r.OK() {
		log.Printf("sandbox %s failed: %v", r.SandboxID, r.Err)
	}
}

// Batch file write, firewall update, refresh, diff inspection, and lifecycle control
_, _ = group.WriteFileAll(ctx, &stratabox.GroupWriteFileRequest{
	Path: "/workspace/prompt.txt",
	Data: []byte("solve task\n"),
})
_, _ = group.UpdateNetworkRulesAll(ctx, &stratabox.GroupNetworkRulesRequest{
	NetworkRules: map[string]bool{"pypi": false},
})
_, _ = group.ListModifiedFilesAll(ctx)
_, _ = group.RefreshAll(ctx)
_, _ = group.PauseAll(ctx)
_, _ = group.ResumeAll(ctx)
```

For heterogeneous groups spanning multiple backends or configs, use `client.RunSandboxGroup(ctx, []*stratabox.SandboxRunArgs{...}, opts...)` (or `RunContainerGroupArgs` / `RunMicroVMGroupArgs` / `RunVMGroupArgs`).

### Immutable Layer Catalog, OCI Import & O(1) Streaming Upload

```go
// Import an OCI image directly on edge host
baseInfo, err := client.ImportOCILayer(ctx, &stratabox.ImportOCILayerRequest{
	LayerID: "base:py312",
	Source:  "docker:python:3.12-slim",
})

// Stream a tar/tar.gz or OCI tar file directly from disk in O(1) RAM (with retries)
streamInfo, err := client.UploadLayerFile(
	ctx,
	"ws/my-repo:v1",
	"./repo.tar.gz",
	stratabox.WithLayerKind(stratabox.LayerKindWorkspace),
	stratabox.WithLayerFormat(stratabox.LayerFormatRootfsTar),
)

// Or stream directly from any io.Reader (e.g. io.Pipe) with zero buffering
_, err = client.UploadLayerStream(ctx, "base:oci-pipe", reader,
	stratabox.WithLayerKind(stratabox.LayerKindBase),
	stratabox.WithLayerFormat(stratabox.LayerFormatOCITar),
)

// Pack & upload a local directory, check existence, list, inspect, or delete
exists, err := client.LayerExists(ctx, "ws/my-repo:v1")
layers, err := client.ListLayers(ctx, &stratabox.ListLayersFilter{Kind: stratabox.LayerKindWorkspace, Prefix: "ws/"})
layer, err := client.GetLayer(ctx, "ws/my-repo:v1")
deleted, err := client.DeleteLayer(ctx, "ws/my-repo:v1")
```

### VM Snapshots, Cross-Sandbox Cloning & Parallel-Universe `Fork`

```go
// Capture an explicit VM snapshot and clone with lazy UFFD demand paging
snapRes, err := uvm.CreateSnapshot(ctx, &stratabox.CreateSnapshotRequest{
	SnapshotID:   "snap-warm-01",
	SnapshotKind: stratabox.SnapshotKindFull,
	KeepRunning:  stratabox.Ptr(true),
})
clone, err := client.CloneSnapshot(ctx, snapRes.Snapshot.SnapshotID, &stratabox.CloneSnapshotRequest{
	RestoreMode: stratabox.SnapshotRestoreUFFD,
	QoSClass:    stratabox.QoSLS,
})
defer clone.Close()

// Fork 8 parallel rollout universes directly from a live sandbox (POST /v1/sandboxes/{id}/fork)
clones, err := uvm.Fork(
	ctx,
	8,
	stratabox.WithForkRestoreMode(stratabox.SnapshotRestoreUFFD),
	stratabox.WithForkTTLSecs(600),
	stratabox.WithForkAutoPauseIdleSecs(60),
	stratabox.WithForkLabel("experiment", "mcts-step-4"),
)
if err != nil {
	log.Fatal(err)
}
branchGroup := stratabox.NewSandboxGroup(clones...)
defer branchGroup.Close()

// Execute candidate rollouts concurrently across all forked universes
results, _ := branchGroup.RunShellAll(ctx, &stratabox.GroupExecRequest{
	Command: "pytest -q",
})
```

### Interactive Full-Duplex WebSocket PTY (`ConnectPTY`)

`ConnectPTY` speaks RFC 6455 directly over Go's stdlib `net.Dialer` + `crypto/tls` (`ws://` and `wss://`) with thread-safe concurrent write locking (`SendStdin`, `Resize`, `SendSignal`, `SendEOF`) and automatic `Ping` -> `Pong` handling:

```go
pty, err := sbx.ConnectPTY(
	ctx,
	stratabox.WithPtyCmd("/bin/bash"),
	stratabox.WithPtySize(120, 40),
	stratabox.WithPtyCwd("/workspace"),
)
if err != nil {
	log.Fatal(err)
}
defer pty.Close()

// Safe to call Resize (e.g. on SIGWINCH) and SendStdin concurrently with NextEvent
go func() {
	_ = pty.Resize(ctx, 132, 43)
	_ = pty.SendStdin(ctx, []byte("echo 'hello from pty' && exit 0\n"))
}()

for {
	ev, err := pty.NextEvent(ctx)
	if errors.Is(err, io.EOF) {
		break
	}
	if err != nil {
		log.Fatal(err)
	}
	switch e := ev.(type) {
	case stratabox.PtyEventOutput:
		os.Stdout.Write(e.Data)
	case stratabox.PtyEventExit:
		fmt.Printf("\nprocess exited with %d\n", e.ExitCode)
	case stratabox.PtyEventError:
		log.Printf("remote PTY error: %s", e.Message)
	}
}
```

### Stateless Wildcard Preview URLs (`PreviewURL`)

```go
// Default / client-configured domain (preserves scheme & port from client endpoint):
// -> "http://8000-<sandbox_id>.sandbox.localhost:18080"
localURL, err := sbx.PreviewURL(8000)

// Explicit custom wildcard domain:
// -> "https://8000-<sandbox_id>.sandbox.yourdomain.com"
prodURL, err := sbx.PreviewURLWithDomain(8000, "sandbox.yourdomain.com")
```

### GPU / MIG Scheduling & Temporal Anti-Contamination (`KnowledgeCutoff` / `BlockedRepos`)

```go
gpuSbx, err := client.RunContainer(
	ctx,
	&stratabox.ContainerRunArgs{
		ContainerImage:  "nvcr.io/nvidia/pytorch:24.10-py3",
		MemoryLimitMB:   16384,
		CPUCoresLimit:   8,
		GpuMode:         stratabox.GpuModeExclusiveMIG,
		GpuCount:        stratabox.Ptr[uint32](1),
		KnowledgeCutoff: "2025-03-01",
		BlockedRepos:    []string{"django/django", "https://github.com/pallets/flask.git"},
	},
	// Functional options are also supported across RunSandbox / RunContainer / RunMicroVM / RunFullVM:
	stratabox.WithGpuMode(stratabox.GpuModeExclusiveMIG),
)
if err != nil {
	log.Fatal(err)
}
defer gpuSbx.Close()
fmt.Printf("allocated GPUs: %v\n", gpuSbx.Info().AllocatedGpus)
```

### Zero-Copy Binary File Streaming & Direct-Edge HMAC Transfer Tickets

Stream multi-GiB checkpoints directly from any `io.Reader` (`PUT .../files/raw`) or to disk (`GET .../files/raw`, `GET .../files/tar_stream`) with zero Base64 overhead. Setting `DirectEdge: true` automatically mints, caches, and refreshes short-lived HMAC-SHA256 tickets (`POST /v1/sandboxes/{id}/transfer_ticket`) and streams straight to `stratabox-edge` via `x-stratabox-transfer-ticket`, bypassing Control-Plane data-plane bandwidth:

```go
file, err := os.Open("./checkpoint.safetensors")
if err != nil {
	log.Fatal(err)
}
defer file.Close()

// Zero-copy upload directly to the owning Edge node
written, err := sbx.UploadFileStream(ctx, "/workspace/checkpoint.safetensors", file, &stratabox.RawFileUploadOptions{
	Mode:       stratabox.Ptr[uint32](0o644),
	DirectEdge: true,
})

// Zero-copy binary download stream (reports AutoResumed from x-stratabox-auto-resumed)
stream, err := sbx.DownloadFileStream(ctx, "/workspace/checkpoint.safetensors", &stratabox.RawFileDownloadOptions{
	DirectEdge: true,
})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("auto-resumed=%v\n", stream.AutoResumed)
_, err = stream.WriteToPath("./downloaded.safetensors") // closes stream automatically

// Stream a sandbox directory as raw .tar.gz bytes in O(1) memory
tarStream, err := sbx.DownloadTarStream(ctx, "/workspace/artifacts", &stratabox.RawTarDownloadOptions{
	DirectEdge: true,
})
if err != nil {
	log.Fatal(err)
}
_, err = tarStream.WriteToPath("./artifacts.tar.gz")
```

### Error Handling (`errors.Is` & `errors.As`)

Every non-2xx API response decodes into a typed `*stratabox.APIError`, while client-side HTTP failures return `*stratabox.TransportError` or `*stratabox.TransportTimeoutError` (distinct from server-side `ErrTimeout`):

```go
_, err := client.GetSandbox(ctx, "stratabox-edge-01-ctr-missing")
if errors.Is(err, stratabox.ErrNotFound) {
	// Handle 404 NOT_FOUND
}
if errors.Is(err, stratabox.ErrTransportTimeout) {
	// Client-side HTTP timeout (does NOT match stratabox.ErrTimeout)
}
if errors.Is(err, stratabox.ErrTimeout) {
	// Server-side 408 / 504 TIMEOUT
}

var apiErr *stratabox.APIError
if errors.As(err, &apiErr) {
	fmt.Printf("code=%s status=%d edge=%s msg=%s\n",
		apiErr.Code, apiErr.StatusCode, apiErr.EdgeID, apiErr.Message)
}
```

| ErrorCode / Type | HTTP Status | Sentinel Error | Placement Retryable |
| :--- | :---: | :--- | :---: |
| `INVALID_ARGUMENT` | 400 | `stratabox.ErrInvalidArgument` (`ErrInvalidSandboxID`, `ErrUnsafeArchive`) | No |
| `UNAUTHORIZED` | 401 | `stratabox.ErrUnauthorized` | No |
| `FORBIDDEN` | 403 | `stratabox.ErrForbidden` | No |
| `NOT_FOUND` | 404 | `stratabox.ErrNotFound` | No |
| `ALREADY_EXISTS` | 409 | `stratabox.ErrAlreadyExists` | No |
| `QUOTA_EXCEEDED` | 429 | `stratabox.ErrQuotaExceeded` | No |
| `INTERNAL` | 500 | `stratabox.ErrInternal` | No |
| `SANDBOX_FAILED` | 502 | `stratabox.ErrSandboxFailed` | No |
| `RESOURCE_EXHAUSTED` | 503 | `stratabox.ErrResourceExhausted` | Yes |
| `TIMEOUT` (server) | 504 / 408 | `stratabox.ErrTimeout` | No |
| `*TransportError` | 503 | `stratabox.ErrTransport` (also `ErrInternal`) | — |
| `*TransportTimeoutError` | 504 | `stratabox.ErrTransportTimeout` (also `ErrTransport`, NOT `ErrTimeout`) | — |

### Client Options

| Option | Default | Description |
| :--- | :--- | :--- |
| `WithEndpoint(url)` | `STRATABOX_ENDPOINT` or `"http://127.0.0.1:18080"` | Override control-plane base URL. |
| `WithToken(token)` | `STRATABOX_TOKEN` or `"stratabox-root-token"` | Bearer token sent in `Authorization` header (pass `""` to explicitly omit). |
| `WithPreviewDomain(domain)` | `STRATABOX_PREVIEW_DOMAIN` or `"sandbox.localhost"` | Default wildcard base domain used by `Sandbox.PreviewURL`. |
| `WithTimeout(d)` | `60s` | Default per-request HTTP timeout. |
| `WithHTTPClient(hc)` | Managed `*http.Client` | Supply a custom `*http.Client`. |
| `WithMaxRetries(n)` | `4` | Max retry attempts for retryable statuses and idempotent transport errors. |
| `WithRetryBackoff(base, max)` | `50ms`, `2s` | Base and max delay for equal-jitter exponential backoff (`Retry-After` honored). |
| `WithRetryStatuses(codes...)` | `429, 503` | HTTP status codes triggering automatic backoff retry. |
| `WithMaxConnections(max, keepalive)` | `1024, 256` | Managed transport connection pool bounds per host. |
| `WithProxyFromEnvironment(enabled)` | `false` | Disables `HTTP_PROXY` by default so cluster traffic is never hijacked. |

### O(1) Sandbox ID Codec

```go
parts, err := stratabox.ParseSandboxID("stratabox-edge-01-ctr-0123456789abcdef")
// parts.EdgeID == "edge-01", parts.Backend == stratabox.BackendContainer, parts.UID == "0123456789abcdef"

edgeID, err := stratabox.ExtractEdgeID("stratabox-gpu.node_9-uvm-99ff00")
// edgeID == "gpu.node_9"
```

---

## Testing

### Unit Tests (No Cluster Required)

```bash
go vet ./...
go test -race -v ./...
```

### Live Cluster Integration Tests

Start a StrataBox cluster (e.g. `stratabox-daemon cluster --listen 127.0.0.1:18080 --edges 2`), then run:

```bash
STRATABOX_ENDPOINT=http://127.0.0.1:18080 \
STRATABOX_TOKEN=stratabox-root-token \
go test -v -race -run TestLiveCluster ./...
```

---

## License

Dual-licensed under either of:

- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)

at your option.
