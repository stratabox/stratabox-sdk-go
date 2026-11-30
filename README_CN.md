# StrataBox Go SDK (`stratabox-sdk-go`)

**[StrataBox](https://github.com/stratabox/stratabox) 官方零外部依赖 Go SDK —— 面向智能体强化学习（Agentic RL）与大规模评测的高密度可组合弹性沙箱平台客户端。**

[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](go.mod)
[![Zero Dependencies](https://img.shields.io/badge/Dependencies-0%20(stdlib%20only)-brightgreen.svg)](go.mod)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

[English](README.md) | [简体中文](README_CN.md)

---

## 核心特性

- **零外部依赖**：基于 Go 1.22+ 标准库实现（`net`、`crypto/tls`、`crypto/sha1`、`crypto/rand`、`net/http`、`encoding/json`、`archive/tar`、`compress/gzip`、`math/rand/v2`），无任何第三方依赖负担。
- **完整支持 StrataBox REST 与 WebSocket 协议**：涵盖 `FnCall`、`Container`、`MicroVM`（Firecracker）与 `FullVM`（QEMU/KVM）四大后端，支持平行宇宙批量克隆 `Fork`（`1..=128` 并发 UFFD/文件克隆）、全双工 RFC 6455 WebSocket 交互式终端 `ConnectPTY`、无状态泛域名端口预览 `PreviewURL`、零拷贝二进制流式传输（`UploadFileStream` / `DownloadFileStream` / `DownloadTarStream`）与 Direct-Edge HMAC 直连票据（`CreateTransferTicket`）、GPU/MIG 调度（`GpuMode` / `GpuCount` / `AllocatedGpus`）、L7 时序评测防污染策略（`KnowledgeCutoff` / `BlockedRepos`）、可组合不可变层（`ImportOCILayer`、`UploadLayerStream` / `UploadLayerFile`）、带 Zip-Slip 防护的 `DownloadTar` / `DownloadDir`、VM 快照与克隆、沙箱内 HTTP 代理、暂停与透明自动恢复、`pack_diff`、实时 eBPF/`nftables` 防火墙规则、多级 IAM 及 Watcher/Placement 接口。
- **环境变量自动解析与本地集群管理**：提供 `NewDefaultClient()` / `NewClientFromEnv()` 自动解析 `STRATABOX_ENDPOINT`（默认 `http://127.0.0.1:18080`）、`STRATABOX_TOKEN`（默认 `stratabox-root-token`）与 `STRATABOX_PREVIEW_DOMAIN`（默认 `sandbox.localhost`），并提供 `StartLocalCluster` 拉起并自动清理本地 `stratabox-daemon cluster`。
- **Context 优先与并发安全**：所有网络方法均以 `context.Context` 为首个参数；`*Client` 与 `*Sandbox` 支持多 goroutine 并发安全共享（通过 `go test -race` 校验）。
- **健壮的 HTTP 传输层**：默认禁用环境变量 `HTTP_PROXY` 拦截，内置高并发连接池（默认单主机 `1024` 最大连接 / `256` 长连接保活），对 `429`/`503` 实现带 `Retry-After` 的等幅抖动指数退避，并将客户端超时 `*TransportTimeoutError`（`ErrTransportTimeout`）与服务端 `504 TIMEOUT`（`ErrTimeout`）清晰区分。
- **批量并发编排（`*SandboxGroup`）**：内置有界并发信号量、顺序保持、部分失败自动回滚（`WithCleanupOnError(true)`），并提供按沙箱错误隔离的 `RunShellAll` / `WriteFileAll` / `RefreshAll` / `UpdateNetworkRulesAll` / `ListModifiedFilesAll` / `PauseAll` / `ResumeAll` / `StopAll` / `Close`。

---

## 安装

```bash
go get github.com/stratabox/stratabox-sdk-go
```

```go
import stratabox "github.com/stratabox/stratabox-sdk-go"
```

---

## 快速开始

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

	// 零参数自动解析环境变量与默认值：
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

	// 单次请求原子批量写入多个文件
	_, err = sbx.WriteFiles(ctx, map[string][]byte{
		"/workspace/app.py": []byte("print('hello from stratabox')\n"),
	})
	if err != nil {
		log.Fatal(err)
	}

	// 在有状态 chronus 会话中执行 Shell 命令
	res, err := sbx.RunShell(ctx, "python3 /workspace/app.py",
		stratabox.WithSessionID("default"),
		stratabox.WithCwd("/workspace"),
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("exit=%d stdout=%q\n", res.ExitCode, res.Stdout)

	// 安全下载并解压沙箱目录（内置 Zip-Slip / 符号链接逃逸 / 特殊设备文件防护）
	if _, err := sbx.DownloadDir(ctx, "/workspace", "./downloaded-workspace"); err != nil {
		log.Fatal(err)
	}

	// 查看 OverlayFS upperdir 文件变更列表（added / modified / deleted）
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

## 核心用法

### 本地临时集群（`LocalCluster`）

```go
cluster, err := stratabox.StartLocalCluster(ctx, &stratabox.LocalClusterConfig{
	Edges: 2, // 自动发现 stratabox-daemon 与静态 musl stratabox-agent
})
if err != nil {
	log.Fatal(err)
}
defer cluster.Close() // SIGTERM -> 5s 宽限 -> SIGKILL 进程组并清理临时目录

client := cluster.Client()
sbx, err := client.RunContainer(ctx, nil)
```

### 统一接口与按后端启动

```go
// 使用 RunSandbox 统一切换后端（Container / MicroVM / FullVM）
uvm, err := client.RunSandbox(ctx, &stratabox.CreateSandboxArgs{
	Backend:        stratabox.BackendMicroVM,
	BaseLayer:      "base:default",
	MemoryLimitMB:  256,
	CPUCoresLimit:  2,
	ScratchQuotaMB: stratabox.Ptr[uint64](2048),
	DNSServers:     []string{"1.1.1.1"},
	ApplyOCIConfig: stratabox.Ptr(true),
})

// 或直接调用专用方法：RunContainer / RunMicroVM / RunVM
vm, err := client.RunVM(ctx, &stratabox.VMRunArgs{
	BaseLayer:     "base:fullvm",
	MemoryLimitMB: 512,
	CPUCoresLimit: 2,
})

// 无状态亚 5ms 级 FnCall 快路径（支持环境变量与工作区产物回传）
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

### 使用 `SandboxGroup` 进行批量并发启动与编排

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

// 批量执行 Shell（支持广播或按沙箱命令/元数据，错误按沙箱隔离）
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

// 批量写文件、动态更新防火墙规则、刷新状态、查看 diff 及暂停恢复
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

如需在同一批次中混合不同后端或不同配置，请使用 `client.RunSandboxGroup(ctx, []*stratabox.SandboxRunArgs{...}, opts...)`（以及 `RunContainerGroupArgs` / `RunMicroVMGroupArgs` / `RunVMGroupArgs`）。

### 不可变层目录、OCI 导入与 O(1) 流式上传

```go
// 在 Edge 节点上直接导入 OCI 镜像为不可变基础层
baseInfo, err := client.ImportOCILayer(ctx, &stratabox.ImportOCILayerRequest{
	LayerID: "base:py312",
	Source:  "docker:python:3.12-slim",
})

// 直接从磁盘 O(1) 内存流式上传 .tar/.tar.gz 或 OCI tar（支持 429/503 自动重试）
streamInfo, err := client.UploadLayerFile(
	ctx,
	"ws/my-repo:v1",
	"./repo.tar.gz",
	stratabox.WithLayerKind(stratabox.LayerKindWorkspace),
	stratabox.WithLayerFormat(stratabox.LayerFormatRootfsTar),
)

// 或从任意 io.Reader（如 io.Pipe）零缓冲直接流式上传
_, err = client.UploadLayerStream(ctx, "base:oci-pipe", reader,
	stratabox.WithLayerKind(stratabox.LayerKindBase),
	stratabox.WithLayerFormat(stratabox.LayerFormatOCITar),
)

// 目录打包上传、存在性检查、列表查询、详情与删除
exists, err := client.LayerExists(ctx, "ws/my-repo:v1")
layers, err := client.ListLayers(ctx, &stratabox.ListLayersFilter{Kind: stratabox.LayerKindWorkspace, Prefix: "ws/"})
layer, err := client.GetLayer(ctx, "ws/my-repo:v1")
deleted, err := client.DeleteLayer(ctx, "ws/my-repo:v1")
```

### VM 快照、跨沙箱克隆与平行宇宙 `Fork`

```go
// 创建显式 VM 快照并通过 UFFD 按需缺页恢复进行克隆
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

// 直接从运行中沙箱一键 Fork 出 8 个并行演化分支（POST /v1/sandboxes/{id}/fork）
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

// 对所有 Fork 分支并发执行候选动作与测试验证
results, _ := branchGroup.RunShellAll(ctx, &stratabox.GroupExecRequest{
	Command: "pytest -q",
})
```

### 全双工交互式 WebSocket PTY（`ConnectPTY`）

`ConnectPTY` 基于纯标准库 `net.Dialer` + `crypto/tls` 实现 RFC 6455 WebSocket 协议（支持 `ws://` 与 `wss://`），内置写互斥锁保证多 goroutine 并发发送 `SendStdin` / `Resize`（如 `SIGWINCH`）/ `SendSignal` / `SendEOF` 零竞争，并自动处理分片续帧与 `Ping` -> `Pong` 心跳：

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

// 支持独立 goroutine 并发调整窗口大小与写入标准输入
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
		fmt.Printf("\n进程已退出，状态码=%d\n", e.ExitCode)
	case stratabox.PtyEventError:
		log.Printf("远端 PTY 错误: %s", e.Message)
	}
}
```

### 无状态泛域名预览地址（`PreviewURL`）

```go
// 默认或客户端配置的预览域名（自动继承客户端 Endpoint 的协议与端口）：
// -> "http://8000-<sandbox_id>.sandbox.localhost:18080"
localURL, err := sbx.PreviewURL(8000)

// 指定自定义公网泛域名：
// -> "https://8000-<sandbox_id>.sandbox.yourdomain.com"
prodURL, err := sbx.PreviewURLWithDomain(8000, "sandbox.yourdomain.com")
```

### GPU / MIG 调度与 L7 时序防污染策略（`KnowledgeCutoff` / `BlockedRepos`）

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
	// 同时支持在 RunSandbox / RunContainer / RunMicroVM / RunFullVM 中使用 Functional Options：
	stratabox.WithGpuMode(stratabox.GpuModeExclusiveMIG),
)
if err != nil {
	log.Fatal(err)
}
defer gpuSbx.Close()
fmt.Printf("已分配 GPU: %v\n", gpuSbx.Info().AllocatedGpus)
```

### 零拷贝二进制文件流式传输与 Direct-Edge HMAC 直连票据

直接从任意 `io.Reader` 流式上传（`PUT .../files/raw`）或流式下载大文件与目录归档（`GET .../files/raw`、`GET .../files/tar_stream`），零 Base64 编码开销且 O(1) 内存占用。开启 `DirectEdge: true` 时会自动签发、缓存并在临近过期前刷新 HMAC-SHA256 传输票据（`POST /v1/sandboxes/{id}/transfer_ticket`），携带 `x-stratabox-transfer-ticket` 直连所属 `stratabox-edge` 节点，完全旁路控制面带宽：

```go
file, err := os.Open("./checkpoint.safetensors")
if err != nil {
	log.Fatal(err)
}
defer file.Close()

// 零拷贝流式直传至所属 Edge 节点
written, err := sbx.UploadFileStream(ctx, "/workspace/checkpoint.safetensors", file, &stratabox.RawFileUploadOptions{
	Mode:       stratabox.Ptr[uint32](0o644),
	DirectEdge: true,
})

// 零拷贝二进制流式下载（通过 x-stratabox-auto-resumed 响应头上报 AutoResumed）
stream, err := sbx.DownloadFileStream(ctx, "/workspace/checkpoint.safetensors", &stratabox.RawFileDownloadOptions{
	DirectEdge: true,
})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("auto-resumed=%v\n", stream.AutoResumed)
_, err = stream.WriteToPath("./downloaded.safetensors") // 写入完成后自动关闭流

// O(1) 内存直接流式拉取目录 .tar.gz 归档
tarStream, err := sbx.DownloadTarStream(ctx, "/workspace/artifacts", &stratabox.RawTarDownloadOptions{
	DirectEdge: true,
})
if err != nil {
	log.Fatal(err)
}
_, err = tarStream.WriteToPath("./artifacts.tar.gz")
```

### 错误处理（`errors.Is` 与 `errors.As`）

所有非 2xx 服务端错误均解析为强类型 `*stratabox.APIError`；客户端网络传输与超时错误分别返回 `*stratabox.TransportError` 与 `*stratabox.TransportTimeoutError`（与服务端 `ErrTimeout` 严格区分）：

```go
_, err := client.GetSandbox(ctx, "stratabox-edge-01-ctr-missing")
if errors.Is(err, stratabox.ErrNotFound) {
	// 处理 404 NOT_FOUND
}
if errors.Is(err, stratabox.ErrTransportTimeout) {
	// 客户端 HTTP 传输超时（不会误匹配服务端 stratabox.ErrTimeout）
}
if errors.Is(err, stratabox.ErrTimeout) {
	// 服务端 408 / 504 TIMEOUT
}

var apiErr *stratabox.APIError
if errors.As(err, &apiErr) {
	fmt.Printf("code=%s status=%d edge=%s msg=%s\n",
		apiErr.Code, apiErr.StatusCode, apiErr.EdgeID, apiErr.Message)
}
```

| 错误码 / 类型 | HTTP 状态码 | 哨兵错误 | 是否可跨节点重试 |
| :--- | :---: | :--- | :---: |
| `INVALID_ARGUMENT` | 400 | `stratabox.ErrInvalidArgument`（`ErrInvalidSandboxID`、`ErrUnsafeArchive`） | 否 |
| `UNAUTHORIZED` | 401 | `stratabox.ErrUnauthorized` | 否 |
| `FORBIDDEN` | 403 | `stratabox.ErrForbidden` | 否 |
| `NOT_FOUND` | 404 | `stratabox.ErrNotFound` | 否 |
| `ALREADY_EXISTS` | 409 | `stratabox.ErrAlreadyExists` | 否 |
| `QUOTA_EXCEEDED` | 429 | `stratabox.ErrQuotaExceeded` | 否 |
| `INTERNAL` | 500 | `stratabox.ErrInternal` | 否 |
| `SANDBOX_FAILED` | 502 | `stratabox.ErrSandboxFailed` | 否 |
| `RESOURCE_EXHAUSTED` | 503 | `stratabox.ErrResourceExhausted` | 是 |
| `TIMEOUT`（服务端） | 504 / 408 | `stratabox.ErrTimeout` | 否 |
| `*TransportError` | 503 | `stratabox.ErrTransport`（同时匹配 `ErrInternal`） | — |
| `*TransportTimeoutError` | 504 | `stratabox.ErrTransportTimeout`（匹配 `ErrTransport`，不匹配 `ErrTimeout`） | — |

### 客户端配置项（Functional Options）

| 配置项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `WithEndpoint(url)` | `STRATABOX_ENDPOINT` 或 `"http://127.0.0.1:18080"` | 覆盖控制面基础 URL。 |
| `WithToken(token)` | `STRATABOX_TOKEN` 或 `"stratabox-root-token"` | 设置 `Authorization: Bearer` 令牌（传 `""` 则显式禁用该请求头）。 |
| `WithPreviewDomain(domain)` | `STRATABOX_PREVIEW_DOMAIN` 或 `"sandbox.localhost"` | 设置 `Sandbox.PreviewURL` 默认使用的泛域名后缀。 |
| `WithTimeout(d)` | `60s` | 设置默认单次 HTTP 请求超时时间。 |
| `WithHTTPClient(hc)` | SDK 托管 `*http.Client` | 传入自定义 `*http.Client`。 |
| `WithMaxRetries(n)` | `4` | 可重试状态码与幂等传输错误的最大重试次数。 |
| `WithRetryBackoff(base, max)` | `50ms`, `2s` | 等幅抖动指数退避的初始与最大间隔（优先遵守 `Retry-After`）。 |
| `WithRetryStatuses(codes...)` | `429, 503` | 触发自动退避重试的 HTTP 状态码集合。 |
| `WithMaxConnections(max, keepalive)` | `1024, 256` | 托管传输层单主机最大连接数与长连接保活上限。 |
| `WithProxyFromEnvironment(enabled)` | `false` | 默认关闭 `HTTP_PROXY` 代理读取，防止本地/内网集群流量被劫持。 |

### O(1) 无状态 Sandbox ID 编解码

```go
parts, err := stratabox.ParseSandboxID("stratabox-edge-01-ctr-0123456789abcdef")
// parts.EdgeID == "edge-01", parts.Backend == stratabox.BackendContainer, parts.UID == "0123456789abcdef"

edgeID, err := stratabox.ExtractEdgeID("stratabox-gpu.node_9-uvm-99ff00")
// edgeID == "gpu.node_9"
```

---

## 测试

### 单元测试（无需启动集群）

```bash
go vet ./...
go test -race -v ./...
```

### 真实集群端到端集成测试

启动 StrataBox 集群（例如 `stratabox-daemon cluster --listen 127.0.0.1:18080 --edges 2`）后执行：

```bash
STRATABOX_ENDPOINT=http://127.0.0.1:18080 \
STRATABOX_TOKEN=stratabox-root-token \
go test -v -race -run TestLiveCluster ./...
```

---

## 开源协议

本项目采用双协议授权，您可任选其一使用：

- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)
