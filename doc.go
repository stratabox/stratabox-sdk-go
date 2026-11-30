// Package stratabox provides a zero-dependency Go client for the StrataBox elastic
// sandbox platform (https://github.com/stratabox/stratabox).
//
// StrataBox unifies four execution backends behind a single REST and WebSocket protocol:
//   - FnCall: stateless, sub-5ms warm Python and subprocess execution.
//   - Container: lightweight Linux namespace sandboxes with composable EROFS layers and GPU/MIG passthrough.
//   - MicroVM: Firecracker microVMs with full/incremental snapshots, UFFD clone, and parallel-universe fork.
//   - FullVM: QEMU/KVM virtual machines with hardware virtualization.
//
// Quick start:
//
//	// Resolves STRATABOX_ENDPOINT (default http://127.0.0.1:18080),
//	// STRATABOX_TOKEN (default stratabox-root-token), and STRATABOX_PREVIEW_DOMAIN.
//	client := stratabox.NewDefaultClient()
//	sbx, err := client.RunContainer(ctx, &stratabox.ContainerRunArgs{
//	    BaseLayer:       "base:default",
//	    MemoryLimitMB:   512,
//	    CPUCoresLimit:   2,
//	    GpuMode:         stratabox.GpuModeNone,
//	    KnowledgeCutoff: "2025-03-01",
//	    InitDirs:        []string{"/workspace/logs"},
//	})
//	if err != nil {
//	    return err
//	}
//	defer sbx.Close()
//
//	res, err := sbx.RunShell(ctx, "echo hello stratabox")
package stratabox
