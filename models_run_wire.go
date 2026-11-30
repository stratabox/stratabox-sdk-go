package stratabox

import (
	"fmt"
	"math"
	"strings"
	"time"
)

type createWireInput struct {
	backend                BackendKind
	containerImage         string
	baseLayer              string
	workspaceLayers        []string
	toolkitLayers          []string
	memoryLimitMB          uint64
	cpuCoresLimit          uint32
	cpuMillicores          *uint32
	scratchQuotaMB         *uint64
	dnsServers             []string
	applyOCIConfig         *bool
	initDirs               []string
	fromSnapshotID         string
	snapshotRestoreMode    SnapshotRestoreMode
	qosClass               QoSClass
	gpuMode                GpuMode
	gpuCount               *uint32
	knowledgeCutoff        string
	knowledgeCutoffSet     bool
	blockedRepos           []string
	ttlRunningStop         uint64
	ttlMaxLifetime         uint64
	idleAutoPauseMS        *uint64
	networkRules           map[string]bool
	customNetworkAllowlist []string
	initUser               string
	hardwareTags           []string
	projectID              string
	taskID                 string
	env                    map[string]string
	enableDockerDisk       bool
	createTimeout          time.Duration
}

func normalizeTrimmedList(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var out []string
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildCreateWire(in createWireInput) (*createSandboxWire, time.Duration, bool, error) {
	mem := in.memoryLimitMB
	if mem == 0 {
		mem = DefaultMemoryLimitMB
	}

	var cpu uint32
	var cpuMillicores uint32
	if in.cpuMillicores != nil {
		if *in.cpuMillicores == 0 {
			return nil, 0, false, newInvalidArgumentError("cpu_millicores must be a positive integer")
		}
		cpuMillicores = *in.cpuMillicores
		cpu = uint32((uint64(cpuMillicores) + 999) / 1000)
		if cpu < 1 {
			cpu = 1
		}
	} else {
		cpu = in.cpuCoresLimit
		if cpu == 0 {
			cpu = DefaultCPUCoresLimit
		}
		mc64 := uint64(cpu) * 1000
		if mc64 > math.MaxUint32 {
			mc64 = math.MaxUint32
		}
		cpuMillicores = uint32(mc64)
	}

	gpuMode := GpuModeNone
	if in.gpuMode != "" {
		parsed, err := ParseGPUMode(string(in.gpuMode))
		if err != nil {
			return nil, 0, false, err
		}
		gpuMode = parsed
	}
	if in.gpuCount != nil && *in.gpuCount == 0 {
		return nil, 0, false, newInvalidArgumentError("gpu_count must be a positive integer (>= 1)")
	}

	var knowledgeCutoff string
	if in.knowledgeCutoffSet || in.knowledgeCutoff != "" {
		knowledgeCutoff = strings.TrimSpace(in.knowledgeCutoff)
		if knowledgeCutoff == "" {
			return nil, 0, false, newInvalidArgumentError("knowledge_cutoff must not be empty")
		}
	}

	ttlStop := in.ttlRunningStop
	if ttlStop == 0 {
		ttlStop = DefaultTTLRunningStopSecs
	}
	ttlMax := in.ttlMaxLifetime
	if ttlMax == 0 {
		ttlMax = DefaultTTLMaxLifetimeSecs
	}
	initUser := in.initUser
	if initUser == "" {
		initUser = DefaultInitUser
	}

	applyOCI := true
	if in.applyOCIConfig != nil {
		applyOCI = *in.applyOCIConfig
	}

	var restoreMode SnapshotRestoreMode
	if in.snapshotRestoreMode != "" {
		parsed, err := ParseSnapshotRestoreMode(string(in.snapshotRestoreMode))
		if err != nil {
			return nil, 0, false, err
		}
		restoreMode = parsed
	}

	timeout := DefaultCreateTimeout
	explicitTimeout := false
	timeoutMS := DefaultCreateTimeoutMS
	if in.createTimeout < 0 {
		return nil, 0, false, newInvalidArgumentError(fmt.Sprintf("create_timeout must be non-negative, got %s", in.createTimeout))
	}
	if in.createTimeout > 0 {
		ms, err := durationToMS(in.createTimeout)
		if err != nil {
			return nil, 0, false, err
		}
		timeout = in.createTimeout
		timeoutMS = ms
		explicitTimeout = true
	}

	wire := &createSandboxWire{
		Backend:                in.backend,
		ContainerImage:         in.containerImage,
		BaseLayer:              in.baseLayer,
		WorkspaceLayers:        cloneSlice(in.workspaceLayers),
		ToolkitLayers:          cloneSlice(in.toolkitLayers),
		MemoryLimitMB:          mem,
		CPUCoresLimit:          cpu,
		CPUMillicores:          &cpuMillicores,
		QoSClass:               in.qosClass,
		GpuMode:                gpuMode,
		TTLRunningStop:         ttlStop,
		TTLMaxLifetime:         ttlMax,
		NetworkRules:           cloneMap(in.networkRules),
		CustomNetworkAllowlist: cloneSlice(in.customNetworkAllowlist),
		KnowledgeCutoff:        knowledgeCutoff,
		BlockedRepos:           normalizeTrimmedList(in.blockedRepos),
		InitUser:               initUser,
		HardwareTags:           cloneSlice(in.hardwareTags),
		ProjectID:              in.projectID,
		TaskID:                 in.taskID,
		Env:                    cloneMap(in.env),
		EnableDockerDisk:       in.enableDockerDisk,
		CreateTimeoutMS:        &timeoutMS,
		DNSServers:             normalizeTrimmedList(in.dnsServers),
		ApplyOCIConfig:         applyOCI,
		FromSnapshotID:         strings.TrimSpace(in.fromSnapshotID),
		SnapshotRestoreMode:    restoreMode,
		InitDirs:               normalizeTrimmedList(in.initDirs),
	}
	if in.gpuCount != nil {
		v := *in.gpuCount
		wire.GpuCount = &v
	}
	if in.idleAutoPauseMS != nil {
		v := *in.idleAutoPauseMS
		wire.IdleAutoPauseMS = &v
	}
	if in.scratchQuotaMB != nil {
		v := *in.scratchQuotaMB
		wire.ScratchQuotaMB = &v
	}

	return wire, timeout, explicitTimeout, nil
}
