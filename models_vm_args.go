package stratabox

import "time"

// MicroVMRunArgs holds Firecracker MicroVM creation arguments.
// Zero values expand to protocol defaults (ApplyOCIConfig defaults to true when nil).
type MicroVMRunArgs struct {
	BaseLayer              string
	VMImage                string
	ContainerImage         string
	WorkspaceLayers        []string
	ToolkitLayers          []string
	MemoryLimitMB          uint64
	CPUCoresLimit          uint32
	CPUMillicores          *uint32
	ScratchQuotaMB         *uint64
	DNSServers             []string
	ApplyOCIConfig         *bool
	InitDirs               []string
	FromSnapshotID         string
	SnapshotRestoreMode    SnapshotRestoreMode
	QoSClass               QoSClass
	GpuMode                GpuMode
	GpuCount               *uint32
	KnowledgeCutoff        string
	BlockedRepos           []string
	TTLRunningStop         uint64
	TTLMaxLifetime         uint64
	IdleAutoPauseMS        *uint64
	NetworkRules           map[string]bool
	CustomNetworkAllowlist []string
	InitUser               string
	HardwareTags           []string
	ProjectID              string
	TaskID                 string
	Env                    map[string]string
	EnableDockerDisk       bool
	CreateTimeout          time.Duration

	knowledgeCutoffSet bool
}

// ApplyOptions mutates MicroVMRunArgs with functional SandboxRunOption values.
func (a *MicroVMRunArgs) ApplyOptions(opts ...SandboxRunOption) *MicroVMRunArgs {
	if a == nil {
		a = &MicroVMRunArgs{}
	}
	var cfg sandboxRunOptionConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.applyToMicroVM(a)
	return a
}

func (a *MicroVMRunArgs) toWire() (*createSandboxWire, time.Duration, bool, error) {
	if a == nil {
		a = &MicroVMRunArgs{}
	}

	qos := QoSBE
	if a.QoSClass != "" {
		parsed, err := ParseQoSClass(string(a.QoSClass))
		if err != nil {
			return nil, 0, false, err
		}
		qos = parsed
	}

	effectiveBase := a.VMImage
	if effectiveBase == "" {
		effectiveBase = a.BaseLayer
	}
	if effectiveBase == "" {
		effectiveBase = "base:microvm"
	}

	return buildCreateWire(createWireInput{
		backend:                BackendMicroVM,
		containerImage:         a.ContainerImage,
		baseLayer:              effectiveBase,
		workspaceLayers:        a.WorkspaceLayers,
		toolkitLayers:          a.ToolkitLayers,
		memoryLimitMB:          a.MemoryLimitMB,
		cpuCoresLimit:          a.CPUCoresLimit,
		cpuMillicores:          a.CPUMillicores,
		scratchQuotaMB:         a.ScratchQuotaMB,
		dnsServers:             a.DNSServers,
		applyOCIConfig:         a.ApplyOCIConfig,
		initDirs:               a.InitDirs,
		fromSnapshotID:         a.FromSnapshotID,
		snapshotRestoreMode:    a.SnapshotRestoreMode,
		qosClass:               qos,
		gpuMode:                a.GpuMode,
		gpuCount:               a.GpuCount,
		knowledgeCutoff:        a.KnowledgeCutoff,
		knowledgeCutoffSet:     a.knowledgeCutoffSet,
		blockedRepos:           a.BlockedRepos,
		ttlRunningStop:         a.TTLRunningStop,
		ttlMaxLifetime:         a.TTLMaxLifetime,
		idleAutoPauseMS:        a.IdleAutoPauseMS,
		networkRules:           a.NetworkRules,
		customNetworkAllowlist: a.CustomNetworkAllowlist,
		initUser:               a.InitUser,
		hardwareTags:           a.HardwareTags,
		projectID:              a.ProjectID,
		taskID:                 a.TaskID,
		env:                    a.Env,
		enableDockerDisk:       a.EnableDockerDisk,
		createTimeout:          a.CreateTimeout,
	})
}

// VMRunArgs holds QEMU/KVM FullVM creation arguments.
// Zero values expand to protocol defaults (ApplyOCIConfig defaults to true when nil).
type VMRunArgs struct {
	BaseLayer              string
	VMImage                string
	ContainerImage         string
	WorkspaceLayers        []string
	ToolkitLayers          []string
	MemoryLimitMB          uint64
	CPUCoresLimit          uint32
	CPUMillicores          *uint32
	ScratchQuotaMB         *uint64
	DNSServers             []string
	ApplyOCIConfig         *bool
	InitDirs               []string
	FromSnapshotID         string
	SnapshotRestoreMode    SnapshotRestoreMode
	QoSClass               QoSClass
	GpuMode                GpuMode
	GpuCount               *uint32
	KnowledgeCutoff        string
	BlockedRepos           []string
	TTLRunningStop         uint64
	TTLMaxLifetime         uint64
	IdleAutoPauseMS        *uint64
	NetworkRules           map[string]bool
	CustomNetworkAllowlist []string
	InitUser               string
	HardwareTags           []string
	ProjectID              string
	TaskID                 string
	Env                    map[string]string
	EnableDockerDisk       bool
	CreateTimeout          time.Duration

	knowledgeCutoffSet bool
}

// FullVMRunArgs is an alias for VMRunArgs.
type FullVMRunArgs = VMRunArgs

// ApplyOptions mutates VMRunArgs with functional SandboxRunOption values.
func (a *VMRunArgs) ApplyOptions(opts ...SandboxRunOption) *VMRunArgs {
	if a == nil {
		a = &VMRunArgs{}
	}
	var cfg sandboxRunOptionConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.applyToVM(a)
	return a
}

func (a *VMRunArgs) toWire() (*createSandboxWire, time.Duration, bool, error) {
	if a == nil {
		a = &VMRunArgs{}
	}

	qos := QoSBE
	if a.QoSClass != "" {
		parsed, err := ParseQoSClass(string(a.QoSClass))
		if err != nil {
			return nil, 0, false, err
		}
		qos = parsed
	}

	effectiveBase := a.VMImage
	if effectiveBase == "" {
		effectiveBase = a.BaseLayer
	}
	if effectiveBase == "" {
		effectiveBase = "base:fullvm"
	}

	return buildCreateWire(createWireInput{
		backend:                BackendFullVM,
		containerImage:         a.ContainerImage,
		baseLayer:              effectiveBase,
		workspaceLayers:        a.WorkspaceLayers,
		toolkitLayers:          a.ToolkitLayers,
		memoryLimitMB:          a.MemoryLimitMB,
		cpuCoresLimit:          a.CPUCoresLimit,
		cpuMillicores:          a.CPUMillicores,
		scratchQuotaMB:         a.ScratchQuotaMB,
		dnsServers:             a.DNSServers,
		applyOCIConfig:         a.ApplyOCIConfig,
		initDirs:               a.InitDirs,
		fromSnapshotID:         a.FromSnapshotID,
		snapshotRestoreMode:    a.SnapshotRestoreMode,
		qosClass:               qos,
		gpuMode:                a.GpuMode,
		gpuCount:               a.GpuCount,
		knowledgeCutoff:        a.KnowledgeCutoff,
		knowledgeCutoffSet:     a.knowledgeCutoffSet,
		blockedRepos:           a.BlockedRepos,
		ttlRunningStop:         a.TTLRunningStop,
		ttlMaxLifetime:         a.TTLMaxLifetime,
		idleAutoPauseMS:        a.IdleAutoPauseMS,
		networkRules:           a.NetworkRules,
		customNetworkAllowlist: a.CustomNetworkAllowlist,
		initUser:               a.InitUser,
		hardwareTags:           a.HardwareTags,
		projectID:              a.ProjectID,
		taskID:                 a.TaskID,
		env:                    a.Env,
		enableDockerDisk:       a.EnableDockerDisk,
		createTimeout:          a.CreateTimeout,
	})
}
