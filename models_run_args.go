package stratabox

import (
	"time"
)

type createSandboxWire struct {
	Backend                BackendKind         `json:"backend"`
	ContainerImage         string              `json:"container_image,omitempty"`
	BaseLayer              string              `json:"base_layer,omitempty"`
	WorkspaceLayers        []string            `json:"workspace_layers,omitempty"`
	ToolkitLayers          []string            `json:"toolkit_layers,omitempty"`
	MemoryLimitMB          uint64              `json:"memory_limit_mb"`
	CPUCoresLimit          uint32              `json:"cpu_cores_limit"`
	CPUMillicores          *uint32             `json:"cpu_millicores,omitempty"`
	QoSClass               QoSClass            `json:"qos_class"`
	GpuMode                GpuMode             `json:"gpu_mode"`
	GpuCount               *uint32             `json:"gpu_count,omitempty"`
	TTLRunningStop         uint64              `json:"ttl_running_stop"`
	TTLMaxLifetime         uint64              `json:"ttl_max_lifetime"`
	NetworkRules           map[string]bool     `json:"network_rules,omitempty"`
	CustomNetworkAllowlist []string            `json:"custom_network_allowlist,omitempty"`
	KnowledgeCutoff        string              `json:"knowledge_cutoff,omitempty"`
	BlockedRepos           []string            `json:"blocked_repos,omitempty"`
	InitUser               string              `json:"init_user"`
	HardwareTags           []string            `json:"hardware_tags,omitempty"`
	ProjectID              string              `json:"project_id,omitempty"`
	TaskID                 string              `json:"task_id,omitempty"`
	Env                    map[string]string   `json:"env,omitempty"`
	EnableDockerDisk       bool                `json:"enable_docker_disk"`
	CreateTimeoutMS        *uint64             `json:"create_timeout_ms,omitempty"`
	IdleAutoPauseMS        *uint64             `json:"idle_auto_pause_ms,omitempty"`
	ScratchQuotaMB         *uint64             `json:"scratch_quota_mb,omitempty"`
	DNSServers             []string            `json:"dns_servers,omitempty"`
	ApplyOCIConfig         bool                `json:"apply_oci_config"`
	FromSnapshotID         string              `json:"from_snapshot_id,omitempty"`
	SnapshotRestoreMode    SnapshotRestoreMode `json:"snapshot_restore_mode,omitempty"`
	InitDirs               []string            `json:"init_dirs,omitempty"`
}

// SandboxRunArgs holds backend-agnostic sandbox creation arguments.
// Zero values expand to protocol defaults (ApplyOCIConfig defaults to true when nil).
type SandboxRunArgs struct {
	Backend                BackendKind
	BaseLayer              string
	ContainerImage         string
	VMImage                string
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

// CreateSandboxArgs is an alias for SandboxRunArgs.
type CreateSandboxArgs = SandboxRunArgs

// CreateSandboxRequest is an alias for SandboxRunArgs.
type CreateSandboxRequest = SandboxRunArgs

// ApplyOptions mutates SandboxRunArgs with functional SandboxRunOption values.
func (a *SandboxRunArgs) ApplyOptions(opts ...SandboxRunOption) *SandboxRunArgs {
	if a == nil {
		a = &SandboxRunArgs{}
	}
	var cfg sandboxRunOptionConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.applyToSandbox(a)
	return a
}

func (a *SandboxRunArgs) toWire() (*createSandboxWire, time.Duration, bool, error) {
	if a == nil {
		a = &SandboxRunArgs{}
	}

	backend := BackendContainer
	if a.Backend != "" {
		parsed, err := ParseBackendKind(string(a.Backend))
		if err != nil {
			return nil, 0, false, err
		}
		backend = parsed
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
		effectiveBase = a.ContainerImage
	}
	if effectiveBase == "" {
		effectiveBase = a.BaseLayer
	}
	if effectiveBase == "" {
		effectiveBase = "base:default"
	}

	containerImage := a.ContainerImage
	if containerImage == "" && backend == BackendContainer {
		containerImage = effectiveBase
	}

	return buildCreateWire(createWireInput{
		backend:                backend,
		containerImage:         containerImage,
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

// ContainerRunArgs holds container sandbox creation arguments.
// Zero values expand to protocol defaults (ApplyOCIConfig defaults to true when nil).
type ContainerRunArgs struct {
	ContainerImage         string
	BaseLayer              string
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
	CreateTimeout          time.Duration

	knowledgeCutoffSet bool
}

// ApplyOptions mutates ContainerRunArgs with functional SandboxRunOption values.
func (a *ContainerRunArgs) ApplyOptions(opts ...SandboxRunOption) *ContainerRunArgs {
	if a == nil {
		a = &ContainerRunArgs{}
	}
	var cfg sandboxRunOptionConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.applyToContainer(a)
	return a
}

func (a *ContainerRunArgs) toWire() (*createSandboxWire, time.Duration, bool, error) {
	if a == nil {
		a = &ContainerRunArgs{}
	}

	qos := QoSBE
	if a.QoSClass != "" {
		parsed, err := ParseQoSClass(string(a.QoSClass))
		if err != nil {
			return nil, 0, false, err
		}
		qos = parsed
	}

	effectiveBase := a.BaseLayer
	if effectiveBase == "" {
		effectiveBase = a.ContainerImage
	}
	if effectiveBase == "" {
		effectiveBase = "base:default"
	}
	containerImage := a.ContainerImage
	if containerImage == "" {
		containerImage = effectiveBase
	}

	return buildCreateWire(createWireInput{
		backend:                BackendContainer,
		containerImage:         containerImage,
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
		enableDockerDisk:       false,
		createTimeout:          a.CreateTimeout,
	})
}
