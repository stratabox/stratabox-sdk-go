package stratabox

type sandboxRunOptionConfig struct {
	gpuMode         *GpuMode
	gpuCount        *uint32
	knowledgeCutoff *string
	blockedRepos    []string
	hasBlockedRepos bool
	baseLayer       *string
	containerImage  *string
	memoryLimitMB   *uint64
	cpuCoresLimit   *uint32
	qosClass        *QoSClass
	projectID       *string
	taskID          *string
	env             map[string]string
}

func (c *sandboxRunOptionConfig) applyToSandbox(a *SandboxRunArgs) {
	if c.gpuMode != nil {
		a.GpuMode = *c.gpuMode
	}
	if c.gpuCount != nil {
		v := *c.gpuCount
		a.GpuCount = &v
	}
	if c.knowledgeCutoff != nil {
		a.KnowledgeCutoff = *c.knowledgeCutoff
		a.knowledgeCutoffSet = true
	}
	if c.hasBlockedRepos {
		a.BlockedRepos = cloneSlice(c.blockedRepos)
	}
	if c.baseLayer != nil {
		a.BaseLayer = *c.baseLayer
	}
	if c.containerImage != nil {
		a.ContainerImage = *c.containerImage
	}
	if c.memoryLimitMB != nil {
		a.MemoryLimitMB = *c.memoryLimitMB
	}
	if c.cpuCoresLimit != nil {
		a.CPUCoresLimit = *c.cpuCoresLimit
	}
	if c.qosClass != nil {
		a.QoSClass = *c.qosClass
	}
	if c.projectID != nil {
		a.ProjectID = *c.projectID
	}
	if c.taskID != nil {
		a.TaskID = *c.taskID
	}
	if len(c.env) > 0 {
		if a.Env == nil {
			a.Env = make(map[string]string, len(c.env))
		}
		for k, v := range c.env {
			a.Env[k] = v
		}
	}
}

func (c *sandboxRunOptionConfig) applyToContainer(a *ContainerRunArgs) {
	if c.gpuMode != nil {
		a.GpuMode = *c.gpuMode
	}
	if c.gpuCount != nil {
		v := *c.gpuCount
		a.GpuCount = &v
	}
	if c.knowledgeCutoff != nil {
		a.KnowledgeCutoff = *c.knowledgeCutoff
		a.knowledgeCutoffSet = true
	}
	if c.hasBlockedRepos {
		a.BlockedRepos = cloneSlice(c.blockedRepos)
	}
	if c.baseLayer != nil {
		a.BaseLayer = *c.baseLayer
	}
	if c.containerImage != nil {
		a.ContainerImage = *c.containerImage
	}
	if c.memoryLimitMB != nil {
		a.MemoryLimitMB = *c.memoryLimitMB
	}
	if c.cpuCoresLimit != nil {
		a.CPUCoresLimit = *c.cpuCoresLimit
	}
	if c.qosClass != nil {
		a.QoSClass = *c.qosClass
	}
	if c.projectID != nil {
		a.ProjectID = *c.projectID
	}
	if c.taskID != nil {
		a.TaskID = *c.taskID
	}
	if len(c.env) > 0 {
		if a.Env == nil {
			a.Env = make(map[string]string, len(c.env))
		}
		for k, v := range c.env {
			a.Env[k] = v
		}
	}
}

func (c *sandboxRunOptionConfig) applyToMicroVM(a *MicroVMRunArgs) {
	if c.gpuMode != nil {
		a.GpuMode = *c.gpuMode
	}
	if c.gpuCount != nil {
		v := *c.gpuCount
		a.GpuCount = &v
	}
	if c.knowledgeCutoff != nil {
		a.KnowledgeCutoff = *c.knowledgeCutoff
		a.knowledgeCutoffSet = true
	}
	if c.hasBlockedRepos {
		a.BlockedRepos = cloneSlice(c.blockedRepos)
	}
	if c.baseLayer != nil {
		a.BaseLayer = *c.baseLayer
	}
	if c.containerImage != nil {
		a.ContainerImage = *c.containerImage
	}
	if c.memoryLimitMB != nil {
		a.MemoryLimitMB = *c.memoryLimitMB
	}
	if c.cpuCoresLimit != nil {
		a.CPUCoresLimit = *c.cpuCoresLimit
	}
	if c.qosClass != nil {
		a.QoSClass = *c.qosClass
	}
	if c.projectID != nil {
		a.ProjectID = *c.projectID
	}
	if c.taskID != nil {
		a.TaskID = *c.taskID
	}
	if len(c.env) > 0 {
		if a.Env == nil {
			a.Env = make(map[string]string, len(c.env))
		}
		for k, v := range c.env {
			a.Env[k] = v
		}
	}
}

func (c *sandboxRunOptionConfig) applyToVM(a *VMRunArgs) {
	if c.gpuMode != nil {
		a.GpuMode = *c.gpuMode
	}
	if c.gpuCount != nil {
		v := *c.gpuCount
		a.GpuCount = &v
	}
	if c.knowledgeCutoff != nil {
		a.KnowledgeCutoff = *c.knowledgeCutoff
		a.knowledgeCutoffSet = true
	}
	if c.hasBlockedRepos {
		a.BlockedRepos = cloneSlice(c.blockedRepos)
	}
	if c.baseLayer != nil {
		a.BaseLayer = *c.baseLayer
	}
	if c.containerImage != nil {
		a.ContainerImage = *c.containerImage
	}
	if c.memoryLimitMB != nil {
		a.MemoryLimitMB = *c.memoryLimitMB
	}
	if c.cpuCoresLimit != nil {
		a.CPUCoresLimit = *c.cpuCoresLimit
	}
	if c.qosClass != nil {
		a.QoSClass = *c.qosClass
	}
	if c.projectID != nil {
		a.ProjectID = *c.projectID
	}
	if c.taskID != nil {
		a.TaskID = *c.taskID
	}
	if len(c.env) > 0 {
		if a.Env == nil {
			a.Env = make(map[string]string, len(c.env))
		}
		for k, v := range c.env {
			a.Env[k] = v
		}
	}
}

// SandboxRunOption configures sandbox creation arguments across RunSandbox,
// CreateSandbox, RunContainer, RunMicroVM, RunVM, and RunFullVM.
type SandboxRunOption func(*sandboxRunOptionConfig)

// WithGpuMode sets the GPU execution mode ("none", "shared", or "exclusive_mig").
func WithGpuMode(mode GpuMode) SandboxRunOption {
	return func(c *sandboxRunOptionConfig) {
		m := mode
		c.gpuMode = &m
	}
}

// WithGPUMode is an alias for WithGpuMode.
func WithGPUMode(mode GPUMode) SandboxRunOption {
	return WithGpuMode(mode)
}

// WithGpuCount requests a specific number of GPUs (>= 1) for the sandbox.
func WithGpuCount(count uint32) SandboxRunOption {
	return func(c *sandboxRunOptionConfig) {
		n := count
		c.gpuCount = &n
	}
}

// WithKnowledgeCutoff sets the temporal evaluation L7 knowledge cutoff date/timestamp
// (e.g. "2025-03-01").
func WithKnowledgeCutoff(cutoff string) SandboxRunOption {
	return func(c *sandboxRunOptionConfig) {
		s := cutoff
		c.knowledgeCutoff = &s
	}
}

// WithBlockedRepos sets L7 blocked repository patterns prevented from egress cloning/fetching.
func WithBlockedRepos(repos ...string) SandboxRunOption {
	return func(c *sandboxRunOptionConfig) {
		c.blockedRepos = append(c.blockedRepos, repos...)
		c.hasBlockedRepos = true
	}
}
