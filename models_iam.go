package stratabox

import "math"

// ProjectQuotas defines hierarchical resource quotas for an IAM project.
type ProjectQuotas struct {
	MaxCPUCores            uint32                 `json:"max_cpu_cores"`
	MaxMemoryMB            uint64                 `json:"max_memory_mb"`
	MaxSandboxesTotal      uint32                 `json:"max_sandboxes_total"`
	MaxSandboxesPerBackend map[BackendKind]uint32 `json:"max_sandboxes_per_backend,omitempty"`
}

// UnlimitedProjectQuotas returns an unconstrained quota envelope across all backends.
func UnlimitedProjectQuotas() ProjectQuotas {
	const u32Half = uint32(math.MaxInt32)
	const u64Half = uint64(math.MaxInt64)
	return ProjectQuotas{
		MaxCPUCores:       u32Half,
		MaxMemoryMB:       u64Half,
		MaxSandboxesTotal: u32Half,
		MaxSandboxesPerBackend: map[BackendKind]uint32{
			BackendFnCall:    u32Half,
			BackendContainer: u32Half,
			BackendMicroVM:   u32Half,
			BackendFullVM:    u32Half,
		},
	}
}

func (q *ProjectQuotas) normalizeWire() (ProjectQuotas, error) {
	if q == nil {
		return ProjectQuotas{}, nil
	}
	out := ProjectQuotas{
		MaxCPUCores:       q.MaxCPUCores,
		MaxMemoryMB:       q.MaxMemoryMB,
		MaxSandboxesTotal: q.MaxSandboxesTotal,
	}
	if len(q.MaxSandboxesPerBackend) > 0 {
		out.MaxSandboxesPerBackend = make(map[BackendKind]uint32, len(q.MaxSandboxesPerBackend))
		for k, v := range q.MaxSandboxesPerBackend {
			norm, err := ParseBackendKind(string(k))
			if err != nil {
				return ProjectQuotas{}, err
			}
			out.MaxSandboxesPerBackend[norm] = v
		}
	}
	return out, nil
}

// ProjectUsage reports live resource consumption of a project.
type ProjectUsage struct {
	CPUCoresUsed        uint32                 `json:"cpu_cores_used"`
	MemoryMBUsed        uint64                 `json:"memory_mb_used"`
	SandboxesTotal      uint32                 `json:"sandboxes_total"`
	SandboxesPerBackend map[BackendKind]uint32 `json:"sandboxes_per_backend"`
}

// Project represents a multi-level nested IAM project record.
type Project struct {
	ProjectID       string        `json:"project_id"`
	Name            string        `json:"name"`
	ParentProjectID string        `json:"parent_project_id,omitempty"`
	ChildrenIDs     []string      `json:"children_ids"`
	Permissions     []Permission  `json:"permissions"`
	Quotas          ProjectQuotas `json:"quotas"`
	SelfUsage       ProjectUsage  `json:"self_usage"`
	CreatedAtMS     uint64        `json:"created_at_ms"`
}

// CreateProjectRequest creates a root or nested child IAM project.
type CreateProjectRequest struct {
	ProjectID         string        `json:"project_id,omitempty"`
	Name              string        `json:"name"`
	ParentProjectID   string        `json:"parent_project_id,omitempty"`
	Quotas            ProjectQuotas `json:"quotas"`
	Permissions       []Permission  `json:"permissions,omitempty"`
	IssueInitialToken bool          `json:"issue_initial_token"`
}

type createProjectWire struct {
	ProjectID         string        `json:"project_id,omitempty"`
	Name              string        `json:"name"`
	ParentProjectID   string        `json:"parent_project_id,omitempty"`
	Quotas            ProjectQuotas `json:"quotas"`
	Permissions       *[]Permission `json:"permissions,omitempty"`
	IssueInitialToken bool          `json:"issue_initial_token"`
}

// CreateProjectResult is returned by Client.CreateProject.
type CreateProjectResult struct {
	Project      Project `json:"project"`
	InitialToken string  `json:"initial_token,omitempty"`
}

type updateProjectQuotasWire struct {
	Quotas ProjectQuotas `json:"quotas"`
}

// AuthContext describes the principal, project scope, and permissions of a bearer token.
type AuthContext struct {
	TokenID     string       `json:"token_id"`
	Principal   string       `json:"principal"`
	ProjectID   string       `json:"project_id"`
	Permissions []Permission `json:"permissions"`
	ExpiresAtMS *uint64      `json:"expires_at_ms,omitempty"`
}

// IssueTokenRequest issues a scoped IAM bearer token for a project.
type IssueTokenRequest struct {
	ProjectID   string       `json:"project_id"`
	Principal   string       `json:"principal"`
	Permissions []Permission `json:"permissions,omitempty"`
	TTLSecs     *uint64      `json:"ttl_secs,omitempty"`
}

type issueTokenWire struct {
	ProjectID   string        `json:"project_id"`
	Principal   string        `json:"principal"`
	Permissions *[]Permission `json:"permissions,omitempty"`
	TTLSecs     *uint64       `json:"ttl_secs,omitempty"`
}

// IssueTokenResult is returned by Client.IssueToken.
type IssueTokenResult struct {
	Token   string      `json:"token"`
	TokenID string      `json:"token_id"`
	Auth    AuthContext `json:"auth"`
}

// SandboxGroupCount tracks active sandboxes grouped by (backend, edge_id, project_id, task_id).
type SandboxGroupCount struct {
	Backend   BackendKind `json:"backend"`
	EdgeID    string      `json:"edge_id"`
	ProjectID string      `json:"project_id"`
	TaskID    string      `json:"task_id,omitempty"`
	Count     uint32      `json:"count"`
}

// HostResourceMetrics holds host-level resource telemetry sampled by an edge node.
type HostResourceMetrics struct {
	HostCPUUtilization float64 `json:"host_cpu_utilization"`
	MemAvailableMB     uint64  `json:"mem_available_mb"`
	MemTotalMB         uint64  `json:"mem_total_mb"`
	SwapFreeMB         uint64  `json:"swap_free_mb"`
	SwapTotalMB        uint64  `json:"swap_total_mb"`
	DiskAvailableMB    uint64  `json:"disk_available_mb"`
	DiskTotalMB        uint64  `json:"disk_total_mb"`
	InodeFreePct       float64 `json:"inode_free_pct"`
}

// EdgeHeartbeatSnapshot represents node health, capacity, and load reported by Watcher.
type EdgeHeartbeatSnapshot struct {
	EdgeID              string               `json:"edge_id"`
	Healthy             bool                 `json:"healthy"`
	Endpoint            string               `json:"endpoint"`
	IsCloud             bool                 `json:"is_cloud"`
	SupportedBackends   []BackendKind        `json:"supported_backends"`
	HardwareTags        []string             `json:"hardware_tags"`
	CachedLayers        []string             `json:"cached_layers"`
	CachedSnapshots     []string             `json:"cached_snapshots,omitempty"`
	CPUUtilization      float64              `json:"cpu_utilization"`
	CPUCoresTotal       uint32               `json:"cpu_cores_total"`
	MemoryUsedMB        uint64               `json:"memory_used_mb"`
	MemoryTotalMB       uint64               `json:"memory_total_mb"`
	ActiveSandboxes     uint32               `json:"active_sandboxes"`
	MaxSandboxes        uint32               `json:"max_sandboxes"`
	PausedSandboxes     uint32               `json:"paused_sandboxes"`
	AutoPauseCount      uint64               `json:"auto_pause_count"`
	AutoResumeCount     uint64               `json:"auto_resume_count"`
	ReclaimedBytesTotal uint64               `json:"reclaimed_bytes_total"`
	PausedGiBHoursSaved float64              `json:"paused_gib_hours_saved"`
	FnCallWarmPool      uint64               `json:"fncall_warm_pool"`
	FnCallWarmHits      uint64               `json:"fncall_warm_hits"`
	FnCallInvocations   uint64               `json:"fncall_invocations"`
	HostResources       *HostResourceMetrics `json:"host_resources,omitempty"`
	CountsByGroup       []SandboxGroupCount  `json:"counts_by_group"`
	TimestampMS         uint64               `json:"timestamp_ms"`
}

// LoadRatio computes the normalized slot and resource load ratio for an edge node.
func (e EdgeHeartbeatSnapshot) LoadRatio() float64 {
	slotRatio := 1.0
	if e.MaxSandboxes > 0 {
		slotRatio = float64(e.ActiveSandboxes) / float64(e.MaxSandboxes)
	}
	memRatio := 0.0
	if e.MemoryTotalMB > 0 {
		memRatio = float64(e.MemoryUsedMB) / float64(e.MemoryTotalMB)
	}
	load := slotRatio
	if m := memRatio * 0.5; m > load {
		load = m
	}
	if c := e.CPUUtilization * 0.5; c > load {
		load = c
	}
	return load
}

// FleetSnapshot is the cluster-wide fleet view returned by Client.GetFleet.
type FleetSnapshot struct {
	Version                  uint64                  `json:"version"`
	TimestampMS              uint64                  `json:"timestamp_ms"`
	Edges                    []EdgeHeartbeatSnapshot `json:"edges"`
	OnPremUtilization        float64                 `json:"on_prem_utilization"`
	TotalPausedSandboxes     uint32                  `json:"total_paused_sandboxes"`
	TotalAutoPauseCount      uint64                  `json:"total_auto_pause_count"`
	TotalAutoResumeCount     uint64                  `json:"total_auto_resume_count"`
	TotalReclaimedBytes      uint64                  `json:"total_reclaimed_bytes"`
	TotalPausedGiBHoursSaved float64                 `json:"total_paused_gib_hours_saved"`
	TotalFnCallWarmHits      uint64                  `json:"total_fncall_warm_hits"`
	TotalFnCallInvocations   uint64                  `json:"total_fncall_invocations"`
}

// RegisterEdgeRequest registers an edge node with Watcher.
type RegisterEdgeRequest struct {
	EdgeID   string `json:"edge_id"`
	Endpoint string `json:"endpoint"`
	IsCloud  bool   `json:"is_cloud"`
}

// RegisterEdgeResult is returned by Client.RegisterEdge.
type RegisterEdgeResult struct {
	Registered bool `json:"registered"`
	FleetSize  int  `json:"fleet_size"`
}

// PlacementSelectRequest queries PlacementEngine directly.
type PlacementSelectRequest struct {
	Backend            BackendKind `json:"backend"`
	GpuMode            GpuMode     `json:"gpu_mode,omitempty"`
	GpuCount           *uint32     `json:"gpu_count,omitempty"`
	HardwareTags       []string    `json:"hardware_tags,omitempty"`
	RequiredLayers     []string    `json:"required_layers,omitempty"`
	RequiredSnapshotID string      `json:"required_snapshot_id,omitempty"`
	MemoryLimitMB      uint64      `json:"memory_limit_mb"`
	CPUCoresLimit      uint32      `json:"cpu_cores_limit"`
	ExcludeEdges       []string    `json:"exclude_edges,omitempty"`
}

// PlacementSelectResult is returned by Client.SelectPlacement.
type PlacementSelectResult struct {
	EdgeID        string  `json:"edge_id"`
	Endpoint      string  `json:"endpoint"`
	IsCloud       bool    `json:"is_cloud"`
	EffectiveLoad float64 `json:"effective_load"`
}
