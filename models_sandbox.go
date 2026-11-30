package stratabox

import (
	"encoding/json"
	"time"
)

// SandboxInfo contains metadata and live status of a StrataBox sandbox.
type SandboxInfo struct {
	SandboxID              string          `json:"sandbox_id"`
	EdgeID                 string          `json:"edge_id"`
	Backend                BackendKind     `json:"backend"`
	State                  SandboxState    `json:"state"`
	ProjectID              string          `json:"project_id"`
	TaskID                 string          `json:"task_id,omitempty"`
	QoSClass               QoSClass        `json:"qos_class"`
	MemoryLimitMB          uint64          `json:"memory_limit_mb"`
	CPUCoresLimit          uint32          `json:"cpu_cores_limit"`
	TTLRunningStop         uint64          `json:"ttl_running_stop"`
	TTLMaxLifetime         uint64          `json:"ttl_max_lifetime"`
	InitUser               string          `json:"init_user"`
	BaseLayer              string          `json:"base_layer,omitempty"`
	WorkspaceLayers        []string        `json:"workspace_layers,omitempty"`
	ToolkitLayers          []string        `json:"toolkit_layers,omitempty"`
	NetworkRules           map[string]bool `json:"network_rules,omitempty"`
	CustomNetworkAllowlist []string        `json:"custom_network_allowlist,omitempty"`
	GpuMode                GpuMode         `json:"gpu_mode,omitempty"`
	AllocatedGpus          []string        `json:"allocated_gpus,omitempty"`
	KnowledgeCutoff        string          `json:"knowledge_cutoff,omitempty"`
	BlockedRepos           []string        `json:"blocked_repos,omitempty"`
	CreatedAtMS            uint64          `json:"created_at_ms"`
	LastActiveAtMS         uint64          `json:"last_active_at_ms"`
	IdleAutoPauseMS        *uint64         `json:"idle_auto_pause_ms,omitempty"`
	PauseCount             uint64          `json:"pause_count"`
	AutoPauseCount         uint64          `json:"auto_pause_count"`
	ResumeCount            uint64          `json:"resume_count"`
	AutoResumeCount        uint64          `json:"auto_resume_count"`
	ReclaimedBytes         uint64          `json:"reclaimed_bytes"`
	TotalPausedMs          uint64          `json:"total_paused_ms"`
	RestoreMode            string          `json:"restore_mode,omitempty"`
	RetryCount             int             `json:"retry_count,omitempty"`
	PlacementRetries       int             `json:"placement_retries,omitempty"`
}

// Clone returns a deep copy of SandboxInfo safe for concurrent caller inspection.
func (s SandboxInfo) Clone() SandboxInfo {
	out := s
	out.WorkspaceLayers = cloneSlice(s.WorkspaceLayers)
	out.ToolkitLayers = cloneSlice(s.ToolkitLayers)
	out.NetworkRules = cloneMap(s.NetworkRules)
	out.CustomNetworkAllowlist = cloneSlice(s.CustomNetworkAllowlist)
	out.AllocatedGpus = cloneSlice(s.AllocatedGpus)
	out.BlockedRepos = cloneSlice(s.BlockedRepos)
	if s.IdleAutoPauseMS != nil {
		v := *s.IdleAutoPauseMS
		out.IdleAutoPauseMS = &v
	}
	return out
}

// ListSandboxesFilter filters sandboxes returned by Client.ListSandboxes.
type ListSandboxesFilter struct {
	ProjectID      string
	State          SandboxState
	Backend        BackendKind
	TaskID         string
	IncludeStopped bool
}

type listSandboxesResponse struct {
	Sandboxes []SandboxInfo `json:"sandboxes"`
}

// BatchStopResult reports the outcome of Client.StopProjectSandboxes.
type BatchStopResult struct {
	StoppedIDs []string          `json:"stopped_ids"`
	Failed     map[string]string `json:"failed"`
}

// StoppedCount returns the number of sandboxes stopped in this batch.
func (r BatchStopResult) StoppedCount() int {
	return len(r.StoppedIDs)
}

// PauseResult reports memory reclamation metrics from Sandbox.Pause.
type PauseResult struct {
	SandboxID            string       `json:"sandbox_id"`
	State                SandboxState `json:"state"`
	ReclaimedBytes       uint64       `json:"reclaimed_bytes"`
	CgroupReclaimedBytes uint64       `json:"cgroup_reclaimed_bytes"`
	AdvisedVMABytes      uint64       `json:"advised_vma_bytes"`
}

// UnmarshalJSON decodes PauseResult, falling back CgroupReclaimedBytes to
// ReclaimedBytes when omitted by older server responses.
func (p *PauseResult) UnmarshalJSON(data []byte) error {
	var raw struct {
		SandboxID            string       `json:"sandbox_id"`
		State                SandboxState `json:"state"`
		ReclaimedBytes       uint64       `json:"reclaimed_bytes"`
		CgroupReclaimedBytes *uint64      `json:"cgroup_reclaimed_bytes"`
		AdvisedVMABytes      uint64       `json:"advised_vma_bytes"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	cgroup := raw.ReclaimedBytes
	if raw.CgroupReclaimedBytes != nil {
		cgroup = *raw.CgroupReclaimedBytes
	}
	*p = PauseResult{
		SandboxID:            raw.SandboxID,
		State:                raw.State,
		ReclaimedBytes:       raw.ReclaimedBytes,
		CgroupReclaimedBytes: cgroup,
		AdvisedVMABytes:      raw.AdvisedVMABytes,
	}
	return nil
}

// ResumeResult reports state and latency from Sandbox.Resume.
type ResumeResult struct {
	SandboxID   string       `json:"sandbox_id"`
	State       SandboxState `json:"state"`
	AutoResumed bool         `json:"auto_resumed"`
	DurationMS  uint64       `json:"duration_ms"`
}

// StopSandboxResult reports termination status from Sandbox.Stop or Client.StopSandbox.
type StopSandboxResult struct {
	SandboxID string       `json:"sandbox_id"`
	State     SandboxState `json:"state"`
}

// PackDiffRequest configures Sandbox.PackDiff layer checkpointing.
type PackDiffRequest struct {
	LayerKind       LayerKind `json:"layer_kind"`
	LayerID         string    `json:"layer_id,omitempty"`
	ScrubPaths      []string  `json:"scrub_paths,omitempty"`
	ScrubBuilderUID *uint32   `json:"scrub_builder_uid,omitempty"`
}

// PackDiffResult reports the newly packed immutable layer metadata.
type PackDiffResult struct {
	LayerID         string    `json:"layer_id"`
	LayerKind       LayerKind `json:"layer_kind"`
	SizeBytes       uint64    `json:"size_bytes"`
	ScrubbedEntries int       `json:"scrubbed_entries"`
}

type updateNetworkRulesWire struct {
	NetworkRules           map[string]bool `json:"network_rules"`
	CustomNetworkAllowlist []string        `json:"custom_network_allowlist"`
}

// UpdateNetworkRulesResult reports the live firewall rules applied to a sandbox.
type UpdateNetworkRulesResult struct {
	SandboxID              string          `json:"sandbox_id"`
	NetworkRules           map[string]bool `json:"network_rules"`
	CustomNetworkAllowlist []string        `json:"custom_network_allowlist"`
}

// SnapshotInfo describes a reusable VM snapshot template stored on an edge node.
type SnapshotInfo struct {
	SnapshotID       string            `json:"snapshot_id"`
	SourceSandboxID  string            `json:"source_sandbox_id"`
	EdgeID           string            `json:"edge_id"`
	ProjectID        string            `json:"project_id,omitempty"`
	Backend          BackendKind       `json:"backend"`
	SnapshotKind     SnapshotKind      `json:"snapshot_kind"`
	ParentSnapshotID string            `json:"parent_snapshot_id,omitempty"`
	MemSizeBytes     uint64            `json:"mem_size_bytes"`
	DirtyBytes       uint64            `json:"dirty_bytes"`
	MemoryLimitMB    uint64            `json:"memory_limit_mb"`
	CPUCoresLimit    uint32            `json:"cpu_cores_limit"`
	CreatedAtMS      uint64            `json:"created_at_ms"`
	Labels           map[string]string `json:"labels,omitempty"`
}

// CreateSnapshotRequest configures Sandbox.CreateSnapshot and Client.CreateSnapshot
// (POST /v1/sandboxes/{id}/snapshots).
type CreateSnapshotRequest struct {
	SnapshotID   string
	SnapshotKind SnapshotKind
	KeepRunning  *bool
	Labels       map[string]string
	Timeout      time.Duration
}

type createSnapshotWire struct {
	SnapshotID   string            `json:"snapshot_id,omitempty"`
	SnapshotKind SnapshotKind      `json:"snapshot_kind"`
	KeepRunning  bool              `json:"keep_running"`
	Labels       map[string]string `json:"labels,omitempty"`
}

// CreateSnapshotResult is returned by Sandbox.CreateSnapshot and Client.CreateSnapshot.
type CreateSnapshotResult struct {
	Snapshot   SnapshotInfo `json:"snapshot"`
	DurationMS uint64       `json:"duration_ms"`
}

type listSnapshotsResponse struct {
	Snapshots []SnapshotInfo `json:"snapshots"`
}

// DeleteSnapshotResult is returned by Client.DeleteSnapshot.
type DeleteSnapshotResult struct {
	SnapshotID string `json:"snapshot_id"`
	Deleted    bool   `json:"deleted"`
}

// CloneSnapshotRequest configures Client.CloneSnapshot (POST /v1/snapshots/{snapshot_id}/clone).
type CloneSnapshotRequest struct {
	RestoreMode            SnapshotRestoreMode
	ProjectID              string
	TaskID                 string
	TTLRunningStop         *uint64
	TTLMaxLifetime         *uint64
	NetworkRules           map[string]bool
	CustomNetworkAllowlist []string
	QoSClass               QoSClass
	IdleAutoPauseMS        *uint64
	KnowledgeCutoff        string
	BlockedRepos           []string
	Timeout                time.Duration
}

type cloneSnapshotWire struct {
	RestoreMode            SnapshotRestoreMode `json:"restore_mode"`
	ProjectID              string              `json:"project_id,omitempty"`
	TaskID                 string              `json:"task_id,omitempty"`
	TTLRunningStop         *uint64             `json:"ttl_running_stop,omitempty"`
	TTLMaxLifetime         *uint64             `json:"ttl_max_lifetime,omitempty"`
	NetworkRules           map[string]bool     `json:"network_rules,omitempty"`
	CustomNetworkAllowlist []string            `json:"custom_network_allowlist,omitempty"`
	QoSClass               QoSClass            `json:"qos_class,omitempty"`
	IdleAutoPauseMS        *uint64             `json:"idle_auto_pause_ms,omitempty"`
	KnowledgeCutoff        string              `json:"knowledge_cutoff,omitempty"`
	BlockedRepos           []string            `json:"blocked_repos,omitempty"`
}

// ForkSandboxRequest configures Client.ForkSandbox and Sandbox.ForkRaw
// (POST /v1/sandboxes/{id}/fork).
type ForkSandboxRequest struct {
	Count             int                 `json:"count"`
	RestoreMode       SnapshotRestoreMode `json:"restore_mode,omitempty"`
	TTLSecs           *uint64             `json:"ttl_secs,omitempty"`
	AutoPauseIdleSecs *uint64             `json:"auto_pause_idle_secs,omitempty"`
	Labels            map[string]string   `json:"labels,omitempty"`
	Timeout           time.Duration       `json:"-"`
}

// ForkSandboxResponse is returned by Client.ForkSandbox and Sandbox.ForkRaw.
type ForkSandboxResponse struct {
	ParentID   string        `json:"parent_id"`
	SnapshotID string        `json:"snapshot_id"`
	Sandboxes  []SandboxInfo `json:"sandboxes"`
	DurationMS uint64        `json:"duration_ms"`
}

// ForkSandboxResult is an alias for ForkSandboxResponse.
type ForkSandboxResult = ForkSandboxResponse

// IntoSandboxes wraps each forked SandboxInfo in a live Sandbox handle bound to client.
func (r *ForkSandboxResponse) IntoSandboxes(client *Client) ([]*Sandbox, error) {
	if r == nil {
		return nil, newInvalidArgumentError("nil ForkSandboxResponse")
	}
	if client == nil {
		return nil, newInvalidArgumentError("client must not be nil")
	}
	handles := make([]*Sandbox, len(r.Sandboxes))
	for i, info := range r.Sandboxes {
		sbx, err := newSandbox(client, info)
		if err != nil {
			return nil, err
		}
		handles[i] = sbx
	}
	return handles, nil
}

// IntoGroup wraps the forked sandboxes into a SandboxGroup for batch execution and cleanup.
func (r *ForkSandboxResponse) IntoGroup(client *Client) (*SandboxGroup, error) {
	handles, err := r.IntoSandboxes(client)
	if err != nil {
		return nil, err
	}
	return &SandboxGroup{Sandboxes: handles}, nil
}
