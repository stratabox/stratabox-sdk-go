package stratabox

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func buildCreateSnapshotPayload(req *CreateSnapshotRequest) (createSnapshotWire, time.Duration, bool, error) {
	payload := createSnapshotWire{
		SnapshotKind: SnapshotKindFull,
		KeepRunning:  true,
	}
	opTimeout := DefaultCreateTimeout
	explicitTimeout := false

	if req != nil {
		payload.SnapshotID = strings.TrimSpace(req.SnapshotID)
		if req.SnapshotKind != "" {
			norm, err := ParseSnapshotKind(string(req.SnapshotKind))
			if err != nil {
				return createSnapshotWire{}, 0, false, err
			}
			payload.SnapshotKind = norm
		}
		if req.KeepRunning != nil {
			payload.KeepRunning = *req.KeepRunning
		}
		payload.Labels = cloneMap(req.Labels)
		if req.Timeout < 0 {
			return createSnapshotWire{}, 0, false, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
		}
		if req.Timeout > 0 {
			opTimeout = req.Timeout
			explicitTimeout = true
		}
	}
	return payload, opTimeout, explicitTimeout, nil
}

// CreateSnapshot captures a reusable full or incremental VM snapshot of sandboxID
// (POST /v1/sandboxes/{id}/snapshots).
func (c *Client) CreateSnapshot(ctx context.Context, sandboxID string, req *CreateSnapshotRequest) (*CreateSnapshotResult, error) {
	cleanID := strings.TrimSpace(sandboxID)
	if cleanID == "" {
		return nil, newInvalidArgumentError("sandbox_id must not be empty")
	}
	payload, opTimeout, explicitTimeout, err := buildCreateSnapshotPayload(req)
	if err != nil {
		return nil, err
	}

	edgeID, _ := ExtractEdgeID(cleanID)
	path := fmt.Sprintf(routeSandboxSnapshots, url.PathEscape(cleanID))
	var out CreateSnapshotResult
	if err := c.doJSON(ctx, http.MethodPost, path, requestOptions{
		body:            payload,
		opTimeout:       opTimeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
		defaultEdgeID:   edgeID,
	}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSnapshots lists reusable VM snapshots across healthy edges (GET /v1/snapshots).
func (c *Client) ListSnapshots(ctx context.Context) ([]SnapshotInfo, error) {
	var resp listSnapshotsResponse
	if err := c.doJSON(ctx, http.MethodGet, routeSnapshots, requestOptions{}, &resp); err != nil {
		return nil, err
	}
	if resp.Snapshots == nil {
		return []SnapshotInfo{}, nil
	}
	return resp.Snapshots, nil
}

// GetSnapshot fetches metadata for a single VM snapshot (GET /v1/snapshots/{snapshot_id}).
func (c *Client) GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotInfo, error) {
	clean := strings.TrimSpace(snapshotID)
	if clean == "" {
		return nil, newInvalidArgumentError("snapshot_id must not be empty")
	}
	path := fmt.Sprintf(routeSnapshotByID, url.PathEscape(clean))
	var out SnapshotInfo
	if err := c.doJSON(ctx, http.MethodGet, path, requestOptions{}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteSnapshot deletes a reusable VM snapshot (DELETE /v1/snapshots/{snapshot_id}).
func (c *Client) DeleteSnapshot(ctx context.Context, snapshotID string) (*DeleteSnapshotResult, error) {
	clean := strings.TrimSpace(snapshotID)
	if clean == "" {
		return nil, newInvalidArgumentError("snapshot_id must not be empty")
	}
	path := fmt.Sprintf(routeSnapshotByID, url.PathEscape(clean))
	var out DeleteSnapshotResult
	if err := c.doJSON(ctx, http.MethodDelete, path, requestOptions{}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CloneSnapshot spawns a new sandbox cloned from an existing VM snapshot
// (POST /v1/snapshots/{snapshot_id}/clone).
func (c *Client) CloneSnapshot(ctx context.Context, snapshotID string, req *CloneSnapshotRequest) (*Sandbox, error) {
	clean := strings.TrimSpace(snapshotID)
	if clean == "" {
		return nil, newInvalidArgumentError("snapshot_id must not be empty")
	}

	payload := cloneSnapshotWire{
		RestoreMode: SnapshotRestoreModeAuto,
	}
	opTimeout := DefaultCreateTimeout
	explicitTimeout := false

	if req != nil {
		if req.RestoreMode != "" {
			norm, err := ParseSnapshotRestoreMode(string(req.RestoreMode))
			if err != nil {
				return nil, err
			}
			payload.RestoreMode = norm
		}
		if req.QoSClass != "" {
			norm, err := ParseQoSClass(string(req.QoSClass))
			if err != nil {
				return nil, err
			}
			payload.QoSClass = norm
		}
		if req.Timeout < 0 {
			return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
		}
		if req.Timeout > 0 {
			opTimeout = req.Timeout
			explicitTimeout = true
		}
		payload.ProjectID = req.ProjectID
		payload.TaskID = req.TaskID
		if req.TTLRunningStop != nil {
			v := *req.TTLRunningStop
			payload.TTLRunningStop = &v
		}
		if req.TTLMaxLifetime != nil {
			v := *req.TTLMaxLifetime
			payload.TTLMaxLifetime = &v
		}
		if req.IdleAutoPauseMS != nil {
			v := *req.IdleAutoPauseMS
			payload.IdleAutoPauseMS = &v
		}
		payload.NetworkRules = cloneMap(req.NetworkRules)
		payload.CustomNetworkAllowlist = cloneSlice(req.CustomNetworkAllowlist)
		payload.KnowledgeCutoff = strings.TrimSpace(req.KnowledgeCutoff)
		payload.BlockedRepos = cloneSlice(req.BlockedRepos)
	}

	path := fmt.Sprintf(routeSnapshotClone, url.PathEscape(clean))
	var info SandboxInfo
	if err := c.doJSON(ctx, http.MethodPost, path, requestOptions{
		body:            payload,
		opTimeout:       opTimeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
	}, &info); err != nil {
		return nil, err
	}
	return newSandbox(c, info)
}
