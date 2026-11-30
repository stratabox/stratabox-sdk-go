package stratabox

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
)

func normalizePermissions(perms []Permission) (*[]Permission, error) {
	if perms == nil {
		return nil, nil
	}
	seen := make(map[Permission]struct{}, len(perms))
	out := make([]Permission, 0, len(perms))
	for _, p := range perms {
		norm, err := ParsePermission(string(p))
		if err != nil {
			return nil, err
		}
		if _, dup := seen[norm]; !dup {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return &out, nil
}

// CreateProject creates a root or nested child IAM project (POST /v1/iam/projects).
func (c *Client) CreateProject(ctx context.Context, req *CreateProjectRequest) (*CreateProjectResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("CreateProjectRequest must not be nil")
	}
	quotas, err := req.Quotas.normalizeWire()
	if err != nil {
		return nil, err
	}
	perms, err := normalizePermissions(req.Permissions)
	if err != nil {
		return nil, err
	}
	payload := createProjectWire{
		ProjectID:         req.ProjectID,
		Name:              req.Name,
		ParentProjectID:   req.ParentProjectID,
		Quotas:            quotas,
		Permissions:       perms,
		IssueInitialToken: req.IssueInitialToken,
	}
	var out CreateProjectResult
	if err := c.doJSON(ctx, http.MethodPost, routeIAMProjects, requestOptions{body: payload}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetProject inspects an IAM project and its live usage (GET /v1/iam/projects/{project_id}).
func (c *Client) GetProject(ctx context.Context, projectID string) (*Project, error) {
	if strings.TrimSpace(projectID) == "" {
		return nil, newInvalidArgumentError("project_id must not be empty")
	}
	path := fmt.Sprintf(routeIAMProjectByID, url.PathEscape(projectID))
	var out Project
	if err := c.doJSON(ctx, http.MethodGet, path, requestOptions{}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// UpdateProjectQuotas updates quotas on an IAM project (PATCH /v1/iam/projects/{project_id}/quotas).
func (c *Client) UpdateProjectQuotas(ctx context.Context, projectID string, quotas *ProjectQuotas) (*Project, error) {
	if strings.TrimSpace(projectID) == "" {
		return nil, newInvalidArgumentError("project_id must not be empty")
	}
	if quotas == nil {
		return nil, newInvalidArgumentError("quotas must not be nil")
	}
	normQuotas, err := quotas.normalizeWire()
	if err != nil {
		return nil, err
	}
	path := fmt.Sprintf(routeIAMProjectQuotas, url.PathEscape(projectID))
	var out Project
	if err := c.doJSON(ctx, http.MethodPatch, path, requestOptions{
		body: updateProjectQuotasWire{Quotas: normQuotas},
	}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// IssueToken issues a scoped bearer token for a project (POST /v1/iam/tokens).
func (c *Client) IssueToken(ctx context.Context, req *IssueTokenRequest) (*IssueTokenResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("IssueTokenRequest must not be nil")
	}
	if strings.TrimSpace(req.ProjectID) == "" {
		return nil, newInvalidArgumentError("project_id must not be empty")
	}
	principal := req.Principal
	if principal == "" {
		principal = "sdk-client"
	}
	perms, err := normalizePermissions(req.Permissions)
	if err != nil {
		return nil, err
	}
	payload := issueTokenWire{
		ProjectID:   req.ProjectID,
		Principal:   principal,
		Permissions: perms,
		TTLSecs:     req.TTLSecs,
	}
	var out IssueTokenResult
	if err := c.doJSON(ctx, http.MethodPost, routeIAMTokens, requestOptions{body: payload}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetFleet fetches the current Watcher cluster snapshot (GET /v1/watcher/fleet).
func (c *Client) GetFleet(ctx context.Context) (*FleetSnapshot, error) {
	var out FleetSnapshot
	if err := c.doJSON(ctx, http.MethodGet, routeWatcherFleet, requestOptions{}, &out); err != nil {
		return nil, err
	}
	if out.Edges == nil {
		out.Edges = []EdgeHeartbeatSnapshot{}
	}
	return &out, nil
}

// RegisterEdge registers an edge node with Watcher (POST /v1/watcher/edges/register).
func (c *Client) RegisterEdge(ctx context.Context, req *RegisterEdgeRequest) (*RegisterEdgeResult, error) {
	if req == nil {
		return nil, newInvalidArgumentError("RegisterEdgeRequest must not be nil")
	}
	var out RegisterEdgeResult
	if err := c.doJSON(ctx, http.MethodPost, routeWatcherRegisterEdge, requestOptions{body: req}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SelectPlacement queries PlacementEngine directly (POST /v1/placement/select).
func (c *Client) SelectPlacement(ctx context.Context, req *PlacementSelectRequest) (*PlacementSelectResult, error) {
	var payload PlacementSelectRequest
	if req != nil {
		payload = *req
	}
	if payload.Backend == "" {
		payload.Backend = BackendContainer
	} else {
		norm, err := ParseBackendKind(string(payload.Backend))
		if err != nil {
			return nil, err
		}
		payload.Backend = norm
	}
	if payload.GpuMode != "" {
		normGPU, err := ParseGpuMode(string(payload.GpuMode))
		if err != nil {
			return nil, err
		}
		payload.GpuMode = normGPU
	}
	payload.RequiredSnapshotID = strings.TrimSpace(payload.RequiredSnapshotID)
	var out PlacementSelectResult
	if err := c.doJSON(ctx, http.MethodPost, routePlacementSelect, requestOptions{body: payload}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
