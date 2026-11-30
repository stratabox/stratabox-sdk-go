package stratabox

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func (c *Client) createSandbox(ctx context.Context, wire *createSandboxWire, opTimeout time.Duration, explicitTimeout bool) (*Sandbox, error) {
	var info SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, routeSandboxes, requestOptions{
		body:            wire,
		opTimeout:       opTimeout,
		explicitTimeout: explicitTimeout,
		addGrace:        true,
	}, &info)
	if err != nil {
		return nil, err
	}
	return newSandbox(c, info)
}

// RunSandbox creates and starts a stateful sandbox on any backend
// ("container", "microvm", or "fullvm") via POST /v1/sandboxes.
func (c *Client) RunSandbox(ctx context.Context, args *SandboxRunArgs, opts ...SandboxRunOption) (*Sandbox, error) {
	var effective SandboxRunArgs
	if args != nil {
		effective = *args
	}
	effective.ApplyOptions(opts...)
	wire, timeout, explicit, err := effective.toWire()
	if err != nil {
		return nil, err
	}
	return c.createSandbox(ctx, wire, timeout, explicit)
}

// CreateSandbox is an alias for RunSandbox (POST /v1/sandboxes).
func (c *Client) CreateSandbox(ctx context.Context, args *CreateSandboxRequest, opts ...SandboxRunOption) (*Sandbox, error) {
	return c.RunSandbox(ctx, args, opts...)
}

// RunContainer creates and starts a stateful Container sandbox (POST /v1/sandboxes).
func (c *Client) RunContainer(ctx context.Context, args *ContainerRunArgs, opts ...SandboxRunOption) (*Sandbox, error) {
	var effective ContainerRunArgs
	if args != nil {
		effective = *args
	}
	effective.ApplyOptions(opts...)
	wire, timeout, explicit, err := effective.toWire()
	if err != nil {
		return nil, err
	}
	return c.createSandbox(ctx, wire, timeout, explicit)
}

// RunMicroVM creates and starts a stateful Firecracker MicroVM sandbox (POST /v1/sandboxes).
func (c *Client) RunMicroVM(ctx context.Context, args *MicroVMRunArgs, opts ...SandboxRunOption) (*Sandbox, error) {
	var effective MicroVMRunArgs
	if args != nil {
		effective = *args
	}
	effective.ApplyOptions(opts...)
	wire, timeout, explicit, err := effective.toWire()
	if err != nil {
		return nil, err
	}
	return c.createSandbox(ctx, wire, timeout, explicit)
}

// RunVM creates and starts a stateful QEMU/KVM FullVM sandbox (POST /v1/sandboxes).
func (c *Client) RunVM(ctx context.Context, args *VMRunArgs, opts ...SandboxRunOption) (*Sandbox, error) {
	var effective VMRunArgs
	if args != nil {
		effective = *args
	}
	effective.ApplyOptions(opts...)
	wire, timeout, explicit, err := effective.toWire()
	if err != nil {
		return nil, err
	}
	return c.createSandbox(ctx, wire, timeout, explicit)
}

// RunFullVM is an alias for RunVM (POST /v1/sandboxes).
func (c *Client) RunFullVM(ctx context.Context, args *FullVMRunArgs, opts ...SandboxRunOption) (*Sandbox, error) {
	return c.RunVM(ctx, args, opts...)
}

// RunFnCall executes a stateless invocation on the warm FnCall pool (POST /v1/fncall/invoke).
func (c *Client) RunFnCall(ctx context.Context, args *FnCallArgs) (*FnCallResult, error) {
	wire, timeout, explicit, err := args.toWire()
	if err != nil {
		return nil, err
	}
	var out FnCallResult
	err = c.doJSON(ctx, http.MethodPost, routeFnCallInvoke, requestOptions{
		body:            wire,
		opTimeout:       timeout,
		explicitTimeout: explicit,
		addGrace:        true,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// GetSandbox fetches an existing sandbox by ID (GET /v1/sandboxes/{id}) and returns a Sandbox handle.
func (c *Client) GetSandbox(ctx context.Context, id string) (*Sandbox, error) {
	if strings.TrimSpace(id) == "" {
		return nil, newInvalidArgumentError("sandbox id must not be empty")
	}
	path := fmt.Sprintf(routeSandboxByID, url.PathEscape(id))
	var info SandboxInfo
	if err := c.doJSON(ctx, http.MethodGet, path, requestOptions{}, &info); err != nil {
		return nil, err
	}
	return newSandbox(c, info)
}

// StopSandbox stops a sandbox directly by ID (DELETE /v1/sandboxes/{id}).
func (c *Client) StopSandbox(ctx context.Context, id string) (*StopSandboxResult, error) {
	if strings.TrimSpace(id) == "" {
		return nil, newInvalidArgumentError("sandbox id must not be empty")
	}
	path := fmt.Sprintf(routeSandboxByID, url.PathEscape(id))
	var out StopSandboxResult
	if err := c.doJSON(ctx, http.MethodDelete, path, requestOptions{}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSandboxes lists sandboxes across healthy edges (GET /v1/sandboxes).
func (c *Client) ListSandboxes(ctx context.Context, filter *ListSandboxesFilter) ([]SandboxInfo, error) {
	q := url.Values{}
	if filter != nil {
		if filter.ProjectID != "" {
			q.Set("project_id", filter.ProjectID)
		}
		if filter.State != "" {
			norm, err := ParseSandboxState(string(filter.State))
			if err != nil {
				return nil, err
			}
			q.Set("state", string(norm))
		}
		if filter.Backend != "" {
			norm, err := ParseBackendKind(string(filter.Backend))
			if err != nil {
				return nil, err
			}
			q.Set("backend", string(norm))
		}
		if filter.TaskID != "" {
			q.Set("task_id", filter.TaskID)
		}
		if filter.IncludeStopped {
			q.Set("include_stopped", "true")
		}
	}

	var resp listSandboxesResponse
	if err := c.doJSON(ctx, http.MethodGet, routeSandboxes, requestOptions{query: q}, &resp); err != nil {
		return nil, err
	}
	if resp.Sandboxes == nil {
		return []SandboxInfo{}, nil
	}
	return resp.Sandboxes, nil
}

// StopProjectSandboxes stops all active sandboxes belonging to projectID
// (DELETE /v1/sandboxes?project_id=...) and releases their IAM quota.
func (c *Client) StopProjectSandboxes(ctx context.Context, projectID string) (*BatchStopResult, error) {
	if strings.TrimSpace(projectID) == "" {
		return nil, newInvalidArgumentError("project_id must not be empty")
	}
	q := url.Values{}
	q.Set("project_id", projectID)
	var out BatchStopResult
	if err := c.doJSON(ctx, http.MethodDelete, routeSandboxes, requestOptions{query: q}, &out); err != nil {
		return nil, err
	}
	if out.StoppedIDs == nil {
		out.StoppedIDs = []string{}
	}
	if out.Failed == nil {
		out.Failed = map[string]string{}
	}
	return &out, nil
}
