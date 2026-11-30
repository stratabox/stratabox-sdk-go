package stratabox

import (
	"context"
	"fmt"
	"sync"
)

func runGroupBatch[T any](
	ctx context.Context,
	g *SandboxGroup,
	cfg groupConfig,
	fn func(opCtx context.Context, idx int, sbx *Sandbox) (T, error),
) ([]GroupResult[T], error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g == nil || len(g.Sandboxes) == 0 {
		return []GroupResult[T]{}, nil
	}

	sem := make(chan struct{}, cfg.concurrency)
	results := make([]GroupResult[T], len(g.Sandboxes))

	var wg sync.WaitGroup
	for i, sbx := range g.Sandboxes {
		i, sbx := i, sbx
		wg.Add(1)
		go func() {
			defer wg.Done()
			if sbx == nil {
				results[i] = GroupResult[T]{Err: newInvalidArgumentError(fmt.Sprintf("sandboxes[%d] is nil", i))}
				return
			}
			results[i].SandboxID = sbx.ID()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i].Err = ctx.Err()
				return
			}

			opCtx := ctx
			var cancel context.CancelFunc
			if cfg.explicitTime && cfg.timeout > 0 {
				opCtx, cancel = context.WithTimeout(ctx, cfg.timeout)
			}
			val, err := fn(opCtx, i, sbx)
			if cancel != nil {
				cancel()
			}
			results[i].Value = val
			results[i].Err = err
		}()
	}
	wg.Wait()

	if cfg.failOnError {
		return results, GroupErrors(results)
	}
	return results, nil
}

// RunShellAll concurrently executes a broadcast command or per-sandbox commands
// across all sandboxes in the group with bounded concurrency and per-sandbox
// error isolation.
func (g *SandboxGroup) RunShellAll(ctx context.Context, req *GroupExecRequest, opts ...GroupOption) ([]GroupResult[*ExecResult], error) {
	if req == nil {
		return nil, newInvalidArgumentError("GroupExecRequest must not be nil")
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	n := g.Len()
	if req.Command != "" && len(req.Commands) > 0 {
		return nil, newInvalidArgumentError("specify either Command or Commands, not both")
	}
	var cmds []string
	if req.Commands != nil {
		if len(req.Commands) != n {
			return nil, newInvalidArgumentError(fmt.Sprintf("Commands length (%d) must match sandbox group size (%d)", len(req.Commands), n))
		}
		cmds = req.Commands
	} else {
		cmds = make([]string, n)
		for i := range cmds {
			cmds[i] = req.Command
		}
	}

	if req.RolloutID != "" && len(req.RolloutIDs) > 0 {
		return nil, newInvalidArgumentError("specify either RolloutID or RolloutIDs, not both")
	}
	if req.RolloutIDs != nil && len(req.RolloutIDs) != n {
		return nil, newInvalidArgumentError(fmt.Sprintf("RolloutIDs length (%d) must match sandbox group size (%d)", len(req.RolloutIDs), n))
	}

	if req.StepSeq != nil && len(req.StepSeqs) > 0 {
		return nil, newInvalidArgumentError("specify either StepSeq or StepSeqs, not both")
	}
	if req.StepSeqs != nil && len(req.StepSeqs) != n {
		return nil, newInvalidArgumentError(fmt.Sprintf("StepSeqs length (%d) must match sandbox group size (%d)", len(req.StepSeqs), n))
	}

	if req.IdempotencyKey != "" && len(req.IdempotencyKeys) > 0 {
		return nil, newInvalidArgumentError("specify either IdempotencyKey or IdempotencyKeys, not both")
	}
	if req.IdempotencyKeys != nil && len(req.IdempotencyKeys) != n {
		return nil, newInvalidArgumentError(fmt.Sprintf("IdempotencyKeys length (%d) must match sandbox group size (%d)", len(req.IdempotencyKeys), n))
	}

	if req.Stdin != nil && len(req.Stdins) > 0 {
		return nil, newInvalidArgumentError("specify either Stdin or Stdins, not both")
	}
	if req.Stdins != nil && len(req.Stdins) != n {
		return nil, newInvalidArgumentError(fmt.Sprintf("Stdins length (%d) must match sandbox group size (%d)", len(req.Stdins), n))
	}

	if req.Timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
	}
	if req.MaxOutputBytes < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("max_output_bytes must be non-negative, got %d", req.MaxOutputBytes))
	}

	if n == 0 {
		return []GroupResult[*ExecResult]{}, nil
	}

	sharedEnv := cloneMap(req.Env)

	return runGroupBatch(ctx, g, cfg, func(opCtx context.Context, idx int, sbx *Sandbox) (*ExecResult, error) {
		var execOpts []ExecOption
		if req.SessionID != "" {
			execOpts = append(execOpts, WithSessionID(req.SessionID))
		}
		if req.Cwd != "" {
			execOpts = append(execOpts, WithCwd(req.Cwd))
		}
		if len(sharedEnv) > 0 {
			execOpts = append(execOpts, WithEnv(sharedEnv))
		}
		if req.User != "" {
			execOpts = append(execOpts, WithUser(req.User))
		}
		if req.Timeout > 0 {
			execOpts = append(execOpts, WithExecTimeout(req.Timeout))
		}
		if req.MaxOutputBytes > 0 {
			execOpts = append(execOpts, WithMaxOutputBytes(req.MaxOutputBytes))
		}
		if req.Background {
			execOpts = append(execOpts, WithBackground(true))
		}

		if req.Stdins != nil {
			if req.Stdins[idx] != nil {
				execOpts = append(execOpts, WithStdin(*req.Stdins[idx]))
			}
		} else if req.Stdin != nil {
			execOpts = append(execOpts, WithStdin(*req.Stdin))
		}

		if req.RolloutIDs != nil {
			if req.RolloutIDs[idx] != "" {
				execOpts = append(execOpts, WithRolloutID(req.RolloutIDs[idx]))
			}
		} else if req.RolloutID != "" {
			execOpts = append(execOpts, WithRolloutID(req.RolloutID))
		}

		if req.StepSeqs != nil {
			if req.StepSeqs[idx] != nil {
				execOpts = append(execOpts, WithStepSeq(*req.StepSeqs[idx]))
			}
		} else if req.StepSeq != nil {
			execOpts = append(execOpts, WithStepSeq(*req.StepSeq))
		}

		if req.IdempotencyKeys != nil {
			if req.IdempotencyKeys[idx] != "" {
				execOpts = append(execOpts, WithIdempotencyKey(req.IdempotencyKeys[idx]))
			}
		} else if req.IdempotencyKey != "" {
			execOpts = append(execOpts, WithIdempotencyKey(req.IdempotencyKey))
		}

		return sbx.RunShell(opCtx, cmds[idx], execOpts...)
	})
}

// WriteFileAll concurrently writes files across all sandboxes in the group with
// bounded concurrency and per-sandbox error isolation.
func (g *SandboxGroup) WriteFileAll(ctx context.Context, req *GroupWriteFileRequest, opts ...GroupOption) ([]GroupResult[*FileWriteResult], error) {
	if req == nil {
		return nil, newInvalidArgumentError("GroupWriteFileRequest must not be nil")
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	n := g.Len()
	if req.Path != "" && len(req.Paths) > 0 {
		return nil, newInvalidArgumentError("specify either Path or Paths, not both")
	}
	var paths []string
	if req.Paths != nil {
		if len(req.Paths) != n {
			return nil, newInvalidArgumentError(fmt.Sprintf("Paths length (%d) must match sandbox group size (%d)", len(req.Paths), n))
		}
		paths = req.Paths
	} else {
		if n > 0 && req.Path == "" {
			return nil, newInvalidArgumentError("Path must not be empty")
		}
		paths = make([]string, n)
		for i := range paths {
			paths[i] = req.Path
		}
	}

	if req.Data != nil && req.DataList != nil {
		return nil, newInvalidArgumentError("specify either Data or DataList, not both")
	}
	var contents [][]byte
	if req.DataList != nil {
		if len(req.DataList) != n {
			return nil, newInvalidArgumentError(fmt.Sprintf("DataList length (%d) must match sandbox group size (%d)", len(req.DataList), n))
		}
		contents = req.DataList
	} else {
		contents = make([][]byte, n)
		for i := range contents {
			contents[i] = req.Data
		}
	}

	if req.Timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", req.Timeout))
	}
	if req.ChunkSize < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("chunk_size must be positive, got %d", req.ChunkSize))
	}

	if n == 0 {
		return []GroupResult[*FileWriteResult]{}, nil
	}

	createDirs := true
	if req.CreateDirs != nil {
		createDirs = *req.CreateDirs
	}

	return runGroupBatch(ctx, g, cfg, func(opCtx context.Context, idx int, sbx *Sandbox) (*FileWriteResult, error) {
		wOpts := []FileWriteOption{
			WithCreateDirs(createDirs),
			WithAppend(req.Append),
		}
		if req.Mode != nil {
			wOpts = append(wOpts, WithFileMode(*req.Mode))
		}
		if req.ChunkSize > 0 {
			wOpts = append(wOpts, WithWriteChunkSize(req.ChunkSize))
		}
		if req.Timeout > 0 {
			wOpts = append(wOpts, WithFileTimeout(req.Timeout))
		}
		return sbx.WriteFile(opCtx, paths[idx], contents[idx], wOpts...)
	})
}

// RefreshAll concurrently refreshes metadata for all sandboxes in the group,
// preserving group order and isolating per-sandbox errors.
func (g *SandboxGroup) RefreshAll(ctx context.Context, opts ...GroupOption) ([]GroupResult[*SandboxInfo], error) {
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return runGroupBatch(ctx, g, cfg, func(opCtx context.Context, _ int, sbx *Sandbox) (*SandboxInfo, error) {
		return sbx.Refresh(opCtx)
	})
}

// UpdateNetworkRulesAll concurrently updates network rules across all sandboxes
// in the group, supporting both broadcast and per-sandbox policies.
func (g *SandboxGroup) UpdateNetworkRulesAll(ctx context.Context, req *GroupNetworkRulesRequest, opts ...GroupOption) ([]GroupResult[*UpdateNetworkRulesResult], error) {
	if req == nil {
		return nil, newInvalidArgumentError("GroupNetworkRulesRequest must not be nil")
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	n := g.Len()
	if req.NetworkRules != nil && req.NetworkRulesList != nil {
		return nil, newInvalidArgumentError("specify either NetworkRules or NetworkRulesList, not both")
	}
	var rulesList []map[string]bool
	if req.NetworkRulesList != nil {
		if len(req.NetworkRulesList) != n {
			return nil, newInvalidArgumentError(fmt.Sprintf("NetworkRulesList length (%d) must match sandbox group size (%d)", len(req.NetworkRulesList), n))
		}
		rulesList = req.NetworkRulesList
	} else {
		rulesList = make([]map[string]bool, n)
		for i := range rulesList {
			rulesList[i] = req.NetworkRules
		}
	}

	if req.CustomAllowlist != nil && req.CustomAllowlists != nil {
		return nil, newInvalidArgumentError("specify either CustomAllowlist or CustomAllowlists, not both")
	}
	var allowlists [][]string
	if req.CustomAllowlists != nil {
		if len(req.CustomAllowlists) != n {
			return nil, newInvalidArgumentError(fmt.Sprintf("CustomAllowlists length (%d) must match sandbox group size (%d)", len(req.CustomAllowlists), n))
		}
		allowlists = req.CustomAllowlists
	} else {
		allowlists = make([][]string, n)
		for i := range allowlists {
			allowlists[i] = req.CustomAllowlist
		}
	}

	if n == 0 {
		return []GroupResult[*UpdateNetworkRulesResult]{}, nil
	}

	return runGroupBatch(ctx, g, cfg, func(opCtx context.Context, idx int, sbx *Sandbox) (*UpdateNetworkRulesResult, error) {
		return sbx.UpdateNetworkRules(opCtx, rulesList[idx], allowlists[idx])
	})
}

// ListModifiedFilesAll concurrently lists modified OverlayFS upperdir files across
// all sandboxes in the group, preserving group order and isolating per-sandbox errors.
func (g *SandboxGroup) ListModifiedFilesAll(ctx context.Context, opts ...GroupOption) ([]GroupResult[[]ModifiedFileEntry], error) {
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.explicitTime && cfg.timeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("timeout must be non-negative, got %s", cfg.timeout))
	}
	return runGroupBatch(ctx, g, cfg, func(opCtx context.Context, _ int, sbx *Sandbox) ([]ModifiedFileEntry, error) {
		return sbx.ListModifiedFiles(opCtx)
	})
}
