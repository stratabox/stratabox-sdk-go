package stratabox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// GroupResult holds the per-sandbox outcome for one element of a SandboxGroup batch operation.
type GroupResult[T any] struct {
	SandboxID string
	Value     T
	Err       error
}

// OK reports whether this sandbox's batch operation succeeded without error.
func (r GroupResult[T]) OK() bool {
	return r.Err == nil
}

// GroupErrors joins all non-nil per-sandbox errors in results (or returns nil if all succeeded).
func GroupErrors[T any](results []GroupResult[T]) error {
	errs := make([]error, 0, len(results))
	for _, r := range results {
		if r.Err != nil {
			errs = append(errs, r.Err)
		}
	}
	return errors.Join(errs...)
}

// GroupExecRequest configures SandboxGroup.RunShellAll.
//
// Set Command to broadcast one command to all sandboxes, or Commands for per-sandbox
// commands matching group.Len(). Metadata fields accept either broadcast scalars
// (RolloutID, StepSeq, IdempotencyKey, Stdin) or per-sandbox slices matching group.Len()
// (RolloutIDs, StepSeqs, IdempotencyKeys, Stdins).
type GroupExecRequest struct {
	Command  string
	Commands []string

	SessionID      string
	Cwd            string
	Env            map[string]string
	User           string
	Timeout        time.Duration
	MaxOutputBytes int
	Background     bool

	Stdin          *string
	RolloutID      string
	StepSeq        *uint64
	IdempotencyKey string

	Stdins          []*string
	RolloutIDs      []string
	StepSeqs        []*uint64
	IdempotencyKeys []string
}

// GroupWriteFileRequest configures SandboxGroup.WriteFileAll.
//
// Supports broadcast or per-sandbox paths (Path vs Paths) combined with broadcast
// or per-sandbox contents (Data vs DataList).
type GroupWriteFileRequest struct {
	Path       string
	Paths      []string
	Data       []byte
	DataList   [][]byte
	Mode       *uint32
	CreateDirs *bool
	Append     bool
	ChunkSize  int
	Timeout    time.Duration
}

// GroupNetworkRulesRequest configures SandboxGroup.UpdateNetworkRulesAll.
//
// Set NetworkRules / CustomAllowlist to broadcast one policy to every sandbox,
// or NetworkRulesList / CustomAllowlists for per-sandbox policies matching group.Len().
type GroupNetworkRulesRequest struct {
	NetworkRules     map[string]bool
	NetworkRulesList []map[string]bool
	CustomAllowlist  []string
	CustomAllowlists [][]string
}

// SandboxGroup manages a batch of sandboxes with bounded-concurrency lifecycle
// and data-plane batch operations preserving creation order.
type SandboxGroup struct {
	Sandboxes []*Sandbox
}

// NewSandboxGroup wraps an existing slice of Sandbox handles (such as clones returned
// by Sandbox.Fork) into a SandboxGroup for concurrent batch operations.
func NewSandboxGroup(sandboxes ...*Sandbox) *SandboxGroup {
	cp := make([]*Sandbox, len(sandboxes))
	copy(cp, sandboxes)
	return &SandboxGroup{Sandboxes: cp}
}

// Len returns the number of sandboxes in the group.
func (g *SandboxGroup) Len() int {
	if g == nil {
		return 0
	}
	return len(g.Sandboxes)
}

type preparedSandboxSpec struct {
	wire            *createSandboxWire
	timeout         time.Duration
	explicitTimeout bool
}

func (c *Client) launchSandboxGroup(ctx context.Context, specs []preparedSandboxSpec, opts ...GroupOption) (*SandboxGroup, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	total := len(specs)
	if total == 0 {
		return &SandboxGroup{Sandboxes: []*Sandbox{}}, nil
	}

	sem := make(chan struct{}, cfg.concurrency)
	groupCtx, cancelGroup := context.WithCancel(ctx)
	defer cancelGroup()

	results := make([]*Sandbox, total)
	var errMu sync.Mutex
	var firstErr error
	setFirstErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancelGroup()
		}
		errMu.Unlock()
	}

	var wg sync.WaitGroup
Loop:
	for i, spec := range specs {
		select {
		case sem <- struct{}{}:
		case <-groupCtx.Done():
			setFirstErr(groupCtx.Err())
			break Loop
		}
		if err := groupCtx.Err(); err != nil {
			<-sem
			setFirstErr(err)
			break Loop
		}

		i, spec := i, spec
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			if err := groupCtx.Err(); err != nil {
				setFirstErr(err)
				return
			}

			sbx, err := c.createSandbox(groupCtx, spec.wire, spec.timeout, spec.explicitTimeout)
			if err != nil {
				setFirstErr(err)
				return
			}
			results[i] = sbx
		}()
	}

	wg.Wait()

	if firstErr != nil {
		if cfg.cleanupOnError {
			survivors := make([]*Sandbox, 0, total)
			for _, sbx := range results {
				if sbx != nil {
					survivors = append(survivors, sbx)
				}
			}
			if len(survivors) > 0 {
				cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				_, _ = (&SandboxGroup{Sandboxes: survivors}).StopAll(cleanupCtx, WithConcurrency(cfg.concurrency))
				cancelCleanup()
			}
		}
		return nil, firstErr
	}

	return &SandboxGroup{Sandboxes: results}, nil
}

// RunSandboxGroup creates a heterogeneous group of sandboxes across any backends
// using a bounded concurrency worker semaphore. Partial failures roll back already
// created sandboxes unless disabled via WithCleanupOnError(false).
func (c *Client) RunSandboxGroup(ctx context.Context, args []*SandboxRunArgs, opts ...GroupOption) (*SandboxGroup, error) {
	specs := make([]preparedSandboxSpec, len(args))
	for i, item := range args {
		wire, timeout, explicit, err := item.toWire()
		if err != nil {
			return nil, fmt.Errorf("args[%d]: %w", i, err)
		}
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}

// RunContainerGroup creates count identical Container sandboxes concurrently.
func (c *Client) RunContainerGroup(ctx context.Context, args *ContainerRunArgs, count int, opts ...GroupOption) (*SandboxGroup, error) {
	if count < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("count must be non-negative, got %d", count))
	}
	wire, timeout, explicit, err := args.toWire()
	if err != nil {
		return nil, err
	}
	specs := make([]preparedSandboxSpec, count)
	for i := 0; i < count; i++ {
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}

// RunContainerGroupArgs creates a heterogeneous group of Container sandboxes concurrently.
func (c *Client) RunContainerGroupArgs(ctx context.Context, args []*ContainerRunArgs, opts ...GroupOption) (*SandboxGroup, error) {
	specs := make([]preparedSandboxSpec, len(args))
	for i, item := range args {
		wire, timeout, explicit, err := item.toWire()
		if err != nil {
			return nil, fmt.Errorf("args[%d]: %w", i, err)
		}
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}

// RunMicroVMGroup creates count identical Firecracker MicroVM sandboxes concurrently.
func (c *Client) RunMicroVMGroup(ctx context.Context, args *MicroVMRunArgs, count int, opts ...GroupOption) (*SandboxGroup, error) {
	if count < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("count must be non-negative, got %d", count))
	}
	wire, timeout, explicit, err := args.toWire()
	if err != nil {
		return nil, err
	}
	specs := make([]preparedSandboxSpec, count)
	for i := 0; i < count; i++ {
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}

// RunMicroVMGroupArgs creates a heterogeneous group of MicroVM sandboxes concurrently.
func (c *Client) RunMicroVMGroupArgs(ctx context.Context, args []*MicroVMRunArgs, opts ...GroupOption) (*SandboxGroup, error) {
	specs := make([]preparedSandboxSpec, len(args))
	for i, item := range args {
		wire, timeout, explicit, err := item.toWire()
		if err != nil {
			return nil, fmt.Errorf("args[%d]: %w", i, err)
		}
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}

// RunVMGroup creates count identical QEMU/KVM FullVM sandboxes concurrently.
func (c *Client) RunVMGroup(ctx context.Context, args *VMRunArgs, count int, opts ...GroupOption) (*SandboxGroup, error) {
	if count < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("count must be non-negative, got %d", count))
	}
	wire, timeout, explicit, err := args.toWire()
	if err != nil {
		return nil, err
	}
	specs := make([]preparedSandboxSpec, count)
	for i := 0; i < count; i++ {
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}

// RunVMGroupArgs creates a heterogeneous group of FullVM sandboxes concurrently.
func (c *Client) RunVMGroupArgs(ctx context.Context, args []*VMRunArgs, opts ...GroupOption) (*SandboxGroup, error) {
	specs := make([]preparedSandboxSpec, len(args))
	for i, item := range args {
		wire, timeout, explicit, err := item.toWire()
		if err != nil {
			return nil, fmt.Errorf("args[%d]: %w", i, err)
		}
		specs[i] = preparedSandboxSpec{
			wire:            wire,
			timeout:         timeout,
			explicitTimeout: explicit,
		}
	}
	return c.launchSandboxGroup(ctx, specs, opts...)
}
