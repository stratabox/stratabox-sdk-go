package stratabox

import (
	"context"
	"errors"
	"sync"
	"time"
)

// PauseAll concurrently pauses all sandboxes in the group, preserving group order.
func (g *SandboxGroup) PauseAll(ctx context.Context, opts ...GroupOption) ([]*PauseResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g == nil || len(g.Sandboxes) == 0 {
		return []*PauseResult{}, nil
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	sem := make(chan struct{}, cfg.concurrency)
	results := make([]*PauseResult, len(g.Sandboxes))
	errs := make([]error, len(g.Sandboxes))

	var wg sync.WaitGroup
	for i, sbx := range g.Sandboxes {
		i, sbx := i, sbx
		wg.Add(1)
		go func() {
			defer wg.Done()
			if sbx == nil {
				return
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			res, err := sbx.Pause(ctx)
			results[i] = res
			errs[i] = err
		}()
	}
	wg.Wait()
	return results, errors.Join(errs...)
}

// ResumeAll concurrently resumes all sandboxes in the group, preserving group order.
func (g *SandboxGroup) ResumeAll(ctx context.Context, opts ...GroupOption) ([]*ResumeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g == nil || len(g.Sandboxes) == 0 {
		return []*ResumeResult{}, nil
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	sem := make(chan struct{}, cfg.concurrency)
	results := make([]*ResumeResult, len(g.Sandboxes))
	errs := make([]error, len(g.Sandboxes))

	var wg sync.WaitGroup
	for i, sbx := range g.Sandboxes {
		i, sbx := i, sbx
		wg.Add(1)
		go func() {
			defer wg.Done()
			if sbx == nil {
				return
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			res, err := sbx.Resume(ctx)
			results[i] = res
			errs[i] = err
		}()
	}
	wg.Wait()
	return results, errors.Join(errs...)
}

// StopAll concurrently stops all non-stopped sandboxes in the group, ignoring
// ErrNotFound and preserving group order.
func (g *SandboxGroup) StopAll(ctx context.Context, opts ...GroupOption) ([]*StopSandboxResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g == nil || len(g.Sandboxes) == 0 {
		return []*StopSandboxResult{}, nil
	}
	cfg := defaultGroupConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	sem := make(chan struct{}, cfg.concurrency)
	results := make([]*StopSandboxResult, len(g.Sandboxes))
	errs := make([]error, len(g.Sandboxes))

	var wg sync.WaitGroup
	for i, sbx := range g.Sandboxes {
		i, sbx := i, sbx
		wg.Add(1)
		go func() {
			defer wg.Done()
			if sbx == nil {
				return
			}
			if sbx.isStopped() {
				results[i] = &StopSandboxResult{
					SandboxID: sbx.ID(),
					State:     SandboxStateStopped,
				}
				return
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			if sbx.isStopped() {
				results[i] = &StopSandboxResult{
					SandboxID: sbx.ID(),
					State:     SandboxStateStopped,
				}
				return
			}
			res, err := sbx.Stop(ctx)
			if errors.Is(err, ErrNotFound) {
				sbx.markStopped()
				results[i] = &StopSandboxResult{
					SandboxID: sbx.ID(),
					State:     SandboxStateStopped,
				}
				return
			}
			results[i] = res
			errs[i] = err
		}()
	}
	wg.Wait()
	return results, errors.Join(errs...)
}

// Close implements io.Closer by stopping all sandboxes in the group using a
// 30-second background timeout.
func (g *SandboxGroup) Close() error {
	if g == nil || len(g.Sandboxes) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := g.StopAll(ctx)
	return err
}
