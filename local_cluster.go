package stratabox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultLocalClusterStartupTimeout = 30 * time.Second
	defaultLocalClusterStopTimeout    = 5 * time.Second
	localClusterReadyPollInterval     = 25 * time.Millisecond
)

// LocalCluster manages an ephemeral local `stratabox-daemon cluster` process
// with binary discovery, readiness polling, and process-group cleanup.
type LocalCluster struct {
	edges          int
	listen         string
	rootToken      string
	workDir        string
	daemonBinArg   string
	agentBinArg    string
	startupTimeout time.Duration
	stopTimeout    time.Duration
	extraArgs      []string

	mu            sync.RWMutex
	cmd           *exec.Cmd
	pid           int
	exitCh        chan error
	exited        bool
	tempDir       string
	readyFile     string
	logFile       string
	endpoint      string
	token         string
	readyManifest *ClusterReadyManifest
}

// NewLocalCluster validates cfg and constructs an unstarted LocalCluster.
func NewLocalCluster(cfg *LocalClusterConfig) (*LocalCluster, error) {
	if cfg == nil {
		cfg = &LocalClusterConfig{}
	}
	edges := cfg.Edges
	if edges == 0 {
		edges = 2
	}
	if edges < 1 {
		return nil, newInvalidArgumentError(fmt.Sprintf("edges must be >= 1, got %d", cfg.Edges))
	}
	startupTimeout := cfg.StartupTimeout
	if startupTimeout == 0 {
		startupTimeout = defaultLocalClusterStartupTimeout
	}
	if startupTimeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("startup_timeout must be positive, got %s", cfg.StartupTimeout))
	}
	stopTimeout := cfg.StopTimeout
	if stopTimeout == 0 {
		stopTimeout = defaultLocalClusterStopTimeout
	}
	if stopTimeout < 0 {
		return nil, newInvalidArgumentError(fmt.Sprintf("stop_timeout must be non-negative, got %s", cfg.StopTimeout))
	}

	listen := strings.TrimSpace(cfg.Listen)
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	rootToken := strings.TrimSpace(cfg.RootToken)
	if rootToken == "" {
		rootToken = DefaultStrataBoxToken
	}

	return &LocalCluster{
		edges:          edges,
		listen:         listen,
		rootToken:      rootToken,
		workDir:        strings.TrimSpace(cfg.WorkDir),
		daemonBinArg:   strings.TrimSpace(cfg.DaemonBin),
		agentBinArg:    strings.TrimSpace(cfg.AgentBin),
		startupTimeout: startupTimeout,
		stopTimeout:    stopTimeout,
		extraArgs:      cloneSlice(cfg.ExtraArgs),
		token:          rootToken,
	}, nil
}

// StartLocalCluster creates, launches, and waits for a local StrataBox cluster to
// report readiness via `--ready-file`. Call Close when finished to terminate the
// daemon process group and remove temporary files.
func StartLocalCluster(ctx context.Context, cfg *LocalClusterConfig) (*LocalCluster, error) {
	lc, err := NewLocalCluster(cfg)
	if err != nil {
		return nil, err
	}
	if err := lc.Start(ctx); err != nil {
		return nil, err
	}
	return lc, nil
}

// Start spawns `stratabox-daemon cluster` and blocks until `ready.json` is written,
// the process exits prematurely, ctx is cancelled, or StartupTimeout expires.
func (lc *LocalCluster) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	lc.mu.Lock()
	if lc.cmd != nil && !lc.exited {
		lc.mu.Unlock()
		return errors.New("stratabox: LocalCluster is already running")
	}
	lc.mu.Unlock()

	daemonPath, err := DiscoverDaemonBinary(lc.daemonBinArg)
	if err != nil {
		return err
	}
	agentPath, err := DiscoverAgentBinary(lc.agentBinArg, daemonPath)
	if err != nil {
		return err
	}

	tempDir, err := os.MkdirTemp("", "stratabox-local-cluster-")
	if err != nil {
		return fmt.Errorf("stratabox: create local cluster temp dir: %w", err)
	}
	readyFile := filepath.Join(tempDir, "ready.json")
	logFile := filepath.Join(tempDir, "daemon.log")

	args := []string{
		"cluster",
		"--listen", lc.listen,
		"--edges", strconv.Itoa(lc.edges),
		"--root-token", lc.rootToken,
		"--ready-file", readyFile,
	}
	if lc.workDir != "" {
		args = append(args, "--work-dir", lc.workDir)
	}
	if agentPath != "" {
		args = append(args, "--agent-bin", agentPath)
	}
	if len(lc.extraArgs) > 0 {
		args = append(args, lc.extraArgs...)
	}

	logFP, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		_ = os.RemoveAll(tempDir)
		return fmt.Errorf("stratabox: open daemon log file: %w", err)
	}

	cmd := exec.Command(daemonPath, args...)
	cmd.Stdin = nil
	cmd.Stdout = logFP
	cmd.Stderr = logFP
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = logFP.Close()
		_ = os.RemoveAll(tempDir)
		return fmt.Errorf("stratabox: start %q: %w", daemonPath, err)
	}
	_ = logFP.Close()

	exitCh := make(chan error, 1)
	go func() {
		waitErr := cmd.Wait()
		lc.mu.Lock()
		lc.exited = true
		lc.mu.Unlock()
		exitCh <- waitErr
		close(exitCh)
	}()

	lc.mu.Lock()
	lc.cmd = cmd
	lc.pid = cmd.Process.Pid
	lc.exitCh = exitCh
	lc.exited = false
	lc.tempDir = tempDir
	lc.readyFile = readyFile
	lc.logFile = logFile
	lc.endpoint = ""
	lc.readyManifest = nil
	lc.mu.Unlock()

	deadline := time.NewTimer(lc.startupTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(localClusterReadyPollInterval)
	defer ticker.Stop()

	for {
		if manifest, endpoint, token, ok := parseReadyManifest(readyFile, lc.rootToken); ok {
			lc.mu.Lock()
			lc.readyManifest = manifest
			lc.endpoint = endpoint
			lc.token = token
			lc.mu.Unlock()
			return nil
		}

		select {
		case waitErr := <-exitCh:
			tail := readLogTail(logFile, 4000)
			_ = lc.Stop(lc.stopTimeout)
			exitCode := 0
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				exitCode = exitErr.ExitCode()
			}
			msg := fmt.Sprintf("stratabox-daemon cluster exited prematurely with code %d", exitCode)
			if tail != "" {
				msg += ":\n" + tail
			}
			return errors.New(msg)

		case <-deadline.C:
			tail := readLogTail(logFile, 4000)
			_ = lc.Stop(lc.stopTimeout)
			msg := fmt.Sprintf("stratabox-daemon cluster did not become ready within %s", lc.startupTimeout)
			if tail != "" {
				msg += ":\n" + tail
			}
			return &APIError{
				Code:       ErrorCodeTimeout,
				StatusCode: http.StatusGatewayTimeout,
				Message:    msg,
			}

		case <-ctx.Done():
			_ = lc.Stop(lc.stopTimeout)
			return ctx.Err()

		case <-ticker.C:
		}
	}
}

// Endpoint returns the bound HTTP control-plane endpoint URL.
func (lc *LocalCluster) Endpoint() string {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	return lc.endpoint
}

// Token returns the resolved root bearer token for this local cluster.
func (lc *LocalCluster) Token() string {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	return lc.token
}

// PID returns the OS PID of the managed `stratabox-daemon` process, or 0 when stopped.
func (lc *LocalCluster) PID() int {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	if lc.cmd == nil || lc.exited {
		return 0
	}
	return lc.pid
}

// IsRunning reports whether the managed daemon process is currently alive.
func (lc *LocalCluster) IsRunning() bool {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	return lc.cmd != nil && !lc.exited
}

// ReadyManifest returns a copy of the parsed ready.json manifest, or nil if not running.
func (lc *LocalCluster) ReadyManifest() *ClusterReadyManifest {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	if lc.readyManifest == nil {
		return nil
	}
	cp := *lc.readyManifest
	cp.Edges = cloneSlice(lc.readyManifest.Edges)
	cp.Raw = cloneMap(lc.readyManifest.Raw)
	return &cp
}

// Client returns a new *Client bound to this cluster's Endpoint and Token.
func (lc *LocalCluster) Client(opts ...Option) *Client {
	lc.mu.RLock()
	ep := lc.endpoint
	tok := lc.token
	lc.mu.RUnlock()

	merged := make([]Option, 0, len(opts)+1)
	merged = append(merged, WithToken(tok))
	merged = append(merged, opts...)
	return NewClient(ep, merged...)
}

// Stop terminates the managed `stratabox-daemon` process (SIGTERM followed by
// SIGKILL to the process group on timeout), reaps it, and removes temporary files.
func (lc *LocalCluster) Stop(timeout time.Duration) error {
	lc.mu.Lock()
	cmd := lc.cmd
	pid := lc.pid
	exitCh := lc.exitCh
	exited := lc.exited
	tempDir := lc.tempDir
	lc.cmd = nil
	lc.pid = 0
	lc.exitCh = nil
	lc.endpoint = ""
	lc.readyManifest = nil
	lc.tempDir = ""
	lc.readyFile = ""
	lc.logFile = ""
	lc.mu.Unlock()

	defer func() {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
	}()

	if cmd == nil || cmd.Process == nil || exited {
		return nil
	}

	if timeout < 0 {
		timeout = 0
	}

	_ = cmd.Process.Signal(syscall.SIGTERM)

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-exitCh:
		return nil
	case <-timer.C:
		_ = cmd.Process.Kill()
		if pid > 0 {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
		killTimer := time.NewTimer(5 * time.Second)
		defer killTimer.Stop()
		select {
		case <-exitCh:
		case <-killTimer.C:
		}
		return nil
	}
}

// Close implements io.Closer by calling Stop with the configured StopTimeout.
func (lc *LocalCluster) Close() error {
	if lc == nil {
		return nil
	}
	return lc.Stop(lc.stopTimeout)
}
