package stratabox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func writeTestScript(t *testing.T, path, body string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func isPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func TestLocalClusterBinaryDiscovery(t *testing.T) {
	tmp := t.TempDir()
	fakeDaemon := writeTestScript(t, filepath.Join(tmp, "stratabox-daemon"), "exit 0\n")
	fakeAgent := writeTestScript(t, filepath.Join(tmp, "stratabox-agent"), "exit 0\n")

	gotDaemon, err := DiscoverDaemonBinary(fakeDaemon)
	if err != nil || gotDaemon == "" {
		t.Fatalf("DiscoverDaemonBinary explicit failed: %q, %v", gotDaemon, err)
	}
	gotAgent, err := DiscoverAgentBinary(fakeAgent, "")
	if err != nil || gotAgent == "" {
		t.Fatalf("DiscoverAgentBinary explicit failed: %q, %v", gotAgent, err)
	}
	if _, err := DiscoverDaemonBinary(filepath.Join(tmp, "missing-daemon")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing daemon expected os.ErrNotExist, got %v", err)
	}
	if _, err := DiscoverAgentBinary(filepath.Join(tmp, "missing-agent"), ""); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing agent expected os.ErrNotExist, got %v", err)
	}

	t.Setenv(EnvStrataBoxDaemonBin, fakeDaemon)
	t.Setenv(EnvStrataBoxAgentBin, fakeAgent)
	envDaemon, err := DiscoverDaemonBinary("")
	if err != nil || envDaemon != gotDaemon {
		t.Fatalf("env DiscoverDaemonBinary = %q, want %q, err=%v", envDaemon, gotDaemon, err)
	}
	envAgent, err := DiscoverAgentBinary("", "")
	if err != nil || envAgent != gotAgent {
		t.Fatalf("env DiscoverAgentBinary = %q, want %q, err=%v", envAgent, gotAgent, err)
	}

	t.Setenv(EnvStrataBoxDaemonBin, "")
	t.Setenv(EnvStrataBoxAgentBin, "")
	repoRoot := filepath.Join(tmp, "repo")
	muslAgent := writeTestScript(t, filepath.Join(repoRoot, "target", "x86_64-unknown-linux-musl", "release", "stratabox-agent"), "exit 0\n")
	relDaemon := writeTestScript(t, filepath.Join(repoRoot, "target", "release", "stratabox-daemon"), "exit 0\n")
	wantMusl, _ := filepath.EvalSymlinks(muslAgent)
	gotMusl, err := DiscoverAgentBinary("", relDaemon)
	if err != nil || gotMusl != wantMusl {
		t.Fatalf("musl DiscoverAgentBinary = %q, want %q, err=%v", gotMusl, wantMusl, err)
	}
}

func TestLocalClusterLifecycleSigkillEscalationAndErrorPaths(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	argvOut := filepath.Join(tmp, "argv.txt")
	fakeAgent := writeTestScript(t, filepath.Join(tmp, "fake-agent"), "exit 0\n")

	healthyDaemon := writeTestScript(t, filepath.Join(tmp, "healthy-daemon"), fmt.Sprintf(`
printf '%%s\n' "$@" > %q
ready=""
tok="stratabox-root-token"
while [ $# -gt 0 ]; do
  case "$1" in
    --ready-file) ready="$2"; shift 2 ;;
    --root-token) tok="$2"; shift 2 ;;
    *) shift ;;
  esac
done
printf '{"endpoint":"http://127.0.0.1:43210","listen_addr":"127.0.0.1:43210","root_token":"%%s","edges":[{"edge_id":"edge-01","endpoint":"http://127.0.0.1:43211"}]}\n' "$tok" > "$ready"
trap 'exit 0' TERM
while true; do sleep 0.05; done
`, argvOut))

	lc, err := StartLocalCluster(context.Background(), &LocalClusterConfig{
		Edges:          3,
		Listen:         "127.0.0.1:0",
		RootToken:      "custom-root-tok",
		WorkDir:        filepath.Join(tmp, "work"),
		DaemonBin:      healthyDaemon,
		AgentBin:       fakeAgent,
		StartupTimeout: 5 * time.Second,
		ExtraArgs:      []string{"--poll-interval-ms", "250"},
	})
	if err != nil {
		t.Fatalf("StartLocalCluster failed: %v", err)
	}
	pid := lc.PID()
	lc.mu.RLock()
	tempDir := lc.tempDir
	lc.mu.RUnlock()

	if !lc.IsRunning() || pid <= 0 {
		t.Fatalf("expected running cluster with valid pid, got running=%v pid=%d", lc.IsRunning(), pid)
	}
	if lc.Endpoint() != "http://127.0.0.1:43210" || lc.Token() != "custom-root-tok" {
		t.Fatalf("unexpected cluster endpoint/token: %q / %q", lc.Endpoint(), lc.Token())
	}
	manifest := lc.ReadyManifest()
	if manifest == nil || manifest.ListenAddr != "127.0.0.1:43210" || len(manifest.Edges) != 1 {
		t.Fatalf("unexpected ReadyManifest: %+v", manifest)
	}
	cli := lc.Client()
	if cli.Endpoint() != "http://127.0.0.1:43210" || cli.Token() != "custom-root-tok" {
		t.Fatalf("cluster.Client() mismatch: %q / %q", cli.Endpoint(), cli.Token())
	}

	if err := lc.Close(); err != nil {
		t.Fatalf("lc.Close() failed: %v", err)
	}
	if lc.IsRunning() || isPIDAlive(pid) {
		t.Fatalf("cluster process %d still alive after Close()", pid)
	}
	if _, statErr := os.Stat(tempDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("temp dir %q not cleaned up after Close()", tempDir)
	}

	argvBytes, _ := os.ReadFile(argvOut)
	argvStr := string(argvBytes)
	for _, want := range []string{"cluster", "--listen", "127.0.0.1:0", "--edges", "3", "--root-token", "custom-root-tok", "--work-dir", "--agent-bin", "--poll-interval-ms", "250"} {
		if !strings.Contains(argvStr, want) {
			t.Fatalf("missing flag %q in daemon argv:\n%s", want, argvStr)
		}
	}

	stubbornDaemon := writeTestScript(t, filepath.Join(tmp, "stubborn-daemon"), `
trap '' TERM
ready=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--ready-file" ]; then ready="$2"; shift 2; else shift; fi
done
printf '{"control_url":"http://127.0.0.1:45555/"}\n' > "$ready"
while true; do sleep 0.05; done
`)
	stubborn, err := StartLocalCluster(context.Background(), &LocalClusterConfig{
		DaemonBin:      stubbornDaemon,
		StartupTimeout: 5 * time.Second,
		StopTimeout:    150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartLocalCluster stubborn failed: %v", err)
	}
	if stubborn.Endpoint() != "http://127.0.0.1:45555" {
		t.Fatalf("control_url endpoint = %q", stubborn.Endpoint())
	}
	spid := stubborn.PID()
	if err := stubborn.Close(); err != nil {
		t.Fatalf("stubborn Close() failed: %v", err)
	}
	if isPIDAlive(spid) {
		t.Fatalf("stubborn process %d survived SIGKILL escalation", spid)
	}

	crashingDaemon := writeTestScript(t, filepath.Join(tmp, "crashing-daemon"), `
echo "FATAL_BOOT_BOOM" >&2
exit 42
`)
	_, err = StartLocalCluster(context.Background(), &LocalClusterConfig{
		DaemonBin:      crashingDaemon,
		StartupTimeout: 5 * time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "FATAL_BOOT_BOOM") {
		t.Fatalf("expected error containing FATAL_BOOT_BOOM, got %v", err)
	}

	hangingDaemon := writeTestScript(t, filepath.Join(tmp, "hanging-daemon"), `
trap 'exit 0' TERM
while true; do sleep 0.05; done
`)
	_, err = StartLocalCluster(context.Background(), &LocalClusterConfig{
		DaemonBin:      hangingDaemon,
		StartupTimeout: 200 * time.Millisecond,
		StopTimeout:    200 * time.Millisecond,
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("expected ErrTimeout on startup timeout, got %v", err)
	}
}
