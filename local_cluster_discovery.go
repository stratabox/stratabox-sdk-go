package stratabox

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// ClusterReadyEdge describes one edge node entry inside a ready.json manifest.
type ClusterReadyEdge struct {
	EdgeID   string `json:"edge_id"`
	Endpoint string `json:"endpoint"`
}

// ClusterReadyManifest represents the JSON manifest written by
// `stratabox-daemon cluster --ready-file <path>`.
type ClusterReadyManifest struct {
	Endpoint      string             `json:"endpoint,omitempty"`
	ControlURL    string             `json:"control_url,omitempty"`
	ListenAddr    string             `json:"listen_addr,omitempty"`
	RootToken     string             `json:"root_token,omitempty"`
	Token         string             `json:"token,omitempty"`
	Shared3FSDir  string             `json:"shared_3fs_dir,omitempty"`
	BaseEROFSPath string             `json:"base_erofs_path,omitempty"`
	Edges         []ClusterReadyEdge `json:"edges,omitempty"`
	Raw           map[string]any     `json:"-"`
}

// LocalClusterConfig configures a managed local `stratabox-daemon cluster` subprocess.
type LocalClusterConfig struct {
	Edges          int
	Listen         string
	RootToken      string
	WorkDir        string
	DaemonBin      string
	AgentBin       string
	StartupTimeout time.Duration
	StopTimeout    time.Duration
	ExtraArgs      []string
}

func expandHomePath(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func resolveExistingFile(p string) (string, error) {
	expanded := expandHomePath(strings.TrimSpace(p))
	abs, err := filepath.Abs(expanded)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("%q is a directory, not a file", abs)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	return abs, nil
}

func isExecutableFile(p string) bool {
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

func dedupPaths(paths []string) []string {
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if p == "" {
			continue
		}
		cleaned := filepath.Clean(p)
		if _, dup := seen[cleaned]; !dup {
			seen[cleaned] = struct{}{}
			out = append(out, cleaned)
		}
	}
	return out
}

func candidateRepoRoots(daemonPath string) []string {
	var roots []string

	if daemonPath != "" {
		resolved := daemonPath
		if r, err := filepath.EvalSymlinks(daemonPath); err == nil {
			resolved = r
		}
		p1 := filepath.Dir(resolved)
		p2 := filepath.Dir(p1)
		p3 := filepath.Dir(p2)
		if filepath.Base(p2) == "target" {
			roots = append(roots, p3)
		} else if filepath.Base(p3) == "target" {
			roots = append(roots, filepath.Dir(p3))
		}
	}

	if _, thisFile, _, ok := runtime.Caller(0); ok {
		sdkRoot := filepath.Dir(thisFile)
		roots = append(roots,
			filepath.Join(filepath.Dir(sdkRoot), "stratabox"),
			sdkRoot,
		)
	}

	if cwd, err := os.Getwd(); err == nil {
		if resolvedCwd, err := filepath.EvalSymlinks(cwd); err == nil {
			cwd = resolvedCwd
		}
		roots = append(roots,
			filepath.Join(filepath.Dir(cwd), "stratabox"),
			cwd,
		)
		cur := cwd
		for i := 0; i < 3; i++ {
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			roots = append(roots, parent, filepath.Join(parent, "stratabox"))
			cur = parent
		}
	}

	return dedupPaths(roots)
}

// DiscoverDaemonBinary resolves the `stratabox-daemon` binary path via:
// explicitPath > STRATABOX_DAEMON_BIN > PATH > sibling/cwd target/{release,debug}/stratabox-daemon.
func DiscoverDaemonBinary(explicitPath string) (string, error) {
	if strings.TrimSpace(explicitPath) != "" {
		resolved, err := resolveExistingFile(explicitPath)
		if err != nil {
			return "", fmt.Errorf("stratabox-daemon binary not found at explicit path %q: %w", explicitPath, err)
		}
		return resolved, nil
	}

	if envVal := strings.TrimSpace(os.Getenv(EnvStrataBoxDaemonBin)); envVal != "" {
		resolved, err := resolveExistingFile(envVal)
		if err != nil {
			return "", fmt.Errorf("%s points to missing binary %q: %w", EnvStrataBoxDaemonBin, envVal, err)
		}
		return resolved, nil
	}

	if onPath, err := exec.LookPath("stratabox-daemon"); err == nil {
		if resolved, err := resolveExistingFile(onPath); err == nil {
			return resolved, nil
		}
		return onPath, nil
	}

	for _, root := range candidateRepoRoots("") {
		for _, rel := range []string{
			filepath.Join("target", "release", "stratabox-daemon"),
			filepath.Join("target", "debug", "stratabox-daemon"),
		} {
			candidate := filepath.Join(root, rel)
			if isExecutableFile(candidate) {
				if resolved, err := resolveExistingFile(candidate); err == nil {
					return resolved, nil
				}
				return candidate, nil
			}
		}
	}

	return "", fmt.Errorf(
		"could not locate 'stratabox-daemon' binary (checked %s, PATH, and target/{release,debug}/stratabox-daemon): %w",
		EnvStrataBoxDaemonBin, os.ErrNotExist,
	)
}

// DiscoverAgentBinary resolves the static musl `stratabox-agent` binary path via:
// explicitPath > STRATABOX_AGENT_BIN > target/{x86_64,aarch64}-unknown-linux-musl/{release,debug}/stratabox-agent
// > target/{release,debug}/stratabox-agent > PATH.
//
// Returns ("", nil) if neither explicitPath nor STRATABOX_AGENT_BIN was set and no
// binary was discovered automatically.
func DiscoverAgentBinary(explicitPath, daemonPath string) (string, error) {
	if strings.TrimSpace(explicitPath) != "" {
		resolved, err := resolveExistingFile(explicitPath)
		if err != nil {
			return "", fmt.Errorf("stratabox-agent binary not found at explicit path %q: %w", explicitPath, err)
		}
		return resolved, nil
	}

	if envVal := strings.TrimSpace(os.Getenv(EnvStrataBoxAgentBin)); envVal != "" {
		resolved, err := resolveExistingFile(envVal)
		if err != nil {
			return "", fmt.Errorf("%s points to missing binary %q: %w", EnvStrataBoxAgentBin, envVal, err)
		}
		return resolved, nil
	}

	relCandidates := []string{
		filepath.Join("target", "x86_64-unknown-linux-musl", "release", "stratabox-agent"),
		filepath.Join("target", "x86_64-unknown-linux-musl", "debug", "stratabox-agent"),
		filepath.Join("target", "aarch64-unknown-linux-musl", "release", "stratabox-agent"),
		filepath.Join("target", "aarch64-unknown-linux-musl", "debug", "stratabox-agent"),
		filepath.Join("target", "release", "stratabox-agent"),
		filepath.Join("target", "debug", "stratabox-agent"),
	}
	for _, root := range candidateRepoRoots(daemonPath) {
		for _, rel := range relCandidates {
			candidate := filepath.Join(root, rel)
			if isExecutableFile(candidate) {
				if resolved, err := resolveExistingFile(candidate); err == nil {
					return resolved, nil
				}
				return candidate, nil
			}
		}
	}

	if onPath, err := exec.LookPath("stratabox-agent"); err == nil {
		if resolved, err := resolveExistingFile(onPath); err == nil {
			return resolved, nil
		}
		return onPath, nil
	}

	return "", nil
}

func parseReadyManifest(readyFile, fallbackToken string) (*ClusterReadyManifest, string, string, bool) {
	data, err := os.ReadFile(readyFile)
	if err != nil {
		return nil, "", "", false
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, "", "", false
	}

	var rawMap map[string]any
	if err := json.Unmarshal([]byte(trimmed), &rawMap); err != nil || rawMap == nil {
		return nil, "", "", false
	}

	var manifest ClusterReadyManifest
	if err := json.Unmarshal([]byte(trimmed), &manifest); err != nil {
		return nil, "", "", false
	}
	manifest.Raw = rawMap

	rawEndpoint := strings.TrimSpace(manifest.Endpoint)
	if rawEndpoint == "" {
		rawEndpoint = strings.TrimSpace(manifest.ControlURL)
	}
	if rawEndpoint == "" && strings.TrimSpace(manifest.ListenAddr) != "" {
		addr := strings.TrimSpace(manifest.ListenAddr)
		if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
			rawEndpoint = addr
		} else {
			rawEndpoint = "http://" + addr
		}
	}
	if rawEndpoint == "" {
		return nil, "", "", false
	}

	endpoint := strings.TrimRight(rawEndpoint, "/")
	token := strings.TrimSpace(manifest.RootToken)
	if token == "" {
		token = strings.TrimSpace(manifest.Token)
	}
	if token == "" {
		token = fallbackToken
	}
	return &manifest, endpoint, token, true
}

func readLogTail(logFile string, maxChars int) string {
	if logFile == "" {
		return ""
	}
	raw, err := os.ReadFile(logFile)
	if err != nil {
		return ""
	}
	s := strings.TrimSpace(string(raw))
	if len(s) > maxChars {
		return s[len(s)-maxChars:]
	}
	return s
}
