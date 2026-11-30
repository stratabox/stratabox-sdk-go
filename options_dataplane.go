package stratabox

import "time"

type execConfig struct {
	sessionID      string
	cwd            string
	env            map[string]string
	user           string
	timeout        time.Duration
	explicitTime   bool
	maxOutputBytes int
	background     bool
	stdin          *string
	rolloutID      string
	stepSeq        *uint64
	idempotencyKey string
}

// ExecOption configures Sandbox.RunShell.
type ExecOption func(*execConfig)

// WithSessionID selects the stateful chronus shell session (default "default").
func WithSessionID(sessionID string) ExecOption {
	return func(c *execConfig) {
		c.sessionID = sessionID
	}
}

// WithCwd sets the working directory override for the shell command.
func WithCwd(cwd string) ExecOption {
	return func(c *execConfig) {
		c.cwd = cwd
	}
}

// WithEnv merges additional environment variables into the shell command execution.
func WithEnv(env map[string]string) ExecOption {
	return func(c *execConfig) {
		if len(env) == 0 {
			return
		}
		if c.env == nil {
			c.env = make(map[string]string, len(env))
		}
		for k, v := range env {
			c.env[k] = v
		}
	}
}

// WithUser sets the OS user to run the command as.
func WithUser(user string) ExecOption {
	return func(c *execConfig) {
		c.user = user
	}
}

// WithExecTimeout sets the command execution timeout (default 60s).
// A zero duration falls back to DefaultExecTimeout so timeout_ms=0 is never sent.
func WithExecTimeout(d time.Duration) ExecOption {
	return func(c *execConfig) {
		c.timeout = d
		c.explicitTime = true
	}
}

// WithMaxOutputBytes caps captured stdout/stderr bytes (default 16 MiB).
func WithMaxOutputBytes(n int) ExecOption {
	return func(c *execConfig) {
		c.maxOutputBytes = n
	}
}

// WithBackground runs the command asynchronously in the background and returns
// its PID in ExecResult.BackgroundPID.
func WithBackground(bg bool) ExecOption {
	return func(c *execConfig) {
		c.background = bg
	}
}

// WithStdin supplies UTF-8 standard input to the shell command.
func WithStdin(stdin string) ExecOption {
	return func(c *execConfig) {
		s := stdin
		c.stdin = &s
	}
}

// WithRolloutID attaches an RL rollout identifier for idempotent command-log replay.
func WithRolloutID(rolloutID string) ExecOption {
	return func(c *execConfig) {
		c.rolloutID = rolloutID
	}
}

// WithStepSeq attaches a step sequence number for idempotent command-log replay.
func WithStepSeq(stepSeq uint64) ExecOption {
	return func(c *execConfig) {
		v := stepSeq
		c.stepSeq = &v
	}
}

// WithIdempotencyKey enables idempotent command-log replay and transport-error retry.
func WithIdempotencyKey(key string) ExecOption {
	return func(c *execConfig) {
		c.idempotencyKey = key
	}
}

type fileReadConfig struct {
	offset          *uint64
	maxBytes        *int
	chunkSize       int
	explicitChunkSz bool
}

// FileReadOption configures Sandbox.ReadFile, ReadFileInfo, ReadText, and DownloadFilePath.
type FileReadOption func(*fileReadConfig)

// WithOffset starts reading at the specified byte offset.
func WithOffset(offset uint64) FileReadOption {
	return func(c *fileReadConfig) {
		v := offset
		c.offset = &v
	}
}

// WithMaxBytes caps the maximum number of bytes read.
func WithMaxBytes(maxBytes int) FileReadOption {
	return func(c *fileReadConfig) {
		v := maxBytes
		c.maxBytes = &v
	}
}

// WithReadChunkSize sets the pagination chunk size for ReadFile and DownloadFilePath.
// Defaults to DefaultFileReadChunkBytes (16 MiB). Must be > 0.
func WithReadChunkSize(size int) FileReadOption {
	return func(c *fileReadConfig) {
		c.chunkSize = size
		c.explicitChunkSz = true
	}
}

type fileWriteConfig struct {
	mode            *uint32
	createDirs      bool
	append          bool
	chunkSize       int
	explicitChunkSz bool
	timeout         time.Duration
	explicitTime    bool
}

// FileWriteOption configures Sandbox.WriteFile, Sandbox.WriteFiles, and Sandbox.UploadFilePath.
type FileWriteOption func(*fileWriteConfig)

// WithFileMode sets the POSIX file permission mode (e.g. 0o755).
func WithFileMode(mode uint32) FileWriteOption {
	return func(c *fileWriteConfig) {
		v := mode
		c.mode = &v
	}
}

// WithCreateDirs controls automatic parent directory creation (default true).
func WithCreateDirs(createDirs bool) FileWriteOption {
	return func(c *fileWriteConfig) {
		c.createDirs = createDirs
	}
}

// WithAppend appends to the target file instead of truncating it (default false).
func WithAppend(appendMode bool) FileWriteOption {
	return func(c *fileWriteConfig) {
		c.append = appendMode
	}
}

// WithWriteChunkSize sets the chunk size for automatic chunked WriteFile and UploadFilePath.
// Defaults to DefaultFileWriteChunkBytes (16 MiB). Must be > 0.
func WithWriteChunkSize(size int) FileWriteOption {
	return func(c *fileWriteConfig) {
		c.chunkSize = size
		c.explicitChunkSz = true
	}
}

// WithFileTimeout sets a custom timeout for file write and batch file write operations.
func WithFileTimeout(d time.Duration) FileWriteOption {
	return func(c *fileWriteConfig) {
		c.timeout = d
		c.explicitTime = true
	}
}

type downloadTarConfig struct {
	timeout      time.Duration
	explicitTime bool
}

// DownloadTarOption configures Sandbox.DownloadTar and Sandbox.DownloadDir.
type DownloadTarOption func(*downloadTarConfig)

// WithDownloadTimeout sets a custom timeout for DownloadTar / DownloadDir (default 60s).
func WithDownloadTimeout(d time.Duration) DownloadTarOption {
	return func(c *downloadTarConfig) {
		c.timeout = d
		c.explicitTime = true
	}
}

type uploadLayerConfig struct {
	kind         LayerKind
	format       string
	overwrite    bool
	timeout      time.Duration
	explicitTime bool
}

// UploadLayerOption configures Client.UploadLayerDir, UploadLayerArchive, UploadLayerStream, and UploadLayerFile.
type UploadLayerOption func(*uploadLayerConfig)

// WithLayerKind sets the immutable layer kind (default LayerKindWorkspace).
func WithLayerKind(kind LayerKind) UploadLayerOption {
	return func(c *uploadLayerConfig) {
		c.kind = kind
	}
}

// WithLayerFormat sets the streaming layer upload format ("rootfs_tar" or "oci_tar").
// Defaults to LayerFormatRootfsTar ("rootfs_tar").
func WithLayerFormat(format string) UploadLayerOption {
	return func(c *uploadLayerConfig) {
		c.format = format
	}
}

// WithOverwrite controls whether uploading an existing layer_id overwrites it
// (default true). When false, uploading a duplicate returns ErrAlreadyExists (409).
func WithOverwrite(overwrite bool) UploadLayerOption {
	return func(c *uploadLayerConfig) {
		c.overwrite = overwrite
	}
}

// WithUploadTimeout sets a custom timeout for layer upload (default 120s for base64 / 600s for streaming).
func WithUploadTimeout(d time.Duration) UploadLayerOption {
	return func(c *uploadLayerConfig) {
		c.timeout = d
		c.explicitTime = true
	}
}

type groupConfig struct {
	concurrency    int
	cleanupOnError bool
	failOnError    bool
	timeout        time.Duration
	explicitTime   bool
}

func defaultGroupConfig() groupConfig {
	return groupConfig{
		concurrency:    DefaultGroupConcurrency,
		cleanupOnError: true,
		failOnError:    false,
	}
}

// GroupOption configures SandboxGroup batch launchers and batch operations.
type GroupOption func(*groupConfig)

// WithConcurrency bounds the maximum number of concurrent requests executed by
// SandboxGroup creation or batch operations. Defaults to 64.
func WithConcurrency(n int) GroupOption {
	return func(c *groupConfig) {
		if n >= 1 {
			c.concurrency = n
		}
	}
}

// WithCleanupOnError controls whether partially created sandboxes are stopped
// automatically when a group launch fails partway through. Defaults to true.
func WithCleanupOnError(enabled bool) GroupOption {
	return func(c *groupConfig) {
		c.cleanupOnError = enabled
	}
}

// WithFailOnError controls whether SandboxGroup batch methods (RunShellAll,
// WriteFileAll, RefreshAll, UpdateNetworkRulesAll, ListModifiedFilesAll) also
// return a joined non-nil error when any sandbox fails. Defaults to false
// (errors are isolated per sandbox in each GroupResult.Err).
func WithFailOnError(enabled bool) GroupOption {
	return func(c *groupConfig) {
		c.failOnError = enabled
	}
}

// WithGroupTimeout sets an optional per-operation timeout for SandboxGroup
// batch methods such as ListModifiedFilesAll.
func WithGroupTimeout(d time.Duration) GroupOption {
	return func(c *groupConfig) {
		c.timeout = d
		c.explicitTime = true
	}
}
