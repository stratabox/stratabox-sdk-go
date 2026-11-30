package stratabox

import "time"

// Protocol constants and client defaults.
const (
	// CompactionThresholdBytes is the offline OCI base-layer compaction size threshold (3 GiB).
	CompactionThresholdBytes uint64 = 3 * 1024 * 1024 * 1024

	// OnDemandChunkBytes is the on-demand remote fetch and node-local L2 cache chunk size (256 KiB).
	OnDemandChunkBytes = 256 * 1024

	// BalloonFPROrder is the virtio-balloon Free-Page Reporting page order (order 9 = 2 MiB).
	BalloonFPROrder uint32 = 9

	// BalloonFPRBlockBytes is the byte size of an order-9 contiguous physical block (2 MiB).
	BalloonFPRBlockBytes = (1 << BalloonFPROrder) * 4096

	// VirtioPmemStructPageRatioDenom is the virtio-pmem guest struct page overhead denominator (1/64).
	VirtioPmemStructPageRatioDenom uint64 = 64

	// DefaultMaxStdoutBytes is the default per-command stdout/stderr capture cap (16 MiB).
	DefaultMaxStdoutBytes = 16 * 1024 * 1024

	// DefaultFileWriteChunkBytes is the default chunk size for automatic chunked file writes (16 MiB).
	DefaultFileWriteChunkBytes = 16 * 1024 * 1024

	// DefaultFileReadChunkBytes is the default chunk size for automatic paginated file reads (16 MiB).
	DefaultFileReadChunkBytes = 16 * 1024 * 1024

	// MaxRPCFrameBytes is the maximum RPC frame size (64 MiB).
	MaxRPCFrameBytes = 64 * 1024 * 1024

	// CloudBurstUtilThreshold is the on-prem utilization threshold for cloud bursting (0.80).
	CloudBurstUtilThreshold = 0.80

	// XfsIocSwapextCmd is the blocked Linux XFS extent-swap ioctl command (0x586d).
	XfsIocSwapextCmd uint64 = 0x586d

	// DefaultMemoryLimitMB is the default sandbox memory limit (4096 MiB).
	DefaultMemoryLimitMB uint64 = 4096

	// DefaultCPUCoresLimit is the default sandbox CPU core limit (4 cores).
	DefaultCPUCoresLimit uint32 = 4

	// DefaultTTLRunningStopSecs is the default idle running TTL before stop (300 seconds).
	DefaultTTLRunningStopSecs uint64 = 300

	// DefaultTTLMaxLifetimeSecs is the default hard maximum sandbox lifetime (14,400 seconds = 4 hours).
	DefaultTTLMaxLifetimeSecs uint64 = 14_400

	// DefaultCreateTimeoutMS is the default sandbox creation timeout in milliseconds (120s).
	DefaultCreateTimeoutMS uint64 = 120_000

	// DefaultExecTimeoutMS is the default shell execution timeout in milliseconds (60s).
	DefaultExecTimeoutMS uint64 = 60_000

	// DefaultHTTPProxyTimeoutMS is the default in-sandbox HTTP proxy timeout in milliseconds (30s).
	DefaultHTTPProxyTimeoutMS uint64 = 30_000

	// DefaultCreateTimeout is the default sandbox creation timeout duration (120s).
	DefaultCreateTimeout = 120 * time.Second

	// DefaultExecTimeout is the default shell execution timeout duration (60s).
	DefaultExecTimeout = 60 * time.Second

	// DefaultHTTPProxyTimeout is the default in-sandbox HTTP proxy timeout duration (30s).
	DefaultHTTPProxyTimeout = 30 * time.Second

	// DefaultClientTimeout is the default client HTTP request timeout duration (60s).
	DefaultClientTimeout = 60 * time.Second

	// DefaultLayerUploadTimeout is the default timeout for streaming layer uploads and OCI imports (600s).
	DefaultLayerUploadTimeout = 600 * time.Second

	// DefaultTimeoutGrace is the extra transport grace period added beyond server-side operation timeouts.
	DefaultTimeoutGrace = 5 * time.Second

	// DefaultInitUser is the default user inside newly started sandboxes.
	DefaultInitUser = "root"

	// DefaultSessionID is the default stateful chronus shell session identifier.
	DefaultSessionID = "default"

	// DefaultRootToken is the default development cluster root bearer token.
	DefaultRootToken = "stratabox-root-token"

	// DefaultStrataBoxEndpoint is the default local StrataBox control-plane endpoint URL.
	DefaultStrataBoxEndpoint = "http://127.0.0.1:18080"

	// DefaultEndpoint is an alias for DefaultStrataBoxEndpoint.
	DefaultEndpoint = DefaultStrataBoxEndpoint

	// DefaultStrataBoxToken is the default bearer token matching DefaultRootToken.
	DefaultStrataBoxToken = DefaultRootToken

	// DefaultToken is an alias for DefaultStrataBoxToken.
	DefaultToken = DefaultStrataBoxToken

	// EnvStrataBoxEndpoint is the environment variable overriding the default endpoint.
	EnvStrataBoxEndpoint = "STRATABOX_ENDPOINT"

	// EnvStrataBoxToken is the environment variable overriding the default bearer token.
	EnvStrataBoxToken = "STRATABOX_TOKEN"

	// DefaultPreviewDomain is the default wildcard subdomain suffix for stateless sandbox port preview URLs.
	DefaultPreviewDomain = "sandbox.localhost"

	// EnvStrataBoxPreviewDomain is the environment variable overriding DefaultPreviewDomain.
	EnvStrataBoxPreviewDomain = "STRATABOX_PREVIEW_DOMAIN"

	// EnvStrataBoxDaemonBin is the environment variable specifying the stratabox-daemon binary path.
	EnvStrataBoxDaemonBin = "STRATABOX_DAEMON_BIN"

	// EnvStrataBoxAgentBin is the environment variable specifying the stratabox-agent binary path.
	EnvStrataBoxAgentBin = "STRATABOX_AGENT_BIN"

	// SandboxIDPrefix is the canonical prefix of every StrataBox sandbox identifier.
	SandboxIDPrefix = "stratabox-"

	// DefaultMaxRetries is the default retry budget for transient 429/503 responses.
	DefaultMaxRetries = 4

	// DefaultRetryBaseDelay is the default base delay for exponential backoff.
	DefaultRetryBaseDelay = 50 * time.Millisecond

	// DefaultRetryMaxDelay is the default upper bound for exponential backoff.
	DefaultRetryMaxDelay = 2 * time.Second

	// DefaultMaxConnections is the default max HTTP connections per host.
	DefaultMaxConnections = 1024

	// DefaultMaxKeepaliveConnections is the default max idle keep-alive connections per host.
	DefaultMaxKeepaliveConnections = 256

	// DefaultGroupConcurrency is the default bounded concurrency for SandboxGroup operations.
	DefaultGroupConcurrency = 64

	// LayerFormatRootfsTar uploads a rootfs .tar/.tar.gz archive via POST /v1/layers/upload.
	LayerFormatRootfsTar = "rootfs_tar"

	// LayerFormatOCITar uploads a `docker save` / OCI tar archive via POST /v1/layers/upload.
	LayerFormatOCITar = "oci_tar"

	// HeaderPlacementRetries is the response header reporting control-plane placement retries.
	HeaderPlacementRetries = "x-stratabox-placement-retries"

	// HeaderAutoResumed is the response header reporting transparent auto-resume.
	HeaderAutoResumed = "x-stratabox-auto-resumed"

	// HeaderAutoResumeMS is the response header reporting transparent auto-resume latency in milliseconds.
	HeaderAutoResumeMS = "x-stratabox-auto-resume-ms"

	// HeaderTransferTicket is the request header carrying an HMAC-SHA256 direct-edge transfer ticket.
	HeaderTransferTicket = "x-stratabox-transfer-ticket"
)

// Public REST route paths.
const (
	routeHealthz                 = "/healthz"
	routeIAMProjects             = "/v1/iam/projects"
	routeIAMProjectByID          = "/v1/iam/projects/%s"
	routeIAMProjectQuotas        = "/v1/iam/projects/%s/quotas"
	routeIAMTokens               = "/v1/iam/tokens"
	routeWatcherFleet            = "/v1/watcher/fleet"
	routeWatcherRegisterEdge     = "/v1/watcher/edges/register"
	routePlacementSelect         = "/v1/placement/select"
	routeSandboxes               = "/v1/sandboxes"
	routeSandboxByID             = "/v1/sandboxes/%s"
	routeSandboxExec             = "/v1/sandboxes/%s/exec"
	routeSandboxStreamStart      = "/v1/sandboxes/%s/stream/start"
	routeSandboxStreamInput      = "/v1/sandboxes/%s/stream/input"
	routeSandboxStreamPoll       = "/v1/sandboxes/%s/stream/poll"
	routeSandboxStreamKill       = "/v1/sandboxes/%s/stream/kill"
	routeSandboxPTYWS            = "/v1/sandboxes/%s/pty"
	routeSandboxFileRead         = "/v1/sandboxes/%s/files/read"
	routeSandboxFileWrite        = "/v1/sandboxes/%s/files/write"
	routeSandboxFilesBatch       = "/v1/sandboxes/%s/files/batch_write"
	routeSandboxFilesDownloadTar = "/v1/sandboxes/%s/files/download_tar"
	routeSandboxFileRaw          = "/v1/sandboxes/%s/files/raw"
	routeSandboxTarStream        = "/v1/sandboxes/%s/files/tar_stream"
	routeSandboxTransferTicket   = "/v1/sandboxes/%s/transfer_ticket"
	routeEdgeSandboxFileRaw      = "/v1/edge/sandboxes/%s/files/raw"
	routeEdgeSandboxTarStream    = "/v1/edge/sandboxes/%s/files/tar_stream"
	routeSandboxFileList         = "/v1/sandboxes/%s/files/list"
	routeSandboxFileStat         = "/v1/sandboxes/%s/files/stat"
	routeSandboxFileDelete       = "/v1/sandboxes/%s/files/delete"
	routeSandboxDiffFiles        = "/v1/sandboxes/%s/diff_files"
	routeSandboxHTTPProxy        = "/v1/sandboxes/%s/http"
	routeSandboxSessionClose     = "/v1/sandboxes/%s/sessions/%s/close"
	routeSandboxPause            = "/v1/sandboxes/%s/pause"
	routeSandboxResume           = "/v1/sandboxes/%s/resume"
	routeSandboxPackDiff         = "/v1/sandboxes/%s/pack_diff"
	routeSandboxFork             = "/v1/sandboxes/%s/fork"
	routeSandboxNetworkRules     = "/v1/sandboxes/%s/network_rules"
	routeSandboxSnapshots        = "/v1/sandboxes/%s/snapshots"
	routeSnapshots               = "/v1/snapshots"
	routeSnapshotByID            = "/v1/snapshots/%s"
	routeSnapshotClone           = "/v1/snapshots/%s/clone"
	routeLayers                  = "/v1/layers"
	routeLayersImportOCI         = "/v1/layers/import_oci"
	routeLayersUpload            = "/v1/layers/upload"
	routeLayerByID               = "/v1/layers/%s"
	routeFnCallInvoke            = "/v1/fncall/invoke"
)

// Internal canonical diagnostic header lookup names.
const (
	headerPlacementRetries = "X-StrataBox-Placement-Retries"
	headerAutoResumed      = "X-StrataBox-Auto-Resumed"
	headerAutoResumeMs     = "X-StrataBox-Auto-Resume-Ms"
	headerTransferTicket   = "X-StrataBox-Transfer-Ticket"
)
