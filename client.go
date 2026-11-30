package stratabox

import (
	"context"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// Client is a concurrency-safe HTTP client for the StrataBox control plane.
// Share a single Client across goroutines to reuse its connection pool.
type Client struct {
	endpoint       string
	token          string
	previewDomain  string
	timeout        time.Duration
	customTimeout  bool
	httpClient     *http.Client
	maxRetries     int
	retryBaseDelay time.Duration
	retryMaxDelay  time.Duration
	retryStatuses  map[int]struct{}
	lastRetryCount atomic.Int64
}

func resolveEndpoint(explicit string, cfg clientConfig) string {
	if cfg.endpointSet {
		return cfg.endpoint
	}
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return strings.TrimRight(trimmed, "/")
	}
	if envVal := strings.TrimSpace(os.Getenv(EnvStrataBoxEndpoint)); envVal != "" {
		return strings.TrimRight(envVal, "/")
	}
	return DefaultStrataBoxEndpoint
}

func resolveToken(cfg clientConfig) string {
	if cfg.tokenSet {
		return cfg.token
	}
	if envVal := strings.TrimSpace(os.Getenv(EnvStrataBoxToken)); envVal != "" {
		return envVal
	}
	return DefaultStrataBoxToken
}

func resolvePreviewDomain(cfg clientConfig) string {
	if cfg.previewDomainSet {
		return cfg.previewDomain
	}
	if envVal := strings.TrimSpace(os.Getenv(EnvStrataBoxPreviewDomain)); envVal != "" {
		return envVal
	}
	return ""
}

// NewClient constructs a StrataBox API client targeting endpoint.
//
// Resolution precedence:
//   - Endpoint: WithEndpoint(ep) > non-empty endpoint arg > STRATABOX_ENDPOINT > DefaultEndpoint ("http://127.0.0.1:18080").
//   - Token: WithToken(tok) (including WithToken("") to disable auth) > STRATABOX_TOKEN > DefaultRootToken ("stratabox-root-token").
//   - PreviewDomain: WithPreviewDomain(dom) > STRATABOX_PREVIEW_DOMAIN > DefaultPreviewDomain ("sandbox.localhost").
func NewClient(endpoint string, opts ...Option) *Client {
	cfg := defaultClientConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	hc := cfg.httpClient
	if hc == nil {
		baseTransport, ok := http.DefaultTransport.(*http.Transport)
		var tr *http.Transport
		if ok {
			tr = baseTransport.Clone()
		} else {
			tr = &http.Transport{
				DialContext: (&net.Dialer{
					Timeout:   30 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				ForceAttemptHTTP2:     true,
				IdleConnTimeout:       90 * time.Second,
				TLSHandshakeTimeout:   10 * time.Second,
				ExpectContinueTimeout: 1 * time.Second,
			}
		}
		tr.MaxConnsPerHost = cfg.maxConnections
		tr.MaxIdleConns = cfg.maxConnections
		tr.MaxIdleConnsPerHost = cfg.maxKeepalive
		if cfg.proxyFromEnv {
			tr.Proxy = http.ProxyFromEnvironment
		} else {
			tr.Proxy = nil
		}
		hc = &http.Client{Transport: tr}
	}

	return &Client{
		endpoint:       resolveEndpoint(endpoint, cfg),
		token:          resolveToken(cfg),
		previewDomain:  resolvePreviewDomain(cfg),
		timeout:        cfg.timeout,
		customTimeout:  cfg.customTimeout,
		httpClient:     hc,
		maxRetries:     cfg.maxRetries,
		retryBaseDelay: cfg.retryBaseDelay,
		retryMaxDelay:  cfg.retryMaxDelay,
		retryStatuses:  cfg.retryStatuses,
	}
}

// NewDefaultClient constructs a StrataBox API client resolving STRATABOX_ENDPOINT,
// STRATABOX_TOKEN, and STRATABOX_PREVIEW_DOMAIN with fallback to local defaults,
// optionally customized via opts.
func NewDefaultClient(opts ...Option) *Client {
	return NewClient("", opts...)
}

// NewClientFromEnv is an alias for NewDefaultClient.
func NewClientFromEnv(opts ...Option) *Client {
	return NewClient("", opts...)
}

// Endpoint returns the normalized base URL configured for this Client.
func (c *Client) Endpoint() string {
	return c.endpoint
}

// Token returns the resolved Bearer token configured for this Client.
func (c *Client) Token() string {
	return c.token
}

// PreviewDomain returns the resolved preview base domain (or DefaultPreviewDomain when unset).
func (c *Client) PreviewDomain() string {
	if c.previewDomain != "" {
		return c.previewDomain
	}
	return DefaultPreviewDomain
}

// LastRetryCount returns the retry count observed on the most recent request.
func (c *Client) LastRetryCount() int {
	return int(c.lastRetryCount.Load())
}

// CloseIdleConnections closes any idle keep-alive connections held by the underlying transport.
func (c *Client) CloseIdleConnections() {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

// Healthz probes control-plane liveness (GET /healthz).
func (c *Client) Healthz(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodGet, routeHealthz, requestOptions{}, &out); err != nil {
		return nil, err
	}
	if out == nil {
		out = map[string]any{"status": "ok"}
	}
	return out, nil
}
