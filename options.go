package stratabox

import (
	"net/http"
	"strings"
	"time"
)

type clientConfig struct {
	endpoint            string
	endpointSet         bool
	token               string
	tokenSet            bool
	previewDomain       string
	previewDomainSet    bool
	timeout             time.Duration
	customTimeout       bool
	httpClient          *http.Client
	maxRetries          int
	retryBaseDelay      time.Duration
	retryMaxDelay       time.Duration
	retryStatuses       map[int]struct{}
	maxConnections      int
	maxKeepalive        int
	proxyFromEnv        bool
	customRetryStatuses bool
}

func defaultClientConfig() clientConfig {
	return clientConfig{
		token:          DefaultRootToken,
		timeout:        DefaultClientTimeout,
		maxRetries:     DefaultMaxRetries,
		retryBaseDelay: DefaultRetryBaseDelay,
		retryMaxDelay:  DefaultRetryMaxDelay,
		retryStatuses: map[int]struct{}{
			http.StatusTooManyRequests:    {},
			http.StatusServiceUnavailable: {},
		},
		maxConnections: DefaultMaxConnections,
		maxKeepalive:   DefaultMaxKeepaliveConnections,
		proxyFromEnv:   false,
	}
}

// Option configures a Client constructed with NewClient, NewDefaultClient, or NewClientFromEnv.
type Option func(*clientConfig)

// WithEndpoint sets the StrataBox control-plane base URL.
// Explicit non-empty values take precedence over STRATABOX_ENDPOINT and DefaultEndpoint.
func WithEndpoint(endpoint string) Option {
	return func(c *clientConfig) {
		trimmed := strings.TrimSpace(endpoint)
		if trimmed != "" {
			c.endpoint = strings.TrimRight(trimmed, "/")
			c.endpointSet = true
		}
	}
}

// WithToken sets the Bearer authentication token sent on every API request.
// Passing an empty string explicitly disables the Authorization header even when
// STRATABOX_TOKEN is set in the environment.
func WithToken(token string) Option {
	return func(c *clientConfig) {
		c.token = strings.TrimSpace(token)
		c.tokenSet = true
	}
}

// WithPreviewDomain sets the default wildcard subdomain suffix used by Sandbox.PreviewURL
// (overriding STRATABOX_PREVIEW_DOMAIN; defaults to DefaultPreviewDomain "sandbox.localhost").
func WithPreviewDomain(domain string) Option {
	return func(c *clientConfig) {
		c.previewDomain = strings.TrimSpace(domain)
		c.previewDomainSet = true
	}
}

// WithTimeout sets the default per-request timeout for the client.
// Defaults to 60s (DefaultClientTimeout).
func WithTimeout(timeout time.Duration) Option {
	return func(c *clientConfig) {
		if timeout >= 0 {
			c.timeout = timeout
			c.customTimeout = true
		}
	}
}

// WithHTTPClient supplies a custom *http.Client instead of the SDK's managed
// connection pool. Note that WithMaxConnections and WithProxyFromEnvironment
// apply only to the SDK-managed transport.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *clientConfig) {
		c.httpClient = hc
	}
}

// WithMaxRetries sets the maximum number of retry attempts for retryable HTTP
// status codes (429/503 by default) and idempotent transport errors.
// Negative values are clamped to 0. Defaults to 4.
func WithMaxRetries(n int) Option {
	return func(c *clientConfig) {
		if n < 0 {
			n = 0
		}
		c.maxRetries = n
	}
}

// WithRetryBackoff sets the base and maximum delay for equal-jitter exponential
// backoff. Defaults to 50ms base and 2s max.
func WithRetryBackoff(base, max time.Duration) Option {
	return func(c *clientConfig) {
		if base >= 0 {
			c.retryBaseDelay = base
		}
		if max >= 0 {
			c.retryMaxDelay = max
		}
		if c.retryMaxDelay < c.retryBaseDelay {
			c.retryMaxDelay = c.retryBaseDelay
		}
	}
}

// WithRetryStatuses overrides the set of HTTP status codes that trigger automatic
// backoff retries. Defaults to 429 (Too Many Requests) and 503 (Service Unavailable).
// Calling WithRetryStatuses() with no arguments disables status-based retries.
func WithRetryStatuses(statuses ...int) Option {
	return func(c *clientConfig) {
		m := make(map[int]struct{}, len(statuses))
		for _, s := range statuses {
			m[s] = struct{}{}
		}
		c.retryStatuses = m
		c.customRetryStatuses = true
	}
}

// WithMaxConnections configures the managed http.Transport connection pool:
// maxConns sets MaxConnsPerHost and MaxIdleConns (default 1024);
// maxKeepalive sets MaxIdleConnsPerHost (default 256).
func WithMaxConnections(maxConns, maxKeepalive int) Option {
	return func(c *clientConfig) {
		if maxConns >= 1 {
			c.maxConnections = maxConns
		}
		if maxKeepalive >= 0 {
			c.maxKeepalive = maxKeepalive
		}
	}
}

// WithProxyFromEnvironment controls whether the managed http.Transport honors
// host HTTP_PROXY/HTTPS_PROXY/NO_PROXY environment variables.
// Defaults to false so local and internal cluster traffic is never hijacked by
// ambient host proxies.
func WithProxyFromEnvironment(enabled bool) Option {
	return func(c *clientConfig) {
		c.proxyFromEnv = enabled
	}
}
