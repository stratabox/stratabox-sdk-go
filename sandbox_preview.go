package stratabox

import (
	"fmt"
	"strconv"
	"strings"
)

func parseEndpointSchemeAndPort(endpoint string) (string, *int) {
	trimmed := strings.TrimSpace(endpoint)
	epSchemeRaw := "http"
	epRest := trimmed
	if idx := strings.Index(trimmed, "://"); idx >= 0 {
		epSchemeRaw = trimmed[:idx]
		epRest = trimmed[idx+3:]
	}

	var epScheme string
	switch strings.ToLower(epSchemeRaw) {
	case "ws":
		epScheme = "http"
	case "wss":
		epScheme = "https"
	default:
		epScheme = strings.ToLower(epSchemeRaw)
	}

	epAuthority := epRest
	if slashIdx := strings.IndexByte(epRest, '/'); slashIdx >= 0 {
		epAuthority = epRest[:slashIdx]
	}

	var explicitPort *int
	if strings.HasPrefix(epAuthority, "[") {
		if closeIdx := strings.IndexByte(epAuthority, ']'); closeIdx >= 0 {
			after := epAuthority[closeIdx+1:]
			if strings.HasPrefix(after, ":") {
				if p, err := strconv.Atoi(after[1:]); err == nil && p >= 1 && p <= 65535 {
					explicitPort = &p
				}
			}
		}
	} else if colonIdx := strings.LastIndexByte(epAuthority, ':'); colonIdx >= 0 {
		if p, err := strconv.Atoi(epAuthority[colonIdx+1:]); err == nil && p >= 1 && p <= 65535 {
			explicitPort = &p
		}
	}

	return epScheme, explicitPort
}

func formatPreviewURL(
	sandboxID string,
	port int,
	endpoint string,
	configuredDomain string,
	explicitDomain *string,
	explicitScheme *string,
) (string, error) {
	cleanID := strings.TrimSpace(sandboxID)
	if cleanID == "" {
		return "", newInvalidArgumentError("sandbox_id must not be empty")
	}
	if port < 1 || port > 65535 {
		return "", newInvalidArgumentError(fmt.Sprintf("port must be in 1..=65535, got %d", port))
	}

	epScheme, epExplicitPort := parseEndpointSchemeAndPort(endpoint)

	hasExplicitDomain := false
	var rawDom string
	if explicitDomain != nil {
		trimmed := strings.TrimSpace(*explicitDomain)
		if trimmed == "" {
			return "", newInvalidArgumentError("preview domain must not be empty")
		}
		hasExplicitDomain = true
		rawDom = trimmed
	} else if trimmedCfg := strings.TrimSpace(configuredDomain); trimmedCfg != "" {
		rawDom = trimmedCfg
	} else {
		rawDom = DefaultPreviewDomain
	}

	var domScheme string
	domRest := rawDom
	if idx := strings.Index(rawDom, "://"); idx >= 0 {
		domScheme = strings.ToLower(rawDom[:idx])
		domRest = rawDom[idx+3:]
	}

	domNetloc := domRest
	if slashIdx := strings.IndexByte(domRest, '/'); slashIdx >= 0 {
		domNetloc = domRest[:slashIdx]
	}
	domNetloc = strings.TrimLeft(domNetloc, ".")
	domNetloc = strings.TrimRight(domNetloc, "/")
	if domNetloc == "" {
		return "", newInvalidArgumentError("preview domain must not be empty")
	}

	domHasPort := strings.Contains(domNetloc, ":")
	domHost := domNetloc
	if colonIdx := strings.IndexByte(domNetloc, ':'); colonIdx >= 0 {
		domHost = domNetloc[:colonIdx]
	}
	domHost = strings.ToLower(domHost)
	if domHost == "" {
		return "", newInvalidArgumentError(fmt.Sprintf("invalid preview domain %q", rawDom))
	}
	isLocalhostDom := domHost == "localhost" || strings.HasSuffix(domHost, ".localhost")

	var finalScheme string
	if explicitScheme != nil && strings.TrimSpace(*explicitScheme) != "" {
		finalScheme = strings.ToLower(strings.TrimRight(strings.TrimSpace(*explicitScheme), ":/"))
	} else if domScheme != "" {
		finalScheme = domScheme
	} else if hasExplicitDomain && !isLocalhostDom {
		finalScheme = "https"
	} else if epScheme == "http" || epScheme == "https" {
		finalScheme = epScheme
	} else {
		finalScheme = "http"
	}

	if !domHasPort && !(hasExplicitDomain && !isLocalhostDom) {
		if epExplicitPort != nil {
			p := *epExplicitPort
			isDefaultPort := (finalScheme == "http" && p == 80) || (finalScheme == "https" && p == 443)
			if !isDefaultPort {
				domNetloc = fmt.Sprintf("%s:%d", domNetloc, p)
			}
		}
	}

	return fmt.Sprintf("%s://%d-%s.%s", finalScheme, port, cleanID, domNetloc), nil
}

// PreviewURL formats a stateless wildcard subdomain preview URL for port inside sandboxID
// ({scheme}://{port}-{sandbox_id}.{domain}) using the client's configured preview domain
// (or DefaultPreviewDomain "sandbox.localhost").
func (c *Client) PreviewURL(sandboxID string, port int) (string, error) {
	return formatPreviewURL(sandboxID, port, c.endpoint, c.previewDomain, nil, nil)
}

// PreviewURLWithDomain formats a stateless wildcard subdomain preview URL for port
// inside sandboxID using an explicit domain (e.g. "sandbox.yourdomain.com" ->
// "https://8000-<id>.sandbox.yourdomain.com").
func (c *Client) PreviewURLWithDomain(sandboxID string, port int, domain string) (string, error) {
	return formatPreviewURL(sandboxID, port, c.endpoint, c.previewDomain, &domain, nil)
}

// PreviewURL formats a stateless wildcard subdomain preview URL for port inside this sandbox
// ({scheme}://{port}-{sandbox_id}.{domain}) using the client's configured preview domain
// (or DefaultPreviewDomain "sandbox.localhost").
func (s *Sandbox) PreviewURL(port int) (string, error) {
	return formatPreviewURL(s.ID(), port, s.client.endpoint, s.client.previewDomain, nil, nil)
}

// PreviewURLWithDomain formats a stateless wildcard subdomain preview URL for port
// inside this sandbox using an explicit domain (e.g. "sandbox.yourdomain.com" ->
// "https://8000-<id>.sandbox.yourdomain.com").
func (s *Sandbox) PreviewURLWithDomain(port int, domain string) (string, error) {
	return formatPreviewURL(s.ID(), port, s.client.endpoint, s.client.previewDomain, &domain, nil)
}
