package stratabox

import (
	"fmt"
	"strings"
)

// SandboxIDParts holds the decoded components of a StrataBox sandbox ID
// formatted as stratabox-<edge_id>-<backend_code>-<uid>.
type SandboxIDParts struct {
	Raw         string
	EdgeID      string
	Backend     BackendKind
	BackendCode string
	UID         string
}

func isValidEdgeID(edgeID string) bool {
	if edgeID == "" {
		return false
	}
	for i := 0; i < len(edgeID); i++ {
		b := edgeID[i]
		isAlnum := (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
		if !isAlnum && b != '_' && b != '-' && b != '.' {
			return false
		}
	}
	return true
}

func isValidUID(uid string) bool {
	if uid == "" {
		return false
	}
	for i := 0; i < len(uid); i++ {
		b := uid[i]
		isAlnum := (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
		if !isAlnum && b != '_' {
			return false
		}
	}
	return true
}

// ParseSandboxID parses a canonical stratabox-<edge_id>-<backend_code>-<uid> identifier.
// Hyphens inside edge_id (for example, "edge-node-01") are supported because uid
// never contains hyphens.
func ParseSandboxID(raw string) (SandboxIDParts, error) {
	if !strings.HasPrefix(raw, SandboxIDPrefix) {
		return SandboxIDParts{}, newInvalidSandboxIDError("sandbox id must start with 'stratabox-'")
	}

	rest := raw[len(SandboxIDPrefix):]
	uidSep := strings.LastIndexByte(rest, '-')
	if uidSep < 0 {
		return SandboxIDParts{}, newInvalidSandboxIDError("sandbox id must have format 'stratabox-<edge_id>-<backend_code>-<uid>'")
	}
	beforeUID := rest[:uidSep]
	uid := rest[uidSep+1:]
	if !isValidUID(uid) {
		return SandboxIDParts{}, newInvalidSandboxIDError("empty uid, invalid hyphen, or invalid character in uid")
	}

	backendSep := strings.LastIndexByte(beforeUID, '-')
	if backendSep < 0 {
		return SandboxIDParts{}, newInvalidSandboxIDError("sandbox id must have format 'stratabox-<edge_id>-<backend_code>-<uid>'")
	}
	edgeID := beforeUID[:backendSep]
	backendCode := beforeUID[backendSep+1:]
	if edgeID == "" {
		return SandboxIDParts{}, newInvalidSandboxIDError("empty edge_id in sandbox id")
	}
	if !isValidEdgeID(edgeID) {
		return SandboxIDParts{}, newInvalidSandboxIDError("invalid character in sandbox id edge_id")
	}

	backend, err := ParseBackendKind(backendCode)
	if err != nil {
		return SandboxIDParts{}, newInvalidSandboxIDError(fmt.Sprintf("unknown backend code '%s' in sandbox id", backendCode))
	}

	short := backend.ShortCode()
	return SandboxIDParts{
		Raw:         SandboxIDPrefix + edgeID + "-" + short + "-" + uid,
		EdgeID:      edgeID,
		Backend:     backend,
		BackendCode: short,
		UID:         uid,
	}, nil
}

// ExtractEdgeID extracts the owning edge_id from a StrataBox sandbox ID.
func ExtractEdgeID(sandboxID string) (string, error) {
	parts, err := ParseSandboxID(sandboxID)
	if err != nil {
		return "", err
	}
	return parts.EdgeID, nil
}

// FormatSandboxID constructs a validated canonical stratabox-<edge_id>-<backend_code>-<uid> string.
func FormatSandboxID(edgeID string, backend BackendKind, uid string) (string, error) {
	if !isValidEdgeID(edgeID) {
		if edgeID == "" {
			return "", newInvalidSandboxIDError("empty edge_id in sandbox id")
		}
		return "", newInvalidSandboxIDError("invalid character in sandbox id edge_id")
	}
	if !isValidUID(uid) {
		return "", newInvalidSandboxIDError("empty uid, invalid hyphen, or invalid character in uid")
	}
	norm, err := ParseBackendKind(string(backend))
	if err != nil {
		return "", newInvalidSandboxIDError(fmt.Sprintf("unknown backend '%s' in sandbox id", backend))
	}
	return SandboxIDPrefix + edgeID + "-" + norm.ShortCode() + "-" + uid, nil
}
