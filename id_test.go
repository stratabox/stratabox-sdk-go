package stratabox

import (
	"errors"
	"testing"
)

func TestSandboxIDRoundTripAllBackends(t *testing.T) {
	t.Parallel()

	cases := []struct {
		edgeID       string
		backend      BackendKind
		expectedCode string
		uid          string
	}{
		{"edge-node-01", BackendFnCall, "fn", "0123456789abcdef0123456789abcdef"},
		{"edge-node-01", BackendContainer, "ctr", "abcdef0123456789"},
		{"gpu.node_9", BackendMicroVM, "uvm", "99ff00"},
		{"gpu.node_9", BackendFullVM, "vm", "77aa_1"},
	}

	for _, tc := range cases {
		formatted, err := FormatSandboxID(tc.edgeID, tc.backend, tc.uid)
		if err != nil {
			t.Fatalf("FormatSandboxID(%q, %q, %q) unexpected error: %v", tc.edgeID, tc.backend, tc.uid, err)
		}
		wantRaw := "stratabox-" + tc.edgeID + "-" + tc.expectedCode + "-" + tc.uid
		if formatted != wantRaw {
			t.Fatalf("FormatSandboxID = %q, want %q", formatted, wantRaw)
		}

		parts, err := ParseSandboxID(formatted)
		if err != nil {
			t.Fatalf("ParseSandboxID(%q) unexpected error: %v", formatted, err)
		}
		if parts.Raw != wantRaw || parts.EdgeID != tc.edgeID || parts.Backend != tc.backend || parts.BackendCode != tc.expectedCode || parts.UID != tc.uid {
			t.Fatalf("ParseSandboxID(%q) = %+v, unexpected fields", formatted, parts)
		}

		edge, err := ExtractEdgeID(formatted)
		if err != nil {
			t.Fatalf("ExtractEdgeID(%q) unexpected error: %v", formatted, err)
		}
		if edge != tc.edgeID {
			t.Fatalf("ExtractEdgeID(%q) = %q, want %q", formatted, edge, tc.edgeID)
		}
	}
}

func TestParseSandboxIDRejectsMalformedInputs(t *testing.T) {
	t.Parallel()

	badIDs := []string{
		"",
		"sbx-edge1-ctr-123",
		"stratabox-onlyone",
		"stratabox-edge1-ctr-",
		"stratabox--ctr-123",
		"stratabox-edge1-unknown-123",
		"stratabox-edge/1-ctr-123",
		"stratabox-edge1-ctr-bad.uid",
	}

	for _, raw := range badIDs {
		_, err := ParseSandboxID(raw)
		if err == nil {
			t.Fatalf("ParseSandboxID(%q) expected error, got nil", raw)
		}
		if !errors.Is(err, ErrInvalidSandboxID) {
			t.Fatalf("ParseSandboxID(%q): errors.Is(err, ErrInvalidSandboxID) = false (err=%v)", raw, err)
		}
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("ParseSandboxID(%q): errors.Is(err, ErrInvalidArgument) = false (err=%v)", raw, err)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("ParseSandboxID(%q): errors.As(err, &apiErr) = false", raw)
		}
		if apiErr.Code != ErrorCodeInvalidArgument || apiErr.StatusCode != 400 {
			t.Fatalf("ParseSandboxID(%q): unexpected APIError %+v", raw, apiErr)
		}
	}

	if _, err := FormatSandboxID("edge1", BackendContainer, "bad-hyphen"); !errors.Is(err, ErrInvalidSandboxID) {
		t.Fatalf("FormatSandboxID with hyphenated uid expected ErrInvalidSandboxID, got %v", err)
	}
	if _, err := FormatSandboxID("", BackendContainer, "abc"); !errors.Is(err, ErrInvalidSandboxID) {
		t.Fatalf("FormatSandboxID with empty edge expected ErrInvalidSandboxID, got %v", err)
	}
}

func TestSandboxEdgeIDServerFirstAndFallback(t *testing.T) {
	t.Parallel()

	client := NewClient("http://127.0.0.1:1")

	// Server-provided edge_id takes precedence even if sandbox_id format is opaque.
	sbx1, err := newSandbox(client, SandboxInfo{
		SandboxID: "opaque-id-from-proxy",
		EdgeID:    "edge-server-01",
		Backend:   BackendMicroVM,
		State:     SandboxStateRunning,
	})
	if err != nil {
		t.Fatalf("newSandbox server-first unexpected error: %v", err)
	}
	if sbx1.EdgeID() != "edge-server-01" || sbx1.Backend() != BackendMicroVM {
		t.Fatalf("server-first got edge=%q backend=%q", sbx1.EdgeID(), sbx1.Backend())
	}

	// Fallback to O(1) SandboxID parsing when server omits edge_id and backend.
	sbx2, err := newSandbox(client, SandboxInfo{
		SandboxID: "stratabox-edge-fallback-02-uvm-deadbeef",
		State:     SandboxStateRunning,
	})
	if err != nil {
		t.Fatalf("newSandbox fallback unexpected error: %v", err)
	}
	if sbx2.EdgeID() != "edge-fallback-02" || sbx2.Backend() != BackendMicroVM {
		t.Fatalf("fallback got edge=%q backend=%q", sbx2.EdgeID(), sbx2.Backend())
	}
	if sbx2.Info().EdgeID != "edge-fallback-02" {
		t.Fatalf("fallback did not backfill Info().EdgeID: %q", sbx2.Info().EdgeID)
	}
}
