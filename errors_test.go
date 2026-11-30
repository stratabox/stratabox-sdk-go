package stratabox

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestErrorCodeMappingsAndSentinels(t *testing.T) {
	t.Parallel()

	cases := []struct {
		code       ErrorCode
		wantStatus int
		sentinel   error
		retryable  bool
	}{
		{ErrorCodeInvalidArgument, http.StatusBadRequest, ErrInvalidArgument, false},
		{ErrorCodeUnauthorized, http.StatusUnauthorized, ErrUnauthorized, false},
		{ErrorCodeForbidden, http.StatusForbidden, ErrForbidden, false},
		{ErrorCodeNotFound, http.StatusNotFound, ErrNotFound, false},
		{ErrorCodeAlreadyExists, http.StatusConflict, ErrAlreadyExists, false},
		{ErrorCodeQuotaExceeded, http.StatusTooManyRequests, ErrQuotaExceeded, false},
		{ErrorCodeInternal, http.StatusInternalServerError, ErrInternal, false},
		{ErrorCodeSandboxFailed, http.StatusBadGateway, ErrSandboxFailed, false},
		{ErrorCodeResourceExhausted, http.StatusServiceUnavailable, ErrResourceExhausted, true},
		{ErrorCodeTimeout, http.StatusGatewayTimeout, ErrTimeout, false},
	}

	for _, tc := range cases {
		if got := tc.code.HTTPStatus(); got != tc.wantStatus {
			t.Fatalf("%s.HTTPStatus() = %d, want %d", tc.code, got, tc.wantStatus)
		}
		if got := tc.code.IsPlacementRetryable(); got != tc.retryable {
			t.Fatalf("%s.IsPlacementRetryable() = %v, want %v", tc.code, got, tc.retryable)
		}
		if got := ErrorCodeFromHTTPStatus(tc.wantStatus); got != tc.code {
			t.Fatalf("ErrorCodeFromHTTPStatus(%d) = %s, want %s", tc.wantStatus, got, tc.code)
		}

		apiErr := &APIError{
			Code:       tc.code,
			StatusCode: tc.wantStatus,
			Message:    "boom",
			EdgeID:     "edge-01",
		}
		if !errors.Is(apiErr, tc.sentinel) {
			t.Fatalf("errors.Is(%v, %v) = false", apiErr, tc.sentinel)
		}
		if apiErr.IsPlacementRetryable() != tc.retryable {
			t.Fatalf("apiErr.IsPlacementRetryable() = %v, want %v", apiErr.IsPlacementRetryable(), tc.retryable)
		}
		var extracted *APIError
		if !errors.As(apiErr, &extracted) || extracted.EdgeID != "edge-01" {
			t.Fatalf("errors.As failed for %s", tc.code)
		}
	}

	// Verify 422 -> INVALID_ARGUMENT and 408 -> TIMEOUT fallbacks.
	if got := ErrorCodeFromHTTPStatus(http.StatusUnprocessableEntity); got != ErrorCodeInvalidArgument {
		t.Fatalf("422 mapped to %s, want INVALID_ARGUMENT", got)
	}
	if got := ErrorCodeFromHTTPStatus(http.StatusRequestTimeout); got != ErrorCodeTimeout {
		t.Fatalf("408 mapped to %s, want TIMEOUT", got)
	}
}

func TestErrorFromWireEnvelopesAndFallbacks(t *testing.T) {
	t.Parallel()

	// Canonical wire envelope with details and edge_id.
	err1 := errorFromWire(
		http.StatusServiceUnavailable,
		[]byte(`{"code":"RESOURCE_EXHAUSTED","message":"node full","edge_id":"edge-tight","details":{"max":1}}`),
		"edge-fallback",
	)
	if !errors.Is(err1, ErrResourceExhausted) {
		t.Fatalf("expected ErrResourceExhausted, got %v", err1)
	}
	if err1.EdgeID != "edge-tight" || err1.StatusCode != 503 {
		t.Fatalf("unexpected err1 fields: %+v", err1)
	}
	if err1.Error() != "[RESOURCE_EXHAUSTED @ edge-tight] node full" {
		t.Fatalf("unexpected formatted message: %q", err1.Error())
	}
	if err1.Details == nil {
		t.Fatalf("expected details to be preserved")
	}

	// Lowercase alias "conflict" -> ErrorCodeAlreadyExists.
	err2 := errorFromWire(http.StatusConflict, []byte(`{"code":"conflict","message":"layer exists"}`), "")
	if !errors.Is(err2, ErrAlreadyExists) || err2.Code != ErrorCodeAlreadyExists {
		t.Fatalf("expected ErrAlreadyExists for alias 'conflict', got %+v", err2)
	}

	// Plain-text fallback without JSON body.
	err3 := errorFromWire(http.StatusNotFound, []byte("not found plain"), "edge-02")
	if !errors.Is(err3, ErrNotFound) || err3.EdgeID != "edge-02" || err3.Message != "not found plain" {
		t.Fatalf("unexpected plain-text fallback error: %+v", err3)
	}

	// Generic JSON with message only.
	err4 := errorFromWire(http.StatusConflict, []byte(`{"message":"already uploaded"}`), "")
	if !errors.Is(err4, ErrAlreadyExists) || err4.Message != "already uploaded" {
		t.Fatalf("unexpected generic JSON fallback error: %+v", err4)
	}
}

func TestTransportAndTransportTimeoutErrorTaxonomy(t *testing.T) {
	t.Parallel()

	// TransportError matches ErrTransport and ErrInternal, not timeout sentinels.
	te := newTransportError("connection refused", "edge-01", errors.New("dial tcp refused"))
	if !errors.Is(te, ErrTransport) || !errors.Is(te, ErrInternal) {
		t.Fatalf("TransportError should match ErrTransport and ErrInternal: %v", te)
	}
	if errors.Is(te, ErrTransportTimeout) || errors.Is(te, ErrTimeout) {
		t.Fatalf("TransportError must not match timeout sentinels: %v", te)
	}
	var asTE *TransportError
	if !errors.As(te, &asTE) || asTE.EdgeID != "edge-01" {
		t.Fatalf("errors.As(te, &asTE) failed")
	}
	var asAPI *APIError
	if !errors.As(te, &asAPI) || asAPI.Code != ErrorCodeInternal || asAPI.StatusCode != 503 {
		t.Fatalf("errors.As(te, &asAPI) failed: %+v", asAPI)
	}

	// TransportTimeoutError matches ErrTransportTimeout, ErrTransport, ErrInternal,
	// and underlying cause, without matching server-side ErrTimeout.
	tte := newTransportTimeoutError("client read timeout", "edge-02", context.DeadlineExceeded)
	if !errors.Is(tte, ErrTransportTimeout) || !errors.Is(tte, ErrTransport) || !errors.Is(tte, ErrInternal) {
		t.Fatalf("TransportTimeoutError missing expected sentinel match: %v", tte)
	}
	if errors.Is(tte, ErrTimeout) {
		t.Fatalf("TransportTimeoutError must NOT match server-side ErrTimeout")
	}
	if !errors.Is(tte, context.DeadlineExceeded) {
		t.Fatalf("TransportTimeoutError should unwrap underlying cause")
	}
	var asTTE *TransportTimeoutError
	if !errors.As(tte, &asTTE) || asTTE.StatusCode != 504 || asTTE.Code != ErrorCodeTimeout {
		t.Fatalf("errors.As(tte, &asTTE) failed: %+v", asTTE)
	}
	var asTE2 *TransportError
	if !errors.As(tte, &asTE2) || asTE2.EdgeID != "edge-02" {
		t.Fatalf("errors.As(tte, &asTE2) failed: %+v", asTE2)
	}

	// Server-side 504 TIMEOUT matches ErrTimeout and does not match transport errors.
	srvTimeout := errorFromWire(http.StatusGatewayTimeout, []byte(`{"code":"TIMEOUT","message":"cmd exceeded 60s"}`), "")
	if !errors.Is(srvTimeout, ErrTimeout) {
		t.Fatalf("server 504 should match ErrTimeout")
	}
	if errors.Is(srvTimeout, ErrTransportTimeout) || errors.Is(srvTimeout, ErrTransport) {
		t.Fatalf("server 504 must NOT match transport errors")
	}
	var nopeTTE *TransportTimeoutError
	if errors.As(srvTimeout, &nopeTTE) {
		t.Fatalf("server 504 must NOT unwrap to *TransportTimeoutError")
	}

	// Unsafe archive error matches both ErrUnsafeArchive and ErrInvalidArgument.
	unsafeErr := newUnsafeArchiveError("path traversal")
	if !errors.Is(unsafeErr, ErrUnsafeArchive) || !errors.Is(unsafeErr, ErrInvalidArgument) {
		t.Fatalf("unsafe archive error must match ErrUnsafeArchive and ErrInvalidArgument: %v", unsafeErr)
	}
}
