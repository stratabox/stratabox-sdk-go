package stratabox

import (
	"errors"
	"fmt"
	"net/http"
)

// ErrorCode represents a StrataBox API error code.
type ErrorCode string

const (
	ErrorCodeInvalidArgument   ErrorCode = "INVALID_ARGUMENT"
	ErrorCodeUnauthorized      ErrorCode = "UNAUTHORIZED"
	ErrorCodeForbidden         ErrorCode = "FORBIDDEN"
	ErrorCodeNotFound          ErrorCode = "NOT_FOUND"
	ErrorCodeAlreadyExists     ErrorCode = "ALREADY_EXISTS"
	ErrorCodeQuotaExceeded     ErrorCode = "QUOTA_EXCEEDED"
	ErrorCodeInternal          ErrorCode = "INTERNAL"
	ErrorCodeSandboxFailed     ErrorCode = "SANDBOX_FAILED"
	ErrorCodeResourceExhausted ErrorCode = "RESOURCE_EXHAUSTED"
	ErrorCodeTimeout           ErrorCode = "TIMEOUT"
)

// HTTPStatus returns the canonical HTTP status code for this ErrorCode.
func (c ErrorCode) HTTPStatus() int {
	switch c {
	case ErrorCodeInvalidArgument:
		return http.StatusBadRequest
	case ErrorCodeUnauthorized:
		return http.StatusUnauthorized
	case ErrorCodeForbidden:
		return http.StatusForbidden
	case ErrorCodeNotFound:
		return http.StatusNotFound
	case ErrorCodeAlreadyExists:
		return http.StatusConflict
	case ErrorCodeQuotaExceeded:
		return http.StatusTooManyRequests
	case ErrorCodeSandboxFailed:
		return http.StatusBadGateway
	case ErrorCodeResourceExhausted:
		return http.StatusServiceUnavailable
	case ErrorCodeTimeout:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// IsPlacementRetryable reports whether this error represents node-local admission
// rejection (503 RESOURCE_EXHAUSTED) that is retryable on another edge node.
func (c ErrorCode) IsPlacementRetryable() bool {
	return c == ErrorCodeResourceExhausted
}

// ErrorCodeFromHTTPStatus infers the canonical ErrorCode from a raw HTTP status code
// when an upstream response omits a structured JSON error envelope.
func ErrorCodeFromHTTPStatus(status int) ErrorCode {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return ErrorCodeInvalidArgument
	case http.StatusUnauthorized:
		return ErrorCodeUnauthorized
	case http.StatusForbidden:
		return ErrorCodeForbidden
	case http.StatusNotFound:
		return ErrorCodeNotFound
	case http.StatusConflict:
		return ErrorCodeAlreadyExists
	case http.StatusTooManyRequests:
		return ErrorCodeQuotaExceeded
	case http.StatusBadGateway:
		return ErrorCodeSandboxFailed
	case http.StatusServiceUnavailable:
		return ErrorCodeResourceExhausted
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return ErrorCodeTimeout
	default:
		return ErrorCodeInternal
	}
}

// Sentinel errors matching every StrataBox ErrorCode plus client-side transport
// and archive validation error classes.
//
// Use errors.Is(err, stratabox.ErrNotFound) to check server error classes,
// errors.Is(err, stratabox.ErrTransportTimeout) to check client HTTP transport
// timeouts (distinct from server-side ErrTimeout), and errors.As(err, &apiErr)
// to inspect full structured APIError details.
var (
	ErrInvalidArgument   = errors.New("stratabox: invalid argument")
	ErrUnauthorized      = errors.New("stratabox: unauthorized")
	ErrForbidden         = errors.New("stratabox: forbidden")
	ErrNotFound          = errors.New("stratabox: not found")
	ErrAlreadyExists     = errors.New("stratabox: already exists")
	ErrQuotaExceeded     = errors.New("stratabox: quota exceeded")
	ErrInternal          = errors.New("stratabox: internal error")
	ErrSandboxFailed     = errors.New("stratabox: sandbox failed")
	ErrResourceExhausted = errors.New("stratabox: resource exhausted")
	ErrTimeout           = errors.New("stratabox: timeout")
	ErrInvalidSandboxID  = errors.New("stratabox: invalid sandbox id")
	ErrTransport         = errors.New("stratabox: transport error")
	ErrTransportTimeout  = errors.New("stratabox: transport timeout")
	ErrUnsafeArchive     = errors.New("stratabox: unsafe archive")
)

func sentinelForCode(code ErrorCode) error {
	switch code {
	case ErrorCodeInvalidArgument:
		return ErrInvalidArgument
	case ErrorCodeUnauthorized:
		return ErrUnauthorized
	case ErrorCodeForbidden:
		return ErrForbidden
	case ErrorCodeNotFound:
		return ErrNotFound
	case ErrorCodeAlreadyExists:
		return ErrAlreadyExists
	case ErrorCodeQuotaExceeded:
		return ErrQuotaExceeded
	case ErrorCodeInternal:
		return ErrInternal
	case ErrorCodeSandboxFailed:
		return ErrSandboxFailed
	case ErrorCodeResourceExhausted:
		return ErrResourceExhausted
	case ErrorCodeTimeout:
		return ErrTimeout
	default:
		return nil
	}
}

// APIError is a structured error returned by StrataBox control-plane/edge APIs or
// client-side validation layers.
type APIError struct {
	Code       ErrorCode `json:"code"`
	StatusCode int       `json:"-"`
	Message    string    `json:"message"`
	EdgeID     string    `json:"edge_id,omitempty"`
	Details    any       `json:"details,omitempty"`
	Err        error     `json:"-"`
}

// Error formats the error with its code and optional edge ID.
func (e *APIError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.EdgeID != "" {
		return fmt.Sprintf("[%s @ %s] %s", e.Code, e.EdgeID, e.Message)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Is allows errors.Is(err, stratabox.ErrNotFound) and matching against sentinel errors.
func (e *APIError) Is(target error) bool {
	if e == nil {
		return false
	}
	if sentinel := sentinelForCode(e.Code); sentinel != nil && target == sentinel {
		return true
	}
	if other, ok := target.(*APIError); ok && other != nil {
		if other.Code != "" && e.Code != other.Code {
			return false
		}
		if other.StatusCode != 0 && e.StatusCode != other.StatusCode {
			return false
		}
		return true
	}
	return false
}

// Unwrap exposes an underlying wrapped error (such as ErrInvalidSandboxID or
// ErrUnsafeArchive) to errors.Is and errors.As.
func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// IsPlacementRetryable reports whether this error is a retryable node admission rejection.
func (e *APIError) IsPlacementRetryable() bool {
	return e != nil && e.Code.IsPlacementRetryable()
}

// TransportError represents a client-side HTTP transport or connection failure
// before receiving a server response.
type TransportError struct {
	Code       ErrorCode
	StatusCode int
	Message    string
	EdgeID     string
	Err        error
}

// Error formats the transport error consistently with APIError.
func (e *TransportError) Error() string {
	if e == nil {
		return "<nil>"
	}
	code := e.Code
	if code == "" {
		code = ErrorCodeInternal
	}
	if e.EdgeID != "" {
		return fmt.Sprintf("[%s @ %s] %s", code, e.EdgeID, e.Message)
	}
	return fmt.Sprintf("[%s] %s", code, e.Message)
}

// Unwrap exposes the underlying network/context error.
func (e *TransportError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrTransport and ErrInternal.
func (e *TransportError) Is(target error) bool {
	if e == nil {
		return false
	}
	return target == ErrTransport || target == ErrInternal
}

// As supports extracting *APIError metadata from a *TransportError while keeping
// errors.Is(err, ErrTimeout) distinct for TransportTimeoutError.
func (e *TransportError) As(target any) bool {
	if e == nil {
		return false
	}
	if dst, ok := target.(**APIError); ok {
		code := e.Code
		if code == "" {
			code = ErrorCodeInternal
		}
		*dst = &APIError{
			Code:       code,
			StatusCode: e.StatusCode,
			Message:    e.Message,
			EdgeID:     e.EdgeID,
			Err:        e.Err,
		}
		return true
	}
	return false
}

// TransportTimeoutError represents a client-side HTTP transport timeout
// (connect, TLS handshake, request write, response read, or context deadline)
// before receiving a server-side HTTP response.
//
// It matches ErrTransportTimeout, ErrTransport, and ErrInternal, and intentionally
// does NOT match server-side ErrTimeout so callers can distinguish client HTTP
// transport timeouts from server-side 408/504 command or operation timeouts.
type TransportTimeoutError struct {
	TransportError
}

// Error formats the transport timeout error consistently with APIError.
func (e *TransportTimeoutError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return e.TransportError.Error()
}

// Unwrap exposes the underlying timeout/context error.
func (e *TransportTimeoutError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrTransportTimeout, ErrTransport, and ErrInternal (and NOT ErrTimeout).
func (e *TransportTimeoutError) Is(target error) bool {
	if e == nil {
		return false
	}
	return target == ErrTransportTimeout || target == ErrTransport || target == ErrInternal
}

// As supports extracting *TransportError or *APIError from a *TransportTimeoutError.
func (e *TransportTimeoutError) As(target any) bool {
	if e == nil {
		return false
	}
	if dst, ok := target.(**TransportError); ok {
		*dst = &e.TransportError
		return true
	}
	return e.TransportError.As(target)
}
