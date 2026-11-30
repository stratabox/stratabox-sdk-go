package stratabox

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

func newTransportError(msg, edgeID string, cause error) *TransportError {
	return &TransportError{
		Code:       ErrorCodeInternal,
		StatusCode: http.StatusServiceUnavailable,
		Message:    msg,
		EdgeID:     edgeID,
		Err:        cause,
	}
}

func newTransportTimeoutError(msg, edgeID string, cause error) *TransportTimeoutError {
	return &TransportTimeoutError{
		TransportError: TransportError{
			Code:       ErrorCodeTimeout,
			StatusCode: http.StatusGatewayTimeout,
			Message:    msg,
			EdgeID:     edgeID,
			Err:        cause,
		},
	}
}

func newInvalidArgumentError(msg string) *APIError {
	return &APIError{
		Code:       ErrorCodeInvalidArgument,
		StatusCode: http.StatusBadRequest,
		Message:    msg,
	}
}

func newInvalidSandboxIDError(msg string) *APIError {
	return &APIError{
		Code:       ErrorCodeInvalidArgument,
		StatusCode: http.StatusBadRequest,
		Message:    msg,
		Err:        ErrInvalidSandboxID,
	}
}

func newUnsafeArchiveError(msg string) *APIError {
	return &APIError{
		Code:       ErrorCodeInvalidArgument,
		StatusCode: http.StatusBadRequest,
		Message:    msg,
		Err:        ErrUnsafeArchive,
	}
}

type wireErrorEnvelope struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	EdgeID  string `json:"edge_id"`
	Details any    `json:"details"`
}

func normalizeErrorCode(raw string) ErrorCode {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "INVALID_ARGUMENT":
		return ErrorCodeInvalidArgument
	case "UNAUTHORIZED":
		return ErrorCodeUnauthorized
	case "FORBIDDEN":
		return ErrorCodeForbidden
	case "NOT_FOUND":
		return ErrorCodeNotFound
	case "ALREADY_EXISTS", "CONFLICT":
		return ErrorCodeAlreadyExists
	case "QUOTA_EXCEEDED":
		return ErrorCodeQuotaExceeded
	case "INTERNAL":
		return ErrorCodeInternal
	case "SANDBOX_FAILED":
		return ErrorCodeSandboxFailed
	case "RESOURCE_EXHAUSTED":
		return ErrorCodeResourceExhausted
	case "TIMEOUT":
		return ErrorCodeTimeout
	default:
		return ErrorCode(strings.ToUpper(strings.TrimSpace(raw)))
	}
}

// errorFromWire parses a non-2xx HTTP response into a typed *APIError.
func errorFromWire(statusCode int, body []byte, defaultEdgeID string) *APIError {
	trimmed := strings.TrimSpace(string(body))

	if len(body) > 0 {
		var env wireErrorEnvelope
		if err := json.Unmarshal(body, &env); err == nil && strings.TrimSpace(env.Code) != "" {
			code := normalizeErrorCode(env.Code)
			msg := env.Message
			if msg == "" {
				if trimmed != "" {
					msg = trimmed
				} else {
					msg = fmt.Sprintf("HTTP %d", statusCode)
				}
			}
			edgeID := env.EdgeID
			if edgeID == "" {
				edgeID = defaultEdgeID
			}
			return &APIError{
				Code:       code,
				StatusCode: statusCode,
				Message:    msg,
				EdgeID:     edgeID,
				Details:    env.Details,
			}
		}

		// Non-canonical JSON body (e.g. proxy or gateway returning {"message": "..."}).
		var generic map[string]any
		if err := json.Unmarshal(body, &generic); err == nil && generic != nil {
			inferred := ErrorCodeFromHTTPStatus(statusCode)
			msg := fmt.Sprintf("HTTP %d (%s)", statusCode, inferred)
			if rawMsg, ok := generic["message"]; ok && rawMsg != nil {
				if s := fmt.Sprint(rawMsg); s != "" {
					msg = s
				}
			} else if trimmed != "" {
				msg = trimmed
			}
			return &APIError{
				Code:       inferred,
				StatusCode: statusCode,
				Message:    msg,
				EdgeID:     defaultEdgeID,
				Details:    generic,
			}
		}
	}

	inferred := ErrorCodeFromHTTPStatus(statusCode)
	msg := trimmed
	if msg == "" {
		msg = fmt.Sprintf("HTTP %d (%s)", statusCode, inferred)
	}
	return &APIError{
		Code:       inferred,
		StatusCode: statusCode,
		Message:    msg,
		EdgeID:     defaultEdgeID,
	}
}
