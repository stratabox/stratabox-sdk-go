package stratabox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

func (c *Client) doJSON(ctx context.Context, method, path string, opts requestOptions, dst any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.endpoint == "" {
		return newInvalidArgumentError("client endpoint must not be empty")
	}

	var bodyBytes []byte
	if opts.body != nil {
		var err error
		bodyBytes, err = json.Marshal(opts.body)
		if err != nil {
			return newInvalidArgumentError(fmt.Sprintf("marshal request body for %s %s: %v", method, path, err))
		}
	}

	fullURL := c.endpoint + path
	if len(opts.query) > 0 {
		fullURL += "?" + opts.query.Encode()
	}

	attemptTimeout := c.effectiveAttemptTimeout(opts.opTimeout, opts.explicitTimeout, opts.addGrace)
	canRetryTransport := isTransportRetryable(method, path, opts.idempotentBody)

	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			c.lastRetryCount.Store(int64(attempt))
			return wrapContextError(method, path, opts.defaultEdgeID, err)
		}

		reqCtx := ctx
		var cancel context.CancelFunc
		if attemptTimeout > 0 {
			reqCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
		}

		var bodyReader io.Reader
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}

		req, err := http.NewRequestWithContext(reqCtx, method, fullURL, bodyReader)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			return newInvalidArgumentError(fmt.Sprintf("build request %s %s: %v", method, fullURL, err))
		}
		req.Header.Set("Accept", "application/json")
		if bodyBytes != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			if ctx.Err() != nil {
				c.lastRetryCount.Store(int64(attempt))
				return wrapContextError(method, path, opts.defaultEdgeID, ctx.Err())
			}
			if isTimeoutError(err) {
				c.lastRetryCount.Store(int64(attempt))
				return newTransportTimeoutError(
					fmt.Sprintf("%s %s timed out: %v", method, path, err),
					opts.defaultEdgeID,
					err,
				)
			}
			if canRetryTransport && attempt < c.maxRetries {
				delay := c.computeBackoffDelay(attempt, "")
				if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
					c.lastRetryCount.Store(int64(attempt))
					return wrapContextError(method, path, opts.defaultEdgeID, sleepErr)
				}
				continue
			}
			c.lastRetryCount.Store(int64(attempt))
			return newTransportError(
				fmt.Sprintf("%s %s transport error: %v", method, path, err),
				opts.defaultEdgeID,
				err,
			)
		}

		respBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if cancel != nil {
			cancel()
		}

		if readErr != nil {
			if ctx.Err() != nil {
				c.lastRetryCount.Store(int64(attempt))
				return wrapContextError(method, path, opts.defaultEdgeID, ctx.Err())
			}
			if isTimeoutError(readErr) {
				c.lastRetryCount.Store(int64(attempt))
				return newTransportTimeoutError(
					fmt.Sprintf("%s %s timed out reading response: %v", method, path, readErr),
					opts.defaultEdgeID,
					readErr,
				)
			}
			if canRetryTransport && attempt < c.maxRetries {
				delay := c.computeBackoffDelay(attempt, "")
				if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
					c.lastRetryCount.Store(int64(attempt))
					return wrapContextError(method, path, opts.defaultEdgeID, sleepErr)
				}
				continue
			}
			c.lastRetryCount.Store(int64(attempt))
			return newTransportError(
				fmt.Sprintf("%s %s read response error: %v", method, path, readErr),
				opts.defaultEdgeID,
				readErr,
			)
		}

		if c.shouldRetryStatus(resp.StatusCode) && attempt < c.maxRetries {
			delay := c.computeBackoffDelay(attempt, resp.Header.Get("Retry-After"))
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				c.lastRetryCount.Store(int64(attempt))
				return wrapContextError(method, path, opts.defaultEdgeID, sleepErr)
			}
			continue
		}

		c.lastRetryCount.Store(int64(attempt))

		if resp.StatusCode >= 400 {
			return errorFromWire(resp.StatusCode, respBody, opts.defaultEdgeID)
		}

		if dst != nil && len(respBody) > 0 {
			if err := json.Unmarshal(respBody, dst); err != nil {
				return &APIError{
					Code:       ErrorCodeInternal,
					StatusCode: resp.StatusCode,
					Message:    fmt.Sprintf("decode response for %s %s: %v", method, path, err),
					EdgeID:     opts.defaultEdgeID,
					Err:        err,
				}
			}
		}
		meta := captureResponseTelemetry(attempt, resp.Header)
		if opts.telemetry != nil {
			*opts.telemetry = meta
		}
		applyResponseTelemetry(dst, respBody, meta)
		return nil
	}

	return &APIError{
		Code:       ErrorCodeInternal,
		StatusCode: http.StatusInternalServerError,
		Message:    fmt.Sprintf("%s %s exhausted retry loop unexpectedly", method, path),
		EdgeID:     opts.defaultEdgeID,
	}
}

func (c *Client) doStreamJSON(ctx context.Context, method, path string, opts streamRequestOptions, dst any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.endpoint == "" {
		return newInvalidArgumentError("client endpoint must not be empty")
	}

	fullURL := c.endpoint + path
	if len(opts.query) > 0 {
		fullURL += "?" + opts.query.Encode()
	}

	attemptTimeout := c.effectiveAttemptTimeout(opts.opTimeout, opts.explicitTimeout, opts.addGrace)
	maxRetries := opts.maxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			c.lastRetryCount.Store(int64(attempt))
			return wrapContextError(method, path, opts.defaultEdgeID, err)
		}

		bodyRC, contentLength, err := opts.bodyFactory()
		if err != nil {
			return err
		}

		reqCtx := ctx
		var cancel context.CancelFunc
		if attemptTimeout > 0 {
			reqCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
		}

		req, err := http.NewRequestWithContext(reqCtx, method, fullURL, bodyRC)
		if err != nil {
			if bodyRC != nil {
				_ = bodyRC.Close()
			}
			if cancel != nil {
				cancel()
			}
			return newInvalidArgumentError(fmt.Sprintf("build request %s %s: %v", method, fullURL, err))
		}
		if contentLength >= 0 {
			req.ContentLength = contentLength
		}
		req.Header.Set("Accept", "application/json")
		ct := opts.contentType
		if ct == "" {
			ct = "application/octet-stream"
		}
		req.Header.Set("Content-Type", ct)
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			if ctx.Err() != nil {
				c.lastRetryCount.Store(int64(attempt))
				return wrapContextError(method, path, opts.defaultEdgeID, ctx.Err())
			}
			if isTimeoutError(err) {
				c.lastRetryCount.Store(int64(attempt))
				return newTransportTimeoutError(
					fmt.Sprintf("%s %s timed out: %v", method, path, err),
					opts.defaultEdgeID,
					err,
				)
			}
			c.lastRetryCount.Store(int64(attempt))
			return newTransportError(
				fmt.Sprintf("%s %s transport error: %v", method, path, err),
				opts.defaultEdgeID,
				err,
			)
		}

		respBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if cancel != nil {
			cancel()
		}

		if readErr != nil {
			if ctx.Err() != nil {
				c.lastRetryCount.Store(int64(attempt))
				return wrapContextError(method, path, opts.defaultEdgeID, ctx.Err())
			}
			if isTimeoutError(readErr) {
				c.lastRetryCount.Store(int64(attempt))
				return newTransportTimeoutError(
					fmt.Sprintf("%s %s timed out reading response: %v", method, path, readErr),
					opts.defaultEdgeID,
					readErr,
				)
			}
			c.lastRetryCount.Store(int64(attempt))
			return newTransportError(
				fmt.Sprintf("%s %s read response error: %v", method, path, readErr),
				opts.defaultEdgeID,
				readErr,
			)
		}

		if c.shouldRetryStatus(resp.StatusCode) && attempt < maxRetries {
			delay := c.computeBackoffDelay(attempt, resp.Header.Get("Retry-After"))
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				c.lastRetryCount.Store(int64(attempt))
				return wrapContextError(method, path, opts.defaultEdgeID, sleepErr)
			}
			continue
		}

		c.lastRetryCount.Store(int64(attempt))

		if resp.StatusCode >= 400 {
			return errorFromWire(resp.StatusCode, respBody, opts.defaultEdgeID)
		}

		if dst != nil && len(respBody) > 0 {
			if err := json.Unmarshal(respBody, dst); err != nil {
				return &APIError{
					Code:       ErrorCodeInternal,
					StatusCode: resp.StatusCode,
					Message:    fmt.Sprintf("decode response for %s %s: %v", method, path, err),
					EdgeID:     opts.defaultEdgeID,
					Err:        err,
				}
			}
		}
		return nil
	}

	return &APIError{
		Code:       ErrorCodeInternal,
		StatusCode: http.StatusInternalServerError,
		Message:    fmt.Sprintf("%s %s exhausted retry loop unexpectedly", method, path),
		EdgeID:     opts.defaultEdgeID,
	}
}
