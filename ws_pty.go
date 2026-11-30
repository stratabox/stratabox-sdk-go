package stratabox

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	wsGUID              = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	wsMaxHandshakeBytes = 64 * 1024

	wsOpContinuation byte = 0x0
	wsOpText         byte = 0x1
	wsOpBinary       byte = 0x2
	wsOpClose        byte = 0x8
	wsOpPing         byte = 0x9
	wsOpPong         byte = 0xA
)

type wsEndpointParts struct {
	host       string
	port       string
	hostHeader string
	basePath   string
	useTLS     bool
}

func parseWSEndpoint(rawEndpoint string) (wsEndpointParts, error) {
	trimmed := strings.TrimSpace(rawEndpoint)
	if trimmed == "" {
		return wsEndpointParts{}, newInvalidArgumentError("client endpoint must not be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return wsEndpointParts{}, newInvalidArgumentError(fmt.Sprintf("invalid endpoint %q: %v", rawEndpoint, err))
	}

	scheme := strings.ToLower(u.Scheme)
	var useTLS bool
	var defaultPort string
	switch scheme {
	case "http", "ws":
		useTLS = false
		defaultPort = "80"
	case "https", "wss":
		useTLS = true
		defaultPort = "443"
	default:
		return wsEndpointParts{}, newInvalidArgumentError(fmt.Sprintf("unsupported endpoint scheme %q", u.Scheme))
	}

	host := u.Hostname()
	if host == "" {
		return wsEndpointParts{}, newInvalidArgumentError(fmt.Sprintf("endpoint missing hostname: %q", rawEndpoint))
	}
	port := u.Port()
	if port == "" {
		port = defaultPort
	} else {
		pNum, pErr := strconv.Atoi(port)
		if pErr != nil || pNum < 1 || pNum > 65535 {
			return wsEndpointParts{}, newInvalidArgumentError(fmt.Sprintf("invalid port in endpoint %q", rawEndpoint))
		}
	}

	hostHdrBase := host
	if strings.Contains(host, ":") {
		hostHdrBase = "[" + host + "]"
	}
	hostHeader := hostHdrBase
	if port != defaultPort {
		hostHeader = net.JoinHostPort(host, port)
	}

	return wsEndpointParts{
		host:       host,
		port:       port,
		hostHeader: hostHeader,
		basePath:   strings.TrimRight(u.Path, "/"),
		useTLS:     useTLS,
	}, nil
}

func wsAcceptKey(secKey string) string {
	sum := sha1.Sum([]byte(secKey + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func (c *Client) tlsConfigForHost(host string) *tls.Config {
	var cfg *tls.Config
	if c.httpClient != nil {
		if tr, ok := c.httpClient.Transport.(*http.Transport); ok && tr != nil && tr.TLSClientConfig != nil {
			cfg = tr.TLSClientConfig.Clone()
		}
	}
	if cfg == nil {
		cfg = &tls.Config{}
	}
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	return cfg
}

func dialAndUpgradeWS(
	ctx context.Context,
	client *Client,
	wsPath string,
	query url.Values,
	connectTimeout time.Duration,
	defaultEdgeID string,
) (net.Conn, *bufio.Reader, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ep, err := parseWSEndpoint(client.endpoint)
	if err != nil {
		return nil, nil, err
	}

	dialTimeout := connectTimeout
	if dialTimeout <= 0 {
		dialTimeout = DefaultExecTimeout
	}
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	addr := net.JoinHostPort(ep.host, ep.port)
	var dialer net.Dialer
	rawConn, err := dialer.DialContext(dialCtx, "tcp", addr)
	if err != nil {
		if ctx.Err() == context.Canceled {
			return nil, nil, wrapContextError(http.MethodGet, wsPath, defaultEdgeID, ctx.Err())
		}
		if isTimeoutError(err) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) {
			return nil, nil, newTransportTimeoutError(
				fmt.Sprintf("GET %s timed out connecting to %s: %v", wsPath, addr, err),
				defaultEdgeID,
				err,
			)
		}
		return nil, nil, newTransportError(
			fmt.Sprintf("GET %s connection failed: %v", wsPath, err),
			defaultEdgeID,
			err,
		)
	}
	if tcpConn, ok := rawConn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
	}

	conn := rawConn
	if ep.useTLS {
		tlsConn := tls.Client(rawConn, client.tlsConfigForHost(ep.host))
		if err := tlsConn.HandshakeContext(dialCtx); err != nil {
			_ = rawConn.Close()
			if ctx.Err() == context.Canceled {
				return nil, nil, wrapContextError(http.MethodGet, wsPath, defaultEdgeID, ctx.Err())
			}
			if isTimeoutError(err) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) {
				return nil, nil, newTransportTimeoutError(
					fmt.Sprintf("GET %s TLS handshake timed out: %v", wsPath, err),
					defaultEdgeID,
					err,
				)
			}
			return nil, nil, newTransportError(
				fmt.Sprintf("GET %s TLS handshake failed: %v", wsPath, err),
				defaultEdgeID,
				err,
			)
		}
		conn = tlsConn
	}

	if dl, ok := dialCtx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	dialAfterDone := make(chan struct{})
	stopCancel := context.AfterFunc(dialCtx, func() {
		_ = conn.SetDeadline(time.Now())
		close(dialAfterDone)
	})
	cleanupDeadline := func() {
		if !stopCancel() {
			<-dialAfterDone
		}
		_ = conn.SetDeadline(time.Time{})
	}

	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		cleanupDeadline()
		_ = conn.Close()
		return nil, nil, newTransportError(fmt.Sprintf("generate WebSocket nonce: %v", err), defaultEdgeID, err)
	}
	secKey := base64.StdEncoding.EncodeToString(nonce[:])
	expectedAccept := wsAcceptKey(secKey)

	target := ep.basePath + wsPath
	if encoded := query.Encode(); encoded != "" {
		target += "?" + encoded
	}

	var reqBuf strings.Builder
	reqBuf.Grow(256 + len(target))
	reqBuf.WriteString("GET ")
	reqBuf.WriteString(target)
	reqBuf.WriteString(" HTTP/1.1\r\nHost: ")
	reqBuf.WriteString(ep.hostHeader)
	reqBuf.WriteString("\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ")
	reqBuf.WriteString(secKey)
	reqBuf.WriteString("\r\nSec-WebSocket-Version: 13\r\n")
	if client.token != "" {
		reqBuf.WriteString("Authorization: Bearer ")
		reqBuf.WriteString(client.token)
		reqBuf.WriteString("\r\n")
	}
	reqBuf.WriteString("\r\n")

	if _, err := io.WriteString(conn, reqBuf.String()); err != nil {
		cleanupDeadline()
		_ = conn.Close()
		if isTimeoutError(err) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) {
			return nil, nil, newTransportTimeoutError(
				fmt.Sprintf("GET %s timed out sending upgrade request: %v", wsPath, err),
				defaultEdgeID,
				err,
			)
		}
		return nil, nil, newTransportError(
			fmt.Sprintf("GET %s failed sending upgrade request: %v", wsPath, err),
			defaultEdgeID,
			err,
		)
	}

	// bufio.Reader preserves any WebSocket frames coalesced immediately after "\r\n\r\n".
	br := bufio.NewReaderSize(conn, 8192)
	var headerBytes int
	statusLine, err := br.ReadString('\n')
	if err != nil {
		cleanupDeadline()
		_ = conn.Close()
		if isTimeoutError(err) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) {
			return nil, nil, newTransportTimeoutError(
				fmt.Sprintf("GET %s timed out awaiting HTTP 101 upgrade: %v", wsPath, err),
				defaultEdgeID,
				err,
			)
		}
		return nil, nil, newTransportError(
			"connection closed before completing WebSocket upgrade",
			defaultEdgeID,
			err,
		)
	}
	headerBytes += len(statusLine)

	statusParts := strings.Fields(strings.TrimRight(statusLine, "\r\n"))
	if len(statusParts) < 2 || !strings.HasPrefix(statusParts[0], "HTTP/") {
		cleanupDeadline()
		_ = conn.Close()
		return nil, nil, newTransportError(
			fmt.Sprintf("malformed HTTP upgrade status line: %q", strings.TrimRight(statusLine, "\r\n")),
			defaultEdgeID,
			nil,
		)
	}
	statusCode, err := strconv.Atoi(statusParts[1])
	if err != nil {
		cleanupDeadline()
		_ = conn.Close()
		return nil, nil, newTransportError(
			fmt.Sprintf("invalid HTTP status in WebSocket upgrade: %q", strings.TrimRight(statusLine, "\r\n")),
			defaultEdgeID,
			err,
		)
	}

	headers := make(map[string]string, 8)
	for {
		line, readErr := br.ReadString('\n')
		if readErr != nil {
			cleanupDeadline()
			_ = conn.Close()
			if isTimeoutError(readErr) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) {
				return nil, nil, newTransportTimeoutError(
					fmt.Sprintf("GET %s timed out reading upgrade headers: %v", wsPath, readErr),
					defaultEdgeID,
					readErr,
				)
			}
			return nil, nil, newTransportError(
				fmt.Sprintf("GET %s connection closed reading upgrade headers: %v", wsPath, readErr),
				defaultEdgeID,
				readErr,
			)
		}
		headerBytes += len(line)
		if headerBytes > wsMaxHandshakeBytes {
			cleanupDeadline()
			_ = conn.Close()
			return nil, nil, newTransportError(
				"WebSocket upgrade response headers exceeded 64 KiB",
				defaultEdgeID,
				nil,
			)
		}
		trimmedLine := strings.TrimRight(line, "\r\n")
		if trimmedLine == "" {
			break
		}
		if colon := strings.IndexByte(trimmedLine, ':'); colon >= 0 {
			k := strings.ToLower(strings.TrimSpace(trimmedLine[:colon]))
			v := strings.TrimSpace(trimmedLine[colon+1:])
			headers[k] = v
		}
	}

	if statusCode != http.StatusSwitchingProtocols {
		var errBody []byte
		if clStr, ok := headers["content-length"]; ok {
			if cl, clErr := strconv.Atoi(clStr); clErr == nil && cl > 0 && cl <= 1<<20 {
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				buf := make([]byte, cl)
				n, _ := io.ReadFull(br, buf)
				errBody = buf[:n]
			}
		} else {
			_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			errBody, _ = io.ReadAll(io.LimitReader(br, 8192))
		}
		cleanupDeadline()
		_ = conn.Close()
		if statusCode >= 400 {
			return nil, nil, errorFromWire(statusCode, errBody, defaultEdgeID)
		}
		return nil, nil, newTransportError(
			fmt.Sprintf("expected HTTP 101 Switching Protocols, got %d", statusCode),
			defaultEdgeID,
			nil,
		)
	}

	if headers["sec-websocket-accept"] != expectedAccept {
		cleanupDeadline()
		_ = conn.Close()
		return nil, nil, newTransportError(
			"invalid Sec-WebSocket-Accept header in WebSocket upgrade",
			defaultEdgeID,
			nil,
		)
	}

	cleanupDeadline()
	return conn, br, nil
}
