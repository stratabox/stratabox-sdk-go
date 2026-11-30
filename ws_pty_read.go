package stratabox

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

type wsServerControlWire struct {
	Type     string `json:"type"`
	ExitCode *int   `json:"exit_code"`
	Message  string `json:"message"`
}

func encodeMaskedWSFrame(opcode byte, payload []byte) ([]byte, error) {
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return nil, err
	}

	n := len(payload)
	frame := make([]byte, 0, 14+n)
	frame = append(frame, 0x80|(opcode&0x0F))
	switch {
	case n < 126:
		frame = append(frame, 0x80|byte(n))
	case n <= 65535:
		frame = append(frame, 0x80|126, byte(n>>8), byte(n))
	default:
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		frame = append(frame, 0x80|127)
		frame = append(frame, ext[:]...)
	}
	frame = append(frame, mask[:]...)
	offset := len(frame)
	frame = frame[:offset+n]
	for i := 0; i < n; i++ {
		frame[offset+i] = payload[i] ^ mask[i&3]
	}
	return frame, nil
}

func (p *PtySession) sendPongBestEffort(payload []byte) {
	frame, err := encodeMaskedWSFrame(wsOpPong, payload)
	if err != nil {
		return
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.isClosed() || p.closeSent {
		return
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = p.conn.Write(frame)
	_ = p.conn.SetWriteDeadline(time.Time{})
}

func (p *PtySession) mapReadError(ctx context.Context, err error, atFrameBoundary bool) error {
	if p.isClosed() {
		return io.EOF
	}
	if atFrameBoundary && errors.Is(err, io.EOF) {
		return io.EOF
	}
	if ctx.Err() != nil {
		return wrapContextError("WS", p.wsPath, p.edgeID, ctx.Err())
	}
	if isTimeoutError(err) {
		return newTransportTimeoutError(fmt.Sprintf("WebSocket PTY read timed out: %v", err), p.edgeID, err)
	}
	if errors.Is(err, net.ErrClosed) {
		return io.EOF
	}
	return newTransportError(fmt.Sprintf("WebSocket PTY read error: %v", err), p.edgeID, err)
}

// NextEvent reads the next PtyEvent (PtyEventOutput, PtyEventExit, or PtyEventError)
// from the WebSocket PTY stream, returning (nil, io.EOF) once the stream closes cleanly.
//
// Server Ping frames are automatically answered with masked Pong frames, and fragmented
// continuation frames (0x0) are transparently reassembled.
func (p *PtySession) NextEvent(ctx context.Context) (PtyEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	p.readMu.Lock()
	defer p.readMu.Unlock()

	if p.done || p.isClosed() {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, wrapContextError("WS", p.wsPath, p.edgeID, err)
	}

	if dl, ok := ctx.Deadline(); ok {
		_ = p.conn.SetReadDeadline(dl)
	} else {
		_ = p.conn.SetReadDeadline(time.Time{})
	}

	var afterDone chan struct{}
	var stop func() bool
	if ctx.Done() != nil {
		afterDone = make(chan struct{})
		stop = context.AfterFunc(ctx, func() {
			_ = p.conn.SetReadDeadline(time.Now())
			close(afterDone)
		})
	}
	defer func() {
		if stop != nil && !stop() {
			<-afterDone
		}
		if ctx.Err() == nil && !p.isClosed() {
			_ = p.conn.SetReadDeadline(time.Time{})
		}
	}()

	for {
		var hdr [2]byte
		nHdr, err := io.ReadFull(p.br, hdr[:])
		if err != nil {
			p.done = true
			return nil, p.mapReadError(ctx, err, nHdr == 0)
		}

		b0, b1 := hdr[0], hdr[1]
		fin := (b0 & 0x80) != 0
		opcode := b0 & 0x0F
		masked := (b1 & 0x80) != 0
		payloadLen := uint64(b1 & 0x7F)

		switch payloadLen {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(p.br, ext[:]); err != nil {
				p.done = true
				return nil, p.mapReadError(ctx, err, false)
			}
			payloadLen = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(p.br, ext[:]); err != nil {
				p.done = true
				return nil, p.mapReadError(ctx, err, false)
			}
			payloadLen = binary.BigEndian.Uint64(ext[:])
		}

		if payloadLen > MaxRPCFrameBytes {
			p.done = true
			return nil, newTransportError(
				fmt.Sprintf("WebSocket PTY frame length %d exceeds limit %d", payloadLen, MaxRPCFrameBytes),
				p.edgeID,
				nil,
			)
		}

		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(p.br, mask[:]); err != nil {
				p.done = true
				return nil, p.mapReadError(ctx, err, false)
			}
		}

		var payload []byte
		if payloadLen > 0 {
			payload = make([]byte, int(payloadLen))
			if _, err := io.ReadFull(p.br, payload); err != nil {
				p.done = true
				return nil, p.mapReadError(ctx, err, false)
			}
			if masked {
				for i := range payload {
					payload[i] ^= mask[i&3]
				}
			}
		}

		// Handle RFC 6455 control frames (which may interleave mid-fragmentation).
		switch opcode {
		case wsOpPing:
			p.sendPongBestEffort(payload)
			continue
		case wsOpPong:
			continue
		case wsOpClose:
			p.done = true
			p.sendCloseBestEffort()
			return nil, io.EOF
		}

		var msgOpcode byte
		var msgBytes []byte

		switch opcode {
		case wsOpBinary, wsOpText:
			if p.hasFrag {
				p.done = true
				return nil, newTransportError(
					"unexpected new WebSocket data frame while fragmented message is in progress",
					p.edgeID,
					nil,
				)
			}
			if fin {
				msgOpcode = opcode
				msgBytes = payload
			} else {
				p.hasFrag = true
				p.fragOpcode = opcode
				p.fragBuf = append(p.fragBuf[:0], payload...)
				continue
			}

		case wsOpContinuation:
			if !p.hasFrag {
				p.done = true
				return nil, newTransportError(
					"unexpected WebSocket continuation frame without initial frame",
					p.edgeID,
					nil,
				)
			}
			if uint64(len(p.fragBuf))+uint64(len(payload)) > MaxRPCFrameBytes {
				p.done = true
				return nil, newTransportError(
					fmt.Sprintf("reassembled WebSocket PTY message exceeds limit %d", MaxRPCFrameBytes),
					p.edgeID,
					nil,
				)
			}
			p.fragBuf = append(p.fragBuf, payload...)
			if !fin {
				continue
			}
			msgOpcode = p.fragOpcode
			msgBytes = make([]byte, len(p.fragBuf))
			copy(msgBytes, p.fragBuf)
			p.fragBuf = p.fragBuf[:0]
			p.hasFrag = false

		default:
			continue
		}

		switch msgOpcode {
		case wsOpBinary:
			if len(msgBytes) == 0 {
				continue
			}
			return PtyEventOutput{Data: msgBytes}, nil

		case wsOpText:
			var ctrl wsServerControlWire
			if err := json.Unmarshal(msgBytes, &ctrl); err != nil {
				continue
			}
			switch ctrl.Type {
			case "exit":
				code := 0
				if ctrl.ExitCode != nil {
					code = *ctrl.ExitCode
				}
				p.stateMu.Lock()
				p.exitCode = code
				p.hasExitCode = true
				p.stateMu.Unlock()
				p.done = true
				p.sendCloseBestEffort()
				return PtyEventExit{ExitCode: code}, nil

			case "error":
				msg := ctrl.Message
				if msg == "" {
					msg = "remote PTY error"
				}
				p.done = true
				return PtyEventError{Message: msg}, nil
			}
		}
	}
}

// Wait drains remaining events until the remote PTY process exits or closes,
// returning the observed exit code (or an APIError if PtyEventError occurs).
func (p *PtySession) Wait(ctx context.Context) (int, error) {
	for {
		ev, err := p.NextEvent(ctx)
		if errors.Is(err, io.EOF) {
			if code, ok := p.ExitCode(); ok {
				return code, nil
			}
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		switch e := ev.(type) {
		case PtyEventExit:
			return e.ExitCode, nil
		case PtyEventError:
			return 0, &APIError{
				Code:       ErrorCodeSandboxFailed,
				StatusCode: http.StatusBadGateway,
				Message:    e.Message,
				EdgeID:     p.edgeID,
			}
		}
	}
}
