package stratabox

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func buildServerWSFrame(fin bool, opcode byte, payload []byte) []byte {
	b0 := opcode & 0x0F
	if fin {
		b0 |= 0x80
	}
	n := len(payload)
	out := make([]byte, 0, 10+n)
	out = append(out, b0)
	switch {
	case n < 126:
		out = append(out, byte(n))
	case n <= 65535:
		out = append(out, 126, byte(n>>8), byte(n))
	default:
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		out = append(out, 127)
		out = append(out, ext[:]...)
	}
	out = append(out, payload...)
	return out
}

func readClientMaskedFrame(r *bufio.Reader) (opcode byte, payload []byte, masked bool, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, false, err
	}
	opcode = hdr[0] & 0x0F
	masked = (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, false, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, false, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, false, err
		}
	}
	payload = make([]byte, int(length))
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, false, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i&3]
		}
	}
	return opcode, payload, masked, nil
}

func hijackWS(t *testing.T, w http.ResponseWriter, r *http.Request, coalescedAfter101 []byte) (net.Conn, *bufio.ReadWriter) {
	t.Helper()
	hj, ok := w.(http.Hijacker)
	if !ok {
		t.Fatalf("ResponseWriter does not support Hijacker")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		t.Fatalf("Hijack failed: %v", err)
	}
	accept := wsAcceptKey(r.Header.Get("Sec-WebSocket-Key"))
	respHead := fmt.Sprintf(
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
		accept,
	)
	packet := append([]byte(respHead), coalescedAfter101...)
	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("write 101 + coalesced packet: %v", err)
	}
	return conn, rw
}

func TestWebSocketPTYCoalescedFragmentedPingPongControlAndTLS(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-pty-ctr-11223344"

	type rxFrame struct {
		opcode  byte
		payload []byte
	}
	var (
		rxMu     sync.Mutex
		rxFrames []rxFrame
		pongDone = make(chan []byte, 1)
	)

	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/sandboxes/"+sbxID+"/pty" {
			if r.Header.Get("Authorization") != "Bearer pty-secret" {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"code": "UNAUTHORIZED", "message": "bad auth"})
				return
			}
			q := r.URL.Query()
			if q.Get("cmd") != "/bin/bash" || q.Get("cols") != "120" || q.Get("rows") != "40" ||
				q.Get("cwd") != "/workspace" || q.Get("pty") != "true" || q.Get("user") != "agent" {
				t.Errorf("unexpected PTY query: %s", r.URL.RawQuery)
			}

			// Coalesce first binary frame right after 101 headers in one write.
			firstFrame := buildServerWSFrame(true, wsOpBinary, []byte("COALESCED_HELLO:"))
			conn, rw := hijackWS(t, w, r, firstFrame)
			defer conn.Close()

			// Send a 3-part fragmented binary message with an interleaved Ping frame.
			frag1 := buildServerWSFrame(false, wsOpBinary, []byte("FRAG_PART_1+"))
			ping := buildServerWSFrame(true, wsOpPing, []byte("ping-777"))
			frag2 := buildServerWSFrame(false, wsOpContinuation, []byte("FRAG_PART_2+"))
			frag3 := buildServerWSFrame(true, wsOpContinuation, []byte("FRAG_PART_3"))
			_, _ = conn.Write(frag1)
			_, _ = conn.Write(ping)
			_, _ = conn.Write(frag2)
			_, _ = conn.Write(frag3)

			// Read client frames until EOF control frame arrives, then emit exit.
			for {
				op, data, masked, err := readClientMaskedFrame(rw.Reader)
				if err != nil {
					return
				}
				if !masked {
					t.Errorf("RFC 6455 violation: client frame opcode=%d was NOT masked", op)
				}
				if op == wsOpPong {
					select {
					case pongDone <- data:
					default:
					}
					continue
				}
				if op == wsOpClose {
					return
				}
				rxMu.Lock()
				rxFrames = append(rxFrames, rxFrame{opcode: op, payload: data})
				rxMu.Unlock()

				if op == wsOpText && strings.Contains(string(data), `"eof"`) {
					exitMsg := []byte(`{"type":"exit","exit_code":17}`)
					_, _ = conn.Write(buildServerWSFrame(true, wsOpText, exitMsg))
				}
			}
		}
		writeJSON(w, http.StatusNotFound, map[string]any{"code": "NOT_FOUND", "message": "unknown sandbox"})
	}))
	defer tlsSrv.Close()

	// Use wss:// endpoint over TLS server.
	wssURL := "wss://" + strings.TrimPrefix(tlsSrv.URL, "https://")
	client := NewClient(wssURL, WithToken("pty-secret"), WithHTTPClient(tlsSrv.Client()))
	sbx, err := newSandbox(client, sampleSandboxInfo(sbxID, BackendContainer, SandboxStatePaused))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pty, err := sbx.ConnectPTY(
		ctx,
		WithPtyCmd("/bin/bash"),
		WithPtySize(120, 40),
		WithPtyCwd("/workspace"),
		WithPtyUser("agent"),
		WithPtyEnabled(true),
	)
	if err != nil {
		t.Fatalf("ConnectPTY over wss:// failed: %v", err)
	}
	defer pty.Close()

	if sbx.State() != SandboxStateRunning {
		t.Fatalf("ConnectPTY should transition PAUSED -> RUNNING, got %s", sbx.State())
	}

	// 1st event: coalesced binary output frame.
	ev1, err := pty.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent #1 failed: %v", err)
	}
	out1, ok := ev1.(PtyEventOutput)
	if !ok || string(out1.Data) != "COALESCED_HELLO:" {
		t.Fatalf("unexpected event #1: %#v", ev1)
	}

	// 2nd event: reassembled 3-part fragmented output (while interleaved Ping auto-replied Pong).
	ev2, err := pty.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent #2 failed: %v", err)
	}
	out2, ok := ev2.(PtyEventOutput)
	if !ok || string(out2.Data) != "FRAG_PART_1+FRAG_PART_2+FRAG_PART_3" {
		t.Fatalf("unexpected event #2: %#v", ev2)
	}

	select {
	case pongPayload := <-pongDone:
		if string(pongPayload) != "ping-777" {
			t.Fatalf("Pong payload = %q, want 'ping-777'", pongPayload)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for automatic masked Pong frame")
	}

	// Send >125-byte extended-length binary stdin, resize, signal, and EOF.
	largeStdin := bytes.Repeat([]byte("X"), 300)
	if err := pty.SendStdin(ctx, largeStdin); err != nil {
		t.Fatalf("SendStdin failed: %v", err)
	}
	if err := pty.Resize(ctx, 132, 43); err != nil {
		t.Fatalf("Resize failed: %v", err)
	}
	if err := pty.SendSignal(ctx, 2); err != nil {
		t.Fatalf("SendSignal failed: %v", err)
	}
	if _, hasExit := pty.ExitCode(); hasExit {
		t.Fatalf("expected ExitCode() false before exit frame")
	}
	if err := pty.SendEOF(ctx); err != nil {
		t.Fatalf("SendEOF failed: %v", err)
	}

	// 3rd event: PtyEventExit{ExitCode: 17}, followed by (nil, io.EOF).
	ev3, err := pty.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent #3 failed: %v", err)
	}
	exitEv, ok := ev3.(PtyEventExit)
	if !ok || exitEv.ExitCode != 17 {
		t.Fatalf("unexpected event #3: %#v", ev3)
	}
	if code, has := pty.ExitCode(); !has || code != 17 {
		t.Fatalf("ExitCode() = (%d, %v), want (17, true)", code, has)
	}
	if ev4, err := pty.NextEvent(ctx); !errors.Is(err, io.EOF) || ev4 != nil {
		t.Fatalf("NextEvent after exit = (%#v, %v), want (nil, io.EOF)", ev4, err)
	}

	// Verify server received exact stdin, resize, signal, and eof frames.
	rxMu.Lock()
	gotFrames := append([]rxFrame(nil), rxFrames...)
	rxMu.Unlock()
	if len(gotFrames) != 4 {
		t.Fatalf("server received %d client frames, want 4", len(gotFrames))
	}
	if gotFrames[0].opcode != wsOpBinary || !bytes.Equal(gotFrames[0].payload, largeStdin) {
		t.Fatalf("stdin frame mismatch: op=%d len=%d", gotFrames[0].opcode, len(gotFrames[0].payload))
	}
	var resizeDoc map[string]any
	_ = json.Unmarshal(gotFrames[1].payload, &resizeDoc)
	if resizeDoc["type"] != "resize" || resizeDoc["cols"] != float64(132) || resizeDoc["rows"] != float64(43) {
		t.Fatalf("resize frame mismatch: %s", gotFrames[1].payload)
	}
	var sigDoc map[string]any
	_ = json.Unmarshal(gotFrames[2].payload, &sigDoc)
	if sigDoc["type"] != "signal" || sigDoc["signal"] != float64(2) {
		t.Fatalf("signal frame mismatch: %s", gotFrames[2].payload)
	}

	// Non-101 HTTP error during ConnectPTY maps via errorFromWire (404 -> ErrNotFound).
	if _, err := client.ConnectPTY(ctx, "stratabox-edge-pty-ctr-missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on 404 PTY upgrade, got %v", err)
	}
}

func TestWebSocketPTYConcurrentWritersAndReaderRace(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-race-ctr-55667788"
	const numChunks = 40

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, rw := hijackWS(t, w, r, nil)
		defer conn.Close()

		// Concurrent server writer sending interleaved Pings and Output chunks, then Exit.
		writerDone := make(chan struct{})
		go func() {
			defer close(writerDone)
			for i := 0; i < numChunks; i++ {
				if i%5 == 0 {
					_, _ = conn.Write(buildServerWSFrame(true, wsOpPing, []byte("hb")))
				}
				msg := fmt.Sprintf("out-%d\n", i)
				_, _ = conn.Write(buildServerWSFrame(true, wsOpBinary, []byte(msg)))
			}
		}()

		// Drain client frames until client sends EOF, then wait for server chunks & emit exit.
		for {
			op, data, masked, err := readClientMaskedFrame(rw.Reader)
			if err != nil {
				return
			}
			if !masked {
				t.Errorf("unmasked client frame op=%d", op)
			}
			if op == wsOpClose {
				return
			}
			if op == wsOpText && strings.Contains(string(data), `"eof"`) {
				<-writerDone
				_, _ = conn.Write(buildServerWSFrame(true, wsOpText, []byte(`{"type":"exit","exit_code":0}`)))
			}
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pty, err := client.ConnectPTY(ctx, sbxID)
	if err != nil {
		t.Fatalf("ConnectPTY: %v", err)
	}
	defer pty.Close()

	var writersWG sync.WaitGroup
	// Goroutine 1: rapid stdin writer.
	writersWG.Add(1)
	go func() {
		defer writersWG.Done()
		for i := 0; i < 30; i++ {
			if err := pty.SendStdin(ctx, []byte(fmt.Sprintf("in-%d\n", i))); err != nil {
				t.Errorf("concurrent SendStdin: %v", err)
				return
			}
		}
	}()

	// Goroutine 2: rapid SIGWINCH window resizer + signal sender + ExitCode poller.
	writersWG.Add(1)
	go func() {
		defer writersWG.Done()
		for i := 0; i < 30; i++ {
			if err := pty.Resize(ctx, 80+(i%40), 24+(i%20)); err != nil {
				t.Errorf("concurrent Resize: %v", err)
				return
			}
			if i%10 == 0 {
				if err := pty.SendSignal(ctx, 28); err != nil {
					t.Errorf("concurrent SendSignal: %v", err)
					return
				}
			}
			_, _ = pty.ExitCode()
		}
	}()

	// Signal EOF only after all concurrent stdin/resize writers finish.
	go func() {
		writersWG.Wait()
		_ = pty.SendEOF(ctx)
	}()

	var outputCount int
	var gotExit bool
	for {
		ev, err := pty.NextEvent(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("NextEvent under -race failed: %v", err)
		}
		switch e := ev.(type) {
		case PtyEventOutput:
			if len(e.Data) > 0 {
				outputCount++
			}
		case PtyEventExit:
			gotExit = true
			if e.ExitCode != 0 {
				t.Fatalf("unexpected ExitCode %d", e.ExitCode)
			}
		}
	}
	writersWG.Wait()

	if !gotExit || outputCount == 0 {
		t.Fatalf("expected exit event and output chunks, gotExit=%v outputCount=%d", gotExit, outputCount)
	}
}

func TestWebSocketPTYErrorEventAndControlPassthroughStreams(t *testing.T) {
	t.Parallel()

	const sbxID = "stratabox-edge-err-ctr-12344321"
	store := map[string][]byte{}
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+sbxID+"/pty":
			errFrame := buildServerWSFrame(true, wsOpText, []byte(`{"type":"error","message":"pty spawn failed: no shell"}`))
			conn, _ := hijackWS(t, w, r, errFrame)
			_ = conn.Close()

		case r.Method == http.MethodPut && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/raw":
			raw, _ := io.ReadAll(r.Body)
			p := r.URL.Query().Get("path")
			mu.Lock()
			store[p] = raw
			mu.Unlock()
			writeJSON(w, http.StatusOK, FileWriteResponse{Path: p, BytesWritten: uint64(len(raw))})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/raw":
			p := r.URL.Query().Get("path")
			mu.Lock()
			raw := store[p]
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)

		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/"+sbxID+"/files/tar_stream":
			w.Header().Set("Content-Type", "application/gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("TAR_PASSTHROUGH_BYTES"))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL)
	ctx := context.Background()
	sbx, err := newSandbox(client, sampleSandboxInfo(sbxID, BackendContainer, SandboxStateRunning))
	if err != nil {
		t.Fatal(err)
	}

	// Verify PtyEventError delivery via NextEvent and ErrSandboxFailed via Wait.
	pty1, err := sbx.ConnectPTY(ctx)
	if err != nil {
		t.Fatalf("ConnectPTY #1: %v", err)
	}
	ev, err := pty1.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent error frame: %v", err)
	}
	errEv, ok := ev.(PtyEventError)
	if !ok || !strings.Contains(errEv.Message, "pty spawn failed") {
		t.Fatalf("expected PtyEventError, got %#v", ev)
	}
	_ = pty1.Close()

	pty2, err := sbx.ConnectPTY(ctx)
	if err != nil {
		t.Fatalf("ConnectPTY #2: %v", err)
	}
	if _, waitErr := pty2.Wait(ctx); !errors.Is(waitErr, ErrSandboxFailed) {
		t.Fatalf("expected Wait() to return ErrSandboxFailed, got %v", waitErr)
	}
	_ = pty2.Close()

	// Verify Control-plane passthrough (opts == nil / DirectEdge == false).
	want := []byte("control-passthrough-binary-payload\x00\xff")
	if wr, err := sbx.UploadFileStream(ctx, "/tmp/raw.bin", bytes.NewReader(want), nil); err != nil || wr.BytesWritten != uint64(len(want)) {
		t.Fatalf("UploadFileStream passthrough failed: %+v, %v", wr, err)
	}
	dl, err := sbx.DownloadFileStream(ctx, "/tmp/raw.bin", nil)
	if err != nil {
		t.Fatalf("DownloadFileStream passthrough failed: %v", err)
	}
	got, err := dl.ReadAll()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("DownloadFileStream passthrough mismatch: %q vs %q, err=%v", got, want, err)
	}
	tarDL, err := sbx.DownloadTarStream(ctx, "/tmp", nil)
	if err != nil {
		t.Fatalf("DownloadTarStream passthrough failed: %v", err)
	}
	gotTar, err := tarDL.ReadAll()
	if err != nil || string(gotTar) != "TAR_PASSTHROUGH_BYTES" {
		t.Fatalf("DownloadTarStream passthrough mismatch: %q, err=%v", gotTar, err)
	}
}
