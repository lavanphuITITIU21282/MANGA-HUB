package tcp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/tcp"
	"mangahub/internal/protocol"
)

func startTestTCPHub(t *testing.T) (*tcp.Hub, *auth.Manager, string) {
	t.Helper()
	authMgr := auth.NewManager("test-secret-tcp", time.Hour)
	hub := tcp.NewHub("127.0.0.1:0", authMgr)
	if err := hub.Listen(); err != nil {
		t.Fatalf("hub.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		_ = hub.Close()
	})
	go func() {
		_ = hub.Serve(ctx)
	}()
	return hub, authMgr, hub.Addr().String()
}

func dialAndAuthTCP(t *testing.T, addr, token, sessionID string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial TCP: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	authBytes, _ := json.Marshal(protocol.TCPMessage{
		Type:      protocol.TCPTypeAuth,
		Token:     token,
		SessionID: sessionID,
	})
	authBytes = append(authBytes, '\n')
	if _, err := conn.Write(authBytes); err != nil {
		t.Fatalf("write auth: %v", err)
	}

	reader := bufio.NewReader(conn)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read auth_ok: %v", err)
	}
	_ = conn.SetReadDeadline(time.Time{})

	var resp protocol.TCPMessage
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &resp); err != nil {
		t.Fatalf("unmarshal auth_ok: %v", err)
	}
	if resp.Type != protocol.TCPTypeAuthOK {
		t.Fatalf("expected auth_ok, got %+v", resp)
	}
	return conn, reader
}

func TestTCPHubSessionIsolationAndFraming(t *testing.T) {
	t.Parallel()
	hub, authMgr, addr := startTestTCPHub(t)

	tokA, err := authMgr.IssueToken(1, "alice")
	if err != nil {
		t.Fatalf("IssueToken A: %v", err)
	}
	tokC, err := authMgr.IssueToken(3, "charlie")
	if err != nil {
		t.Fatalf("IssueToken C: %v", err)
	}

	// Connect two sessions for Alice (A1, A2) and one for Charlie (C1).
	connA1, readerA1 := dialAndAuthTCP(t, addr, tokA, "sess-A1")
	_, readerA2 := dialAndAuthTCP(t, addr, tokA, "sess-A2")
	_, readerC1 := dialAndAuthTCP(t, addr, tokC, "sess-C1")

	if got := hub.ActiveSessions(1); got != 2 {
		t.Fatalf("expected 2 active sessions for user 1, got %d", got)
	}

	// Publish from A1 -> only A2 must receive it; A1 and C1 must not.
	delivered := hub.PublishProgress(1, "sess-A1", protocol.TCPMessage{
		MangaID: "one-piece",
		Chapter: 25,
		Status:  protocol.StatusReading,
		Version: 2,
	})
	if delivered != 1 {
		t.Fatalf("expected 1 delivered session, got %d", delivered)
	}

	_ = readerA2
	lineA2, err := readLineWithTimeout(readerA2, 2*time.Second)
	if err != nil {
		t.Fatalf("session A2 expected progress frame: %v", err)
	}
	var evt protocol.TCPMessage
	if err := json.Unmarshal([]byte(lineA2), &evt); err != nil {
		t.Fatalf("decode A2 frame: %v", err)
	}
	if evt.Type != protocol.TCPTypeProgressUpdated || evt.MangaID != "one-piece" || evt.Chapter != 25 || evt.Version != 2 {
		t.Fatalf("unexpected A2 event: %+v", evt)
	}

	// Verify A1 and C1 receive nothing.
	assertNoFrame(t, connA1, readerA1, 150*time.Millisecond)
	if _, err := readLineWithTimeout(readerC1, 150*time.Millisecond); err == nil {
		t.Fatalf("user C received user A's private progress event")
	}

	// Verify byte-stream framing: fragmented write + coalesced two-frame write.
	fragConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial fragConn: %v", err)
	}
	defer fragConn.Close()
	authLine, _ := json.Marshal(protocol.TCPMessage{Type: protocol.TCPTypeAuth, Token: tokA, SessionID: "sess-frag"})
	authLine = append(authLine, '\n')
	// Split auth JSON across two separate TCP writes.
	mid := len(authLine) / 2
	if _, err := fragConn.Write(authLine[:mid]); err != nil {
		t.Fatalf("write frag part1: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := fragConn.Write(authLine[mid:]); err != nil {
		t.Fatalf("write frag part2: %v", err)
	}
	fragReader := bufio.NewReader(fragConn)
	respLine, err := readLineWithTimeout(fragReader, 2*time.Second)
	if err != nil {
		t.Fatalf("fragmented auth failed: %v", err)
	}
	if !strings.Contains(respLine, protocol.TCPTypeAuthOK) {
		t.Fatalf("expected auth_ok for fragmented write, got %s", respLine)
	}

	// Coalesce two ping frames into a single TCP write; server must respond with two pongs.
	pingFrame, _ := json.Marshal(protocol.TCPMessage{Type: protocol.TCPTypePing})
	pingFrame = append(pingFrame, '\n')
	coalesced := append(append([]byte(nil), pingFrame...), pingFrame...)
	if _, err := fragConn.Write(coalesced); err != nil {
		t.Fatalf("write coalesced pings: %v", err)
	}
	for i := 0; i < 2; i++ {
		pongLine, err := readLineWithTimeout(fragReader, 2*time.Second)
		if err != nil || !strings.Contains(pongLine, protocol.TCPTypePong) {
			t.Fatalf("expected pong #%d, got %q err=%v", i+1, pongLine, err)
		}
	}
}

func TestTCPHubRejectsBadAuthAndUnterminatedFrame(t *testing.T) {
	t.Parallel()
	_, _, addr := startTestTCPHub(t)

	// Invalid JWT token -> auth_error + close.
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	badAuth, _ := json.Marshal(protocol.TCPMessage{Type: protocol.TCPTypeAuth, Token: "bad.jwt.token", SessionID: "s1"})
	_, _ = conn.Write(append(badAuth, '\n'))
	r := bufio.NewReader(conn)
	line, err := readLineWithTimeout(r, 2*time.Second)
	if err != nil || !strings.Contains(line, protocol.TCPTypeAuthError) {
		t.Fatalf("expected auth_error, got %q err=%v", line, err)
	}

	// Unterminated frame (missing '\n' before EOF) -> server rejects with auth_error.
	conn2, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	_, _ = conn2.Write([]byte(`{"type":"auth","token":"abc"`))
	if tc, ok := conn2.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
	}
	r2 := bufio.NewReader(conn2)
	line2, err := readLineWithTimeout(r2, 2*time.Second)
	if err != nil || !strings.Contains(line2, protocol.TCPTypeAuthError) {
		t.Fatalf("expected auth_error on unterminated EOF frame, got %q err=%v", line2, err)
	}
}

func TestTCPSlowConsumerEvictionDoesNotBlockHealthyPeer(t *testing.T) {
	t.Parallel()
	hub, authMgr, addr := startTestTCPHub(t)
	tok, _ := authMgr.IssueToken(7, "slow_alice")

	// Session 1: stalled reader with tiny OS receive buffer that never reads after auth.
	stalledConn, _ := dialAndAuthTCP(t, addr, tok, "sess-stalled")
	if tc, ok := stalledConn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(512)
	}

	// Session 2: healthy reader draining events continuously.
	const totalFrames = 120
	_, healthyReader := dialAndAuthTCP(t, addr, tok, "sess-healthy")
	healthyReceived := make(chan int, 1)
	go func() {
		count := 0
		for {
			line, err := healthyReader.ReadString('\n')
			if err != nil || line == "" {
				break
			}
			count++
			if count >= totalFrames {
				break
			}
		}
		healthyReceived <- count
	}()

	// Pace 120 ~8KB frames at 1ms intervals (realistic SQLite commit rate):
	// sess-healthy drains effortlessly, while sess-stalled fills its OS buffer + 32-slot channel and is evicted.
	bigStatus := strings.Repeat("reading-", 1024)
	for i := 1; i <= totalFrames; i++ {
		hub.PublishProgress(7, "sess-origin", protocol.TCPMessage{
			MangaID: "one-piece",
			Chapter: int32(i),
			Status:  bigStatus,
			Version: int64(i),
		})
		time.Sleep(time.Millisecond)
	}

	select {
	case got := <-healthyReceived:
		if got != totalFrames {
			t.Fatalf("healthy peer expected all %d frames, got %d", totalFrames, got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("healthy peer timed out receiving frames")
	}

	_, pushed, drops := hub.Stats()
	if pushed < totalFrames || drops == 0 {
		t.Fatalf("expected slow consumer drops > 0 and pushed >= %d, got pushed=%d drops=%d", totalFrames, pushed, drops)
	}
}

func readLineWithTimeout(r *bufio.Reader, d time.Duration) (string, error) {
	type res struct {
		line string
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		line, err := r.ReadString('\n')
		ch <- res{line: strings.TrimSpace(line), err: err}
	}()
	select {
	case out := <-ch:
		return out.line, out.err
	case <-time.After(d):
		return "", net.ErrClosed
	}
}

func assertNoFrame(t *testing.T, conn net.Conn, r *bufio.Reader, d time.Duration) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(d))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	line, err := r.ReadString('\n')
	if err == nil {
		t.Fatalf("expected no frame, but received %q", line)
	}
}
