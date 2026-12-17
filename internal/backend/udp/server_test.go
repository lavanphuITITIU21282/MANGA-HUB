package udp_test

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/udp"
	"mangahub/internal/protocol"
)

func startTestUDPServer(t *testing.T) (*udp.Server, *auth.Manager, *net.UDPAddr) {
	t.Helper()
	authMgr := auth.NewManager("test-secret-udp", time.Hour)
	srv := udp.NewServer("127.0.0.1:0", authMgr)
	if err := srv.Listen(); err != nil {
		t.Fatalf("srv.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
	})
	go func() {
		_ = srv.Serve(ctx)
	}()

	addr, ok := srv.Addr().(*net.UDPAddr)
	if !ok {
		t.Fatalf("expected *net.UDPAddr, got %T", srv.Addr())
	}
	return srv, authMgr, addr
}

func openUDPClient(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP client: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func sendUDPAndReadAck(t *testing.T, conn *net.UDPConn, serverAddr *net.UDPAddr, msg protocol.UDPMessage) protocol.UDPMessage {
	t.Helper()
	b, _ := json.Marshal(msg)
	if _, err := conn.WriteToUDP(b, serverAddr); err != nil {
		t.Fatalf("WriteToUDP: %v", err)
	}
	buf := make([]byte, 2048)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("ReadFromUDP ack: %v", err)
	}
	var out protocol.UDPMessage
	if err := json.Unmarshal(buf[:n], &out); err != nil {
		t.Fatalf("unmarshal ack: %v", err)
	}
	return out
}

func TestUDPSubscriptionBroadcastAndDeadReceiverResilience(t *testing.T) {
	t.Parallel()
	srv, authMgr, serverAddr := startTestUDPServer(t)

	tok1, _ := authMgr.IssueToken(1, "alice")
	tok2, _ := authMgr.IssueToken(2, "bob")

	sub1 := openUDPClient(t)
	sub2 := openUDPClient(t)
	unsubClient := openUDPClient(t)
	deadClient := openUDPClient(t)

	if ack := sendUDPAndReadAck(t, sub1, serverAddr, protocol.UDPMessage{Type: protocol.UDPTypeSubscribe, Token: tok1}); ack.Type != protocol.UDPTypeSubscribed {
		t.Fatalf("sub1 expected subscribed, got %+v", ack)
	}
	if ack := sendUDPAndReadAck(t, sub2, serverAddr, protocol.UDPMessage{Type: protocol.UDPTypeSubscribe, Token: tok2}); ack.Type != protocol.UDPTypeSubscribed {
		t.Fatalf("sub2 expected subscribed, got %+v", ack)
	}
	if ack := sendUDPAndReadAck(t, deadClient, serverAddr, protocol.UDPMessage{Type: protocol.UDPTypeSubscribe, Token: tok2}); ack.Type != protocol.UDPTypeSubscribed {
		t.Fatalf("deadClient expected subscribed, got %+v", ack)
	}
	if srv.SubscriberCount() != 3 {
		t.Fatalf("expected 3 subscribers, got %d", srv.SubscriberCount())
	}

	// Close deadClient before broadcast to simulate an unavailable UDP receiver.
	_ = deadClient.Close()

	sent, failed := srv.BroadcastNewChapter(protocol.UDPMessage{
		MangaID: "one-piece",
		Title:   "One Piece",
		Chapter: 1121,
	})
	if sent+failed != 3 {
		t.Fatalf("expected 3 total UDP write attempts, got sent=%d failed=%d", sent, failed)
	}

	// Both live subscribers must receive the datagram; unsubscribed client must not.
	for idx, c := range []*net.UDPConn{sub1, sub2} {
		buf := make([]byte, 2048)
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := c.ReadFromUDP(buf)
		_ = c.SetReadDeadline(time.Time{})
		if err != nil {
			t.Fatalf("subscriber %d missed new_chapter datagram: %v", idx+1, err)
		}
		var evt protocol.UDPMessage
		if err := json.Unmarshal(buf[:n], &evt); err != nil {
			t.Fatalf("decode subscriber %d datagram: %v", idx+1, err)
		}
		if evt.Type != protocol.UDPTypeNewChapter || evt.MangaID != "one-piece" || evt.Chapter != 1121 {
			t.Fatalf("unexpected subscriber %d event: %+v", idx+1, evt)
		}
	}

	buf := make([]byte, 2048)
	_ = unsubClient.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if n, _, err := unsubClient.ReadFromUDP(buf); err == nil {
		t.Fatalf("unsubscribed client unexpectedly received %s", string(buf[:n]))
	}

	// Verify server remains alive after closed-port ICMP feedback by unsubscribing sub1.
	if ack := sendUDPAndReadAck(t, sub1, serverAddr, protocol.UDPMessage{Type: protocol.UDPTypeUnsubscribe}); ack.Type != protocol.UDPTypeUnsubscribed {
		t.Fatalf("expected unsubscribed ack after dead receiver test, got %+v", ack)
	}
}
