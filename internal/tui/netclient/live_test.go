package netclient_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"mangahub/internal/protocol"
	"mangahub/internal/tui/netclient"
)

func TestLiveTUINetClients(t *testing.T) {
	if os.Getenv("MANGAHUB_LIVE") != "1" {
		t.Skip("skipping live daemon test; set MANGAHUB_LIVE=1 to run against live catalog + backend")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ts := time.Now().UnixNano()
	aliceUser := fmt.Sprintf("live_alice_%d", ts)
	bobUser := fmt.Sprintf("live_bob_%d", ts)
	if len(aliceUser) > 30 {
		aliceUser = aliceUser[:30]
	}
	if len(bobUser) > 30 {
		bobUser = bobUser[:30]
	}

	httpA := netclient.NewHTTPClient("http://127.0.0.1:8080")
	httpB := netclient.NewHTTPClient("http://127.0.0.1:8080")
	httpC := netclient.NewHTTPClient("http://127.0.0.1:8080")

	// 1. Health + Register + Login + Search + Details (HTTP -> gRPC)
	health, err := httpA.Health(ctx)
	if err != nil || health.Catalog != "up" {
		t.Fatalf("live backend health check failed: health=%+v err=%v", health, err)
	}

	authA, err := httpA.Register(ctx, aliceUser, "secret123")
	if err != nil {
		t.Fatalf("httpA.Register: %v", err)
	}
	authB, err := httpB.Login(ctx, aliceUser, "secret123")
	if err != nil {
		t.Fatalf("httpB.Login: %v", err)
	}
	authC, err := httpC.Register(ctx, bobUser, "secret123")
	if err != nil {
		t.Fatalf("httpC.Register: %v", err)
	}

	results, err := httpA.SearchManga(ctx, "Piece")
	if err != nil || len(results) == 0 {
		t.Fatalf("SearchManga 'Piece' failed: len=%d err=%v", len(results), err)
	}
	onePiece, xCache, err := httpA.GetManga(ctx, "one-piece")
	if err != nil {
		t.Fatalf("GetManga one-piece failed: %v", err)
	}
	t.Logf("Live HTTP+gRPC OK: health=%+v search=%d one-piece chapters=%d X-Cache=%q", health, len(results), onePiece.TotalChapters, xCache)

	// 2. TCP Progress Sync across two sessions of Alice (A & B) and isolation from Bob (C)
	tcpBChan := make(chan protocol.TCPMessage, 4)
	tcpCChan := make(chan protocol.TCPMessage, 4)
	tcpBReady := make(chan struct{})
	tcpCReady := make(chan struct{})
	var closeBReady, closeCReady bool

	tcpB := netclient.NewTCPClient("127.0.0.1:9090",
		func(m protocol.TCPMessage) { tcpBChan <- m },
		func(conn bool, _ string) {
			if conn && !closeBReady {
				closeBReady = true
				close(tcpBReady)
			}
		},
	)
	tcpC := netclient.NewTCPClient("127.0.0.1:9090",
		func(m protocol.TCPMessage) { tcpCChan <- m },
		func(conn bool, _ string) {
			if conn && !closeCReady {
				closeCReady = true
				close(tcpCReady)
			}
		},
	)
	defer tcpB.Stop()
	defer tcpC.Stop()

	tcpB.Start(ctx, authB.Token, httpB.SessionID())
	tcpC.Start(ctx, authC.Token, httpC.SessionID())

	select {
	case <-tcpBReady:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for TUI B TCP connection")
	}
	select {
	case <-tcpCReady:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for TUI C TCP connection")
	}

	if _, err := httpA.AddLibrary(ctx, "one-piece", protocol.StatusReading); err != nil {
		t.Fatalf("AddLibrary: %v", err)
	}
	if _, err := httpA.UpdateProgress(ctx, "one-piece", 15, protocol.StatusReading); err != nil {
		t.Fatalf("UpdateProgress: %v", err)
	}

	select {
	case evt := <-tcpBChan:
		if evt.MangaID != "one-piece" || evt.Chapter != 15 || evt.Version != 2 {
			t.Fatalf("unexpected TCP sync event on B: %+v", evt)
		}
		t.Logf("Live TCP Sync OK: B received chapter=%d version=%d", evt.Chapter, evt.Version)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for TCP progress_updated on TUI B")
	}

	select {
	case leaked := <-tcpCChan:
		t.Fatalf("Bob (TUI C) received Alice's private TCP event: %+v", leaked)
	case <-time.After(150 * time.Millisecond):
	}

	// 3. WebSocket Room Chat & Isolation (#general vs #spoilers)
	wsBMsgs := make(chan protocol.WSMessage, 8)
	wsCMsgs := make(chan protocol.WSMessage, 8)
	wsA := netclient.NewWSClient("ws://127.0.0.1:8080/ws", func(protocol.WSMessage) {}, nil)
	wsB := netclient.NewWSClient("ws://127.0.0.1:8080/ws", func(m protocol.WSMessage) { wsBMsgs <- m }, nil)
	wsC := netclient.NewWSClient("ws://127.0.0.1:8080/ws", func(m protocol.WSMessage) { wsCMsgs <- m }, nil)
	defer wsA.Close()
	defer wsB.Close()
	defer wsC.Close()

	if err := wsA.Connect(ctx, authA.Token, "general"); err != nil {
		t.Fatalf("wsA.Connect: %v", err)
	}
	if err := wsB.Connect(ctx, authB.Token, "general"); err != nil {
		t.Fatalf("wsB.Connect: %v", err)
	}
	if err := wsC.Connect(ctx, authC.Token, "spoilers"); err != nil {
		t.Fatalf("wsC.Connect: %v", err)
	}

	// Drain initial system join messages.
	<-wsBMsgs
	<-wsCMsgs

	if err := wsA.SendChat("Live TUI chat ping!"); err != nil {
		t.Fatalf("wsA.SendChat: %v", err)
	}
	select {
	case msg := <-wsBMsgs:
		if msg.Type != protocol.WSTypeChat || msg.Text != "Live TUI chat ping!" || msg.Room != "general" {
			t.Fatalf("unexpected WS message on B: %+v", msg)
		}
		t.Logf("Live WebSocket OK: B received %q in #%s", msg.Text, msg.Room)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for WS chat on B")
	}
	select {
	case leaked := <-wsCMsgs:
		t.Fatalf("Charlie in #spoilers received #general WS message: %+v", leaked)
	case <-time.After(150 * time.Millisecond):
	}

	// 4. UDP Subscribe + Admin Release -> UDP Broadcast on TUI A & B
	udpAChan := make(chan protocol.UDPMessage, 4)
	udpBChan := make(chan protocol.UDPMessage, 4)
	udpASubbed := make(chan struct{})
	udpBSubbed := make(chan struct{})
	var closeASub, closeBSub bool

	udpA := netclient.NewUDPClient("127.0.0.1:9091",
		func(m protocol.UDPMessage) { udpAChan <- m },
		func(sub bool, _, _ string) {
			if sub && !closeASub {
				closeASub = true
				close(udpASubbed)
			}
		},
	)
	udpB := netclient.NewUDPClient("127.0.0.1:9091",
		func(m protocol.UDPMessage) { udpBChan <- m },
		func(sub bool, _, _ string) {
			if sub && !closeBSub {
				closeBSub = true
				close(udpBSubbed)
			}
		},
	)
	if err := udpA.Start(ctx); err != nil {
		t.Fatalf("udpA.Start: %v", err)
	}
	defer udpA.Stop()
	if err := udpB.Start(ctx); err != nil {
		t.Fatalf("udpB.Start: %v", err)
	}
	defer udpB.Stop()

	if err := udpA.Subscribe(authA.Token); err != nil {
		t.Fatalf("udpA.Subscribe: %v", err)
	}
	if err := udpB.Subscribe(authB.Token); err != nil {
		t.Fatalf("udpB.Subscribe: %v", err)
	}
	select {
	case <-udpASubbed:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for udpA subscribe ack")
	}
	select {
	case <-udpBSubbed:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for udpB subscribe ack")
	}

	nextChap := onePiece.TotalChapters + 1
	relBody, _ := json.Marshal(protocol.ReleaseChapterRequest{TotalChapters: nextChap})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:8080/api/admin/manga/one-piece/release", bytes.NewReader(relBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Key", "dev-admin-key")
	relResp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("admin release request: %v", err)
	}
	defer relResp.Body.Close()
	if relResp.StatusCode != http.StatusOK {
		t.Fatalf("admin release expected 200, got %d", relResp.StatusCode)
	}

	for name, ch := range map[string]chan protocol.UDPMessage{"TUI A": udpAChan, "TUI B": udpBChan} {
		select {
		case evt := <-ch:
			if evt.Type != protocol.UDPTypeNewChapter || evt.Chapter != nextChap {
				t.Fatalf("%s unexpected UDP event: %+v", name, evt)
			}
			t.Logf("Live UDP Alert OK on %s: %s chapter %d", name, evt.Title, evt.Chapter)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for UDP new_chapter on %s", name)
		}
	}
}
