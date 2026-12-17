package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	catalogv1 "mangahub/gen/catalog/v1"
	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/grpcclient"
	"mangahub/internal/backend/httpapi"
	"mangahub/internal/backend/store"
	"mangahub/internal/protocol"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type slowCatalogServer struct {
	catalogv1.UnimplementedCatalogServiceServer
	delay time.Duration
}

func (s *slowCatalogServer) SearchManga(ctx context.Context, _ *catalogv1.SearchMangaRequest) (*catalogv1.SearchMangaResponse, error) {
	select {
	case <-time.After(s.delay):
		return &catalogv1.SearchMangaResponse{}, nil
	case <-ctx.Done():
		return nil, status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
}

// TestGRPCDeadlineExceededReturnsBounded503 verifies F06 client-side deadline enforcement
// when the Catalog gRPC process hangs rather than refusing connections.
func TestGRPCDeadlineExceededReturnsBounded503(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen slow catalog: %v", err)
	}
	gs := grpc.NewServer()
	catalogv1.RegisterCatalogServiceServer(gs, &slowCatalogServer{delay: 400 * time.Millisecond})
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	catClient, err := grpcclient.Dial(lis.Addr().String(), 80*time.Millisecond)
	if err != nil {
		t.Fatalf("grpcclient.Dial: %v", err)
	}
	t.Cleanup(func() { _ = catClient.Close() })

	bStore, err := store.OpenSQLite(filepath.Join(t.TempDir(), "backend.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = bStore.Close() })

	router := httpapi.NewRouter(httpapi.Dependencies{
		Store:       bStore,
		Auth:        auth.NewManager("deadline-test-secret", time.Hour),
		Catalog:     catClient,
		AdminAPIKey: "admin-key",
	})
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	start := time.Now()
	resp, _ := doReq(t, http.MethodGet, srv.URL+"/api/manga?q=Piece", "", "", "", nil)
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 on gRPC DeadlineExceeded, got %d", resp.StatusCode)
	}
	if elapsed >= 350*time.Millisecond {
		t.Fatalf("expected bounded fail-fast before server 400ms delay, took %s", elapsed)
	}
}

// TestOptimisticVersionConflictAndConcurrentMultiProtocolStress verifies monotonic version ordering,
// HTTP 409 Conflict on stale expected_version, auto +1 chapter releases, and multi-client concurrency.
func TestOptimisticVersionConflictAndConcurrentMultiProtocolStress(t *testing.T) {
	stack := startFullStack(t)

	resp, body := doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/auth/register", "", "", "", protocol.RegisterRequest{
		Username: "stress_alice",
		Password: "secret123",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register expected 201, got %d", resp.StatusCode)
	}
	var authAlice protocol.AuthResponse
	_ = json.Unmarshal(body, &authAlice)

	resp, _ = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/library", authAlice.Token, "sess-init", "", protocol.AddLibraryRequest{
		MangaID: "one-piece",
		Status:  protocol.StatusReading,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("add library expected 201, got %d", resp.StatusCode)
	}

	// 1. Optimistic version check: current version is 1.
	resp, body = doReq(t, http.MethodPut, stack.httpSrv.URL+"/api/library/one-piece/progress", authAlice.Token, "sess-1", "", protocol.UpdateProgressRequest{
		CurrentChapter:  10,
		ExpectedVersion: 1,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected_version=1 should succeed (200), got %d (%s)", resp.StatusCode, string(body))
	}

	// Stale expected_version=1 must now be rejected with HTTP 409 Conflict!
	resp, _ = doReq(t, http.MethodPut, stack.httpSrv.URL+"/api/library/one-piece/progress", authAlice.Token, "sess-2", "", protocol.UpdateProgressRequest{
		CurrentChapter:  11,
		ExpectedVersion: 1,
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("stale expected_version=1 expected 409 Conflict, got %d", resp.StatusCode)
	}

	// 2. Connect TCP listener, UDP subscriber, and two WebSocket rooms concurrently.
	_ = dialTCPAndAuth(t, stack.tcpAddr, authAlice.Token, "sess-peer")

	udpSub, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP: %v", err)
	}
	defer udpSub.Close()
	subBytes, _ := json.Marshal(protocol.UDPMessage{Type: protocol.UDPTypeSubscribe, Token: authAlice.Token})
	_, _ = udpSub.WriteToUDP(subBytes, stack.udpAddr)
	ackBuf := make([]byte, 1024)
	_ = udpSub.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, _ = udpSub.ReadFromUDP(ackBuf)

	ws1, _, err := websocket.DefaultDialer.Dial(stack.wsURL+"?token="+authAlice.Token+"&room=general", nil)
	if err != nil {
		t.Fatalf("ws1 dial: %v", err)
	}
	defer ws1.Close()
	ws2, _, err := websocket.DefaultDialer.Dial(stack.wsURL+"?token="+authAlice.Token+"&room=one-piece", nil)
	if err != nil {
		t.Fatalf("ws2 dial: %v", err)
	}
	defer ws2.Close()

	// Drain WS frames asynchronously so buffers stay clear.
	go func() {
		for {
			if _, _, err := ws1.ReadMessage(); err != nil {
				return
			}
		}
	}()
	go func() {
		for {
			if _, _, err := ws2.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// 3. Fire 10 concurrent progress updates + 3 auto (+1) chapter releases + concurrent detail reads.
	const workers = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers+10)

	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(ch int32) {
			defer wg.Done()
			r, b := doReq(t, http.MethodPut, stack.httpSrv.URL+"/api/library/one-piece/progress", authAlice.Token, "sess-writer", "", protocol.UpdateProgressRequest{
				CurrentChapter: ch,
				Status:         protocol.StatusReading,
			})
			if r.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("concurrent progress %d got HTTP %d: %s", ch, r.StatusCode, string(b))
			}
		}(int32(20 + i))
	}

	// Concurrent detail fetches exercising Redis cache-aside under contention.
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _ := doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga/one-piece", "", "", "", nil)
			if r.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("concurrent GET manga got %d", r.StatusCode)
			}
		}()
	}

	wg.Wait()

	// Auto +1 chapter release (TotalChapters: 0).
	resp, body = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/admin/manga/one-piece/release", "", "", stack.adminKey, protocol.ReleaseChapterRequest{
		TotalChapters: 0,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("auto +1 release expected 200, got %d (%s)", resp.StatusCode, string(body))
	}

	// Send chat frames on both WS rooms.
	msgBytes, _ := json.Marshal(protocol.WSMessage{Type: protocol.WSTypeChat, Text: "stress message"})
	_ = ws1.WriteMessage(websocket.TextMessage, msgBytes)
	_ = ws2.WriteMessage(websocket.TextMessage, msgBytes)

	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	// Verify final monotonic version: initial=1, +1 optimistic=2, +10 concurrent=12.
	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/library", authAlice.Token, "", "", nil)
	var lib protocol.LibraryListResponse
	_ = json.Unmarshal(body, &lib)
	if lib.Count != 1 || lib.Items[0].Version != 12 {
		t.Fatalf("expected final monotonic version=12, got %+v", lib.Items)
	}

	// Verify rich /api/health protocol telemetry counters reflect live activity.
	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/health", "", "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health expected 200, got %d", resp.StatusCode)
	}
	var h protocol.HealthResponse
	_ = json.Unmarshal(body, &h)
	if h.Catalog != "up" || h.Redis != "up" || h.TCPEventsPushed < 10 || h.UDPSubscribers < 1 || h.UDPDatagramsSent < 1 || h.WSActiveRooms < 2 {
		t.Fatalf("unexpected health telemetry counters: %+v", h)
	}
}
