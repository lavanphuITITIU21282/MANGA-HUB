package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	catalogv1 "mangahub/gen/catalog/v1"
	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/cache"
	"mangahub/internal/backend/grpcclient"
	"mangahub/internal/backend/httpapi"
	"mangahub/internal/backend/store"
	"mangahub/internal/backend/tcp"
	"mangahub/internal/backend/udp"
	"mangahub/internal/backend/ws"
	"mangahub/internal/catalog"
	"mangahub/internal/protocol"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

type testStack struct {
	catalogAddr string
	catalogDB   string
	backendDB   string
	httpSrv     *httptest.Server
	tcpAddr     string
	udpAddr     *net.UDPAddr
	wsURL       string
	redis       *miniredis.Miniredis
	adminKey    string
	jwtSecret   string

	stopCatalog    func()
	restartCatalog func()
	stopBackend    func()
	restartBackend func()
}

func startFullStack(t *testing.T) *testStack {
	t.Helper()
	gin.SetMode(gin.TestMode)
	tmpDir := t.TempDir()
	catalogDB := filepath.Join(tmpDir, "catalog.db")
	backendDB := filepath.Join(tmpDir, "backend.db")
	seedPath := filepath.Join("..", "..", "data", "catalog_seed.json")

	// Start Catalog gRPC service on a fixed ephemeral port so stop/restart uses the exact same address.
	catLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen catalog: %v", err)
	}
	catalogAddr := catLis.Addr().String()
	_ = catLis.Close()

	var (
		catStore  *catalog.SQLiteStore
		catServer *grpc.Server
	)
	startCatalog := func() {
		cs, err := catalog.OpenSQLite(catalogDB)
		if err != nil {
			t.Fatalf("OpenSQLite catalog: %v", err)
		}
		if _, err := cs.SeedIfEmpty(context.Background(), seedPath); err != nil {
			t.Fatalf("SeedIfEmpty: %v", err)
		}
		lis, err := net.Listen("tcp", catalogAddr)
		if err != nil {
			t.Fatalf("re-listen catalog %s: %v", catalogAddr, err)
		}
		gs := grpc.NewServer()
		catalogv1.RegisterCatalogServiceServer(gs, catalog.NewServer(cs))
		go func() { _ = gs.Serve(lis) }()
		catStore = cs
		catServer = gs
	}
	stopCatalog := func() {
		if catServer != nil {
			catServer.Stop()
			catServer = nil
		}
		if catStore != nil {
			_ = catStore.Close()
			catStore = nil
		}
	}

	startCatalog()
	t.Cleanup(stopCatalog)

	mr := miniredis.RunT(t)
	stack := &testStack{
		catalogAddr: catalogAddr,
		catalogDB:   catalogDB,
		backendDB:   backendDB,
		redis:       mr,
		adminKey:    "test-admin-secret",
		jwtSecret:   "test-jwt-secret-e2e",
		stopCatalog: stopCatalog,
		restartCatalog: func() {
			startCatalog()
		},
	}

	var (
		bStore    *store.SQLiteStore
		catClient *grpcclient.Client
		mCache    *cache.MangaCache
		tcpHub    *tcp.Hub
		udpSrv    *udp.Server
		wsHub     *ws.Hub
		cancelBg  context.CancelFunc
	)

	startBackend := func() {
		var err error
		bStore, err = store.OpenSQLite(backendDB)
		if err != nil {
			t.Fatalf("OpenSQLite backend: %v", err)
		}
		catClient, err = grpcclient.Dial(catalogAddr, 500*time.Millisecond)
		if err != nil {
			t.Fatalf("grpcclient.Dial: %v", err)
		}
		mCache = cache.NewMangaCache(mr.Addr(), 30*time.Second)
		authMgr := auth.NewManager(stack.jwtSecret, time.Hour)
		tcpHub = tcp.NewHub("127.0.0.1:0", authMgr)
		udpSrv = udp.NewServer("127.0.0.1:0", authMgr)
		wsHub = ws.NewHub(authMgr)

		if err := tcpHub.Listen(); err != nil {
			t.Fatalf("tcpHub.Listen: %v", err)
		}
		if err := udpSrv.Listen(); err != nil {
			t.Fatalf("udpSrv.Listen: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancelBg = cancel
		go wsHub.Run(ctx)
		go func() { _ = tcpHub.Serve(ctx) }()
		go func() { _ = udpSrv.Serve(ctx) }()

		router := httpapi.NewRouter(httpapi.Dependencies{
			Store:       bStore,
			Auth:        authMgr,
			Catalog:     catClient,
			Cache:       mCache,
			TCPHub:      tcpHub,
			UDPServer:   udpSrv,
			WSHub:       wsHub,
			AdminAPIKey: stack.adminKey,
		})
		stack.httpSrv = httptest.NewServer(router)
		stack.tcpAddr = tcpHub.Addr().String()
		stack.udpAddr = udpSrv.Addr().(*net.UDPAddr)
		stack.wsURL = "ws" + strings.TrimPrefix(stack.httpSrv.URL, "http") + "/ws"
	}
	stopBackend := func() {
		if cancelBg != nil {
			cancelBg()
		}
		if stack.httpSrv != nil {
			stack.httpSrv.Close()
		}
		if tcpHub != nil {
			_ = tcpHub.Close()
		}
		if udpSrv != nil {
			_ = udpSrv.Close()
		}
		if mCache != nil {
			_ = mCache.Close()
		}
		if catClient != nil {
			_ = catClient.Close()
		}
		if bStore != nil {
			_ = bStore.Close()
		}
	}

	startBackend()
	t.Cleanup(stopBackend)
	stack.stopBackend = stopBackend
	stack.restartBackend = startBackend
	return stack
}

func doReq(t *testing.T, method, url, token, sessionID, adminKey string, body any) (*http.Response, []byte) {
	t.Helper()
	var r bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = *bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, &r)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if sessionID != "" {
		req.Header.Set("X-Session-ID", sessionID)
	}
	if adminKey != "" {
		req.Header.Set("X-Admin-Key", adminKey)
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	buf := new(bytes.Buffer)
	_, _ = buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func TestEndToEndAllProtocolsFaultsAndPersistence(t *testing.T) {
	stack := startFullStack(t)

	// --- F01: Register, login, wrong password -> 401, duplicate -> 409 ---
	resp, body := doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/auth/register", "", "", "", protocol.RegisterRequest{
		Username: "alice",
		Password: "secret123",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register alice expected 201, got %d (%s)", resp.StatusCode, string(body))
	}
	var authAlice protocol.AuthResponse
	_ = json.Unmarshal(body, &authAlice)

	resp, _ = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/auth/register", "", "", "", protocol.RegisterRequest{
		Username: "alice",
		Password: "secret123",
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate register expected 409, got %d", resp.StatusCode)
	}

	resp, _ = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/auth/login", "", "", "", protocol.LoginRequest{
		Username: "alice",
		Password: "wrong-password",
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong password expected 401, got %d", resp.StatusCode)
	}

	// Register Bob for user-isolation tests.
	resp, body = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/auth/register", "", "", "", protocol.RegisterRequest{
		Username: "bob",
		Password: "secret123",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register bob expected 201, got %d", resp.StatusCode)
	}
	var authBob protocol.AuthResponse
	_ = json.Unmarshal(body, &authBob)

	// Unauthorized access to library -> 401.
	resp, _ = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/library", "", "", "", nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated library GET expected 401, got %d", resp.StatusCode)
	}

	// --- F02 + F07: Search & Cache-aside MISS -> HIT ---
	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga?q=Piece", "", "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("search manga expected 200, got %d (%s)", resp.StatusCode, string(body))
	}

	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga/one-piece", "", "", "", nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Cache") != "MISS" {
		t.Fatalf("expected 200 X-Cache:MISS, got %d X-Cache=%q", resp.StatusCode, resp.Header.Get("X-Cache"))
	}
	var onePiece protocol.MangaDTO
	_ = json.Unmarshal(body, &onePiece)

	resp, _ = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga/one-piece", "", "", "", nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("expected 200 X-Cache:HIT, got %d X-Cache=%q", resp.StatusCode, resp.Header.Get("X-Cache"))
	}

	// Unknown manga -> 404.
	resp, _ = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga/unknown-id-999", "", "", "", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown manga expected 404, got %d", resp.StatusCode)
	}

	// --- F03: Personal Library + Two-Session TCP Progress Sync + Cross-User Isolation ---
	resp, _ = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/library", authAlice.Token, "sess-A1", "", protocol.AddLibraryRequest{
		MangaID: "one-piece",
		Status:  protocol.StatusReading,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("add to library expected 201, got %d", resp.StatusCode)
	}

	// Connect Alice TCP session A1 and A2, and Bob TCP session B1.
	tcpA2 := dialTCPAndAuth(t, stack.tcpAddr, authAlice.Token, "sess-A2")
	tcpB1 := dialTCPAndAuth(t, stack.tcpAddr, authBob.Token, "sess-B1")

	// Invalid chapter > total_chapters -> 400.
	resp, _ = doReq(t, http.MethodPut, stack.httpSrv.URL+"/api/library/one-piece/progress", authAlice.Token, "sess-A1", "", protocol.UpdateProgressRequest{
		CurrentChapter: onePiece.TotalChapters + 50,
	})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("chapter above total_chapters expected 400, got %d", resp.StatusCode)
	}

	// Valid chapter update from A1 -> A2 receives TCP event; B1 does not; Bob cannot read/edit Alice's library.
	resp, body = doReq(t, http.MethodPut, stack.httpSrv.URL+"/api/library/one-piece/progress", authAlice.Token, "sess-A1", "", protocol.UpdateProgressRequest{
		CurrentChapter: 42,
		Status:         protocol.StatusReading,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("update progress expected 200, got %d (%s)", resp.StatusCode, string(body))
	}

	_ = tcpA2.SetReadDeadline(time.Now().Add(2 * time.Second))
	lineA2, err := bufio.NewReader(tcpA2).ReadString('\n')
	if err != nil {
		t.Fatalf("TCP session A2 did not receive progress update: %v", err)
	}
	var tcpEvt protocol.TCPMessage
	_ = json.Unmarshal([]byte(strings.TrimSpace(lineA2)), &tcpEvt)
	if tcpEvt.Type != protocol.TCPTypeProgressUpdated || tcpEvt.Chapter != 42 || tcpEvt.Version != 2 {
		t.Fatalf("unexpected TCP event: %+v", tcpEvt)
	}

	_ = tcpB1.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
	if lineB1, err := bufio.NewReader(tcpB1).ReadString('\n'); err == nil {
		t.Fatalf("Bob received Alice's private TCP progress event: %s", lineB1)
	}

	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/library", authBob.Token, "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Bob library GET expected 200, got %d", resp.StatusCode)
	}
	var bobLib protocol.LibraryListResponse
	_ = json.Unmarshal(body, &bobLib)
	if bobLib.Count != 0 {
		t.Fatalf("Bob must have empty library, got %d items", bobLib.Count)
	}

	// --- F04 + F07: Admin release -> gRPC UpdateChapters -> Redis invalidation -> UDP broadcast ---
	udpSub, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP: %v", err)
	}
	defer udpSub.Close()
	subMsg, _ := json.Marshal(protocol.UDPMessage{Type: protocol.UDPTypeSubscribe, Token: authAlice.Token})
	_, _ = udpSub.WriteToUDP(subMsg, stack.udpAddr)
	buf := make([]byte, 2048)
	_ = udpSub.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := udpSub.ReadFromUDP(buf); err != nil {
		t.Fatalf("UDP subscribe ack failed: %v", err)
	}

	// Wrong admin key -> 403.
	resp, _ = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/admin/manga/one-piece/release", "", "", "wrong-key", protocol.ReleaseChapterRequest{
		TotalChapters: onePiece.TotalChapters + 1,
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("wrong admin key expected 403, got %d", resp.StatusCode)
	}

	// Valid release -> 200, cache invalidated, UDP datagram delivered.
	resp, body = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/admin/manga/one-piece/release", "", "", stack.adminKey, protocol.ReleaseChapterRequest{
		TotalChapters: onePiece.TotalChapters + 1,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin release expected 200, got %d (%s)", resp.StatusCode, string(body))
	}

	_ = udpSub.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := udpSub.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("UDP subscriber missed new_chapter broadcast: %v", err)
	}
	var udpEvt protocol.UDPMessage
	_ = json.Unmarshal(buf[:n], &udpEvt)
	if udpEvt.Type != protocol.UDPTypeNewChapter || udpEvt.Chapter != onePiece.TotalChapters+1 {
		t.Fatalf("unexpected UDP event: %+v", udpEvt)
	}

	// Next GET /api/manga/one-piece must be MISS with updated chapter count!
	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga/one-piece", "", "", "", nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Cache") != "MISS" {
		t.Fatalf("expected X-Cache:MISS after release invalidation, got %d X-Cache=%q", resp.StatusCode, resp.Header.Get("X-Cache"))
	}
	var refreshed protocol.MangaDTO
	_ = json.Unmarshal(body, &refreshed)
	if refreshed.TotalChapters != onePiece.TotalChapters+1 {
		t.Fatalf("expected updated chapters=%d, got %d", onePiece.TotalChapters+1, refreshed.TotalChapters)
	}

	// --- F05: WebSocket live discussion roundtrip ---
	wsConn, _, err := websocket.DefaultDialer.Dial(stack.wsURL+"?token="+authAlice.Token+"&room=general", nil)
	if err != nil {
		t.Fatalf("WS dial: %v", err)
	}
	defer wsConn.Close()
	_, _, _ = wsConn.ReadMessage() // system join
	chatBytes, _ := json.Marshal(protocol.WSMessage{Type: protocol.WSTypeChat, Text: "Live e2e chat"})
	if err := wsConn.WriteMessage(websocket.TextMessage, chatBytes); err != nil {
		t.Fatalf("WS write: %v", err)
	}
	_, rawWS, err := wsConn.ReadMessage()
	if err != nil || !strings.Contains(string(rawWS), "Live e2e chat") {
		t.Fatalf("WS read expected chat message, got %q err=%v", string(rawWS), err)
	}

	// --- F06 Fault Injection: Stop Catalog gRPC -> bounded HTTP 503 -> Restart Catalog -> 200 ---
	stack.stopCatalog()
	start := time.Now()
	resp, _ = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga?q=Berserk", "", "", "", nil)
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("stopped catalog expected 503, got %d", resp.StatusCode)
	}
	if elapsed > 2500*time.Millisecond {
		t.Fatalf("expected bounded gRPC error within 2.5s, took %s", elapsed)
	}

	stack.restartCatalog()
	// Allow gRPC client subchannel backoff (100ms base) to reconnect to restarted CatalogService.
	recovered := false
	recoveryDeadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(recoveryDeadline) {
		resp, _ = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/manga?q=Berserk", "", "", "", nil)
		if resp.StatusCode == http.StatusOK {
			recovered = true
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("restarted catalog expected 200 within 1.5s, last status=%d", resp.StatusCode)
	}

	// --- Persistence across Backend Restart ---
	stack.stopBackend()
	stack.restartBackend()

	resp, body = doReq(t, http.MethodPost, stack.httpSrv.URL+"/api/auth/login", "", "", "", protocol.LoginRequest{
		Username: "alice",
		Password: "secret123",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("login after backend restart expected 200, got %d (%s)", resp.StatusCode, string(body))
	}
	var relogin protocol.AuthResponse
	_ = json.Unmarshal(body, &relogin)

	resp, body = doReq(t, http.MethodGet, stack.httpSrv.URL+"/api/library", relogin.Token, "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("library after backend restart expected 200, got %d", resp.StatusCode)
	}
	var aliceLib protocol.LibraryListResponse
	_ = json.Unmarshal(body, &aliceLib)
	if aliceLib.Count != 1 || aliceLib.Items[0].CurrentChapter != 42 || aliceLib.Items[0].Version != 2 {
		t.Fatalf("expected persisted chapter=42 v2 after restart, got %+v", aliceLib.Items)
	}
}

func dialTCPAndAuth(t *testing.T, addr, token, sessionID string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial TCP: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	frame, _ := json.Marshal(protocol.TCPMessage{Type: protocol.TCPTypeAuth, Token: token, SessionID: sessionID})
	_, _ = conn.Write(append(frame, '\n'))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || !strings.Contains(line, protocol.TCPTypeAuthOK) {
		t.Fatalf("TCP auth failed: %q err=%v", line, err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return conn
}
