package ws_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/ws"
	"mangahub/internal/protocol"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func setupTestWSHub(t *testing.T) (*ws.Hub, *auth.Manager, string) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	authMgr := auth.NewManager("test-secret-ws", time.Hour)
	hub := ws.NewHub(authMgr)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.Run(ctx)

	r := gin.New()
	r.GET("/ws", hub.ServeWS)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	return hub, authMgr, wsURL
}

func dialWS(t *testing.T, baseURL, token, room string) *websocket.Conn {
	t.Helper()
	conn, resp, err := websocket.DefaultDialer.Dial(baseURL+"?token="+token+"&room="+room, nil)
	if err != nil {
		if resp != nil {
			t.Fatalf("WS dial HTTP %d: %v", resp.StatusCode, err)
		}
		t.Fatalf("WS dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	// Consume initial system join message.
	msg := readWSWithTimeout(t, conn, 2*time.Second)
	if msg.Type != protocol.WSTypeSystem {
		t.Fatalf("expected initial system message, got %+v", msg)
	}
	return conn
}

func readWSWithTimeout(t *testing.T, conn *websocket.Conn, d time.Duration) protocol.WSMessage {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(d))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	var msg protocol.WSMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatalf("unmarshal WSMessage: %v", err)
	}
	return msg
}

func TestWSHubRoomIsolationAndDisconnectCleanup(t *testing.T) {
	t.Parallel()
	hub, authMgr, wsURL := setupTestWSHub(t)

	// Unauthenticated upgrade must return HTTP 401.
	_, resp, err := websocket.DefaultDialer.Dial(wsURL+"?room=general", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated upgrade, got resp=%v err=%v", resp, err)
	}

	tokAlice, _ := authMgr.IssueToken(1, "alice")
	tokBob, _ := authMgr.IssueToken(2, "bob")
	tokCharlie, _ := authMgr.IssueToken(3, "charlie")

	alice := dialWS(t, wsURL, tokAlice, "general")
	bob := dialWS(t, wsURL, tokBob, "general")
	charlie := dialWS(t, wsURL, tokCharlie, "spoilers")

	// Start a dedicated reader on Charlie because Gorilla WebSocket permanently latches
	// any connection-level read timeout error.
	charlieMsgs := make(chan protocol.WSMessage, 16)
	go func() {
		for {
			_, raw, err := charlie.ReadMessage()
			if err != nil {
				return
			}
			var msg protocol.WSMessage
			if json.Unmarshal(raw, &msg) == nil {
				charlieMsgs <- msg
			}
		}
	}()

	// Wait briefly until Hub registers all three clients.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomClientCount("general") == 2 && hub.RoomClientCount("spoilers") == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hub.RoomClientCount("general") != 2 || hub.RoomClientCount("spoilers") != 1 {
		t.Fatalf("unexpected room counts: general=%d spoilers=%d", hub.RoomClientCount("general"), hub.RoomClientCount("spoilers"))
	}

	// Alice sends message in general (even if client lies about room field, server enforces joined room).
	payload, _ := json.Marshal(protocol.WSMessage{
		Type: protocol.WSTypeChat,
		Room: "spoilers",
		Text: "Hello general room!",
	})
	if err := alice.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("alice WriteMessage: %v", err)
	}

	msgAlice := readWSWithTimeout(t, alice, 2*time.Second)
	msgBob := readWSWithTimeout(t, bob, 2*time.Second)
	if msgAlice.Room != "general" || msgAlice.Sender != "alice" || msgAlice.Text != "Hello general room!" {
		t.Fatalf("unexpected alice msg: %+v", msgAlice)
	}
	if msgBob.Room != "general" || msgBob.Sender != "alice" || msgBob.Text != "Hello general room!" {
		t.Fatalf("unexpected bob msg: %+v", msgBob)
	}

	// Charlie in #spoilers must NOT receive #general messages.
	select {
	case unexpected := <-charlieMsgs:
		t.Fatalf("charlie in spoilers received general message: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	// Bob disconnects abruptly; Hub removes Bob cleanly and continues serving Alice.
	_ = bob.Close()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomClientCount("general") == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hub.RoomClientCount("general") != 1 {
		t.Fatalf("expected bob to be removed from general, got count=%d", hub.RoomClientCount("general"))
	}

	// Alice switches room to spoilers and chats with Charlie.
	joinPayload, _ := json.Marshal(protocol.WSMessage{Type: protocol.WSTypeJoin, Room: "spoilers"})
	if err := alice.WriteMessage(websocket.TextMessage, joinPayload); err != nil {
		t.Fatalf("alice switchRoom: %v", err)
	}
	sysSwitch := readWSWithTimeout(t, alice, 2*time.Second)
	if sysSwitch.Type != protocol.WSTypeSystem || sysSwitch.Room != "spoilers" {
		t.Fatalf("expected system switch notice, got %+v", sysSwitch)
	}

	chatPayload, _ := json.Marshal(protocol.WSMessage{Type: protocol.WSTypeChat, Text: "Now in spoilers"})
	if err := alice.WriteMessage(websocket.TextMessage, chatPayload); err != nil {
		t.Fatalf("alice chat in spoilers: %v", err)
	}
	select {
	case charlieRecv := <-charlieMsgs:
		if charlieRecv.Room != "spoilers" || charlieRecv.Text != "Now in spoilers" {
			t.Fatalf("expected charlie to receive spoilers msg, got %+v", charlieRecv)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for charlie to receive spoilers msg")
	}
}
