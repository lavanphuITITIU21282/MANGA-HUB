package netclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"mangahub/internal/protocol"

	"github.com/gorilla/websocket"
)

// WSClient maintains a persistent WebSocket connection for room-scoped live discussion.
type WSClient struct {
	wsURL     string
	onMessage func(protocol.WSMessage)
	onStatus  func(connected bool, room, detail string)

	mu         sync.Mutex
	conn       *websocket.Conn
	send       chan []byte
	cancelConn context.CancelFunc
	cancelAuto context.CancelFunc
	connDone   chan struct{}
	room       string
	connected  bool
}

// NewWSClient constructs a WebSocket chat client.
func NewWSClient(wsURL string, onMessage func(protocol.WSMessage), onStatus func(bool, string, string)) *WSClient {
	return &WSClient{
		wsURL:     wsURL,
		onMessage: onMessage,
		onStatus:  onStatus,
		room:      "general",
	}
}

// StartAuto maintains the WebSocket connection and automatically reconnects (preserving the active room)
// if the backend restarts during a session.
func (c *WSClient) StartAuto(parentCtx context.Context, token, initialRoom string) {
	c.Stop()
	if initialRoom != "" {
		c.mu.Lock()
		c.room = initialRoom
		c.mu.Unlock()
	}
	autoCtx, cancelAuto := context.WithCancel(parentCtx)
	c.mu.Lock()
	c.cancelAuto = cancelAuto
	c.mu.Unlock()

	go func() {
		for {
			if autoCtx.Err() != nil {
				return
			}
			room := c.CurrentRoom()
			err := c.connectInternal(autoCtx, token, room)
			if err == nil {
				c.mu.Lock()
				done := c.connDone
				c.mu.Unlock()
				if done != nil {
					select {
					case <-autoCtx.Done():
						c.closeConnOnly()
						return
					case <-done:
					}
				}
			} else if c.onStatus != nil && autoCtx.Err() == nil {
				c.onStatus(false, room, "reconnecting ("+err.Error()+")")
			}

			select {
			case <-autoCtx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

// Connect dials the WebSocket endpoint once synchronously with token and initial room.
func (c *WSClient) Connect(parentCtx context.Context, token, room string) error {
	c.Stop()
	return c.connectInternal(parentCtx, token, room)
}

func (c *WSClient) connectInternal(parentCtx context.Context, token, room string) error {
	c.closeConnOnly()

	if room == "" {
		room = "general"
	}
	u, err := url.Parse(c.wsURL)
	if err != nil {
		return fmt.Errorf("parse ws url: %w", err)
	}
	q := u.Query()
	q.Set("token", token)
	q.Set("room", room)
	u.RawQuery = q.Encode()

	dialCtx, dialCancel := context.WithTimeout(parentCtx, 5*time.Second)
	defer dialCancel()
	conn, resp, err := websocket.DefaultDialer.DialContext(dialCtx, u.String(), nil)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("ws dial HTTP %d: %w", resp.StatusCode, err)
		}
		return fmt.Errorf("ws dial: %w", err)
	}

	ctx, cancel := context.WithCancel(parentCtx)
	sendCh := make(chan []byte, 64)
	doneCh := make(chan struct{})

	c.mu.Lock()
	c.conn = conn
	c.send = sendCh
	c.cancelConn = cancel
	c.connDone = doneCh
	c.room = room
	c.connected = true
	c.mu.Unlock()

	if c.onStatus != nil {
		c.onStatus(true, room, "connected")
	}

	go c.writeLoop(ctx, conn, sendCh)
	go c.readLoop(ctx, conn, doneCh)
	return nil
}

// CurrentRoom returns the active discussion room name.
func (c *WSClient) CurrentRoom() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.room
}

// IsConnected returns whether the WebSocket connection is active.
func (c *WSClient) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// SwitchRoom sends a room-change command to the WebSocket Hub.
func (c *WSClient) SwitchRoom(room string) error {
	if room == "" {
		return errors.New("room is required")
	}
	err := c.enqueue(protocol.WSMessage{
		Type: protocol.WSTypeJoin,
		Room: room,
	})
	if err == nil {
		c.mu.Lock()
		c.room = room
		c.mu.Unlock()
		if c.onStatus != nil {
			c.onStatus(true, room, "joined #"+room)
		}
	}
	return err
}

// SendChat sends a chat message in the current room.
func (c *WSClient) SendChat(text string) error {
	c.mu.Lock()
	room := c.room
	c.mu.Unlock()
	return c.enqueue(protocol.WSMessage{
		Type: protocol.WSTypeChat,
		Room: room,
		Text: text,
	})
}

// Stop terminates any auto-reconnect loop and closes the active WebSocket connection.
func (c *WSClient) Stop() {
	c.mu.Lock()
	cancelAuto := c.cancelAuto
	c.cancelAuto = nil
	c.mu.Unlock()
	if cancelAuto != nil {
		cancelAuto()
	}
	c.closeConnOnly()
}

// Close disconnects the WebSocket client and stops any auto-reconnect loop.
func (c *WSClient) Close() {
	c.Stop()
}

func (c *WSClient) closeConnOnly() {
	c.mu.Lock()
	cancel := c.cancelConn
	conn := c.conn
	done := c.connDone
	room := c.room
	wasConnected := c.connected
	c.cancelConn = nil
	c.conn = nil
	c.send = nil
	c.connDone = nil
	c.connected = false
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
	if done != nil {
		close(done)
	}
	if wasConnected && c.onStatus != nil {
		c.onStatus(false, room, "disconnected")
	}
}

func (c *WSClient) enqueue(msg protocol.WSMessage) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	c.mu.Lock()
	send := c.send
	connected := c.connected
	c.mu.Unlock()
	if !connected || send == nil {
		return errors.New("websocket not connected")
	}
	select {
	case send <- raw:
		return nil
	default:
		return errors.New("websocket send queue full")
	}
}

func (c *WSClient) readLoop(ctx context.Context, conn *websocket.Conn, _ chan struct{}) {
	defer c.closeConnOnly()
	for {
		if ctx.Err() != nil {
			return
		}
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var msg protocol.WSMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}
		if c.onMessage != nil {
			c.onMessage(msg)
		}
	}
}

func (c *WSClient) writeLoop(ctx context.Context, conn *websocket.Conn, send chan []byte) {
	defer c.closeConnOnly()
	for {
		select {
		case <-ctx.Done():
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
			return
		case payload := <-send:
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		}
	}
}
