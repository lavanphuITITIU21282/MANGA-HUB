package ws

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/protocol"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = 25 * time.Second
	maxMessageSize = 8192
	maxChatTextLen = 1000
	sendQueueSize  = 64
)

var validRoomRegex = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)

type roomSwitchReq struct {
	client  *Client
	newRoom string
}

type broadcastReq struct {
	room    string
	payload []byte
}

type roomCountReq struct {
	room  string
	reply chan int
}

type hubStats struct {
	rooms   int
	clients int
}

// Client represents a single authenticated WebSocket discussion participant.
type Client struct {
	hub      *Hub
	conn     *websocket.Conn
	userID   int64
	username string
	room     string // guarded by Hub goroutine once registered
	send     chan []byte
	done     chan struct{}
	once     sync.Once
}

func (c *Client) close() {
	c.once.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

// Hub coordinates room-scoped WebSocket registrations, broadcasts, and disconnections.
type Hub struct {
	authMgr    *auth.Manager
	upgrader   websocket.Upgrader
	rooms      map[string]map[*Client]struct{}
	register   chan *Client
	unregister chan *Client
	switchRoom chan roomSwitchReq
	broadcast  chan broadcastReq
	roomCount  chan roomCountReq
	statsReq   chan chan hubStats
	done       chan struct{}
	broadcasts atomic.Int64
}

// NewHub constructs a WebSocket Hub.
func NewHub(authMgr *auth.Manager) *Hub {
	return &Hub{
		authMgr: authMgr,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		},
		rooms:      make(map[string]map[*Client]struct{}),
		register:   make(chan *Client, 32),
		unregister: make(chan *Client, 32),
		switchRoom: make(chan roomSwitchReq, 32),
		broadcast:  make(chan broadcastReq, 128),
		roomCount:  make(chan roomCountReq, 16),
		statsReq:   make(chan chan hubStats, 16),
		done:       make(chan struct{}),
	}
}

// Run executes the single-owner Hub event loop until ctx is canceled.
func (h *Hub) Run(ctx context.Context) {
	defer close(h.done)
	for {
		select {
		case <-ctx.Done():
			for _, members := range h.rooms {
				for c := range members {
					c.close()
				}
			}
			h.rooms = make(map[string]map[*Client]struct{})
			return

		case c := <-h.register:
			h.addToRoom(c, c.room)
			log.Printf("[WS] client joined room=%s user=%s(%d)", c.room, c.username, c.userID)
			h.sendToClient(c, mustMarshalWS(protocol.WSMessage{
				Type:      protocol.WSTypeSystem,
				Room:      c.room,
				Text:      "Joined room #" + c.room,
				Timestamp: time.Now().UTC().Format(time.RFC3339),
			}))

		case c := <-h.unregister:
			if h.removeFromCurrentRoom(c) {
				log.Printf("[WS] client left room=%s user=%s(%d)", c.room, c.username, c.userID)
			}
			c.close()

		case req := <-h.switchRoom:
			if req.client.room == req.newRoom {
				continue
			}
			if !h.isRegistered(req.client) {
				continue
			}
			oldRoom := req.client.room
			h.removeFromCurrentRoom(req.client)
			req.client.room = req.newRoom
			h.addToRoom(req.client, req.newRoom)
			log.Printf("[WS] user=%s switched room %s -> %s", req.client.username, oldRoom, req.newRoom)
			h.sendToClient(req.client, mustMarshalWS(protocol.WSMessage{
				Type:      protocol.WSTypeSystem,
				Room:      req.newRoom,
				Text:      "Switched to room #" + req.newRoom,
				Timestamp: time.Now().UTC().Format(time.RFC3339),
			}))

		case req := <-h.broadcast:
			h.broadcasts.Add(1)
			members := h.rooms[req.room]
			for c := range members {
				if !h.sendToClient(c, req.payload) {
					h.removeFromCurrentRoom(c)
					c.close()
				}
			}

		case req := <-h.roomCount:
			req.reply <- len(h.rooms[req.room])

		case reply := <-h.statsReq:
			totalClients := 0
			for _, members := range h.rooms {
				totalClients += len(members)
			}
			reply <- hubStats{rooms: len(h.rooms), clients: totalClients}
		}
	}
}

// Stats returns active room count, active client count, and total chat broadcasts via the Hub actor loop.
func (h *Hub) Stats() (rooms int, clients int, broadcasts int64) {
	reply := make(chan hubStats, 1)
	select {
	case h.statsReq <- reply:
	case <-h.done:
		return 0, 0, h.broadcasts.Load()
	}
	select {
	case st := <-reply:
		return st.rooms, st.clients, h.broadcasts.Load()
	case <-h.done:
		return 0, 0, h.broadcasts.Load()
	}
}

// RoomClientCount returns the number of clients currently in room via the Hub actor loop.
func (h *Hub) RoomClientCount(room string) int {
	reply := make(chan int, 1)
	select {
	case h.roomCount <- roomCountReq{room: room, reply: reply}:
	case <-h.done:
		return 0
	}
	select {
	case n := <-reply:
		return n
	case <-h.done:
		return 0
	}
}

// ServeWS authenticates the HTTP request, upgrades to WebSocket, and starts read/write pumps.
func (h *Hub) ServeWS(c *gin.Context) {
	token := auth.ExtractBearerToken(c.GetHeader("Authorization"))
	if token == "" {
		token = strings.TrimSpace(c.Query("token"))
	}
	if token == "" {
		c.JSON(http.StatusUnauthorized, protocol.ErrorResponse{Error: "missing token for websocket upgrade"})
		return
	}

	claims, err := h.authMgr.VerifyToken(token)
	if err != nil {
		c.JSON(http.StatusUnauthorized, protocol.ErrorResponse{Error: "invalid or expired token"})
		return
	}

	room := strings.TrimSpace(c.Query("room"))
	if room == "" {
		room = "general"
	}
	if !validRoomRegex.MatchString(room) {
		c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "invalid room name"})
		return
	}

	select {
	case <-h.done:
		c.JSON(http.StatusServiceUnavailable, protocol.ErrorResponse{Error: "websocket hub shut down"})
		return
	default:
	}

	conn, err := h.upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("[WS] upgrade failed: %v", err)
		return
	}

	client := &Client{
		hub:      h,
		conn:     conn,
		userID:   claims.UserID,
		username: claims.Username,
		room:     room,
		send:     make(chan []byte, sendQueueSize),
		done:     make(chan struct{}),
	}

	select {
	case h.register <- client:
	case <-h.done:
		client.close()
		return
	}

	go client.writePump()
	go client.readPump()
}

func (c *Client) readPump() {
	defer func() {
		select {
		case c.hub.unregister <- c:
		case <-c.hub.done:
			c.close()
		}
	}()

	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	currentRoom := c.room
	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Printf("[WS] read error user=%s: %v", c.username, err)
			}
			return
		}

		var msg protocol.WSMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			c.enqueueError("invalid JSON message")
			continue
		}

		switch msg.Type {
		case protocol.WSTypeJoin:
			targetRoom := strings.TrimSpace(msg.Room)
			if !validRoomRegex.MatchString(targetRoom) {
				c.enqueueError("invalid room name (use 1-32 alphanumeric, _, -)")
				continue
			}
			currentRoom = targetRoom
			select {
			case c.hub.switchRoom <- roomSwitchReq{client: c, newRoom: targetRoom}:
			case <-c.hub.done:
				return
			}

		case protocol.WSTypeChat:
			text := strings.TrimSpace(msg.Text)
			if text == "" || len(text) > maxChatTextLen {
				c.enqueueError("chat text must be 1-1000 characters")
				continue
			}
			// Enforce room membership and verified sender server-side.
			outbound := protocol.WSMessage{
				Type:      protocol.WSTypeChat,
				Room:      currentRoom,
				Sender:    c.username,
				Text:      text,
				Timestamp: time.Now().UTC().Format(time.RFC3339),
			}
			select {
			case c.hub.broadcast <- broadcastReq{room: currentRoom, payload: mustMarshalWS(outbound)}:
			case <-c.hub.done:
				return
			}

		default:
			c.enqueueError("unsupported message type")
		}
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.close()
	}()

	for {
		select {
		case <-c.done:
			return
		case payload := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *Client) enqueueError(message string) {
	payload := mustMarshalWS(protocol.WSMessage{
		Type:      protocol.WSTypeError,
		Message:   message,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	})
	select {
	case c.send <- payload:
	case <-c.done:
	default:
	}
}

func (h *Hub) addToRoom(c *Client, room string) {
	members, ok := h.rooms[room]
	if !ok {
		members = make(map[*Client]struct{})
		h.rooms[room] = members
	}
	members[c] = struct{}{}
}

func (h *Hub) removeFromCurrentRoom(c *Client) bool {
	members, ok := h.rooms[c.room]
	if !ok {
		return false
	}
	if _, exists := members[c]; !exists {
		return false
	}
	delete(members, c)
	if len(members) == 0 {
		delete(h.rooms, c.room)
	}
	return true
}

func (h *Hub) isRegistered(c *Client) bool {
	members, ok := h.rooms[c.room]
	if !ok {
		return false
	}
	_, exists := members[c]
	return exists
}

func (h *Hub) sendToClient(c *Client, payload []byte) bool {
	select {
	case c.send <- payload:
		return true
	case <-c.done:
		return false
	default:
		return false
	}
}

func mustMarshalWS(msg protocol.WSMessage) []byte {
	b, _ := json.Marshal(msg)
	return b
}
