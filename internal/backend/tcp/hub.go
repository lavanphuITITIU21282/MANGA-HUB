package tcp

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/protocol"
)

const (
	maxLineBytes   = 64 * 1024
	authDeadline   = 5 * time.Second
	idleDeadline   = 75 * time.Second
	writeDeadline  = 5 * time.Second
	sendBufferSize = 32
)

var ErrFrameTooLarge = errors.New("tcp frame exceeds maximum allowed line size")

type client struct {
	userID    int64
	username  string
	sessionID string
	conn      net.Conn
	send      chan []byte
	done      chan struct{}
	closeOnce sync.Once
}

func (c *client) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

// Hub manages authenticated long-lived TCP connections for real-time progress synchronization.
// Wire framing: NDJSON (one JSON object terminated by '\n').
type Hub struct {
	addr     string
	authMgr  *auth.Manager
	listener net.Listener

	mu       sync.RWMutex
	sessions map[int64]map[string]*client // userID -> sessionID -> client
	wg       sync.WaitGroup

	eventsPushed atomic.Int64
	slowDrops    atomic.Int64
}

// NewHub constructs a TCP Hub bound to addr.
func NewHub(addr string, authMgr *auth.Manager) *Hub {
	return &Hub{
		addr:     addr,
		authMgr:  authMgr,
		sessions: make(map[int64]map[string]*client),
	}
}

// Listen binds the TCP listener so Addr() is immediately available before Serve runs.
func (h *Hub) Listen() error {
	ln, err := net.Listen("tcp", h.addr)
	if err != nil {
		return fmt.Errorf("listen tcp %s: %w", h.addr, err)
	}
	h.mu.Lock()
	h.listener = ln
	h.mu.Unlock()
	return nil
}

// Addr returns the bound network address (useful when listening on :0 in tests).
func (h *Hub) Addr() net.Addr {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.listener == nil {
		return nil
	}
	return h.listener.Addr()
}

// Serve accepts incoming TCP connections until ctx is canceled or Close is called.
func (h *Hub) Serve(ctx context.Context) error {
	h.mu.RLock()
	ln := h.listener
	h.mu.RUnlock()
	if ln == nil {
		if err := h.Listen(); err != nil {
			return err
		}
		h.mu.RLock()
		ln = h.listener
		h.mu.RUnlock()
	}

	go func() {
		<-ctx.Done()
		_ = h.Close()
	}()

	log.Printf("[TCP] Progress Hub listening on %s", ln.Addr().String())
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			log.Printf("[TCP] accept error: %v", err)
			continue
		}

		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetKeepAlive(true)
			_ = tc.SetKeepAlivePeriod(20 * time.Second)
		}

		h.wg.Add(1)
		go func(c net.Conn) {
			defer h.wg.Done()
			h.handleConn(ctx, c)
		}(conn)
	}
}

// Close closes the TCP listener, disconnects all clients, and waits for handlers to exit.
func (h *Hub) Close() error {
	h.mu.Lock()
	ln := h.listener
	h.listener = nil
	allClients := make([]*client, 0)
	for _, userSessions := range h.sessions {
		for _, c := range userSessions {
			allClients = append(allClients, c)
		}
	}
	h.sessions = make(map[int64]map[string]*client)
	h.mu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}
	for _, c := range allClients {
		c.close()
	}
	h.wg.Wait()
	return err
}

// ActiveSessions returns the number of currently authenticated TCP sessions for userID.
func (h *Hub) ActiveSessions(userID int64) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.sessions[userID])
}

// Stats returns total active TCP sessions across all users, pushed event frames, and slow-consumer drops.
func (h *Hub) Stats() (totalSessions int, pushed int64, drops int64) {
	h.mu.RLock()
	for _, m := range h.sessions {
		totalSessions += len(m)
	}
	h.mu.RUnlock()
	return totalSessions, h.eventsPushed.Load(), h.slowDrops.Load()
}

// PublishProgress pushes a progress_updated NDJSON frame to all connected sessions of userID
// except excludeSessionID.
func (h *Hub) PublishProgress(userID int64, excludeSessionID string, evt protocol.TCPMessage) int {
	evt.Type = protocol.TCPTypeProgressUpdated
	evt.UserID = userID

	payload, err := json.Marshal(evt)
	if err != nil {
		log.Printf("[TCP] marshal progress event error: %v", err)
		return 0
	}
	payload = append(payload, '\n')

	h.mu.RLock()
	userSessions := h.sessions[userID]
	targets := make([]*client, 0, len(userSessions))
	for sid, c := range userSessions {
		if excludeSessionID != "" && sid == excludeSessionID {
			continue
		}
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	delivered := 0
	for _, c := range targets {
		select {
		case c.send <- payload:
			delivered++
			h.eventsPushed.Add(1)
		case <-c.done:
		default:
			h.slowDrops.Add(1)
			log.Printf("[TCP] dropping slow session user=%d session=%s", c.userID, c.sessionID)
			go h.unregister(c)
		}
	}
	return delivered
}

func (h *Hub) handleConn(ctx context.Context, conn net.Conn) {
	reader := bufio.NewReaderSize(conn, maxLineBytes)

	// First frame must authenticate within authDeadline.
	_ = conn.SetReadDeadline(time.Now().Add(authDeadline))
	line, err := readNDJSONLine(reader)
	if err != nil {
		_ = writeFrame(conn, protocol.TCPMessage{
			Type:    protocol.TCPTypeAuthError,
			Message: fmt.Sprintf("authentication read error: %v", err),
		})
		_ = conn.Close()
		return
	}

	var authReq protocol.TCPMessage
	if err := json.Unmarshal(line, &authReq); err != nil || authReq.Type != protocol.TCPTypeAuth {
		_ = writeFrame(conn, protocol.TCPMessage{
			Type:    protocol.TCPTypeAuthError,
			Message: "first frame must be valid auth JSON",
		})
		_ = conn.Close()
		return
	}

	claims, err := h.authMgr.VerifyToken(authReq.Token)
	if err != nil {
		_ = writeFrame(conn, protocol.TCPMessage{
			Type:    protocol.TCPTypeAuthError,
			Message: "invalid or expired JWT token",
		})
		_ = conn.Close()
		return
	}

	sid := strings.TrimSpace(authReq.SessionID)
	if sid == "" {
		sid = randomSessionID()
	}

	c := &client{
		userID:    claims.UserID,
		username:  claims.Username,
		sessionID: sid,
		conn:      conn,
		send:      make(chan []byte, sendBufferSize),
		done:      make(chan struct{}),
	}

	h.register(c)
	defer h.unregister(c)

	// Confirm authentication synchronously before launching writeLoop.
	if err := writeFrame(conn, protocol.TCPMessage{
		Type:      protocol.TCPTypeAuthOK,
		UserID:    c.userID,
		SessionID: c.sessionID,
		Message:   "authenticated",
	}); err != nil {
		return
	}

	log.Printf("[TCP] session connected user=%s(%d) session=%s remote=%s", c.username, c.userID, c.sessionID, conn.RemoteAddr())

	var writeWG sync.WaitGroup
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		h.writeLoop(c)
	}()

	// Read loop handles heartbeats and detects framing violations or disconnects.
	for {
		if ctx.Err() != nil {
			break
		}
		_ = conn.SetReadDeadline(time.Now().Add(idleDeadline))
		frame, err := readNDJSONLine(reader)
		if err != nil {
			if errors.Is(err, ErrFrameTooLarge) {
				select {
				case c.send <- mustMarshalLine(protocol.TCPMessage{Type: protocol.TCPTypeError, Message: "frame too large"}):
				default:
				}
			}
			break
		}

		var msg protocol.TCPMessage
		if err := json.Unmarshal(frame, &msg); err != nil {
			select {
			case c.send <- mustMarshalLine(protocol.TCPMessage{Type: protocol.TCPTypeError, Message: "invalid JSON frame"}):
			default:
			}
			continue
		}

		switch msg.Type {
		case protocol.TCPTypePing:
			select {
			case c.send <- mustMarshalLine(protocol.TCPMessage{Type: protocol.TCPTypePong}):
			case <-c.done:
			default:
			}
		default:
			select {
			case c.send <- mustMarshalLine(protocol.TCPMessage{Type: protocol.TCPTypeError, Message: "unsupported client message type"}):
			case <-c.done:
			default:
			}
		}
	}

	c.close()
	writeWG.Wait()
	log.Printf("[TCP] session disconnected user=%s(%d) session=%s", c.username, c.userID, c.sessionID)
}

func (h *Hub) writeLoop(c *client) {
	for {
		select {
		case <-c.done:
			return
		case payload := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeDeadline))
			if err := writeAll(c.conn, payload); err != nil {
				c.close()
				return
			}
		}
	}
}

func (h *Hub) register(c *client) {
	h.mu.Lock()
	userSessions, ok := h.sessions[c.userID]
	if !ok {
		userSessions = make(map[string]*client)
		h.sessions[c.userID] = userSessions
	}
	prev := userSessions[c.sessionID]
	userSessions[c.sessionID] = c
	h.mu.Unlock()

	if prev != nil && prev != c {
		prev.close()
	}
}

func (h *Hub) unregister(c *client) {
	h.mu.Lock()
	if userSessions, ok := h.sessions[c.userID]; ok {
		if cur, exists := userSessions[c.sessionID]; exists && cur == c {
			delete(userSessions, c.sessionID)
			if len(userSessions) == 0 {
				delete(h.sessions, c.userID)
			}
		}
	}
	h.mu.Unlock()
	c.close()
}

// readNDJSONLine reads exactly one newline-delimited frame bounded by maxLineBytes.
// Any EOF before '\n' is rejected because TCP is an unframed byte stream.
func readNDJSONLine(r *bufio.Reader) ([]byte, error) {
	slice, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, ErrFrameTooLarge
		}
		if errors.Is(err, io.EOF) && len(slice) > 0 {
			return nil, errors.New("unterminated TCP frame before EOF (missing newline)")
		}
		return nil, err
	}
	trimmed := strings.TrimSpace(string(slice))
	if trimmed == "" {
		return nil, errors.New("empty frame")
	}
	return []byte(trimmed), nil
}

func writeFrame(conn net.Conn, msg protocol.TCPMessage) error {
	_ = conn.SetWriteDeadline(time.Now().Add(writeDeadline))
	return writeAll(conn, mustMarshalLine(msg))
}

func mustMarshalLine(msg protocol.TCPMessage) []byte {
	b, _ := json.Marshal(msg)
	return append(b, '\n')
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func randomSessionID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "sess-" + hex.EncodeToString(b[:])
}
