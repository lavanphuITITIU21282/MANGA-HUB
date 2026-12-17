package udp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/protocol"
)

const (
	maxDatagramSize = 2048
	maxPayloadSize  = 1400
	defaultSubTTL   = 15 * time.Minute
)

// Subscriber represents an active UDP notification endpoint registered by a logged-in TUI.
type Subscriber struct {
	Addr         *net.UDPAddr
	UserID       int64
	Username     string
	SubscribedAt time.Time
	LastSeen     time.Time
}

// Server manages best-effort UDP new-chapter alerts for subscribed clients.
type Server struct {
	addr    string
	authMgr *auth.Manager
	subTTL  time.Duration

	mu          sync.RWMutex
	conn        *net.UDPConn
	subscribers map[string]*Subscriber

	datagramsSent atomic.Int64
	sendErrors    atomic.Int64
}

// NewServer creates a UDP notification server bound to addr.
func NewServer(addr string, authMgr *auth.Manager) *Server {
	return &Server{
		addr:        addr,
		authMgr:     authMgr,
		subTTL:      defaultSubTTL,
		subscribers: make(map[string]*Subscriber),
	}
}

// Listen binds the UDP socket so Addr() is known before Serve starts.
func (s *Server) Listen() error {
	udpAddr, err := net.ResolveUDPAddr("udp", s.addr)
	if err != nil {
		return fmt.Errorf("resolve udp addr %s: %w", s.addr, err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("listen udp %s: %w", s.addr, err)
	}
	s.mu.Lock()
	s.conn = conn
	s.mu.Unlock()
	return nil
}

// Addr returns the bound local UDP address.
func (s *Server) Addr() net.Addr {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.conn == nil {
		return nil
	}
	return s.conn.LocalAddr()
}

// Serve processes incoming subscribe/unsubscribe/heartbeat datagrams until ctx is canceled.
func (s *Server) Serve(ctx context.Context) error {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()
	if conn == nil {
		if err := s.Listen(); err != nil {
			return err
		}
		s.mu.RLock()
		conn = s.conn
		s.mu.RUnlock()
	}

	go func() {
		<-ctx.Done()
		_ = s.Close()
	}()

	go s.reapLoop(ctx)

	log.Printf("[UDP] Notification Server listening on %s", conn.LocalAddr().String())
	buf := make([]byte, maxDatagramSize)
	for {
		n, remoteAddr, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			// On Windows, ICMP Port Unreachable from a dead receiver causes WSAECONNRESET
			// on subsequent ReadFromUDP calls. Log and continue so the server never crashes.
			log.Printf("[UDP] transient read error (continuing): %v", err)
			continue
		}
		if remoteAddr == nil || n == 0 {
			continue
		}

		datagram := make([]byte, n)
		copy(datagram, buf[:n])
		s.handleDatagram(conn, remoteAddr, datagram)
	}
}

// Close closes the UDP socket.
func (s *Server) Close() error {
	s.mu.Lock()
	conn := s.conn
	s.conn = nil
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	return conn.Close()
}

// SubscriberCount returns the number of currently registered UDP endpoints.
func (s *Server) SubscriberCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.subscribers)
}

// Stats returns active UDP subscriber count, cumulative datagrams sent, and send errors.
func (s *Server) Stats() (subscribers int, sent int64, failed int64) {
	return s.SubscriberCount(), s.datagramsSent.Load(), s.sendErrors.Load()
}

// BroadcastNewChapter sends one JSON datagram per subscriber without guaranteeing delivery.
// Unavailable receivers do not abort delivery to other subscribers or crash the server.
func (s *Server) BroadcastNewChapter(evt protocol.UDPMessage) (sent int, failed int) {
	evt.Type = protocol.UDPTypeNewChapter
	if evt.ReleasedAt == "" {
		evt.ReleasedAt = time.Now().UTC().Format(time.RFC3339)
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		log.Printf("[UDP] marshal new_chapter error: %v", err)
		return 0, 0
	}
	if len(payload) > maxPayloadSize {
		log.Printf("[UDP] warning: payload size %d exceeds MTU safe target %d", len(payload), maxPayloadSize)
	}

	s.mu.RLock()
	conn := s.conn
	targets := make([]*net.UDPAddr, 0, len(s.subscribers))
	for _, sub := range s.subscribers {
		targets = append(targets, cloneUDPAddr(sub.Addr))
	}
	s.mu.RUnlock()

	if conn == nil {
		s.sendErrors.Add(int64(len(targets)))
		return 0, len(targets)
	}

	for _, addr := range targets {
		if _, err := conn.WriteToUDP(payload, addr); err != nil {
			failed++
			s.sendErrors.Add(1)
			log.Printf("[UDP] best-effort send to %s failed: %v", addr.String(), err)
			continue
		}
		sent++
		s.datagramsSent.Add(1)
	}
	return sent, failed
}

func (s *Server) handleDatagram(conn *net.UDPConn, remoteAddr *net.UDPAddr, raw []byte) {
	var msg protocol.UDPMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		s.sendAck(conn, remoteAddr, protocol.UDPMessage{
			Type:    protocol.UDPTypeError,
			Message: "invalid UDP JSON datagram",
		})
		return
	}

	key := remoteAddr.String()
	now := time.Now().UTC()

	switch msg.Type {
	case protocol.UDPTypeSubscribe:
		claims, err := s.authMgr.VerifyToken(msg.Token)
		if err != nil {
			s.sendAck(conn, remoteAddr, protocol.UDPMessage{
				Type:    protocol.UDPTypeError,
				Message: "invalid or missing JWT for UDP subscription",
			})
			return
		}
		s.mu.Lock()
		s.subscribers[key] = &Subscriber{
			Addr:         cloneUDPAddr(remoteAddr),
			UserID:       claims.UserID,
			Username:     claims.Username,
			SubscribedAt: now,
			LastSeen:     now,
		}
		s.mu.Unlock()
		log.Printf("[UDP] subscribed user=%s(%d) addr=%s", claims.Username, claims.UserID, key)
		s.sendAck(conn, remoteAddr, protocol.UDPMessage{
			Type:    protocol.UDPTypeSubscribed,
			Message: "subscribed to chapter release alerts",
		})

	case protocol.UDPTypeUnsubscribe:
		s.mu.Lock()
		_, existed := s.subscribers[key]
		delete(s.subscribers, key)
		s.mu.Unlock()
		if existed {
			log.Printf("[UDP] unsubscribed addr=%s", key)
		}
		s.sendAck(conn, remoteAddr, protocol.UDPMessage{
			Type:    protocol.UDPTypeUnsubscribed,
			Message: "unsubscribed from chapter release alerts",
		})

	case protocol.UDPTypeHeartbeat:
		s.mu.Lock()
		if sub, ok := s.subscribers[key]; ok {
			sub.LastSeen = now
		}
		s.mu.Unlock()

	default:
		s.sendAck(conn, remoteAddr, protocol.UDPMessage{
			Type:    protocol.UDPTypeError,
			Message: "unsupported UDP message type",
		})
	}
}

func (s *Server) sendAck(conn *net.UDPConn, addr *net.UDPAddr, msg protocol.UDPMessage) {
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	if _, err := conn.WriteToUDP(b, addr); err != nil {
		log.Printf("[UDP] ack to %s failed: %v", addr.String(), err)
	}
}

func (s *Server) reapLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			cutoff := now.UTC().Add(-s.subTTL)
			s.mu.Lock()
			for k, sub := range s.subscribers {
				if sub.LastSeen.Before(cutoff) {
					delete(s.subscribers, k)
				}
			}
			s.mu.Unlock()
		}
	}
}

func cloneUDPAddr(a *net.UDPAddr) *net.UDPAddr {
	ipCopy := make(net.IP, len(a.IP))
	copy(ipCopy, a.IP)
	return &net.UDPAddr{
		IP:   ipCopy,
		Port: a.Port,
		Zone: a.Zone,
	}
}
