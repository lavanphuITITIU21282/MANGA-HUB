package netclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"mangahub/internal/protocol"
)

// UDPClient binds a local UDP socket, sends subscribe/unsubscribe datagrams, and receives chapter alerts.
type UDPClient struct {
	serverAddr string
	onChapter  func(protocol.UDPMessage)
	onStatus   func(subscribed bool, localAddr, detail string)

	mu         sync.Mutex
	conn       *net.UDPConn
	remote     *net.UDPAddr
	token      string
	subscribed bool
	cancel     context.CancelFunc
}

// NewUDPClient constructs a UDP notification client targeting serverAddr.
func NewUDPClient(serverAddr string, onChapter func(protocol.UDPMessage), onStatus func(bool, string, string)) *UDPClient {
	return &UDPClient{
		serverAddr: serverAddr,
		onChapter:  onChapter,
		onStatus:   onStatus,
	}
}

// Start opens the local ephemeral UDP socket and begins listening for datagrams.
func (c *UDPClient) Start(parentCtx context.Context) error {
	c.Stop()

	remote, err := net.ResolveUDPAddr("udp", c.serverAddr)
	if err != nil {
		return fmt.Errorf("resolve udp server %s: %w", c.serverAddr, err)
	}
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return fmt.Errorf("bind local udp socket: %w", err)
	}

	ctx, cancel := context.WithCancel(parentCtx)
	c.mu.Lock()
	c.conn = conn
	c.remote = remote
	c.cancel = cancel
	c.subscribed = false
	c.mu.Unlock()

	if c.onStatus != nil {
		c.onStatus(false, conn.LocalAddr().String(), "ready (unsubscribed)")
	}

	go c.readLoop(ctx, conn)
	go c.heartbeatLoop(ctx)
	return nil
}

// LocalAddr returns the bound local UDP address string.
func (c *UDPClient) LocalAddr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return "not bound"
	}
	return c.conn.LocalAddr().String()
}

// IsSubscribed returns whether the client is currently subscribed.
func (c *UDPClient) IsSubscribed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.subscribed
}

// Subscribe sends a UDP subscribe datagram with the user's JWT.
func (c *UDPClient) Subscribe(token string) error {
	c.mu.Lock()
	conn := c.conn
	remote := c.remote
	c.token = token
	c.mu.Unlock()
	if conn == nil || remote == nil {
		return errors.New("udp client not started")
	}

	raw, _ := json.Marshal(protocol.UDPMessage{
		Type:  protocol.UDPTypeSubscribe,
		Token: token,
	})
	if _, err := conn.WriteToUDP(raw, remote); err != nil {
		return fmt.Errorf("send udp subscribe: %w", err)
	}
	return nil
}

// Unsubscribe sends a UDP unsubscribe datagram.
func (c *UDPClient) Unsubscribe() error {
	c.mu.Lock()
	conn := c.conn
	remote := c.remote
	c.subscribed = false
	c.mu.Unlock()
	if conn == nil || remote == nil {
		return nil
	}

	raw, _ := json.Marshal(protocol.UDPMessage{
		Type: protocol.UDPTypeUnsubscribe,
	})
	if _, err := conn.WriteToUDP(raw, remote); err != nil {
		return fmt.Errorf("send udp unsubscribe: %w", err)
	}
	if c.onStatus != nil {
		c.onStatus(false, conn.LocalAddr().String(), "unsubscribed")
	}
	return nil
}

// Stop closes the UDP socket and stops background goroutines.
func (c *UDPClient) Stop() {
	c.mu.Lock()
	cancel := c.cancel
	conn := c.conn
	c.cancel = nil
	c.conn = nil
	c.subscribed = false
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *UDPClient) readLoop(ctx context.Context, conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			continue
		}
		var msg protocol.UDPMessage
		if err := json.Unmarshal(buf[:n], &msg); err != nil {
			continue
		}
		switch msg.Type {
		case protocol.UDPTypeSubscribed:
			c.mu.Lock()
			c.subscribed = true
			local := conn.LocalAddr().String()
			c.mu.Unlock()
			if c.onStatus != nil {
				c.onStatus(true, local, msg.Message)
			}
		case protocol.UDPTypeUnsubscribed:
			c.mu.Lock()
			c.subscribed = false
			local := conn.LocalAddr().String()
			c.mu.Unlock()
			if c.onStatus != nil {
				c.onStatus(false, local, msg.Message)
			}
		case protocol.UDPTypeNewChapter:
			if c.onChapter != nil {
				c.onChapter(msg)
			}
		case protocol.UDPTypeError:
			if c.onStatus != nil {
				c.onStatus(c.IsSubscribed(), conn.LocalAddr().String(), "UDP error: "+msg.Message)
			}
		}
	}
}

func (c *UDPClient) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()

	raw, _ := json.Marshal(protocol.UDPMessage{Type: protocol.UDPTypeHeartbeat})
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.mu.Lock()
			sub := c.subscribed
			conn := c.conn
			remote := c.remote
			c.mu.Unlock()
			if sub && conn != nil && remote != nil {
				_, _ = conn.WriteToUDP(raw, remote)
			}
		}
	}
}
