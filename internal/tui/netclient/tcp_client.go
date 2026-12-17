package netclient

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"mangahub/internal/protocol"
)

// TCPClient maintains a persistent newline-framed TCP connection for real-time progress sync.
type TCPClient struct {
	addr       string
	onProgress func(protocol.TCPMessage)
	onStatus   func(connected bool, detail string)

	mu     sync.Mutex
	cancel context.CancelFunc
}

// NewTCPClient constructs a TCP progress client.
func NewTCPClient(addr string, onProgress func(protocol.TCPMessage), onStatus func(bool, string)) *TCPClient {
	return &TCPClient{
		addr:       addr,
		onProgress: onProgress,
		onStatus:   onStatus,
	}
}

// Start begins connecting and reconnecting in the background for the authenticated session.
func (c *TCPClient) Start(parentCtx context.Context, token, sessionID string) {
	c.Stop()
	ctx, cancel := context.WithCancel(parentCtx)
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()

	go c.runLoop(ctx, token, sessionID)
}

// Stop terminates the background TCP connection loop.
func (c *TCPClient) Stop() {
	c.mu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if c.onStatus != nil {
		c.onStatus(false, "disconnected")
	}
}

func (c *TCPClient) runLoop(ctx context.Context, token, sessionID string) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.connectOnce(ctx, token, sessionID); err != nil && ctx.Err() == nil {
			if c.onStatus != nil {
				c.onStatus(false, err.Error())
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func (c *TCPClient) connectOnce(ctx context.Context, token, sessionID string) error {
	dialer := net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return fmt.Errorf("dial tcp: %w", err)
	}
	defer conn.Close()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	authFrame, _ := json.Marshal(protocol.TCPMessage{
		Type:      protocol.TCPTypeAuth,
		Token:     token,
		SessionID: sessionID,
	})
	authFrame = append(authFrame, '\n')
	_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write(authFrame); err != nil {
		return fmt.Errorf("write auth: %w", err)
	}
	_ = conn.SetWriteDeadline(time.Time{})

	reader := bufio.NewReaderSize(conn, 64*1024)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("read auth response: %w", err)
	}
	_ = conn.SetReadDeadline(time.Time{})

	var authResp protocol.TCPMessage
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &authResp); err != nil {
		return fmt.Errorf("decode auth response: %w", err)
	}
	if authResp.Type != protocol.TCPTypeAuthOK {
		return fmt.Errorf("auth rejected: %s", authResp.Message)
	}

	if c.onStatus != nil {
		c.onStatus(true, "connected ("+sessionID+")")
	}

	pingCtx, stopPing := context.WithCancel(ctx)
	defer stopPing()
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		pingBytes, _ := json.Marshal(protocol.TCPMessage{Type: protocol.TCPTypePing})
		pingBytes = append(pingBytes, '\n')
		for {
			select {
			case <-pingCtx.Done():
				return
			case <-ticker.C:
				_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
				if _, err := conn.Write(pingBytes); err != nil {
					_ = conn.Close()
					return
				}
				_ = conn.SetWriteDeadline(time.Time{})
			}
		}
	}()

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("tcp read: %w", err)
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		var msg protocol.TCPMessage
		if err := json.Unmarshal([]byte(trimmed), &msg); err != nil {
			continue
		}
		if msg.Type == protocol.TCPTypeProgressUpdated && c.onProgress != nil {
			c.onProgress(msg)
		}
	}
}
