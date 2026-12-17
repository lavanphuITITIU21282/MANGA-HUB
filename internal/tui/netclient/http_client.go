package netclient

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"mangahub/internal/protocol"
)

// HTTPClient communicates with the Gin REST API and preserves session identity.
type HTTPClient struct {
	baseURL   string
	client    *http.Client
	sessionID string

	mu      sync.RWMutex
	token   string
	user    protocol.UserDTO
	wireLog func(string)
}

// NewHTTPClient creates an HTTP client with a unique per-instance X-Session-ID.
func NewHTTPClient(baseURL string) *HTTPClient {
	return &HTTPClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		sessionID: newSessionID(),
	}
}

func (c *HTTPClient) BaseURL() string   { return c.baseURL }
func (c *HTTPClient) SessionID() string { return c.sessionID }

// SetWireLogger registers an optional callback that receives concise HTTP wire trace lines.
func (c *HTTPClient) SetWireLogger(fn func(string)) {
	c.mu.Lock()
	c.wireLog = fn
	c.mu.Unlock()
}

func (c *HTTPClient) Token() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token
}

func (c *HTTPClient) User() protocol.UserDTO {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.user
}

func (c *HTTPClient) SetAuth(token string, user protocol.UserDTO) {
	c.mu.Lock()
	c.token = token
	c.user = user
	c.mu.Unlock()
}

func (c *HTTPClient) ClearAuth() {
	c.mu.Lock()
	c.token = ""
	c.user = protocol.UserDTO{}
	c.mu.Unlock()
}

func (c *HTTPClient) Register(ctx context.Context, username, password string) (protocol.AuthResponse, error) {
	var resp protocol.AuthResponse
	_, err := c.doJSON(ctx, http.MethodPost, "/api/auth/register", protocol.RegisterRequest{
		Username: username,
		Password: password,
	}, &resp, false)
	if err == nil {
		c.SetAuth(resp.Token, resp.User)
	}
	return resp, err
}

func (c *HTTPClient) Login(ctx context.Context, username, password string) (protocol.AuthResponse, error) {
	var resp protocol.AuthResponse
	_, err := c.doJSON(ctx, http.MethodPost, "/api/auth/login", protocol.LoginRequest{
		Username: username,
		Password: password,
	}, &resp, false)
	if err == nil {
		c.SetAuth(resp.Token, resp.User)
	}
	return resp, err
}

func (c *HTTPClient) SearchManga(ctx context.Context, query string) ([]protocol.MangaDTO, error) {
	var resp protocol.SearchMangaResponse
	path := "/api/manga?q=" + url.QueryEscape(query)
	if _, err := c.doJSON(ctx, http.MethodGet, path, nil, &resp, false); err != nil {
		return nil, err
	}
	return resp.Items, nil
}

func (c *HTTPClient) GetManga(ctx context.Context, id string) (protocol.MangaDTO, string, error) {
	var resp protocol.MangaDTO
	headers, err := c.doJSON(ctx, http.MethodGet, "/api/manga/"+url.PathEscape(id), nil, &resp, false)
	if err != nil {
		return protocol.MangaDTO{}, "", err
	}
	return resp, headers.Get("X-Cache"), nil
}

func (c *HTTPClient) ListLibrary(ctx context.Context) ([]protocol.LibraryItemDTO, error) {
	var resp protocol.LibraryListResponse
	if _, err := c.doJSON(ctx, http.MethodGet, "/api/library", nil, &resp, true); err != nil {
		return nil, err
	}
	return resp.Items, nil
}

func (c *HTTPClient) AddLibrary(ctx context.Context, mangaID, status string) (protocol.LibraryItemDTO, error) {
	var resp protocol.LibraryItemDTO
	_, err := c.doJSON(ctx, http.MethodPost, "/api/library", protocol.AddLibraryRequest{
		MangaID: mangaID,
		Status:  status,
	}, &resp, true)
	return resp, err
}

func (c *HTTPClient) UpdateProgress(ctx context.Context, mangaID string, chapter int32, status string) (protocol.LibraryItemDTO, error) {
	var resp protocol.LibraryItemDTO
	_, err := c.doJSON(ctx, http.MethodPut, "/api/library/"+url.PathEscape(mangaID)+"/progress", protocol.UpdateProgressRequest{
		CurrentChapter: chapter,
		Status:         status,
	}, &resp, true)
	return resp, err
}

func (c *HTTPClient) Health(ctx context.Context) (protocol.HealthResponse, error) {
	var resp protocol.HealthResponse
	_, err := c.doJSON(ctx, http.MethodGet, "/api/health", nil, &resp, false)
	return resp, err
}

// ReleaseChapter triggers the protected demo admin endpoint (HTTP -> gRPC UpdateChapters -> Redis DEL -> UDP broadcast).
func (c *HTTPClient) ReleaseChapter(ctx context.Context, mangaID string, totalChapters int32, adminKey string) (protocol.ReleaseChapterResponse, error) {
	var out protocol.ReleaseChapterResponse
	raw, err := json.Marshal(protocol.ReleaseChapterRequest{TotalChapters: totalChapters})
	if err != nil {
		return out, err
	}
	path := "/api/admin/manga/" + url.PathEscape(strings.TrimSpace(mangaID)) + "/release"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Admin-Key", strings.TrimSpace(adminKey))

	start := time.Now()
	resp, err := c.client.Do(req)
	if err != nil {
		c.emitWire(fmt.Sprintf("[HTTP] POST %s -> ERR (%v)", path, err))
		return out, fmt.Errorf("HTTP POST %s failed: %w", path, err)
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	c.emitWire(fmt.Sprintf("[HTTP] POST %s -> %d (%s)", path, resp.StatusCode, time.Since(start).Round(100*time.Microsecond)))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errBody protocol.ErrorResponse
		if json.Unmarshal(respBytes, &errBody) == nil && errBody.Error != "" {
			return out, fmt.Errorf("HTTP %d: %s", resp.StatusCode, errBody.Error)
		}
		return out, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return out, fmt.Errorf("decode release response: %w", err)
	}
	return out, nil
}

func (c *HTTPClient) doJSON(ctx context.Context, method, path string, reqBody any, out any, withAuth bool) (http.Header, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return nil, fmt.Errorf("encode request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Session-ID", c.sessionID)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if withAuth {
		tok := c.Token()
		if tok == "" {
			return nil, fmt.Errorf("not authenticated")
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	start := time.Now()
	resp, err := c.client.Do(req)
	if err != nil {
		c.emitWire(fmt.Sprintf("[HTTP] %s %s -> ERR (%v)", method, path, err))
		return nil, fmt.Errorf("HTTP %s %s failed: %w", method, path, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.Header, fmt.Errorf("read response: %w", err)
	}

	extra := ""
	if xc := resp.Header.Get("X-Cache"); xc != "" {
		extra = " X-Cache=" + xc
	}
	c.emitWire(fmt.Sprintf("[HTTP] %s %s -> %d (%s%s)", method, path, resp.StatusCode, time.Since(start).Round(100*time.Microsecond), extra))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errBody protocol.ErrorResponse
		if json.Unmarshal(respBytes, &errBody) == nil && errBody.Error != "" {
			return resp.Header, fmt.Errorf("HTTP %d: %s", resp.StatusCode, errBody.Error)
		}
		return resp.Header, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return resp.Header, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.Header, nil
}

func (c *HTTPClient) emitWire(line string) {
	c.mu.RLock()
	fn := c.wireLog
	c.mu.RUnlock()
	if fn != nil {
		fn(line)
	}
}

func newSessionID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "tui-" + hex.EncodeToString(b[:])
}
