package cache

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"mangahub/internal/protocol"

	"github.com/redis/go-redis/v9"
)

type Status string

const (
	StatusHit    Status = "HIT"
	StatusMiss   Status = "MISS"
	StatusBypass Status = "BYPASS"
)

// Stats snapshots cumulative cache-aside counters.
type Stats struct {
	Hits          int64
	Misses        int64
	Bypasses      int64
	Invalidations int64
}

// MangaCache implements F07 cache-aside over Redis with fail-open behavior when Redis is unavailable.
type MangaCache struct {
	client *redis.Client
	ttl    time.Duration

	hits          atomic.Int64
	misses        atomic.Int64
	bypasses      atomic.Int64
	invalidations atomic.Int64
}

// NewMangaCache constructs a Redis cache wrapper. If addr is empty, all calls fail open as BYPASS.
func NewMangaCache(addr string, ttl time.Duration) *MangaCache {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	cleanAddr := strings.TrimSpace(addr)
	if cleanAddr == "" {
		return &MangaCache{ttl: ttl}
	}
	rdb := redis.NewClient(&redis.Options{
		Addr:         cleanAddr,
		DialTimeout:  300 * time.Millisecond,
		ReadTimeout:  300 * time.Millisecond,
		WriteTimeout: 300 * time.Millisecond,
		MaxRetries:   1,
	})
	return &MangaCache{
		client: rdb,
		ttl:    ttl,
	}
}

// Close closes the underlying Redis client pool.
func (c *MangaCache) Close() error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.Close()
}

// Key returns the canonical Redis key for a manga record.
func Key(id string) string {
	return "manga:" + id
}

// GetManga attempts to fetch a cached MangaDTO from Redis.
func (c *MangaCache) GetManga(ctx context.Context, id string) (*protocol.MangaDTO, Status) {
	if c == nil || c.client == nil {
		if c != nil {
			c.bypasses.Add(1)
		}
		return nil, StatusBypass
	}
	val, err := c.client.Get(ctx, Key(id)).Result()
	if errors.Is(err, redis.Nil) {
		c.misses.Add(1)
		return nil, StatusMiss
	}
	if err != nil {
		c.bypasses.Add(1)
		log.Printf("[Redis] GET %s failed (fail-open): %v", Key(id), err)
		return nil, StatusBypass
	}

	var dto protocol.MangaDTO
	if err := json.Unmarshal([]byte(val), &dto); err != nil {
		c.misses.Add(1)
		log.Printf("[Redis] unmarshal %s failed: %v", Key(id), err)
		return nil, StatusMiss
	}
	c.hits.Add(1)
	return &dto, StatusHit
}

// SetManga stores a MangaDTO in Redis with the configured TTL.
func (c *MangaCache) SetManga(ctx context.Context, manga protocol.MangaDTO) {
	if c == nil || c.client == nil {
		return
	}
	raw, err := json.Marshal(manga)
	if err != nil {
		return
	}
	if err := c.client.Set(ctx, Key(manga.ID), raw, c.ttl).Err(); err != nil {
		log.Printf("[Redis] SET %s failed (ignored): %v", Key(manga.ID), err)
	}
}

// InvalidateManga deletes a cached manga entry after authoritative catalog mutation.
func (c *MangaCache) InvalidateManga(ctx context.Context, id string) bool {
	if c == nil || c.client == nil {
		return false
	}
	if err := c.client.Del(ctx, Key(id)).Err(); err != nil {
		log.Printf("[Redis] DEL %s failed (ignored): %v", Key(id), err)
		return false
	}
	c.invalidations.Add(1)
	return true
}

// Stats returns cumulative cache hit/miss/bypass/invalidation counts.
func (c *MangaCache) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	return Stats{
		Hits:          c.hits.Load(),
		Misses:        c.misses.Load(),
		Bypasses:      c.bypasses.Load(),
		Invalidations: c.invalidations.Load(),
	}
}

// Ping verifies Redis connectivity for health checks.
func (c *MangaCache) Ping(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("redis disabled")
	}
	pingCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	return c.client.Ping(pingCtx).Err()
}
