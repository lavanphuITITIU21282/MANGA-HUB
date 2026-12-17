package cache_test

import (
	"context"
	"testing"
	"time"

	"mangahub/internal/backend/cache"
	"mangahub/internal/protocol"

	"github.com/alicebob/miniredis/v2"
)

func TestRedisCacheAsideLifecycleAndFailOpen(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	ctx := context.Background()

	c := cache.NewMangaCache(mr.Addr(), 30*time.Second)
	defer c.Close()

	// 1. Initial lookup -> MISS.
	if got, status := c.GetManga(ctx, "one-piece"); status != cache.StatusMiss || got != nil {
		t.Fatalf("expected MISS, got status=%s val=%+v", status, got)
	}

	// 2. Populate cache -> HIT.
	sample := protocol.MangaDTO{
		ID:            "one-piece",
		Title:         "One Piece",
		Author:        "Eiichiro Oda",
		Genres:        []string{"Action", "Adventure"},
		Status:        "ongoing",
		TotalChapters: 1120,
		Description:   "Pirates",
	}
	c.SetManga(ctx, sample)

	got, status := c.GetManga(ctx, "one-piece")
	if status != cache.StatusHit || got == nil || got.TotalChapters != 1120 {
		t.Fatalf("expected HIT with 1120 chapters, got status=%s val=%+v", status, got)
	}

	// 3. Invalidate -> MISS.
	if !c.InvalidateManga(ctx, "one-piece") {
		t.Fatalf("expected InvalidateManga to return true")
	}
	if got, status := c.GetManga(ctx, "one-piece"); status != cache.StatusMiss || got != nil {
		t.Fatalf("expected MISS after invalidation, got status=%s val=%+v", status, got)
	}

	// 4. TTL expiration -> MISS.
	c.SetManga(ctx, sample)
	mr.FastForward(31 * time.Second)
	if got, status := c.GetManga(ctx, "one-piece"); status != cache.StatusMiss || got != nil {
		t.Fatalf("expected MISS after TTL expiry, got status=%s val=%+v", status, got)
	}

	// 5. Redis unavailable -> graceful fail-open BYPASS without crash.
	mr.Close()
	if got, status := c.GetManga(ctx, "one-piece"); status != cache.StatusBypass || got != nil {
		t.Fatalf("expected BYPASS when Redis is down, got status=%s val=%+v", status, got)
	}
}
