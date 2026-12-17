package catalog_test

import (
	"context"
	"path/filepath"
	"testing"

	catalogv1 "mangahub/gen/catalog/v1"
	"mangahub/internal/catalog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCatalogStoreAndGRPCServer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "catalog.db")
	seedPath := filepath.Join("..", "..", "data", "catalog_seed.json")

	store, err := catalog.OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}

	seeded, err := store.SeedIfEmpty(ctx, seedPath)
	if err != nil {
		t.Fatalf("SeedIfEmpty first run: %v", err)
	}
	if seeded < 30 {
		t.Fatalf("expected >= 30 seeded manga, got %d", seeded)
	}

	// Second call must be a no-op because catalog is already populated.
	seededAgain, err := store.SeedIfEmpty(ctx, seedPath)
	if err != nil {
		t.Fatalf("SeedIfEmpty second run: %v", err)
	}
	if seededAgain != 0 {
		t.Fatalf("expected 0 on non-empty catalog, got %d", seededAgain)
	}

	srv := catalog.NewServer(store)

	// Verify >= 4 distinct genres exist across the dataset.
	allResp, err := srv.SearchManga(ctx, &catalogv1.SearchMangaRequest{Query: "", Limit: 100})
	if err != nil {
		t.Fatalf("SearchManga all: %v", err)
	}
	genreSet := make(map[string]struct{})
	for _, m := range allResp.GetManga() {
		for _, g := range m.GetGenres() {
			genreSet[g] = struct{}{}
		}
	}
	if len(genreSet) < 4 {
		t.Fatalf("expected >= 4 distinct genres, got %d", len(genreSet))
	}

	// Search by title.
	searchResp, err := srv.SearchManga(ctx, &catalogv1.SearchMangaRequest{Query: "Piece", Limit: 20})
	if err != nil {
		t.Fatalf("SearchManga 'Piece': %v", err)
	}
	if len(searchResp.GetManga()) == 0 || searchResp.GetManga()[0].GetId() != "one-piece" {
		t.Fatalf("unexpected SearchManga result: %+v", searchResp.GetManga())
	}

	// Search with no matches.
	emptyResp, err := srv.SearchManga(ctx, &catalogv1.SearchMangaRequest{Query: "nonexistent-xyz-999", Limit: 20})
	if err != nil {
		t.Fatalf("SearchManga empty: %v", err)
	}
	if len(emptyResp.GetManga()) != 0 {
		t.Fatalf("expected 0 results, got %d", len(emptyResp.GetManga()))
	}

	// GetManga valid & NotFound & InvalidArgument.
	getResp, err := srv.GetManga(ctx, &catalogv1.GetMangaRequest{Id: "one-piece"})
	if err != nil {
		t.Fatalf("GetManga valid: %v", err)
	}
	origChapters := getResp.GetManga().GetTotalChapters()

	if _, err := srv.GetManga(ctx, &catalogv1.GetMangaRequest{Id: "does-not-exist"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
	if _, err := srv.GetManga(ctx, &catalogv1.GetMangaRequest{Id: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}

	// UpdateChapters rejects <= current and accepts > current.
	if _, err := srv.UpdateChapters(ctx, &catalogv1.UpdateChaptersRequest{Id: "one-piece", TotalChapters: origChapters}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for non-advancing chapter, got %v", err)
	}
	updResp, err := srv.UpdateChapters(ctx, &catalogv1.UpdateChaptersRequest{Id: "one-piece", TotalChapters: origChapters + 1})
	if err != nil {
		t.Fatalf("UpdateChapters valid: %v", err)
	}
	if updResp.GetPreviousChapters() != origChapters || updResp.GetManga().GetTotalChapters() != origChapters+1 {
		t.Fatalf("unexpected UpdateChapters response: %+v", updResp)
	}

	// Persistence across SQLite close & reopen.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := catalog.OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("reopen OpenSQLite: %v", err)
	}
	defer reopened.Close()

	afterRestart, err := reopened.GetByID(ctx, "one-piece")
	if err != nil {
		t.Fatalf("GetByID after restart: %v", err)
	}
	if afterRestart.TotalChapters != origChapters+1 {
		t.Fatalf("expected persisted chapters=%d, got %d", origChapters+1, afterRestart.TotalChapters)
	}
}
