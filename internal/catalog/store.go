package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"mangahub/internal/protocol"

	_ "modernc.org/sqlite"
)

var (
	ErrNotFound        = errors.New("manga not found")
	ErrInvalidArgument = errors.New("invalid catalog argument")
)

// SQLiteStore owns the catalog SQLite database independently from the Gin backend.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (or creates) the catalog SQLite database and initializes its schema.
func OpenSQLite(dbPath string) (*SQLiteStore, error) {
	if dbPath != ":memory:" {
		if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create catalog db dir: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open catalog sqlite: %w", err)
	}
	// SQLite allows one writer at a time; a single pooled connection prevents SQLITE_BUSY under concurrency.
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA busy_timeout=5000;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec pragma %q: %w", p, err)
		}
	}

	const schema = `
CREATE TABLE IF NOT EXISTS manga (
	id TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	author TEXT NOT NULL,
	genres TEXT NOT NULL,
	status TEXT NOT NULL,
	total_chapters INTEGER NOT NULL CHECK(total_chapters >= 0),
	description TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init catalog schema: %w", err)
	}

	return &SQLiteStore{db: db}, nil
}

// Close closes the underlying database handle.
func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

// SeedIfEmpty imports records from seedPath only if the manga table currently has zero rows.
func (s *SQLiteStore) SeedIfEmpty(ctx context.Context, seedPath string) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM manga`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count manga: %w", err)
	}
	if count > 0 {
		return 0, nil
	}

	raw, err := os.ReadFile(seedPath)
	if err != nil {
		return 0, fmt.Errorf("read seed file %q: %w", seedPath, err)
	}

	var items []protocol.MangaDTO
	if err := json.Unmarshal(raw, &items); err != nil {
		return 0, fmt.Errorf("parse seed json: %w", err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin seed tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO manga (id, title, author, genres, status, total_chapters, description)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return 0, fmt.Errorf("prepare seed insert: %w", err)
	}
	defer stmt.Close()

	for _, m := range items {
		genresJSON, err := json.Marshal(m.Genres)
		if err != nil {
			return 0, fmt.Errorf("marshal genres for %q: %w", m.ID, err)
		}
		if _, err := stmt.ExecContext(ctx, m.ID, m.Title, m.Author, string(genresJSON), m.Status, m.TotalChapters, m.Description); err != nil {
			return 0, fmt.Errorf("insert seed %q: %w", m.ID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit seed tx: %w", err)
	}
	return len(items), nil
}

// Search queries manga matching query across title, author, or genres.
func (s *SQLiteStore) Search(ctx context.Context, query string, limit int32) ([]protocol.MangaDTO, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	q := strings.TrimSpace(strings.ToLower(query))

	var (
		rows *sql.Rows
		err  error
	)
	if q == "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, title, author, genres, status, total_chapters, description
			FROM manga
			ORDER BY title ASC
			LIMIT ?
		`, limit)
	} else {
		pattern := "%" + q + "%"
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, title, author, genres, status, total_chapters, description
			FROM manga
			WHERE LOWER(id) LIKE ? OR LOWER(title) LIKE ? OR LOWER(author) LIKE ? OR LOWER(genres) LIKE ?
			ORDER BY title ASC
			LIMIT ?
		`, pattern, pattern, pattern, pattern, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("search manga: %w", err)
	}
	defer rows.Close()

	results := make([]protocol.MangaDTO, 0)
	for rows.Next() {
		m, err := scanManga(rows)
		if err != nil {
			return nil, err
		}
		results = append(results, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate manga rows: %w", err)
	}
	return results, nil
}

// GetByID fetches one manga record by ID.
func (s *SQLiteStore) GetByID(ctx context.Context, id string) (protocol.MangaDTO, error) {
	cleanID := strings.TrimSpace(id)
	if cleanID == "" {
		return protocol.MangaDTO{}, fmt.Errorf("%w: manga id is required", ErrInvalidArgument)
	}

	row := s.db.QueryRowContext(ctx, `
		SELECT id, title, author, genres, status, total_chapters, description
		FROM manga
		WHERE id = ?
	`, cleanID)

	m, err := scanManga(row)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.MangaDTO{}, ErrNotFound
	}
	if err != nil {
		return protocol.MangaDTO{}, fmt.Errorf("get manga %q: %w", cleanID, err)
	}
	return m, nil
}

// UpdateChapters atomically validates and increments total_chapters for a manga.
func (s *SQLiteStore) UpdateChapters(ctx context.Context, id string, totalChapters int32) (protocol.MangaDTO, int32, error) {
	cleanID := strings.TrimSpace(id)
	if cleanID == "" {
		return protocol.MangaDTO{}, 0, fmt.Errorf("%w: manga id is required", ErrInvalidArgument)
	}
	if totalChapters <= 0 {
		return protocol.MangaDTO{}, 0, fmt.Errorf("%w: total_chapters must be greater than 0", ErrInvalidArgument)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return protocol.MangaDTO{}, 0, fmt.Errorf("begin update chapters tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	row := tx.QueryRowContext(ctx, `
		SELECT id, title, author, genres, status, total_chapters, description
		FROM manga
		WHERE id = ?
	`, cleanID)

	current, err := scanManga(row)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.MangaDTO{}, 0, ErrNotFound
	}
	if err != nil {
		return protocol.MangaDTO{}, 0, fmt.Errorf("read current manga %q: %w", cleanID, err)
	}

	if totalChapters <= current.TotalChapters {
		return protocol.MangaDTO{}, 0, fmt.Errorf(
			"%w: new total_chapters (%d) must be greater than current total_chapters (%d)",
			ErrInvalidArgument, totalChapters, current.TotalChapters,
		)
	}

	if _, err := tx.ExecContext(ctx, `UPDATE manga SET total_chapters = ? WHERE id = ?`, totalChapters, cleanID); err != nil {
		return protocol.MangaDTO{}, 0, fmt.Errorf("update total_chapters: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return protocol.MangaDTO{}, 0, fmt.Errorf("commit update chapters tx: %w", err)
	}

	prev := current.TotalChapters
	current.TotalChapters = totalChapters
	return current, prev, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanManga(scanner rowScanner) (protocol.MangaDTO, error) {
	var (
		m         protocol.MangaDTO
		genresRaw string
	)
	if err := scanner.Scan(&m.ID, &m.Title, &m.Author, &genresRaw, &m.Status, &m.TotalChapters, &m.Description); err != nil {
		return protocol.MangaDTO{}, err
	}
	if err := json.Unmarshal([]byte(genresRaw), &m.Genres); err != nil {
		return protocol.MangaDTO{}, fmt.Errorf("unmarshal genres for %q: %w", m.ID, err)
	}
	return m, nil
}
