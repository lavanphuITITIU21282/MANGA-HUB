package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mangahub/internal/protocol"

	_ "modernc.org/sqlite"
)

var (
	ErrConflict        = errors.New("resource already exists")
	ErrVersionConflict = errors.New("stale progress version")
	ErrNotFound        = errors.New("resource not found")
	ErrInvalid         = errors.New("invalid input")
)

// SQLiteStore persists users and user_library state for the Gin backend.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (or creates) the backend SQLite database and ensures tables exist.
func OpenSQLite(dbPath string) (*SQLiteStore, error) {
	if dbPath != ":memory:" {
		if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create backend db dir: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open backend sqlite: %w", err)
	}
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
CREATE TABLE IF NOT EXISTS users (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	username TEXT NOT NULL UNIQUE,
	password_hash TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_library (
	user_id INTEGER NOT NULL,
	manga_id TEXT NOT NULL,
	status TEXT NOT NULL CHECK(status IN ('plan-to-read','reading','completed')),
	current_chapter INTEGER NOT NULL CHECK(current_chapter >= 0),
	updated_at TEXT NOT NULL,
	version INTEGER NOT NULL DEFAULT 1,
	PRIMARY KEY (user_id, manga_id),
	FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init backend schema: %w", err)
	}

	return &SQLiteStore{db: db}, nil
}

// Close closes the SQLite database handle.
func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

type UserRecord struct {
	ID           int64
	Username     string
	PasswordHash string
	CreatedAt    string
}

// CreateUser inserts a new user with a unique username.
func (s *SQLiteStore) CreateUser(ctx context.Context, username, passwordHash string) (UserRecord, error) {
	now := time.Now().UTC().Format(time.RFC3339)
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO users (username, password_hash, created_at)
		VALUES (?, ?, ?)
	`, username, passwordHash, now)
	if err != nil {
		if isSQLiteUniqueErr(err) {
			return UserRecord{}, ErrConflict
		}
		return UserRecord{}, fmt.Errorf("insert user: %w", err)
	}

	id, err := res.LastInsertId()
	if err != nil {
		return UserRecord{}, fmt.Errorf("get user last insert id: %w", err)
	}
	return UserRecord{
		ID:           id,
		Username:     username,
		PasswordHash: passwordHash,
		CreatedAt:    now,
	}, nil
}

// GetUserByUsername looks up a user record for authentication.
func (s *SQLiteStore) GetUserByUsername(ctx context.Context, username string) (UserRecord, error) {
	var u UserRecord
	err := s.db.QueryRowContext(ctx, `
		SELECT id, username, password_hash, created_at
		FROM users
		WHERE username = ?
	`, username).Scan(&u.ID, &u.Username, &u.PasswordHash, &u.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return UserRecord{}, ErrNotFound
	}
	if err != nil {
		return UserRecord{}, fmt.Errorf("query user by username: %w", err)
	}
	return u, nil
}

// GetUserByID fetches a user by primary key.
func (s *SQLiteStore) GetUserByID(ctx context.Context, userID int64) (UserRecord, error) {
	var u UserRecord
	err := s.db.QueryRowContext(ctx, `
		SELECT id, username, password_hash, created_at
		FROM users
		WHERE id = ?
	`, userID).Scan(&u.ID, &u.Username, &u.PasswordHash, &u.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return UserRecord{}, ErrNotFound
	}
	if err != nil {
		return UserRecord{}, fmt.Errorf("query user by id: %w", err)
	}
	return u, nil
}

// AddLibraryItem adds a manga to the authenticated user's personal library.
func (s *SQLiteStore) AddLibraryItem(ctx context.Context, userID int64, mangaID, status string) (protocol.LibraryItemDTO, error) {
	if !protocol.IsValidLibraryStatus(status) {
		return protocol.LibraryItemDTO{}, fmt.Errorf("%w: invalid library status %q", ErrInvalid, status)
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO user_library (user_id, manga_id, status, current_chapter, updated_at, version)
		VALUES (?, ?, ?, 0, ?, 1)
	`, userID, mangaID, status, now)
	if err != nil {
		if isSQLiteUniqueErr(err) {
			return protocol.LibraryItemDTO{}, ErrConflict
		}
		return protocol.LibraryItemDTO{}, fmt.Errorf("insert library item: %w", err)
	}
	return protocol.LibraryItemDTO{
		UserID:         userID,
		MangaID:        mangaID,
		Status:         status,
		CurrentChapter: 0,
		UpdatedAt:      now,
		Version:        1,
	}, nil
}

// ListLibrary returns all library entries owned by userID.
func (s *SQLiteStore) ListLibrary(ctx context.Context, userID int64) ([]protocol.LibraryItemDTO, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT user_id, manga_id, status, current_chapter, updated_at, version
		FROM user_library
		WHERE user_id = ?
		ORDER BY updated_at DESC, manga_id ASC
	`, userID)
	if err != nil {
		return nil, fmt.Errorf("list library: %w", err)
	}
	defer rows.Close()

	items := make([]protocol.LibraryItemDTO, 0)
	for rows.Next() {
		var item protocol.LibraryItemDTO
		if err := rows.Scan(&item.UserID, &item.MangaID, &item.Status, &item.CurrentChapter, &item.UpdatedAt, &item.Version); err != nil {
			return nil, fmt.Errorf("scan library item: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate library rows: %w", err)
	}
	return items, nil
}

// GetLibraryItem fetches one library item scoped to userID.
func (s *SQLiteStore) GetLibraryItem(ctx context.Context, userID int64, mangaID string) (protocol.LibraryItemDTO, error) {
	var item protocol.LibraryItemDTO
	err := s.db.QueryRowContext(ctx, `
		SELECT user_id, manga_id, status, current_chapter, updated_at, version
		FROM user_library
		WHERE user_id = ? AND manga_id = ?
	`, userID, mangaID).Scan(&item.UserID, &item.MangaID, &item.Status, &item.CurrentChapter, &item.UpdatedAt, &item.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.LibraryItemDTO{}, ErrNotFound
	}
	if err != nil {
		return protocol.LibraryItemDTO{}, fmt.Errorf("get library item: %w", err)
	}
	return item, nil
}

// UpdateProgress atomically updates current_chapter (and optionally status) and increments version.
// When expectedVersion > 0, optimistic concurrency control rejects stale writes with ErrVersionConflict.
func (s *SQLiteStore) UpdateProgress(ctx context.Context, userID int64, mangaID string, chapter int32, status string, expectedVersion int64) (protocol.LibraryItemDTO, error) {
	if chapter < 0 {
		return protocol.LibraryItemDTO{}, fmt.Errorf("%w: current_chapter cannot be negative", ErrInvalid)
	}
	if expectedVersion < 0 {
		return protocol.LibraryItemDTO{}, fmt.Errorf("%w: expected_version cannot be negative", ErrInvalid)
	}
	if status != "" && !protocol.IsValidLibraryStatus(status) {
		return protocol.LibraryItemDTO{}, fmt.Errorf("%w: invalid library status %q", ErrInvalid, status)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return protocol.LibraryItemDTO{}, fmt.Errorf("begin progress tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var current protocol.LibraryItemDTO
	err = tx.QueryRowContext(ctx, `
		SELECT user_id, manga_id, status, current_chapter, updated_at, version
		FROM user_library
		WHERE user_id = ? AND manga_id = ?
	`, userID, mangaID).Scan(&current.UserID, &current.MangaID, &current.Status, &current.CurrentChapter, &current.UpdatedAt, &current.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.LibraryItemDTO{}, ErrNotFound
	}
	if err != nil {
		return protocol.LibraryItemDTO{}, fmt.Errorf("read library item: %w", err)
	}
	if expectedVersion > 0 && current.Version != expectedVersion {
		return protocol.LibraryItemDTO{}, fmt.Errorf("%w: current version is %d, expected %d", ErrVersionConflict, current.Version, expectedVersion)
	}

	nextStatus := current.Status
	if status != "" {
		nextStatus = status
	}
	now := time.Now().UTC().Format(time.RFC3339)
	nextVersion := current.Version + 1

	_, err = tx.ExecContext(ctx, `
		UPDATE user_library
		SET current_chapter = ?, status = ?, updated_at = ?, version = ?
		WHERE user_id = ? AND manga_id = ?
	`, chapter, nextStatus, now, nextVersion, userID, mangaID)
	if err != nil {
		return protocol.LibraryItemDTO{}, fmt.Errorf("update progress: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return protocol.LibraryItemDTO{}, fmt.Errorf("commit progress tx: %w", err)
	}

	current.CurrentChapter = chapter
	current.Status = nextStatus
	current.UpdatedAt = now
	current.Version = nextVersion
	return current, nil
}

func isSQLiteUniqueErr(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") || strings.Contains(msg, "PRIMARY KEY constraint failed")
}
