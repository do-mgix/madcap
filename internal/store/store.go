package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// FileRecord mirrors a row in .mc/state.db files table.
type FileRecord struct {
	RelPath     string
	Blake3Hash  string
	Size        int64
	Mtime       int64
	DriveFileID string
	IsGhost     bool
	UpdatedAt   int64
}

// PendingOp represents a queued or failed sync operation visible to `madcap status`.
type PendingOp struct {
	RelPath   string
	Op        string
	QueuedAt  int64
	LastError string
}

// Stats holds summary counts for a Cap.
type Stats struct {
	TrackedFiles int
	GhostFiles   int
	PendingOps   int
	TotalSize    int64
}

// Store wraps SQLite state persistence in WAL mode.
type Store struct {
	db *sql.DB
}

// Open opens (or initializes) a SQLite state database in WAL mode.
func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create state db dir: %w", err)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	// Limit to a single open/idle connection per Cap DB to cap memory and avoid SQLITE_BUSY under WAL.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA cache_size=-2000;",
		"PRAGMA temp_store=FILE;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply pragma %q: %w", p, err)
		}
	}

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) migrate() error {
	schema := `
CREATE TABLE IF NOT EXISTS files (
	rel_path TEXT PRIMARY KEY,
	blake3_hash TEXT NOT NULL,
	size INTEGER NOT NULL,
	mtime INTEGER NOT NULL,
	drive_file_id TEXT NOT NULL,
	is_ghost INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS pending_queue (
	rel_path TEXT PRIMARY KEY,
	op TEXT NOT NULL,
	queued_at INTEGER NOT NULL,
	last_error TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS suppressed_paths (
	rel_path TEXT PRIMARY KEY,
	expires_at INTEGER NOT NULL
);
`
	if _, err := s.db.Exec(schema); err != nil {
		return fmt.Errorf("migrate state db: %w", err)
	}
	return nil
}

// Close closes the underlying database handle.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// GetFile fetches a FileRecord by relative path. Returns (nil, nil) if not found.
func (s *Store) GetFile(relPath string) (*FileRecord, error) {
	row := s.db.QueryRow(
		`SELECT rel_path, blake3_hash, size, mtime, drive_file_id, is_ghost, updated_at
		 FROM files WHERE rel_path = ?`,
		filepath.ToSlash(relPath),
	)
	var rec FileRecord
	var isGhost int
	if err := row.Scan(
		&rec.RelPath,
		&rec.Blake3Hash,
		&rec.Size,
		&rec.Mtime,
		&rec.DriveFileID,
		&isGhost,
		&rec.UpdatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	rec.IsGhost = isGhost != 0
	return &rec, nil
}

// UpsertFile inserts or updates a FileRecord.
func (s *Store) UpsertFile(rec FileRecord) error {
	isGhost := 0
	if rec.IsGhost {
		isGhost = 1
	}
	if rec.UpdatedAt == 0 {
		rec.UpdatedAt = time.Now().Unix()
	}
	_, err := s.db.Exec(
		`INSERT INTO files (rel_path, blake3_hash, size, mtime, drive_file_id, is_ghost, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(rel_path) DO UPDATE SET
			blake3_hash = excluded.blake3_hash,
			size = excluded.size,
			mtime = excluded.mtime,
			drive_file_id = excluded.drive_file_id,
			is_ghost = excluded.is_ghost,
			updated_at = excluded.updated_at`,
		filepath.ToSlash(rec.RelPath),
		rec.Blake3Hash,
		rec.Size,
		rec.Mtime,
		rec.DriveFileID,
		isGhost,
		rec.UpdatedAt,
	)
	return err
}

// DeleteFile removes a file entry from state.db.
func (s *Store) DeleteFile(relPath string) error {
	_, err := s.db.Exec(`DELETE FROM files WHERE rel_path = ?`, filepath.ToSlash(relPath))
	return err
}

// SetGhost updates only the is_ghost flag for a tracked file.
func (s *Store) SetGhost(relPath string, isGhost bool) error {
	v := 0
	if isGhost {
		v = 1
	}
	_, err := s.db.Exec(
		`UPDATE files SET is_ghost = ?, updated_at = ? WHERE rel_path = ?`,
		v, time.Now().Unix(), filepath.ToSlash(relPath),
	)
	return err
}

// ListFiles returns all tracked files ordered by rel_path.
func (s *Store) ListFiles() ([]FileRecord, error) {
	rows, err := s.db.Query(
		`SELECT rel_path, blake3_hash, size, mtime, drive_file_id, is_ghost, updated_at
		 FROM files ORDER BY rel_path ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []FileRecord
	for rows.Next() {
		var rec FileRecord
		var isGhost int
		if err := rows.Scan(
			&rec.RelPath,
			&rec.Blake3Hash,
			&rec.Size,
			&rec.Mtime,
			&rec.DriveFileID,
			&isGhost,
			&rec.UpdatedAt,
		); err != nil {
			return nil, err
		}
		rec.IsGhost = isGhost != 0
		result = append(result, rec)
	}
	return result, rows.Err()
}

// SetPending marks a relative path as having a pending operation in the queue.
func (s *Store) SetPending(relPath, op, lastErr string) error {
	_, err := s.db.Exec(
		`INSERT INTO pending_queue (rel_path, op, queued_at, last_error)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT(rel_path) DO UPDATE SET
			op = excluded.op,
			queued_at = excluded.queued_at,
			last_error = excluded.last_error`,
		filepath.ToSlash(relPath), op, time.Now().Unix(), lastErr,
	)
	return err
}

// ClearPending removes a completed operation from the pending queue.
func (s *Store) ClearPending(relPath string) error {
	_, err := s.db.Exec(`DELETE FROM pending_queue WHERE rel_path = ?`, filepath.ToSlash(relPath))
	return err
}

// ListPending lists currently queued/retrying sync operations.
func (s *Store) ListPending() ([]PendingOp, error) {
	rows, err := s.db.Query(
		`SELECT rel_path, op, queued_at, last_error FROM pending_queue ORDER BY queued_at ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ops []PendingOp
	for rows.Next() {
		var p PendingOp
		if err := rows.Scan(&p.RelPath, &p.Op, &p.QueuedAt, &p.LastError); err != nil {
			return nil, err
		}
		ops = append(ops, p)
	}
	return ops, rows.Err()
}

// Stats returns aggregate metrics for `madcap status`.
func (s *Store) Stats() (Stats, error) {
	var st Stats
	if err := s.db.QueryRow(
		`SELECT COUNT(*), COALESCE(SUM(CASE WHEN is_ghost != 0 THEN 1 ELSE 0 END), 0), COALESCE(SUM(size), 0) FROM files`,
	).Scan(&st.TrackedFiles, &st.GhostFiles, &st.TotalSize); err != nil {
		return st, err
	}
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM pending_queue`).Scan(&st.PendingOps); err != nil {
		return st, err
	}
	return st, nil
}

// SuppressPath records a short-lived marker so the watcher daemon ignores internal CLI/daemon operations.
func (s *Store) SuppressPath(relPath string, ttl time.Duration) error {
	exp := time.Now().Add(ttl).UnixNano()
	_, err := s.db.Exec(
		`INSERT INTO suppressed_paths (rel_path, expires_at)
		 VALUES (?, ?)
		 ON CONFLICT(rel_path) DO UPDATE SET expires_at = excluded.expires_at`,
		filepath.ToSlash(relPath), exp,
	)
	return err
}

// IsSuppressed checks if relPath is currently suppressed by an internal operation and prunes expired rows.
func (s *Store) IsSuppressed(relPath string) (bool, error) {
	now := time.Now().UnixNano()
	_, _ = s.db.Exec(`DELETE FROM suppressed_paths WHERE expires_at < ?`, now)

	var exp int64
	err := s.db.QueryRow(
		`SELECT expires_at FROM suppressed_paths WHERE rel_path = ? AND expires_at >= ?`,
		filepath.ToSlash(relPath), now,
	).Scan(&exp)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
