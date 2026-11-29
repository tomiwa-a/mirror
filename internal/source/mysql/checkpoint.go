package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"

	"github.com/tomiwa-a/mirror/internal/source"
)

// MySQL does not remember where a replica stopped, so Mirror does. The
// checkpoint is written only after the sinks have acknowledged, which makes a
// crash replay events (duplicates) and never skip them.
type checkpointStore struct {
	db  *sql.DB
	key string // one row per source, so a file can serve several
}

// saved is the resume token plus a binlog file and offset. The token alone may
// be a GTID set, which says nothing about how far behind the log we are.
type saved struct {
	Position source.Position
	File     string
	Offset   uint32
}

const checkpointSchema = `
CREATE TABLE IF NOT EXISTS checkpoint (
	source     TEXT PRIMARY KEY,
	position   TEXT    NOT NULL,
	file       TEXT    NOT NULL,
	file_pos   INTEGER NOT NULL,
	updated_at TEXT    NOT NULL
)`

func openCheckpoint(path, key string) (*checkpointStore, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(checkpointSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("init checkpoint store: %w", err)
	}
	return &checkpointStore{db: db, key: key}, nil
}

func (c *checkpointStore) Close() error { return c.db.Close() }

func (c *checkpointStore) Load(ctx context.Context) (saved, bool, error) {
	var s saved
	var position string
	err := c.db.QueryRowContext(ctx,
		`SELECT position, file, file_pos FROM checkpoint WHERE source = ?`, c.key).
		Scan(&position, &s.File, &s.Offset)
	if errors.Is(err, sql.ErrNoRows) {
		return saved{}, false, nil
	}
	if err != nil {
		return saved{}, false, err
	}
	s.Position = source.Position(position)
	return s, true, nil
}

func (c *checkpointStore) Save(ctx context.Context, s saved) error {
	_, err := c.db.ExecContext(ctx, `
		INSERT INTO checkpoint (source, position, file, file_pos, updated_at) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (source) DO UPDATE SET
			position = excluded.position, file = excluded.file,
			file_pos = excluded.file_pos, updated_at = excluded.updated_at`,
		c.key, string(s.Position), s.File, s.Offset, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}
