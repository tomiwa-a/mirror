package dlq

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS dead_letter (
	event_id  TEXT    NOT NULL,
	sink      TEXT    NOT NULL,
	event     BLOB    NOT NULL,
	error     TEXT    NOT NULL,
	attempts  INTEGER NOT NULL,
	failed_at TEXT    NOT NULL,
	PRIMARY KEY (event_id, sink)
)`

type SQLite struct {
	db *sql.DB
}

var _ Store = (*SQLite)(nil)

func Open(path string) (*SQLite, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("init dead-letter store: %w", err)
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) Close() error { return s.db.Close() }

// Put upserts, so replaying and failing again overwrites rather than duplicates.
func (s *SQLite) Put(ctx context.Context, e Entry) error {
	body, err := json.Marshal(e.Event)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO dead_letter (event_id, sink, event, error, attempts, failed_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (event_id, sink) DO UPDATE SET
			event = excluded.event, error = excluded.error,
			attempts = excluded.attempts, failed_at = excluded.failed_at`,
		e.Event.ID, e.Sink, body, e.Error, e.Attempts, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

// List returns entries oldest first; an empty sink matches all sinks.
func (s *SQLite) List(ctx context.Context, sink string) ([]Entry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT sink, event, error, attempts, failed_at FROM dead_letter
		WHERE ?1 = '' OR sink = ?1 ORDER BY failed_at, rowid`, sink)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []Entry
	for rows.Next() {
		var e Entry
		var body []byte
		var failedAt string
		if err := rows.Scan(&e.Sink, &body, &e.Error, &e.Attempts, &failedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(body, &e.Event); err != nil {
			return nil, err
		}
		e.FailedAt, _ = time.Parse(time.RFC3339Nano, failedAt)
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

func (s *SQLite) Delete(ctx context.Context, eventID, sink string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM dead_letter WHERE event_id = ? AND sink = ?`, eventID, sink)
	return err
}

func (s *SQLite) Depth(ctx context.Context) (map[string]int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT sink, count(*) FROM dead_letter GROUP BY sink`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	depth := map[string]int{}
	for rows.Next() {
		var sink string
		var n int
		if err := rows.Scan(&sink, &n); err != nil {
			return nil, err
		}
		depth[sink] = n
	}
	return depth, rows.Err()
}
