package mysql

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/tomiwa-a/mirror/internal/source"
)

// Source reads the MySQL binary log as a replica. The server keeps no record
// of how far a replica got, so Mirror owns the checkpoint (see checkpoint.go).
type Source struct {
	opts   options
	db     *client
	ckpt   *checkpointStore
	tr     *translator
	logger *slog.Logger

	gtid   bool // use GTID positions; false means binlog file and offset
	flavor string

	streaming atomic.Bool
	streamed  atomic.Bool

	mu      sync.Mutex
	locator saved // latest commit's file and offset, for lag and purge headroom
}

var _ source.Source = (*Source)(nil)

func newSource(ctx context.Context, o options, logger *slog.Logger) (*Source, error) {
	db, err := openClient(o.DSN)
	if err != nil {
		return nil, err
	}
	if err := db.ping(ctx); err != nil {
		db.close()
		return nil, fmt.Errorf("connect: %w", err)
	}

	ckpt, err := openCheckpoint(o.checkpointPath, o.DSNKey())
	if err != nil {
		db.close()
		return nil, err
	}

	cols, err := resolveColumns(o.columns)
	if err != nil {
		db.close()
		ckpt.Close()
		return nil, err
	}

	s := &Source{opts: o, db: db, ckpt: ckpt, logger: logger, flavor: mysql.MySQLFlavor}
	tables := make(map[string]bool, len(o.Tables))
	for _, t := range o.Tables {
		tables[t] = true
	}
	s.tr = &translator{tables: tables, cols: cols, names: s.lookupColumns}
	return s, nil
}

// DSNKey identifies this source in a shared checkpoint file.
func (o options) DSNKey() string {
	return fmt.Sprintf("mysql:%s/%s", o.database, o.outboxSchema+"."+o.outboxTable)
}

func (s *Source) Kind() string { return "mysql" }

func (s *Source) Close(context.Context) error {
	s.ckpt.Close()
	return s.db.close()
}

func (s *Source) lookupColumns(schema, table string, count int) ([]string, error) {
	names, err := s.db.tableColumns(context.Background(), schema, table)
	if err != nil {
		return nil, err
	}
	if len(names) != count {
		return nil, fmt.Errorf("%s.%s has %d columns but the binlog row has %d: the table changed while streaming: %w",
			schema, table, len(names), count, source.ErrFatal)
	}
	return names, nil
}

// detect decides between GTID and file positions. MariaDB's GTIDs differ from
// MySQL's, so it always uses file positions.
func (s *Source) detect(ctx context.Context) error {
	_, mariadb, err := s.db.version(ctx)
	if err != nil {
		return err
	}
	mode, _, err := s.db.variable(ctx, "gtid_mode")
	if err != nil {
		return err
	}
	s.gtid = !mariadb && strings.EqualFold(mode, "ON")
	if mariadb {
		s.flavor = mysql.MariaDBFlavor
	}
	return nil
}

func (s *Source) Start(ctx context.Context, opts source.StartOptions) (source.Position, error) {
	if err := s.detect(ctx); err != nil {
		return "", err
	}

	if cp, ok, err := s.ckpt.Load(ctx); err != nil {
		return "", err
	} else if ok {
		if err := s.stillRetained(ctx, cp); err != nil {
			return "", err
		}
		s.setLocator(cp)
		return cp.Position, nil
	}

	if !opts.Understand {
		has, err := s.db.hasRows(ctx, s.opts.outboxSchema, s.opts.outboxTable)
		if err != nil {
			return "", err
		}
		if has {
			return "", errors.New("the outbox already has rows and Mirror has no checkpoint: rows committed before the first run " +
				"are never published (there is no snapshot in v0.1); pass --i-understand to continue")
		}
	}

	var start saved
	var err error
	if s.opts.StartAt == "earliest" {
		start, err = s.oldest(ctx)
	} else {
		start, err = s.now(ctx)
	}
	if err != nil {
		return "", err
	}
	if err := s.ckpt.Save(ctx, start); err != nil {
		return "", err
	}
	s.setLocator(start)
	return start.Position, nil
}

func (s *Source) now(ctx context.Context) (saved, error) {
	file, offset, gtids, err := s.db.current(ctx)
	if err != nil {
		return saved{}, err
	}
	if s.gtid {
		return saved{Position: gtidPosition(strings.ReplaceAll(gtids, "\n", "")), File: file, Offset: offset}, nil
	}
	return saved{Position: filePosition(file, offset), File: file, Offset: offset}, nil
}

// oldest starts at the oldest log still on the server. Replaying it can repeat
// events already delivered, which at-least-once delivery allows.
func (s *Source) oldest(ctx context.Context) (saved, error) {
	logs, err := s.db.logs(ctx)
	if err != nil {
		return saved{}, err
	}
	if len(logs) == 0 {
		return saved{}, errors.New("the server reports no binary logs")
	}
	first := logs[0].Name
	if s.gtid {
		purged, err := s.db.gtidPurged(ctx)
		if err != nil {
			return saved{}, err
		}
		return saved{Position: gtidPosition(purged), File: first, Offset: 4}, nil
	}
	return saved{Position: filePosition(first, 4), File: first, Offset: 4}, nil
}

// stillRetained refuses to resume from a position the server has purged:
// MySQL deletes old logs on a timer, so a long outage loses them silently.
func (s *Source) stillRetained(ctx context.Context, cp saved) error {
	p, err := parsePosition(cp.Position)
	if err != nil {
		return fmt.Errorf("checkpoint: %w: %w", err, source.ErrFatal)
	}

	if p.gtid != "" {
		purged, err := s.db.gtidPurged(ctx)
		if err != nil || purged == "" {
			return err
		}
		have, err := mysql.ParseGTIDSet(s.flavor, p.gtid)
		if err != nil {
			return fmt.Errorf("checkpoint: %w: %w", err, source.ErrFatal)
		}
		gone, err := mysql.ParseGTIDSet(s.flavor, purged)
		if err != nil {
			return err
		}
		if !have.Contain(gone) {
			return purgedError(cp.Position, "the server has purged transactions Mirror has not read yet")
		}
		return nil
	}

	logs, err := s.db.logs(ctx)
	if err != nil {
		return err
	}
	for _, l := range logs {
		if l.Name == p.file {
			return nil
		}
	}
	return purgedError(cp.Position, "the server no longer has binlog "+p.file)
}

func purgedError(pos source.Position, why string) error {
	return fmt.Errorf("saved position %s was purged: %s. Events committed since then are gone from the log. "+
		"Delete the checkpoint file and set start_at: earliest to replay what is still retained "+
		"(duplicates are possible), or start_at: now to accept the gap: %w", pos, why, source.ErrFatal)
}

func (s *Source) Reconnect(ctx context.Context) (source.Position, error) {
	if err := s.db.ping(ctx); err != nil {
		return "", err
	}
	cp, ok, err := s.ckpt.Load(ctx)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errors.New("checkpoint disappeared; restart mirror")
	}
	if err := s.stillRetained(ctx, cp); err != nil {
		return "", err
	}
	return cp.Position, nil
}

func (s *Source) setLocator(cp saved) {
	s.mu.Lock()
	s.locator = cp
	s.mu.Unlock()
}

func (s *Source) currentLocator() saved {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.locator
}

func (s *Source) Stats(ctx context.Context) (source.Stats, error) {
	file, end, _, err := s.db.current(ctx)
	if err != nil {
		return source.Stats{}, err
	}

	st := source.Stats{
		Streaming:      s.streaming.Load(),
		StreamingKnown: s.streamed.Load(),
		BehindBytes:    -1,
		RetainedBytes:  -1,
		PurgeHeadroom:  -1,
		Latest:         filePosition(file, end),
		Detail:         map[string]string{"gtid": map[bool]string{true: "on", false: "off"}[s.gtid]},
	}

	cp, ok, err := s.ckpt.Load(ctx)
	if err != nil || !ok {
		return st, err
	}
	st.Started, st.Confirmed = true, cp.Position

	logs, err := s.db.logs(ctx)
	if err != nil {
		return st, err
	}
	loc := cp
	if mem := s.currentLocator(); mem.File != "" {
		loc = mem
	}
	st.BehindBytes, st.PurgeHeadroom = distance(logs, loc.File, loc.Offset)
	return st, nil
}

// distance returns the bytes between a binlog position and the end of the log,
// and how many older log files could be purged before that position is lost.
// Both are -1 when the file is no longer on the server.
func distance(logs []logFile, file string, offset uint32) (behind, headroom int64) {
	for i, l := range logs {
		if l.Name != file {
			continue
		}
		behind = max(l.Size-int64(offset), 0)
		for _, later := range logs[i+1:] {
			behind += later.Size
		}
		return behind, int64(i)
	}
	return -1, -1
}
