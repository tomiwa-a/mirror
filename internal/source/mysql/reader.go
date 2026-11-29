package mysql

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/failpoint"
	"github.com/tomiwa-a/mirror/internal/source"
)

const defaultSaveInterval = time.Second

func (s *Source) syncerConfig() (replication.BinlogSyncerConfig, error) {
	host, port, _ := strings.Cut(s.db.dsn.Addr, ":")
	if port == "" {
		port = "3306"
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return replication.BinlogSyncerConfig{}, fmt.Errorf("dsn address %q: %w", s.db.dsn.Addr, err)
	}

	return replication.BinlogSyncerConfig{
		ServerID: s.opts.ServerID,
		Flavor:   s.flavor,
		Host:     host,
		Port:     uint16(p),
		User:     s.db.dsn.User,
		Password: s.db.dsn.Passwd,
		// The syncer must not reconnect on its own: a silent resume could land
		// mid-transaction. Mirror reconnects from its checkpoint instead.
		DisableRetrySync: true,
		TLSConfig:        s.db.dsn.TLS,
		// TIMESTAMP columns come back in UTC, so created_at does not depend on
		// the server's time zone.
		TimestampStringLocation: time.UTC,
		RenderJSONAsMySQLText:   true,
	}, nil
}

func (s *Source) Stream(ctx context.Context, from source.Position, h source.Handler) error {
	if err := s.detect(ctx); err != nil {
		return err
	}
	p, err := parsePosition(from)
	if err != nil {
		return fmt.Errorf("%w: %w", err, source.ErrFatal)
	}
	cfg, err := s.syncerConfig()
	if err != nil {
		return err
	}

	syncer := replication.NewBinlogSyncer(cfg)
	defer syncer.Close()

	var streamer *replication.BinlogStreamer
	if p.gtid != "" {
		var set mysql.GTIDSet
		if set, err = mysql.ParseGTIDSet(s.flavor, p.gtid); err != nil {
			return fmt.Errorf("position %s: %w: %w", from, err, source.ErrFatal)
		}
		streamer, err = syncer.StartSyncGTID(set)
	} else {
		streamer, err = syncer.StartSync(mysql.Position{Name: p.file, Pos: p.offset})
	}
	if err != nil {
		return fmt.Errorf("start binlog sync: %w", err)
	}

	s.streamed.Store(true)
	s.streaming.Store(true)
	defer s.streaming.Store(false)

	stop := s.persistAcks(ctx, h)
	defer stop()

	s.logger.Info("streaming", "position", string(from), "gtid", s.gtid)
	return s.consume(ctx, streamer, h, p.file)
}

// persistAcks writes the acknowledged position to the checkpoint as it
// advances, and once more on the way out. The returned func waits for that.
func (s *Source) persistAcks(ctx context.Context, h source.Handler) (stop func()) {
	interval := s.opts.interval
	if interval <= 0 {
		interval = defaultSaveInterval
	}

	done := make(chan struct{})
	quit := make(chan struct{})
	var last source.Position

	save := func(ctx context.Context) {
		ack := h.Ack()
		if ack == "" || ack == last {
			return
		}
		loc := s.currentLocator()
		if err := s.ckpt.Save(ctx, saved{Position: ack, File: loc.File, Offset: loc.Offset}); err != nil {
			s.logger.Warn("checkpoint save failed", "error", err)
			return
		}
		last = ack
	}

	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				save(ctx)
			case <-quit:
				final, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				save(final)
				return
			}
		}
	}()

	return func() {
		close(quit)
		<-done
	}
}

// consume turns binlog events into outbox events. Events of a transaction are
// submitted as they arrive; the commit is only reported when the XID event
// ends the transaction, so a crash replays the whole transaction.
func (s *Source) consume(ctx context.Context, streamer *replication.BinlogStreamer, h source.Handler, file string) error {
	var txn string // the current transaction's GTID
	var index int  // rows emitted in the current transaction

	for {
		be, err := streamer.GetEvent(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read binlog: %w", err)
		}

		switch e := be.Event.(type) {
		case *replication.RotateEvent:
			file = string(e.NextLogName)

		case *replication.GTIDEvent:
			if set, err := e.GTIDNext(); err == nil {
				txn, index = set.String(), 0
			}

		case *replication.RowsEvent:
			op, ok := rowOp(be.Header.EventType)
			if !ok {
				continue
			}
			for _, change := range rowChanges(e, op) {
				pos := fmt.Sprintf("%s:%d#%d", file, be.Header.LogPos, index)
				if txn != "" {
					pos = fmt.Sprintf("%s#%d", txn, index)
				}
				index++

				ev, err := s.tr.translate(change, pos)
				if err != nil {
					return err
				}
				if ev == nil {
					continue
				}
				if err := h.Submit(ctx, *ev); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
				failpoint.Hit(failpoint.MidTransaction)
			}

		case *replication.XIDEvent:
			token := filePosition(file, be.Header.LogPos)
			if s.gtid && e.GSet != nil {
				token = gtidPosition(e.GSet.String())
			}
			s.setLocator(saved{Position: token, File: file, Offset: be.Header.LogPos})
			h.Commit(token)
			txn, index = "", 0
		}
	}
}

func rowOp(t replication.EventType) (event.Op, bool) {
	switch t {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2,
		replication.MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1:
		return event.OpInsert, true
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
		return event.OpUpdate, true
	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2,
		replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
		return event.OpDelete, true
	}
	return "", false
}

// rowChanges flattens a rows event. Updates carry before and after images in
// pairs; the event describes the row as it is after the change.
func rowChanges(e *replication.RowsEvent, op event.Op) []rowChange {
	var names []string
	for _, n := range e.Table.ColumnNameString() {
		if n != "" {
			names = append(names, n)
		}
	}
	if len(names) != int(e.ColumnCount) {
		names = nil
	}

	change := func(row []any) rowChange {
		return rowChange{Schema: string(e.Table.Schema), Table: string(e.Table.Table), Op: op, Names: names, Row: row}
	}

	var out []rowChange
	if op == event.OpUpdate {
		for i := 0; i+1 < len(e.Rows); i += 2 {
			out = append(out, change(e.Rows[i+1]))
		}
		return out
	}
	for _, row := range e.Rows {
		out = append(out, change(row))
	}
	return out
}
