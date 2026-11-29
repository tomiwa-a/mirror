package postgres

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pglogrepl"

	"github.com/tomiwa-a/mirror/internal/source"
)

// Source adapts the Postgres client and reader to the source interface. The
// replication slot is the checkpoint, so Mirror keeps no state of its own.
type Source struct {
	client *Client
	reader *Reader
	slot   string
}

var _ source.Source = (*Source)(nil)

func newSource(ctx context.Context, cfg Config, logger *slog.Logger) (*Source, error) {
	client, err := Connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Source{
		client: client,
		reader: NewReader(client, NewDecoder(cfg, logger), logger),
		slot:   cfg.Slot,
	}, nil
}

func (s *Source) Kind() string { return "postgres" }

func (s *Source) Preflight(ctx context.Context) ([]source.Check, error) {
	return s.client.Preflight(ctx)
}

func (s *Source) Start(ctx context.Context, opts source.StartOptions) (source.Position, error) {
	if err := s.guardExistingRows(ctx, opts.Understand); err != nil {
		return "", err
	}
	lsn, err := s.client.EnsureSlot(ctx)
	if err != nil {
		return "", err
	}
	return source.Position(lsn.String()), nil
}

// guardExistingRows refuses to create a slot over a non-empty outbox without
// consent: those rows would be silently skipped.
func (s *Source) guardExistingRows(ctx context.Context, understand bool) error {
	if _, exists, err := s.client.SlotLSN(ctx); err != nil || exists || understand {
		return err
	}
	has, err := s.client.OutboxHasRows(ctx)
	if err != nil {
		return err
	}
	if has {
		return errors.New("the outbox already has rows and no slot exists: rows committed before the slot is created " +
			"are never published (there is no snapshot in v0.1); pass --i-understand to continue")
	}
	return nil
}

func (s *Source) Stream(ctx context.Context, from source.Position, h source.Handler) error {
	start, err := pglogrepl.ParseLSN(string(from))
	if err != nil {
		return err
	}
	return s.reader.Stream(ctx, start, h)
}

func (s *Source) Reconnect(ctx context.Context) (source.Position, error) {
	s.client.ResetReplication(ctx)
	if err := s.client.ReconnectDB(ctx); err != nil {
		return "", err
	}
	lsn, exists, err := s.client.SlotLSN(ctx)
	if err != nil {
		return "", err
	}
	if !exists {
		return "", errors.New("replication slot disappeared; run mirror validate")
	}
	return source.Position(lsn.String()), nil
}

// Stats also repairs the query connection, so a database restart heals itself.
func (s *Source) Stats(ctx context.Context) (source.Stats, error) {
	st, err := s.client.SlotStats(ctx)
	if err != nil {
		_ = s.client.ReconnectDB(ctx)
		return source.Stats{}, err
	}

	out := source.Stats{
		Started:        st.Exists,
		Streaming:      st.Active,
		StreamingKnown: true,
		BehindBytes:    -1,
		RetainedBytes:  -1,
		PurgeHeadroom:  -1,
		Detail:         map[string]string{"slot": s.slot},
	}
	if st.Exists {
		out.Confirmed = source.Position(st.ConfirmedFlush.String())
		out.Latest = source.Position(st.CurrentLSN.String())
		out.BehindBytes = int64(st.CurrentLSN) - int64(st.ConfirmedFlush)
		out.RetainedBytes = st.RetainedBytes
		out.Detail["wal_status"] = st.WALStatus
	}
	return out, nil
}

func (s *Source) Close(ctx context.Context) error { return s.client.Close(ctx) }

// DropSlot is Postgres-specific, so it is not part of the source interface.
func (s *Source) DropSlot(ctx context.Context) error { return s.client.DropSlot(ctx) }
