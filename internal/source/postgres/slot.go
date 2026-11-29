package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/tomiwa-a/mirror/internal/outbox"
)

func (c *Client) SlotLSN(ctx context.Context) (pglogrepl.LSN, bool, error) {
	var text string
	err := c.pg().QueryRow(ctx,
		`SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`,
		c.cfg.Slot).Scan(&text)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}

	lsn, err := pglogrepl.ParseLSN(text)
	if err != nil {
		return 0, false, err
	}
	return lsn, true, nil
}

func (c *Client) EnsureSlot(ctx context.Context) (pglogrepl.LSN, error) {
	lsn, exists, err := c.SlotLSN(ctx)
	if err != nil {
		return 0, err
	}
	if exists {
		return lsn, nil
	}

	repl, err := c.replication(ctx)
	if err != nil {
		return 0, err
	}

	result, err := pglogrepl.CreateReplicationSlot(ctx, repl, c.cfg.Slot, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{
			Mode:           pglogrepl.LogicalReplication,
			SnapshotAction: "NOEXPORT_SNAPSHOT",
		})
	if err != nil {
		return 0, fmt.Errorf("create slot: %w", err)
	}

	lsn, err = pglogrepl.ParseLSN(result.ConsistentPoint)
	if err != nil {
		return 0, err
	}

	target, ok := parseStartAt(c.cfg.StartAt)
	if !ok || target == lsn {
		return lsn, nil
	}
	if target < lsn {
		return 0, fmt.Errorf("start_at %s is behind the new slot position %s", target, lsn)
	}

	if _, err := c.pg().Exec(ctx, `SELECT pg_replication_slot_advance($1, $2::pg_lsn)`,
		c.cfg.Slot, target.String()); err != nil {
		return 0, fmt.Errorf("advance slot: %w", err)
	}
	return target, nil
}

func parseStartAt(value string) (pglogrepl.LSN, bool) {
	if !strings.HasPrefix(value, "lsn:") {
		return 0, false
	}
	lsn, err := pglogrepl.ParseLSN(strings.TrimPrefix(value, "lsn:"))
	if err != nil {
		return 0, false
	}
	return lsn, true
}

type SlotStats struct {
	Exists         bool
	Active         bool
	WALStatus      string
	ConfirmedFlush pglogrepl.LSN
	CurrentLSN     pglogrepl.LSN
	RetainedBytes  int64
}

func (c *Client) SlotStats(ctx context.Context) (SlotStats, error) {
	var stats SlotStats
	var confirmed, current string
	err := c.pg().QueryRow(ctx, `
		SELECT active, coalesce(wal_status, ''), coalesce(confirmed_flush_lsn::text, '0/0'),
		       pg_current_wal_lsn()::text,
		       coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint
		FROM pg_replication_slots WHERE slot_name = $1`, c.cfg.Slot).
		Scan(&stats.Active, &stats.WALStatus, &confirmed, &current, &stats.RetainedBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		return SlotStats{}, nil
	}
	if err != nil {
		return SlotStats{}, err
	}

	stats.Exists = true
	if stats.ConfirmedFlush, err = pglogrepl.ParseLSN(confirmed); err != nil {
		return SlotStats{}, err
	}
	if stats.CurrentLSN, err = pglogrepl.ParseLSN(current); err != nil {
		return SlotStats{}, err
	}
	return stats, nil
}

// DropSlot fails while a consumer is attached, which is the safe behaviour.
func (c *Client) DropSlot(ctx context.Context) error {
	if _, err := c.pg().Exec(ctx, `SELECT pg_drop_replication_slot($1)`, c.cfg.Slot); err != nil {
		return fmt.Errorf("drop slot: %w", err)
	}
	return nil
}

// OutboxHasRows reports whether the outbox already holds rows. Rows committed
// before the slot exists are never published: there is no snapshot in v0.1.
func (c *Client) OutboxHasRows(ctx context.Context) (bool, error) {
	var has bool
	err := c.pg().QueryRow(ctx,
		fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM %s)`, outbox.QuoteIdent(c.cfg.OutboxTable))).Scan(&has)
	return has, err
}
