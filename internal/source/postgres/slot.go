package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

func (c *Client) SlotLSN(ctx context.Context) (pglogrepl.LSN, bool, error) {
	var text string
	err := c.db.QueryRow(ctx,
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

	if _, err := c.db.Exec(ctx, `SELECT pg_replication_slot_advance($1, $2::pg_lsn)`,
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
