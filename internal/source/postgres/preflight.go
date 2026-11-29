package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

type Check struct {
	Name   string
	OK     bool
	Warn   bool
	Detail string
}

func Failed(checks []Check) bool {
	for _, check := range checks {
		if !check.OK && !check.Warn {
			return true
		}
	}
	return false
}

func (c *Client) Preflight(ctx context.Context) ([]Check, error) {
	checks := make([]Check, 0, 9)
	add := func(name string, ok, warn bool, detail string) {
		checks = append(checks, Check{Name: name, OK: ok, Warn: warn, Detail: detail})
	}

	var walLevel string
	if err := c.pg().QueryRow(ctx, "SHOW wal_level").Scan(&walLevel); err != nil {
		return nil, err
	}
	add("wal_level", walLevel == "logical", false, walLevel)

	var user string
	var canReplicate bool
	if err := c.pg().QueryRow(ctx,
		`SELECT current_user, rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user`).
		Scan(&user, &canReplicate); err != nil {
		return nil, err
	}
	add("replication privilege", canReplicate, false, user)

	published, allTables, pubErr := c.publicationTables(ctx)
	switch {
	case errors.Is(pubErr, pgx.ErrNoRows):
		add("publication", false, false, c.cfg.Publication+" does not exist")
	case pubErr != nil:
		return nil, pubErr
	default:
		add("publication", true, false, c.cfg.Publication)
	}

	if pubErr == nil {
		var missing []string
		for _, table := range c.cfg.Tables {
			if !allTables && !published[table] {
				missing = append(missing, table)
			}
		}
		if len(missing) == 0 {
			add("publication coverage", true, false, fmt.Sprintf("%d table(s)", len(c.cfg.Tables)))
		} else {
			add("publication coverage", false, false, "missing "+strings.Join(missing, ", "))
		}
	}

	schema, table := splitTable(c.cfg.OutboxTable)
	columns := map[string]bool{}
	rows, err := c.pg().Query(ctx,
		`SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2`,
		schema, table)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return nil, err
		}
		columns[name] = true
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if len(columns) == 0 {
		add("outbox table", false, false, c.cfg.OutboxTable+" does not exist")
	} else {
		var missing []string
		for _, column := range c.cfg.Columns {
			if !columns[column] {
				missing = append(missing, column)
			}
		}
		if len(missing) == 0 {
			add("outbox columns", true, false, fmt.Sprintf("%d column(s)", len(c.cfg.Columns)))
		} else {
			add("outbox columns", false, false, "missing "+strings.Join(missing, ", "))
		}
	}

	var maxSlotsText string
	if err := c.pg().QueryRow(ctx, "SHOW max_replication_slots").Scan(&maxSlotsText); err != nil {
		return nil, err
	}
	maxSlots, _ := strconv.Atoi(maxSlotsText)

	var used int
	if err := c.pg().QueryRow(ctx, `SELECT count(*) FROM pg_replication_slots`).Scan(&used); err != nil {
		return nil, err
	}
	add("slot capacity", used < maxSlots, used >= maxSlots, fmt.Sprintf("%d/%d used", used, maxSlots))

	var walCap string
	if err := c.pg().QueryRow(ctx, "SHOW max_slot_wal_keep_size").Scan(&walCap); err != nil {
		return nil, err
	}
	if walCap == "-1" {
		add("slot WAL cap", false, true, "unlimited; set max_slot_wal_keep_size in production")
	} else {
		add("slot WAL cap", true, false, walCap)
	}

	var active bool
	var confirmed, walStatus string
	err = c.pg().QueryRow(ctx,
		`SELECT active, coalesce(confirmed_flush_lsn::text, ''), coalesce(wal_status, '')
		 FROM pg_replication_slots WHERE slot_name = $1`,
		c.cfg.Slot).Scan(&active, &confirmed, &walStatus)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		add("slot", true, false, c.cfg.Slot+" will be created on first run")
	case err != nil:
		return nil, err
	case walStatus == "lost":
		add("slot", false, false, c.cfg.Slot+" is invalidated (wal_status=lost); drop it and accept the gap")
	case active:
		add("slot", false, true, c.cfg.Slot+" is active")
	default:
		add("slot", true, false, c.cfg.Slot+" at "+confirmed)
	}

	repl, err := c.replication(ctx)
	if err != nil {
		add("replication connection", false, false, err.Error())
	} else if system, err := pglogrepl.IdentifySystem(ctx, repl); err != nil {
		add("replication connection", false, false, err.Error())
	} else {
		add("replication connection", true, false,
			fmt.Sprintf("system %s, timeline %d", system.SystemID, system.Timeline))
	}

	return checks, nil
}
