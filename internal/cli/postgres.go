package cli

import (
	"fmt"
	"io"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

func postgresConfig(cfg *config.Config) postgres.Config {
	interval, _ := time.ParseDuration(cfg.Checkpoint.Interval)
	return postgres.Config{
		DSN:         cfg.Source.Postgres.DSN,
		Slot:        cfg.Source.Postgres.Slot,
		Publication: cfg.Source.Postgres.Publication,
		Tables:      cfg.Source.Postgres.Tables,
		OutboxTable: cfg.Source.Outbox.Table,
		Columns:     cfg.Source.Outbox.Columns,
		StartAt:     cfg.Source.Postgres.StartAt,

		StatusInterval: interval,
	}
}

func printChecks(w io.Writer, checks []postgres.Check) {
	for _, check := range checks {
		status := "ok"
		switch {
		case !check.OK && check.Warn:
			status = "warn"
		case !check.OK:
			status = "fail"
		}
		fmt.Fprintf(w, "%-4s  %-24s %s\n", status, check.Name, check.Detail)
	}
}

func lsn(v uint64) pglogrepl.LSN { return pglogrepl.LSN(v) }

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}
