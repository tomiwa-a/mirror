package cli

import (
	"fmt"
	"io"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

func postgresConfig(cfg *config.Config) postgres.Config {
	return postgres.Config{
		DSN:         cfg.Source.Postgres.DSN,
		Slot:        cfg.Source.Postgres.Slot,
		Publication: cfg.Source.Postgres.Publication,
		Tables:      cfg.Source.Postgres.Tables,
		OutboxTable: cfg.Source.Outbox.Table,
		Columns:     cfg.Source.Outbox.Columns,
		StartAt:     cfg.Source.Postgres.StartAt,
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
