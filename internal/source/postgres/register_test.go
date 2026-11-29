package postgres

import (
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source"
)

func spec(settings map[string]any) source.Spec {
	base := map[string]any{"dsn": "postgres://u:p@h/db", "slot": "s", "publication": "p"}
	for k, v := range settings {
		base[k] = v
	}
	return source.Spec{
		Settings:   base,
		Outbox:     source.Outbox{Columns: config.DefaultColumns()},
		Checkpoint: source.Checkpoint{Interval: time.Second},
	}
}

func TestParseDefaults(t *testing.T) {
	cfg, err := parseSettings(spec(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OutboxTable != "public.mirror_outbox" || cfg.StartAt != "now" {
		t.Errorf("defaults: table %q, start_at %q", cfg.OutboxTable, cfg.StartAt)
	}
	if len(cfg.Tables) != 1 || cfg.Tables[0] != cfg.OutboxTable {
		t.Errorf("tables should default to the outbox: %v", cfg.Tables)
	}
}

func TestParseRejectsBadSettings(t *testing.T) {
	tests := []struct {
		name     string
		settings map[string]any
		want     string
	}{
		{"no dsn", map[string]any{"dsn": ""}, "dsn is required"},
		{"no slot", map[string]any{"slot": ""}, "slot is required"},
		{"no publication", map[string]any{"publication": ""}, "publication is required"},
		{"bad start_at", map[string]any{"start_at": "yesterday"}, "start_at"},
		{"outbox not published", map[string]any{"tables": []string{"public.other"}}, "must include the outbox table"},
		{"typo", map[string]any{"slott": "x"}, "slott"},
	}
	for _, tt := range tests {
		if _, err := parseSettings(spec(tt.settings)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want it to mention %q", tt.name, err, tt.want)
		}
	}
}

func TestParseAcceptsAnLSNStart(t *testing.T) {
	if _, err := parseSettings(spec(map[string]any{"start_at": "lsn:0/16B3748"})); err != nil {
		t.Fatal(err)
	}
}
