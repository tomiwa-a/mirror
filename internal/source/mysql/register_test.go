package mysql

import (
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source"
)

func spec(settings map[string]any, table string) source.Spec {
	base := map[string]any{"dsn": "mirror:pw@tcp(localhost:3306)/app", "server_id": 1001}
	for k, v := range settings {
		base[k] = v
	}
	return source.Spec{
		Settings:   base,
		Outbox:     source.Outbox{Table: table, Columns: config.DefaultColumns()},
		Checkpoint: source.Checkpoint{Path: "./c.db", Interval: time.Second},
	}
}

func TestParseDefaults(t *testing.T) {
	o, err := parseSettings(spec(nil, ""))
	if err != nil {
		t.Fatal(err)
	}
	if o.outboxSchema != "app" || o.outboxTable != "mirror_outbox" || o.StartAt != "now" {
		t.Errorf("defaults: %s.%s start_at=%s", o.outboxSchema, o.outboxTable, o.StartAt)
	}
	if len(o.Tables) != 1 || o.Tables[0] != "app.mirror_outbox" {
		t.Errorf("tables = %v", o.Tables)
	}
}

func TestParseAcceptsABareTableInTheDSNDatabase(t *testing.T) {
	o, err := parseSettings(spec(nil, "events_outbox"))
	if err != nil || o.outboxSchema != "app" || o.outboxTable != "events_outbox" {
		t.Fatalf("%+v, %v", o, err)
	}
}

func TestParseRejectsBadSettings(t *testing.T) {
	tests := []struct {
		name     string
		settings map[string]any
		table    string
		want     string
	}{
		{"no dsn", map[string]any{"dsn": ""}, "", "dsn is required"},
		{"no server_id", map[string]any{"server_id": 0}, "", "server_id is required"},
		{"bad start_at", map[string]any{"start_at": "lsn:0/1"}, "", "start_at"},
		{"no database anywhere", map[string]any{"dsn": "u:p@tcp(h:3306)/"}, "", "database"},
		{"outbox not watched", map[string]any{"tables": []string{"app.other"}}, "", "must include the outbox table"},
		{"typo", map[string]any{"serverid": 5}, "", "serverid"},
		{"bad dsn", map[string]any{"dsn": "::not a dsn"}, "", "dsn"},
	}
	for _, tt := range tests {
		if _, err := parseSettings(spec(tt.settings, tt.table)); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want it to mention %q", tt.name, err, tt.want)
		}
	}
}

func TestStarterConfigNamesTheOutbox(t *testing.T) {
	cfg := replaceOutbox(starterConfig, "app.mirror_outbox")
	if !strings.Contains(cfg, "table: app.mirror_outbox") || strings.Contains(cfg, "${OUTBOX_TABLE}") {
		t.Fatalf("starter config:\n%s", cfg)
	}
}
