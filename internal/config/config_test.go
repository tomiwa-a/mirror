package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const baseConfig = `
version: "1"
source:
  postgres:
    dsn: postgres://mirror:secret@localhost:5432/mirror
    slot: mirror_slot
    publication: mirror_pub
    tables: [public.mirror_outbox]
sinks:
  events:
    type: nats
    url: nats://localhost:4222
    stream: EVENTS
routes:
  - match: { event_type: "*" }
    sink: events
dlq:
  path: ./dlq.db
`

func TestLoadExample(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://mirror:secret@localhost:5432/mirror")
	t.Setenv("NATS_URL", "nats://localhost:4222")
	t.Setenv("HOOK_URL", "http://localhost:8081/hook")
	t.Setenv("HOOK_SECRET", "test-secret")

	cfg, err := Load("../../mirror.example.yaml")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Workers != 8 {
		t.Errorf("workers = %d, want 8", cfg.Workers)
	}
	if got := cfg.Sinks["events"].Settings["duplicate_window"]; got != "1h" {
		t.Errorf("duplicate_window = %v, want 1h", got)
	}
	if got := cfg.Sinks["customer_hooks"].MaxAttempts; got != 8 {
		t.Errorf("max_attempts = %d, want 8", got)
	}
	if got := cfg.Source.Outbox.Columns["event_type"]; got != "event_type" {
		t.Errorf("event_type column = %q", got)
	}
	if len(cfg.Routes) != 2 {
		t.Errorf("routes = %d, want 2", len(cfg.Routes))
	}
}

func TestRejectsUnknownField(t *testing.T) {
	_, err := loadString(t, baseConfig+"\nnope: true\n")
	if err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("expected unknown field error, got %v", err)
	}
}

func TestMissingEnv(t *testing.T) {
	os.Unsetenv("MIRROR_TEST_MISSING")
	_, err := loadString(t, strings.Replace(baseConfig, "nats://localhost:4222", "${MIRROR_TEST_MISSING}", 1))
	if err == nil || !strings.Contains(err.Error(), "MIRROR_TEST_MISSING") {
		t.Fatalf("expected missing env error, got %v", err)
	}
}

func TestUnknownRouteSink(t *testing.T) {
	_, err := loadString(t, strings.Replace(baseConfig, "sink: events", "sink: nope", 1))
	if err == nil || !strings.Contains(err.Error(), `unknown sink "nope"`) {
		t.Fatalf("expected unknown sink error, got %v", err)
	}
}

func TestBadStartAt(t *testing.T) {
	_, err := loadString(t, strings.Replace(baseConfig, "slot: mirror_slot", "slot: mirror_slot\n    start_at: yesterday", 1))
	if err == nil || !strings.Contains(err.Error(), "start_at") {
		t.Fatalf("expected start_at error, got %v", err)
	}
}

func TestPublicationRequired(t *testing.T) {
	_, err := loadString(t, strings.Replace(baseConfig, "    publication: mirror_pub\n", "", 1))
	if err == nil || !strings.Contains(err.Error(), "publication: required") {
		t.Fatalf("expected publication error, got %v", err)
	}
}

func TestOutboxMustBePublished(t *testing.T) {
	_, err := loadString(t, strings.Replace(baseConfig, "tables: [public.mirror_outbox]", "tables: [public.other]", 1))
	if err == nil || !strings.Contains(err.Error(), "must include the outbox table") {
		t.Fatalf("expected outbox coverage error, got %v", err)
	}
}

func TestDefaults(t *testing.T) {
	cfg, err := loadString(t, baseConfig)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Workers != 8 {
		t.Errorf("workers = %d, want 8", cfg.Workers)
	}
	if cfg.Checkpoint.Interval != "1s" {
		t.Errorf("interval = %q, want 1s", cfg.Checkpoint.Interval)
	}
	if cfg.Log.Format != "json" {
		t.Errorf("format = %q, want json", cfg.Log.Format)
	}
	if cfg.Source.Postgres.StartAt != "now" {
		t.Errorf("start_at = %q, want now", cfg.Source.Postgres.StartAt)
	}
}

func loadString(t *testing.T, content string) (*Config, error) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "mirror.yaml")
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(file)
}

func TestSinkTypeRequired(t *testing.T) {
	_, err := loadString(t, strings.Replace(baseConfig, "    type: nats\n", "", 1))
	if err == nil || !strings.Contains(err.Error(), "type: required") {
		t.Fatalf("expected type error, got %v", err)
	}
}

func TestSinkSettingsAreKeptForTheSink(t *testing.T) {
	cfg, err := loadString(t, baseConfig)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sinks["events"].Settings["stream"] != "EVENTS" {
		t.Fatalf("settings = %v", cfg.Sinks["events"].Settings)
	}
	if _, shared := cfg.Sinks["events"].Settings["type"]; shared {
		t.Fatal("shared keys leaked into the sink's own settings")
	}
}
