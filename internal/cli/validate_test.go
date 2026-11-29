package cli

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

const validConfig = `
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

func TestValidateAcceptsConfig(t *testing.T) {
	path := writeConfig(t, validConfig)
	if err := run(t, "validate", "--offline", path); err != nil {
		t.Fatalf("validate: %v", err)
	}
}

func TestValidateRejectsConfig(t *testing.T) {
	path := writeConfig(t, "version: \"1\"\n")
	if err := run(t, "validate", path); err == nil {
		t.Fatal("expected error")
	}
}

func run(t *testing.T, args ...string) error {
	t.Helper()
	cmd := newRoot()
	cmd.SetArgs(args)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	return cmd.Execute()
}

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mirror.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
