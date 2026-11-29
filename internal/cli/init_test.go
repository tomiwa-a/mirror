package cli

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestInitRequiresDSN(t *testing.T) {
	err := run(t, "init", "--config", filepath.Join(t.TempDir(), "mirror.yaml"))
	if err == nil || !strings.Contains(err.Error(), "--dsn") {
		t.Fatalf("expected dsn error, got %v", err)
	}
}

func TestInitRefusesExistingConfig(t *testing.T) {
	path := writeConfig(t, validConfig)
	err := run(t, "init", "--dsn", "postgres://mirror@localhost/mirror", "--config", path)
	if err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("expected overwrite error, got %v", err)
	}
}
