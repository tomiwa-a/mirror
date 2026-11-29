package mysql

import (
	"strings"
	"testing"
)

func TestSplitTable(t *testing.T) {
	tests := []struct {
		in, schema, table string
		bad               bool
	}{
		{"app.mirror_outbox", "app", "mirror_outbox", false},
		{"mirror_outbox", "app", "mirror_outbox", false},
		{"a.b.c", "", "", true},
		{".x", "", "", true},
		{"x.", "", "", true},
		{"", "", "", true},
	}
	for _, tt := range tests {
		schema, table, err := splitTable(tt.in, "app")
		if (err != nil) != tt.bad || schema != tt.schema || table != tt.table {
			t.Errorf("splitTable(%q) = %q, %q, %v", tt.in, schema, table, err)
		}
	}
	if _, _, err := splitTable("bare", ""); err == nil {
		t.Error("a bare table with no default database was accepted")
	}
}

func TestQuoteIdentEscapesBackticks(t *testing.T) {
	if got := quoteIdent("we`ird"); got != "`we``ird`" {
		t.Fatalf("quoteIdent = %s", got)
	}
}

func TestOutboxDDLQuotesNames(t *testing.T) {
	ddl := outboxDDL("app", "mirror_outbox")
	for _, want := range []string{"`app`.`mirror_outbox`", "CHAR(36)", "JSON", "TIMESTAMP(6)", "InnoDB"} {
		if !strings.Contains(ddl, want) {
			t.Errorf("DDL missing %q:\n%s", want, ddl)
		}
	}
}
