package outbox

import (
	"strings"
	"testing"
)

func TestDDLQuotesTable(t *testing.T) {
	ddl := DDL("public.mirror_outbox")
	if !strings.Contains(ddl, `CREATE TABLE IF NOT EXISTS "public"."mirror_outbox"`) {
		t.Fatalf("table not quoted:\n%s", ddl)
	}
	if !strings.Contains(ddl, "public_mirror_outbox_created_at_idx") {
		t.Fatalf("index missing:\n%s", ddl)
	}
}

func TestQuoteIdentEscapes(t *testing.T) {
	if got := QuoteIdent(`weird"name`); got != `"weird""name"` {
		t.Fatalf("QuoteIdent = %s", got)
	}
}
