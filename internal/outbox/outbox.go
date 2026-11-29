package outbox

import (
	"fmt"
	"strings"
)

func DDL(table string) string {
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate    text        NOT NULL,
    aggregate_id text        NOT NULL,
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS %s_created_at_idx ON %s (created_at);
`, QuoteIdent(table), quoteIndex(table), QuoteIdent(table))
}

func QuoteIdent(name string) string {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = `"` + strings.ReplaceAll(part, `"`, `""`) + `"`
	}
	return strings.Join(parts, ".")
}

func quoteIndex(table string) string {
	replacer := strings.NewReplacer(`"`, "", ".", "_")
	return replacer.Replace(table)
}
