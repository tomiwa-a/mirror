package mysql

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/source"
)

// rowChange is one outbox row as the binlog reports it, with the library's
// types already stripped away so translation can be tested and fuzzed alone.
type rowChange struct {
	Schema string
	Table  string
	Op     event.Op
	Names  []string // column names from the binlog; empty when the server omits them
	Row    []any
}

type outboxColumns struct {
	id, aggregate, aggregateID, eventType, payload, createdAt string
}

func resolveColumns(roles map[string]string) (outboxColumns, error) {
	get := func(role string) (string, error) {
		name := roles[role]
		if name == "" {
			return "", fmt.Errorf("missing column mapping for %q", role)
		}
		return name, nil
	}

	var c outboxColumns
	var err error
	for role, dst := range map[string]*string{
		"id": &c.id, "aggregate": &c.aggregate, "aggregate_id": &c.aggregateID,
		"event_type": &c.eventType, "payload": &c.payload, "created_at": &c.createdAt,
	} {
		if *dst, err = get(role); err != nil {
			return c, err
		}
	}
	return c, nil
}

type translator struct {
	tables map[string]bool // "schema.table"
	cols   outboxColumns
	// names looks up column names when the binlog does not carry them.
	names func(schema, table string, count int) ([]string, error)
}

// translate returns nil for tables Mirror was not asked to watch.
func (t *translator) translate(c rowChange, pos string) (*event.Event, error) {
	table := c.Schema + "." + c.Table
	if !t.tables[table] {
		return nil, nil
	}

	names := c.Names
	if len(names) != len(c.Row) {
		var err error
		if names, err = t.names(c.Schema, c.Table, len(c.Row)); err != nil {
			return nil, err
		}
	}
	values := make(map[string]any, len(names))
	for i, name := range names {
		values[name] = c.Row[i]
	}

	id := text(values[t.cols.id])
	if id == "" {
		return nil, fmt.Errorf("%s: row has no %s: %w", table, t.cols.id, source.ErrFatal)
	}

	ev := event.Event{
		ID:          event.NewID(id, pos),
		Version:     event.Version,
		Source:      "mysql",
		Table:       table,
		Op:          c.Op,
		Aggregate:   text(values[t.cols.aggregate]),
		AggregateID: text(values[t.cols.aggregateID]),
		Type:        text(values[t.cols.eventType]),
		Payload:     payload(values[t.cols.payload]),
		OccurredAt:  timestamp(values[t.cols.createdAt]),
		LSN:         pos,
	}
	ev.Key = event.Key(ev.Aggregate, ev.AggregateID)
	return &ev, nil
}

func text(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

// payload turns a JSON column value into JSON text. A value that is not valid
// JSON is sent as a JSON string rather than failing the stream on one bad row.
func payload(v any) json.RawMessage {
	switch x := v.(type) {
	case nil:
		return json.RawMessage("null")
	case []byte:
		return validOrQuoted(string(x))
	case string:
		return validOrQuoted(x)
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return json.RawMessage("null")
		}
		return b
	}
}

func validOrQuoted(s string) json.RawMessage {
	if json.Valid([]byte(s)) {
		return json.RawMessage(s)
	}
	quoted, _ := json.Marshal(s)
	return quoted
}

var timeLayouts = []string{"2006-01-02 15:04:05.999999999", time.RFC3339Nano}

// timestamp reads a TIMESTAMP column. The syncer is configured to render these
// in UTC, which is what makes created_at independent of the server's time zone.
func timestamp(v any) time.Time {
	switch x := v.(type) {
	case time.Time:
		return x.UTC()
	case string:
		return parseTime(x)
	case []byte:
		return parseTime(string(x))
	case int64:
		return time.Unix(x, 0).UTC()
	case float64:
		return time.Unix(int64(x), 0).UTC()
	case uint32:
		return time.Unix(int64(x), 0).UTC()
	}
	return time.Time{}
}

func parseTime(s string) time.Time {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(n, 0).UTC()
	}
	for _, layout := range timeLayouts {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}
