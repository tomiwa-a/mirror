package postgres

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/tomiwa-a/mirror/internal/event"
)

type Result struct {
	Event     *event.Event
	Committed bool
	CommitLSN pglogrepl.LSN
}

type Decoder struct {
	tables    map[string]bool
	columns   map[string]string
	relations map[uint32]*relation
	txid      uint32
	warned    map[string]bool
	logger    *slog.Logger
}

type relation struct {
	namespace string
	name      string
	columns   []*pglogrepl.RelationMessageColumn
	mapping   *columnNames
	skip      bool
}

type columnNames struct {
	id          string
	aggregate   string
	aggregateID string
	eventType   string
	payload     string
	createdAt   string
}

func NewDecoder(cfg Config, logger *slog.Logger) *Decoder {
	tables := make(map[string]bool, len(cfg.Tables))
	for _, table := range cfg.Tables {
		tables[table] = true
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Decoder{
		tables:    tables,
		columns:   cfg.Columns,
		relations: map[uint32]*relation{},
		warned:    map[string]bool{},
		logger:    logger,
	}
}

func (d *Decoder) Decode(data []byte, lsn pglogrepl.LSN) (Result, error) {
	if len(data) == 0 {
		return Result{}, errors.New("empty replication message")
	}

	msg, err := pglogrepl.Parse(data)
	if err != nil {
		return Result{}, err
	}

	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		d.txid = m.Xid
	case *pglogrepl.CommitMessage:
		d.txid = 0
		return Result{Committed: true, CommitLSN: m.TransactionEndLSN}, nil
	case *pglogrepl.RelationMessage:
		if err := d.addRelation(m); err != nil {
			return Result{}, err
		}
	case *pglogrepl.InsertMessage:
		ev, err := d.event(m.RelationID, m.Tuple, event.OpInsert, lsn)
		return Result{Event: ev}, err
	case *pglogrepl.UpdateMessage:
		ev, err := d.event(m.RelationID, m.NewTuple, event.OpUpdate, lsn)
		return Result{Event: ev}, err
	case *pglogrepl.DeleteMessage:
		ev, err := d.event(m.RelationID, m.OldTuple, event.OpDelete, lsn)
		return Result{Event: ev}, err
	}

	return Result{}, nil
}

func (d *Decoder) addRelation(m *pglogrepl.RelationMessage) error {
	rel := &relation{
		namespace: m.Namespace,
		name:      m.RelationName,
		columns:   m.Columns,
	}
	d.relations[m.RelationID] = rel

	if !d.tables[rel.fullName()] {
		rel.skip = true
		return nil
	}

	mapping, err := resolveColumns(m.Columns, d.columns)
	if err != nil {
		return fmt.Errorf("relation %s: %w", rel.fullName(), err)
	}
	rel.mapping = mapping
	return nil
}

func resolveColumns(columns []*pglogrepl.RelationMessageColumn, roles map[string]string) (*columnNames, error) {
	present := make(map[string]bool, len(columns))
	for _, column := range columns {
		present[column.Name] = true
	}

	lookup := func(role string) (string, error) {
		name, ok := roles[role]
		if !ok || name == "" {
			return "", fmt.Errorf("missing column mapping for %q", role)
		}
		if !present[name] {
			return "", fmt.Errorf("column %q not found", name)
		}
		return name, nil
	}

	names := &columnNames{}
	var err error
	if names.id, err = lookup("id"); err != nil {
		return nil, err
	}
	if names.aggregate, err = lookup("aggregate"); err != nil {
		return nil, err
	}
	if names.aggregateID, err = lookup("aggregate_id"); err != nil {
		return nil, err
	}
	if names.eventType, err = lookup("event_type"); err != nil {
		return nil, err
	}
	if names.payload, err = lookup("payload"); err != nil {
		return nil, err
	}
	if names.createdAt, err = lookup("created_at"); err != nil {
		return nil, err
	}
	return names, nil
}

func (d *Decoder) event(relID uint32, tuple *pglogrepl.TupleData, op event.Op, lsn pglogrepl.LSN) (*event.Event, error) {
	rel, ok := d.relations[relID]
	if !ok {
		return nil, fmt.Errorf("unknown relation %d", relID)
	}
	if rel.skip || tuple == nil {
		return nil, nil
	}

	values := tupleValues(rel, tuple, op == event.OpDelete)

	id := values[rel.mapping.id]
	if id == "" {
		return nil, nil
	}

	payload := values[rel.mapping.payload]
	if payload == "" {
		if !d.warned[rel.fullName()] {
			d.warned[rel.fullName()] = true
			d.logger.Warn("payload unavailable (null or unchanged TOAST); sending null",
				"table", rel.fullName())
		}
		payload = "null"
	}

	ev := event.Event{
		ID:          event.NewID(id, lsn.String()),
		Version:     event.Version,
		Source:      "postgres",
		Table:       rel.fullName(),
		Op:          op,
		Aggregate:   values[rel.mapping.aggregate],
		AggregateID: values[rel.mapping.aggregateID],
		Type:        values[rel.mapping.eventType],
		Payload:     json.RawMessage(payload),
		OccurredAt:  parseTimestamp(values[rel.mapping.createdAt]),
		LSN:         lsn.String(),
		TxID:        d.txid,
	}
	ev.Key = event.Key(ev.Aggregate, ev.AggregateID)
	return &ev, nil
}

func tupleValues(rel *relation, tuple *pglogrepl.TupleData, keyOnly bool) map[string]string {
	values := make(map[string]string, len(tuple.Columns))

	if keyOnly {
		keyColumns := make([]int, 0, len(rel.columns))
		for i, column := range rel.columns {
			if column.Flags&1 != 0 {
				keyColumns = append(keyColumns, i)
			}
		}
		for i, column := range tuple.Columns {
			if i >= len(keyColumns) {
				break
			}
			if column.DataType == 't' || column.DataType == 'b' {
				values[rel.columns[keyColumns[i]].Name] = string(column.Data)
			}
		}
		return values
	}

	for i, column := range tuple.Columns {
		if i >= len(rel.columns) {
			break
		}
		if column.DataType == 't' || column.DataType == 'b' {
			values[rel.columns[i].Name] = string(column.Data)
		}
	}
	return values
}

func (r *relation) fullName() string {
	return r.namespace + "." + r.name
}

var timestampLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999",
	time.RFC3339Nano,
}

func parseTimestamp(value string) time.Time {
	for _, layout := range timestampLayouts {
		if t, err := time.Parse(layout, value); err == nil {
			return t
		}
	}
	return time.Time{}
}
