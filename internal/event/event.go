package event

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const Version = 1

type Op string

const (
	OpInsert Op = "insert"
	OpUpdate Op = "update"
	OpDelete Op = "delete"
)

type Event struct {
	ID          string          `json:"id"`
	Version     int             `json:"version"`
	Source      string          `json:"source"`
	Table       string          `json:"table"`
	Op          Op              `json:"op"`
	Key         string          `json:"key"`
	Aggregate   string          `json:"aggregate"`
	AggregateID string          `json:"aggregate_id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	OccurredAt  time.Time       `json:"occurred_at"`
	LSN         string          `json:"lsn"`
	TxID        uint32          `json:"txid"`
}

var idNamespace = uuid.MustParse("9b2f4c1e-7a3d-4e5b-8c6f-1d2e3f4a5b6c")

func NewID(outboxID, lsn string) string {
	return uuid.NewSHA1(idNamespace, []byte(outboxID+"@"+lsn)).String()
}

func Key(aggregate, aggregateID string) string {
	return aggregate + ":" + aggregateID
}
