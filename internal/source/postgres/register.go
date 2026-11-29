package postgres

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source"
)

const (
	defaultSlot        = "mirror_slot"
	defaultPublication = "mirror_pub"
	defaultTable       = "public.mirror_outbox"
)

var lsnPattern = regexp.MustCompile(`^lsn:[0-9A-Fa-f]+/[0-9A-Fa-f]+$`)

type settings struct {
	DSN         string   `yaml:"dsn"`
	Slot        string   `yaml:"slot"`
	Publication string   `yaml:"publication"`
	Tables      []string `yaml:"tables"`
	StartAt     string   `yaml:"start_at"` // now, or lsn:X/Y
}

func parseSettings(spec source.Spec) (Config, error) {
	s := settings{StartAt: "now"}
	if err := spec.Decode(&s); err != nil {
		return Config{}, err
	}

	table := spec.Outbox.Table
	if table == "" {
		table = defaultTable
	}
	if len(s.Tables) == 0 {
		s.Tables = []string{table}
	}

	switch {
	case s.DSN == "":
		return Config{}, errors.New("dsn is required")
	case s.Slot == "":
		return Config{}, errors.New("slot is required")
	case s.Publication == "":
		return Config{}, errors.New("publication is required")
	case s.StartAt != "now" && !lsnPattern.MatchString(s.StartAt):
		return Config{}, errors.New(`start_at must be "now" or "lsn:<hex>/<hex>"`)
	case !slices.Contains(s.Tables, table):
		return Config{}, fmt.Errorf("tables must include the outbox table %s", table)
	}
	for role, column := range spec.Outbox.Columns {
		if column == "" {
			return Config{}, fmt.Errorf("outbox column %q must not be empty", role)
		}
	}

	return Config{
		DSN: s.DSN, Slot: s.Slot, Publication: s.Publication, Tables: s.Tables,
		OutboxTable: table, Columns: spec.Outbox.Columns, StartAt: s.StartAt,
		StatusInterval: spec.Checkpoint.Interval,
	}, nil
}

const starterConfig = `version: "1"

source:
  postgres:
    dsn: "${DATABASE_URL}"
    slot: mirror_slot
    publication: mirror_pub
    tables: [public.mirror_outbox]
    start_at: now
  outbox:
    table: public.mirror_outbox

sinks:
  events:
    type: nats
    url: "${NATS_URL}"
    stream: EVENTS

routes:
  - match: { event_type: "*" }
    sink: events

dlq:
  path: ./mirror-dlq.db
`

func initialize(ctx context.Context, dsn string) (source.InitResult, error) {
	client, err := Connect(ctx, Config{
		DSN: dsn, Publication: defaultPublication, OutboxTable: defaultTable,
		Columns: config.DefaultColumns(),
	})
	if err != nil {
		return source.InitResult{}, err
	}
	defer client.Close(ctx)

	if err := client.Init(ctx); err != nil {
		return source.InitResult{}, err
	}
	return source.InitResult{
		Config:  starterConfig,
		Summary: []string{"created " + defaultTable + " and publication " + defaultPublication},
	}, nil
}

func init() {
	source.Register("postgres", source.Registration{
		Validate: func(spec source.Spec) error {
			_, err := parseSettings(spec)
			return err
		},
		New: func(ctx context.Context, spec source.Spec) (source.Source, error) {
			cfg, err := parseSettings(spec)
			if err != nil {
				return nil, err
			}
			return newSource(ctx, cfg, spec.Logger)
		},
		Init: initialize,
	})
}
