package mysql

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	drv "github.com/go-sql-driver/mysql"

	"github.com/tomiwa-a/mirror/internal/source"
)

type settings struct {
	DSN      string   `yaml:"dsn"`       // user:password@tcp(host:3306)/database
	ServerID uint32   `yaml:"server_id"` // must be unique among everything replicating from this server
	Tables   []string `yaml:"tables"`    // schema.table; defaults to the outbox
	StartAt  string   `yaml:"start_at"`  // now or earliest, used only on the first run
}

type options struct {
	settings
	database       string
	outboxSchema   string
	outboxTable    string
	columns        map[string]string
	checkpointPath string
	interval       time.Duration
}

func parseSettings(spec source.Spec) (options, error) {
	o := options{settings: settings{StartAt: "now"}}
	if err := spec.Decode(&o.settings); err != nil {
		return o, err
	}

	switch {
	case o.DSN == "":
		return o, errors.New("dsn is required")
	case o.ServerID == 0:
		return o, errors.New("server_id is required: pick a number no other replica of this server uses")
	case o.StartAt != "now" && o.StartAt != "earliest":
		return o, errors.New(`start_at must be "now" or "earliest"`)
	}

	dsn, err := drv.ParseDSN(o.DSN)
	if err != nil {
		return o, fmt.Errorf("dsn: %w", err)
	}
	o.database = dsn.DBName

	table := spec.Outbox.Table
	if table == "" {
		if o.database == "" {
			return o, errors.New("set source.outbox.table, or name a database in the dsn")
		}
		table = o.database + ".mirror_outbox"
	}
	if o.outboxSchema, o.outboxTable, err = splitTable(table, o.database); err != nil {
		return o, err
	}

	watched := o.outboxSchema + "." + o.outboxTable
	if len(o.Tables) == 0 {
		o.Tables = []string{watched}
	}
	if !slices.Contains(o.Tables, watched) {
		return o, fmt.Errorf("tables must include the outbox table %s", watched)
	}
	if _, err := resolveColumns(spec.Outbox.Columns); err != nil {
		return o, err
	}

	o.columns = spec.Outbox.Columns
	o.checkpointPath = spec.Checkpoint.Path
	o.interval = spec.Checkpoint.Interval
	return o, nil
}

const starterConfig = `version: "1"

source:
  mysql:
    dsn: "${DATABASE_URL}"        # user:password@tcp(host:3306)/database
    server_id: 1001               # unique among replicas of this server
    start_at: now
  outbox:
    table: ${OUTBOX_TABLE}

sinks:
  events:
    type: nats
    url: "${NATS_URL}"
    stream: EVENTS

routes:
  - match: { event_type: "*" }
    sink: events

checkpoint:
  path: ./mirror-checkpoint.db

dlq:
  path: ./mirror-dlq.db
`

func initialize(ctx context.Context, dsn string) (source.InitResult, error) {
	c, err := openClient(dsn)
	if err != nil {
		return source.InitResult{}, err
	}
	defer c.close()

	if c.database == "" {
		return source.InitResult{}, errors.New("name a database in the dsn, for example user:pass@tcp(host:3306)/mydb")
	}
	if _, err := c.db.ExecContext(ctx, outboxDDL(c.database, "mirror_outbox")); err != nil {
		return source.InitResult{}, fmt.Errorf("create outbox: %w", err)
	}

	table := c.database + ".mirror_outbox"
	return source.InitResult{
		Config:  replaceOutbox(starterConfig, table),
		Summary: []string{"created " + table},
	}, nil
}

func replaceOutbox(cfg, table string) string {
	return strings.Replace(cfg, "${OUTBOX_TABLE}", table, 1)
}

func init() {
	source.Register("mysql", source.Registration{
		Validate: func(spec source.Spec) error {
			_, err := parseSettings(spec)
			return err
		},
		New: func(ctx context.Context, spec source.Spec) (source.Source, error) {
			o, err := parseSettings(spec)
			if err != nil {
				return nil, err
			}
			return newSource(ctx, o, spec.Logger)
		},
		Init: initialize,
	})
}
