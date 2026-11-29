package mysql

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tomiwa-a/mirror/internal/source"
)

const shortRetention = 24 * time.Hour

func (s *Source) Preflight(ctx context.Context) ([]source.Check, error) {
	var checks []source.Check
	add := func(name string, ok, warn bool, detail string) {
		checks = append(checks, source.Check{Name: name, OK: ok, Warn: warn, Detail: detail})
	}

	version, mariadb, err := s.db.version(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.detect(ctx); err != nil {
		return nil, err
	}
	flavor := "MySQL"
	if mariadb {
		flavor = "MariaDB (best effort)"
	}
	add("server", true, mariadb, flavor+" "+version)

	vars := map[string]string{}
	for _, name := range []string{"log_bin", "binlog_format", "binlog_row_image", "binlog_row_metadata", "server_id",
		"binlog_expire_logs_seconds", "expire_logs_days"} {
		v, ok, err := s.db.variable(ctx, name)
		if err != nil {
			return nil, err
		}
		if ok {
			vars[name] = v
		}
	}

	add("binary log", strings.EqualFold(vars["log_bin"], "ON"), false, "log_bin="+vars["log_bin"])
	add("binlog_format", strings.EqualFold(vars["binlog_format"], "ROW"), false, "binlog_format="+vars["binlog_format"]+" (must be ROW)")

	if strings.EqualFold(vars["binlog_row_image"], "FULL") {
		add("binlog_row_image", true, false, "FULL")
	} else {
		add("binlog_row_image", false, true, vars["binlog_row_image"]+": inserts are fine, updates and deletes carry partial rows")
	}

	switch meta, ok := vars["binlog_row_metadata"]; {
	case ok && strings.EqualFold(meta, "FULL"):
		add("binlog_row_metadata", true, false, "FULL: column names come from the binlog")
	case ok:
		add("binlog_row_metadata", false, true, meta+": column names are looked up from the table; set FULL to avoid races with schema changes")
	default:
		add("binlog_row_metadata", false, true, "not supported by this server: column names are looked up from the table")
	}

	own, _ := strconv.ParseUint(vars["server_id"], 10, 32)
	if uint32(own) == s.opts.ServerID {
		add("server_id", false, false, fmt.Sprintf("%d is the server's own id; replicas need a unique one", s.opts.ServerID))
	} else {
		add("server_id", true, false, fmt.Sprintf("%d (server is %d)", s.opts.ServerID, own))
	}

	if err := s.privileges(ctx, add); err != nil {
		return nil, err
	}
	if err := s.outbox(ctx, add); err != nil {
		return nil, err
	}

	add("position type", true, false, map[bool]string{
		true:  "GTID: positions survive a failover",
		false: "binlog file and offset: positions are tied to this server",
	}[s.gtid])

	s.retention(vars, add)
	if err := s.savedPosition(ctx, add); err != nil {
		return nil, err
	}
	return checks, nil
}

type addFunc func(name string, ok, warn bool, detail string)

func (s *Source) privileges(ctx context.Context, add addFunc) error {
	grants, err := s.db.grants(ctx)
	if err != nil {
		add("privileges", false, false, err.Error())
		return nil
	}
	all := strings.Join(grants, "\n")
	if strings.Contains(all, "ALL PRIVILEGES ON *.*") ||
		(strings.Contains(all, "REPLICATION SLAVE") && strings.Contains(all, "REPLICATION CLIENT")) {
		add("privileges", true, false, "REPLICATION SLAVE and REPLICATION CLIENT")
		return nil
	}
	add("privileges", false, false, "the user needs REPLICATION SLAVE and REPLICATION CLIENT")
	return nil
}

func (s *Source) outbox(ctx context.Context, add addFunc) error {
	name := s.opts.outboxSchema + "." + s.opts.outboxTable
	engine, found, err := s.db.tableEngine(ctx, s.opts.outboxSchema, s.opts.outboxTable)
	if err != nil {
		return err
	}
	if !found {
		add("outbox table", false, false, name+" does not exist; run mirror init --type mysql")
		return nil
	}
	if !strings.EqualFold(engine, "InnoDB") {
		add("outbox table", false, true, name+" uses "+engine+": only InnoDB commits are bounded by transactions")
	} else {
		add("outbox table", true, false, name)
	}

	have, err := s.db.tableColumns(ctx, s.opts.outboxSchema, s.opts.outboxTable)
	if err != nil {
		return err
	}
	var missing []string
	for _, column := range s.opts.columns {
		if !slices.Contains(have, column) {
			missing = append(missing, column)
		}
	}
	slices.Sort(missing)
	if len(missing) > 0 {
		add("outbox columns", false, false, "missing "+strings.Join(missing, ", "))
	} else {
		add("outbox columns", true, false, fmt.Sprintf("%d column(s)", len(s.opts.columns)))
	}
	return nil
}

// retention warns when logs are purged soon after they are written. MySQL
// deletes them on a timer whether or not Mirror has read them.
func (s *Source) retention(vars map[string]string, add addFunc) {
	var window time.Duration
	if v, ok := vars["binlog_expire_logs_seconds"]; ok {
		n, _ := strconv.ParseInt(v, 10, 64)
		window = time.Duration(n) * time.Second
	}
	if days, ok := vars["expire_logs_days"]; ok && window == 0 {
		n, _ := strconv.ParseInt(days, 10, 64)
		window = time.Duration(n) * 24 * time.Hour
	}

	switch {
	case window == 0:
		add("binlog retention", true, false, "not time-limited by this setting (managed services set it elsewhere)")
	case window < shortRetention:
		add("binlog retention", false, true, fmt.Sprintf("%s: if Mirror is down longer than this it loses its position", window))
	default:
		add("binlog retention", true, false, window.String())
	}
}

func (s *Source) savedPosition(ctx context.Context, add addFunc) error {
	cp, ok, err := s.ckpt.Load(ctx)
	if err != nil {
		return err
	}
	if !ok {
		add("checkpoint", true, false, "none yet: the first run starts at "+s.opts.StartAt)
		return nil
	}
	if err := s.stillRetained(ctx, cp); err != nil {
		add("checkpoint", false, false, err.Error())
		return nil
	}
	add("checkpoint", true, false, "saved at "+string(cp.Position)+", still on the server")
	return nil
}
