package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	drv "github.com/go-sql-driver/mysql"
)

// client runs the ordinary SQL Mirror needs next to the binlog stream:
// preflight, finding positions, and looking up column names.
type client struct {
	db       *sql.DB
	dsn      *drv.Config
	database string
}

type logFile struct {
	Name string
	Size int64
}

func openClient(dsn string) (*client, error) {
	cfg, err := drv.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("dsn: %w", err)
	}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	return &client{db: db, dsn: cfg, database: cfg.DBName}, nil
}

func (c *client) close() error { return c.db.Close() }

func (c *client) ping(ctx context.Context) error { return c.db.PingContext(ctx) }

// query returns every row as strings, which is all the SHOW statements need.
func (c *client) query(ctx context.Context, q string, args ...any) ([][]string, error) {
	rows, err := c.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]string
	for rows.Next() {
		raw := make([]sql.RawBytes, len(cols))
		dest := make([]any, len(cols))
		for i := range raw {
			dest[i] = &raw[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make([]string, len(cols))
		for i, b := range raw {
			row[i] = string(b)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// variable reads a global server variable; ok is false when the server has no
// such variable (MariaDB and 5.7 lack some MySQL 8 settings).
func (c *client) variable(ctx context.Context, name string) (string, bool, error) {
	rows, err := c.query(ctx, `SHOW GLOBAL VARIABLES WHERE Variable_name = ?`, name)
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return rows[0][1], true, nil
}

func (c *client) version(ctx context.Context) (version string, mariadb bool, err error) {
	rows, err := c.query(ctx, `SELECT VERSION()`)
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return rows[0][0], strings.Contains(strings.ToLower(rows[0][0]), "mariadb"), nil
}

// current returns the end of the binary log. SHOW MASTER STATUS was removed in
// MySQL 8.4, so the newer statement is tried first.
func (c *client) current(ctx context.Context) (file string, offset uint32, gtids string, err error) {
	rows, err := c.query(ctx, `SHOW BINARY LOG STATUS`)
	if err != nil {
		rows, err = c.query(ctx, `SHOW MASTER STATUS`)
	}
	if err != nil {
		return "", 0, "", err
	}
	if len(rows) == 0 || len(rows[0]) < 2 {
		return "", 0, "", errors.New("binary logging is off: the server reports no log position")
	}
	n, err := strconv.ParseUint(rows[0][1], 10, 32)
	if err != nil {
		return "", 0, "", err
	}
	if len(rows[0]) >= 5 {
		gtids = rows[0][4]
	}
	return rows[0][0], uint32(n), gtids, nil
}

func (c *client) logs(ctx context.Context) ([]logFile, error) {
	rows, err := c.query(ctx, `SHOW BINARY LOGS`)
	if err != nil {
		return nil, err
	}
	out := make([]logFile, 0, len(rows))
	for _, r := range rows {
		if len(r) < 2 {
			continue
		}
		size, _ := strconv.ParseInt(r[1], 10, 64)
		out = append(out, logFile{Name: r[0], Size: size})
	}
	return out, nil
}

func (c *client) gtidPurged(ctx context.Context) (string, error) {
	rows, err := c.query(ctx, `SELECT @@global.gtid_purged`)
	if err != nil || len(rows) == 0 {
		return "", err
	}
	return strings.ReplaceAll(rows[0][0], "\n", ""), nil
}

func (c *client) tableColumns(ctx context.Context, schema, table string) ([]string, error) {
	rows, err := c.query(ctx,
		`SELECT column_name FROM information_schema.columns
		 WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position`, schema, table)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r[0]
	}
	return out, nil
}

func (c *client) tableEngine(ctx context.Context, schema, table string) (string, bool, error) {
	rows, err := c.query(ctx,
		`SELECT engine FROM information_schema.tables WHERE table_schema = ? AND table_name = ?`, schema, table)
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return rows[0][0], true, nil
}

func (c *client) grants(ctx context.Context) ([]string, error) {
	rows, err := c.query(ctx, `SHOW GRANTS FOR CURRENT_USER()`)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = strings.ToUpper(r[0])
	}
	return out, nil
}

func (c *client) hasRows(ctx context.Context, schema, table string) (bool, error) {
	var has bool
	err := c.db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM %s.%s)", quoteIdent(schema), quoteIdent(table))).Scan(&has)
	return has, err
}

func quoteIdent(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

// splitTable accepts "schema.table", or a bare table in the DSN's database.
func splitTable(name, defaultSchema string) (schema, table string, err error) {
	parts := strings.Split(name, ".")
	switch {
	case len(parts) == 2 && parts[0] != "" && parts[1] != "":
		return parts[0], parts[1], nil
	case len(parts) == 1 && parts[0] != "" && defaultSchema != "":
		return defaultSchema, parts[0], nil
	}
	return "", "", fmt.Errorf("table %q must be schema.table", name)
}

func outboxDDL(schema, table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
	id           CHAR(36)     NOT NULL DEFAULT (UUID()),
	aggregate    VARCHAR(255) NOT NULL,
	aggregate_id VARCHAR(255) NOT NULL,
	event_type   VARCHAR(255) NOT NULL,
	payload      JSON         NOT NULL,
	created_at   TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	PRIMARY KEY (id),
	KEY created_at_idx (created_at)
) ENGINE = InnoDB`, quoteIdent(schema), quoteIdent(table))
}
