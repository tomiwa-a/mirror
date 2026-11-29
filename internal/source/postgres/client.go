package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tomiwa-a/mirror/internal/outbox"
)

type Config struct {
	DSN         string
	Slot        string
	Publication string
	Tables      []string
	OutboxTable string
	Columns     map[string]string
	StartAt     string

	// StatusInterval is how often the reader confirms its position.
	StatusInterval time.Duration
}

type Client struct {
	cfg  Config
	db   *pgx.Conn
	repl *pgconn.PgConn
}

func Connect(ctx context.Context, cfg Config) (*Client, error) {
	db, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	return &Client{cfg: cfg, db: db}, nil
}

// replication opens the second connection the logical protocol needs. It is
// lazy so that init works for a role without REPLICATION.
func (c *Client) replication(ctx context.Context) (*pgconn.PgConn, error) {
	if c.repl != nil {
		return c.repl, nil
	}

	cfg, err := pgconn.ParseConfig(c.cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.RuntimeParams["replication"] = "database"
	cfg.RuntimeParams["application_name"] = "mirror"

	repl, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect replication: %w", err)
	}
	c.repl = repl
	return repl, nil
}

func (c *Client) Close(ctx context.Context) error {
	if c.repl != nil {
		_ = c.repl.Close(ctx)
	}
	if c.db != nil {
		return c.db.Close(ctx)
	}
	return nil
}

func (c *Client) Init(ctx context.Context) error {
	if _, err := c.db.Exec(ctx, outbox.DDL(c.cfg.OutboxTable)); err != nil {
		return fmt.Errorf("create outbox: %w", err)
	}
	return c.ensurePublication(ctx)
}

func (c *Client) ensurePublication(ctx context.Context) error {
	var exists bool
	err := c.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`,
		c.cfg.Publication).Scan(&exists)
	if err != nil {
		return err
	}

	if !exists {
		_, err := c.db.Exec(ctx, fmt.Sprintf(
			`CREATE PUBLICATION %s FOR TABLE %s`,
			outbox.QuoteIdent(c.cfg.Publication),
			outbox.QuoteIdent(c.cfg.OutboxTable)))
		return err
	}

	published, _, err := c.publicationTables(ctx)
	if err != nil {
		return err
	}
	if !published[c.cfg.OutboxTable] {
		return fmt.Errorf("publication %s exists but does not include %s; add it with ALTER PUBLICATION",
			c.cfg.Publication, c.cfg.OutboxTable)
	}
	return nil
}

func splitTable(name string) (string, string) {
	parts := strings.SplitN(name, ".", 2)
	if len(parts) == 1 {
		return "public", parts[0]
	}
	return parts[0], parts[1]
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func (c *Client) publicationTables(ctx context.Context) (map[string]bool, bool, error) {
	var allTables bool
	if err := c.db.QueryRow(ctx,
		`SELECT puballtables FROM pg_publication WHERE pubname = $1`,
		c.cfg.Publication).Scan(&allTables); err != nil {
		return nil, false, err
	}

	published := map[string]bool{}
	rows, err := c.db.Query(ctx,
		`SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = $1`,
		c.cfg.Publication)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, false, err
		}
		published[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return published, allTables, nil
}
