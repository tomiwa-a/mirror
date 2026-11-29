package harness

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tomiwa-a/mirror/internal/source"
	_ "github.com/tomiwa-a/mirror/internal/source/mysql"
)

// backend is the source database a node reads from.
type backend interface {
	sourceYAML(n *Node) string
	insert(t *testing.T, aggregate, id string, seq int)
	insertBatch(t *testing.T, aggregate string, count int)
	insertPayload(t *testing.T, aggregate, id, payload string)
	cleanup(n *Node)
}

type pgBackend struct {
	db  *pgx.Conn
	dsn string
}

func (b *pgBackend) sourceYAML(n *Node) string {
	return fmt.Sprintf(`source:
  postgres:
    dsn: %q
    slot: %s
    publication: mirror_pub
    tables: [public.mirror_outbox]
  outbox:
    table: public.mirror_outbox`, b.dsn, n.Slot)
}

func (b *pgBackend) insert(t *testing.T, aggregate, id string, seq int) {
	t.Helper()
	_, err := b.db.Exec(context.Background(),
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 VALUES ($1, $2, 'loan.updated', jsonb_build_object('n', $3::int))`, aggregate, id, seq)
	if err != nil {
		t.Fatal(err)
	}
}

func (b *pgBackend) insertBatch(t *testing.T, aggregate string, count int) {
	t.Helper()
	_, err := b.db.Exec(context.Background(),
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 SELECT $1, 'B' || g, 'loan.updated', jsonb_build_object('n', g) FROM generate_series(1, $2::int) g`,
		aggregate, count)
	if err != nil {
		t.Fatal(err)
	}
}

func (b *pgBackend) insertPayload(t *testing.T, aggregate, id, payload string) {
	t.Helper()
	_, err := b.db.Exec(context.Background(),
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 VALUES ($1, $2, 'loan.updated', to_jsonb($3::text))`, aggregate, id, payload)
	if err != nil {
		t.Fatal(err)
	}
}

func (b *pgBackend) cleanup(n *Node) {
	for range 20 {
		if _, err := b.db.Exec(context.Background(), `SELECT pg_drop_replication_slot($1)`, n.Slot); err == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type mysqlBackend struct {
	db  *sql.DB
	dsn string
}

func (b *mysqlBackend) sourceYAML(n *Node) string {
	return fmt.Sprintf(`source:
  mysql:
    dsn: %q
    server_id: %d
    start_at: %s
  outbox:
    table: mirror.mirror_outbox`, b.dsn, n.serverID, n.startAt)
}

func (b *mysqlBackend) insert(t *testing.T, aggregate, id string, seq int) {
	t.Helper()
	_, err := b.db.Exec(
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 VALUES (?, ?, 'loan.updated', JSON_OBJECT('n', ?))`, aggregate, id, seq)
	if err != nil {
		t.Fatal(err)
	}
}

func (b *mysqlBackend) insertBatch(t *testing.T, aggregate string, count int) {
	t.Helper()
	tx, err := b.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= count; i++ {
		if _, err := tx.Exec(
			`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
			 VALUES (?, ?, 'loan.updated', JSON_OBJECT('n', ?))`, aggregate, fmt.Sprintf("B%d", i), i); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (b *mysqlBackend) insertPayload(t *testing.T, aggregate, id, payload string) {
	t.Helper()
	_, err := b.db.Exec(
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 VALUES (?, ?, 'loan.updated', JSON_QUOTE(?))`, aggregate, id, payload)
	if err != nil {
		t.Fatal(err)
	}
}

func (b *mysqlBackend) cleanup(*Node) {}

// Exec runs SQL against the source, for tests that need to do more than insert.
func (e *Env) MySQL() *sql.DB {
	if b, ok := e.backend.(*mysqlBackend); ok {
		return b.db
	}
	return nil
}

// SetupMySQL is Setup for a MySQL source: it skips unless MYSQL_DSN is set
// (for example mirror:mirror@tcp(localhost:3307)/mirror).
func SetupMySQL(t *testing.T) *Env {
	t.Helper()
	dsn, natsURL := os.Getenv("MYSQL_DSN"), os.Getenv("NATS_URL")
	if dsn == "" || natsURL == "" {
		t.Skip("set MYSQL_DSN and NATS_URL (docker compose --profile mysql up -d mysql) to run the MySQL suites")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Tests take turns across packages: one connection holds a named lock for
	// the whole test and releases it when it closes.
	lock, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got int
	if err := lock.QueryRowContext(ctx, `SELECT GET_LOCK('mirror-tests', 600)`).Scan(&got); err != nil || got != 1 {
		t.Fatalf("could not take the test lock: %v", err)
	}
	t.Cleanup(func() { lock.Close(); db.Close() })

	reg, err := source.Lookup("mysql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Init(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "TRUNCATE TABLE mirror_outbox"); err != nil {
		t.Fatal(err)
	}
	return &Env{DSN: dsn, NATSURL: natsURL, backend: &mysqlBackend{db: db, dsn: dsn}}
}

func randomServerID() uint32 { return 10_000 + rand.Uint32N(1_000_000) }
