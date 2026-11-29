// Package harness runs the real mirror binary against real Postgres and NATS
// for the integration and crash suites. Tests skip unless DATABASE_URL and
// NATS_URL are set (the compose stack provides both).
package harness

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

type Env struct {
	DSN     string
	NATSURL string
	DB      *pgx.Conn
}

// Setup returns a clean outbox and a query connection, or skips the test.
func Setup(t *testing.T) *Env {
	t.Helper()
	dsn, natsURL := os.Getenv("DATABASE_URL"), os.Getenv("NATS_URL")
	if dsn == "" || natsURL == "" {
		t.Skip("set DATABASE_URL and NATS_URL (make up) to run integration tests")
	}

	ctx := context.Background()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close(ctx) })

	// All suites share one outbox table, so tests take turns, across packages
	// and processes. The lock is released when this connection closes.
	if _, err := db.Exec(ctx, `SELECT pg_advisory_lock(727274)`); err != nil {
		t.Fatal(err)
	}

	client, err := postgres.Connect(ctx, postgres.Config{
		DSN: dsn, Publication: "mirror_pub", OutboxTable: "public.mirror_outbox", Columns: config.DefaultColumns(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(ctx)
	if err := client.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "TRUNCATE mirror_outbox"); err != nil {
		t.Fatal(err)
	}
	return &Env{DSN: dsn, NATSURL: natsURL, DB: db}
}

var (
	buildOnce sync.Once
	binary    string
	buildErr  error
)

func Binary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		_, file, _, _ := runtime.Caller(0)
		root := filepath.Join(filepath.Dir(file), "..", "..")
		dir, err := os.MkdirTemp("", "mirror-bin")
		if err != nil {
			buildErr = err
			return
		}
		binary = filepath.Join(dir, "mirror")
		cmd := exec.Command("go", "build", "-o", binary, "./cmd/mirror")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binary
}

type NodeOpts struct {
	// Webhook routes everything to this URL instead of NATS.
	Webhook string
}

// Node is one isolated mirror deployment: its own slot, stream and DLQ.
type Node struct {
	t       *testing.T
	env     *Env
	Slot    string
	Stream  string
	Prefix  string
	DLQ     string
	Config  string
	Metrics string
}

func randomName() string {
	b := make([]byte, 4)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
}

func (e *Env) NewNode(t *testing.T, opts NodeOpts) *Node {
	t.Helper()
	name := randomName()
	dir := t.TempDir()
	n := &Node{
		t: t, env: e,
		Slot: "slot_" + name, Stream: "S" + name, Prefix: "p" + name,
		DLQ: filepath.Join(dir, "dlq.db"), Config: filepath.Join(dir, "mirror.yaml"),
		Metrics: "127.0.0.1:" + freePort(t),
	}

	sink := fmt.Sprintf(`  out:
    type: nats
    url: %q
    stream: %s
    subject_prefix: %s
    duplicate_window: 100ms`, e.NATSURL, n.Stream, n.Prefix)
	if opts.Webhook != "" {
		sink = fmt.Sprintf(`  out:
    type: webhook
    url: %q
    secret: test
    timeout: 2s
    max_attempts: 1`, opts.Webhook)
	}

	cfg := fmt.Sprintf(`version: "1"
source:
  postgres:
    dsn: %q
    slot: %s
    publication: mirror_pub
    tables: [public.mirror_outbox]
  outbox:
    table: public.mirror_outbox
sinks:
%s
routes:
  - match: { event_type: "*" }
    sink: out
checkpoint:
  interval: 100ms
dlq:
  path: %s
metrics:
  listen: %q
`, e.DSN, n.Slot, sink, n.DLQ, n.Metrics)
	if err := os.WriteFile(n.Config, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(n.cleanup)
	return n
}

func (n *Node) cleanup() {
	ctx := context.Background()
	for range 20 {
		if _, err := n.env.DB.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, n.Slot); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if nc, err := nats.Connect(n.env.NATSURL); err == nil {
		if js, err := jetstream.New(nc); err == nil {
			_ = js.DeleteStream(ctx, n.Stream)
		}
		nc.Close()
	}
}

type Proc struct {
	cmd  *exec.Cmd
	done chan struct{}
	Out  *bytes.Buffer
}

// Start runs `mirror run`. failpoint, if set, is passed as MIRROR_FAILPOINT.
func (n *Node) Start(failpoint string, args ...string) *Proc {
	n.t.Helper()
	cmd := exec.Command(Binary(n.t), append([]string{"run", "-c", n.Config}, args...)...)
	cmd.Env = os.Environ()
	if failpoint != "" {
		cmd.Env = append(cmd.Env, "MIRROR_FAILPOINT="+failpoint)
	}
	out := &bytes.Buffer{}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		n.t.Fatal(err)
	}

	p := &Proc{cmd: cmd, done: make(chan struct{}), Out: out}
	go func() { cmd.Wait(); close(p.done) }()
	n.t.Cleanup(func() { p.Kill() })
	return p
}

func (p *Proc) Exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *Proc) Wait(timeout time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Killed reports whether the process died from SIGKILL.
func (p *Proc) Killed() bool {
	ws, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

func (p *Proc) ExitCode() int { return p.cmd.ProcessState.ExitCode() }

func (p *Proc) Kill() {
	if !p.Exited() {
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

// Stop asks for a graceful shutdown.
func (p *Proc) Stop() {
	if !p.Exited() {
		_ = p.cmd.Process.Signal(os.Interrupt)
		if !p.Wait(10 * time.Second) {
			p.Kill()
		}
	}
}

// WaitStreaming blocks until the node's slot has a consumer attached.
func (n *Node) WaitStreaming() {
	n.t.Helper()
	Eventually(n.t, 20*time.Second, "slot to become active", func() bool {
		var active bool
		err := n.env.DB.QueryRow(context.Background(),
			`SELECT active FROM pg_replication_slots WHERE slot_name = $1`, n.Slot).Scan(&active)
		return err == nil && active
	})
}

func (n *Node) Insert(aggregate, id string, seq int) {
	n.t.Helper()
	_, err := n.env.DB.Exec(context.Background(),
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 VALUES ($1, $2, 'loan.updated', jsonb_build_object('n', $3::int))`, aggregate, id, seq)
	if err != nil {
		n.t.Fatal(err)
	}
}

// InsertBatch writes count rows in a single transaction.
func (n *Node) InsertBatch(aggregate string, count int) {
	n.t.Helper()
	_, err := n.env.DB.Exec(context.Background(),
		`INSERT INTO mirror_outbox (aggregate, aggregate_id, event_type, payload)
		 SELECT $1, 'B' || g, 'loan.updated', jsonb_build_object('n', g) FROM generate_series(1, $2::int) g`,
		aggregate, count)
	if err != nil {
		n.t.Fatal(err)
	}
}

// Delivered returns every message currently in the node's stream.
func (n *Node) Delivered() []event.Event {
	n.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	nc, err := nats.Connect(n.env.NATSURL)
	if err != nil {
		n.t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)

	stream, err := js.Stream(ctx, n.Stream)
	if err != nil {
		return nil
	}
	info, err := stream.Info(ctx)
	if err != nil || info.State.Msgs == 0 {
		return nil
	}
	cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		n.t.Fatal(err)
	}
	batch, err := cons.Fetch(int(info.State.Msgs), jetstream.FetchMaxWait(5*time.Second))
	if err != nil {
		n.t.Fatal(err)
	}

	var out []event.Event
	for msg := range batch.Messages() {
		var ev event.Event
		if err := json.Unmarshal(msg.Data(), &ev); err != nil {
			n.t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func Unique(events []event.Event) map[string]event.Event {
	out := make(map[string]event.Event, len(events))
	for _, ev := range events {
		out[ev.ID] = ev
	}
	return out
}

func Eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
