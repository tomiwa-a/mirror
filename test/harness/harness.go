// Package harness runs the real mirror binary against a real database and NATS
// for the integration and crash suites. Tests skip unless DATABASE_URL and
// NATS_URL are set (the compose stack provides both).
package harness

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

type Env struct {
	DSN     string
	NATSURL string
	DB      *pgx.Conn // the Postgres connection; nil for a MySQL source
	backend backend
}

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
	return &Env{DSN: dsn, NATSURL: natsURL, DB: db, backend: &pgBackend{db: db, dsn: dsn}}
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
	// Webhook routes everything to this URL instead of a Destination.
	Webhook string
	// Dest is where events are delivered; the default is NATS.
	Dest Destination
	// StartAt is a MySQL source's first-run position: "now" (the default) or "earliest".
	StartAt string
}

// Node is one isolated mirror deployment: its own slot and DLQ.
type Node struct {
	t          *testing.T
	env        *Env
	Slot       string
	serverID   uint32
	startAt    string
	last       *Proc // the most recently started process, for diagnostics
	Checkpoint string
	dest       Destination
	DLQ        string
	Config     string
	Metrics    string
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
		Slot: "slot_" + name, serverID: randomServerID(), startAt: cmpOr(opts.StartAt, "now"), Checkpoint: filepath.Join(dir, "checkpoint.db"),
		DLQ: filepath.Join(dir, "dlq.db"), Config: filepath.Join(dir, "mirror.yaml"),
		Metrics: "127.0.0.1:" + freePort(t),
	}

	var sink string
	if opts.Webhook != "" {
		sink = fmt.Sprintf(`  out:
    type: webhook
    url: %q
    secret: test
    timeout: 2s
    max_attempts: 1`, opts.Webhook)
	} else {
		if opts.Dest == nil {
			opts.Dest = e.NATS(t)
		}
		n.dest = opts.Dest
		sink = n.dest.SinkYAML()
	}

	cfg := fmt.Sprintf(`version: "1"
%s
sinks:
%s
routes:
  - match: { event_type: "*" }
    sink: out
checkpoint:
  interval: 100ms
  path: %s
dlq:
  path: %s
metrics:
  listen: %q
`, e.backend.sourceYAML(n), sink, n.Checkpoint, n.DLQ, n.Metrics)
	if err := os.WriteFile(n.Config, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(n.cleanup)
	return n
}

func (n *Node) cleanup() { n.env.backend.cleanup(n) }

type Proc struct {
	cmd  *exec.Cmd
	done chan struct{}
	Out  *bytes.Buffer
}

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
	n.last = p
	n.t.Cleanup(func() {
		if n.t.Failed() {
			n.t.Logf("mirror output:\n%s", out)
		}
	})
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

func (p *Proc) Stop() {
	if !p.Exited() {
		_ = p.cmd.Process.Signal(os.Interrupt)
		if !p.Wait(10 * time.Second) {
			p.Kill()
		}
	}
}

// WaitStreaming blocks until the node reports ready: the source is streaming
// and its sinks are reachable.
func (n *Node) WaitStreaming() {
	n.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if resp, err := http.Get("http://" + n.Metrics + "/readyz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			out := ""
			if n.last != nil {
				out = n.last.Out.String()
			}
			n.t.Fatalf("timed out waiting for mirror to report ready; its output:\n%s", out)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (n *Node) Insert(aggregate, id string, seq int) {
	n.t.Helper()
	n.env.backend.insert(n.t, aggregate, id, seq)
}

// InsertPayload writes one row whose payload is the given string, as a JSON string.
func (n *Node) InsertPayload(aggregate, id, payload string) {
	n.t.Helper()
	n.env.backend.insertPayload(n.t, aggregate, id, payload)
}

// InsertBatch writes count rows in a single transaction.
func (n *Node) InsertBatch(aggregate string, count int) {
	n.t.Helper()
	n.env.backend.insertBatch(n.t, aggregate, count)
}

func (n *Node) Delivered() []event.Event {
	if n.dest == nil {
		return nil
	}
	return n.dest.Delivered()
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

func cmpOr(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}
