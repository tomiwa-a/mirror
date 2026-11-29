package integration

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/test/harness"
)

func TestMySQLOrderingAndNoGaps(t *testing.T) { orderingScenario(t, harness.SetupMySQL(t)) }

func TestMySQLRefusesNonEmptyOutboxWithoutConsent(t *testing.T) {
	env := harness.SetupMySQL(t)
	node := env.NewNode(t, harness.NodeOpts{})
	node.Insert("loan", "L1", 1)

	proc := node.Start("")
	if !proc.Wait(15 * time.Second) {
		proc.Kill()
		t.Fatal("mirror started despite unpublished rows")
	}
	if proc.ExitCode() == 0 || !strings.Contains(proc.Out.String(), "--i-understand") {
		t.Fatalf("exit %d, output:\n%s", proc.ExitCode(), proc.Out)
	}

	consenting := node.Start("", "--i-understand")
	defer consenting.Stop()
	node.WaitStreaming()
}

func rootDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("MYSQL_ROOT_DSN")
	if dsn == "" {
		t.Skip("set MYSQL_ROOT_DSN (for example root:mirror@tcp(localhost:3307)/mirror) for tests that purge logs or kill connections")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// purgeLogs rotates the binary log and deletes every older file.
func purgeLogs(t *testing.T, root *sql.DB) {
	t.Helper()
	var file, ignored string
	var pos int
	if _, err := root.Exec("FLUSH BINARY LOGS"); err != nil {
		t.Fatal(err)
	}
	if err := root.QueryRow("SHOW BINARY LOG STATUS").Scan(&file, &pos, &ignored, &ignored, &ignored); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Exec(fmt.Sprintf("PURGE BINARY LOGS TO '%s'", file)); err != nil {
		t.Fatal(err)
	}
}

// TestMySQLRefusesAPurgedPosition stops mirror, lets the server purge the log
// it had not finished reading, and expects mirror to refuse to start rather
// than silently skip those events.
func TestMySQLRefusesAPurgedPosition(t *testing.T) {
	env := harness.SetupMySQL(t)
	root := rootDB(t)
	node := env.NewNode(t, harness.NodeOpts{})

	first := node.Start("")
	node.WaitStreaming()
	node.Insert("loan", "L1", 1)
	harness.Eventually(t, 20*time.Second, "the first event", func() bool { return len(node.Delivered()) == 1 })
	first.Stop()

	node.Insert("loan", "L2", 2) // committed after the saved position
	purgeLogs(t, root)

	second := node.Start("")
	if !second.Wait(20 * time.Second) {
		second.Kill()
		t.Fatalf("mirror kept running over a purged position\n%s", second.Out)
	}
	out := second.Out.String()
	if second.ExitCode() == 0 || !strings.Contains(out, "purged") {
		t.Fatalf("exit %d, output:\n%s", second.ExitCode(), out)
	}
}

// TestMySQLRecoversFromALostCheckpoint deletes the checkpoint, as a lost
// volume would, then restarts from the oldest retained log. Nothing is lost;
// events already delivered arrive again.
func TestMySQLRecoversFromALostCheckpoint(t *testing.T) {
	env := harness.SetupMySQL(t)
	// Start from a trimmed log, so "earliest" is this test's own events and
	// not every row earlier runs ever wrote.
	purgeLogs(t, rootDB(t))
	dest := env.NATS(t)
	// Replaying from the earliest log also replays earlier runs' rows, so this
	// run's events need a name no other run has used.
	agg := fmt.Sprintf("lost-%d", time.Now().UnixNano())

	before := env.NewNode(t, harness.NodeOpts{Dest: dest})
	proc := before.Start("")
	before.WaitStreaming()
	for i := 1; i <= 3; i++ {
		before.Insert(agg, fmt.Sprintf("L%d", i), i)
	}
	harness.Eventually(t, 20*time.Second, "the first three events", func() bool { return countAggregate(before, agg) >= 3 })
	proc.Stop()

	// The old node's checkpoint is gone; a fresh node stands in for it.
	after := env.NewNode(t, harness.NodeOpts{Dest: dest, StartAt: "earliest"})
	after.Insert(agg, "L4", 4)
	after.Insert(agg, "L5", 5)

	recovered := after.Start("", "--i-understand")
	defer recovered.Stop()

	// The three events delivered earlier are published again with the same ids,
	// and JetStream drops them as duplicates, so the stream ends with exactly
	// five: the replay lost nothing and invented nothing.
	harness.Eventually(t, 40*time.Second, "the replayed and new events", func() bool { return countAggregate(after, agg) >= 5 })
	time.Sleep(time.Second)

	seen := map[string]bool{}
	for _, ev := range after.Delivered() {
		if ev.Aggregate == agg {
			seen[ev.ID] = true
		}
	}
	if len(seen) != 5 || countAggregate(after, agg) != 5 {
		t.Fatalf("%d distinct events in %d messages, want 5 in 5", len(seen), countAggregate(after, agg))
	}
}

func countAggregate(n *harness.Node, aggregate string) int {
	count := 0
	for _, ev := range n.Delivered() {
		if ev.Aggregate == aggregate {
			count++
		}
	}
	return count
}

func TestMySQLReconnectsAfterConnectionLoss(t *testing.T) {
	env := harness.SetupMySQL(t)
	root := rootDB(t)
	node := env.NewNode(t, harness.NodeOpts{})
	proc := node.Start("")
	defer proc.Stop()
	node.WaitStreaming()

	node.Insert("loan", "L1", 1)
	harness.Eventually(t, 20*time.Second, "first event", func() bool { return len(node.Delivered()) == 1 })

	rows, err := root.Query(`SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%' AND USER = 'mirror'`)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) == 0 {
		t.Fatal("no binlog connection to kill")
	}
	for _, id := range ids {
		if _, err := root.Exec(fmt.Sprintf("KILL %d", id)); err != nil {
			t.Fatal(err)
		}
	}
	node.Insert("loan", "L1", 2)

	harness.Eventually(t, 40*time.Second, "event after reconnect", func() bool {
		return len(harness.Unique(node.Delivered())) == 2
	})
	if proc.Exited() {
		t.Fatalf("mirror exited instead of reconnecting:\n%s", proc.Out)
	}
}
