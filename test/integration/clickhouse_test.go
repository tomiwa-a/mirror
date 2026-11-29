package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/test/harness"
)

// One event in a group can never be stored. It must end up alone in the
// dead-letter store while its neighbours land.
func TestClickHouseIsolatesAPoisonEvent(t *testing.T) {
	env := harness.Setup(t)
	dest := env.ClickHouseBatch(t, 4, "100ms")
	node := env.NewNode(t, harness.NodeOpts{Dest: dest})
	proc := node.Start("")
	defer proc.Stop()
	node.WaitStreaming()

	const good = 11
	for i := 1; i <= 5; i++ {
		node.Insert("loan", fmt.Sprintf("G%d", i), i)
	}
	node.InsertPayload("loan", "POISON", strings.Repeat("x", 2<<20))
	for i := 6; i <= good; i++ {
		node.Insert("loan", fmt.Sprintf("G%d", i), i)
	}

	harness.Eventually(t, 30*time.Second, "the good events to land", func() bool {
		return len(harness.Unique(node.Delivered())) == good
	})
	harness.Eventually(t, 10*time.Second, "the poison event to be dead-lettered", func() bool {
		store, err := dlq.Open(node.DLQ)
		if err != nil {
			return false
		}
		defer store.Close()
		entries, _ := store.List(context.Background(), "")
		return len(entries) == 1 && entries[0].Event.AggregateID == "POISON"
	})
}

// A thousand events written together reach ClickHouse as one insert, which
// ClickHouse's own query log confirms.
func TestClickHouseTakesAThousandEventsInOneInsert(t *testing.T) {
	env := harness.Setup(t)
	dest := env.ClickHouseBatch(t, 1000, "3s")
	node := env.NewNode(t, harness.NodeOpts{Dest: dest})
	proc := node.Start("")
	defer proc.Stop()
	node.WaitStreaming()

	node.InsertBatch("loan", 1000)
	harness.Eventually(t, 30*time.Second, "all events to land", func() bool {
		return len(harness.Unique(node.Delivered())) == 1000
	})

	conn := dest.Conn()
	defer conn.Close()
	ctx := context.Background()
	if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatal(err)
	}
	var inserts uint64
	err := conn.QueryRow(ctx, `
		SELECT count() FROM system.query_log
		WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND written_rows = 1000
		  AND has(tables, currentDatabase() || '.' || ?)`, dest.Table()).Scan(&inserts)
	if err != nil {
		t.Fatal(err)
	}
	if inserts != 1 {
		t.Fatalf("%d inserts of 1000 rows in the query log, want exactly 1", inserts)
	}
}
