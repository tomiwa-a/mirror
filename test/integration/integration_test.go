// Package integration runs mirror against real Postgres and NATS JetStream.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/event"
	natssink "github.com/tomiwa-a/mirror/internal/sink/nats"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
	"github.com/tomiwa-a/mirror/test/harness"
)

// TestOrderingAndNoGaps inserts events for several aggregates in random
// interleaving and asserts each aggregate arrives complete and in order.
func TestOrderingAndNoGaps(t *testing.T) {
	env := harness.Setup(t)
	node := env.NewNode(t, harness.NodeOpts{})
	proc := node.Start("")
	defer proc.Stop()
	node.WaitStreaming()

	const aggregates, perAggregate = 7, 40
	next := make([]int, aggregates)
	for range aggregates * perAggregate {
		var a int
		for { // pick a random aggregate that still has events left
			if a = rand.IntN(aggregates); next[a] < perAggregate {
				break
			}
		}
		next[a]++
		node.Insert("loan", fmt.Sprintf("A%d", a), next[a])
	}

	harness.Eventually(t, 30*time.Second, "all events", func() bool {
		return len(harness.Unique(node.Delivered())) == aggregates*perAggregate
	})

	last := map[string]int{}
	for _, ev := range node.Delivered() {
		var p struct{ N int }
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.N != last[ev.Key]+1 {
			t.Fatalf("%s: got n=%d after n=%d (gap or reorder)", ev.Key, p.N, last[ev.Key])
		}
		last[ev.Key] = p.N
	}
}

func TestSlotIsCreatedOnFirstRunAndReused(t *testing.T) {
	env := harness.Setup(t)
	node := env.NewNode(t, harness.NodeOpts{})
	ctx := context.Background()

	client, err := postgres.Connect(ctx, postgres.Config{
		DSN: env.DSN, Slot: node.Slot, Publication: "mirror_pub",
		OutboxTable: "public.mirror_outbox", Columns: config.DefaultColumns(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(ctx)

	if stats, _ := client.SlotStats(ctx); stats.Exists {
		t.Fatal("slot exists before first run")
	}
	first, err := client.EnsureSlot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.EnsureSlot(ctx)
	if err != nil || second != first {
		t.Fatalf("second EnsureSlot = %s, %v; want %s", second, err, first)
	}
}

func TestRefusesNonEmptyOutboxWithoutConsent(t *testing.T) {
	env := harness.Setup(t)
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

// TestReconnectsAfterConnectionLoss kills the walsender and expects mirror to
// resume on its own and deliver what was written meanwhile.
func TestReconnectsAfterConnectionLoss(t *testing.T) {
	env := harness.Setup(t)
	node := env.NewNode(t, harness.NodeOpts{})
	proc := node.Start("")
	defer proc.Stop()
	node.WaitStreaming()

	node.Insert("loan", "L1", 1)
	harness.Eventually(t, 15*time.Second, "first event", func() bool { return len(node.Delivered()) == 1 })

	if _, err := env.DB.Exec(context.Background(),
		`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1`, node.Slot); err != nil {
		t.Fatal(err)
	}
	node.Insert("loan", "L1", 2)

	harness.Eventually(t, 30*time.Second, "event after reconnect", func() bool {
		return len(harness.Unique(node.Delivered())) == 2
	})
	if proc.Exited() {
		t.Fatalf("mirror exited instead of reconnecting:\n%s", proc.Out)
	}
}

// TestDedupeWindow shows why duplicate_window must exceed worst-case downtime:
// the same event id is dropped inside the window and delivered again after it.
func TestDedupeWindow(t *testing.T) {
	env := harness.Setup(t)
	ctx := context.Background()
	ev := event.Event{ID: "same-id", Type: "loan.approved", Key: "loan:1"}

	count := func(window time.Duration, pause time.Duration) int {
		name := "D" + fmt.Sprint(time.Now().UnixNano())
		s, err := natssink.New(ctx, natssink.Config{
			Name: "n", URL: env.NATSURL, Stream: name, SubjectPrefix: strings.ToLower(name), DuplicateWindow: window,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		nc, _ := natsgo.Connect(env.NATSURL)
		defer nc.Close()
		js, _ := jetstream.New(nc)
		defer js.DeleteStream(ctx, name)

		for range 2 {
			if err := s.Send(ctx, ev); err != nil {
				t.Fatal(err)
			}
			time.Sleep(pause)
		}
		stream, _ := js.Stream(ctx, name)
		info, _ := stream.Info(ctx)
		return int(info.State.Msgs)
	}

	if got := count(time.Hour, 200*time.Millisecond); got != 1 {
		t.Errorf("inside the window: %d messages, want 1", got)
	}
	if got := count(100*time.Millisecond, 400*time.Millisecond); got != 2 {
		t.Errorf("after the window: %d messages, want 2", got)
	}
}
