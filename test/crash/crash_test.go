// Package crash kills mirror with SIGKILL at four points in the delivery path
// and asserts that no event is lost after a restart.
package crash

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/failpoint"
	"github.com/tomiwa-a/mirror/test/harness"
)

const total = 20

// TestCrashAtEveryPoint runs every injection point against every destination
// that is available. Duplicates are allowed and counted; loss is not.
func TestCrashAtEveryPoint(t *testing.T) {
	destinations := []struct {
		name string
		open func(*harness.Env, *testing.T) harness.Destination
	}{
		{"nats", (*harness.Env).NATS},
		{"kafka", (*harness.Env).Kafka},
		{"sqs", (*harness.Env).SQS},
		{"clickhouse", (*harness.Env).ClickHouse},
	}
	points := []struct {
		name  string
		point string
		batch bool
	}{
		{"before publish", failpoint.BeforePublish + ":5", false},
		{"after publish before ack", failpoint.AfterPublish + ":5", false},
		{"mid transaction", failpoint.MidTransaction + ":5", true},
	}

	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) {
			for _, dest := range destinations {
				t.Run(dest.name, func(t *testing.T) {
					for _, tt := range points {
						t.Run(tt.name, func(t *testing.T) {
							env := src.setup(t)
							node := env.NewNode(t, harness.NodeOpts{Dest: dest.open(env, t)})
							crashAndRecover(t, node, tt.point, tt.batch)
						})
					}
				})
			}
		})
	}
}

var sources = []struct {
	name  string
	setup func(*testing.T) *harness.Env
}{
	{"postgres", harness.Setup},
	{"mysql", harness.SetupMySQL},
}

func crashAndRecover(t *testing.T, node *harness.Node, point string, batch bool) {
	crashing := node.Start(point)
	node.WaitStreaming()

	if batch {
		node.InsertBatch("loan", total)
	} else {
		for i := 1; i <= total; i++ {
			node.Insert("loan", "L1", i)
		}
	}

	if !crashing.Wait(20 * time.Second) {
		t.Fatalf("mirror never reached the failpoint\n%s", crashing.Out)
	}
	if !crashing.Killed() {
		t.Fatalf("mirror exited without SIGKILL (code %d)\n%s", crashing.ExitCode(), crashing.Out)
	}
	t.Logf("killed after delivering %d of %d", len(node.Delivered()), total)

	// Outlast NATS's dedupe window so redelivery stays visible.
	time.Sleep(300 * time.Millisecond)

	restarted := node.Start("")
	defer restarted.Stop()

	harness.Eventually(t, 30*time.Second, "every event to be delivered", func() bool {
		return len(harness.Unique(node.Delivered())) == total
	})

	delivered := node.Delivered()
	t.Logf("delivered %d messages for %d events: %d duplicates", len(delivered), total, len(delivered)-total)
}

// TestCrashAfterDeadLetter kills mirror after an event is written to the
// dead-letter store but before the watermark moves. Replay must not lose the
// event or duplicate its dead-letter entry.
func TestCrashAfterDeadLetter(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest) // permanent: straight to the DLQ
	}))
	defer srv.Close()

	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) {
			crashAfterDeadLetter(t, src.setup(t), srv.URL, &hits)
		})
	}
}

func crashAfterDeadLetter(t *testing.T, env *harness.Env, webhook string, hits *atomic.Int64) {
	hits.Store(0)
	node := env.NewNode(t, harness.NodeOpts{Webhook: webhook})

	crashing := node.Start(failpoint.AfterDLQ + ":5")
	node.WaitStreaming()
	for i := 1; i <= total; i++ {
		node.Insert("loan", "L1", i)
	}

	if !crashing.Wait(20*time.Second) || !crashing.Killed() {
		t.Fatalf("mirror did not die from SIGKILL\n%s", crashing.Out)
	}

	restarted := node.Start("")
	defer restarted.Stop()

	count := func() int {
		store, err := dlq.Open(node.DLQ)
		if err != nil {
			return -1
		}
		defer store.Close()
		entries, _ := store.List(context.Background(), "")
		return len(entries)
	}
	harness.Eventually(t, 30*time.Second, "every event to be dead-lettered", func() bool { return count() == total })

	t.Logf("%d dead letters; endpoint was contacted %d times (%d redundant)", total, hits.Load(), int(hits.Load())-total)
}
