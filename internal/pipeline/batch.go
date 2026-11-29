package pipeline

import (
	"fmt"
	"time"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/failpoint"
	"github.com/tomiwa-a/mirror/internal/sink"
)

// Batch makes a sink receive groups of events instead of one at a time. A
// group is sent when it reaches Size or Interval after its first event, so
// ordering across aggregates is not kept for such a sink.
type Batch struct {
	Size     int
	Interval time.Duration
}

// BatchObserver is an optional extension of Observer.
type BatchObserver interface {
	Batch(sink string, size int, full bool, took time.Duration)
}

type batcher struct {
	name   string
	target Target
	// Sized to the global buffer: every queued item holds a buffer slot, so a
	// send never blocks.
	in chan item
}

func (p *Pipeline) submitBatched(name string, ev event.Event) {
	// Begin before the send so a flush can never finish a sequence that does not exist yet.
	p.batchers[name].in <- item{ev: ev, seq: p.wm.Begin()}
}

func (p *Pipeline) runBatcher(b *batcher) {
	defer p.wg.Done()
	for {
		var group []item
		select {
		case <-p.ctx.Done():
			return
		case it := <-b.in:
			group = append(group, it)
		}

		full := true
		timer := time.NewTimer(b.target.Batch.Interval)
	collect:
		for len(group) < b.target.Batch.Size {
			select {
			case it := <-b.in:
				group = append(group, it)
			case <-timer.C:
				full = false
				break collect
			case <-p.ctx.Done():
				timer.Stop()
				return
			}
		}
		timer.Stop()

		p.flush(b, group, full)
	}
}

func (p *Pipeline) flush(b *batcher, group []item, full bool) {
	defer func() {
		if r := recover(); r != nil {
			p.fail(fmt.Errorf("panic delivering a batch to %s: %v", b.name, r))
		}
	}()

	started := time.Now()
	failpoint.Hit(failpoint.BeforePublish)
	p.sendGroup(b, group)
	if o, ok := p.obs.(BatchObserver); ok && p.ctx.Err() == nil {
		o.Batch(b.name, len(group), full, time.Since(started))
	}
}

// sendGroup retries a failed group whole. When the sink says the group can
// never be accepted it halves it, so one bad event ends up alone in the
// dead-letter store instead of taking its neighbours with it.
func (p *Pipeline) sendGroup(b *batcher, group []item) {
	events := make([]event.Event, len(group))
	for i, it := range group {
		events[i] = it.ev
	}

	res, err := sink.DeliverBatch(p.ctx, b.target.Sink.(sink.BatchSender), b.target.Retry, events)
	switch {
	case err == nil:
		failpoint.Hit(failpoint.AfterPublish)
		for _, it := range group {
			p.obs.Sent(b.name, it.ev, res.Took)
		}
	case p.ctx.Err() != nil:
		return
	case sink.IsPermanent(err) && len(group) > 1:
		mid := len(group) / 2
		p.sendGroup(b, group[:mid])
		p.sendGroup(b, group[mid:])
		return
	default:
		reason := "exhausted"
		if sink.IsPermanent(err) {
			reason = "permanent"
		}
		for _, it := range group {
			entry := dlq.Entry{Event: it.ev, Sink: b.name, Error: err.Error(), Attempts: res.Attempts}
			if perr := p.store.Put(p.ctx, entry); perr != nil {
				p.fail(fmt.Errorf("dead-letter %s: %w", it.ev.ID, perr))
				return
			}
			failpoint.Hit(failpoint.AfterDLQ)
			p.obs.DeadLettered(b.name, it.ev, reason)
		}
	}

	for _, it := range group {
		p.wm.Done(it.seq)
		<-p.slots
	}
}
