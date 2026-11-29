// Package pipeline delivers events through per-aggregate lanes: events in one
// lane are sent strictly in order, lanes run in parallel across a worker pool.
package pipeline

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tomiwa-a/mirror/internal/checkpoint"
	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/failpoint"
	"github.com/tomiwa-a/mirror/internal/router"
	"github.com/tomiwa-a/mirror/internal/sink"
	"github.com/tomiwa-a/mirror/internal/source"
)

const Unrouted = "(unrouted)"

type Options struct {
	Workers     int
	QueueSize   int // events buffered per lane
	MaxBuffered int // events buffered across all lanes
}

func (o Options) withDefaults() Options {
	if o.Workers <= 0 {
		o.Workers = 8
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 1000
	}
	if o.MaxBuffered <= 0 {
		o.MaxBuffered = 10000
	}
	return o
}

type Observer interface {
	Sent(sink string, ev event.Event, took time.Duration)
	DeadLettered(sink string, ev event.Event, reason string)
}

type noopObserver struct{}

func (noopObserver) Sent(string, event.Event, time.Duration)  {}
func (noopObserver) DeadLettered(string, event.Event, string) {}

type Target struct {
	Sink  sink.Sink
	Retry sink.Retry
	Batch *Batch // set only for sinks that implement sink.BatchSender
}

type item struct {
	ev  event.Event
	seq uint64
}

type lane struct {
	key       string
	target    string
	items     []item
	scheduled bool
}

type Pipeline struct {
	opts     Options
	router   *router.Router
	targets  map[string]Target
	batchers map[string]*batcher
	store    dlq.Store
	obs      Observer
	wm       *checkpoint.Watermark[source.Position]

	mu      sync.Mutex
	lanes   map[string]*lane
	space   chan struct{}
	waiting bool

	ready chan *lane
	slots chan struct{}

	unrouted atomic.Int64

	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	failed   chan struct{}
	failOnce sync.Once
	err      error
}

// obs may be nil.
func New(opts Options, r *router.Router, targets map[string]Target, store dlq.Store, obs Observer) *Pipeline {
	opts = opts.withDefaults()
	if obs == nil {
		obs = noopObserver{}
	}
	batchers := map[string]*batcher{}
	for name, t := range targets {
		if t.Batch != nil {
			batchers[name] = &batcher{name: name, target: t, in: make(chan item, opts.MaxBuffered)}
		}
	}
	return &Pipeline{
		batchers: batchers,
		obs:      obs,
		opts:     opts,
		router:   r,
		targets:  targets,
		store:    store,
		wm:       checkpoint.New[source.Position](),
		lanes:    map[string]*lane{},
		space:    make(chan struct{}),
		ready:    make(chan *lane, opts.MaxBuffered),
		slots:    make(chan struct{}, opts.MaxBuffered),
		failed:   make(chan struct{}),
	}
}

func (p *Pipeline) Start(ctx context.Context) {
	p.ctx, p.cancel = context.WithCancel(ctx)
	for range p.opts.Workers {
		p.wg.Add(1)
		go p.worker()
	}
	for _, b := range p.batchers {
		p.wg.Add(1)
		go p.runBatcher(b)
	}
}

// Stop abandons queued events; the slot replays them on the next start.
func (p *Pipeline) Stop() {
	p.cancel()
	p.wg.Wait()
}

func (p *Pipeline) Commit(pos source.Position) { p.wm.Commit(pos) }
func (p *Pipeline) Ack() source.Position       { return p.wm.Ack() }
func (p *Pipeline) Unrouted() int64            { return p.unrouted.Load() }
func (p *Pipeline) Buffered() int              { return len(p.slots) }

func (p *Pipeline) Lanes() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.lanes)
}

func (p *Pipeline) Err() error {
	select {
	case <-p.failed:
		return p.err
	default:
		return nil
	}
}

// Submit blocks while a lane or the global buffer is full. That is the
// backpressure: the reader stops and WAL builds up in the slot.
func (p *Pipeline) Submit(ctx context.Context, ev event.Event) error {
	if err := p.Err(); err != nil {
		return err
	}

	sinks := p.router.Match(ev.Type)
	if len(sinks) == 0 {
		return p.deadLetterUnrouted(ctx, ev)
	}
	for _, name := range sinks {
		if err := p.submitTo(ctx, name, ev); err != nil {
			return err
		}
	}
	return nil
}

// Each fan-out delivery is tracked separately, so the watermark waits for all of them.
func (p *Pipeline) submitTo(ctx context.Context, name string, ev event.Event) error {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-p.failed:
		return p.err
	}

	if _, ok := p.batchers[name]; ok {
		p.submitBatched(name, ev)
		return nil
	}
	if err := p.enqueue(ctx, ev.Key+"|"+name, name, ev); err != nil {
		<-p.slots
		return err
	}
	return nil
}

func (p *Pipeline) deadLetterUnrouted(ctx context.Context, ev event.Event) error {
	p.unrouted.Add(1)
	seq := p.wm.Begin()
	err := p.store.Put(ctx, dlq.Entry{Event: ev, Sink: Unrouted, Error: "no route matches " + ev.Type})
	if err != nil {
		return fmt.Errorf("dead-letter %s: %w", ev.ID, err)
	}
	p.obs.DeadLettered(Unrouted, ev, "unrouted")
	p.wm.Done(seq)
	return nil
}

func (p *Pipeline) enqueue(ctx context.Context, key, target string, ev event.Event) error {
	for {
		p.mu.Lock()
		l, ok := p.lanes[key]
		if !ok {
			l = &lane{key: key, target: target}
			p.lanes[key] = l
		}
		if len(l.items) < p.opts.QueueSize {
			// Begin under the lock so a worker can never finish a sequence
			// before it exists, and an abandoned Submit never leaves one open.
			l.items = append(l.items, item{ev: ev, seq: p.wm.Begin()})
			if !l.scheduled {
				l.scheduled = true
				p.ready <- l
			}
			p.mu.Unlock()
			return nil
		}
		p.waiting = true
		space := p.space
		p.mu.Unlock()

		select {
		case <-space:
		case <-ctx.Done():
			return ctx.Err()
		case <-p.failed:
			return p.err
		}
	}
}

func (p *Pipeline) worker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case l := <-p.ready:
			p.runLane(l)
		}
	}
}

// A lane is on the ready queue at most once, so it never has two events in flight.
func (p *Pipeline) runLane(l *lane) {
	it := p.pop(l)
	p.process(l.target, it)
	<-p.slots

	p.mu.Lock()
	defer p.mu.Unlock()
	if len(l.items) > 0 {
		p.ready <- l
		return
	}
	l.scheduled = false
	delete(p.lanes, l.key)
}

func (p *Pipeline) pop(l *lane) item {
	p.mu.Lock()
	defer p.mu.Unlock()
	it := l.items[0]
	l.items[0] = item{}
	l.items = l.items[1:]
	if p.waiting {
		close(p.space)
		p.space = make(chan struct{})
		p.waiting = false
	}
	return it
}

func (p *Pipeline) process(name string, it item) {
	// A panicking sink must not take the process down mid-delivery: stop
	// cleanly instead, leaving the event unfinished so the slot replays it.
	defer func() {
		if r := recover(); r != nil {
			p.fail(fmt.Errorf("panic delivering %s to %s: %v", it.ev.ID, name, r))
		}
	}()

	t := p.targets[name]
	failpoint.Hit(failpoint.BeforePublish)
	res, err := sink.Deliver(p.ctx, t.Sink, t.Retry, it.ev)
	switch {
	case err == nil:
		failpoint.Hit(failpoint.AfterPublish)
		p.obs.Sent(name, it.ev, res.Took)
	case p.ctx.Err() != nil:
		return
	default:
		entry := dlq.Entry{Event: it.ev, Sink: name, Error: err.Error(), Attempts: res.Attempts}
		if perr := p.store.Put(p.ctx, entry); perr != nil {
			p.fail(fmt.Errorf("dead-letter %s: %w", it.ev.ID, perr))
			return
		}
		reason := "exhausted"
		if sink.IsPermanent(err) {
			reason = "permanent"
		}
		failpoint.Hit(failpoint.AfterDLQ)
		p.obs.DeadLettered(name, it.ev, reason)
	}
	p.wm.Done(it.seq)
}

// fail records the first fatal error. The event stays unfinished, so the
// watermark cannot pass it and nothing is lost.
func (p *Pipeline) fail(err error) {
	p.failOnce.Do(func() {
		p.err = err
		close(p.failed)
		p.cancel()
	})
}
