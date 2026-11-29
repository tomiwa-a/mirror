package checkpoint

import "sync"

// Watermark tracks events by sequence number. A commit position is
// acknowledgeable once every event submitted before it has finished. It never
// compares positions, only the order commits arrive in.
type Watermark[P any] struct {
	mu      sync.Mutex
	next    uint64
	low     uint64
	done    map[uint64]struct{}
	commits []commit[P]
	acked   P
}

type commit[P any] struct {
	boundary uint64
	pos      P
}

func New[P any]() *Watermark[P] {
	return &Watermark[P]{done: map[uint64]struct{}{}}
}

func (w *Watermark[P]) Begin() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	seq := w.next
	w.next++
	return seq
}

func (w *Watermark[P]) Done(seq uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done[seq] = struct{}{}
	for {
		if _, ok := w.done[w.low]; !ok {
			return
		}
		delete(w.done, w.low)
		w.low++
	}
}

// Commit marks a transaction boundary: everything begun so far belongs to it.
func (w *Watermark[P]) Commit(pos P) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.commits = append(w.commits, commit[P]{boundary: w.next, pos: pos})
}

func (w *Watermark[P]) Ack() P {
	w.mu.Lock()
	defer w.mu.Unlock()
	for len(w.commits) > 0 && w.commits[0].boundary <= w.low {
		w.acked = w.commits[0].pos
		w.commits = w.commits[1:]
	}
	return w.acked
}
