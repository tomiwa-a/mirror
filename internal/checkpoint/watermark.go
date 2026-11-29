// Package checkpoint decides which LSN is safe to acknowledge to Postgres.
package checkpoint

import "sync"

// Watermark tracks events by sequence number. An LSN is acknowledgeable once
// every event submitted before its commit has finished.
type Watermark struct {
	mu      sync.Mutex
	next    uint64
	low     uint64
	done    map[uint64]struct{}
	commits []commit
	acked   uint64
}

type commit struct {
	boundary uint64
	lsn      uint64
}

func New() *Watermark {
	return &Watermark{done: map[uint64]struct{}{}}
}

func (w *Watermark) Begin() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	seq := w.next
	w.next++
	return seq
}

func (w *Watermark) Done(seq uint64) {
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
func (w *Watermark) Commit(lsn uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.commits = append(w.commits, commit{boundary: w.next, lsn: lsn})
}

func (w *Watermark) Ack() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	for len(w.commits) > 0 && w.commits[0].boundary <= w.low {
		w.acked = w.commits[0].lsn
		w.commits = w.commits[1:]
	}
	return w.acked
}
