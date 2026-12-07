package store

import (
	"context"
	"errors"
	"strings"
)

// EventType is the kind of a watch event.
type EventType uint8

// Event types.
const (
	EventPut    EventType = iota + 1 // the key was written
	EventDelete                      // the key was deleted
	EventExpire                      // the key's TTL ran out
)

func (t EventType) String() string {
	switch t {
	case EventPut:
		return "put"
	case EventDelete:
		return "delete"
	case EventExpire:
		return "expire"
	}
	return "event(?)"
}

// Event is one change to the store. Every change bumps the store revision
// by one, so the events of a store form a gapless sequence by Rev.
type Event struct {
	Type    EventType
	Key     string
	Value   []byte // EventPut
	Version uint64 // EventPut: the new version (equal to Rev)
	Rev     uint64
}

// ErrReset is returned by Watcher.Next when the watcher can no longer
// deliver a gapless sequence: it fell further behind than the event buffer,
// or the replica installed a snapshot. The caller lists again with
// ListAndWatch.
var ErrReset = errors.New("store: watch reset; list again")

// ring keeps the most recent events. Its methods other than wait are
// called with sm.mu held.
type ring struct {
	buf   []Event // circular
	start int     // index of the oldest event
	n     int
	lo    uint64        // Rev of the oldest event kept, or next Rev when empty
	epoch uint64        // bumped by resets
	ch    chan struct{} // closed and replaced when events arrive
	dirty bool
}

func newRing(size int) *ring {
	return &ring{buf: make([]Event, size), lo: 1, ch: make(chan struct{})}
}

func (r *ring) add(ev Event) {
	if r.n == len(r.buf) {
		r.start = (r.start + 1) % len(r.buf)
		r.n--
		r.lo++
	}
	r.buf[(r.start+r.n)%len(r.buf)] = ev
	r.n++
	r.dirty = true
}

func (r *ring) notify() {
	if r.dirty {
		close(r.ch)
		r.ch = make(chan struct{})
		r.dirty = false
	}
}

// resetAt drops every event and resets every watcher; the next event has
// Rev rev+1.
func (r *ring) resetAt(rev uint64) {
	r.start, r.n, r.lo = 0, 0, rev+1
	r.epoch++
	r.dirty = true
	r.notify()
}

// Watcher delivers the events after a ListAndWatch, in order and without
// gaps, for keys with its prefix.
type Watcher struct {
	sm     *sm
	prefix string
	next   uint64 // Rev of the next event to look at
	epoch  uint64
}

// Rev is the revision the watcher has delivered up to.
func (w *Watcher) Rev() uint64 { return w.next - 1 }

// maxBatch bounds the events one Next returns.
const maxBatch = 256

// Next returns the next events, waiting for at least one. It returns
// ErrReset if the watcher cannot continue (list again), or ctx.Err().
func (w *Watcher) Next(ctx context.Context) ([]Event, error) {
	for {
		s := w.sm
		s.mu.RLock()
		r := s.watch
		if r.epoch != w.epoch || w.next < r.lo {
			s.mu.RUnlock()
			return nil, ErrReset
		}
		var out []Event
		hi := r.lo + uint64(r.n) // Rev after the newest
		for w.next < hi && len(out) < maxBatch {
			ev := r.buf[(r.start+int(w.next-r.lo))%len(r.buf)]
			w.next++
			if strings.HasPrefix(ev.Key, w.prefix) {
				out = append(out, ev)
			}
		}
		ch := r.ch
		s.mu.RUnlock()
		if len(out) > 0 {
			return out, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
