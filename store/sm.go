package store

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
)

// The replicated state machine.
//
// Time. Replicas never read their clocks while applying: expiry follows a
// log time, which advances only through Advance entries. An Advance carries
// the time sequence it was measured against and applies only if that is
// still the current sequence; every applied Advance bumps the sequence, so
// at most one Advance per sequence applies however many replicas propose
// one. A proposer measures Delta on its own monotonic clock from the moment
// it applied (or restored) the state that set the current sequence; that
// moment is after every earlier entry was decided, so the sum of applied
// Deltas between two entries never exceeds the real time between them.
//
// A TTL is armed, not when its write applies, but at the next applied
// Advance, after that Advance's Delta: its expiry is the log time then plus
// the TTL. The Delta of the arming Advance may cover time before the write
// (an idle hour, say), but it is added before arming, so it cannot count
// against the key. Every later Delta was measured from a moment after the
// write applied. Hence a key never expires before its TTL has elapsed on
// the writer's clock (up to the rate skew between clocks); there is no upper
// bound, since expiry waits for Advances.
//
// The sequence also bumps when the first TTL appears while none is pending
// or armed. Proposers stop proposing while there is nothing to expire, and
// the bump gives every replica a fresh, common starting point.
//
// Due keys expire in (expiry, key) order, at most maxExpire per Advance.

// Result of a write, returned by Put, Delete and Touch.
type Result struct {
	// OK: the condition held and the write took effect.
	OK bool
	// Found: the key existed when the write was evaluated.
	Found bool
	// Rev is the store revision after the write (when OK) or at its
	// evaluation (when not).
	Rev uint64
	// Version is the key's version after the write (when OK), or its
	// version at evaluation (when not; 0 if absent). A deleted key has
	// version 0.
	Version uint64
}

// KV is a key with its value and version.
type KV struct {
	Key     string
	Value   []byte
	Version uint64
	// TTL reports whether the key will expire.
	TTL bool
}

// advanced is the result of an Advance entry.
type advanced struct {
	applied bool
	expired int
}

type entry struct {
	value   []byte
	version uint64 // revision of the last put
	expiry  uint64 // armed log-time expiry, ms; 0: none
	ttl     uint64 // pending TTL, armed at the next Advance; 0: none
}

type expItem struct {
	at  uint64
	key string
}

type expHeap []expItem

func (h expHeap) Len() int { return len(h) }
func (h expHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].key < h[j].key
}
func (h expHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *expHeap) Push(x any)   { *h = append(*h, x.(expItem)) }
func (h *expHeap) Pop() any {
	old := *h
	it := old[len(old)-1]
	*h = old[:len(old)-1]
	return it
}

// bug selects a deliberately broken variant, so the model tests can show
// they catch it.
type bug uint8

const (
	bugNone       bug = iota
	bugArmAtWrite     // arm a TTL when it is written, not at the next Advance
	bugNoSeq          // apply every Advance, whatever its sequence
)

// sm is the state machine. Apply, Snapshot and Restore are called by the
// node; reads come from any goroutine.
type sm struct {
	bug       bug // canaries for the model tests; zero in production
	maxExpire int
	clock     func() time.Duration // local monotonic clock; not replicated

	mu      sync.RWMutex
	rev     uint64
	now     uint64 // log time, ms
	timeSeq uint64
	keys    map[string]*entry
	exp     expHeap             // armed expiries; stale items are skipped
	pending map[string]struct{} // keys with a pending TTL
	armed   int                 // keys with expiry != 0

	// seqAt is when this replica applied the entry that set timeSeq.
	seqAt time.Duration
	watch *ring
}

func newSM(maxExpire, watchSize int, clock func() time.Duration) *sm {
	s := &sm{maxExpire: maxExpire, clock: clock, watch: newRing(watchSize)}
	s.reset()
	return s
}

func (s *sm) reset() {
	s.rev, s.now, s.timeSeq = 0, 0, 0
	s.keys = map[string]*entry{}
	s.exp = nil
	s.pending = map[string]struct{}{}
	s.armed = 0
	s.seqAt = s.clock()
}

// Apply implements node.StateMachine.
func (s *sm) Apply(e quepaxa.CommittedEntry) any {
	o, err := decodeOp(e.Entry.Data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.watch.notify()
	return s.apply(&o)
}

func (s *sm) apply(o *op) any {
	switch o.kind {
	case opAdvance:
		return s.advance(o.seq, o.delta)
	case opPut:
		return s.put(o)
	case opDelete:
		return s.del(o)
	case opTouch:
		return s.touch(o)
	}
	return errBadOp
}

func (s *sm) holds(c *Cond, e *entry) bool {
	switch c.Kind {
	case CondNone:
		return true
	case CondAbsent:
		return e == nil
	case CondVersion:
		return e != nil && e.version == c.Version
	case CondValue:
		return e != nil && bytes.Equal(e.value, c.Value)
	}
	return false
}

func (s *sm) failed(e *entry) Result {
	r := Result{Found: e != nil, Rev: s.rev}
	if e != nil {
		r.Version = e.version
	}
	return r
}

func (s *sm) put(o *op) Result {
	e := s.keys[o.key]
	if !s.holds(&o.cond, e) {
		return s.failed(e)
	}
	found := e != nil
	if e == nil {
		e = &entry{}
		s.keys[o.key] = e
	}
	s.rev++
	e.value, e.version = o.value, s.rev
	s.setTTL(o.key, e, o.ttlMs)
	s.watch.add(Event{Type: EventPut, Key: o.key, Value: o.value, Version: e.version, Rev: s.rev})
	return Result{OK: true, Found: found, Rev: s.rev, Version: e.version}
}

func (s *sm) del(o *op) Result {
	e := s.keys[o.key]
	if !s.holds(&o.cond, e) {
		return s.failed(e)
	}
	if e == nil {
		return Result{OK: true, Rev: s.rev}
	}
	s.remove(o.key, e)
	s.rev++
	s.watch.add(Event{Type: EventDelete, Key: o.key, Rev: s.rev})
	return Result{OK: true, Found: true, Rev: s.rev}
}

func (s *sm) touch(o *op) Result {
	e := s.keys[o.key]
	if e == nil || !s.holds(&o.cond, e) {
		return s.failed(e)
	}
	s.setTTL(o.key, e, o.ttlMs)
	return Result{OK: true, Found: true, Rev: s.rev, Version: e.version}
}

// setTTL replaces e's expiry: the old one is disarmed and ttl (if any) is
// armed at the next Advance.
func (s *sm) setTTL(key string, e *entry, ttl uint64) {
	if e.expiry != 0 {
		e.expiry = 0
		s.armed--
	}
	if ttl == 0 {
		if e.ttl != 0 {
			e.ttl = 0
			delete(s.pending, key)
		}
		return
	}
	if s.armed == 0 && len(s.pending) == 0 {
		s.bumpSeq() // the first TTL: start every proposer's measurement here
	}
	if s.bug == bugArmAtWrite {
		e.expiry = satAdd(s.now, ttl)
		s.armed++
		heap.Push(&s.exp, expItem{at: e.expiry, key: key})
		return
	}
	e.ttl = ttl
	s.pending[key] = struct{}{}
}

func (s *sm) remove(key string, e *entry) {
	if e.expiry != 0 {
		s.armed--
	}
	if e.ttl != 0 {
		delete(s.pending, key)
	}
	delete(s.keys, key)
}

func (s *sm) bumpSeq() {
	s.timeSeq++
	s.seqAt = s.clock()
}

func satAdd(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func (s *sm) advance(seq, delta uint64) advanced {
	if seq != s.timeSeq && s.bug != bugNoSeq {
		return advanced{}
	}
	s.now = satAdd(s.now, delta)
	s.bumpSeq()
	for key := range s.pending {
		e := s.keys[key]
		e.expiry = satAdd(s.now, e.ttl)
		e.ttl = 0
		s.armed++
		heap.Push(&s.exp, expItem{at: e.expiry, key: key})
	}
	clear(s.pending)
	n := 0
	for n < s.maxExpire && len(s.exp) > 0 && s.exp[0].at <= s.now {
		it := heap.Pop(&s.exp).(expItem)
		e := s.keys[it.key]
		if e == nil || e.expiry != it.at {
			continue // stale: deleted, overwritten or touched since
		}
		s.remove(it.key, e)
		s.rev++
		s.watch.add(Event{Type: EventExpire, Key: it.key, Rev: s.rev})
		n++
	}
	if len(s.exp) > 2*s.armed+64 {
		s.rebuildHeap()
	}
	return advanced{applied: true, expired: n}
}

func (s *sm) rebuildHeap() {
	h := make(expHeap, 0, s.armed)
	for k, e := range s.keys {
		if e.expiry != 0 {
			h = append(h, expItem{at: e.expiry, key: k})
		}
	}
	heap.Init(&h)
	s.exp = h
}

// clockState is what a time proposer needs: the current sequence, when this
// replica applied the entry that set it, and whether there is anything for
// time to do.
func (s *sm) clockState() (seq uint64, at time.Duration, work bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.timeSeq, s.seqAt, s.armed > 0 || len(s.pending) > 0
}

func (s *sm) get(key string) (KV, bool, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.keys[key]
	if e == nil {
		return KV{}, false, s.rev
	}
	return KV{Key: key, Value: e.value, Version: e.version, TTL: e.expiry != 0 || e.ttl != 0}, true, s.rev
}

// list returns the keys with prefix in key order; s.mu is held.
func (s *sm) list(prefix string) []KV {
	var out []KV
	for k, e := range s.keys {
		if strings.HasPrefix(k, prefix) {
			out = append(out, KV{Key: k, Value: e.value, Version: e.version, TTL: e.expiry != 0 || e.ttl != 0})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

const snapFormat = 1

// Snapshot implements node.StateMachine.
func (s *sm) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	keys := make([]string, 0, len(s.keys))
	size := 64
	for k, e := range s.keys {
		keys = append(keys, k)
		size += len(k) + len(e.value) + 32
	}
	sort.Strings(keys)
	b := make([]byte, 0, size)
	b = append(b, snapFormat)
	b = binary.AppendUvarint(b, s.rev)
	b = binary.AppendUvarint(b, s.now)
	b = binary.AppendUvarint(b, s.timeSeq)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		e := s.keys[k]
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, e.value)
		b = binary.AppendUvarint(b, e.version)
		b = binary.AppendUvarint(b, e.expiry)
		b = binary.AppendUvarint(b, e.ttl)
	}
	return b, nil
}

var errBadSnapshot = errors.New("store: malformed snapshot")

// Restore implements node.StateMachine. Every watcher is reset. Empty data
// (a bootstrap snapshot) is the empty store.
func (s *sm) Restore(data []byte) error {
	if len(data) == 0 {
		data = []byte{snapFormat, 0, 0, 0, 0}
	}
	r := &reader{b: data}
	if r.byte() != snapFormat {
		return errBadSnapshot
	}
	rev, now, seq := r.uvarint(), r.uvarint(), r.uvarint()
	n := r.uvarint()
	if r.err != nil || n > uint64(len(r.b)) {
		return errBadSnapshot
	}
	keys := make(map[string]*entry, n)
	for i := uint64(0); i < n && r.err == nil; i++ {
		k := string(r.bytes(MaxKeySize))
		e := &entry{value: r.bytes(MaxValueSize), version: r.uvarint(), expiry: r.uvarint(), ttl: r.uvarint()}
		if _, dup := keys[k]; dup || e.version == 0 || e.version > rev || e.expiry != 0 && e.ttl != 0 {
			return errBadSnapshot
		}
		keys[k] = e
	}
	if r.err != nil || len(r.b) != 0 {
		return fmt.Errorf("%w: %v", errBadSnapshot, r.err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev, s.now, s.timeSeq = rev, now, seq
	s.keys = keys
	s.pending = map[string]struct{}{}
	s.armed = 0
	for k, e := range keys {
		if e.ttl != 0 {
			s.pending[k] = struct{}{}
		}
		if e.expiry != 0 {
			s.armed++
		}
	}
	s.rebuildHeap()
	// This replica did not see the entry that set the sequence; measuring
	// from now is later than that, so it can only under-count.
	s.seqAt = s.clock()
	s.watch.resetAt(rev)
	return nil
}
