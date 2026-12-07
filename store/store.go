// Package store is a replicated key-value store with versions, TTLs,
// compare-and-swap and watches, built on a QuePaxa node. It runs on durable
// members and on memory-only ones alike.
//
// Create a Store, pass StateMachine() to the node (embed.Config.StateMachine),
// then call Run with the started node. Writes go through the log; reads are
// local, either linearizable (after a read barrier) or stale.
//
// Every write bumps the store revision by one, and a key's version is the
// revision of its last Put. TTLs follow log time (see the package's state
// machine notes): a key never expires before its TTL has elapsed, measured
// from the write, but it may expire later than that.
package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/zachaller/quepaxa-go/node"
	"github.com/zachaller/quepaxa-go/qpb"
)

// Options configures a Store.
type Options struct {
	// TickInterval is how often log time advances while some key has a
	// TTL. Default 200ms. TTLs are rounded up to it, roughly.
	TickInterval time.Duration
	// WatchBuffer is the number of recent events kept for watchers.
	// Default 4096.
	WatchBuffer int
	// MaxExpirePerTick bounds the keys expired by one Advance. Default 1000.
	MaxExpirePerTick int
	// Clock is a monotonic clock, for tests. Default: time since New.
	Clock func() time.Duration
}

// Errors returned by writes.
var (
	// ErrNotApplied: the write was not applied and never will be.
	ErrNotApplied = errors.New("store: write not applied")
	// ErrOutcomeUnknown: the member stopped, or learned the outcome only
	// through a snapshot; the write may or may not have been applied.
	ErrOutcomeUnknown = errors.New("store: write outcome unknown")
	// ErrNotRunning: Run has not been called yet, or has returned.
	ErrNotRunning = errors.New("store: not running")
)

// PendingError is returned when a write's context ends before its outcome
// is known. The write may still be applied later, so re-reading the key
// does not settle it; Wait does.
type PendingError struct {
	err error
	f   *node.Future
}

func (e *PendingError) Error() string { return fmt.Sprintf("store: write pending: %v", e.err) }

// Unwrap returns the context's error.
func (e *PendingError) Unwrap() error { return e.err }

// Wait waits for the write's outcome, as the write itself would have.
func (e *PendingError) Wait(ctx context.Context) (Result, error) {
	return settle(ctx, e.f)
}

// Store is a replicated key-value store.
type Store struct {
	opts   Options
	sm     *sm
	node   atomic.Pointer[node.Node]
	synced atomic.Bool
	gate   atomic.Pointer[func() error]
}

// SetWriteGate installs a check run before every write; a write it refuses
// fails with ErrNotApplied wrapping its error. The membership package uses
// it to refuse writes until the cluster has formed.
func (s *Store) SetWriteGate(f func() error) { s.gate.Store(&f) }

// New returns a Store. It does nothing until Run.
func New(o Options) *Store {
	if o.TickInterval <= 0 {
		o.TickInterval = 200 * time.Millisecond
	}
	if o.WatchBuffer <= 0 {
		o.WatchBuffer = 4096
	}
	if o.MaxExpirePerTick <= 0 {
		o.MaxExpirePerTick = 1000
	}
	if o.Clock == nil {
		start := time.Now()
		o.Clock = func() time.Duration { return time.Since(start) }
	}
	return &Store{opts: o, sm: newSM(o.MaxExpirePerTick, o.WatchBuffer, o.Clock)}
}

// StateMachine returns the state machine to give the node.
func (s *Store) StateMachine() node.StateMachine { return s.sm }

// Run serves the store on n, which must run StateMachine(), until ctx ends
// or n stops. It proposes log time while some key has a TTL. Run may be
// called again, one call at a time, with a later member using the same
// state machine (the membership package does this when its process
// re-registers or a new generation starts; the new member's snapshot
// replaces the state and resets every watcher).
func (s *Store) Run(ctx context.Context, n *node.Node) error {
	if !s.node.CompareAndSwap(nil, n) {
		return errors.New("store: Run called twice")
	}
	defer s.node.Store(nil)
	// A new member may hold an older state than the last one did: stale
	// reads wait for its first barrier again.
	s.synced.Store(false)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-n.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	var rank atomic.Int64
	go s.trackRank(ctx, n, &rank)
	s.runClock(ctx, func() int { return int(rank.Load()) }, func(ctx context.Context, data []byte) error {
		_, err := n.Propose(ctx, data)
		return err
	})
	if err := n.Err(); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

// trackRank keeps rank at this replica's position among the members in ID
// order (voters first), so time proposers are staggered.
func (s *Store) trackRank(ctx context.Context, n *node.Node, rank *atomic.Int64) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		if st, err := n.Status(ctx); err == nil {
			rank.Store(int64(rankOf(n.ID(), &st.Config)))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func rankOf(id qpb.ReplicaID, c *qpb.Config) int {
	ms := slices.Clone(c.Members)
	slices.SortFunc(ms, func(a, b qpb.Member) int {
		if a.Learner != b.Learner {
			if a.Learner {
				return 1
			}
			return -1
		}
		return cmp.Compare(a.ID, b.ID)
	})
	for i, m := range ms {
		if m.ID == id {
			return i
		}
	}
	return len(ms)
}

func (s *Store) running() (*node.Node, error) {
	n := s.node.Load()
	if n == nil {
		return nil, ErrNotRunning
	}
	return n, nil
}

// PutOption modifies a Put.
type PutOption func(*op)

// WithTTL makes the key expire once ttl has elapsed (at the earliest). A
// later Put without WithTTL clears it.
func WithTTL(ttl time.Duration) PutOption {
	return func(o *op) { o.ttlMs = ttlMs(ttl) }
}

// When makes the write conditional.
func When(c Cond) PutOption {
	return func(o *op) { o.cond = c }
}

func ttlMs(ttl time.Duration) uint64 {
	if ttl <= 0 {
		return 0
	}
	return uint64((ttl + time.Millisecond - 1) / time.Millisecond)
}

// Put writes key.
func (s *Store) Put(ctx context.Context, key string, value []byte, opts ...PutOption) (Result, error) {
	o := op{kind: opPut, key: key, value: value}
	for _, f := range opts {
		f(&o)
	}
	return s.write(ctx, &o)
}

// Delete deletes key; only the When option applies.
func (s *Store) Delete(ctx context.Context, key string, opts ...PutOption) (Result, error) {
	o := op{kind: opDelete, key: key}
	for _, f := range opts {
		f(&o)
	}
	o.ttlMs = 0
	return s.write(ctx, &o)
}

// Touch replaces key's TTL with ttl (0 removes it) without changing its
// value or version. The When option applies. It fails if key is absent.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration, opts ...PutOption) (Result, error) {
	o := op{kind: opTouch, key: key}
	for _, f := range opts {
		f(&o)
	}
	o.ttlMs = ttlMs(ttl)
	return s.write(ctx, &o)
}

func (s *Store) write(ctx context.Context, o *op) (Result, error) {
	if len(o.key) > MaxKeySize || len(o.value) > MaxValueSize || len(o.cond.Value) > MaxValueSize {
		return Result{}, fmt.Errorf("%w: key or value too large", ErrNotApplied)
	}
	if g := s.gate.Load(); g != nil && *g != nil {
		if err := (*g)(); err != nil {
			return Result{}, fmt.Errorf("%w: %w", ErrNotApplied, err)
		}
	}
	n, err := s.running()
	if err != nil {
		return Result{}, err
	}
	f, err := n.ProposeAsync(ctx, o.encode())
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrNotApplied, err) // never handed to the node
	}
	return settle(ctx, f)
}

func settle(ctx context.Context, f *node.Future) (Result, error) {
	res, err := f.Wait(ctx)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return Result{}, &PendingError{err: err, f: f}
		}
		return Result{}, mapErr(err)
	}
	switch v := res.Value.(type) {
	case Result:
		return v, nil
	case error:
		return Result{}, fmt.Errorf("%w: %w", ErrNotApplied, v)
	}
	return Result{}, fmt.Errorf("store: unexpected result %T", res.Value)
}

func mapErr(err error) error {
	switch {
	case errors.Is(err, node.ErrResultCompacted), errors.Is(err, node.ErrOutcomeUnknown), errors.Is(err, node.ErrStopped):
		return fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
	}
	// Every other failure is reported before the batch exists (or after
	// this replica's removal, when its batches are refused everywhere).
	return fmt.Errorf("%w: %w", ErrNotApplied, err)
}

// ReadOption modifies a read.
type ReadOption func(*readOpts)

type readOpts struct{ stale bool }

// Stale makes a read local, without a read barrier: it may miss recent
// writes but never goes back in time. Before this replica's first
// successful barrier a stale read still waits for one, so it never sees a
// state older than when Run started.
func Stale() ReadOption { return func(r *readOpts) { r.stale = true } }

func (s *Store) barrier(ctx context.Context, stale bool) error {
	if stale && s.synced.Load() {
		return nil
	}
	n, err := s.running()
	if err != nil {
		return err
	}
	if err := n.ReadBarrier(ctx); err != nil {
		return err
	}
	s.synced.Store(true)
	return nil
}

// Get reads key. ok is false if it does not exist. rev is the store
// revision the read reflects.
func (s *Store) Get(ctx context.Context, key string, opts ...ReadOption) (kv KV, ok bool, rev uint64, err error) {
	var ro readOpts
	for _, f := range opts {
		f(&ro)
	}
	if err := s.barrier(ctx, ro.stale); err != nil {
		return KV{}, false, 0, err
	}
	kv, ok, rev = s.sm.get(key)
	return kv, ok, rev, nil
}

// List returns the keys with prefix, in key order, and the revision the
// read reflects.
func (s *Store) List(ctx context.Context, prefix string, opts ...ReadOption) ([]KV, uint64, error) {
	var ro readOpts
	for _, f := range opts {
		f(&ro)
	}
	if err := s.barrier(ctx, ro.stale); err != nil {
		return nil, 0, err
	}
	s.sm.mu.RLock()
	defer s.sm.mu.RUnlock()
	return s.sm.list(prefix), s.sm.rev, nil
}

// ListAndWatch lists the keys with prefix and returns a Watcher for every
// change after the list, atomically. A watcher that returns ErrReset must
// be replaced by calling ListAndWatch again.
func (s *Store) ListAndWatch(ctx context.Context, prefix string, opts ...ReadOption) ([]KV, *Watcher, error) {
	var ro readOpts
	for _, f := range opts {
		f(&ro)
	}
	if err := s.barrier(ctx, ro.stale); err != nil {
		return nil, nil, err
	}
	s.sm.mu.RLock()
	defer s.sm.mu.RUnlock()
	w := &Watcher{sm: s.sm, prefix: prefix, next: s.sm.rev + 1, epoch: s.sm.watch.epoch}
	return s.sm.list(prefix), w, nil
}

// Rev returns the revision this replica has applied up to.
func (s *Store) Rev() uint64 {
	s.sm.mu.RLock()
	defer s.sm.mu.RUnlock()
	return s.sm.rev
}
