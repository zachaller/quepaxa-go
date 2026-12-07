// Package node runs a QuePaxa replica: it owns a quepaxa.RawNode, drives it
// from a single goroutine, persists every Ready through a Storage, sends
// messages through a Transport, applies committed entries to a
// StateMachine and resolves the futures of proposals made here.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/internal/failpoint"
	"github.com/zachaller/quepaxa-go/qpb"
)

// Storage is a replica's durable storage.
type Storage interface {
	quepaxa.Storage
	// Persist durably writes the state carried by rd following the Ready
	// contract (see quepaxa.Ready). It returns once the writes are synced
	// when rd.MustSync. An error is fatal: the node stops.
	Persist(rd *quepaxa.Ready) error
	Close() error
}

// Transport delivers messages to peers. Send must not block for long; it
// may drop messages (the protocol retransmits).
type Transport interface {
	Send(msgs []qpb.Message)
}

// StateMachine is the replicated application.
type StateMachine interface {
	// Apply applies a committed EntryNormal entry and returns its result,
	// which is handed to the proposer if it was proposed on this replica.
	Apply(e quepaxa.CommittedEntry) any
	// Snapshot serialises the state after the last applied entry.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot.
	Restore(data []byte) error
}

// Config configures a Node.
type Config struct {
	// Core configures the RawNode. Core.Storage and Core.Applied are set by
	// the node.
	Core         quepaxa.Config
	Storage      Storage
	Transport    Transport
	StateMachine StateMachine
	// TickInterval is the duration of one logical tick. Default 10ms.
	TickInterval time.Duration
	// SnapshotEvery compacts after this many applied slots. Default 10000.
	SnapshotEvery uint64
	// MaxBatchEntries caps the entries proposed as one batch. Default 4096.
	MaxBatchEntries int
	// OnConfig is called from the node's goroutine whenever the newest
	// configuration changes (for example to update peer addresses).
	OnConfig func(qpb.Config)
	Logger   *slog.Logger
}

// Errors returned by Node.
var (
	ErrStopped = errors.New("node: stopped")
	// ErrResultCompacted: the proposal was applied, but this replica caught
	// up through a snapshot that covers it, so its result is not available
	// here. The outcome is "applied"; retry an idempotent request (for
	// example within a client session) to read its result.
	ErrResultCompacted = errors.New("node: proposal applied, but its result was compacted")
	// ErrRemoved: this replica has been removed from the cluster. A
	// proposal that fails with it was not applied and never will be.
	ErrRemoved = quepaxa.ErrRemoved
	// ErrOutcomeUnknown: this replica learned of its own removal from a
	// snapshot, which does not say whether the proposal was applied first.
	ErrOutcomeUnknown = errors.New("node: removed from the cluster; whether the proposal was applied is unknown")
)

// Result is the outcome of a proposal.
type Result struct {
	Value any
	Entry quepaxa.CommittedEntry
	// Compacted: applied within an installed snapshot; Value is unknown.
	Compacted bool

	err error
}

type pending struct {
	entry qpb.Entry
	done  chan Result
	ctx   context.Context
}

// Node is a running replica.
type Node struct {
	cfg    Config
	rn     *quepaxa.RawNode
	logger *slog.Logger

	recvc   chan qpb.Message
	propc   chan *pending
	readc   chan chan error
	funcc   chan func(*quepaxa.RawNode)
	stopc   chan struct{}
	donec   chan struct{}
	errOnce sync.Once
	err     error

	futures  map[qpb.BatchID][]*pending
	readers  map[qpb.BatchID][]chan error
	waiting  []chan error // readers not yet covered by a barrier
	lastSnap uint64
	lastConf string
	removed  bool // this replica has seen its own removal
}

// Start boots a replica from its storage and starts its goroutine.
func Start(cfg Config) (*Node, error) {
	if cfg.Storage == nil || cfg.Transport == nil || cfg.StateMachine == nil {
		return nil, errors.New("node: Storage, Transport and StateMachine are required")
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 10 * time.Millisecond
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 10000
	}
	if cfg.MaxBatchEntries <= 0 {
		cfg.MaxBatchEntries = 4096
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	applied := uint64(0)
	if snap, err := cfg.Storage.Snapshot(); err == nil && snap != nil {
		if err := cfg.StateMachine.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("node: restoring snapshot %d: %w", snap.Meta.Index, err)
		}
		applied = snap.Meta.Index
	}
	core := cfg.Core
	core.Storage = cfg.Storage
	core.Applied = applied
	if core.Logger == nil {
		core.Logger = cfg.Logger
	}
	rn, err := quepaxa.NewRawNode(core)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:      cfg,
		rn:       rn,
		logger:   cfg.Logger.With("replica", uint64(core.ID)),
		recvc:    make(chan qpb.Message, 8192),
		propc:    make(chan *pending, 8192),
		readc:    make(chan chan error, 8192),
		funcc:    make(chan func(*quepaxa.RawNode)),
		stopc:    make(chan struct{}),
		donec:    make(chan struct{}),
		futures:  map[qpb.BatchID][]*pending{},
		readers:  map[qpb.BatchID][]chan error{},
		lastSnap: applied,
	}
	go n.run()
	return n, nil
}

// ID returns the replica ID.
func (n *Node) ID() qpb.ReplicaID { return n.cfg.Core.ID }

// Step hands a message received from a peer to the node. It never blocks;
// if the node is overloaded the message is dropped.
func (n *Node) Step(m qpb.Message) {
	select {
	case n.recvc <- m:
	default:
	}
}

// Propose submits data and waits until it is applied on this replica.
func (n *Node) Propose(ctx context.Context, data []byte) (Result, error) {
	return n.submit(ctx, qpb.Entry{Type: qpb.EntryNormal, Data: data})
}

// ProposeConfChange submits a configuration change and waits until it is
// applied on this replica. A rejected change returns its error.
func (n *Node) ProposeConfChange(ctx context.Context, cc qpb.ConfChange) (Result, error) {
	res, err := n.submit(ctx, qpb.Entry{Type: qpb.EntryConfChange, Data: qpb.MarshalConfChange(cc)})
	if err == nil && res.Entry.ConfErr != nil {
		return res, res.Entry.ConfErr
	}
	return res, err
}

func (n *Node) submit(ctx context.Context, e qpb.Entry) (Result, error) {
	f, err := n.enqueue(ctx, e, ctx)
	if err != nil {
		return Result{}, err
	}
	return f.Wait(ctx)
}

// enqueue hands an entry to the node goroutine. pctx is checked when the
// entry is batched: a proposal whose pctx is done by then is dropped.
func (n *Node) enqueue(ctx context.Context, e qpb.Entry, pctx context.Context) (*Future, error) {
	p := &pending{entry: e, done: make(chan Result, 1), ctx: pctx}
	select {
	case n.propc <- p:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.donec:
		return nil, n.stopErr()
	}
	return &Future{n: n, p: p}, nil
}

// ProposeAsync submits data and returns at once with a Future for its
// outcome. Unlike Propose, giving up on a Future (a Wait whose context
// ends) does not abandon the proposal: it may still be applied, and a
// later Wait reports it. ctx only bounds handing the entry to the node.
func (n *Node) ProposeAsync(ctx context.Context, data []byte) (*Future, error) {
	return n.enqueue(ctx, qpb.Entry{Type: qpb.EntryNormal, Data: data}, context.Background())
}

// settle records the outcome r; f.mu is held.
func (f *Future) settle(r Result) (Result, error) {
	f.done = true
	switch {
	case r.err != nil:
		f.err = r.err
	case r.Compacted:
		f.res, f.err = r, ErrResultCompacted
	case r.Entry.Slot == 0:
		f.res, f.err = r, f.n.stopErr()
	default:
		f.res = r
	}
	return f.res, f.err
}

// Future is the outcome of a proposal made with ProposeAsync.
type Future struct {
	n    *Node
	p    *pending
	mu   sync.Mutex
	done bool
	res  Result
	err  error
}

// Wait waits for the proposal's outcome. If ctx ends first it returns
// ctx.Err() and the outcome is still unknown: Wait may be called again.
// Once known, every call returns the same outcome.
func (f *Future) Wait(ctx context.Context) (Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done {
		return f.res, f.err
	}
	select {
	case r := <-f.p.done:
		return f.settle(r)
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case <-f.n.donec:
		// The node stopped; a result delivered just before still counts.
		select {
		case r := <-f.p.done:
			return f.settle(r)
		default:
		}
		return Result{}, f.n.stopErr()
	}
}

// ReadBarrier returns once every write committed before the call is
// applied on this replica, so a local read that follows is linearizable.
// Concurrent callers share one barrier entry.
func (n *Node) ReadBarrier(ctx context.Context) error {
	ch := make(chan error, 1)
	select {
	case n.readc <- ch:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.donec:
		return n.stopErr()
	}
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.donec:
		return n.stopErr()
	}
}

// Do runs f on the node's goroutine with exclusive access to the RawNode.
// f must not block and must not call Ready or Advance.
func (n *Node) Do(ctx context.Context, f func(*quepaxa.RawNode)) error {
	done := make(chan struct{})
	g := func(rn *quepaxa.RawNode) { f(rn); close(done) }
	select {
	case n.funcc <- g:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.donec:
		return n.stopErr()
	}
	select {
	case <-done:
		return nil
	case <-n.donec:
		return n.stopErr()
	}
}

// Status returns the replica's status.
func (n *Node) Status(ctx context.Context) (quepaxa.Status, error) {
	var s quepaxa.Status
	err := n.Do(ctx, func(rn *quepaxa.RawNode) { s = rn.Status() })
	return s, err
}

// Stop stops the node and waits for its goroutine to exit. Storage is not
// closed.
func (n *Node) Stop() {
	n.fail(ErrStopped)
	<-n.donec
}

// Done is closed when the node stops, for any reason.
func (n *Node) Done() <-chan struct{} { return n.donec }

// Err returns why the node stopped, or nil while it runs.
func (n *Node) Err() error {
	select {
	case <-n.donec:
		return n.stopErr()
	default:
		return nil
	}
}

func (n *Node) stopErr() error {
	if n.err == nil {
		return ErrStopped
	}
	return n.err
}

func (n *Node) fail(err error) {
	n.errOnce.Do(func() {
		n.err = err
		close(n.stopc)
	})
}

func (n *Node) run() {
	defer close(n.donec)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	n.notifyConfig()
	for {
		select {
		case <-n.stopc:
			return
		case <-ticker.C:
			n.rn.Tick()
		case m := <-n.recvc:
			n.step(m)
			for i := 0; i < 256; i++ {
				select {
				case m := <-n.recvc:
					n.step(m)
					continue
				default:
				}
				break
			}
		case p := <-n.propc:
			n.propose(p)
		case r := <-n.readc:
			n.waiting = append(n.waiting, r)
		drainReads:
			for {
				select {
				case r := <-n.readc:
					n.waiting = append(n.waiting, r)
				default:
					break drainReads
				}
			}
			n.barrier()
		case f := <-n.funcc:
			f(n.rn)
		}
		if err := n.handleReady(); err != nil {
			n.logger.Error("stopping replica", "err", err)
			n.fail(err)
			return
		}
		if err := n.rn.Halted(); err != nil {
			n.fail(err)
			return
		}
	}
}

func (n *Node) step(m qpb.Message) {
	if err := n.rn.Step(m); err != nil && !errors.Is(err, quepaxa.ErrUUIDMismatch) {
		n.logger.Debug("step", "err", err, "from", uint64(m.From))
	}
}

// propose batches p with every other queued proposal.
func (n *Node) propose(first *pending) {
	batch := []*pending{first}
	for len(batch) < n.cfg.MaxBatchEntries {
		select {
		case p := <-n.propc:
			batch = append(batch, p)
			continue
		default:
		}
		break
	}
	live := batch[:0]
	for _, p := range batch {
		if p.ctx.Err() == nil {
			live = append(live, p)
		}
	}
	if len(live) == 0 {
		return
	}
	entries := make([]qpb.Entry, len(live))
	for i, p := range live {
		entries[i] = p.entry
	}
	bid, err := n.rn.Propose(entries...)
	if err != nil {
		for _, p := range live {
			p.done <- Result{err: err}
		}
		n.logger.Debug("propose failed", "err", err)
		return
	}
	n.futures[bid] = append([]*pending(nil), live...)
}

func (n *Node) barrier() {
	if len(n.waiting) == 0 {
		return
	}
	bid, err := n.rn.Propose(qpb.Entry{Type: qpb.EntryBarrier})
	if err != nil {
		for _, r := range n.waiting {
			r <- err
		}
		n.waiting = nil
		return
	}
	n.readers[bid] = n.waiting
	n.waiting = nil
}

func (n *Node) handleReady() error {
	for n.rn.HasReady() {
		rd := n.rn.Ready()
		n.cfg.Transport.Send(rd.Messages)
		failpoint.Inject("beforePersist")
		if err := n.cfg.Storage.Persist(&rd); err != nil {
			return fmt.Errorf("node: persisting: %w", err)
		}
		failpoint.Inject("afterPersist")
		n.cfg.Transport.Send(rd.MessagesAfterSync)
		if rd.InstallSnapshot {
			if err := n.cfg.StateMachine.Restore(rd.Snapshot.Data); err != nil {
				return fmt.Errorf("node: installing snapshot %d: %w", rd.Snapshot.Meta.Index, err)
			}
			n.lastSnap = rd.Snapshot.Meta.Index
		}
		confChanged := false
		mine := n.rn.Incarnation()
		for _, e := range rd.Committed {
			var val any
			switch e.Entry.Type {
			case qpb.EntryNormal:
				val = n.cfg.StateMachine.Apply(e)
			case qpb.EntryConfChange:
				confChanged = true
			}
			if e.Batch.Origin != n.cfg.Core.ID || e.Batch.Incarnation != mine {
				continue
			}
			if e.Entry.Type == qpb.EntryBarrier {
				for _, r := range n.readers[e.Batch] {
					r <- nil
				}
				delete(n.readers, e.Batch)
				continue
			}
			if fs := n.futures[e.Batch]; e.Index < len(fs) {
				fs[e.Index].done <- Result{Value: val, Entry: e}
				if e.Index == len(fs)-1 {
					delete(n.futures, e.Batch)
				}
			}
		}
		failpoint.Inject("afterApply")
		n.rn.Advance()
		if rd.InstallSnapshot {
			n.settleCompacted(rd.Snapshot.Meta.Index)
		}
		if confChanged || rd.InstallSnapshot {
			n.notifyConfig()
		}
		if n.rn.Removed() {
			n.settleRemoved(rd.InstallSnapshot && !n.removed)
			n.removed = true
		}
		if rd.CommitIndex >= n.lastSnap+n.cfg.SnapshotEvery {
			data, err := n.cfg.StateMachine.Snapshot()
			if err != nil {
				return fmt.Errorf("node: snapshot: %w", err)
			}
			if err := n.rn.Compact(data); err == nil {
				n.lastSnap = rd.CommitIndex
			}
		}
	}
	return nil
}

// settleCompacted resolves proposals and read barriers whose batches were
// applied within an installed snapshot: they are never emitted as
// committed entries.
func (n *Node) settleCompacted(index uint64) {
	for bid, fs := range n.futures {
		if n.rn.BatchApplied(bid) {
			for i, p := range fs {
				p.done <- Result{Compacted: true, Entry: quepaxa.CommittedEntry{Slot: index, Batch: bid, Index: i, Entry: p.entry}}
			}
			delete(n.futures, bid)
		}
	}
	for bid, rs := range n.readers {
		if n.rn.BatchApplied(bid) {
			for _, r := range rs {
				r <- nil
			}
			delete(n.readers, bid)
		}
	}
}

// settleRemoved fails every proposal and read barrier still waiting once
// this replica has been removed: its batches are no longer admitted. If
// the removal arrived in a snapshot, a waiting proposal may have been
// applied before it, and the snapshot no longer says which.
func (n *Node) settleRemoved(viaSnapshot bool) {
	err := ErrRemoved
	if viaSnapshot {
		err = ErrOutcomeUnknown
	}
	for bid, fs := range n.futures {
		for _, p := range fs {
			p.done <- Result{err: err}
		}
		delete(n.futures, bid)
	}
	for bid, rs := range n.readers {
		for _, r := range rs {
			r <- ErrRemoved
		}
		delete(n.readers, bid)
	}
}

func (n *Node) notifyConfig() {
	if n.cfg.OnConfig == nil {
		return
	}
	c := n.rn.Status().Config
	key := c.String()
	for _, m := range c.Members {
		key += fmt.Sprintf("|%d=%s", m.ID, m.Context)
	}
	if key != n.lastConf {
		n.lastConf = key
		n.cfg.OnConfig(c)
	}
}
