package framework

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/store"
	"github.com/zachaller/quepaxa-go/vfs"
)

// StoreOptions configures a StoreCluster.
type StoreOptions struct {
	Members int
	// Ephemeral runs memory-only members: a crashed member is gone for
	// good and Restart is refused. Otherwise each member has an in-memory
	// filesystem with power-loss semantics.
	Ephemeral     bool
	SnapshotEvery uint64        // default 500
	Tick          time.Duration // default 2ms
	TimeInterval  time.Duration // store TickInterval; default 20ms
	Seed          uint64
}

// StoreMember is one member of a StoreCluster.
type StoreMember struct {
	ID     qpb.ReplicaID
	FS     *vfs.MemFS
	Proxy  *Proxy
	M      *embed.Member
	Store  *store.Store
	cancel context.CancelFunc
	done   chan struct{}
}

// StoreCluster runs embedded members serving a store.Store, with peer
// traffic through the fault proxy. Membership is static.
type StoreCluster struct {
	t       testing.TB
	opts    StoreOptions
	net     *Network
	rng     *rand.Rand
	mu      sync.Mutex
	members map[qpb.ReplicaID]*StoreMember
	initial map[qpb.ReplicaID]string
}

// StartStoreCluster starts a bootstrapped cluster, stopped at test cleanup.
func StartStoreCluster(t testing.TB, opts StoreOptions) *StoreCluster {
	t.Helper()
	if opts.SnapshotEvery == 0 {
		opts.SnapshotEvery = 500
	}
	if opts.Tick == 0 {
		opts.Tick = 2 * time.Millisecond
	}
	if opts.TimeInterval == 0 {
		opts.TimeInterval = 20 * time.Millisecond
	}
	c := &StoreCluster{t: t, opts: opts, net: NewNetwork(opts.Seed), rng: rand.New(rand.NewPCG(opts.Seed, 77)),
		members: map[qpb.ReplicaID]*StoreMember{}, initial: map[qpb.ReplicaID]string{}}
	for i := 1; i <= opts.Members; i++ {
		id := qpb.ReplicaID(i)
		p, err := c.net.AddProxy(id, "")
		if err != nil {
			t.Fatal(err)
		}
		c.members[id] = &StoreMember{ID: id, FS: vfs.NewMem(), Proxy: p}
		c.initial[id] = p.Addr()
	}
	for i := 1; i <= opts.Members; i++ {
		if err := c.start(c.members[qpb.ReplicaID(i)]); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(c.Close)
	return c
}

func (c *StoreCluster) start(m *StoreMember) error {
	pln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	m.Proxy.SetTarget(pln.Addr().String())
	s := store.New(store.Options{TickInterval: c.opts.TimeInterval, WatchBuffer: 1 << 14})
	cfg := embed.Config{
		ID: m.ID, ClusterID: 3, PeerListener: pln, PeerAdvertise: m.Proxy.Addr(),
		InitialCluster: c.initial, Alpha: 16, StateMachine: s.StateMachine(),
		TickInterval: c.opts.Tick, SnapshotEvery: c.opts.SnapshotEvery,
		Core: quepaxa.Config{Window: 16},
	}
	if c.opts.Ephemeral {
		cfg.Ephemeral, cfg.InsecurePeers = true, true
	} else {
		cfg.DataDir, cfg.FS = "/data", m.FS
	}
	em, err := embed.Start(cfg)
	if err != nil {
		_ = pln.Close()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx, em.Node()) }()
	c.mu.Lock()
	m.M, m.Store, m.cancel, m.done = em, s, cancel, done
	c.mu.Unlock()
	return nil
}

// Net is the peer network fault injector.
func (c *StoreCluster) Net() *Network { return c.net }

// Member returns a member.
func (c *StoreCluster) Member(id qpb.ReplicaID) *StoreMember {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members[id]
}

// Running returns the IDs of running members.
func (c *StoreCluster) Running() []qpb.ReplicaID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []qpb.ReplicaID
	for _, id := range sortedStoreIDs(c.members) {
		if c.members[id].M != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

func sortedStoreIDs(m map[qpb.ReplicaID]*StoreMember) []qpb.ReplicaID {
	var ids []qpb.ReplicaID
	for i := 1; len(ids) < len(m); i++ {
		if _, ok := m[qpb.ReplicaID(i)]; ok {
			ids = append(ids, qpb.ReplicaID(i))
		}
	}
	return ids
}

// Stores returns the stores of running members.
func (c *StoreCluster) Stores() []*store.Store {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*store.Store
	for _, id := range sortedStoreIDs(c.members) {
		if s := c.members[id].Store; s != nil {
			out = append(out, s)
		}
	}
	return out
}

func (m *StoreMember) stop() {
	m.cancel()
	m.M.Stop()
	<-m.done
}

// Crash stops a member abruptly. A durable member's disk keeps only what
// was synced; an ephemeral member is gone.
func (c *StoreCluster) Crash(id qpb.ReplicaID) error {
	m := c.Member(id)
	if m == nil || m.M == nil {
		return fmt.Errorf("replica %d is not running", id)
	}
	c.net.Isolate(id)
	c.mu.Lock()
	clone := m.FS.CrashClone(vfs.CrashOptions{Rand: rand.New(rand.NewPCG(c.rng.Uint64(), 1)), TornWrites: true})
	c.mu.Unlock()
	m.stop()
	c.mu.Lock()
	m.M, m.Store, m.FS = nil, nil, clone
	c.mu.Unlock()
	c.net.mu.Lock()
	for k := range c.net.blocked {
		if k[0] == id || k[1] == id {
			delete(c.net.blocked, k)
		}
	}
	c.net.mu.Unlock()
	return nil
}

// Restart starts a crashed durable member from its disk.
func (c *StoreCluster) Restart(id qpb.ReplicaID) error {
	if c.opts.Ephemeral {
		return errors.New("an ephemeral member cannot restart")
	}
	m := c.Member(id)
	if m == nil || m.M != nil {
		return fmt.Errorf("replica %d is running or unknown", id)
	}
	return c.start(m)
}

// WaitConverged waits until every running member has applied the same
// prefix and holds identical store state.
func (c *StoreCluster) WaitConverged(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var ref []byte
		var refApplied uint64
		same, last := true, ""
		for _, id := range c.Running() {
			m := c.Member(id)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			st, err := m.M.Node().Status(ctx)
			cancel()
			if err != nil {
				same, last = false, fmt.Sprintf("replica %d: %v", id, err)
				break
			}
			snap, _ := m.Store.StateMachine().Snapshot()
			if ref == nil {
				ref, refApplied = snap, st.Applied
				continue
			}
			if st.Applied != refApplied || !bytes.Equal(snap, ref) {
				same, last = false, fmt.Sprintf("replica %d applied %d, reference %d", id, st.Applied, refApplied)
				break
			}
		}
		if same {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cluster did not converge: %s", last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Close stops every member and proxy.
func (c *StoreCluster) Close() {
	for _, id := range c.Running() {
		c.Member(id).stop()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range c.members {
		m.M, m.Store = nil, nil
		m.Proxy.Close()
	}
}

// StoreDriver runs operations against the stores of a StoreCluster. Each
// operation goes to one running member, rotating after a failure.
type StoreDriver struct {
	// Stores returns the stores to use (StoreCluster.Stores).
	Stores func() []*store.Store
	// EpochOf, if set, returns the epoch a store serves (0: none yet).
	// An operation is tagged with its epoch; one that straddles a change
	// is reported failed (a read) or unknown (a write).
	EpochOf func(*store.Store) uint64
	// Stale reads local state without a read barrier. Not linearizable:
	// used by a canary the checker must fail.
	Stale bool
	// Start picks the first member to use (spread workers over members).
	Start int
	next  int
	init  bool
	epoch uint64
}

// LastEpoch is the epoch of the driver's last operation.
func (d *StoreDriver) LastEpoch() uint64 { return d.epoch }

// Ops implements Driver.
func (d *StoreDriver) Ops() []string {
	return []string{"get", "put", "delete", "cas", "casv", "create"}
}

// Close implements Driver.
func (d *StoreDriver) Close() {}

// Do implements Driver.
func (d *StoreDriver) Do(ctx context.Context, in Input) (Output, string) {
	if !d.init {
		d.next, d.init = d.Start, true
	}
	for {
		stores := d.Stores()
		if len(stores) == 0 {
			if err := sleepCtx(ctx, 10*time.Millisecond); err != nil {
				return d.fail(in)
			}
			continue
		}
		s := stores[d.next%len(stores)]
		var out Output
		var outcome string
		if d.EpochOf == nil {
			out, outcome = d.do(ctx, s, in)
		} else {
			e := d.EpochOf(s)
			if e == 0 {
				outcome = "failed"
			} else {
				out, outcome = d.do(ctx, s, in)
				if after := d.EpochOf(s); after != e && outcome != "failed" {
					if in.Op == "get" {
						outcome = "failed"
					} else {
						out, outcome = Output{Unknown: true}, "unknown"
					}
				}
				d.epoch = e
			}
		}
		if outcome == "ok" || outcome == "unknown" || ctx.Err() != nil {
			return out, outcome
		}
		d.next++ // failed: try another member while time remains
		if err := sleepCtx(ctx, 10*time.Millisecond); err != nil {
			return d.fail(in)
		}
	}
}

func (d *StoreDriver) fail(in Input) (Output, string) {
	return Output{}, "failed"
}

func (d *StoreDriver) do(ctx context.Context, s *store.Store, in Input) (Output, string) {
	return StoreOp(ctx, s, in, d.Stale)
}

// StoreOp runs one traffic operation on s and classifies its outcome as
// Driver.Do does. stale reads local state without a read barrier. The
// Kubernetes end-to-end test app serves it over HTTP.
func StoreOp(ctx context.Context, s *store.Store, in Input, stale bool) (Output, string) {
	if in.Op == "get" {
		var opts []store.ReadOption
		if stale {
			opts = append(opts, store.Stale())
		}
		kv, ok, _, err := s.Get(ctx, in.Key, opts...)
		if err != nil {
			return Output{}, "failed"
		}
		return Output{Found: ok, Value: string(kv.Value), Version: kv.Version}, "ok"
	}
	var r store.Result
	var err error
	v := []byte(in.Value)
	switch in.Op {
	case "put":
		r, err = s.Put(ctx, in.Key, v)
	case "delete":
		r, err = s.Delete(ctx, in.Key)
	case "cas":
		r, err = s.Put(ctx, in.Key, v, store.When(store.IfValue([]byte(in.Expected))))
	case "casv":
		r, err = s.Put(ctx, in.Key, v, store.When(store.IfVersion(in.ExpectVersion)))
	case "create":
		r, err = s.Put(ctx, in.Key, v, store.When(store.IfAbsent()))
	}
	switch {
	case err == nil:
		out := Output{Found: r.Found, Succeeded: r.OK, Version: r.Version}
		if in.Op == "delete" {
			out.Version = 0
		}
		return out, "ok"
	case errors.Is(err, store.ErrNotApplied), errors.Is(err, store.ErrNotRunning):
		return Output{}, "failed"
	}
	var pe *store.PendingError
	if errors.As(err, &pe) {
		// Give the write a little longer to settle before calling it
		// unknown, as a caller holding the handle would.
		wctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if r, err := pe.Wait(wctx); err == nil {
			out := Output{Found: r.Found, Succeeded: r.OK, Version: r.Version}
			if in.Op == "delete" {
				out.Version = 0
			}
			return out, "ok"
		}
	}
	return Output{Unknown: true}, "unknown"
}
