package framework

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/client"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/server"
	"github.com/zachaller/quepaxa-go/vfs"
)

// Cluster is what scenarios drive. InProc implements it with servers in
// the test process; the e2e suite implements it with OS processes.
type Cluster interface {
	// Endpoints returns the client URLs of every member ever started
	// (stable across restarts), for clients that fail over.
	Endpoints() []string
	// Running returns the IDs of running members.
	Running() []qpb.ReplicaID
	// Crash stops a member abruptly, losing everything not synced.
	Crash(id qpb.ReplicaID) error
	// Restart starts a crashed member from its data directory.
	Restart(id qpb.ReplicaID) error
	// Net is the peer network fault injector.
	Net() *Network
}

// InProcOptions configures an in-process cluster.
type InProcOptions struct {
	Members       int
	Alpha         uint64        // default 16
	SnapshotEvery uint64        // default 500
	Tick          time.Duration // default 2ms
	Seed          uint64
	Logger        *slog.Logger
}

// Member is one replica of an in-process cluster.
type Member struct {
	ID       qpb.ReplicaID
	FS       *vfs.MemFS
	Proxy    *Proxy
	Srv      *server.Server
	Endpoint string
	clientLn string
	removed  bool
}

// InProc is a cluster of in-process servers whose peer traffic goes
// through a fault proxy and whose disks are in-memory filesystems with
// power-loss semantics.
type InProc struct {
	t       testing.TB
	opts    InProcOptions
	net     *Network
	rng     *rand.Rand
	mu      sync.Mutex
	members map[qpb.ReplicaID]*Member
	nextID  qpb.ReplicaID
	initial map[qpb.ReplicaID]string
	clients []*client.Client
}

// StartInProc starts a bootstrapped cluster. It is stopped at test cleanup.
func StartInProc(t testing.TB, opts InProcOptions) *InProc {
	t.Helper()
	if opts.Alpha == 0 {
		opts.Alpha = 16
	}
	if opts.SnapshotEvery == 0 {
		opts.SnapshotEvery = 500
	}
	if opts.Tick == 0 {
		opts.Tick = 2 * time.Millisecond
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	c := &InProc{t: t, opts: opts, net: NewNetwork(opts.Seed), rng: rand.New(rand.NewPCG(opts.Seed, 99)), members: map[qpb.ReplicaID]*Member{}, initial: map[qpb.ReplicaID]string{}}
	for i := 1; i <= opts.Members; i++ {
		id := qpb.ReplicaID(i)
		p, err := c.net.AddProxy(id, "")
		if err != nil {
			t.Fatal(err)
		}
		c.members[id] = &Member{ID: id, FS: vfs.NewMem(), Proxy: p}
		c.initial[id] = p.Addr()
	}
	c.nextID = qpb.ReplicaID(opts.Members + 1)
	for _, id := range sortedMemberIDs(c.members) {
		if err := c.start(c.members[id], c.initial, nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(c.Close)
	return c
}

func sortedMemberIDs(m map[qpb.ReplicaID]*Member) []qpb.ReplicaID {
	var ids []qpb.ReplicaID
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (c *InProc) start(m *Member, initial, join map[qpb.ReplicaID]string) error {
	pln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	addr := m.clientLn
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var cln net.Listener
	for i := 0; ; i++ {
		if cln, err = net.Listen("tcp", addr); err == nil {
			break
		}
		if i == 50 {
			_ = pln.Close()
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.mu.Lock()
	m.clientLn = cln.Addr().String()
	m.Endpoint = "http://" + m.clientLn
	c.mu.Unlock()
	m.Proxy.SetTarget(pln.Addr().String())
	srv, err := server.Start(server.Config{
		ID: m.ID, ClusterID: 1, DataDir: "/data", FS: m.FS,
		PeerListener: pln, PeerAdvertise: m.Proxy.Addr(), ClientListener: cln,
		InitialCluster: initial, Join: join, Alpha: c.opts.Alpha,
		TickInterval: c.opts.Tick, SnapshotEvery: c.opts.SnapshotEvery,
		RequestTimeout: 5 * time.Second,
		Core:           quepaxa.Config{Window: int(c.opts.Alpha)},
		Logger:         c.opts.Logger,
	})
	if err != nil {
		_ = pln.Close()
		_ = cln.Close()
		return err
	}
	c.mu.Lock()
	m.Srv = srv
	c.mu.Unlock()
	return nil
}

// Net implements Cluster.
func (c *InProc) Net() *Network { return c.net }

// Member returns a member.
func (c *InProc) Member(id qpb.ReplicaID) *Member {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members[id]
}

// Endpoints implements Cluster.
func (c *InProc) Endpoints() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var eps []string
	for _, id := range sortedMemberIDs(c.members) {
		if m := c.members[id]; m.Endpoint != "" && !m.removed {
			eps = append(eps, m.Endpoint)
		}
	}
	return eps
}

// Running implements Cluster.
func (c *InProc) Running() []qpb.ReplicaID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []qpb.ReplicaID
	for _, id := range sortedMemberIDs(c.members) {
		if c.members[id].Srv != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// Voters returns the running members that are voters in the newest
// configuration known to any running member.
func (c *InProc) Voters() []qpb.ReplicaID {
	for _, id := range c.Running() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		st, err := c.Member(id).Srv.Node().Status(ctx)
		cancel()
		if err == nil && len(st.Config.Members) > 0 {
			return st.Config.Voters()
		}
	}
	return nil
}

// Crash simulates power loss: the member is cut off from the network, its
// disk keeps only what was synced (with torn unsynced writes), and its
// process stops.
func (c *InProc) Crash(id qpb.ReplicaID) error {
	c.mu.Lock()
	m := c.members[id]
	c.mu.Unlock()
	if m == nil || m.Srv == nil {
		return fmt.Errorf("replica %d is not running", id)
	}
	// Isolate first so nothing the crashed state does not contain leaves
	// after the crash point.
	c.net.Isolate(id)
	c.mu.Lock()
	clone := m.FS.CrashClone(vfs.CrashOptions{Rand: rand.New(rand.NewPCG(c.rng.Uint64(), 1)), TornWrites: true})
	c.mu.Unlock()
	m.Srv.Stop()
	c.mu.Lock()
	m.Srv, m.FS = nil, clone
	c.mu.Unlock()
	c.unisolate(id)
	return nil
}

// unisolate removes the isolation rules of id (and only those).
func (c *InProc) unisolate(id qpb.ReplicaID) {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	for k := range c.net.blocked {
		if k[0] == id || k[1] == id {
			delete(c.net.blocked, k)
		}
	}
}

// Restart implements Cluster.
func (c *InProc) Restart(id qpb.ReplicaID) error {
	c.mu.Lock()
	m := c.members[id]
	c.mu.Unlock()
	if m == nil || m.Srv != nil {
		return fmt.Errorf("replica %d is running or unknown", id)
	}
	return c.start(m, c.initial, c.peerMap())
}

func (c *InProc) peerMap() map[qpb.ReplicaID]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[qpb.ReplicaID]string{}
	for id, m := range c.members {
		out[id] = m.Proxy.Addr()
	}
	return out
}

// CrashAll power-fails every running member at the same instant.
func (c *InProc) CrashAll() []qpb.ReplicaID {
	ids := c.Running()
	for _, id := range ids {
		c.net.Isolate(id)
	}
	clones := map[qpb.ReplicaID]*vfs.MemFS{}
	c.mu.Lock()
	for _, id := range ids {
		clones[id] = c.members[id].FS.CrashClone(vfs.CrashOptions{Rand: rand.New(rand.NewPCG(c.rng.Uint64(), 2)), TornWrites: true})
	}
	c.mu.Unlock()
	for _, id := range ids {
		m := c.Member(id)
		m.Srv.Stop()
		c.mu.Lock()
		m.Srv, m.FS = nil, clones[id]
		c.mu.Unlock()
	}
	c.net.Heal()
	return ids
}

// Client returns a client for every endpoint.
func (c *InProc) Client() *client.Client {
	cl, err := client.New(client.Config{Endpoints: c.Endpoints(), AttemptTimeout: 2 * time.Second})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.clients = append(c.clients, cl)
	c.mu.Unlock()
	return cl
}

// refreshClients points every client made by Client at the current members.
func (c *InProc) refreshClients() {
	eps := c.Endpoints()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cl := range c.clients {
		cl.SetEndpoints(eps)
	}
}

// ReplaceMember adds a new member as a learner, waits for it to catch up,
// promotes it, removes victim, waits until victim is safe to decommission
// and stops it. It returns the new member's ID.
func (c *InProc) ReplaceMember(ctx context.Context, victim qpb.ReplicaID) (qpb.ReplicaID, error) {
	cl, err := client.New(client.Config{Endpoints: c.Endpoints(), AttemptTimeout: 2 * time.Second})
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	c.mu.Lock()
	id := c.nextID
	c.nextID++
	c.mu.Unlock()
	p, err := c.net.AddProxy(id, "")
	if err != nil {
		return 0, err
	}
	m := &Member{ID: id, FS: vfs.NewMem(), Proxy: p}
	if _, err := cl.AddLearner(ctx, uint64(id), p.Addr()); err != nil && !memberIs(ctx, cl, id, func(m *client.Member) bool { return m != nil }) {
		return 0, fmt.Errorf("add learner %d: %w", id, err)
	}
	c.mu.Lock()
	c.members[id] = m
	c.mu.Unlock()
	if err := c.start(m, nil, c.peerMap()); err != nil {
		return 0, err
	}
	defer c.refreshClients()
	for {
		st, err := cl.StatusOf(ctx, m.Endpoint)
		if err == nil && st.DurableCommit > 0 {
			// Caught up to within a few slots of a voter?
			ref, rerr := cl.StatusOf(ctx, c.anyEndpoint(id))
			if rerr == nil && st.DurableCommit+8 >= ref.Commit {
				break
			}
		}
		if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
			return 0, fmt.Errorf("learner %d did not catch up: %w", id, err)
		}
	}
	// A retried change may find its first attempt already applied.
	if _, err := cl.Promote(ctx, uint64(id)); err != nil && !memberIs(ctx, cl, id, func(m *client.Member) bool { return m != nil && m.Voter }) {
		return 0, fmt.Errorf("promote %d: %w", id, err)
	}
	if _, err := cl.Remove(ctx, uint64(victim)); err != nil && !memberIs(ctx, cl, victim, func(m *client.Member) bool { return m == nil }) {
		return 0, fmt.Errorf("remove %d: %w", victim, err)
	}
	for {
		ok, err := cl.SafeToDecommission(ctx, uint64(victim))
		if err == nil && ok {
			break
		}
		if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
			return 0, fmt.Errorf("replica %d never safe to decommission: %w", victim, err)
		}
	}
	if v := c.Member(victim); v != nil && v.Srv != nil {
		v.Srv.Stop()
		c.mu.Lock()
		v.Srv, v.removed = nil, true
		c.mu.Unlock()
	} else if v != nil {
		c.mu.Lock()
		v.removed = true
		c.mu.Unlock()
	}
	return id, nil
}

// memberIs reports whether the newest configuration's entry for id (nil
// if absent) satisfies f.
func memberIs(ctx context.Context, cl *client.Client, id qpb.ReplicaID, f func(*client.Member) bool) bool {
	ms, err := cl.Members(ctx)
	if err != nil {
		return false
	}
	for i := range ms {
		if ms[i].ID == uint64(id) {
			return f(&ms[i])
		}
	}
	return f(nil)
}

func (c *InProc) anyEndpoint(except qpb.ReplicaID) string {
	for _, id := range c.Running() {
		if id != except {
			return c.Member(id).Endpoint
		}
	}
	return ""
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// WaitConverged waits until every running member has applied the same
// prefix and holds byte-identical state machine snapshots.
func (c *InProc) WaitConverged(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last string
	for {
		ids := c.Running()
		var ref []byte
		var refApplied uint64
		same := len(ids) > 0
		last = ""
		for _, id := range ids {
			m := c.Member(id)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			st, err := m.Srv.Node().Status(ctx)
			cancel()
			if err != nil {
				same = false
				last = fmt.Sprintf("replica %d: %v", id, err)
				break
			}
			snap, _ := m.Srv.KV().Snapshot()
			if ref == nil {
				ref, refApplied = snap, st.Applied
				continue
			}
			if st.Applied != refApplied || !bytes.Equal(snap, ref) {
				same = false
				last = fmt.Sprintf("replica %d applied %d, reference %d", id, st.Applied, refApplied)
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
func (c *InProc) Close() {
	for _, id := range c.Running() {
		c.Member(id).Srv.Stop()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range c.members {
		m.Srv = nil
		m.Proxy.Close()
	}
}
