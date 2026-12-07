package embed

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

// listSM records applied entries.
type listSM struct {
	mu   sync.Mutex
	data []string
}

func (s *listSM) Apply(e quepaxa.CommittedEntry) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = append(s.data, string(e.Entry.Data))
	return len(s.data)
}
func (s *listSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b []byte
	for _, d := range s.data {
		b = binary.AppendUvarint(b, uint64(len(d)))
		b = append(b, d...)
	}
	return b, nil
}
func (s *listSM) Restore(b []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = nil
	for len(b) > 0 {
		n, k := binary.Uvarint(b)
		if k <= 0 || uint64(len(b)-k) < n {
			return errors.New("corrupt snapshot")
		}
		s.data = append(s.data, string(b[k:k+int(n)]))
		b = b[k+int(n):]
	}
	return nil
}
func (s *listSM) has(v string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.data, v)
}

// testNet hands out peer listeners that can cut a member off: connections
// to or from an isolated member are refused, and open ones are closed.
type testNet struct {
	mu       sync.Mutex
	isolated map[qpb.ReplicaID]bool
	conns    map[qpb.ReplicaID][]*taggedConn // by accepting member
}

type taggedConn struct {
	net.Conn
	r    *bufio.Reader
	from qpb.ReplicaID
}

func (c *taggedConn) Read(b []byte) (int, error) { return c.r.Read(b) }

func newTestNet() *testNet {
	return &testNet{isolated: map[qpb.ReplicaID]bool{}, conns: map[qpb.ReplicaID][]*taggedConn{}}
}

type netListener struct {
	net.Listener
	n  *testNet
	id qpb.ReplicaID
}

func (n *testNet) listen(t *testing.T, id qpb.ReplicaID) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return &netListener{Listener: ln, n: n, id: id}
}

func (l *netListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		r := bufio.NewReader(c)
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		hdr, err := r.Peek(20) // magic, cluster ID, sender
		_ = c.SetReadDeadline(time.Time{})
		if err != nil {
			_ = c.Close()
			continue
		}
		tc := &taggedConn{Conn: c, r: r, from: qpb.ReplicaID(binary.BigEndian.Uint64(hdr[12:20]))}
		l.n.mu.Lock()
		blocked := l.n.isolated[l.id] || l.n.isolated[tc.from]
		if !blocked {
			l.n.conns[l.id] = append(l.n.conns[l.id], tc)
		}
		l.n.mu.Unlock()
		if blocked {
			_ = c.Close()
			continue
		}
		return tc, nil
	}
}

func (n *testNet) isolate(id qpb.ReplicaID, on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isolated[id] = on
	if !on {
		return
	}
	for acc, cs := range n.conns {
		kept := cs[:0]
		for _, c := range cs {
			if acc == id || c.from == id {
				_ = c.Close()
			} else {
				kept = append(kept, c)
			}
		}
		n.conns[acc] = kept
	}
}

type cluster struct {
	t   *testing.T
	net *testNet
	m   map[qpb.ReplicaID]*Member
	sm  map[qpb.ReplicaID]*listSM
	lns map[qpb.ReplicaID]net.Listener
}

func baseConfig(id qpb.ReplicaID, sm *listSM, ln net.Listener) Config {
	return Config{
		ID: id, ClusterID: 42, Ephemeral: true, InsecurePeers: true,
		PeerListener: ln, StateMachine: sm, Alpha: 8,
		TickInterval: 2 * time.Millisecond, SnapshotEvery: 20,
		AddressGrace: 200 * time.Millisecond,
	}
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, net: newTestNet(), m: map[qpb.ReplicaID]*Member{}, sm: map[qpb.ReplicaID]*listSM{}, lns: map[qpb.ReplicaID]net.Listener{}}
	initial := map[qpb.ReplicaID]string{}
	for i := 1; i <= n; i++ {
		id := qpb.ReplicaID(i)
		c.lns[id] = c.net.listen(t, id)
		initial[id] = c.lns[id].Addr().String()
	}
	for i := 1; i <= n; i++ {
		id := qpb.ReplicaID(i)
		c.sm[id] = &listSM{}
		cfg := baseConfig(id, c.sm[id], c.lns[id])
		cfg.InitialCluster = initial
		m, err := Start(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.m[id] = m
	}
	t.Cleanup(func() {
		for _, m := range c.m {
			m.Stop()
		}
	})
	return c
}

// join starts a new member, adds it as a learner through via, and returns it.
func (c *cluster) join(id, via qpb.ReplicaID, seeds map[qpb.ReplicaID]string) *Member {
	c.t.Helper()
	c.lns[id] = c.net.listen(c.t, id)
	c.sm[id] = &listSM{}
	cfg := baseConfig(id, c.sm[id], c.lns[id])
	cfg.UUID = uint64(id) * 1000
	cfg.Join = seeds
	m, err := Start(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.m[id] = m
	if _, err := c.m[via].AddLearner(ctx(c.t), id, cfg.UUID, m.AdvertiseAddr()); err != nil {
		c.t.Fatal(err)
	}
	return m
}

func ctx(t *testing.T) context.Context {
	cx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return cx
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *cluster) promote(via, id qpb.ReplicaID) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("promoting %d", id), func() bool {
		_, err := c.m[via].Promote(ctx(c.t), id, false)
		// Not ready yet, or via has not applied the AddLearner yet.
		if err != nil && !errors.Is(err, ErrLearnerNotReady) && !errors.Is(err, quepaxa.ErrConfNotMember) {
			c.t.Fatal(err)
		}
		return err == nil
	})
}

func (c *cluster) safe(asker, id qpb.ReplicaID) bool {
	ok, err := c.m[asker].SafeToDecommission(ctx(c.t), id)
	if err != nil {
		c.t.Fatal(err)
	}
	return ok
}

func TestStartValidation(t *testing.T) {
	sm := &listSM{}
	for name, cfg := range map[string]Config{
		"no storage":             {ID: 1, ClusterID: 1, StateMachine: sm},
		"both storages":          {ID: 1, ClusterID: 1, StateMachine: sm, Ephemeral: true, DataDir: t.TempDir(), InsecurePeers: true},
		"ephemeral without TLS":  {ID: 1, ClusterID: 1, StateMachine: sm, Ephemeral: true},
		"ephemeral without ID":   {ClusterID: 1, StateMachine: sm, Ephemeral: true, InsecurePeers: true},
		"no state machine":       {ID: 1, ClusterID: 1, Ephemeral: true, InsecurePeers: true},
		"durable with a UUID":    {ID: 1, ClusterID: 1, StateMachine: sm, DataDir: t.TempDir(), UUID: 5},
		"not in initial cluster": {ID: 1, ClusterID: 1, StateMachine: sm, Ephemeral: true, InsecurePeers: true, PeerListen: "127.0.0.1:0", InitialCluster: map[qpb.ReplicaID]string{2: "x"}},
	} {
		if m, err := Start(cfg); err == nil {
			m.Stop()
			t.Errorf("%s: Start succeeded", name)
		}
	}
}

// TestDurableRestart: a durable member keeps its identity and data.
func TestDurableRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{ID: 1, ClusterID: 9, DataDir: dir, PeerListen: "127.0.0.1:0", StateMachine: &listSM{}, TickInterval: 2 * time.Millisecond,
		InitialCluster: map[qpb.ReplicaID]string{1: "127.0.0.1:0"}}
	m, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	uuid := m.UUID()
	if _, err := m.Node().Propose(ctx(t), []byte("a")); err != nil {
		t.Fatal(err)
	}
	m.Stop()
	sm := &listSM{}
	m, err = Start(Config{DataDir: dir, PeerListen: "127.0.0.1:0", StateMachine: sm, TickInterval: 2 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Stop()
	if m.ID() != 1 || m.ClusterID() != 9 || m.UUID() != uuid || m.WAL() == nil || m.Ephemeral() {
		t.Fatalf("identity after restart: id=%d cluster=%d uuid=%d", m.ID(), m.ClusterID(), m.UUID())
	}
	if err := m.Node().ReadBarrier(ctx(t)); err != nil {
		t.Fatal(err)
	}
	if !sm.has("a") {
		t.Fatal("write lost across restart")
	}
}

// TestReplaceWithOneSeed: a new member that knows only one seed address
// learns every peer's address from the configuration it receives in its
// snapshot, so the cluster keeps working after the seed is removed.
func TestReplaceWithOneSeed(t *testing.T) {
	c := newCluster(t, 3)
	if _, err := c.m[1].Node().Propose(ctx(t), []byte("before")); err != nil {
		t.Fatal(err)
	}
	c.join(4, 1, map[qpb.ReplicaID]string{1: c.m[1].AdvertiseAddr()})
	c.promote(2, 4)
	if _, err := c.m[2].Remove(ctx(t), 1); err != nil {
		t.Fatal(err)
	}
	eventually(t, "replica 1's own gate", func() bool { return c.safe(1, 1) })
	c.m[1].Stop()
	delete(c.m, 1)
	if _, err := c.m[4].Node().Propose(ctx(t), []byte("after")); err != nil {
		t.Fatal(err)
	}
	for _, id := range []qpb.ReplicaID{2, 3, 4} {
		eventually(t, fmt.Sprintf("replica %d applying", id), func() bool { return c.sm[id].has("after") && c.sm[id].has("before") })
	}
	v, err := c.m[4].View(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(v.Config.Voters(), []qpb.ReplicaID{2, 3, 4}) || v.Removed {
		t.Fatalf("view: %+v", v)
	}
	eventually(t, "settled", func() bool { v, _ := c.m[4].View(ctx(t)); return v.Settled })
	// IDs are never reused.
	if _, err := c.m[2].AddLearner(ctx(t), 1, 0, "127.0.0.1:1"); !errors.Is(err, ErrRejected) {
		t.Fatalf("re-adding ID 1: got %v, want ErrRejected", err)
	}
}

// TestRemovedWhilePartitioned: a member removed while cut off still learns,
// once the partition heals, that it may stop, even though the others have
// meanwhile passed its gate and dropped its address.
func TestRemovedWhilePartitioned(t *testing.T) {
	c := newCluster(t, 4)
	if _, err := c.m[1].Node().Propose(ctx(t), []byte("a")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "replica 4 applying", func() bool { return c.sm[4].has("a") })
	c.net.isolate(4, true)
	if _, err := c.m[1].Remove(ctx(t), 4); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the gate holding at 1", func() bool { return c.safe(1, 4) })
	// Let the others drop replica 4's address.
	time.Sleep(1500 * time.Millisecond)
	for _, id := range []qpb.ReplicaID{1, 2, 3} {
		c.m[id].mu.Lock()
		_, kept := c.m[id].addrs[4]
		c.m[id].mu.Unlock()
		if kept {
			t.Fatalf("replica %d still lists the removed member's address", id)
		}
	}
	if v, _ := c.m[4].View(ctx(t)); v.Removed {
		t.Fatal("the isolated member already knows it was removed")
	}
	c.net.isolate(4, false)
	eventually(t, "replica 4 learning that it may stop", func() bool {
		v, err := c.m[4].View(ctx(t))
		if err != nil || !v.Removed {
			return false
		}
		return c.safe(4, 4)
	})
	if _, err := c.m[4].Node().Propose(ctx(t), []byte("x")); !errors.Is(err, ErrRemoved) {
		t.Fatalf("propose at removed member: got %v, want ErrRemoved", err)
	}
}
