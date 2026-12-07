package node

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/transport/memnet"
)

// listSM appends every applied entry's data.
type listSM struct {
	mu   sync.Mutex
	list []string
}

func (s *listSM) Apply(e quepaxa.CommittedEntry) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.list = append(s.list, string(e.Entry.Data))
	return len(s.list)
}

func (s *listSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(s.list)
	return b.Bytes(), err
}

func (s *listSM) Restore(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.list = nil
	if len(data) == 0 {
		return nil
	}
	return gob.NewDecoder(bytes.NewReader(data)).Decode(&s.list)
}

func (s *listSM) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.list...)
}

type cluster struct {
	t     *testing.T
	net   *memnet.Network
	conf  qpb.Config
	nodes map[qpb.ReplicaID]*Node
	store map[qpb.ReplicaID]*MemStorage
	sms   map[qpb.ReplicaID]*listSM
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, net: memnet.New(1), nodes: map[qpb.ReplicaID]*Node{}, store: map[qpb.ReplicaID]*MemStorage{}, sms: map[qpb.ReplicaID]*listSM{}}
	var ids []qpb.ReplicaID
	for i := 1; i <= n; i++ {
		ids = append(ids, qpb.ReplicaID(i))
	}
	c.conf = quepaxa.NewBootstrapConfig(qpb.ClusterParams{ClusterID: 7, Alpha: 8}, ids...)
	for _, id := range ids {
		st := NewMemStorage()
		if err := st.Bootstrap(c.conf); err != nil {
			t.Fatal(err)
		}
		c.store[id] = st
		c.start(id)
	}
	t.Cleanup(c.stop)
	return c
}

func (c *cluster) start(id qpb.ReplicaID) {
	c.t.Helper()
	if c.store[id] == nil {
		c.store[id] = NewMemStorage()
	}
	sm := &listSM{}
	c.sms[id] = sm
	nd, err := Start(Config{
		Core:          quepaxa.Config{ID: id, Window: 8},
		Storage:       c.store[id],
		Transport:     c.net.Endpoint(id),
		StateMachine:  sm,
		TickInterval:  time.Millisecond,
		SnapshotEvery: 50,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = nd
	c.net.Register(id, nd.Step)
}

// dump logs every running replica's status (on failure).
func (c *cluster) dump() {
	for id, n := range c.nodes {
		cx, cancel := context.WithTimeout(context.Background(), time.Second)
		st, err := n.Status(cx)
		cancel()
		c.t.Logf("replica %d: %+v %v", id, st, err)
	}
}

func (c *cluster) kill(id qpb.ReplicaID) {
	c.net.Unregister(id)
	c.nodes[id].Stop()
	delete(c.nodes, id)
}

func (c *cluster) stop() {
	c.net.Close()
	for _, n := range c.nodes {
		n.Stop()
	}
}

func ctx(t *testing.T) context.Context {
	cx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return cx
}

// waitConverged waits until every running replica has applied the same
// sequence of entries, of at least n entries.
func (c *cluster) waitConverged(n int) []string {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var ref []string
		ok := true
		for id := range c.nodes {
			l := c.sms[id].snapshot()
			if ref == nil {
				ref = l
			}
			if len(l) < n || len(l) != len(ref) {
				ok = false
				break
			}
		}
		if ok {
			for id := range c.nodes {
				l := c.sms[id].snapshot()
				for i := range ref {
					if l[i] != ref[i] {
						c.t.Fatalf("replica %d diverges at %d: %q vs %q", id, i, l[i], ref[i])
					}
				}
			}
			return ref
		}
		if time.Now().After(deadline) {
			for id := range c.nodes {
				c.t.Logf("replica %d applied %d", id, len(c.sms[id].snapshot()))
			}
			c.t.Fatalf("not converged to %d entries", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestProposeAndConverge(t *testing.T) {
	c := newCluster(t, 3)
	cx := ctx(t)
	var wg sync.WaitGroup
	const per = 50
	for id := range c.nodes {
		wg.Add(1)
		go func(n *Node) {
			defer wg.Done()
			for i := range per {
				res, err := n.Propose(cx, []byte(fmt.Sprintf("%d-%d", n.ID(), i)))
				if err != nil {
					t.Errorf("propose: %v", err)
					return
				}
				if res.Entry.Slot == 0 {
					t.Errorf("no slot in result")
				}
			}
		}(c.nodes[id])
	}
	wg.Wait()
	l := c.waitConverged(3 * per)
	seen := map[string]bool{}
	for _, v := range l {
		if seen[v] {
			t.Fatalf("applied twice: %q", v)
		}
		seen[v] = true
	}
	if len(seen) != 3*per {
		t.Fatalf("applied %d distinct entries, want %d", len(seen), 3*per)
	}
}

func TestReadBarrier(t *testing.T) {
	c := newCluster(t, 3)
	cx := ctx(t)
	if _, err := c.nodes[1].Propose(cx, []byte("x")); err != nil {
		t.Fatal(err)
	}
	// After a barrier on replica 3, the write acked on replica 1 is applied
	// on replica 3.
	if err := c.nodes[3].ReadBarrier(cx); err != nil {
		t.Fatal(err)
	}
	if l := c.sms[3].snapshot(); len(l) == 0 || l[0] != "x" {
		t.Fatalf("replica 3 state after barrier: %v", l)
	}
}

func TestLossyNetworkAndRestart(t *testing.T) {
	c := newCluster(t, 3)
	c.net.SetDropRate(0.1)
	c.net.SetDelay(0, 2*time.Millisecond)
	cx := ctx(t)
	for i := range 30 {
		if _, err := c.nodes[1].Propose(cx, []byte(fmt.Sprintf("a%d", i))); err != nil && !errors.Is(err, ErrResultCompacted) {
			t.Fatal(err)
		}
	}
	c.kill(3)
	for i := range 30 {
		// ErrResultCompacted means applied (within a snapshot this replica
		// installed while catching up through the lossy network).
		if _, err := c.nodes[2].Propose(cx, []byte(fmt.Sprintf("b%d", i))); err != nil && !errors.Is(err, ErrResultCompacted) {
			c.dump()
			t.Fatal(err)
		}
	}
	// Restart replica 3 from its (in-memory) storage: it catches up,
	// possibly through a snapshot.
	c.start(3)
	for i := range 30 {
		if _, err := c.nodes[3].Propose(cx, []byte(fmt.Sprintf("c%d", i))); err != nil && !errors.Is(err, ErrResultCompacted) {
			t.Fatal(err)
		}
	}
	c.net.SetDropRate(0)
	c.waitConverged(90)
}

func TestMembershipChange(t *testing.T) {
	c := newCluster(t, 3)
	cx := ctx(t)
	if _, err := c.nodes[1].Propose(cx, []byte("before")); err != nil {
		t.Fatal(err)
	}
	// Add replica 4 as a learner, wait until it caught up, promote it,
	// then remove replica 1.
	if _, err := c.nodes[1].ProposeConfChange(cx, qpb.ConfChange{Type: qpb.ConfAddLearner, ID: 4}); err != nil {
		t.Fatal(err)
	}
	c.start(4)
	deadline := time.Now().Add(20 * time.Second)
	for {
		st, err := c.nodes[4].Status(cx)
		if err != nil {
			t.Fatal(err)
		}
		if st.DurableCommit > 0 && st.Config.IsVoter(1) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("learner did not catch up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := c.nodes[2].ProposeConfChange(cx, qpb.ConfChange{Type: qpb.ConfPromote, ID: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodes[2].ProposeConfChange(cx, qpb.ConfChange{Type: qpb.ConfRemove, ID: 1}); err != nil {
		t.Fatal(err)
	}
	// A rejected change reports its error.
	if _, err := c.nodes[2].ProposeConfChange(cx, qpb.ConfChange{Type: qpb.ConfPromote, ID: 99}); err == nil {
		t.Fatal("promoting an unknown replica succeeded")
	}
	for i := range 20 {
		if _, err := c.nodes[4].Propose(cx, []byte(fmt.Sprintf("after%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// Replica 1 eventually becomes safe to decommission.
	deadline = time.Now().Add(20 * time.Second)
	for {
		var safe bool
		if err := c.nodes[2].Do(cx, func(rn *quepaxa.RawNode) { safe, _ = rn.SafeToDecommission(1) }); err != nil {
			t.Fatal(err)
		}
		if safe {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replica 1 never safe to decommission")
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.kill(1)
	if _, err := c.nodes[3].Propose(cx, []byte("last")); err != nil {
		t.Fatal(err)
	}
	c.waitConverged(22)
}

func TestStopFailsPending(t *testing.T) {
	c := newCluster(t, 3)
	// Isolate replica 1 so its proposal cannot be decided.
	c.net.Isolate(1, []qpb.ReplicaID{1, 2, 3})
	errc := make(chan error, 1)
	go func() {
		_, err := c.nodes[1].Propose(context.Background(), []byte("stuck"))
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	c.kill(1)
	select {
	case err := <-errc:
		if err != ErrStopped {
			t.Fatalf("got %v, want ErrStopped", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pending proposal not failed by Stop")
	}
	if _, err := c.nodes[2].Status(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestRemovedFailsPending: a proposal waiting at a replica that is then
// removed fails with ErrRemoved (it can never be applied), and later
// proposals there fail at once.
func TestRemovedFailsPending(t *testing.T) {
	c := newCluster(t, 4)
	cx := ctx(t)
	if _, err := c.nodes[1].Propose(cx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	// Replica 4 still hears the others, but nothing it sends arrives.
	for _, o := range []qpb.ReplicaID{1, 2, 3} {
		c.net.Block(4, o)
	}
	errc := make(chan error, 1)
	go func() {
		_, err := c.nodes[4].Propose(context.Background(), []byte("stuck"))
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if _, err := c.nodes[1].ProposeConfChange(cx, qpb.ConfChange{Type: qpb.ConfRemove, ID: 4}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errc:
		if !errors.Is(err, ErrRemoved) {
			t.Fatalf("got %v, want ErrRemoved", err)
		}
	case <-time.After(10 * time.Second):
		c.dump()
		t.Fatal("pending proposal not failed after the removal")
	}
	if _, err := c.nodes[4].Propose(cx, []byte("later")); !errors.Is(err, ErrRemoved) {
		t.Fatalf("propose after removal: got %v, want ErrRemoved", err)
	}
	if err := c.nodes[4].ReadBarrier(cx); !errors.Is(err, ErrRemoved) {
		t.Fatalf("read barrier after removal: got %v, want ErrRemoved", err)
	}
}

// TestFutureOutlivesWait: a Wait that times out leaves the proposal in
// flight; once the replica reconnects it is applied and a later Wait
// reports it.
func TestFutureOutlivesWait(t *testing.T) {
	c := newCluster(t, 3)
	c.net.Isolate(1, []qpb.ReplicaID{1, 2, 3})
	f, err := c.nodes[1].ProposeAsync(ctx(t), []byte("late"))
	if err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := f.Wait(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first wait: %v", err)
	}
	c.net.Heal()
	res, err := f.Wait(ctx(t))
	if err != nil || res.Entry.Slot == 0 {
		t.Fatalf("second wait: %+v %v", res, err)
	}
	again, err2 := f.Wait(ctx(t))
	if err2 != nil || again.Entry.Slot != res.Entry.Slot {
		t.Fatalf("outcome changed: %+v %v", again, err2)
	}
	found := false
	for _, v := range c.waitConverged(1) {
		found = found || v == "late"
	}
	if !found {
		t.Fatal("proposal not applied")
	}
}
