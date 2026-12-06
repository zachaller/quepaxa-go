package quepaxa

import (
	"fmt"
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

// testCluster is a minimal synchronous harness: every message is delivered,
// in order, on the next pump. The deterministic simulator in internal/sim
// covers faults; this harness checks basic behaviour.
type testCluster struct {
	t       testing.TB
	nodes   map[qpb.ReplicaID]*RawNode
	stores  map[qpb.ReplicaID]*MemoryStorage
	applied map[qpb.ReplicaID][]CommittedEntry
	queue   []qpb.Message
	drop    func(qpb.Message) bool
	traces  []TraceEvent
}

func (c *testCluster) Trace(e TraceEvent) { c.traces = append(c.traces, e) }

func newTestCluster(t testing.TB, n int, params qpb.ClusterParams, tweak func(*Config)) *testCluster {
	c := &testCluster{t: t, nodes: map[qpb.ReplicaID]*RawNode{}, stores: map[qpb.ReplicaID]*MemoryStorage{}, applied: map[qpb.ReplicaID][]CommittedEntry{}}
	var ids []qpb.ReplicaID
	for i := 1; i <= n; i++ {
		ids = append(ids, qpb.ReplicaID(i))
	}
	if params.Alpha == 0 {
		params.Alpha = 8
	}
	bc := NewBootstrapConfig(params, ids...)
	for _, id := range ids {
		s := NewMemoryStorage()
		if err := s.Bootstrap(bc); err != nil {
			t.Fatal(err)
		}
		c.stores[id] = s
		c.start(id, tweak)
	}
	return c
}

func (c *testCluster) start(id qpb.ReplicaID, tweak func(*Config)) {
	cfg := Config{ID: id, Storage: c.stores[id], Rand: NewSeededRand(uint64(id) * 7919), Tracer: c}
	if tweak != nil {
		tweak(&cfg)
	}
	rn, err := NewRawNode(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = rn
}

// pump processes Ready on every node and delivers queued messages until quiet.
func (c *testCluster) pump() {
	for i := 0; i < 200; i++ {
		if len(c.queue) > 100000 {
			c.t.Fatalf("queue explosion: %v", c.queue[:5])
		}
		progress := false
		for _, id := range sortedKeys(c.nodes) {
			rn := c.nodes[id]
			for rn.HasReady() {
				progress = true
				rd := rn.Ready()
				c.queue = append(c.queue, rd.Messages...)
				c.stores[id].Apply(&rd)
				c.queue = append(c.queue, rd.MessagesAfterSync...)
				c.applied[id] = append(c.applied[id], rd.Committed...)
				rn.Advance()
			}
		}
		q := c.queue
		c.queue = nil
		for _, m := range q {
			progress = true
			if c.drop != nil && c.drop(m) {
				continue
			}
			if rn := c.nodes[m.To]; rn != nil {
				_ = rn.Step(m)
			}
		}
		if !progress {
			return
		}
	}
	c.t.Fatal("pump did not quiesce")
}

func (c *testCluster) tick(n int) {
	for i := 0; i < n; i++ {
		for _, id := range sortedKeys(c.nodes) {
			c.nodes[id].Tick()
		}
		c.pump()
	}
}

func (c *testCluster) data(id qpb.ReplicaID) []string {
	var out []string
	for _, e := range c.applied[id] {
		if e.Entry.Type == qpb.EntryNormal {
			out = append(out, string(e.Entry.Data))
		}
	}
	return out
}

func TestSmokeFastPath(t *testing.T) {
	c := newTestCluster(t, 3, qpb.ClusterParams{}, nil)
	c.pump() // persist incarnations
	if _, err := c.nodes[1].Propose(qpb.Entry{Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	c.pump()
	for id := range c.nodes {
		if got := c.data(id); fmt.Sprint(got) != "[a]" {
			t.Fatalf("replica %d applied %v", id, got)
		}
	}
	fast := 0
	for _, e := range c.traces {
		if e.Kind == TraceFastPath {
			fast++
		}
	}
	if fast != 1 {
		t.Fatalf("expected one fast-path decision, got %d", fast)
	}
}

func TestSmokeForwardFromFollower(t *testing.T) {
	c := newTestCluster(t, 3, qpb.ClusterParams{}, nil)
	c.pump()
	for i := 0; i < 5; i++ {
		id := qpb.ReplicaID(1 + i%3)
		if _, err := c.nodes[id].Propose(qpb.Entry{Data: []byte(fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
		c.pump()
	}
	c.tick(5)
	want := c.data(1)
	if len(want) != 5 {
		t.Fatalf("applied %v", want)
	}
	for id := range c.nodes {
		if fmt.Sprint(c.data(id)) != fmt.Sprint(want) {
			t.Fatalf("replica %d diverged: %v vs %v", id, c.data(id), want)
		}
	}
}

func TestSmokeLeaderDown(t *testing.T) {
	c := newTestCluster(t, 3, qpb.ClusterParams{}, nil)
	c.pump()
	// Replica 1 (the leader) is unreachable.
	c.drop = func(m qpb.Message) bool { return m.To == 1 || m.From == 1 }
	if _, err := c.nodes[2].Propose(qpb.Entry{Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	c.tick(40)
	if got := fmt.Sprint(c.data(2)); got != "[x]" {
		t.Fatalf("replica 2 applied %v", got)
	}
	if got := fmt.Sprint(c.data(3)); got != "[x]" {
		t.Fatalf("replica 3 applied %v", got)
	}
}

func TestRecordISR(t *testing.T) {
	p := func(pr uint64, seq uint64) qpb.Proposal {
		return qpb.Proposal{Priority: pr, ID: qpb.ProposalID{Replica: 1, Incarnation: 1, Seq: seq}}
	}
	var st qpb.RecorderState
	if !record(&st, 4, p(5, 1)) || st.Step != 4 || !st.First.Same(p(5, 1)) || !st.Agg.Same(p(5, 1)) || !st.Prev.IsNil() {
		t.Fatalf("first record: %+v", st)
	}
	if record(&st, 4, p(3, 2)) || !st.Agg.Same(p(5, 1)) {
		t.Fatalf("smaller value changed state: %+v", st)
	}
	if !record(&st, 4, p(9, 3)) || !st.Agg.Same(p(9, 3)) || !st.First.Same(p(5, 1)) {
		t.Fatalf("larger value: %+v", st)
	}
	if !record(&st, 5, p(2, 4)) || !st.Prev.Same(p(9, 3)) || !st.First.Same(p(2, 4)) {
		t.Fatalf("next step: %+v", st)
	}
	if record(&st, 4, p(99, 5)) {
		t.Fatal("old step changed state")
	}
	if !record(&st, 7, p(1, 6)) || !st.Prev.IsNil() || st.Step != 7 {
		t.Fatalf("skipped step must clear prev: %+v", st)
	}
}
