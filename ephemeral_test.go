package quepaxa

import (
	"errors"
	"fmt"
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

// TestEphemeralStateBounded: in memory-only mode every process start is a
// new member, so a long-lived cluster sees an unbounded stream of member IDs.
// Replace members over and over (each new member proposes, so it gets dedup
// state everywhere) and check that no per-member state grows with the number
// of replacements: the config, the config history, removal records, dedup
// origins, peers and the tuner.
func TestEphemeralStateBounded(t *testing.T) {
	rounds := 10_000
	if testing.Short() {
		rounds = 300
	}
	eph := func(c *Config) { c.Ephemeral = true; c.DisableTuner = false }
	c := newTestCluster(t, 3, qpb.ClusterParams{Alpha: 2}, eph)
	c.tick(3)
	voters := []qpb.ReplicaID{1, 2, 3}
	next := qpb.ReplicaID(4)
	leader := func() *RawNode { return c.nodes[voters[len(voters)-1]] }
	waitApplied := func(what string, ok func(*RawNode) bool) {
		for i := 0; i < 400; i++ {
			done := true
			for _, id := range voters {
				if !ok(c.nodes[id]) {
					done = false
				}
			}
			if done {
				return
			}
			c.tick(1)
		}
		t.Fatalf("%s: not done after 400 ticks", what)
	}
	propose := func(rn *RawNode, cc qpb.ConfChange) {
		t.Helper()
		if _, err := rn.ProposeConfChange(cc); err != nil {
			t.Fatal(err)
		}
	}
	member := func(rn *RawNode, id qpb.ReplicaID) (qpb.Member, bool) {
		st := rn.Status()
		return st.Config.Member(id)
	}
	effective := func(rn *RawNode) bool {
		st := rn.Status()
		return st.Effective.String() == st.Config.String()
	}
	for round := 0; round < rounds; round++ {
		id := next
		next++
		c.stores[id] = NewMemoryStorage()
		c.start(id, eph)
		propose(leader(), qpb.ConfChange{Type: qpb.ConfAddLearner, ID: id})
		waitApplied("add", func(rn *RawNode) bool { _, ok := member(rn, id); return ok && effective(rn) })
		for i := 0; i < 400 && leader().LearnerReady(id, 2) != nil; i++ {
			c.tick(1)
		}
		// The new member writes, so every replica keeps dedup state for it.
		if _, err := c.nodes[id].Propose(qpb.Entry{Data: []byte(fmt.Sprint(round))}); err != nil {
			t.Fatalf("round %d: learner propose: %v", round, err)
		}
		c.tick(2)
		propose(leader(), qpb.ConfChange{Type: qpb.ConfPromote, ID: id})
		waitApplied("promote", func(rn *RawNode) bool { m, ok := member(rn, id); return ok && !m.Learner && effective(rn) })
		old := voters[0]
		voters = append(voters[1:], id)
		propose(leader(), qpb.ConfChange{Type: qpb.ConfRemove, ID: old})
		waitApplied("remove", func(rn *RawNode) bool { _, ok := member(rn, old); return !ok && effective(rn) })
		for i := 0; i < 400; i++ {
			if ok, _ := c.nodes[old].SafeToDecommission(old); ok {
				break
			}
			c.tick(1)
		}
		if ok, err := c.nodes[old].SafeToDecommission(old); !ok {
			t.Fatalf("round %d: idle leaver %d never reached its gate (%v)", round, old, err)
		}
		delete(c.nodes, old) // memory-only: the process and its state are gone
		delete(c.stores, old)
		if round%8 == 7 {
			for _, v := range voters {
				rn := c.nodes[v]
				_ = rn.Compact([]byte("s"))
			}
			c.tick(2)
		}
		if round%50 == 49 || round == rounds-1 {
			for _, v := range voters {
				checkBounded(t, round, c.nodes[v])
			}
		}
	}
	// The cluster still works.
	before := len(c.data(voters[0]))
	if _, err := leader().Propose(qpb.Entry{Data: []byte("end")}); err != nil {
		t.Fatal(err)
	}
	c.tick(5)
	if len(c.data(voters[0])) != before+1 {
		t.Fatalf("final write not applied")
	}
}

func checkBounded(t *testing.T, round int, rn *RawNode) {
	t.Helper()
	latest := rn.confs.latest()
	sizes := map[string]int{
		"members":         len(latest.Members),
		"config history":  len(rn.confs.entries),
		"removal records": len(rn.confs.removedAt),
		"dedup origins":   len(rn.dedup.origins),
		"peers":           len(rn.peers),
		"gate records":    len(rn.gateHeld),
		"tuner averages":  len(rn.tuner.avg),
		"tuner samples":   len(rn.tuner.samples),
	}
	// Removal records and peers may lag compaction by a few rounds.
	limits := map[string]int{"members": 4, "config history": 40, "removal records": 40, "dedup origins": 8, "peers": 24, "gate records": 40, "tuner averages": 8, "tuner samples": 8}
	for k, n := range sizes {
		if n > limits[k] {
			t.Fatalf("round %d, replica %d: %s grew to %d (limit %d): %v", round, rn.id, k, n, limits[k], sizes)
		}
	}
}

// TestEphemeralRemovedProposals: a replica that knows it was removed refuses
// proposals with ErrRemoved.
func TestEphemeralRemovedProposals(t *testing.T) {
	c := newTestCluster(t, 4, qpb.ClusterParams{Alpha: 2}, func(c *Config) { c.Ephemeral = true })
	c.tick(3)
	if _, err := c.nodes[1].ProposeConfChange(qpb.ConfChange{Type: qpb.ConfRemove, ID: 4}); err != nil {
		t.Fatal(err)
	}
	c.tick(5)
	if !c.nodes[4].Removed() {
		t.Fatal("replica 4 does not know it was removed")
	}
	if _, err := c.nodes[4].Propose(qpb.Entry{Data: []byte("x")}); !errors.Is(err, ErrRemoved) {
		t.Fatalf("propose at removed replica: got %v, want ErrRemoved", err)
	}
	if c.nodes[1].Removed() {
		t.Fatal("replica 1 thinks it was removed")
	}
}
