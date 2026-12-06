package quepaxa

import (
	"errors"
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

// TestLearnerReady: a learner may be promoted only once it is heard from and
// its durable watermark is within the allowed lag.
func TestLearnerReady(t *testing.T) {
	c := newTestCluster(t, 3, qpb.ClusterParams{Alpha: 4}, nil)
	c.tick(5)
	if _, err := c.nodes[1].ProposeConfChange(qpb.ConfChange{Type: qpb.ConfAddLearner, ID: 4}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if _, err := c.nodes[1].Propose(qpb.Entry{Data: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
		c.tick(1)
	}
	rn := c.nodes[1]
	if err := rn.LearnerReady(4, 5); !errors.Is(err, ErrLearnerNotReady) {
		t.Fatalf("silent learner: got %v, want ErrLearnerNotReady", err)
	}
	if err := rn.LearnerReady(2, 5); !errors.Is(err, ErrConfState) {
		t.Fatalf("voter: got %v, want ErrConfState", err)
	}
	if err := rn.LearnerReady(9, 5); !errors.Is(err, ErrConfNotMember) {
		t.Fatalf("non-member: got %v, want ErrConfNotMember", err)
	}
	commit := rn.Status().Commit
	if commit < 10 {
		t.Fatalf("commit %d: cluster made no progress", commit)
	}
	heartbeat := func(w uint64) {
		if err := rn.Step(qpb.Message{Type: qpb.MsgHeartbeat, From: 4, To: 1, Commit: w}); err != nil {
			t.Fatal(err)
		}
	}
	heartbeat(1)
	if err := rn.LearnerReady(4, 5); !errors.Is(err, ErrLearnerNotReady) {
		t.Fatalf("lagging learner: got %v, want ErrLearnerNotReady", err)
	}
	heartbeat(commit - 3)
	if err := rn.LearnerReady(4, 5); err != nil {
		t.Fatalf("caught-up learner: %v", err)
	}
	// Silence makes it suspect again.
	for i := 0; i < 100; i++ {
		rn.Tick()
	}
	if err := rn.LearnerReady(4, 5); !errors.Is(err, ErrLearnerNotReady) {
		t.Fatalf("learner gone quiet: got %v, want ErrLearnerNotReady", err)
	}
}
