package quepaxa

import (
	"errors"
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

// TestUUIDBinding: replicas bind their storage UUIDs through the log; a
// replica that comes back with different storage (a lost disk) under a
// bound ID halts, and its messages are refused by the others.
func TestUUIDBinding(t *testing.T) {
	c := newTestCluster(t, 3, qpb.ClusterParams{Alpha: 4}, func(cfg *Config) { cfg.UUID = 100 + uint64(cfg.ID) })
	c.tick(30)
	for id, rn := range c.nodes {
		st := rn.Status()
		for _, m := range st.Config.Members {
			if m.UUID != 100+uint64(m.ID) {
				t.Fatalf("replica %d sees member %d bound to %d", id, m.ID, m.UUID)
			}
		}
	}

	// A message claiming to be from replica 2 with other storage is refused,
	// and the sender is told.
	err := c.nodes[1].Step(qpb.Message{Type: qpb.MsgHeartbeat, From: 2, To: 1, FromUUID: 999})
	if !errors.Is(err, ErrUUIDMismatch) {
		t.Fatalf("impostor message: got %v, want ErrUUIDMismatch", err)
	}
	rd := c.nodes[1].Ready()
	told := false
	for _, m := range rd.Messages {
		told = told || (m.To == 2 && m.Flags&qpb.FlagIdentityRejected != 0)
	}
	c.nodes[1].Advance()
	if !told {
		t.Fatal("impostor not told it was replaced")
	}

	// Replica 2 loses its disk and is restarted from a fresh bootstrap with
	// a new storage UUID: once it learns the configuration, it halts.
	fresh := NewMemoryStorage()
	if err := fresh.Bootstrap(NewBootstrapConfig(qpb.ClusterParams{Alpha: 4}, 1, 2, 3)); err != nil {
		t.Fatal(err)
	}
	c.stores[2] = fresh
	c.start(2, func(cfg *Config) { cfg.UUID = 999 })
	// Others refuse its traffic, so make sure progress happens elsewhere
	// and replica 2 learns the bound configuration by catching up.
	if _, err := c.nodes[1].Propose(qpb.Entry{Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200 && c.nodes[2].Halted() == nil; i++ {
		c.tick(1)
	}
	if !errors.Is(c.nodes[2].Halted(), ErrIdentityReplaced) {
		t.Fatalf("replica with replaced storage did not halt: %v (status %+v)", c.nodes[2].Halted(), c.nodes[2].Status())
	}
	if _, err := c.nodes[2].Propose(qpb.Entry{Data: []byte("y")}); err == nil {
		t.Fatal("halted replica accepted a proposal")
	}
}
