package quepaxa

import (
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

func benchCluster(b *testing.B, n int) *testCluster {
	c := newTestCluster(b, n, qpb.ClusterParams{Alpha: 64}, func(cfg *Config) { cfg.Tracer = nil; cfg.Window = 64 })
	c.pump()
	return c
}

// BenchmarkDecideFastPath measures the CPU cost of deciding one slot on
// the fast path across three replicas (in-memory storage, no I/O).
func BenchmarkDecideFastPath(b *testing.B) {
	c := benchCluster(b, 3)
	e := qpb.Entry{Data: make([]byte, 128)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.nodes[1].Propose(e); err != nil {
			b.Fatal(err)
		}
		c.pump()
		if i%1024 == 0 {
			for id := range c.applied {
				c.applied[id] = c.applied[id][:0]
			}
		}
	}
}

// BenchmarkDecideBatched64 measures one slot carrying 64 proposals.
func BenchmarkDecideBatched64(b *testing.B) {
	c := benchCluster(b, 3)
	entries := make([]qpb.Entry, 64)
	for i := range entries {
		entries[i] = qpb.Entry{Data: make([]byte, 128)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.nodes[1].Propose(entries...); err != nil {
			b.Fatal(err)
		}
		c.pump()
		if i%256 == 0 {
			for id := range c.applied {
				c.applied[id] = c.applied[id][:0]
			}
		}
	}
	b.ReportMetric(float64(b.N*64)/b.Elapsed().Seconds(), "entries/s")
}

// BenchmarkDecideContended: every replica proposes in each iteration, so
// slots are contended and some go through the randomized rounds.
func BenchmarkDecideContended(b *testing.B) {
	c := benchCluster(b, 3)
	e := qpb.Entry{Data: make([]byte, 128)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, id := range []qpb.ReplicaID{1, 2, 3} {
			if _, err := c.nodes[id].Propose(e); err != nil {
				b.Fatal(err)
			}
		}
		c.pump()
		c.tick(1)
		if i%256 == 0 {
			for id := range c.applied {
				c.applied[id] = c.applied[id][:0]
			}
		}
	}
}

// BenchmarkRecorder measures a recorder handling Record requests.
func BenchmarkRecorder(b *testing.B) {
	c := benchCluster(b, 3)
	rn := c.nodes[2]
	p := qpb.Proposal{Priority: 12345, ID: qpb.ProposalID{Replica: 1, Incarnation: 1, Seq: 1}, Value: qpb.Value{Batches: []qpb.Batch{{ID: qpb.BatchID{Origin: 1, Incarnation: 1, Seq: 1}, Entries: []qpb.Entry{{Data: make([]byte, 128)}}}}}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		slot := uint64(i%32) + 1
		step := qpb.FirstStep + uint32(i/32)
		m := qpb.Message{Type: qpb.MsgRecord, From: 1, To: 2, Incarnation: 1, Slot: slot, Step: step, Proposal: p}
		_ = rn.Step(m)
		if rn.HasReady() {
			rd := rn.Ready()
			c.stores[2].Apply(&rd)
			rn.Advance()
		}
	}
}
