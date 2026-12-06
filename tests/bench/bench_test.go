// Package bench holds cluster-level benchmarks of the node runtime: three
// replicas on the in-memory network with in-memory storage (protocol and
// runtime overhead) or WAL storage on the local disk (end-to-end with
// fsync). Each reports throughput and latency percentiles.
package bench

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/node"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/transport/memnet"
	"github.com/zachaller/quepaxa-go/vfs"
	"github.com/zachaller/quepaxa-go/walstore"
)

type nopSM struct{ n atomic.Uint64 }

func (s *nopSM) Apply(quepaxa.CommittedEntry) any { s.n.Add(1); return nil }
func (s *nopSM) Snapshot() ([]byte, error)        { return nil, nil }
func (s *nopSM) Restore([]byte) error             { return nil }

func startCluster(b *testing.B, disk bool) []*node.Node {
	b.Helper()
	net := memnet.New(1)
	ids := []qpb.ReplicaID{1, 2, 3}
	conf := quepaxa.NewBootstrapConfig(qpb.ClusterParams{ClusterID: 1, Alpha: 64}, ids...)
	var nodes []*node.Node
	for _, id := range ids {
		var st node.Storage
		if disk {
			opts := walstore.Options{FS: vfs.Default, Dir: b.TempDir()}
			if _, err := walstore.Init(opts, id, 1); err != nil {
				b.Fatal(err)
			}
			ws, err := walstore.Open(opts)
			if err != nil {
				b.Fatal(err)
			}
			if err := ws.Bootstrap(conf); err != nil {
				b.Fatal(err)
			}
			st = ws
		} else {
			ms := node.NewMemStorage()
			if err := ms.Bootstrap(conf); err != nil {
				b.Fatal(err)
			}
			st = ms
		}
		n, err := node.Start(node.Config{Core: quepaxa.Config{ID: id, Window: 64}, Storage: st, Transport: net.Endpoint(id), StateMachine: &nopSM{}, TickInterval: time.Millisecond, SnapshotEvery: 1 << 40})
		if err != nil {
			b.Fatal(err)
		}
		net.Register(id, n.Step)
		nodes = append(nodes, n)
		b.Cleanup(func() { n.Stop(); _ = st.Close() })
	}
	b.Cleanup(net.Close)
	return nodes
}

func runPropose(b *testing.B, disk bool, clients int, spread bool) {
	nodes := startCluster(b, disk)
	data := make([]byte, 128)
	var mu sync.Mutex
	lats := make([]time.Duration, 0, b.N)
	var next atomic.Int64
	var wg sync.WaitGroup
	b.ResetTimer()
	for w := 0; w < clients; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := nodes[0]
			if spread {
				n = nodes[w%len(nodes)]
			}
			local := make([]time.Duration, 0, b.N/clients+1)
			for next.Add(1) <= int64(b.N) {
				t0 := time.Now()
				if _, err := n.Propose(context.Background(), data); err != nil {
					b.Error(err)
					return
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			lats = append(lats, local...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	b.StopTimer()
	slices.Sort(lats)
	if len(lats) > 0 {
		q := func(p float64) float64 { return float64(lats[int(p*float64(len(lats)-1))].Microseconds()) / 1000 }
		b.ReportMetric(q(0.5), "p50-ms")
		b.ReportMetric(q(0.99), "p99-ms")
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
}

func BenchmarkClusterMemory(b *testing.B) {
	for _, clients := range []int{1, 16, 128} {
		b.Run(fmt.Sprintf("leader/clients=%d", clients), func(b *testing.B) { runPropose(b, false, clients, false) })
		b.Run(fmt.Sprintf("all/clients=%d", clients), func(b *testing.B) { runPropose(b, false, clients, true) })
	}
}

func BenchmarkClusterDisk(b *testing.B) {
	for _, clients := range []int{1, 16, 128} {
		b.Run(fmt.Sprintf("all/clients=%d", clients), func(b *testing.B) { runPropose(b, true, clients, true) })
	}
}
