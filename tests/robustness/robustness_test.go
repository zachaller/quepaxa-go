// Package robustness runs real replicas (WAL, TCP, HTTP API) in-process
// under faults: power-loss crashes with torn writes, whole-cluster power
// loss, partitions, slow and flaky links, membership changes and heavy
// compaction. Client traffic with retries is recorded and checked for
// linearizability with Porcupine, and the replicas must converge to
// identical state.
//
// QUEPAXA_ROBUSTNESS_DURATION sets the fault phase length (default 5s, 2s
// with -short). QUEPAXA_ARTIFACTS collects reports of failing runs.
package robustness

import (
	"context"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/client"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/tests/framework"
)

type scenario struct {
	name          string
	members       int
	snapshotEvery uint64
	faults        func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand)
}

func duration(t *testing.T) time.Duration {
	if s := os.Getenv("QUEPAXA_ROBUSTNESS_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if testing.Short() {
		return 2 * time.Second
	}
	return 5 * time.Second
}

func pick(rng *rand.Rand, ids []qpb.ReplicaID) qpb.ReplicaID {
	return ids[rng.IntN(len(ids))]
}

func sleep(ctx context.Context, rng *rand.Rand, min, max time.Duration) bool {
	d := min + time.Duration(rng.Int64N(int64(max-min)+1))
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// crashLoop power-fails random members, at most f at a time.
func crashLoop(f int) func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
	return func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		for sleep(ctx, rng, 50*time.Millisecond, 300*time.Millisecond) {
			var down []qpb.ReplicaID
			for range f {
				running := c.Running()
				id := pick(rng, running)
				if err := c.Crash(id); err != nil {
					t.Error(err)
					return
				}
				down = append(down, id)
			}
			sleep(ctx, rng, 50*time.Millisecond, 500*time.Millisecond)
			for _, id := range down {
				if err := c.Restart(id); err != nil {
					t.Error(err)
					return
				}
			}
		}
	}
}

var scenarios = []scenario{
	{name: "no-faults", members: 3},
	{name: "crash-restart", members: 3, faults: crashLoop(1)},
	{name: "crash-two-of-five", members: 5, faults: crashLoop(2)},
	{name: "whole-cluster-power-loss", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		for sleep(ctx, rng, 300*time.Millisecond, 800*time.Millisecond) {
			for _, id := range c.CrashAll() {
				if err := c.Restart(id); err != nil {
					t.Error(err)
					return
				}
			}
		}
	}},
	{name: "isolate-member", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 400*time.Millisecond) {
			c.Net().Isolate(pick(rng, c.Running()))
			sleep(ctx, rng, 200*time.Millisecond, 800*time.Millisecond)
			c.Net().Heal()
		}
	}},
	{name: "split-five", members: 5, faults: func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 400*time.Millisecond) {
			ids := c.Running()
			rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			c.Net().Partition(ids[:2], ids[2:])
			sleep(ctx, rng, 200*time.Millisecond, 800*time.Millisecond)
			c.Net().Heal()
		}
	}},
	{name: "slow-flaky-network", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		c.Net().SetDelay(time.Millisecond, 4*time.Millisecond)
		c.Net().SetCutRate(0.02)
		<-ctx.Done()
	}},
	{name: "compaction-with-crashes", members: 3, snapshotEvery: 10, faults: crashLoop(1)},
	{name: "replace-members", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		for ctx.Err() == nil {
			voters := c.Voters()
			if len(voters) == 0 {
				return
			}
			rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, err := c.ReplaceMember(rctx, pick(rng, voters))
			cancel()
			if err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "replace-member-with-crashes", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.InProc, rng *rand.Rand) {
		cctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			// Crash only original members other than the one being replaced.
			for sleep(cctx, rng, 200*time.Millisecond, 500*time.Millisecond) {
				id := qpb.ReplicaID(2)
				if c.Member(id).Srv == nil {
					continue
				}
				_ = c.Crash(id)
				sleep(cctx, rng, 100*time.Millisecond, 300*time.Millisecond)
				_ = c.Restart(id)
			}
		}()
		rctx, rcancel := context.WithTimeout(ctx, 60*time.Second)
		if _, err := c.ReplaceMember(rctx, 1); err != nil && ctx.Err() == nil {
			t.Error(err)
		}
		rcancel()
		<-ctx.Done()
		cancel()
		<-done
	}},
}

func TestRobustness(t *testing.T) {
	d := duration(t)
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv("QUEPAXA_SEED"); s != "" {
		seed, _ = strconv.ParseUint(s, 10, 64)
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			t.Logf("seed %d (rerun with QUEPAXA_SEED)", seed)
			rng := rand.New(rand.NewPCG(seed, 1))
			c := framework.StartInProc(t, framework.InProcOptions{Members: sc.members, SnapshotEvery: sc.snapshotEvery, Seed: seed})
			h := framework.NewHistory()
			ctx, cancel := context.WithTimeout(context.Background(), d)
			defer cancel()
			trafficDone := make(chan struct{})
			go func() {
				defer close(trafficDone)
				// Traffic continues briefly after the faults stop so the
				// history includes operations on the healed cluster.
				tctx, tcancel := context.WithTimeout(context.Background(), d+time.Second)
				defer tcancel()
				framework.RunTraffic(tctx, func() *client.Client { return c.Client() }, framework.TrafficOptions{Seed: seed}, h)
			}()
			if sc.faults != nil {
				sc.faults(ctx, t, c, rng)
			}
			<-ctx.Done()
			c.Net().Heal()
			<-trafficDone
			if err := c.WaitConverged(30 * time.Second); err != nil {
				t.Error(err)
			}
			for _, id := range c.Running() {
				sctx, scancel := context.WithTimeout(context.Background(), time.Second)
				st, err := c.Member(id).Srv.Node().Status(sctx)
				scancel()
				if err == nil {
					t.Logf("replica %d: incarnation %d commit %d floor %d", id, st.Incarnation, st.Commit, st.Floor)
				}
			}
			framework.CheckLinearizable(t, h, 2*time.Minute)
		})
	}
}

// TestCanaryStaleReads proves the pipeline can fail: serializable reads
// from a replica cut off from the others return stale values, and the
// linearizability check must reject such a history.
func TestCanaryStaleReads(t *testing.T) {
	for attempt := range 5 {
		seed := uint64(attempt + 1)
		rng := rand.New(rand.NewPCG(seed, 2))
		c := framework.StartInProc(t, framework.InProcOptions{Members: 3, Seed: seed})
		h := framework.NewHistory()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		done := make(chan struct{})
		go func() {
			defer close(done)
			framework.RunTraffic(ctx, func() *client.Client { return c.Client() }, framework.TrafficOptions{Seed: seed, Keys: 2, SerializableReads: true, OpTimeout: time.Second}, h)
		}()
		for sleep(ctx, rng, 50*time.Millisecond, 150*time.Millisecond) {
			c.Net().Isolate(pick(rng, c.Running()))
			sleep(ctx, rng, 200*time.Millisecond, 400*time.Millisecond)
			c.Net().Heal()
		}
		<-done
		cancel()
		if res := framework.IsLinearizable(h, time.Minute); res == "Illegal" {
			t.Logf("stale reads detected on attempt %d", attempt+1)
			return
		}
	}
	t.Fatal("the linearizability check never caught serializable (stale) reads")
}
