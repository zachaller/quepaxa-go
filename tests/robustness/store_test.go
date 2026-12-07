package robustness

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/store"
	"github.com/zachaller/quepaxa-go/tests/framework"
)

// Store scenarios: embedded members serving the store package (memory-only
// unless noted), static membership, with the same kinds of faults as the
// server scenarios. Traffic uses versions and compare-and-swap on versions,
// checked against framework.StoreModel. A background writer keeps TTL keys
// (outside the checked key space) expiring, so time entries interleave
// with the traffic throughout.

type storeScenario struct {
	name          string
	members       int
	durable       bool
	snapshotEvery uint64
	faults        func(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand)
}

func storeCrashLoop(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand) {
	for sleep(ctx, rng, 50*time.Millisecond, 300*time.Millisecond) {
		id := pick(rng, c.Running())
		if err := c.Crash(id); err != nil {
			t.Error(err)
			return
		}
		sleep(ctx, rng, 50*time.Millisecond, 500*time.Millisecond)
		if err := c.Restart(id); err != nil {
			t.Error(err)
			return
		}
	}
}

var storeScenarios = []storeScenario{
	{name: "no-faults", members: 3},
	{name: "isolate-member", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 400*time.Millisecond) {
			c.Net().Isolate(pick(rng, c.Running()))
			sleep(ctx, rng, 200*time.Millisecond, 800*time.Millisecond)
			c.Net().Heal()
		}
	}},
	{name: "split-five", members: 5, faults: func(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 400*time.Millisecond) {
			ids := c.Running()
			rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			c.Net().Partition(ids[:2], ids[2:])
			sleep(ctx, rng, 200*time.Millisecond, 800*time.Millisecond)
			c.Net().Heal()
		}
	}},
	{name: "slow-flaky-network", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand) {
		c.Net().SetDelay(time.Millisecond, 4*time.Millisecond)
		c.Net().SetCutRate(0.02)
		<-ctx.Done()
	}},
	{name: "lose-one-member", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand) {
		if sleep(ctx, rng, 200*time.Millisecond, 1000*time.Millisecond) {
			if err := c.Crash(pick(rng, c.Running())); err != nil { // memory-only: gone for good
				t.Error(err)
			}
		}
	}},
	{name: "durable-crash-restart", members: 3, durable: true, faults: storeCrashLoop},
	{name: "durable-compaction-with-crashes", members: 3, durable: true, snapshotEvery: 10, faults: storeCrashLoop},
	{name: "compaction-with-partitions", members: 3, snapshotEvery: 10, faults: func(ctx context.Context, t *testing.T, c *framework.StoreCluster, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 300*time.Millisecond) {
			c.Net().Isolate(pick(rng, c.Running()))
			sleep(ctx, rng, 300*time.Millisecond, 900*time.Millisecond)
			c.Net().Heal()
		}
	}},
}

func storeSeed() uint64 {
	if s := os.Getenv("QUEPAXA_SEED"); s != "" {
		seed, _ := strconv.ParseUint(s, 10, 64)
		return seed
	}
	return uint64(time.Now().UnixNano())
}

// ttlChurn writes short-lived keys until ctx ends.
func ttlChurn(ctx context.Context, c *framework.StoreCluster) {
	for i := 0; ctx.Err() == nil; i++ {
		stores := c.Stores()
		if len(stores) > 0 {
			wctx, cancel := context.WithTimeout(ctx, time.Second)
			_, _ = stores[i%len(stores)].Put(wctx, fmt.Sprintf("ttl/%d", i%50), []byte("x"), store.WithTTL(time.Duration(20+i%80)*time.Millisecond))
			cancel()
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestStoreRobustness(t *testing.T) {
	d := duration(t)
	seed := storeSeed()
	for _, sc := range storeScenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			t.Logf("seed %d (rerun with QUEPAXA_SEED)", seed)
			rng := rand.New(rand.NewPCG(seed, 3))
			c := framework.StartStoreCluster(t, framework.StoreOptions{Members: sc.members, Ephemeral: !sc.durable, SnapshotEvery: sc.snapshotEvery, Seed: seed})
			h := framework.NewHistoryFor(framework.StoreModel)
			ctx, cancel := context.WithTimeout(context.Background(), d)
			defer cancel()
			trafficDone := make(chan struct{})
			go func() {
				defer close(trafficDone)
				tctx, tcancel := context.WithTimeout(context.Background(), d+time.Second)
				defer tcancel()
				go ttlChurn(tctx, c)
				framework.RunDriverTraffic(tctx, func(w int) framework.Driver { return &framework.StoreDriver{Stores: c.Stores, Start: w} }, framework.TrafficOptions{Seed: seed}, h)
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
			// Time kept moving: every TTL key eventually expires.
			deadline := time.Now().Add(30 * time.Second)
			for {
				s := c.Stores()[0]
				lctx, lcancel := context.WithTimeout(context.Background(), time.Second)
				kvs, _, err := s.List(lctx, "ttl/")
				lcancel()
				if err == nil && len(kvs) == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("TTL keys never expired: %d left (%v)", len(kvs), err)
				}
				time.Sleep(20 * time.Millisecond)
			}
			framework.CheckLinearizable(t, h, 2*time.Minute)
		})
	}
}

// TestStoreCanaryStaleReads: stale store reads from a member cut off from
// the others must be caught by the checker.
func TestStoreCanaryStaleReads(t *testing.T) {
	for attempt := range 5 {
		seed := uint64(attempt + 1)
		rng := rand.New(rand.NewPCG(seed, 4))
		c := framework.StartStoreCluster(t, framework.StoreOptions{Members: 3, Ephemeral: true, Seed: seed})
		h := framework.NewHistoryFor(framework.StoreModel)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		done := make(chan struct{})
		go func() {
			defer close(done)
			framework.RunDriverTraffic(ctx, func(w int) framework.Driver {
				return &framework.StoreDriver{Stores: c.Stores, Stale: true, Start: w}
			}, framework.TrafficOptions{Seed: seed, Keys: 2, OpTimeout: time.Second}, h)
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
	t.Fatal("the linearizability check never caught stale store reads")
}
