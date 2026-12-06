// Package e2e runs quepaxa-kv as separate OS processes (built with the
// failpoints tag) and drives them with SIGKILL, SIGSTOP, failpoint-triggered
// exits inside the write path and network faults, while recording client
// traffic that must be linearizable. Skipped with -short.
//
// QUEPAXA_E2E_DURATION sets the fault phase length (default 6s).
package e2e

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

func duration(t *testing.T) time.Duration {
	if s := os.Getenv("QUEPAXA_E2E_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	return 6 * time.Second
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

func pick(rng *rand.Rand, ids []qpb.ReplicaID) qpb.ReplicaID { return ids[rng.IntN(len(ids))] }

// Failpoints in the persistence path where a process exit is most
// dangerous.
var writePathFailpoints = []string{
	"beforePersist", "afterPersist", "afterApply",
	"walstoreBeforeSync", "walstoreAfterSync", "walstoreBeforeCheckpoint", "walstoreBeforeRename",
}

type scenario struct {
	name    string
	members int
	snap    uint64
	faults  func(ctx context.Context, t *testing.T, c *framework.Proc, rng *rand.Rand)
}

var scenarios = []scenario{
	{name: "sigkill", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.Proc, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 400*time.Millisecond) {
			id := pick(rng, c.Running())
			if err := c.Crash(id); err != nil {
				t.Error(err)
				return
			}
			sleep(ctx, rng, 50*time.Millisecond, 400*time.Millisecond)
			if err := c.Restart(id); err != nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "sigstop", members: 3, faults: func(ctx context.Context, t *testing.T, c *framework.Proc, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 300*time.Millisecond) {
			id := pick(rng, c.Running())
			c.Pause(id)
			sleep(ctx, rng, 200*time.Millisecond, 1000*time.Millisecond)
			c.Resume(id)
		}
	}},
	{name: "failpoint-exit", members: 3, snap: 50, faults: func(ctx context.Context, t *testing.T, c *framework.Proc, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 300*time.Millisecond) {
			id := pick(rng, c.Running())
			fp := writePathFailpoints[rng.IntN(len(writePathFailpoints))]
			if err := c.SetFailpoint(id, fp, "10%exit"); err != nil {
				continue // the replica may be restarting
			}
			if !c.WaitExit(id, 2*time.Second) {
				_ = c.SetFailpoint(id, fp, "")
				continue
			}
			t.Logf("replica %d exited at %s", id, fp)
			if err := c.Restart(id); err != nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "partition-and-kill", members: 5, faults: func(ctx context.Context, t *testing.T, c *framework.Proc, rng *rand.Rand) {
		for sleep(ctx, rng, 100*time.Millisecond, 300*time.Millisecond) {
			ids := c.Running()
			rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			c.Net().Partition(ids[:2], ids[2:])
			victim := ids[2+rng.IntN(len(ids)-2)]
			_ = c.Crash(victim)
			sleep(ctx, rng, 200*time.Millisecond, 600*time.Millisecond)
			c.Net().Heal()
			if err := c.Restart(victim); err != nil {
				t.Error(err)
				return
			}
		}
	}},
}

func TestE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-process tests are skipped with -short")
	}
	framework.BuildBinaries(t)
	d := duration(t)
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv("QUEPAXA_SEED"); s != "" {
		seed, _ = strconv.ParseUint(s, 10, 64)
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			t.Logf("seed %d", seed)
			rng := rand.New(rand.NewPCG(seed, 3))
			c := framework.StartProc(t, framework.ProcOptions{Members: sc.members, SnapshotEvery: sc.snap, Seed: seed})
			h := framework.NewHistory()
			ctx, cancel := context.WithTimeout(context.Background(), d)
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				tctx, tcancel := context.WithTimeout(context.Background(), d+2*time.Second)
				defer tcancel()
				framework.RunTraffic(tctx, func() *client.Client { return c.Client() }, framework.TrafficOptions{Seed: seed, OpTimeout: 10 * time.Second}, h)
			}()
			sc.faults(ctx, t, c, rng)
			<-ctx.Done()
			c.Net().Heal()
			for _, id := range []qpb.ReplicaID{1, 2, 3, 4, 5} {
				if int(id) <= sc.members && !contains(c.Running(), id) {
					if err := c.Restart(id); err != nil {
						t.Error(err)
					}
				}
			}
			<-done
			if err := c.WaitConverged(30 * time.Second); err != nil {
				t.Error(err)
			}
			framework.CheckLinearizable(t, h, 2*time.Minute)
		})
	}
}

func contains(ids []qpb.ReplicaID, id qpb.ReplicaID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}
