package robustness

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/store"
	"github.com/zachaller/quepaxa-go/tests/framework"
)

// Membership scenarios: a modelled Kubernetes Deployment whose pods embed
// memory-only members through membership.Runner, reconciled by the real
// planner on a fake platform. Store traffic runs throughout; operations
// are tagged with the epoch they ran in and checked per epoch.

type deployScenario struct {
	name string
	// wantRestart: the scenario must start a new generation (or epoch);
	// otherwise it must not.
	wantRestart bool
	run         func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand)
}

func pickPod(rng *rand.Rand, d *framework.Deployment) *framework.FakePod {
	pods := d.Pods()
	if len(pods) == 0 {
		return nil
	}
	return pods[rng.IntN(len(pods))]
}

var deployScenarios = []deployScenario{
	{name: "rolling-replacement", run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		for ctx.Err() == nil {
			if err := d.Rollout(ctx); err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "crash-during-rollout", run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		mctx, stop := context.WithCancel(ctx)
		defer stop()
		go d.Maintain(mctx)
		for ctx.Err() == nil {
			done := make(chan error, 1)
			go func() { done <- d.Rollout(ctx) }()
			// One crash per rollout, once the cluster has settled: within
			// the repair budget of one loss per window.
			sleep(ctx, rng, 50*time.Millisecond, 500*time.Millisecond)
			if p := pickPod(rng, d); p != nil {
				if err := d.CrashContainer(p); err != nil {
					t.Error(err)
				}
			}
			if err := <-done; err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
			if err := d.WaitSettled(60 * time.Second); err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "n-minus-one-terminated", run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		mctx, stop := context.WithCancel(ctx)
		defer stop()
		go d.Maintain(mctx)
		for ctx.Err() == nil {
			pods := d.Pods()
			var gone []<-chan struct{}
			for _, p := range pods[:len(pods)-1] {
				gone = append(gone, d.Delete(p))
			}
			for _, g := range gone {
				<-g
			}
			if err := d.WaitSettled(60 * time.Second); err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "lagging-record-cache", run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		d.Platform.SetStaleReads(0.3)
		defer d.Platform.SetStaleReads(0)
		for ctx.Err() == nil {
			if err := d.Rollout(ctx); err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "isolate-pod-during-rollout", run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		go func() {
			for sleep(ctx, rng, 100*time.Millisecond, 400*time.Millisecond) {
				if p := pickPod(rng, d); p != nil {
					d.Net().Isolate(p.Num)
				}
				sleep(ctx, rng, 100*time.Millisecond, 600*time.Millisecond)
				d.Net().Heal()
			}
		}()
		for ctx.Err() == nil {
			if err := d.Rollout(ctx); err != nil && ctx.Err() == nil {
				t.Error(err)
				return
			}
		}
	}},
	{name: "majority-loss", wantRestart: true, run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		mctx, stop := context.WithCancel(ctx)
		defer stop()
		go d.Maintain(mctx)
		if err := d.WaitSettled(60 * time.Second); err != nil {
			t.Error(err)
			return
		}
		// Watch from the pod that will survive.
		rec, _ := d.Platform.Record()
		voters := map[string]bool{}
		for _, g := range rec.Voters {
			voters[g.PodName] = true
		}
		var survivor *framework.FakePod
		var victims []*framework.FakePod
		for _, p := range d.Pods() {
			if voters[p.Name] && len(victims) < 2 {
				victims = append(victims, p)
			} else if survivor == nil {
				survivor = p
			}
		}
		_, w, err := survivor.Store.ListAndWatch(ctx, "")
		if err != nil {
			t.Error(err)
			return
		}
		gen := d.Generation()
		for _, p := range victims {
			go d.ForceDelete(p)
		}
		deadline := time.Now().Add(60 * time.Second)
		for d.Generation() <= gen {
			if time.Now().After(deadline) {
				t.Errorf("generation %d did not advance after losing a majority", d.Generation())
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := d.WaitSettled(60 * time.Second); err != nil {
			t.Error(err)
			return
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for {
			if _, err := w.Next(wctx); err != nil {
				if !errors.Is(err, store.ErrReset) {
					t.Errorf("watch across a new generation: %v, want ErrReset", err)
				}
				break
			}
		}
		<-ctx.Done()
	}},
	{name: "record-deleted", wantRestart: true, run: func(ctx context.Context, t *testing.T, d *framework.Deployment, rng *rand.Rand) {
		if err := d.WaitSettled(60 * time.Second); err != nil {
			t.Error(err)
			return
		}
		sleep(ctx, rng, 100*time.Millisecond, 500*time.Millisecond)
		d.Platform.DeleteRecord()
		if err := d.WaitSettled(60 * time.Second); err != nil {
			t.Error(err)
		}
		<-ctx.Done()
	}},
}

func TestMembershipRobustness(t *testing.T) {
	d0 := duration(t)
	seed := storeSeed()
	for _, sc := range deployScenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			t.Logf("seed %d (rerun with QUEPAXA_SEED)", seed)
			rng := rand.New(rand.NewPCG(seed, 7))
			d := framework.StartDeployment(t, framework.DeploymentOptions{Seed: seed})
			if err := d.WaitSettled(60 * time.Second); err != nil {
				t.Fatal(err)
			}
			h := framework.NewHistoryFor(framework.StoreModel)
			dur := 2 * d0
			ctx, cancel := context.WithTimeout(context.Background(), dur)
			defer cancel()
			trafficDone := make(chan struct{})
			go func() {
				defer close(trafficDone)
				tctx, tcancel := context.WithTimeout(context.Background(), dur+2*time.Second)
				defer tcancel()
				framework.RunDriverTraffic(tctx, func(w int) framework.Driver {
					return &framework.StoreDriver{Stores: d.Stores, EpochOf: d.EpochOf, Start: w}
				}, framework.TrafficOptions{Seed: seed, Workers: 4, OpTimeout: 2 * time.Second}, h)
			}()
			sc.run(ctx, t, d, rng)
			<-ctx.Done()
			d.Net().Heal()
			<-trafficDone
			if err := d.WaitSettled(60 * time.Second); err != nil {
				t.Error(err)
			}
			rec, _ := d.Platform.Record()
			t.Logf("final record: generation %d, voters %d, epochs seen by traffic %d", rec.Generation, len(rec.Voters), d.Epochs())
			restarted := rec.Generation > 1 || d.Epochs() > 1
			if restarted != sc.wantRestart {
				t.Errorf("restarted = %v (generation %d, epochs %d), want %v", restarted, rec.Generation, d.Epochs(), sc.wantRestart)
			}
			framework.CheckLinearizable(t, h, 2*time.Minute)
		})
	}
}
