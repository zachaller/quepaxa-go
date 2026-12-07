package sim

import (
	"flag"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

var (
	flagSeeds = flag.Int("sim.seeds", 40, "number of seeds per profile")
	flagSeed  = flag.Int64("sim.seed", -1, "run only this seed (verbose)")
	flagStart = flag.Uint64("sim.start", 1, "first seed")
	flagLong  = flag.Bool("sim.long", false, "longer runs")
	flagProf  = flag.String("sim.profile", "", "run only profiles whose name contains this")
)

// Profiles exercised by TestSim. Each must hold every invariant for every seed.
func profiles() []Profile {
	base := DefaultProfile()
	if *flagLong {
		base.Duration = 180_000
	}

	calm := base
	calm.Name = "calm"
	calm.DropRate, calm.DupRate, calm.PartitionRate, calm.CrashRate, calm.CrashMidReadyRate = 0, 0, 0, 0, 0

	five := base
	five.Name = "five-replicas"
	five.Replicas = 5

	lossy := base
	lossy.Name = "lossy"
	lossy.DropRate, lossy.DupRate = 0.25, 0.1
	lossy.MaxLatency = 80

	crashy := base
	crashy.Name = "crashy"
	crashy.CrashRate, crashy.CrashMidReadyRate = 0.5, 0.01
	crashy.RestartMaxMs = 1000

	compacting := base
	compacting.Name = "compacting"
	compacting.CompactEvery = 5
	compacting.PartitionRate = 0.3

	churn := base
	churn.Name = "churn"
	churn.ChurnEveryMs = 1500
	churn.Params.Alpha = 4

	churn5 := churn
	churn5.Name = "churn-five"
	churn5.Replicas = 5

	rr := base
	rr.Name = "round-robin"
	rr.Params.Policy = qpb.PolicyRoundRobin
	rr.Params.EpochLength = 20

	adaptive := base
	adaptive.Name = "adaptive"
	adaptive.Params.Policy = qpb.PolicyAdaptive
	adaptive.Params.EpochLength = 16
	adaptive.Params.Alpha = 4

	return []Profile{calm, base, five, lossy, crashy, compacting, churn, churn5, rr, adaptive,
		ephemeralProfile(base, 3), ephemeralProfile(base, 5)}
}

// ephemeralProfile: memory-only members. Crashes are permanent and spend
// the repair budget; a supervisor replaces members and rolls the cluster.
func ephemeralProfile(base Profile, n int) Profile {
	p := base
	p.Name = "ephemeral"
	if n != 3 {
		p.Name = fmt.Sprintf("ephemeral-%d", n)
	}
	p.Replicas = n
	p.Ephemeral = true
	p.CrashRate, p.CrashMidReadyRate = 0.5, 0
	p.ChurnEveryMs = 3000
	p.Params.Alpha = 4
	return p
}

func TestSim(t *testing.T) {
	for _, p := range profiles() {
		if *flagProf != "" && !strings.Contains(p.Name, *flagProf) {
			continue
		}
		t.Run(p.Name, func(t *testing.T) {
			t.Parallel()
			if *flagSeed >= 0 {
				res := Run(p, uint64(*flagSeed), t.Logf)
				t.Logf("seed %d: %s", res.Seed, res.Stats)
				for _, v := range res.Violations {
					t.Error(v)
				}
				return
			}
			n := *flagSeeds
			if testing.Short() {
				n = 5
			}
			runSeeds(t, p, *flagStart, n, func(res Result) {
				if len(res.Violations) > 0 {
					t.Errorf("profile %s seed %d: %s\n  reproduce: go test ./internal/sim -run 'TestSim/%s$' -sim.seed=%d -v",
						p.Name, res.Seed, strings.Join(res.Violations, "\n  "), p.Name, res.Seed)
				}
			})
		})
	}
}

func runSeeds(t *testing.T, p Profile, start uint64, n int, check func(Result)) {
	var mu sync.Mutex
	var next atomic.Uint64
	next.Store(start)
	var wg sync.WaitGroup
	var agg Stats
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				seed := next.Add(1) - 1
				if seed >= start+uint64(n) {
					return
				}
				res := Run(p, seed, nil)
				mu.Lock()
				check(res)
				agg.Proposed += res.Stats.Proposed
				agg.Acked += res.Stats.Acked
				agg.Crashes += res.Stats.Crashes
				agg.FastPath += res.Stats.FastPath
				agg.Decided += res.Stats.Decided
				agg.Installs += res.Stats.Installs
				agg.Churns += res.Stats.Churns
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	t.Logf("%s: %d seeds: proposed=%d acked=%d decided=%d fast=%d crashes=%d installs=%d churns=%d",
		p.Name, n, agg.Proposed, agg.Acked, agg.Decided, agg.FastPath, agg.Crashes, agg.Installs, agg.Churns)
}

func TestDeterminism(t *testing.T) {
	for _, p := range profiles() {
		a := Run(p, 42, nil)
		b := Run(p, 42, nil)
		if a.TraceHash != b.TraceHash {
			t.Errorf("profile %s: same seed, different traces (%x vs %x)", p.Name, a.TraceHash, b.TraceHash)
		}
	}
}

// TestCalmIsFast: without faults, almost every slot decides on the fast
// path and nothing is proposed twice.
func TestCalmIsFast(t *testing.T) {
	p := profiles()[0]
	res := Run(p, 7, nil)
	if len(res.Violations) > 0 {
		t.Fatal(res.Violations)
	}
	if res.Stats.Decided == 0 || float64(res.Stats.FastPath) < 0.9*float64(res.Stats.Decided) {
		t.Fatalf("fast path decided %d of %d slots", res.Stats.FastPath, res.Stats.Decided)
	}
	if res.Stats.Acked != res.Stats.Proposed {
		t.Fatalf("acked %d of %d proposals in a calm run", res.Stats.Acked, res.Stats.Proposed)
	}
}

// canary is a deliberately broken build; the simulator must catch it.
type canary struct {
	name    string
	profile func() Profile
	seeds   int
}

func canaries() []canary {
	knob := func(name string, k quepaxa.TestingKnobs, tweak func(*Profile)) canary {
		return canary{name: name, seeds: 60, profile: func() Profile {
			p := DefaultProfile()
			p.Name = name
			p.Duration = 30_000
			kk := k
			p.Knobs = &kk
			if tweak != nil {
				tweak(&p)
			}
			return p
		}}
	}
	return []canary{
		knob("skip-fsync", quepaxa.TestingKnobs{}, func(p *Profile) { p.SkipFsync = true }),
		knob("recorder-amnesia", quepaxa.TestingKnobs{}, func(p *Profile) { p.RecorderAmnesia = true }),
		knob("ignore-fence", quepaxa.TestingKnobs{IgnoreFence: true}, func(p *Profile) {
			p.CrashRate, p.RestartMinMs, p.RestartMaxMs = 1.5, 5, 50
			p.MaxLatency = 60
		}),
		knob("no-floor", quepaxa.TestingKnobs{NoFloor: true}, func(p *Profile) {
			p.CompactEvery = 2
			p.PartitionRate, p.PartitionMs = 1.0, 3000
		}),
		knob("wipe-recorder-on-snapshot", quepaxa.TestingKnobs{WipeRecorderOnSnapshot: true}, func(p *Profile) {
			p.CompactEvery = 3
			p.PartitionRate, p.PartitionMs = 1.0, 3000
		}),
		knob("no-dedup", quepaxa.TestingKnobs{NoDedup: true}, func(p *Profile) {
			p.PartitionRate = 1.0
		}),
		knob("ignore-alpha", quepaxa.TestingKnobs{IgnoreAlpha: true}, func(p *Profile) {
			p.ChurnEveryMs = 800
			p.Params.Alpha = 6
			p.MaxLatency = 60
		}),
		{name: "ephemeral-draft-budget", seeds: 60, profile: func() Profile {
			p := ephemeralProfile(DefaultProfile(), 3)
			p.Name, p.Duration = "ephemeral-draft-budget", 30_000
			p.DraftBudget = true
			p.CrashRate = 3
			return p
		}},
		{name: "ephemeral-same-id-restart", seeds: 60, profile: func() Profile {
			p := ephemeralProfile(DefaultProfile(), 3)
			p.Name, p.Duration = "ephemeral-same-id-restart", 30_000
			p.SameIDRestart = true
			p.CrashRate = 1
			return p
		}},
		knob("no-step-echo", quepaxa.TestingKnobs{NoStepEcho: true}, func(p *Profile) {
			p.DupRate, p.MaxLatency = 0.3, 120
			p.Tweak = func(c *quepaxa.Config) { c.HedgeTicks = 1 }
		}),
	}
}

func TestCanaries(t *testing.T) {
	for _, c := range canaries() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p := c.profile()
			var caught atomic.Int32
			var first atomic.Value
			var wg sync.WaitGroup
			var next atomic.Uint64
			next.Store(1)
			for w := 0; w < runtime.GOMAXPROCS(0); w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for caught.Load() == 0 {
						seed := next.Add(1) - 1
						if seed > uint64(c.seeds) {
							return
						}
						res := Run(p, seed, nil)
						if len(res.Violations) > 0 {
							if caught.Add(1) == 1 {
								first.Store(fmt.Sprintf("seed %d: %s", seed, res.Violations[0]))
							}
						}
					}
				}()
			}
			wg.Wait()
			if caught.Load() == 0 {
				t.Fatalf("canary %q survived %d seeds: the simulator cannot detect this bug", c.name, c.seeds)
			}
			t.Logf("caught: %v", first.Load())
		})
	}
}
