package framework

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/membership"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/store"
)

// DeploymentOptions configures a Deployment.
type DeploymentOptions struct {
	Replicas int // pods the Deployment keeps (default 4: 3 voters and a warm learner)
	Target   int // voters (default 3)
	Seed     uint64
	// Interval is the reconcile interval (default 50ms).
	Interval time.Duration
	// Grace is the termination grace period: a terminating pod that has
	// not exited by then is killed (default 5s). LeaveTimeout is set a
	// little below it.
	Grace time.Duration
	// MinReady is how long a new pod must stay ready before the rollout
	// moves on (minReadySeconds; default 100ms).
	MinReady time.Duration
}

// Deployment models a Kubernetes Deployment of pods that each embed a
// member through membership.Runner, on a FakePlatform, with peer traffic
// through the fault proxy (rules are keyed by pod number). It models what
// matters for membership: pods are created and deleted with fresh UIDs, a
// terminating pod gets SIGTERM and is killed after its grace period, its
// object disappears once its process exits, a crashed container restarts
// in the same pod, and a rollout (maxSurge 1, maxUnavailable 0, PDB of 1)
// replaces one pod at a time, waiting for each new pod to be ready.
type Deployment struct {
	t        testing.TB
	opts     DeploymentOptions
	Platform *FakePlatform
	net      *Network
	rng      *rand.Rand

	mu      sync.Mutex
	pods    map[string]*FakePod
	nextPod int
	stopped bool
	wg      sync.WaitGroup
	// epochs counts the epochs the record has shown, by cluster ID.
	epochs map[uint64]membership.Epoch
}

// FakePod is one pod of a Deployment.
type FakePod struct {
	Name, UID string
	Num       qpb.ReplicaID // key for network rules
	Store     *store.Store
	proxy     *Proxy
	mu        sync.Mutex
	runner    *membership.Runner
	cancel    context.CancelFunc
	done      chan struct{}
	exited    chan struct{} // closed when the pod's process exited for good
	deleting  bool
}

// Runner returns the pod's current runner.
func (p *FakePod) Runner() *membership.Runner {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.runner
}

// StartDeployment starts the pods. They are stopped at test cleanup.
func StartDeployment(t testing.TB, opts DeploymentOptions) *Deployment {
	t.Helper()
	if opts.Replicas == 0 {
		opts.Replicas = 4
	}
	if opts.Target == 0 {
		opts.Target = 3
	}
	if opts.Interval == 0 {
		opts.Interval = 50 * time.Millisecond
	}
	if opts.Grace == 0 {
		opts.Grace = 5 * time.Second
	}
	if opts.MinReady == 0 {
		opts.MinReady = 100 * time.Millisecond
	}
	d := &Deployment{t: t, opts: opts, Platform: NewFakePlatform(opts.Seed), net: NewNetwork(opts.Seed),
		rng: rand.New(rand.NewPCG(opts.Seed, 31)), pods: map[string]*FakePod{}, epochs: map[uint64]membership.Epoch{}}
	d.net.SetResolver(d.podOf)
	for i := 0; i < opts.Replicas; i++ {
		if _, err := d.CreatePod(); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(d.Close)
	return d
}

// Net is the peer network fault injector; rules take pod numbers.
func (d *Deployment) Net() *Network { return d.net }

// podOf maps a member ID to its pod number (for network rules).
func (d *Deployment) podOf(id qpb.ReplicaID) qpb.ReplicaID {
	rec, ok := d.Platform.Record()
	if !ok {
		return id
	}
	g, ok := rec.Find(id)
	if !ok {
		return id
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if p := d.pods[g.PodName]; p != nil {
		return p.Num
	}
	return id
}

// CreatePod creates a pod and starts its process.
func (d *Deployment) CreatePod() (*FakePod, error) {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return nil, errors.New("deployment stopped")
	}
	d.nextPod++
	num := qpb.ReplicaID(1000 + d.nextPod)
	p := &FakePod{Name: fmt.Sprintf("ctrl-%d", d.nextPod), UID: fmt.Sprintf("uid-%x", d.rng.Uint64()), Num: num, exited: make(chan struct{})}
	d.mu.Unlock()
	proxy, err := d.net.AddProxy(num, "")
	if err != nil {
		return nil, err
	}
	p.proxy = proxy
	d.Platform.SetPod(p.Name, membership.Pod{UID: p.UID})
	d.mu.Lock()
	d.pods[p.Name] = p
	d.mu.Unlock()
	if err := d.startProcess(p); err != nil {
		return nil, err
	}
	return p, nil
}

func (d *Deployment) startProcess(p *FakePod) error {
	st := store.New(store.Options{TickInterval: 20 * time.Millisecond, WatchBuffer: 1 << 14})
	r, err := membership.New(membership.Config{
		Platform: d.Platform, PodName: p.Name, PodUID: p.UID, Addr: p.proxy.Addr(),
		Listen: func() (net.Listener, error) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err == nil {
				p.proxy.SetTarget(ln.Addr().String())
			}
			return ln, err
		},
		InsecurePeers: true, Target: d.opts.Target, Store: st,
		Interval: d.opts.Interval, LeaveTimeout: d.opts.Grace * 4 / 5,
		Embed: func(c *embed.Config) {
			c.TickInterval = 2 * time.Millisecond
			c.Alpha = 16
			c.Core = quepaxa.Config{Window: 16}
			c.SnapshotEvery = 200
			c.AddressGrace = time.Second
		},
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	p.mu.Lock()
	p.Store, p.runner, p.cancel, p.done = st, r, cancel, done
	p.mu.Unlock()
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer close(done)
		_ = r.Run(ctx)
	}()
	return nil
}

// Pods returns the pods that exist, by name.
func (d *Deployment) Pods() []*FakePod {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*FakePod
	for _, p := range d.pods {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Num < out[j].Num })
	return out
}

// Stores returns the stores of pods whose process runs a member.
func (d *Deployment) Stores() []*store.Store {
	var out []*store.Store
	for _, p := range d.Pods() {
		if r := p.Runner(); r != nil && r.Member() != nil && !p.isDeleting() {
			p.mu.Lock()
			out = append(out, p.Store)
			p.mu.Unlock()
		}
	}
	return out
}

func (p *FakePod) isDeleting() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.deleting
}

// EpochOf returns the epoch (cluster ID) the store's pod serves, 0 if none.
func (d *Deployment) EpochOf(s *store.Store) uint64 {
	for _, p := range d.Pods() {
		p.mu.Lock()
		same, r := p.Store == s, p.runner
		p.mu.Unlock()
		if same && r != nil && r.Member() != nil {
			e := r.Epoch()
			d.mu.Lock()
			d.epochs[e.ClusterID] = e
			d.mu.Unlock()
			return e.ClusterID
		}
	}
	return 0
}

// Epochs returns how many distinct epochs traffic has seen.
func (d *Deployment) Epochs() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.epochs)
}

// Delete terminates a pod: SIGTERM, then a kill after the grace period.
// Its object disappears once its process exits. Delete returns at once;
// wait on the returned channel for the pod to be gone.
func (d *Deployment) Delete(p *FakePod) <-chan struct{} {
	p.mu.Lock()
	if p.deleting {
		p.mu.Unlock()
		return p.exited
	}
	p.deleting = true
	cancel, done, r := p.cancel, p.done, p.runner
	p.mu.Unlock()
	go func() {
		cancel()
		select {
		case <-done:
		case <-time.After(d.opts.Grace):
			r.Kill()
			<-done
		}
		d.Platform.DeletePod(p.Name)
		d.mu.Lock()
		delete(d.pods, p.Name)
		d.mu.Unlock()
		p.proxy.Close()
		close(p.exited)
	}()
	return p.exited
}

// ForceDelete kills a pod at once and removes its object.
func (d *Deployment) ForceDelete(p *FakePod) {
	p.mu.Lock()
	p.deleting = true
	r, done := p.runner, p.done
	p.mu.Unlock()
	r.Kill()
	<-done
	d.Platform.DeletePod(p.Name)
	d.mu.Lock()
	delete(d.pods, p.Name)
	d.mu.Unlock()
	p.proxy.Close()
	close(p.exited)
}

// CrashContainer kills a pod's process; the container restarts in the
// same pod (same name and UID) as a new process.
func (d *Deployment) CrashContainer(p *FakePod) error {
	p.mu.Lock()
	r, done, deleting := p.runner, p.done, p.deleting
	p.mu.Unlock()
	if deleting {
		return nil
	}
	r.Kill()
	<-done
	return d.startProcess(p)
}

// ReadyPods returns the pods whose readiness latch is set.
func (d *Deployment) ReadyPods() []*FakePod {
	var out []*FakePod
	for _, p := range d.Pods() {
		if r := p.Runner(); r != nil && r.Ready() && !p.isDeleting() {
			out = append(out, p)
		}
	}
	return out
}

// Maintain keeps Replicas live (not terminating) pods, like the
// Deployment's ReplicaSet controller, until ctx ends.
func (d *Deployment) Maintain(ctx context.Context) {
	for ctx.Err() == nil {
		live := 0
		for _, p := range d.Pods() {
			if !p.isDeleting() {
				live++
			}
		}
		for ; live < d.opts.Replicas; live++ {
			if _, err := d.CreatePod(); err != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Rollout replaces every pod that exists when it starts, one at a time:
// surge one new pod, wait until it is ready for MinReady, then terminate
// one old pod and wait for it to be gone. It returns early if ctx ends.
func (d *Deployment) Rollout(ctx context.Context) error {
	old := d.Pods()
	for _, victim := range old {
		if victim.isDeleting() {
			continue
		}
		np, err := d.CreatePod()
		if err != nil {
			return err
		}
		if err := d.waitReady(ctx, np); err != nil {
			return err
		}
		// PDB (maxUnavailable 1): every other live pod must be ready.
		if err := d.waitFor(ctx, "PDB to allow a disruption", func() bool {
			for _, p := range d.Pods() {
				if p != victim && !p.isDeleting() && !p.Runner().Ready() {
					return false
				}
			}
			return true
		}); err != nil {
			return err
		}
		select {
		case <-d.Delete(victim):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (d *Deployment) waitReady(ctx context.Context, p *FakePod) error {
	var since time.Time
	return d.waitFor(ctx, "pod "+p.Name+" to be ready", func() bool {
		if r := p.Runner(); r == nil || !r.Ready() {
			since = time.Time{}
			return false
		}
		if since.IsZero() {
			since = time.Now()
		}
		return time.Since(since) >= d.opts.MinReady
	})
}

func (d *Deployment) waitFor(ctx context.Context, what string, f func() bool) error {
	deadline := time.Now().Add(60 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s", what)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return nil
}

// WaitSettled waits until the record is formed and settled with Target
// voters, every live pod is ready, and every live pod is registered.
func (d *Deployment) WaitSettled(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var last string
	err := d.waitFor(ctx, "the deployment to settle", func() bool {
		rec, ok := d.Platform.Record()
		if !ok {
			last = "no record"
			return false
		}
		if !rec.Formed || rec.Uncertain != nil || len(rec.Leaving) > 0 || len(rec.Voters) != d.opts.Target || len(rec.Joiners) > 0 {
			last = fmt.Sprintf("record %s", rec.Encode())
			return false
		}
		for _, p := range d.Pods() {
			if p.isDeleting() {
				last = "a pod is terminating"
				return false
			}
			if r := p.Runner(); r == nil || !r.Ready() {
				last = fmt.Sprintf("pod %s not ready; record %s", p.Name, rec.Encode())
				return false
			}
		}
		return true
	})
	if err != nil {
		return fmt.Errorf("%w: %s", err, last)
	}
	return nil
}

// Generation returns the record's generation (0 if there is none).
func (d *Deployment) Generation() uint64 {
	rec, ok := d.Platform.Record()
	if !ok {
		return 0
	}
	return rec.Generation
}

// Close stops every pod abruptly.
func (d *Deployment) Close() {
	d.mu.Lock()
	d.stopped = true
	d.mu.Unlock()
	for _, p := range d.Pods() {
		if r := p.Runner(); r != nil {
			r.Kill()
		}
	}
	d.wg.Wait()
	for _, p := range d.Pods() {
		p.proxy.Close()
	}
}
