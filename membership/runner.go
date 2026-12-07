package membership

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/store"
)

// Config configures a Runner.
type Config struct {
	Platform Platform
	// PodName and PodUID identify this process's pod.
	PodName, PodUID string
	// Addr is the peer address other members reach this process at.
	Addr string
	// Listen returns a new peer listener for each member incarnation.
	// Default: listen on Addr.
	Listen func() (net.Listener, error)
	// PeerTLS secures the peer transport (required unless InsecurePeers).
	PeerTLS       *tls.Config
	InsecurePeers bool
	// Target is the number of voters: 3 or 5 (default 3; 1 for
	// development only). Used when this process creates the record.
	Target int
	// Store is served by every member this process runs.
	Store *store.Store
	// Interval is how often the record is reconciled. Default 1s.
	Interval time.Duration
	// LeaveTimeout bounds a graceful leave once Run's context ends. Keep
	// it below the pod's termination grace period. Default 45s.
	LeaveTimeout time.Duration
	// Embed adjusts each member's configuration (tick, alpha, logger...).
	Embed  func(*embed.Config)
	Logger *slog.Logger
}

// Errors.
var (
	// ErrNotFormed: the cluster has not yet reached its target number of
	// voters, so writes are refused (a loss in that window would discard
	// acknowledged writes).
	ErrNotFormed = errors.New("membership: cluster not formed yet")
	errHalt      = errors.New("membership: halted")
)

// Runner runs this process's member: it registers in the record, starts a
// member, reconciles the cluster, and leaves gracefully when stopped. If
// the record stops listing it (or shows another epoch) it stops the
// member and registers again; if a majority of the voters is provably
// gone it starts a new generation.
type Runner struct {
	cfg    Config
	log    *slog.Logger
	ready  atomic.Bool
	formed atomic.Bool
	mu     sync.Mutex
	epoch  Epoch
	member *embed.Member
	reg    Reg
	killc  chan struct{}
	kill   sync.Once
}

// Kill stops the runner at once, without leaving: the member stops as if
// its process crashed. Run then returns. For tests.
func (r *Runner) Kill() { r.kill.Do(func() { close(r.killc) }) }

// New returns a Runner.
func New(cfg Config) (*Runner, error) {
	if cfg.Platform == nil || cfg.Store == nil || cfg.PodName == "" || cfg.Addr == "" {
		return nil, errors.New("membership: Platform, Store, PodName and Addr are required")
	}
	if cfg.PeerTLS == nil && !cfg.InsecurePeers {
		return nil, errors.New("membership: PeerTLS is required (or set InsecurePeers for development)")
	}
	if cfg.Target == 0 {
		cfg.Target = 3
	}
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.LeaveTimeout <= 0 {
		cfg.LeaveTimeout = 45 * time.Second
	}
	if cfg.Listen == nil {
		cfg.Listen = func() (net.Listener, error) { return net.Listen("tcp", cfg.Addr) }
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	r := &Runner{cfg: cfg, log: cfg.Logger.With("pod", cfg.PodName), killc: make(chan struct{})}
	cfg.Store.SetWriteGate(func() error {
		if !r.formed.Load() {
			return ErrNotFormed
		}
		return nil
	})
	return r, nil
}

// Ready reports the readiness latch: set once this process's member is
// caught up and the cluster settled, and kept while the member runs.
func (r *Runner) Ready() bool { return r.ready.Load() }

// Epoch returns the epoch this process currently serves.
func (r *Runner) Epoch() Epoch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.epoch
}

// Member returns the running member, or nil between incarnations.
func (r *Runner) Member() *embed.Member {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.member
}

func random64() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint64(b[:]) | 1
}

func (r *Runner) newReg() Reg {
	return Reg{UUID: random64(), PodName: r.cfg.PodName, PodUID: r.cfg.PodUID, Addr: r.cfg.Addr}
}

// Run runs until ctx ends, then leaves gracefully (bounded by
// LeaveTimeout) and returns.
func (r *Runner) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-r.killc:
			cancel()
		case <-ctx.Done():
		}
	}()
	var boot *Record // set when this process just created a generation
	var bootReg Reg
	for {
		var reg Reg
		var rec Record
		var err error
		if boot != nil {
			reg, rec, boot = bootReg, *boot, nil
		} else if reg, rec, err = r.register(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.log.Warn("register failed", "err", err)
			if !sleep(ctx, r.cfg.Interval) {
				return nil
			}
			continue
		}
		next, nextReg, err := r.incarnation(ctx, reg, rec)
		if ctx.Err() != nil {
			return nil
		}
		if next != nil {
			boot, bootReg = next, nextReg
		}
		if err != nil && !errors.Is(err, errHalt) {
			r.log.Warn("member failed", "err", err)
		}
		if !sleep(ctx, r.cfg.Interval/4) {
			return nil
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// register adds this process to the record (creating the record if there
// is none) and returns its registration.
func (r *Runner) register(ctx context.Context) (Reg, Record, error) {
	for {
		b, ver, err := r.cfg.Platform.LoadRecord(ctx)
		var rec Record
		var reg Reg
		switch {
		case errors.Is(err, ErrNoRecord):
			rec, reg = NewRecord(nil, random64(), r.cfg.Target, r.newReg())
			ver = ""
		case err != nil:
			return Reg{}, Record{}, err
		default:
			if rec, err = DecodeRecord(b); err != nil {
				return Reg{}, Record{}, err
			}
			reg = rec.Register(r.newReg())
		}
		if _, err := r.cfg.Platform.StoreRecord(ctx, rec.Encode(), ver); err != nil {
			if errors.Is(err, ErrConflict) {
				continue
			}
			return Reg{}, Record{}, err
		}
		r.log.Info("registered", "id", uint64(reg.ID), "generation", rec.Generation)
		return reg, rec, nil
	}
}

// incarnation runs one member until it halts or ctx ends (then it leaves).
// It returns a new generation's record if this process started one.
func (r *Runner) incarnation(ctx context.Context, reg Reg, rec Record) (*Record, Reg, error) {
	ln, err := r.cfg.Listen()
	if err != nil {
		return nil, Reg{}, err
	}
	ecfg := embed.Config{
		ID: reg.ID, ClusterID: rec.ClusterID, Ephemeral: true, UUID: reg.UUID,
		PeerListener: ln, PeerAdvertise: reg.Addr, PeerTLS: r.cfg.PeerTLS, InsecurePeers: r.cfg.InsecurePeers,
		StateMachine: r.cfg.Store.StateMachine(), Logger: r.cfg.Logger,
	}
	if len(rec.Voters) == 1 && rec.Voters[0].ID == reg.ID {
		ecfg.InitialCluster = map[qpb.ReplicaID]string{reg.ID: reg.Addr}
		ecfg.InitialUUIDs = map[qpb.ReplicaID]uint64{reg.ID: reg.UUID}
	} else {
		ecfg.Join = map[qpb.ReplicaID]string{}
		for _, g := range rec.All() {
			if g.ID != reg.ID {
				ecfg.Join[g.ID] = g.Addr
			}
		}
	}
	if r.cfg.Embed != nil {
		r.cfg.Embed(&ecfg)
	}
	m, err := embed.Start(ecfg)
	if err != nil {
		_ = ln.Close()
		return nil, Reg{}, err
	}
	sctx, scancel := context.WithCancel(context.Background())
	sdone := make(chan struct{})
	go func() { defer close(sdone); _ = r.cfg.Store.Run(sctx, m.Node()) }()
	r.mu.Lock()
	r.member, r.reg, r.epoch = m, reg, rec.Epoch()
	r.mu.Unlock()
	r.formed.Store(rec.Formed)
	defer func() {
		r.ready.Store(false)
		r.formed.Store(false)
		r.mu.Lock()
		r.member = nil
		r.mu.Unlock()
		scancel()
		m.Stop()
		<-sdone
	}()

	s := &serving{r: r, m: m, reg: reg, epoch: rec.Epoch()}
	for {
		select {
		case <-ctx.Done():
			select {
			case <-r.killc:
				return nil, Reg{}, nil // crashed: no leave
			default:
			}
			return nil, Reg{}, s.leave()
		case <-m.Done():
			return nil, Reg{}, fmt.Errorf("member stopped: %w", m.Err())
		default:
		}
		next, nextReg, err := s.step(ctx, false)
		if next != nil || err != nil {
			return next, nextReg, err
		}
		sleep(ctx, r.cfg.Interval)
	}
}

type serving struct {
	r     *Runner
	m     *embed.Member
	reg   Reg
	epoch Epoch
}

// step reconciles once. It returns errHalt if this member must stop and
// register again, or a new generation's record that this process created.
func (s *serving) step(ctx context.Context, leaving bool) (*Record, Reg, error) {
	r := s.r
	ctx, cancel := context.WithTimeout(ctx, 4*r.cfg.Interval+5*time.Second)
	defer cancel()
	b, ver, err := r.cfg.Platform.LoadRecord(ctx)
	if errors.Is(err, ErrNoRecord) {
		r.log.Warn("record is gone: halting")
		return nil, Reg{}, errHalt
	}
	if err != nil {
		return nil, Reg{}, nil // transient; try again
	}
	rec, err := DecodeRecord(b)
	if err != nil {
		return nil, Reg{}, nil
	}
	if rec.Epoch() != s.epoch {
		r.log.Warn("record shows another epoch: halting", "generation", rec.Generation)
		return nil, Reg{}, errHalt
	}
	if _, ok := rec.Find(s.reg.ID); !ok && !leaving {
		r.log.Warn("record no longer lists this member: halting", "id", uint64(s.reg.ID))
		return nil, Reg{}, errHalt
	}
	// Formed never goes back within a generation, but a stale record read
	// may show it unset: the gate only ever latches on.
	if rec.Formed {
		r.formed.Store(true)
	}
	view, err := s.m.View(ctx)
	if err != nil {
		return nil, Reg{}, nil
	}
	if view.Removed && !leaving {
		r.log.Warn("member was removed: halting", "id", uint64(s.reg.ID))
		return nil, Reg{}, errHalt
	}
	// Death certificates cost a pod read per registration: only the acting
	// member needs them while the cluster is settled.
	acting := s.acting(&rec, &view)
	var dead map[qpb.ReplicaID]bool
	if acting || !view.Settled {
		if dead, err = Certificates(ctx, r.cfg.Platform, &rec); err != nil {
			return nil, Reg{}, nil
		}
	}
	if dead != nil && MayRestart(&rec, dead) && !leaving {
		next, self := NewRecord(&rec, random64(), rec.Target, r.newReg())
		if _, err := r.cfg.Platform.StoreRecord(ctx, next.Encode(), ver); err == nil {
			r.log.Warn("no quorum of the voters can be alive: started a new generation", "generation", next.Generation)
			return &next, self, errHalt
		}
		return nil, Reg{}, nil
	}
	v := View{Config: view.Config, Effective: view.Effective, Settled: view.Settled}
	if acting {
		facts := &Facts{Dead: dead, Ready: map[qpb.ReplicaID]bool{}}
		_ = s.m.Node().Do(ctx, func(rn *quepaxa.RawNode) {
			for _, g := range rec.Learners {
				facts.Ready[g.ID] = rn.LearnerReady(g.ID, 1024) == nil
			}
		})
		for i := 0; i < 8; i++ { // record-only steps chain without waiting
			a := Plan(&rec, &v, facts)
			if a.Record == nil {
				if a.Propose != nil {
					r.log.Info("reconcile", "action", a.String())
					if _, err := s.m.Node().ProposeConfChange(ctx, *a.Propose); err != nil {
						r.log.Debug("proposal failed", "err", err)
					}
				}
				break
			}
			nv, err := r.cfg.Platform.StoreRecord(ctx, a.Record.Encode(), ver)
			if err != nil {
				break
			}
			r.log.Info("reconcile", "action", a.String())
			rec, ver = *a.Record, nv
			if rec.Formed {
				r.formed.Store(true) // before this step can turn ready
			}
		}
	}
	if !r.ready.Load() && !leaving && Settled(&rec, &v) {
		if _, member := view.Config.Member(s.reg.ID); member && s.m.Node().ReadBarrier(ctx) == nil {
			r.ready.Store(true)
			r.log.Info("ready")
		}
	}
	return nil, Reg{}, nil
}

// acting reports whether this member reconciles: the leader, or with no
// known leader any voter. Several members acting at once is safe (the
// record is changed by compare-and-swap, and every Promote and Remove
// follows an intent recorded first), just noisier.
func (s *serving) acting(rec *Record, v *embed.View) bool {
	m, ok := v.Config.Member(s.reg.ID)
	if !ok || m.Learner {
		return false
	}
	return v.Leader == 0 || v.Leader == s.reg.ID
}

// leave asks to leave and keeps reconciling (this member may be the one
// acting) until its decommission gate holds or LeaveTimeout passes.
func (s *serving) leave() error {
	r := s.r
	r.ready.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.LeaveTimeout)
	defer cancel()
	go func() {
		select {
		case <-r.killc: // the grace period ran out
			cancel()
		case <-ctx.Done():
		}
	}()
	r.log.Info("leaving", "id", uint64(s.reg.ID))
	for ctx.Err() == nil {
		if err := s.markLeaving(ctx); err != nil {
			if errors.Is(err, errHalt) {
				return nil // not registered any more: nothing to hand over
			}
			sleep(ctx, r.cfg.Interval/4)
			continue
		}
		break
	}
	for ctx.Err() == nil {
		_, _, _ = s.step(ctx, true)
		if s.gone(ctx) {
			r.log.Info("left", "id", uint64(s.reg.ID))
			return nil
		}
		sleep(ctx, r.cfg.Interval/2)
	}
	return errors.New("membership: leave timed out")
}

func (s *serving) markLeaving(ctx context.Context) error {
	b, ver, err := s.r.cfg.Platform.LoadRecord(ctx)
	if err != nil {
		if errors.Is(err, ErrNoRecord) {
			return errHalt
		}
		return err
	}
	rec, err := DecodeRecord(b)
	if err != nil {
		return err
	}
	if rec.Epoch() != s.epoch {
		return errHalt
	}
	if _, ok := rec.Find(s.reg.ID); !ok {
		return errHalt
	}
	if rec.IsLeaving(s.reg.ID) {
		return nil
	}
	rec.Leaving = append(rec.Leaving, s.reg.ID)
	_, err = s.r.cfg.Platform.StoreRecord(ctx, rec.Encode(), ver)
	return err
}

// gone reports whether this member may exit: the record no longer lists
// it and it is not a member (never added, or removed with its gate held).
func (s *serving) gone(ctx context.Context) bool {
	b, _, err := s.r.cfg.Platform.LoadRecord(ctx)
	if err != nil {
		return errors.Is(err, ErrNoRecord)
	}
	rec, err := DecodeRecord(b)
	if err != nil {
		return false
	}
	if rec.Epoch() != s.epoch {
		return true
	}
	if _, ok := rec.Find(s.reg.ID); ok {
		return false
	}
	view, err := s.m.View(ctx)
	if err != nil {
		return false
	}
	if _, member := view.Config.Member(s.reg.ID); member {
		return false
	}
	if !view.Config.WasMember(s.reg.ID) && len(view.Config.Members) > 0 && s.reg.ID > view.Config.HighestID() {
		return true // never added
	}
	if len(view.Config.Members) == 0 {
		return true // never learned a configuration: never added
	}
	ok, err := s.m.SafeToDecommission(ctx, s.reg.ID)
	return err == nil && ok
}
