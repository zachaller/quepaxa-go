// Package sim is a deterministic simulator for QuePaxa clusters.
//
// One seed determines one execution exactly: the simulator owns virtual
// time, the network (latency, loss, duplication, reordering, partitions),
// process crashes (including crashes in the middle of persisting a Ready,
// which lose unsynced writes) and the workload. Every message is passed
// through the wire codec. Safety invariants are checked continuously and
// liveness is checked after the faults are healed. A failing seed is
// reproduced with `go test ./internal/sim -run TestSim -sim.seed=N -v`.
package sim

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strings"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/membership"
	"github.com/zachaller/quepaxa-go/qpb"
)

// Profile configures a simulation. Times are in virtual milliseconds.
type Profile struct {
	Name     string
	Replicas int
	Duration int64
	TickMs   int64
	// Network.
	MinLatency, MaxLatency int64
	DropRate, DupRate      float64
	// Faults during the chaos phase (rates are per virtual second).
	PartitionRate     float64
	PartitionMs       int64
	CrashRate         float64
	RestartMinMs      int64
	RestartMaxMs      int64
	CrashMidReadyRate float64 // per Ready, while chaos is on
	TickSkew          float64 // relative tick-interval jitter per replica
	// Workload.
	ProposeEveryMs int64
	// Compaction: snapshot after this many applied slots (0 disables).
	CompactEvery uint64
	// Membership churn: replace a voter roughly this often (0 disables).
	ChurnEveryMs int64
	// Cluster and node configuration.
	Params qpb.ClusterParams
	Tweak  func(*quepaxa.Config)
	Knobs  *quepaxa.TestingKnobs
	// Simulator-level canaries.
	SkipFsync       bool // send MessagesAfterSync before persisting
	RecorderAmnesia bool // never persist recorder state
	// Ephemeral: memory-only members (see ephemeral.go). A crash destroys
	// a replica; a supervisor replaces it under a new ID. CrashRate sets
	// how often the budgeted fault injector tries to destroy one.
	Ephemeral bool
	// Ephemeral-mode canaries.
	DraftBudget   bool // close the repair window too early
	SameIDRestart bool // restart a destroyed replica empty under its old ID
	// ChaosFraction of Duration has faults; the rest heals and converges.
	ChaosFraction float64
	// OnTrace, if set, observes every protocol trace event (trace export).
	OnTrace func(quepaxa.TraceEvent)
}

// DefaultProfile returns a moderately hostile profile.
func DefaultProfile() Profile {
	return Profile{
		Name:              "default",
		Replicas:          3,
		Duration:          60_000,
		TickMs:            10,
		MinLatency:        1,
		MaxLatency:        25,
		DropRate:          0.05,
		DupRate:           0.02,
		PartitionRate:     0.15,
		PartitionMs:       2_000,
		CrashRate:         0.1,
		RestartMinMs:      200,
		RestartMaxMs:      3_000,
		CrashMidReadyRate: 0.002,
		TickSkew:          0.2,
		ProposeEveryMs:    20,
		CompactEvery:      40,
		Params:            qpb.ClusterParams{Alpha: 8},
		ChaosFraction:     0.6,
	}
}

// Result summarises a run.
type Result struct {
	Seed       uint64
	Violations []string
	TraceHash  uint64
	Stats      Stats
}

// Stats counts what happened.
type Stats struct {
	Messages, Dropped, Duplicated int
	Crashes, MidReadyCrashes      int
	Partitions                    int
	Proposed, Acked               int
	Decided                       int
	FastPath                      int
	MaxCommit                     uint64
	Snapshots, Installs           int
	Churns                        int
}

func (s Stats) String() string {
	return fmt.Sprintf("msgs=%d dropped=%d dup=%d crashes=%d(mid-ready %d) partitions=%d proposed=%d acked=%d decided=%d fast=%d commit=%d snaps=%d installs=%d churn=%d",
		s.Messages, s.Dropped, s.Duplicated, s.Crashes, s.MidReadyCrashes, s.Partitions, s.Proposed, s.Acked, s.Decided, s.FastPath, s.MaxCommit, s.Snapshots, s.Installs, s.Churns)
}

type eventKind uint8

const (
	evDeliver eventKind = iota + 1
	evTick
	evPropose
	evCrash
	evRestart
	evPartition
	evHeal
	evChurn
	evEndChaos
	evSupervise
)

type event struct {
	at   int64
	seq  uint64
	kind eventKind
	rep  qpb.ReplicaID
	gen  uint64
	msg  []byte
	to   qpb.ReplicaID
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type opInfo struct {
	origin qpb.ReplicaID
	batch  qpb.BatchID
	at     int64
	acked  bool
}

// Sim is one simulation run.
type Sim struct {
	p      Profile
	seed   uint64
	rng    *rand.Rand
	now    int64
	seq    uint64
	q      eventQueue
	reps   map[qpb.ReplicaID]*replica
	nextID qpb.ReplicaID
	blocks map[[2]qpb.ReplicaID]bool
	chaos  bool
	ops    map[uint64]*opInfo
	nextOp uint64

	decisions  map[uint64]qpb.ProposalID
	hProps     map[uint64]qpb.ProposalID
	chains     map[uint64]uint64
	slotConfig map[uint64]string
	inc        map[qpb.ReplicaID]uint64
	retired    map[qpb.ReplicaID]bool // removed and decommissioned

	// Ephemeral mode.
	windowLosses int               // voters lost in the current repair window
	rec          membership.Record // ephemeral: the cluster record
	pending      *qpb.ConfChange   // last proposed change (throttles repeats)
	pendingAt    int64
	rollDue      bool // a graceful replacement is due

	violations []string
	th         hash.Hash64
	stats      Stats
	logf       func(format string, args ...any)
}

// Run executes one simulation.
func Run(p Profile, seed uint64, logf func(string, ...any)) Result {
	s := &Sim{
		p:          p,
		seed:       seed,
		rng:        rand.New(rand.NewPCG(seed, seed^0xdeadbeef)),
		reps:       map[qpb.ReplicaID]*replica{},
		blocks:     map[[2]qpb.ReplicaID]bool{},
		ops:        map[uint64]*opInfo{},
		decisions:  map[uint64]qpb.ProposalID{},
		hProps:     map[uint64]qpb.ProposalID{},
		chains:     map[uint64]uint64{},
		slotConfig: map[uint64]string{},
		inc:        map[qpb.ReplicaID]uint64{},
		retired:    map[qpb.ReplicaID]bool{},
		th:         fnv.New64a(),
		logf:       logf,
		chaos:      true,
	}
	if s.logf == nil {
		s.logf = func(string, ...any) {}
	}
	s.run()
	return Result{Seed: seed, Violations: s.violations, TraceHash: s.th.Sum64(), Stats: s.stats}
}

func (s *Sim) violate(format string, args ...any) {
	msg := fmt.Sprintf("t=%dms: ", s.now) + fmt.Sprintf(format, args...)
	if len(s.violations) < 20 {
		s.violations = append(s.violations, msg)
	}
	s.logf("VIOLATION %s", msg)
}

func (s *Sim) schedule(e *event) {
	s.seq++
	e.seq = s.seq
	heap.Push(&s.q, e)
}

func (s *Sim) between(lo, hi int64) int64 {
	if hi <= lo {
		return lo
	}
	return lo + s.rng.Int64N(hi-lo+1)
}

// poisson returns whether an event with the given per-second rate fires in
// one tick of the fault clock (100ms).
func (s *Sim) fires(ratePerSec float64) bool { return s.rng.Float64() < ratePerSec/10 }

func (s *Sim) run() {
	p := s.p
	ids := make([]qpb.ReplicaID, p.Replicas)
	for i := range ids {
		ids[i] = qpb.ReplicaID(i + 1)
	}
	s.nextID = qpb.ReplicaID(p.Replicas + 1)
	bc := quepaxa.NewBootstrapConfig(p.Params, ids...)
	s.rec = membership.Record{Generation: 1, ClusterID: 1, NextID: s.nextID, Target: p.Replicas, Formed: true}
	for _, id := range ids {
		r := newReplica(s, id)
		s.rec.Voters = append(s.rec.Voters, membership.Reg{ID: id, UUID: r.uuid, PodName: "pod", PodUID: "uid"})
		r.snap = &qpb.Snapshot{Meta: qpb.SnapshotMeta{Configs: []qpb.ConfigAt{{Effective: 1, Config: bc.Clone()}}}}
		s.reps[id] = r
		s.start(r)
	}
	s.schedule(&event{at: 1, kind: evPropose})
	s.schedule(&event{at: 100, kind: evPartition}) // fault clock
	if p.ChurnEveryMs > 0 {
		s.schedule(&event{at: p.ChurnEveryMs, kind: evChurn})
	}
	if p.Ephemeral {
		s.schedule(&event{at: 100, kind: evSupervise})
	}
	chaosEnd := int64(float64(p.Duration) * p.ChaosFraction)
	s.schedule(&event{at: chaosEnd, kind: evEndChaos})

	for s.q.Len() > 0 && len(s.violations) == 0 {
		e := heap.Pop(&s.q).(*event)
		if e.at > p.Duration {
			break
		}
		s.now = e.at
		s.hashEvent(e)
		s.handle(e)
	}
	if len(s.violations) == 0 {
		s.finalChecks()
	}
	for _, r := range s.reps {
		if r.up && r.rn.Status().Commit > s.stats.MaxCommit {
			s.stats.MaxCommit = r.rn.Status().Commit
		}
	}
}

func (s *Sim) hashEvent(e *event) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(e.at))
	s.th.Write(b[:])
	s.th.Write([]byte{byte(e.kind), byte(e.rep), byte(e.to)})
	s.th.Write(e.msg)
}

func (s *Sim) handle(e *event) {
	switch e.kind {
	case evDeliver:
		r := s.reps[e.to]
		if r == nil || !r.up {
			return
		}
		m, err := qpb.UnmarshalMessage(e.msg)
		if err != nil {
			s.violate("codec: %v", err)
			return
		}
		s.guard(r, func() { _ = r.rn.Step(m) })
		s.drain(r)
	case evTick:
		r := s.reps[e.rep]
		if r == nil || !r.up || r.gen != e.gen {
			return
		}
		s.guard(r, r.rn.Tick)
		s.drain(r)
		s.schedule(&event{at: s.now + r.tickInterval(), kind: evTick, rep: r.id, gen: r.gen})
	case evPropose:
		healAt := int64(float64(s.p.Duration) * s.p.ChaosFraction)
		if s.now > healAt+(s.p.Duration-healAt)/2 {
			return
		}
		s.propose()
		s.schedule(&event{at: s.now + s.between(1, 2*s.p.ProposeEveryMs), kind: evPropose})
	case evCrash:
		if r := s.reps[e.rep]; r != nil && r.up && r.gen == e.gen {
			s.crash(r)
		}
	case evRestart:
		if r := s.reps[e.rep]; r != nil && !r.up && !s.retired[r.id] && !r.dead && r.gen == e.gen {
			s.start(r)
		}
	case evPartition:
		s.faultClock()
		s.schedule(&event{at: s.now + 100, kind: evPartition})
	case evHeal:
		delete(s.blocks, [2]qpb.ReplicaID{e.rep, e.to})
	case evSupervise:
		s.supervise()
		s.schedule(&event{at: s.now + 100, kind: evSupervise})
	case evChurn:
		if s.chaos {
			if s.p.Ephemeral {
				s.rollDue = true
			} else {
				s.churn()
			}
			s.schedule(&event{at: s.now + s.between(s.p.ChurnEveryMs/2, 3*s.p.ChurnEveryMs/2), kind: evChurn})
		}
	case evEndChaos:
		s.chaos = false
		clear(s.blocks)
		for _, id := range sortedIDs(s.reps) {
			if r := s.reps[id]; !r.up && !s.retired[id] && !r.dead {
				s.start(r)
			}
		}
		s.logf("chaos over at %dms", s.now)
	}
}

// faultClock runs every 100ms of virtual time and injects random faults.
func (s *Sim) faultClock() {
	if !s.chaos {
		return
	}
	live := s.liveIDs()
	if s.p.PartitionRate > 0 && s.fires(s.p.PartitionRate) && len(live) > 1 {
		s.stats.Partitions++
		dur := s.between(s.p.PartitionMs/4, s.p.PartitionMs)
		block := func(a, b qpb.ReplicaID) {
			s.blocks[[2]qpb.ReplicaID{a, b}] = true
			s.schedule(&event{at: s.now + dur, kind: evHeal, rep: a, to: b})
		}
		switch s.rng.IntN(3) {
		case 0: // isolate one replica
			x := live[s.rng.IntN(len(live))]
			for _, y := range live {
				if y != x {
					block(x, y)
					block(y, x)
				}
			}
		case 1: // split in two
			perm := s.rng.Perm(len(live))
			cut := 1 + s.rng.IntN(len(live)-1)
			for i, a := range perm {
				for j, b := range perm {
					if (i < cut) != (j < cut) {
						block(live[a], live[b])
					}
				}
			}
		case 2: // one-way link failure
			a := live[s.rng.IntN(len(live))]
			b := live[s.rng.IntN(len(live))]
			if a != b {
				block(a, b)
			}
		}
	}
	if s.p.Ephemeral {
		if s.p.CrashRate > 0 && s.fires(s.p.CrashRate) {
			s.injectPermanentCrash()
		}
	} else if s.p.CrashRate > 0 && s.fires(s.p.CrashRate) {
		var up []*replica
		for _, id := range live {
			if s.reps[id].up {
				up = append(up, s.reps[id])
			}
		}
		if len(up) > 0 {
			s.crash(up[s.rng.IntN(len(up))])
		}
	}
}

func (s *Sim) liveIDs() []qpb.ReplicaID {
	var out []qpb.ReplicaID
	for _, id := range sortedIDs(s.reps) {
		if !s.retired[id] {
			out = append(out, id)
		}
	}
	return out
}

func (s *Sim) send(m qpb.Message) {
	s.stats.Messages++
	if r := s.reps[m.From]; r != nil && !s.p.SkipFsync {
		if m.Incarnation > r.hs.Incarnation {
			s.violate("replica %d sent %s carrying incarnation %d before it was durable (%d)", m.From, m.Type, m.Incarnation, r.hs.Incarnation)
		}
		s.inc[m.From] = max(s.inc[m.From], m.Incarnation)
		if m.Type == qpb.MsgRecord && m.Proposal.Priority == qpb.MaxPriority && m.Step == qpb.FirstStep && m.Proposal.ID.Replica == m.From && m.Slot > r.hs.Fence && s.p.Knobs == nil {
			s.violate("replica %d sent an H Record for slot %d above its durable fence %d", m.From, m.Slot, r.hs.Fence)
		}
	}
	// Checked on the wire: a Record queued for after a sync that never
	// happened (crash) was never sent.
	if m.Type == qpb.MsgRecord && m.Proposal.Priority == qpb.MaxPriority {
		if prev, ok := s.hProps[m.Slot]; ok && prev != m.Proposal.ID {
			s.violate("FENCE: two different H proposals in slot %d: %s and %s", m.Slot, prev, m.Proposal.ID)
		}
		s.hProps[m.Slot] = m.Proposal.ID
	}
	b := qpb.MarshalMessage(&m)
	if s.chaos {
		if s.blocks[[2]qpb.ReplicaID{m.From, m.To}] || s.rng.Float64() < s.p.DropRate {
			s.stats.Dropped++
			return
		}
		if s.rng.Float64() < s.p.DupRate {
			s.stats.Duplicated++
			s.schedule(&event{at: s.now + s.between(s.p.MinLatency, 4*s.p.MaxLatency), kind: evDeliver, to: m.To, msg: b})
		}
	}
	s.schedule(&event{at: s.now + s.between(s.p.MinLatency, s.p.MaxLatency), kind: evDeliver, to: m.To, msg: b})
}

func (s *Sim) propose() {
	var cands []*replica
	for _, id := range sortedIDs(s.reps) {
		r := s.reps[id]
		if r.up && r.rn.Halted() == nil && !s.retired[id] {
			cands = append(cands, r)
		}
	}
	if len(cands) == 0 {
		return
	}
	r := cands[s.rng.IntN(len(cands))]
	s.nextOp++
	o := op{ID: s.nextOp, Key: fmt.Sprintf("k%d", s.rng.IntN(16)), Val: fmt.Sprintf("v%d", s.nextOp)}
	var bid qpb.BatchID
	var err error
	s.guard(r, func() { bid, err = r.rn.Propose(qpb.Entry{Data: o.encode()}) })
	if err != nil {
		return
	}
	s.stats.Proposed++
	s.ops[o.ID] = &opInfo{origin: r.id, batch: bid, at: s.now}
	s.drain(r)
}

func (s *Sim) guard(r *replica, f func()) {
	defer func() {
		if x := recover(); x != nil {
			s.violate("replica %d panicked: %v", r.id, x)
			r.up = false
		}
	}()
	f()
}

func (s *Sim) finalChecks() {
	var live []*replica
	for _, id := range sortedIDs(s.reps) {
		r := s.reps[id]
		if r.up && !s.retired[id] && r.rn.Halted() == nil {
			if _, member := s.latestConfig().Member(id); member {
				live = append(live, r)
			}
		}
	}
	if len(live) == 0 {
		s.violate("no live members at the end")
		return
	}
	// Convergence: every live member reached the same applied state.
	ref := live[0]
	for _, r := range live[1:] {
		if r.app.Applied != ref.app.Applied || r.app.Chain != ref.app.Chain {
			s.violate("replicas %d and %d did not converge: applied %d/%d chain %x/%x", ref.id, r.id, ref.app.Applied, r.app.Applied, ref.app.Chain, r.app.Chain)
			return
		}
	}
	// Durability: every acknowledged operation is applied everywhere.
	healAt := int64(float64(s.p.Duration) * s.p.ChaosFraction)
	stopAt := healAt + (s.p.Duration-healAt)/2
	for _, id := range sortedKeys(s.ops) {
		o := s.ops[id]
		if o.acked && !ref.app.Ops[id] {
			s.violate("acknowledged op %d (batch %s) lost", id, o.batch)
			return
		}
		// Liveness: operations submitted after healing to a replica that
		// stayed up must be applied.
		if o.at > healAt+500 && o.at < stopAt && !ref.app.Ops[id] {
			if r := s.reps[o.origin]; r.up && r.rn.Incarnation() == o.batch.Incarnation && !s.latestConfig().WasMember(o.origin) {
				st := r.rn.Status()
				s.logf("origin replica status: %+v", st)
				s.logf("reference replica status: %+v", ref.rn.Status())
				s.violate("liveness: op %d submitted at %dms to replica %d after healing was never applied", id, o.at, o.origin)
				return
			}
		}
	}
	if s.stats.Acked == 0 {
		s.violate("liveness: nothing was acknowledged")
	}
	if s.p.Ephemeral {
		// The supervisor restored a full, live configuration.
		c := s.latestConfig()
		if len(c.Voters()) != s.p.Replicas {
			s.violate("liveness: the cluster ended with voters %v, want %d", c.Voters(), s.p.Replicas)
		}
		for _, m := range c.Members {
			if r := s.reps[m.ID]; r == nil || !r.up {
				s.violate("liveness: member %d of the final configuration is down", m.ID)
				return
			}
		}
	}
}

func (s *Sim) latestConfig() *qpb.Config {
	var best *qpb.Config
	var bestLen int
	for _, id := range sortedIDs(s.reps) {
		r := s.reps[id]
		if !r.up {
			continue
		}
		st := r.rn.Status()
		if best == nil || int(st.Commit) > bestLen {
			c := st.Config
			best, bestLen = &c, int(st.Commit)
		}
	}
	if best == nil {
		return &qpb.Config{}
	}
	return best
}

func sortedIDs(m map[qpb.ReplicaID]*replica) []qpb.ReplicaID {
	out := make([]qpb.ReplicaID, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func sortedKeys[K ~uint64, V any](m map[K]V) []K {
	out := make([]K, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func voterString(c *qpb.Config) string {
	var sb strings.Builder
	fmt.Fprint(&sb, c.Voters())
	return sb.String()
}
