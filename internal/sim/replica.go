package sim

import (
	"fmt"
	"slices"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

// replica is one simulated process and its durable storage.
type replica struct {
	s    *Sim
	id   qpb.ReplicaID
	uuid uint64
	up   bool
	gen  uint64
	rn   *quepaxa.RawNode
	app  *app
	skew float64

	// Durable storage (survives crashes).
	hs        qpb.HardState
	snap      *qpb.Snapshot
	decisions map[uint64]qpb.Decision
	rec       map[uint64]qpb.RecorderState
	// Written but not yet synced (only with Profile.SkipFsync).
	unsynced []quepaxa.Ready

	lastCompact uint64
}

func newReplica(s *Sim, id qpb.ReplicaID) *replica {
	return &replica{
		s:         s,
		id:        id,
		uuid:      s.rng.Uint64() | 1,
		decisions: map[uint64]qpb.Decision{},
		rec:       map[uint64]qpb.RecorderState{},
		skew:      1 + (s.rng.Float64()*2-1)*s.p.TickSkew,
	}
}

func (r *replica) tickInterval() int64 {
	d := int64(float64(r.s.p.TickMs) * r.skew)
	if d < 1 {
		d = 1
	}
	return d
}

// Load implements quepaxa.Storage from the durable state.
func (r *replica) Load() (quepaxa.BootState, error) {
	bs := quepaxa.BootState{HardState: r.hs, Snapshot: cloneSnap(r.snap)}
	for _, k := range sortedKeys(r.decisions) {
		bs.Decisions = append(bs.Decisions, r.decisions[k])
	}
	for _, k := range sortedKeys(r.rec) {
		bs.Recorder = append(bs.Recorder, qpb.RecorderEntry{Slot: k, State: r.rec[k]})
	}
	return bs, nil
}

// Snapshot implements quepaxa.Storage.
func (r *replica) Snapshot() (*qpb.Snapshot, error) {
	if r.snap == nil {
		return nil, quepaxa.ErrSnapshotUnavailable
	}
	return cloneSnap(r.snap), nil
}

func cloneSnap(s *qpb.Snapshot) *qpb.Snapshot {
	if s == nil {
		return nil
	}
	b := qpb.MarshalSnapshot(s)
	out, err := qpb.UnmarshalSnapshot(b)
	if err != nil {
		panic(err)
	}
	return out
}

type tracer struct{ r *replica }

func (t tracer) Trace(e quepaxa.TraceEvent) { t.r.s.onTrace(t.r, e) }

func (s *Sim) start(r *replica) {
	r.gen++
	r.unsynced = nil
	a := newApp()
	applied := uint64(0)
	if r.snap != nil {
		var err error
		a, err = decodeApp(r.snap.Data)
		if err != nil {
			s.violate("replica %d: decoding snapshot: %v", r.id, err)
			return
		}
		applied = r.snap.Meta.Index
		a.Applied = applied
	}
	r.app = a
	cfg := quepaxa.Config{
		ID:      r.id,
		UUID:    r.uuid,
		Storage: r,
		Applied: applied,
		Rand:    quepaxa.NewSeededRand(s.rng.Uint64()),
		Tracer:  tracer{r},
		Knobs:   s.p.Knobs,
	}
	if s.p.Tweak != nil {
		s.p.Tweak(&cfg)
	}
	rn, err := quepaxa.NewRawNode(cfg)
	if err != nil {
		s.violate("replica %d: restart: %v", r.id, err)
		return
	}
	r.rn = rn
	r.up = true
	r.lastCompact = applied
	s.schedule(&event{at: s.now + s.between(1, r.tickInterval()), kind: evTick, rep: r.id, gen: r.gen})
	s.drain(r)
}

func (s *Sim) crash(r *replica) {
	s.stats.Crashes++
	r.up = false
	r.gen++
	r.rn = nil
	r.unsynced = nil // unsynced writes are lost
	if s.chaos {
		s.schedule(&event{at: s.now + s.between(s.p.RestartMinMs, s.p.RestartMaxMs), kind: evRestart, rep: r.id, gen: r.gen})
	}
}

// writeOps lists the durable writes of a Ready in the order the storage
// performs them: snapshot, HardState, recorder states, decisions.
type writeOp struct {
	hs   *qpb.HardState
	rec  *qpb.RecorderEntry
	dec  *qpb.Decision
	snap *qpb.Snapshot
}

func writes(rd *quepaxa.Ready) []writeOp {
	var out []writeOp
	if rd.Snapshot != nil {
		out = append(out, writeOp{snap: rd.Snapshot})
	}
	if rd.HardState != nil {
		out = append(out, writeOp{hs: rd.HardState})
	}
	for i := range rd.Recorder {
		out = append(out, writeOp{rec: &rd.Recorder[i]})
	}
	for i := range rd.Decisions {
		out = append(out, writeOp{dec: &rd.Decisions[i]})
	}
	return out
}

func (r *replica) persist(rd *quepaxa.Ready, n int) {
	ws := writes(rd)
	if n > len(ws) {
		n = len(ws)
	}
	for _, w := range ws[:n] {
		switch {
		case w.hs != nil:
			r.hs = *w.hs
		case w.rec != nil:
			if !r.s.p.RecorderAmnesia {
				r.rec[w.rec.Slot] = w.rec.State
			}
		case w.dec != nil:
			r.decisions[w.dec.Slot] = *w.dec
		case w.snap != nil:
			r.snap = cloneSnap(w.snap)
		}
	}
	if n < len(ws) {
		return // crashed before the sync completed: no deletions
	}
	// After the sync: deletions.
	for _, d := range rd.Decisions {
		delete(r.rec, d.Slot)
	}
	if rd.WipeRecorder {
		clear(r.rec)
	}
	for k := range r.rec {
		if k <= r.hs.Floor {
			delete(r.rec, k)
		}
	}
	for k := range r.decisions {
		if k <= r.hs.Floor {
			delete(r.decisions, k)
		}
	}
}

// drain processes every Ready of r following the Ready contract, with
// optional crashes in the middle.
func (s *Sim) drain(r *replica) {
	for r.up && r.rn.HasReady() && len(s.violations) == 0 {
		rd := r.rn.Ready()
		for _, m := range rd.Messages {
			s.send(m)
		}
		if s.chaos && s.p.CrashMidReadyRate > 0 && s.rng.Float64() < s.p.CrashMidReadyRate {
			// Power loss while persisting: an arbitrary prefix survives.
			s.stats.MidReadyCrashes++
			r.persist(&rd, s.rng.IntN(len(writes(&rd))+1))
			s.crash(r)
			return
		}
		recBefore := map[uint64]qpb.RecorderState{}
		if rd.InstallSnapshot {
			for k, v := range r.rec {
				if k > rd.Snapshot.Meta.Index {
					recBefore[k] = v
				}
			}
		}
		if s.p.SkipFsync {
			r.unsynced = append(r.unsynced, rd)
			if s.rng.IntN(8) == 0 {
				for i := range r.unsynced {
					r.persist(&r.unsynced[i], 1<<30)
				}
				r.unsynced = nil
			}
		} else {
			r.persist(&rd, 1<<30)
		}
		s.checkStorage(r, &rd, recBefore)
		for _, m := range rd.MessagesAfterSync {
			s.checkExternalised(r, m)
			s.send(m)
		}
		if rd.InstallSnapshot {
			s.stats.Installs++
			a, err := decodeApp(rd.Snapshot.Data)
			if err != nil {
				s.violate("replica %d: bad snapshot data: %v", r.id, err)
				return
			}
			a.Applied = rd.Snapshot.Meta.Index
			r.app = a
			s.checkChain(r, a.Applied, a.Chain)
		}
		if rd.Snapshot != nil && !rd.InstallSnapshot {
			s.stats.Snapshots++
		}
		for _, e := range rd.Committed {
			o, isOp, err := r.app.apply(e)
			if err != nil {
				s.violate("replica %d: bad entry at slot %d: %v", r.id, e.Slot, err)
				return
			}
			if !isOp {
				continue
			}
			if r.app.Ops[o.ID] {
				s.violate("replica %d applied op %d twice (slot %d, batch %s)", r.id, o.ID, e.Slot, e.Batch)
				return
			}
			r.app.Ops[o.ID] = true
			info := s.ops[o.ID]
			if info == nil {
				s.violate("replica %d applied op %d that was never proposed", r.id, o.ID)
				return
			}
			if e.Batch.Origin == r.id && e.Batch.Incarnation == r.rn.Incarnation() && e.Batch == info.batch && !info.acked {
				info.acked = true
				s.stats.Acked++
			}
		}
		if rd.CommitIndex > r.app.Applied || len(rd.Committed) > 0 {
			r.app.Applied = rd.CommitIndex
			s.checkChain(r, r.app.Applied, r.app.Chain)
		}
		s.guard(r, r.rn.Advance)
		if !r.up {
			return
		}
		if s.p.CompactEvery > 0 && r.app.Applied >= r.lastCompact+s.p.CompactEvery {
			if err := r.rn.Compact(r.app.encode()); err == nil {
				r.lastCompact = r.app.Applied
			}
		}
	}
}

func (s *Sim) checkChain(r *replica, idx uint64, chain uint64) {
	if idx == 0 {
		return
	}
	if want, ok := s.chains[idx]; ok {
		if want != chain {
			s.violate("replica %d: state after slot %d differs from another replica's (chain %x vs %x)", r.id, idx, chain, want)
		}
		return
	}
	s.chains[idx] = chain
}

// checkStorage checks the durable-state invariants after a Ready persisted.
func (s *Sim) checkStorage(r *replica, rd *quepaxa.Ready, recBefore map[uint64]qpb.RecorderState) {
	if s.p.SkipFsync {
		return
	}
	for k := range r.rec {
		if k <= r.hs.Floor {
			s.violate("replica %d: recorder state for slot %d at or below floor %d", r.id, k, r.hs.Floor)
		}
	}
	for k, before := range recBefore {
		after, ok := r.rec[k]
		if _, dec := r.decisions[k]; dec {
			continue
		}
		if !ok || after.Step < before.Step {
			s.violate("replica %d: snapshot install at %d destroyed recorder state for slot %d", r.id, rd.Snapshot.Meta.Index, k)
		}
	}
}

// checkExternalised verifies that a recorder reply only reveals state that
// is durable, so that a crash cannot make the recorder forget it.
func (s *Sim) checkExternalised(r *replica, m qpb.Message) {
	if m.Type != qpb.MsgRecordReply || m.Flags&qpb.FlagCompacted != 0 {
		return
	}
	if m.Slot <= r.hs.Floor {
		return
	}
	if _, ok := r.decisions[m.Slot]; ok {
		return
	}
	st, ok := r.rec[m.Slot]
	switch {
	case !ok:
		s.violate("replica %d replied for slot %d step %d without durable recorder state", r.id, m.Slot, m.Step)
	case st.Step < m.Step:
		s.violate("replica %d replied step %d for slot %d but only step %d is durable", r.id, m.Step, m.Slot, st.Step)
	case st.Step == m.Step && st.First.ID != m.Proposal.ID:
		s.violate("replica %d replied first=%s for slot %d but durable first is %s", r.id, m.Proposal.ID, m.Slot, st.First.ID)
	}
}

// onTrace checks protocol-level invariants as events happen.
func (s *Sim) onTrace(r *replica, e quepaxa.TraceEvent) {
	switch e.Kind {
	case quepaxa.TraceBoot:
		// An incarnation may be reused only if nothing carrying it was sent.
		if e.Incarnation <= s.inc[r.id] {
			s.violate("replica %d booted with incarnation %d, but %d was already used on the wire", r.id, e.Incarnation, s.inc[r.id])
		}
	case quepaxa.TraceDecide:
		if prev, ok := s.decisions[e.Slot]; ok {
			if prev != e.Proposal.ID {
				s.violate("AGREEMENT: slot %d decided %s and %s (replica %d)", e.Slot, prev, e.Proposal.ID, r.id)
			}
		} else {
			s.decisions[e.Slot] = e.Proposal.ID
			s.stats.Decided++
		}
		if r.rn != nil {
			if c, ok := r.rn.ConfigAt(e.Slot); ok {
				v := voterString(&c)
				if prev, ok := s.slotConfig[e.Slot]; ok && prev != v {
					s.violate("CONFIG AGREEMENT: slot %d governed by %s and %s (replica %d)", e.Slot, prev, v, r.id)
				}
				s.slotConfig[e.Slot] = v
			}
		}
	case quepaxa.TraceFastPath:
		s.stats.FastPath++
	case quepaxa.TraceSendRecord:
		if e.Proposal.Priority == qpb.MaxPriority {
			if prev, ok := s.hProps[e.Slot]; ok && prev != e.Proposal.ID {
				s.violate("FENCE: two different H proposals in slot %d: %s and %s", e.Slot, prev, e.Proposal.ID)
			}
			s.hProps[e.Slot] = e.Proposal.ID
		}
	case quepaxa.TraceRecord:
		b, a := e.Before, e.After
		switch {
		case a.Step < b.Step:
			s.violate("replica %d slot %d: recorder step went back %d -> %d", r.id, e.Slot, b.Step, a.Step)
		case a.Step == b.Step && a.Step != 0:
			if a.First.ID != b.First.ID || a.Agg.Compare(b.Agg) < 0 || !a.Prev.Same(b.Prev) {
				s.violate("replica %d slot %d: recorder state regressed within step %d", r.id, e.Slot, a.Step)
			}
		case a.Step == b.Step+1:
			if !a.Prev.Same(b.Agg) {
				s.violate("replica %d slot %d: prev aggregate is not the last step's aggregate", r.id, e.Slot)
			}
		case a.Step > b.Step+1:
			if !a.Prev.IsNil() {
				s.violate("replica %d slot %d: prev aggregate must be nil after a skipped step", r.id, e.Slot)
			}
		}
	}
}

// churn replaces one voter with a new replica: add learner, promote,
// remove the old voter, and decommission it once that is safe.
func (s *Sim) churn() {
	member := s.anyUpMember()
	if member == nil {
		return
	}
	st := member.rn.Status()
	c := st.Config
	var learner *qpb.Member
	for i := range c.Members {
		if c.Members[i].Learner {
			learner = &c.Members[i]
		}
	}
	// Decommission removed replicas that are safe to destroy.
	for _, id := range sortedIDs(s.reps) {
		if s.retired[id] {
			continue
		}
		if _, ok := c.Member(id); ok {
			continue
		}
		if !slices.Contains(c.Removed, id) {
			continue
		}
		if ok, _ := member.rn.SafeToDecommission(id); ok {
			r := s.reps[id]
			s.logf("decommission %d", id)
			if r.up {
				s.crash(r)
			}
			s.retired[id] = true
			r.decisions, r.rec, r.snap = nil, nil, nil
		}
	}
	propose := func(cc qpb.ConfChange) {
		s.guard(member, func() { _, _ = member.rn.ProposeConfChange(cc) })
		s.drain(member)
	}
	switch {
	case learner == nil && len(c.Voters()) == s.p.Replicas:
		// Start a new member as a learner. It joins with empty storage
		// and fetches a snapshot.
		id := s.nextID
		s.nextID++
		r := newReplica(s, id)
		s.reps[id] = r
		s.stats.Churns++
		s.logf("add learner %d", id)
		propose(qpb.ConfChange{Type: qpb.ConfAddLearner, ID: id, UUID: r.uuid})
		s.start(r)
	case learner != nil:
		lr := s.reps[learner.ID]
		if lr == nil || !lr.up {
			return
		}
		if lr.rn.Status().DurableCommit+4 >= st.Commit {
			s.logf("promote %d", learner.ID)
			propose(qpb.ConfChange{Type: qpb.ConfPromote, ID: learner.ID})
		}
	case len(c.Voters()) > s.p.Replicas:
		voters := c.Voters()
		victim := voters[s.rng.IntN(len(voters)-1)] // never the newest voter
		s.logf("remove %d", victim)
		propose(qpb.ConfChange{Type: qpb.ConfRemove, ID: victim})
	}
}

func (s *Sim) anyUpMember() *replica {
	var ups []*replica
	for _, id := range sortedIDs(s.reps) {
		r := s.reps[id]
		if r.up && !s.retired[id] && r.rn.Halted() == nil {
			c := r.rn.Status().Config
			if _, ok := c.Member(id); ok {
				ups = append(ups, r)
			}
		}
	}
	if len(ups) == 0 {
		return nil
	}
	// Prefer the most advanced replica.
	best := ups[0]
	for _, r := range ups[1:] {
		if r.rn.Status().Commit > best.rn.Status().Commit {
			best = r
		}
	}
	return best
}

func (r *replica) String() string { return fmt.Sprintf("r%d", r.id) }
