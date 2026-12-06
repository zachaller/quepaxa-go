package quepaxa

import (
	"github.com/zachaller/quepaxa-go/qpb"
)

// proposer runs the proposer role of one slot (Algorithm 4 of the paper).
type proposer struct {
	slot     uint64
	step     uint32
	p        qpb.Proposal // in phase 0 the priority is chosen per recorder
	useH     bool
	voters   []qpb.ReplicaID
	quorum   int
	prio     map[qpb.ReplicaID]uint64 // phase-0 priority sent to each recorder
	replies  map[qpb.ReplicaID]stepReply
	lastSend uint64
}

type stepReply struct{ first, prev qpb.Proposal }

// randPriority returns a uniformly random priority in [1, H-1].
func (rn *RawNode) randPriority() uint64 {
	return 1 + rn.rand.Uint64()%(qpb.MaxPriority-1)
}

// startProposer begins proposing value in slot k. The caller has checked
// that the configuration of k is known and that no proposer runs in k.
func (rn *RawNode) startProposer(k uint64, value qpb.Value) {
	c := rn.configAt(k)
	rn.propSeq++
	inst := &proposer{
		slot:   k,
		step:   qpb.FirstStep,
		p:      qpb.Proposal{ID: qpb.ProposalID{Replica: rn.id, Incarnation: rn.hs.Incarnation, Seq: rn.propSeq}, Value: value},
		voters: c.Voters(),
		quorum: c.Quorum(),
	}
	order := hedgeOrder(c, k)
	if len(order) > 0 && order[0] == rn.id && rn.fastPathAllowed(k) {
		inst.useH = true
		rn.lastHSlot = k
		if k > rn.hs.Fence {
			rn.hs.Fence = k + rn.cfg.FenceChunk
			rn.hsDirty = true
		}
	}
	rn.props[k] = inst
	for _, b := range value.Batches {
		if w := rn.work[b.ID]; w != nil {
			w.inFlight[k] = struct{}{}
		}
	}
	if rn.tracer != nil {
		rn.tracer.Trace(TraceEvent{Kind: TraceStartProposer, Replica: rn.id, Incarnation: rn.hs.Incarnation, Slot: k, Proposal: inst.p})
	}
	rn.sendStep(inst)
}

// fastPathAllowed reports whether this replica may use H in slot k: only for
// slots above the fence found at boot, so that a restarted leader can never
// propose two different H proposals in one slot.
//
// Within an incarnation H is also used at most once per slot: only for slots
// above the last slot this incarnation used it in. A proposer can be
// abandoned and the slot proposed in again (for example after a Compacted
// reply), and a second H proposal with a new ID must never be sent.
func (rn *RawNode) fastPathAllowed(k uint64) bool {
	if rn.knobs.on(func(t *TestingKnobs) bool { return t.IgnoreFence }) {
		return true
	}
	return k > rn.bootFence && k > rn.lastHSlot
}

// sendStep sends the current step's Record to every recorder.
func (rn *RawNode) sendStep(inst *proposer) {
	inst.replies = make(map[qpb.ReplicaID]stepReply, len(inst.voters))
	if qpb.Phase(inst.step) == 0 {
		inst.prio = make(map[qpb.ReplicaID]uint64, len(inst.voters))
		for _, j := range inst.voters {
			if inst.useH && inst.step == qpb.FirstStep {
				inst.prio[j] = qpb.MaxPriority
			} else {
				inst.prio[j] = rn.randPriority()
			}
		}
	}
	inst.lastSend = rn.now
	for _, j := range inst.voters {
		rn.sendRecord(inst, j)
	}
}

func (rn *RawNode) sendRecord(inst *proposer, to qpb.ReplicaID) {
	prop := inst.p
	if qpb.Phase(inst.step) == 0 {
		prop.Priority = inst.prio[to]
	}
	m := qpb.Message{Type: qpb.MsgRecord, To: to, Slot: inst.slot, Step: inst.step, Proposal: prop}
	if rn.tracer != nil {
		rn.tracer.Trace(TraceEvent{Kind: TraceSendRecord, Replica: rn.id, Incarnation: rn.hs.Incarnation, Peer: to, Slot: inst.slot, Step: inst.step, Proposal: prop})
	}
	if to == rn.id {
		m.From = rn.id
		m.Incarnation = rn.hs.Incarnation
		rn.handleRecord(m)
		return
	}
	// An H proposal may only leave once the fence covering it is durable.
	afterSync := prop.Priority == qpb.MaxPriority && inst.slot > rn.durHS.Fence
	rn.send(m, afterSync)
}

// retransmit resends the current step to recorders that have not answered.
func (rn *RawNode) retransmit(inst *proposer) {
	inst.lastSend = rn.now
	for _, j := range inst.voters {
		if j == rn.id {
			continue // local delivery is reliable
		}
		if _, ok := inst.replies[j]; !ok {
			rn.sendRecord(inst, j)
		}
	}
}

// onReply handles a recorder's reply for a slot this replica proposes in.
func (rn *RawNode) onReply(inst *proposer, m qpb.Message) {
	first, prev := m.Proposal, m.Prev
	known := true
	if m.Flags&qpb.FlagFirstElided != 0 {
		if m.ReqID == inst.p.ID {
			first.Value = inst.p.Value
		} else {
			known = false
		}
	}
	if m.Flags&qpb.FlagPrevElided != 0 {
		if m.ReqID == inst.p.ID {
			prev.Value = inst.p.Value
		} else {
			known = false
		}
	}
	if m.Step > inst.step {
		// Catch up with a recorder that is ahead: adopt its step and first value.
		if !known || first.IsNil() {
			return
		}
		inst.step = m.Step
		inst.p = first
		if rn.tracer != nil {
			rn.tracer.Trace(TraceEvent{Kind: TraceCatchUp, Replica: rn.id, Incarnation: rn.hs.Incarnation, Slot: inst.slot, Step: inst.step, Proposal: first})
		}
		rn.sendStep(inst)
		return
	}
	if m.Step != inst.step || !known {
		return
	}
	// Count only replies to this step's request from this incarnation.
	if !rn.knobs.on(func(t *TestingKnobs) bool { return t.NoStepEcho }) {
		if m.ReqStep != inst.step || m.ReqID != inst.p.ID || m.ReqIncarnation != rn.hs.Incarnation {
			return
		}
	}
	if !containsID(inst.voters, m.From) {
		return
	}
	if _, dup := inst.replies[m.From]; dup {
		return
	}
	inst.replies[m.From] = stepReply{first: first, prev: prev}
	if len(inst.replies) < inst.quorum {
		return
	}
	rn.completeStep(inst)
}

// completeStep runs the phase logic once a quorum has answered.
func (rn *RawNode) completeStep(inst *proposer) {
	if rn.tracer != nil {
		rn.tracer.Trace(TraceEvent{Kind: TraceStepComplete, Replica: rn.id, Incarnation: rn.hs.Incarnation, Slot: inst.slot, Step: inst.step, Proposal: inst.p})
	}
	switch qpb.Phase(inst.step) {
	case 0:
		var best qpb.Proposal
		allH := true
		var hID qpb.ProposalID
		i := 0
		for _, id := range sortedReplicaKeys(inst.replies) {
			r := inst.replies[id]
			if r.first.Priority != qpb.MaxPriority {
				allH = false
			}
			if i == 0 {
				hID = r.first.ID
			} else if r.first.ID != hID && !rn.knobs.on(func(t *TestingKnobs) bool { return t.NoSameIDFastPath }) {
				allH = false
			}
			best = qpb.MaxProposal(best, r.first)
			i++
		}
		if allH {
			if rn.tracer != nil {
				rn.tracer.Trace(TraceEvent{Kind: TraceFastPath, Replica: rn.id, Incarnation: rn.hs.Incarnation, Slot: inst.slot, Step: inst.step, Proposal: best})
			}
			rn.decide(inst.slot, best)
			return
		}
		inst.p = best
	case 1:
		// The proposal is now recorded at a quorum in this step.
	case 2:
		var best qpb.Proposal
		for _, id := range sortedReplicaKeys(inst.replies) {
			best = qpb.MaxProposal(best, inst.replies[id].prev)
		}
		if inst.p.Same(best) {
			rn.decide(inst.slot, inst.p)
			return
		}
	case 3:
		var best qpb.Proposal
		for _, id := range sortedReplicaKeys(inst.replies) {
			best = qpb.MaxProposal(best, inst.replies[id].prev)
		}
		inst.p = best
	}
	inst.step++
	rn.sendStep(inst)
}

// decide records a decision reached by this replica's proposer and
// announces it to every member of the slot's configuration.
func (rn *RawNode) decide(k uint64, p qpb.Proposal) {
	c := rn.configAt(k)
	rn.learnDecision(k, p)
	for _, mem := range c.Members {
		if mem.ID != rn.id {
			rn.send(qpb.Message{Type: qpb.MsgDecide, To: mem.ID, Decisions: []qpb.Decision{{Slot: k, Proposal: p}}}, false)
		}
	}
}

func containsID(ids []qpb.ReplicaID, id qpb.ReplicaID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func sortedReplicaKeys[V any](m map[qpb.ReplicaID]V) []qpb.ReplicaID {
	return sortedKeys(m)
}
