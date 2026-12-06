package quepaxa

import "github.com/zachaller/quepaxa-go/qpb"

// record applies Record(step, p) to an interval summary register
// (Algorithm 3 of the paper) and reports whether the state changed.
//
//	if s = S: A ← max(A, v)
//	if s > S: P ← (s = S+1 ? A : nil); S ← s; F ← v; A ← v
//	if s < S: ignored
func record(st *qpb.RecorderState, step uint32, p qpb.Proposal) bool {
	switch {
	case step == st.Step:
		if p.Compare(st.Agg) > 0 {
			st.Agg = p
			return true
		}
		return false
	case step > st.Step:
		if step == st.Step+1 {
			st.Prev = st.Agg
		} else {
			st.Prev = qpb.Proposal{}
		}
		st.Step, st.First, st.Agg = step, p, p
		return true
	}
	return false
}

// handleRecord is the recorder role: answer a Record for a slot.
func (rn *RawNode) handleRecord(m qpb.Message) {
	k := m.Slot
	if m.Proposal.IsNil() || m.Step < qpb.FirstStep {
		return
	}
	if k <= rn.floor && !rn.knobs.on(func(t *TestingKnobs) bool { return t.NoFloor }) {
		// Decided and compacted here: never create state for it.
		rn.send(qpb.Message{Type: qpb.MsgRecordReply, To: m.From, Slot: k, Flags: qpb.FlagCompacted}, false)
		return
	}
	if p, ok := rn.decided[k]; ok {
		rn.send(qpb.Message{Type: qpb.MsgDecide, To: m.From, Decisions: []qpb.Decision{{Slot: k, Proposal: p}}}, false)
		return
	}
	if k > rn.commit+rn.cfg.MaxSlotsAhead {
		return
	}
	st := rn.rec[k]
	if st == nil {
		st = &qpb.RecorderState{}
		rn.rec[k] = st
	}
	before := *st
	if record(st, m.Step, m.Proposal) {
		rn.recDirty[k] = struct{}{}
	}
	if rn.tracer != nil {
		rn.tracer.Trace(TraceEvent{Kind: TraceRecord, Replica: rn.id, Incarnation: rn.hs.Incarnation, Peer: m.From, Slot: k, Step: m.Step, Proposal: m.Proposal, Before: before, After: *st})
	}
	if m.From != rn.id {
		rn.observe(k, m.Proposal.Value)
	}
	reply := qpb.Message{
		Type:           qpb.MsgRecordReply,
		To:             m.From,
		Slot:           k,
		Step:           st.Step,
		Proposal:       st.First,
		Prev:           st.Prev,
		ReqStep:        m.Step,
		ReqID:          m.Proposal.ID,
		ReqIncarnation: m.Incarnation,
	}
	// The requester knows the value bound to its own proposal ID.
	if !reply.Proposal.IsNil() && reply.Proposal.ID == m.Proposal.ID {
		reply.Proposal.Value = qpb.Value{}
		reply.Flags |= qpb.FlagFirstElided
	}
	if !reply.Prev.IsNil() && reply.Prev.ID == m.Proposal.ID {
		reply.Prev.Value = qpb.Value{}
		reply.Flags |= qpb.FlagPrevElided
	}
	// A reply externalises recorder state: it waits for the next sync.
	rn.send(reply, true)
}
