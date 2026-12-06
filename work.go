package quepaxa

import (
	"github.com/zachaller/quepaxa-go/qpb"
)

// workItem is a batch this replica is responsible for getting decided:
// either submitted here (own) or forwarded here by its origin.
type workItem struct {
	batch qpb.Batch
	own   bool
	// since is when the batch last became idle (not in flight anywhere).
	since uint64
	// inFlight lists undecided slots where the batch has been proposed.
	inFlight    map[uint64]struct{}
	forwarded   bool
	forwardedAt uint64
	forwardedTo qpb.ReplicaID
}

func (w *workItem) idle() bool { return len(w.inFlight) == 0 }

func (rn *RawNode) addWork(b qpb.Batch, own bool) {
	if _, ok := rn.work[b.ID]; ok {
		return
	}
	if _, ok := rn.decidedBatch[b.ID]; ok || rn.dedup.done(b.ID) {
		return
	}
	rn.work[b.ID] = &workItem{batch: b, own: own, since: rn.now, inFlight: map[uint64]struct{}{}}
	rn.workOrder = append(rn.workOrder, b.ID)
}

// observe notes a proposal seen as a recorder: the slot is active and any of
// our work it carries is in flight there.
func (rn *RawNode) observe(k uint64, v qpb.Value) {
	if _, ok := rn.open[k]; !ok {
		if _, mine := rn.props[k]; !mine {
			rn.open[k] = rn.now
		}
	}
	for _, b := range v.Batches {
		if w := rn.work[b.ID]; w != nil {
			w.inFlight[k] = struct{}{}
		}
	}
}

// releaseSlot is called when slot k is decided (or dropped): work that was
// in flight there but not decided becomes idle again.
func (rn *RawNode) releaseSlot(k uint64, decided qpb.Value) {
	for _, b := range decided.Batches {
		delete(rn.work, b.ID)
		rn.decidedBatch[b.ID] = struct{}{}
	}
	for _, id := range rn.workOrder {
		w := rn.work[id]
		if w == nil {
			continue
		}
		if _, ok := w.inFlight[k]; ok {
			delete(w.inFlight, k)
			if w.idle() {
				w.since = rn.now
				w.forwarded = false
			}
		}
	}
	rn.compactWorkOrder()
}

func (rn *RawNode) compactWorkOrder() {
	if len(rn.workOrder) < 64 || len(rn.workOrder) < 2*len(rn.work) {
		return
	}
	out := rn.workOrder[:0]
	for _, id := range rn.workOrder {
		if _, ok := rn.work[id]; ok {
			out = append(out, id)
		}
	}
	rn.workOrder = out
}

// knowsConfig reports whether this replica knows the configuration of slot k,
// i.e. it has derived every decision at or below k-α.
func (rn *RawNode) knowsConfig(k uint64) bool {
	if rn.confs.empty() {
		return false
	}
	return k <= rn.derived+rn.confs.alpha()
}

// configAt returns the configuration governing slot k.
func (rn *RawNode) configAt(k uint64) *qpb.Config {
	if rn.knobs.on(func(t *TestingKnobs) bool { return t.IgnoreAlpha }) {
		return rn.confs.latest()
	}
	return rn.confs.at(k)
}

func (rn *RawNode) suspected(id qpb.ReplicaID) bool {
	if id == rn.id {
		return false
	}
	p := rn.peers[id]
	last := uint64(0)
	if p != nil {
		last = p.lastHeard
	}
	return rn.now > last+uint64(rn.cfg.SuspectTicks)
}

// effPos returns this replica's position in slot k's hedging order, skipping
// suspected replicas ahead of it, or -1 if it is not in the order.
func (rn *RawNode) effPos(k uint64) int {
	pos := 0
	for _, id := range hedgeOrder(rn.configAt(k), k) {
		if id == rn.id {
			return pos
		}
		if !rn.suspected(id) {
			pos++
		}
	}
	return -1
}

// effLeader returns the first unsuspected replica in slot k's hedging order.
func (rn *RawNode) effLeader(k uint64) qpb.ReplicaID {
	order := hedgeOrder(rn.configAt(k), k)
	for _, id := range order {
		if !rn.suspected(id) {
			return id
		}
	}
	if len(order) > 0 {
		return order[0]
	}
	return qpb.None
}

func (rn *RawNode) slotBusy(k uint64) bool {
	if k <= rn.decidedElsewhere {
		return true
	}
	if _, ok := rn.decided[k]; ok {
		return true
	}
	if _, ok := rn.props[k]; ok {
		return true
	}
	_, ok := rn.open[k]
	return ok
}

// windowEnd is the last slot this replica may propose in.
func (rn *RawNode) windowEnd() uint64 {
	w := uint64(rn.cfg.Window)
	if a := rn.confs.alpha(); w > a {
		w = a
	}
	return rn.commit + w
}

// nextFreeSlot returns the lowest slot in the window with no known activity.
func (rn *RawNode) nextFreeSlot() (uint64, bool) {
	end := rn.windowEnd()
	for k := rn.commit + 1; k <= end; k++ {
		if !rn.slotBusy(k) && rn.knowsConfig(k) {
			return k, true
		}
	}
	return 0, false
}

// takeIdle collects idle work, oldest first, up to the proposal size limit.
// With onlyDue, only items idle for at least delay ticks are taken, but once
// one is due every idle item rides along.
func (rn *RawNode) takeIdle(delay uint64) qpb.Value {
	var v qpb.Value
	due := false
	size := 0
	for _, id := range rn.workOrder {
		w := rn.work[id]
		if w == nil || !w.idle() {
			continue
		}
		if rn.now >= w.since+delay {
			due = true
		}
	}
	if !due {
		return v
	}
	for _, id := range rn.workOrder {
		w := rn.work[id]
		if w == nil || !w.idle() {
			continue
		}
		s := qpb.Value{Batches: []qpb.Batch{w.batch}}.Size()
		if size > 0 && size+s > rn.cfg.MaxProposalBytes {
			break
		}
		size += s
		v.Batches = append(v.Batches, w.batch)
	}
	return v
}

func (rn *RawNode) hasIdleWork() bool {
	for _, id := range rn.workOrder {
		if w := rn.work[id]; w != nil && w.idle() {
			return true
		}
	}
	return false
}

// maybePropose starts proposers whose hedging delay has elapsed and forwards
// idle work to the replica best placed to propose it.
func (rn *RawNode) maybePropose() {
	if !rn.incDurable || rn.halted != nil || rn.confs.empty() {
		return
	}
	delta := uint64(rn.cfg.HedgeTicks)
	end := rn.windowEnd()

	// 1. Active but undecided slots: finish them once our turn has come,
	// so a slot abandoned by a crashed proposer cannot block the log.
	for _, k := range sortedKeys(rn.open) {
		if k <= rn.commit {
			delete(rn.open, k)
			continue
		}
		if k > end || !rn.knowsConfig(k) {
			continue
		}
		if _, ok := rn.props[k]; ok || k <= rn.decidedElsewhere {
			continue
		}
		pos := rn.effPos(k)
		if pos < 0 || rn.now < rn.open[k]+uint64(pos)*delta {
			continue
		}
		v := rn.takeIdle(0)
		if v.IsNoop() {
			// Help the value we have seen proposed here, if any.
			if st := rn.rec[k]; st != nil && !st.Agg.IsNil() {
				v = st.Agg.Value
			}
		}
		rn.startProposer(k, v)
	}

	// 2. Idle work: propose it ourselves when it is our turn, otherwise
	// hand it to the effective leader.
	for rn.hasIdleWork() {
		k, ok := rn.nextFreeSlot()
		if !ok {
			break
		}
		pos := rn.effPos(k)
		if pos >= 0 {
			v := rn.takeIdle(uint64(pos) * delta)
			if !v.IsNoop() {
				rn.startProposer(k, v)
				continue
			}
		}
		rn.forwardIdle(k)
		break
	}

	// 3. A decided configuration change takes effect α slots later, and a
	// removed member only becomes safe to decommission once the log is
	// there. Without client traffic, drive the log forward with no-op
	// slots, hedged like work: the slot leader at once, the replica at
	// effective position j after j·Δ ticks without progress.
	if target := rn.confs.latestEffective(); target > rn.commit+1 && !rn.hasIdleWork() {
		if rn.commit != rn.confDriveCommit {
			rn.confDriveCommit, rn.confDriveSince = rn.commit, rn.now
		}
		if k, ok := rn.nextFreeSlot(); ok && k < target {
			if pos := rn.effPos(k); pos >= 0 && rn.now >= rn.confDriveSince+uint64(pos)*delta {
				rn.startProposer(k, qpb.Value{})
			}
		}
	}
}

// forwardIdle forwards idle own batches to the effective leader of slot k.
func (rn *RawNode) forwardIdle(k uint64) {
	target := rn.effLeader(k)
	if target == qpb.None || target == rn.id {
		return
	}
	var batches []qpb.Batch
	for _, id := range rn.workOrder {
		w := rn.work[id]
		if w == nil || !w.idle() || !w.own {
			continue
		}
		if w.forwarded && w.forwardedTo == target && rn.now < w.forwardedAt+uint64(rn.cfg.HedgeTicks) {
			continue
		}
		w.forwarded, w.forwardedAt, w.forwardedTo = true, rn.now, target
		batches = append(batches, w.batch)
	}
	if len(batches) > 0 {
		rn.send(qpb.Message{Type: qpb.MsgForward, To: target, Batches: batches}, false)
	}
}
