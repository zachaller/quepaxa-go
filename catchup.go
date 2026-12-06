package quepaxa

import (
	"github.com/zachaller/quepaxa-go/qpb"
)

// maybeFetch asks a peer that is ahead for the decisions we lack.
func (rn *RawNode) maybeFetch(from qpb.ReplicaID, theirCommit uint64) {
	joining := rn.confs.empty()
	if !joining && theirCommit <= rn.commit && rn.decidedElsewhere <= rn.commit {
		rn.lagSince = 0
		return
	}
	if rn.fetching {
		return
	}
	// A small lag usually closes by itself as Decide messages arrive; only
	// fetch when it is large or persists.
	if !joining && rn.decidedElsewhere <= rn.commit && theirCommit <= rn.commit+uint64(rn.cfg.Window) {
		if rn.lagSince == 0 {
			rn.lagSince = rn.now + 1
			return
		}
		if rn.now+1 < rn.lagSince+uint64(rn.cfg.FetchTicks) {
			return
		}
	}
	rn.lagSince = 0
	start := rn.commit + 1
	if joining {
		start = 0 // ask for a snapshot: we know no configuration yet
	}
	rn.fetching, rn.fetchPeer, rn.fetchAt = true, from, rn.now
	rn.send(qpb.Message{Type: qpb.MsgFetch, To: from, Slot: start, FetchTo: theirCommit}, false)
}

// handleFetch serves decisions or, below our floor, our latest snapshot.
func (rn *RawNode) handleFetch(m qpb.Message) {
	if m.Slot == 0 || m.Slot <= rn.floor {
		snap, err := rn.cfg.Storage.Snapshot()
		if err != nil || snap.IsEmpty() {
			return
		}
		rn.send(qpb.Message{Type: qpb.MsgSnapshot, To: m.From, Snapshot: snap}, false)
		return
	}
	end := m.FetchTo
	if limit := m.Slot + uint64(rn.cfg.MaxFetchDecisions) - 1; end > limit {
		end = limit
	}
	var ds []qpb.Decision
	for k := m.Slot; k <= end; k++ {
		if p, ok := rn.decided[k]; ok {
			ds = append(ds, qpb.Decision{Slot: k, Proposal: p})
		}
	}
	if len(ds) > 0 {
		rn.send(qpb.Message{Type: qpb.MsgDecide, To: m.From, Decisions: ds}, false)
	}
}

// handleSnapshot installs a snapshot that is ahead of our decided prefix.
func (rn *RawNode) handleSnapshot(m qpb.Message) {
	if m.From == rn.fetchPeer {
		rn.fetching = false
	}
	s := m.Snapshot
	if s.IsEmpty() {
		return
	}
	if !rn.confs.empty() && s.Meta.Index <= rn.commit {
		return
	}
	if rn.pendingSnap != nil && rn.pendingInstall && rn.pendingSnap.Meta.Index >= s.Meta.Index {
		return
	}
	idx := s.Meta.Index
	rn.pendingSnap = cloneSnapshot(s)
	rn.pendingInstall = true
	rn.pendingWipe = rn.knobs.on(func(t *TestingKnobs) bool { return t.WipeRecorderOnSnapshot })
	if idx > rn.hs.Floor {
		rn.hs.Floor = idx
		rn.hsDirty = true
	}
	rn.confs = newConfHistory(s.Meta.Configs)
	rn.dedup = newDedup(s.Meta.Dedup)
	// Everything at or below idx is decided; answer Records for it with
	// Compacted from now on. Recorder state above idx is kept: it may be
	// part of a quorum that decided, or will decide, a later slot.
	rn.floor = max(rn.floor, idx)
	for k := range rn.rec {
		if k <= idx || rn.pendingWipe {
			delete(rn.rec, k)
			delete(rn.recDirty, k)
		}
	}
	for k := range rn.decided {
		if k <= idx {
			delete(rn.decided, k)
		}
	}
	for k := range rn.props {
		if k <= idx {
			delete(rn.props, k)
		}
	}
	for k := range rn.open {
		if k <= idx {
			delete(rn.open, k)
		}
	}
	kept := rn.pendingDecisions[:0]
	for _, d := range rn.pendingDecisions {
		if d.Slot > idx {
			kept = append(kept, d)
		}
	}
	rn.pendingDecisions = kept
	rn.commit, rn.derived = idx, idx
	rn.advanceCommit()
	clear(rn.decidedBatch)
	for _, p := range rn.decided {
		for _, b := range p.Value.Batches {
			rn.decidedBatch[b.ID] = struct{}{}
		}
	}
	for id, w := range rn.work {
		if rn.dedup.done(id) {
			delete(rn.work, id)
			continue
		}
		for k := range w.inFlight {
			if k <= idx {
				delete(w.inFlight, k)
			}
		}
		if w.idle() {
			w.since = rn.now
		}
	}
	rn.checkIdentity()
}

// Compact creates a snapshot of the applied state with the application's
// data and raises the floor to the applied index. It must be called right
// after Advance, when every committed entry handed out has been applied.
func (rn *RawNode) Compact(data []byte) error {
	if rn.rd != nil {
		return ErrReadyPending
	}
	if rn.derived != rn.applied {
		return ErrSnapshotUnavailable
	}
	if rn.applied <= rn.floor {
		return nil
	}
	if rn.pendingSnap != nil {
		return ErrSnapshotUnavailable
	}
	rn.pendingSnap = &qpb.Snapshot{
		Meta: qpb.SnapshotMeta{
			Index:   rn.applied,
			Configs: rn.confs.export(rn.applied + 1),
			Dedup:   rn.dedup.export(),
		},
		Data: data,
	}
	rn.pendingInstall = false
	rn.hs.Floor = rn.applied
	rn.hsDirty = true
	return nil
}
