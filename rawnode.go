package quepaxa

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/zachaller/quepaxa-go/qpb"
)

// Errors returned by RawNode.
var (
	ErrStepWrongRecipient = errors.New("quepaxa: message addressed to another replica")
	ErrUUIDMismatch       = errors.New("quepaxa: sender storage UUID does not match its membership")
	ErrIdentityReplaced   = errors.New("quepaxa: this replica's ID is bound to different storage; it was replaced and must not participate")
	ErrRemoved            = errors.New("quepaxa: this replica has been removed from the cluster")
	ErrNoConfig           = errors.New("quepaxa: configuration unknown (joining replica has not received a snapshot)")
	ErrReadyPending       = errors.New("quepaxa: Ready called again before Advance")
	ErrProposalTooLarge   = errors.New("quepaxa: proposal exceeds MaxProposalBytes")
	ErrSnapshotTooOld     = errors.New("quepaxa: snapshot index is below the applied index")
)

type peer struct {
	lastHeard    uint64
	lastSent     uint64
	lastRejected uint64 // last identity rejection sent
	commit       uint64 // highest durable watermark reported
}

type readyState struct {
	hs          *qpb.HardState
	decisions   []uint64
	snap        *qpb.Snapshot
	install     bool
	commitIndex uint64
	local       []qpb.Message
}

// RawNode is a QuePaxa replica as a deterministic state machine. It is not
// safe for concurrent use; see package node for a concurrent runtime.
type RawNode struct {
	cfg    Config
	id     qpb.ReplicaID
	knobs  *TestingKnobs
	logger *slog.Logger
	tracer Tracer
	rand   Rand
	now    uint64

	hs         qpb.HardState // newest, possibly not yet durable
	durHS      qpb.HardState // durable
	hsDirty    bool
	bootFence  uint64
	incDurable bool
	halted     error

	rec      map[uint64]*qpb.RecorderState
	recDirty map[uint64]struct{}
	floor    uint64 // slots <= floor are decided and compacted here

	decided          map[uint64]qpb.Proposal
	commit           uint64 // every slot <= commit is decided
	durable          map[uint64]struct{}
	durableCommit    uint64 // every slot <= durableCommit is decided and durable
	pendingDecisions []qpb.Decision

	derived      uint64 // dedup and configuration state reflect slots <= derived
	applied      uint64
	confs        *confHistory
	dedup        *dedupState
	decidedBatch map[qpb.BatchID]struct{}

	pendingSnap    *qpb.Snapshot
	pendingInstall bool
	pendingWipe    bool

	props     map[uint64]*proposer
	propSeq   uint64
	lastHSlot uint64 // highest slot this incarnation proposed H in
	// Driving the log to a pending configuration's effective slot.
	confDriveSince  uint64 // tick of the last observed progress
	confDriveCommit uint64 // commit index at confDriveSince
	// decidedElsewhere: every slot <= it is known to be decided (a peer
	// reported it compacted) even if we have not learned the decision yet.
	decidedElsewhere uint64
	lagSince         uint64 // tick at which we first saw a peer ahead
	batchSeq         uint64
	work             map[qpb.BatchID]*workItem
	workOrder        []qpb.BatchID
	open             map[uint64]uint64 // undecided slots with known activity -> tick first seen
	peers            map[qpb.ReplicaID]*peer
	lastHB           uint64
	fetchPeer        qpb.ReplicaID
	fetchAt          uint64
	fetching         bool

	msgs, msgsAfter, localAfter []qpb.Message
	rd                          *readyState

	tuner  tuner
	bindAt uint64 // tick of the last BindUUID proposal, 0 if none
	// gateHeld: tick at which each removed member's decommission gate was
	// first seen to hold here.
	gateHeld map[qpb.ReplicaID]uint64
}

// NewRawNode creates a replica from its durable state. The new incarnation
// is persisted by the first Ready; until then the replica proposes nothing.
func NewRawNode(cfg Config) (*RawNode, error) {
	if err := cfg.validateAndDefault(); err != nil {
		return nil, err
	}
	bs, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("quepaxa: loading storage: %w", err)
	}
	rn := &RawNode{
		cfg:          cfg,
		id:           cfg.ID,
		knobs:        cfg.Knobs,
		logger:       cfg.Logger.With("replica", uint64(cfg.ID)),
		tracer:       cfg.Tracer,
		rand:         cfg.Rand,
		durHS:        bs.HardState,
		hs:           bs.HardState,
		bootFence:    bs.HardState.Fence,
		floor:        bs.HardState.Floor,
		rec:          map[uint64]*qpb.RecorderState{},
		recDirty:     map[uint64]struct{}{},
		decided:      map[uint64]qpb.Proposal{},
		durable:      map[uint64]struct{}{},
		decidedBatch: map[qpb.BatchID]struct{}{},
		gateHeld:     map[qpb.ReplicaID]uint64{},
		props:        map[uint64]*proposer{},
		work:         map[qpb.BatchID]*workItem{},
		open:         map[uint64]uint64{},
		peers:        map[qpb.ReplicaID]*peer{},
	}
	rn.hs.Incarnation++
	rn.hsDirty = true

	base := uint64(0)
	if bs.Snapshot != nil && len(bs.Snapshot.Meta.Configs) > 0 {
		base = bs.Snapshot.Meta.Index
		rn.confs = newConfHistory(bs.Snapshot.Meta.Configs)
		rn.dedup = newDedup(bs.Snapshot.Meta.Dedup)
	} else {
		rn.confs = newConfHistory(nil)
		rn.dedup = newDedup(nil)
	}
	if base < rn.floor {
		return nil, fmt.Errorf("quepaxa: snapshot index %d below floor %d: snapshot lost", base, rn.floor)
	}
	// A crash between persisting a snapshot and raising the floor leaves
	// the floor behind the snapshot; everything up to the snapshot is
	// decided regardless.
	rn.floor = base
	rn.commit, rn.derived, rn.durableCommit, rn.applied = base, base, base, base
	for _, d := range bs.Decisions {
		if d.Slot > base {
			rn.decided[d.Slot] = d.Proposal
			rn.durable[d.Slot] = struct{}{}
		}
	}
	rn.advanceCommit()
	rn.advanceDurable()
	for _, r := range bs.Recorder {
		if _, ok := rn.decided[r.Slot]; ok || r.Slot <= rn.floor {
			continue
		}
		st := r.State
		rn.rec[r.Slot] = &st
	}
	if cfg.Applied > base {
		if cfg.Applied > rn.commit {
			return nil, fmt.Errorf("quepaxa: applied index %d is beyond the durable decided prefix %d", cfg.Applied, rn.commit)
		}
		// The application already applied these; roll our derived state
		// forward without emitting them again.
		rn.deriveTo(cfg.Applied)
		rn.applied = cfg.Applied
	}
	rn.tuner.init()
	if rn.tracer != nil {
		rn.tracer.Trace(TraceEvent{Kind: TraceBoot, Replica: rn.id, Incarnation: rn.hs.Incarnation})
	}
	rn.checkIdentity()
	return rn, nil
}

// ID returns the replica's ID.
func (rn *RawNode) ID() qpb.ReplicaID { return rn.id }

// Incarnation returns the current incarnation.
func (rn *RawNode) Incarnation() uint64 { return rn.hs.Incarnation }

// Halted returns a non-nil error if the replica stopped participating.
func (rn *RawNode) Halted() error { return rn.halted }

func (rn *RawNode) peer(id qpb.ReplicaID) *peer {
	p := rn.peers[id]
	if p == nil {
		p = &peer{}
		rn.peers[id] = p
	}
	return p
}

// send queues a message. afterSync messages leave only after the next Ready
// has been persisted. Everything carrying this incarnation also waits until
// the incarnation itself is durable.
func (rn *RawNode) send(m qpb.Message, afterSync bool) {
	m.From = rn.id
	m.FromUUID = rn.cfg.UUID
	m.Incarnation = rn.hs.Incarnation
	m.Commit = rn.durableCommit
	if m.To == rn.id {
		rn.localAfter = append(rn.localAfter, m)
		return
	}
	rn.peer(m.To).lastSent = rn.now
	if afterSync || !rn.incDurable {
		rn.msgsAfter = append(rn.msgsAfter, m)
	} else {
		rn.msgs = append(rn.msgs, m)
	}
}

// Tick advances logical time by one tick.
func (rn *RawNode) Tick() {
	rn.now++
	if rn.halted != nil {
		return
	}
	for _, k := range sortedKeys(rn.props) {
		inst := rn.props[k]
		if rn.now >= inst.lastSend+uint64(rn.cfg.RetransmitTicks) {
			rn.retransmit(inst)
		}
	}
	if rn.fetching && rn.now >= rn.fetchAt+uint64(rn.cfg.FetchTicks) {
		rn.fetching = false
	}
	// Catch up from the most advanced peer if a lag persists.
	if !rn.fetching {
		var best qpb.ReplicaID
		var bestCommit uint64
		for _, id := range sortedKeys(rn.peers) {
			if c := rn.peers[id].commit; c > bestCommit && !rn.suspected(id) {
				best, bestCommit = id, c
			}
		}
		if best != qpb.None && (bestCommit > rn.commit || rn.decidedElsewhere > rn.commit) {
			rn.maybeFetch(best, bestCommit)
		}
	}
	if rn.now >= rn.lastHB+uint64(rn.cfg.HeartbeatTicks) {
		rn.lastHB = rn.now
		for _, id := range rn.heartbeatTargets() {
			if p := rn.peer(id); rn.now >= p.lastSent+uint64(rn.cfg.HeartbeatTicks) {
				rn.send(qpb.Message{Type: qpb.MsgHeartbeat, To: id}, false)
			}
		}
	}
	if rn.now%64 == 0 {
		rn.prunePeers()
	}
	rn.tuner.tick(rn)
	rn.maybeBindUUID()
	rn.maybePropose()
}

func (rn *RawNode) heartbeatTargets() []qpb.ReplicaID {
	if rn.confs.empty() {
		return nil
	}
	set := map[qpb.ReplicaID]struct{}{}
	for _, m := range rn.confs.latest().Members {
		set[m.ID] = struct{}{}
	}
	for _, m := range rn.confs.at(rn.commit + 1).Members {
		set[m.ID] = struct{}{}
	}
	// A removed member gets no heartbeats once the removal is effective, yet
	// it waits for SafeToDecommission, which needs peers' watermarks. Keep
	// telling it ours until the gate holds here, and for a while after: the
	// heartbeats sent before may carry an older watermark, so the leaver
	// could otherwise wait forever on an idle cluster.
	for id := range rn.confs.removedAt {
		if ok, _ := rn.SafeToDecommission(id); ok {
			at, seen := rn.gateHeld[id]
			if !seen {
				rn.gateHeld[id] = rn.now
				at = rn.now
			}
			if rn.now >= at+4*uint64(rn.cfg.SuspectTicks) {
				continue
			}
		}
		set[id] = struct{}{}
	}
	delete(set, rn.id)
	return sortedKeys(set)
}

// prunePeers forgets peers that are neither members nor removed members still
// awaiting the decommission gate, so per-peer state stays bounded when
// members come and go.
func (rn *RawNode) prunePeers() {
	if rn.confs.empty() {
		return
	}
	keep := map[qpb.ReplicaID]struct{}{}
	for _, id := range rn.heartbeatTargets() {
		keep[id] = struct{}{}
	}
	for id := range rn.peers {
		if _, ok := keep[id]; !ok && id != rn.fetchPeer {
			delete(rn.peers, id)
		}
	}
	rn.tuner.prune(rn.confs.latest())
	for id := range rn.gateHeld {
		if _, ok := rn.confs.removedAt[id]; !ok {
			delete(rn.gateHeld, id)
		}
	}
}

// Step processes a message from a peer.
func (rn *RawNode) Step(m qpb.Message) error {
	if rn.halted != nil {
		return rn.halted
	}
	if m.To != rn.id {
		return ErrStepWrongRecipient
	}
	if m.From == rn.id && m.Type != qpb.MsgRecordReply {
		return fmt.Errorf("quepaxa: message from self of type %s", m.Type)
	}
	if m.Type == qpb.MsgHeartbeat && m.Flags&qpb.FlagIdentityRejected != 0 && rn.cfg.UUID != 0 {
		// A peer knows our ID is bound to other storage. Bindings never
		// change and IDs are never reused, so we were replaced.
		rn.halted = ErrIdentityReplaced
		rn.logger.Error("peer reports this replica's ID bound to different storage; halting", "peer", uint64(m.From))
		return rn.halted
	}
	if !rn.confs.empty() && m.From != rn.id {
		if mem, ok := rn.confs.latest().Member(m.From); ok && mem.UUID != 0 && m.FromUUID != mem.UUID {
			// Tell the sender (rate-limited), so a replaced replica stops
			// instead of retrying forever.
			if m.FromUUID != 0 {
				if p := rn.peer(m.From); p.lastRejected == 0 || rn.now >= p.lastRejected+uint64(rn.cfg.HeartbeatTicks) {
					p.lastRejected = max(rn.now, 1)
					rn.send(qpb.Message{Type: qpb.MsgHeartbeat, To: m.From, Flags: qpb.FlagIdentityRejected}, false)
				}
			}
			return ErrUUIDMismatch
		}
	}
	if m.From != rn.id {
		p := rn.peer(m.From)
		p.lastHeard = rn.now
		if m.Commit > p.commit {
			p.commit = m.Commit
		}
		// A replica that is not in our newest configuration gets no regular
		// heartbeats from us. Answer it if it lags (for example, one removed
		// while it was behind, which would otherwise never learn that it
		// lags), and always if it is a removed member: it waits for its
		// decommission gate, which needs our watermark, and in ephemeral
		// mode a peer it stops hearing from no longer counts towards it.
		// The answers stop when the removed member stops talking.
		if !rn.confs.empty() && rn.now >= p.lastSent+uint64(rn.cfg.HeartbeatTicks) {
			latest := rn.confs.latest()
			if _, member := latest.Member(m.From); !member && (m.Commit < rn.durableCommit || latest.WasMember(m.From)) {
				rn.send(qpb.Message{Type: qpb.MsgHeartbeat, To: m.From}, false)
			}
		}
	}
	switch m.Type {
	case qpb.MsgRecord:
		rn.handleRecord(m)
	case qpb.MsgRecordReply:
		rn.handleReply(m)
	case qpb.MsgDecide:
		for _, d := range m.Decisions {
			rn.learnDecision(d.Slot, d.Proposal)
		}
		if m.From == rn.fetchPeer {
			rn.fetching = false
		}
	case qpb.MsgFetch:
		rn.handleFetch(m)
	case qpb.MsgSnapshot:
		rn.handleSnapshot(m)
	case qpb.MsgForward:
		for _, b := range m.Batches {
			rn.addWork(b, false)
		}
	case qpb.MsgHeartbeat:
	default:
		return fmt.Errorf("quepaxa: unknown message type %s", m.Type)
	}
	if m.From != rn.id {
		rn.maybeFetch(m.From, m.Commit)
	}
	rn.maybePropose()
	return nil
}

func (rn *RawNode) handleReply(m qpb.Message) {
	inst := rn.props[m.Slot]
	if m.Flags&qpb.FlagCompacted != 0 {
		// The slot is decided and compacted at the sender. Stop proposing;
		// the decision arrives through fetch or a snapshot.
		if inst != nil {
			delete(rn.props, m.Slot)
		}
		rn.decidedElsewhere = max(rn.decidedElsewhere, m.Slot)
		delete(rn.open, m.Slot)
		return
	}
	if inst == nil {
		return
	}
	rn.onReply(inst, m)
}

// learnDecision records that slot k decided p.
func (rn *RawNode) learnDecision(k uint64, p qpb.Proposal) {
	if k <= rn.floor || k == 0 {
		return
	}
	if old, ok := rn.decided[k]; ok {
		if old.ID != p.ID {
			panic(fmt.Sprintf("quepaxa: agreement violated at replica %d slot %d: %s vs %s", rn.id, k, old, p))
		}
		return
	}
	rn.decided[k] = p
	rn.pendingDecisions = append(rn.pendingDecisions, qpb.Decision{Slot: k, Proposal: p})
	if rn.tracer != nil {
		rn.tracer.Trace(TraceEvent{Kind: TraceDecide, Replica: rn.id, Incarnation: rn.hs.Incarnation, Slot: k, Proposal: p})
	}
	delete(rn.props, k)
	delete(rn.open, k)
	rn.releaseSlot(k, p.Value)
	prev := rn.commit
	rn.advanceCommit()
	// Undecided slots below a decided one are active: someone must finish them.
	for s := rn.commit + 1; s < k && s <= rn.commit+rn.cfg.MaxSlotsAhead; s++ {
		if _, ok := rn.decided[s]; ok {
			continue
		}
		if _, ok := rn.open[s]; !ok {
			if _, mine := rn.props[s]; !mine {
				rn.open[s] = rn.now
			}
		}
	}
	if rn.commit > prev {
		rn.tuner.onCommit(rn, prev)
	}
}

func (rn *RawNode) advanceCommit() {
	for {
		if _, ok := rn.decided[rn.commit+1]; !ok {
			return
		}
		rn.commit++
	}
}

func (rn *RawNode) advanceDurable() {
	for {
		if _, ok := rn.durable[rn.durableCommit+1]; !ok {
			return
		}
		delete(rn.durable, rn.durableCommit+1)
		rn.durableCommit++
	}
}

// deriveTo runs the dedup and configuration derivation over decided slots
// up to `to` without emitting entries.
func (rn *RawNode) deriveTo(to uint64) {
	rn.derive(to, false)
}

// derive applies dedup and configuration changes for slots (derived, to]
// and returns the committed entries.
func (rn *RawNode) derive(to uint64, emit bool) []CommittedEntry {
	var out []CommittedEntry
	noDedup := rn.knobs.on(func(t *TestingKnobs) bool { return t.NoDedup })
	for k := rn.derived + 1; k <= to; k++ {
		p, ok := rn.decided[k]
		if !ok {
			panic(fmt.Sprintf("quepaxa: deriving undecided slot %d", k))
		}
		for _, b := range p.Value.Batches {
			delete(rn.decidedBatch, b.ID)
			// Only members propose. A batch from a replica that is no
			// longer a member (it was removed after proposing, or is a
			// stale forward) is dropped; the decision is a pure function
			// of the decided prefix, so every replica drops it.
			if !rn.originMember(b.ID.Origin) {
				continue
			}
			if !rn.dedup.admit(b.ID) && !noDedup {
				continue
			}
			for i, e := range b.Entries {
				ce := CommittedEntry{Slot: k, Batch: b.ID, Index: i, Entry: e}
				if e.Type == qpb.EntryConfChange {
					cc, err := qpb.UnmarshalConfChange(e.Data)
					if err != nil {
						ce.ConfErr = err
					} else {
						ce.ConfChange = &cc
						ce.Effective, ce.ConfErr = rn.confs.apply(k, cc)
						if ce.ConfErr == nil && cc.Type == qpb.ConfRemove {
							// Its batches are no longer admitted and its ID
							// never returns, so its dedup state is dead.
							delete(rn.dedup.origins, cc.ID)
						}
					}
				}
				if emit {
					out = append(out, ce)
				}
			}
		}
		rn.derived = k
	}
	rn.checkIdentity()
	return out
}

// checkIdentity halts the replica if its ID is bound to other storage.
func (rn *RawNode) checkIdentity() {
	if rn.confs.empty() || rn.halted != nil {
		return
	}
	if m, ok := rn.confs.latest().Member(rn.id); ok && m.UUID != 0 && rn.cfg.UUID != 0 && m.UUID != rn.cfg.UUID {
		rn.halted = ErrIdentityReplaced
		rn.logger.Error("replica identity bound to different storage; halting", "bound", m.UUID, "mine", rn.cfg.UUID)
	}
}

// originMember reports whether batches from origin are admitted: it is a
// member of the newest derived configuration.
func (rn *RawNode) originMember(origin qpb.ReplicaID) bool {
	if rn.confs.empty() {
		return true
	}
	_, ok := rn.confs.latest().Member(origin)
	return ok
}

// batchDone reports whether a batch is applied or can never be: dedup says
// so, or its origin has been removed (its batches are no longer admitted).
func (rn *RawNode) batchDone(id qpb.BatchID) bool {
	if rn.dedup.done(id) {
		return true
	}
	return !rn.confs.empty() && rn.confs.latest().WasMember(id.Origin)
}

// Removed reports whether this replica was a member and has been removed.
func (rn *RawNode) Removed() bool {
	return !rn.confs.empty() && rn.confs.latest().WasMember(rn.id)
}

// maybeBindUUID proposes binding this replica's storage UUID to its ID, and
// proposes again if the binding has not appeared after a while (a proposal
// can be lost, for example when its origin restarts).
func (rn *RawNode) maybeBindUUID() {
	if rn.cfg.UUID == 0 || !rn.incDurable || rn.confs.empty() {
		return
	}
	m, ok := rn.confs.latest().Member(rn.id)
	if !ok || m.UUID != 0 {
		return
	}
	if rn.bindAt != 0 && rn.now < rn.bindAt+uint64(4*rn.cfg.SuspectTicks) {
		return
	}
	rn.bindAt = rn.now
	_, _ = rn.ProposeConfChange(qpb.ConfChange{Type: qpb.ConfBindUUID, ID: rn.id, UUID: rn.cfg.UUID})
}

// Propose submits entries as one batch. It returns the batch ID, which
// appears in the CommittedEntry of every entry when the batch is applied.
// Only the origin replica observes the outcome; a batch from an incarnation
// that crashed before it was applied is dropped.
func (rn *RawNode) Propose(entries ...qpb.Entry) (qpb.BatchID, error) {
	if rn.halted != nil {
		return qpb.BatchID{}, rn.halted
	}
	if rn.confs.empty() {
		return qpb.BatchID{}, ErrNoConfig
	}
	if rn.Removed() {
		return qpb.BatchID{}, ErrRemoved
	}
	rn.batchSeq++
	b := qpb.Batch{ID: qpb.BatchID{Origin: rn.id, Incarnation: rn.hs.Incarnation, Seq: rn.batchSeq}, Entries: entries}
	if (qpb.Value{Batches: []qpb.Batch{b}}).Size() > rn.cfg.MaxProposalBytes {
		rn.batchSeq--
		return qpb.BatchID{}, ErrProposalTooLarge
	}
	rn.addWork(b, true)
	rn.maybePropose()
	return b.ID, nil
}

// BatchApplied reports whether a batch is part of the applied prefix (or
// can never be applied, for a batch of an older incarnation of its origin).
// After a snapshot install, batches applied within the snapshot are never
// emitted as committed entries; use this to settle their proposers.
//
// Once a member is removed its deduplication state is dropped, so this
// reports false for its batches; a removed replica uses Removed instead to
// settle its own proposals (they can no longer be applied).
func (rn *RawNode) BatchApplied(id qpb.BatchID) bool { return rn.dedup.done(id) }

// ProposeConfChange submits a configuration change.
func (rn *RawNode) ProposeConfChange(cc qpb.ConfChange) (qpb.BatchID, error) {
	return rn.Propose(qpb.Entry{Type: qpb.EntryConfChange, Data: qpb.MarshalConfChange(cc)})
}

// HasReady reports whether Ready would return work.
func (rn *RawNode) HasReady() bool {
	if rn.rd != nil {
		return false
	}
	return rn.hsDirty || len(rn.recDirty) > 0 || len(rn.pendingDecisions) > 0 || rn.pendingSnap != nil ||
		rn.derived < rn.commit || len(rn.msgs) > 0 || len(rn.msgsAfter) > 0 || len(rn.localAfter) > 0
}

// Ready returns the pending work. Every Ready must be followed by Advance
// before the next call to Ready.
func (rn *RawNode) Ready() Ready {
	if rn.rd != nil {
		panic(ErrReadyPending)
	}
	var rd Ready
	st := &readyState{}
	if rn.hsDirty {
		hs := rn.hs
		rd.HardState = &hs
		st.hs = &hs
		rn.hsDirty = false
	}
	for _, k := range sortedKeys(rn.recDirty) {
		if s := rn.rec[k]; s != nil {
			rd.Recorder = append(rd.Recorder, qpb.RecorderEntry{Slot: k, State: *s})
		}
	}
	clear(rn.recDirty)
	rd.Decisions = rn.pendingDecisions
	for _, d := range rd.Decisions {
		st.decisions = append(st.decisions, d.Slot)
	}
	rn.pendingDecisions = nil
	if rn.pendingSnap != nil {
		rd.Snapshot = rn.pendingSnap
		rd.InstallSnapshot = rn.pendingInstall
		rd.WipeRecorder = rn.pendingWipe
		st.snap, st.install = rn.pendingSnap, rn.pendingInstall
		rn.pendingSnap, rn.pendingInstall, rn.pendingWipe = nil, false, false
	}
	rd.Committed = rn.derive(rn.commit, true)
	rd.CommitIndex = rn.derived
	st.commitIndex = rn.derived
	rd.Messages, rn.msgs = rn.msgs, nil
	rd.MessagesAfterSync, rn.msgsAfter = rn.msgsAfter, nil
	st.local, rn.localAfter = rn.localAfter, nil
	rd.MustSync = rd.HardState != nil || len(rd.Recorder) > 0 || len(rd.Decisions) > 0 || rd.Snapshot != nil
	rn.rd = st
	return rd
}

// Advance tells the RawNode that the last Ready was fully processed: its
// state is durable, its messages sent and its entries applied.
func (rn *RawNode) Advance() {
	st := rn.rd
	if st == nil {
		panic("quepaxa: Advance without Ready")
	}
	rn.rd = nil
	if st.hs != nil {
		rn.durHS = *st.hs
		if rn.durHS.Incarnation == rn.hs.Incarnation && !rn.incDurable {
			rn.incDurable = true
			// Messages queued while the incarnation was not durable were
			// placed in msgsAfter; they leave with the next Ready.
		}
	}
	for _, k := range st.decisions {
		if k > rn.durableCommit {
			rn.durable[k] = struct{}{}
		}
		if _, dirty := rn.recDirty[k]; !dirty {
			delete(rn.rec, k)
		}
	}
	if st.snap != nil {
		idx := st.snap.Meta.Index
		if idx > rn.durableCommit {
			rn.durableCommit = idx
		}
		for k := range rn.durable {
			if k <= rn.durableCommit {
				delete(rn.durable, k)
			}
		}
		rn.floor = max(rn.floor, idx)
		for k := range rn.rec {
			if k <= rn.floor {
				delete(rn.rec, k)
				delete(rn.recDirty, k)
			}
		}
		for k := range rn.decided {
			if k <= rn.floor {
				delete(rn.decided, k)
			}
		}
		rn.confs.prune(rn.floor + 1)
	}
	rn.advanceDurable()
	rn.applied = st.commitIndex
	for _, m := range st.local {
		_ = rn.Step(m)
	}
	rn.maybePropose()
}
