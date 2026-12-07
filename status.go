package quepaxa

import (
	"errors"
	"fmt"

	"github.com/zachaller/quepaxa-go/qpb"
)

// PeerStatus describes what this replica knows about a peer.
type PeerStatus struct {
	ID        qpb.ReplicaID
	Commit    uint64 // highest durable watermark the peer reported
	LastHeard uint64 // tick
	Suspected bool
}

// Status is a snapshot of a replica's state for monitoring and tooling.
type Status struct {
	ID            qpb.ReplicaID
	Incarnation   uint64
	Tick          uint64
	Commit        uint64
	DurableCommit uint64
	Applied       uint64
	Floor         uint64
	Fence         uint64
	Proposers     int
	OpenSlots     int
	PendingWork   int
	RecorderSlots int
	Config        qpb.Config // newest decided configuration
	// Effective is the configuration governing the next slot to decide
	// (Commit+1). It differs from Config while a change is inside the
	// α-window. Empty if not yet known.
	Effective qpb.Config
	// Settled reports ConfSettled: the newest configuration governs, all its
	// voters are alive, and a majority of them hold every slot before it.
	Settled bool
	Leader  qpb.ReplicaID
	Peers   []PeerStatus
	Halted  error
}

// Status returns the replica's status.
func (rn *RawNode) Status() Status {
	s := Status{
		ID:            rn.id,
		Incarnation:   rn.hs.Incarnation,
		Tick:          rn.now,
		Commit:        rn.commit,
		DurableCommit: rn.durableCommit,
		Applied:       rn.applied,
		Floor:         rn.floor,
		Fence:         rn.durHS.Fence,
		Proposers:     len(rn.props),
		OpenSlots:     len(rn.open),
		PendingWork:   len(rn.work),
		RecorderSlots: len(rn.rec),
		Halted:        rn.halted,
	}
	if !rn.confs.empty() {
		s.Config = rn.confs.latest().Clone()
		if rn.knowsConfig(rn.commit + 1) {
			s.Leader = rn.effLeader(rn.commit + 1)
			s.Effective = rn.confs.at(rn.commit + 1).Clone()
		}
		s.Settled = rn.ConfSettled()
	}
	for _, id := range sortedKeys(rn.peers) {
		p := rn.peers[id]
		s.Peers = append(s.Peers, PeerStatus{ID: id, Commit: p.commit, LastHeard: p.lastHeard, Suspected: rn.suspected(id)})
	}
	return s
}

// ConfigAt returns the configuration governing slot k, if known.
func (rn *RawNode) ConfigAt(k uint64) (qpb.Config, bool) {
	if !rn.knowsConfig(k) {
		return qpb.Config{}, false
	}
	return rn.configAt(k).Clone(), true
}

// SafeToDecommission reports whether a removed replica's storage may be
// destroyed. A removal decided at slot i takes effect at e = i+α; slots
// below e were decided by the old configuration, possibly without the new
// members. Only once a majority of the new configuration durably holds
// every slot below e can the removed replica's copy be discarded without
// risking acknowledged data after one further failure.
func (rn *RawNode) SafeToDecommission(id qpb.ReplicaID) (bool, error) {
	if rn.confs.empty() {
		return false, ErrNoConfig
	}
	if _, ok := rn.confs.latest().Member(id); ok {
		return false, fmt.Errorf("quepaxa: replica %d is still a member", id)
	}
	e, ok := rn.confs.removalEffective(id)
	if !ok {
		return false, fmt.Errorf("quepaxa: replica %d was never a member", id)
	}
	if rn.knobs.on(func(t *TestingKnobs) bool { return t.EarlyDecommission }) {
		return true, nil
	}
	return rn.quorumHolds(e - 1), nil
}

// quorumHolds reports whether a majority of config(w+1)'s voters durably
// hold every slot through w, as far as this replica knows. In ephemeral mode
// a peer that is suspected of having failed is not counted: its memory, and
// with it its copy, may be gone.
func (rn *RawNode) quorumHolds(w uint64) bool {
	if rn.durableCommit < w || !rn.knowsConfig(w+1) {
		return false
	}
	c := rn.confs.at(w + 1)
	n := 0
	for _, v := range c.Voters() {
		if rn.holdsThrough(v, w) {
			n++
		}
	}
	return n >= c.Quorum()
}

// holdsThrough reports whether replica v is known to durably hold every slot
// through w.
func (rn *RawNode) holdsThrough(v qpb.ReplicaID, w uint64) bool {
	if v == rn.id {
		return rn.durableCommit >= w
	}
	p := rn.peers[v]
	if p == nil {
		return false
	}
	if rn.cfg.Ephemeral && rn.suspected(v) {
		return false
	}
	return p.commit >= w
}

// ConfSettled reports whether the cluster has fully absorbed its newest
// configuration, as far as this replica knows:
//
//   - the newest decided configuration already governs the next slot (no
//     change is pending inside the α-window);
//   - every voter of it is alive (not suspected);
//   - a majority of its voters durably hold every slot before it took
//     effect.
//
// Only then can the cluster lose a minority of voters without losing a
// decided slot: before that, some slot may be governed by an older
// configuration whose surviving voters are not a majority, or decided slots
// may be held only by voters that are gone. Memory-only deployments must not
// take down another voter until the cluster is settled again.
func (rn *RawNode) ConfSettled() bool {
	if rn.confs.empty() {
		return false
	}
	eff := rn.confs.latestEffective()
	if eff > rn.commit+1 {
		return false
	}
	latest := rn.confs.latest()
	for _, v := range latest.Voters() {
		if rn.suspected(v) {
			return false
		}
	}
	if eff <= 1 {
		return true
	}
	return rn.quorumHolds(eff - 1)
}

// ErrLearnerNotReady is returned by LearnerReady for a learner that is not
// caught up.
var ErrLearnerNotReady = errors.New("quepaxa: learner is not caught up")

// LearnerReady reports whether learner id is close enough to this replica's
// commit index to be promoted. A voter that is far behind adds nothing to
// fault tolerance until it catches up, and while it is behind a single
// further failure can cost the cluster its quorum. The check uses the
// durable watermark the learner last reported, so the learner must be
// running and connected.
func (rn *RawNode) LearnerReady(id qpb.ReplicaID, maxLag uint64) error {
	if rn.confs.empty() {
		return ErrNoConfig
	}
	m, ok := rn.confs.latest().Member(id)
	if !ok {
		return ErrConfNotMember
	}
	if !m.Learner {
		return fmt.Errorf("%w: already a voter", ErrConfState)
	}
	p := rn.peers[id]
	if p == nil || p.lastHeard == 0 || rn.suspected(id) {
		return fmt.Errorf("%w: replica %d has not been heard from recently", ErrLearnerNotReady, id)
	}
	if p.commit+maxLag < rn.commit {
		return fmt.Errorf("%w: replica %d is at slot %d, commit is %d", ErrLearnerNotReady, id, p.commit, rn.commit)
	}
	return nil
}
