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
	Leader        qpb.ReplicaID
	Peers         []PeerStatus
	Halted        error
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
		}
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
	latest := rn.confs.latest()
	if _, ok := latest.Member(id); ok {
		return false, fmt.Errorf("quepaxa: replica %d is still a member", id)
	}
	e, known := rn.confs.removedAt[id]
	if !known {
		found := false
		for _, r := range latest.Removed {
			found = found || r == id
		}
		if !found {
			return false, fmt.Errorf("quepaxa: replica %d was never a member", id)
		}
		// Removed before our history begins: be conservative.
		e = rn.commit + 1
	}
	if rn.knobs.on(func(t *TestingKnobs) bool { return t.EarlyDecommission }) {
		return true, nil
	}
	if rn.durableCommit+1 < e || !rn.knowsConfig(e) {
		return false, nil
	}
	c := rn.confs.at(e)
	n := 0
	for _, v := range c.Voters() {
		w := uint64(0)
		if v == rn.id {
			w = rn.durableCommit
		} else if p := rn.peers[v]; p != nil {
			w = p.commit
		}
		if w+1 >= e {
			n++
		}
	}
	return n >= c.Quorum(), nil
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
