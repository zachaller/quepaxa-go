package sim

import (
	"github.com/zachaller/quepaxa-go/qpb"
)

// Ephemeral mode models memory-only members (Profile.Ephemeral): a crash
// destroys a replica for good, and a supervisor repairs the cluster with
// new members under fresh IDs, the way a Deployment replaces pods:
//
//   - a dead member of the latest configuration is removed first, then a
//     replacement is added as a learner and promoted once caught up;
//   - with ChurnEveryMs, a healthy cluster is also rolled: a new learner is
//     promoted and then an old voter leaves gracefully, waiting for its
//     decommission gate before it exits.
//
// The fault injector follows the repair budget: at most f = (Replicas-1)/2
// voters are lost per repair window, and the window closes only once the
// cluster is settled again (ConfSettled, Replicas voters, all of them up).
// Profile.DraftBudget closes the window as soon as no dead member is left
// in the latest configuration, which is not enough: a canary.

// lossBudget is the number of voters that may be lost per repair window.
func (s *Sim) lossBudget() int { return (s.p.Replicas - 1) / 2 }

// settled reports whether the repair window may close, as seen by member.
func (s *Sim) settled(member *replica, c *qpb.Config) bool {
	if s.p.DraftBudget {
		for _, m := range c.Members {
			if r := s.reps[m.ID]; r == nil || r.dead {
				return false
			}
		}
		return true
	}
	if !member.rn.ConfSettled() || len(c.Voters()) != s.p.Replicas {
		return false
	}
	for _, m := range c.Members {
		if r := s.reps[m.ID]; r == nil || !r.up {
			return false
		}
	}
	return true
}

// isLoss reports whether destroying r spends the repair budget: r is a
// voter of the latest configuration, or a removed member that has not yet
// passed its decommission gate.
func (s *Sim) isLoss(r *replica, c *qpb.Config) bool {
	if m, ok := c.Member(r.id); ok {
		return !m.Learner
	}
	return c.WasMember(r.id) && !s.retired[r.id]
}

// injectPermanentCrash destroys a random live replica if the budget allows.
func (s *Sim) injectPermanentCrash() {
	member := s.anyUpMember()
	if member == nil {
		return
	}
	c := member.rn.Status().Config
	var up []*replica
	for _, id := range sortedIDs(s.reps) {
		if r := s.reps[id]; r.up && !s.retired[id] {
			up = append(up, r)
		}
	}
	if len(up) == 0 {
		return
	}
	r := up[s.rng.IntN(len(up))]
	if s.isLoss(r, &c) {
		if s.windowLosses >= s.lossBudget() {
			return
		}
		s.windowLosses++
	}
	s.logf("destroy %d (window losses %d)", r.id, s.windowLosses)
	s.crash(r)
}

// supervise runs every 100ms in ephemeral mode and makes at most one
// membership change at a time, once the previous one is effective.
//
// A proposed change may decide arbitrarily late, so the supervisor keeps
// it as the pending intent until it is seen applied, re-proposes only that
// same change, and never replaces it, except that a pending Promote of a
// member that died becomes a Remove of the same ID. Proposing a different
// change instead could apply both (the intent discipline of the cluster
// record in the membership package).
func (s *Sim) supervise() {
	member := s.anyUpMember()
	if member == nil {
		return
	}
	st := member.rn.Status()
	c := st.Config
	s.retireSafe(member, &c)
	s.checkQuorumAlive(&c, &st.Effective)
	if s.settled(member, &c) {
		s.windowLosses = 0
	}
	propose := func(cc qpb.ConfChange) {
		if p := s.pending; p == nil || p.Type != cc.Type || p.ID != cc.ID {
			s.pending, s.pendingAt = &cc, s.now
		}
		s.guard(member, func() { _, _ = member.rn.ProposeConfChange(cc) })
		s.drain(member)
	}
	if p := s.pending; p != nil {
		if !applied(&c, p) {
			if r := s.reps[p.ID]; p.Type == qpb.ConfPromote && (r == nil || r.dead) {
				s.logf("pending promote of dead %d becomes remove", p.ID)
				propose(qpb.ConfChange{Type: qpb.ConfRemove, ID: p.ID})
			} else if s.now >= s.pendingAt+2_000 {
				s.pendingAt = s.now
				propose(*p) // lost or slow: the same change again
			}
			return
		}
		s.pending = nil
	}
	if st.Effective.String() != c.String() {
		return // the last change is not effective yet
	}
	for _, m := range c.Members {
		if r := s.reps[m.ID]; r == nil || r.dead {
			s.logf("remove dead %d", m.ID)
			propose(qpb.ConfChange{Type: qpb.ConfRemove, ID: m.ID})
			return
		}
	}
	var learner *qpb.Member
	for i := range c.Members {
		if c.Members[i].Learner {
			learner = &c.Members[i]
			break
		}
	}
	addLearner := func() {
		id := s.nextID
		s.nextID++
		r := newReplica(s, id)
		s.reps[id] = r
		s.stats.Churns++
		s.logf("add learner %d", id)
		propose(qpb.ConfChange{Type: qpb.ConfAddLearner, ID: id, UUID: r.uuid})
		s.start(r)
	}
	voters := c.Voters()
	switch {
	case learner != nil:
		if len(voters) < s.p.Replicas || len(voters) == s.p.Replicas && s.rolling {
			if member.rn.LearnerReady(learner.ID, 4) == nil {
				s.logf("promote %d", learner.ID)
				s.rolling = false
				propose(qpb.ConfChange{Type: qpb.ConfPromote, ID: learner.ID})
			}
		}
	case len(voters) < s.p.Replicas:
		addLearner()
	case len(voters) > s.p.Replicas:
		victim := voters[s.rng.IntN(len(voters)-1)] // never the newest voter
		s.logf("remove %d (graceful)", victim)
		propose(qpb.ConfChange{Type: qpb.ConfRemove, ID: victim})
	case s.rollDue && s.chaos && s.settled(member, &c):
		s.rollDue, s.rolling = false, true
		addLearner()
	}
}

// applied reports whether cc's effect is visible in c.
func applied(c *qpb.Config, cc *qpb.ConfChange) bool {
	m, ok := c.Member(cc.ID)
	switch cc.Type {
	case qpb.ConfAddLearner:
		return ok || c.WasMember(cc.ID)
	case qpb.ConfPromote:
		return ok && !m.Learner || !ok && c.WasMember(cc.ID)
	case qpb.ConfRemove:
		return !ok
	}
	return true
}

// retireSafe lets removed replicas exit once their decommission gate holds.
func (s *Sim) retireSafe(member *replica, c *qpb.Config) {
	for _, id := range sortedIDs(s.reps) {
		if s.retired[id] {
			continue
		}
		if _, ok := c.Member(id); ok || !c.WasMember(id) {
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
}

// checkQuorumAlive flags a lost generation: a configuration that still
// governs slots has a majority of its voters destroyed. Memory-only
// replication cannot recover from that; the store would restart empty.
func (s *Sim) checkQuorumAlive(cs ...*qpb.Config) {
	for _, c := range cs {
		voters := c.Voters()
		live := 0
		for _, v := range voters {
			if r := s.reps[v]; r != nil && !r.dead {
				live++
			}
		}
		if len(voters) > 0 && live < len(voters)/2+1 {
			s.violate("QUORUM LOST: only %d of voters %v are alive; the generation is lost", live, voters)
			return
		}
	}
}
