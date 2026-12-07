package sim

import (
	"github.com/zachaller/quepaxa-go/membership"
	"github.com/zachaller/quepaxa-go/qpb"
)

// Ephemeral mode models memory-only members (Profile.Ephemeral): a crash
// destroys a replica for good, and the membership package's planner
// repairs the cluster with new members under fresh IDs, the way a
// Deployment replaces pods:
//
//   - a dead member of the latest configuration is removed first, then a
//     replacement is added as a learner and promoted once caught up;
//   - with ChurnEveryMs, a healthy cluster is also rolled: an old voter
//     asks to leave, a new learner is promoted, and the leaver is removed
//     and waits for its decommission gate before it exits.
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

// supervise runs every 100ms in ephemeral mode. It plays the platform and
// the reconciler of the membership package: processes register in a
// cluster record (a new replica starts whenever fewer than Replicas live
// registrations remain, the way a Deployment replaces pods), and the real
// membership.Plan decides every change from the record, a member's view
// and the facts (dead replicas, ready learners). A rolling replacement
// marks an old voter as leaving; the planner replaces it first.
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
	live := 0
	for _, g := range s.rec.All() {
		if r := s.reps[g.ID]; r != nil && !r.dead && !s.rec.IsLeaving(g.ID) {
			live++
		}
	}
	if live < s.p.Replicas {
		s.register()
	}
	if s.rollDue && s.chaos && s.settled(member, &c) && s.rec.Uncertain == nil && len(s.rec.Leaving) == 0 {
		s.rollDue = false
		voters := s.rec.Voters
		victim := voters[s.rng.IntN(len(voters))].ID
		s.logf("graceful leave of %d", victim)
		s.rec.Leaving = append(s.rec.Leaving, victim)
		s.stats.Churns++
		s.register() // the surge pod
	}
	facts := &membership.Facts{Dead: map[qpb.ReplicaID]bool{}, Ready: map[qpb.ReplicaID]bool{}}
	for _, g := range s.rec.All() {
		if r := s.reps[g.ID]; r == nil || r.dead {
			facts.Dead[g.ID] = true
		}
		facts.Ready[g.ID] = member.rn.LearnerReady(g.ID, 4) == nil
	}
	view := &membership.View{Config: c, Effective: st.Effective, Settled: st.Settled}
	for i := 0; i < 8; i++ {
		a := membership.Plan(&s.rec, view, facts)
		switch {
		case a.Record != nil:
			s.logf("record: %s", a.Why)
			s.rec = *a.Record
			continue
		case a.Propose != nil:
			cc := *a.Propose
			if p := s.pending; p != nil && p.Type == cc.Type && p.ID == cc.ID && s.now < s.pendingAt+1_000 {
				return // proposed recently; give it time to decide
			}
			s.pending, s.pendingAt = &cc, s.now
			s.logf("propose %v %d (%s)", cc.Type, cc.ID, a.Why)
			s.guard(member, func() { _, _ = member.rn.ProposeConfChange(cc) })
			s.drain(member)
		}
		return
	}
}

// register starts a new process: a fresh replica with the record's next
// ID, registered as a joiner.
func (s *Sim) register() {
	g := s.rec.Register(membership.Reg{PodName: "pod", PodUID: "uid"})
	if g.ID >= s.nextID {
		s.nextID = g.ID + 1
	}
	r := newReplica(s, g.ID)
	s.rec.Joiners[len(s.rec.Joiners)-1].UUID = r.uuid
	s.reps[g.ID] = r
	s.logf("register %d", g.ID)
	s.start(r)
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
