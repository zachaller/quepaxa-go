package membership

import (
	"fmt"
	"slices"

	"github.com/zachaller/quepaxa-go/qpb"
)

// View is a member's view of the real cluster.
type View struct {
	// Config is the newest decided configuration; Effective governs the
	// next slot. They differ while a change is inside the α-window.
	Config    qpb.Config
	Effective qpb.Config
	// Settled: the newest configuration governs, all its voters are alive
	// and a majority of them hold every slot before it.
	Settled bool
}

func (v *View) effective() bool { return v.Config.String() == v.Effective.String() }

// Facts are what the reconciler learned from the platform and the member.
type Facts struct {
	// Dead holds the registrations with a death certificate.
	Dead map[qpb.ReplicaID]bool
	// Ready holds the learners caught up enough to be promoted.
	Ready map[qpb.ReplicaID]bool
}

// Action is one reconciliation step. At most one field is set.
type Action struct {
	// Record: store this record (compare-and-swap), then plan again.
	Record *Record
	// Propose: propose this configuration change. Its outcome is learned
	// by planning again later.
	Propose *qpb.ConfChange
	// Wait: nothing to do until the view or the record changes.
	Wait bool
	// Why explains the action, for logs.
	Why string
}

func (a Action) String() string {
	switch {
	case a.Record != nil:
		return "record: " + a.Why
	case a.Propose != nil:
		return fmt.Sprintf("propose %v %d: %s", a.Propose.Type, a.Propose.ID, a.Why)
	case a.Wait:
		return "wait: " + a.Why
	}
	return "idle"
}

func update(r *Record, why string) Action { return Action{Record: r, Why: why} }
func propose(cc qpb.ConfChange, why string) Action {
	return Action{Propose: &cc, Why: why}
}
func wait(why string, args ...any) Action { return Action{Wait: true, Why: fmt.Sprintf(why, args...)} }

// Plan returns the next reconciliation step for record rec, given a
// member's view of the real cluster and the facts. It is a pure function;
// a reconciler applies its action and plans again.
//
// The rules, in order:
//  1. Bring the record up to date with changes seen applied and effective.
//     A view that is behind the record (it lacks something the record
//     already reflects) waits.
//  2. Mark the record formed once the voters first reach the target.
//  3. While a change is not yet effective, wait: one change at a time.
//  4. An uncertain change is re-proposed (a Promote of a dead member
//     becomes a Remove of the same member, the only allowed turn). Every
//     Promote and every Remove is proposed only under such an intent; only
//     AddLearner, which a stale proposal cannot misapply (IDs are never
//     reused), is proposed without one.
//  5. A dead voter is removed first (moved to Uncertain, then proposed),
//     before any replacement is added: adding first passes through an
//     even-sized configuration in which the newcomer is in every quorum.
//  6. Dead learners and orphan learners are removed; dead joiners dropped.
//  7. A leaving voter is replaced first: a ready learner is promoted, then
//     the leaver removed. With no learner coming, the voters shrink, as
//     long as one voter that is not leaving remains.
//  8. Extra voters are removed; missing voters are promoted from ready
//     learners; the first joiner is added as a learner.
//
// planBug selects a deliberately broken planner for the model tests.
var planBug int

const (
	bugAbandonIntent   = 1 // drop a dead member's promotion instead of turning it into a removal
	bugFinalizeEarly   = 2 // finalize a promotion before it is effective
	bugSecondUncertain = 3 // start a dead-voter removal while a promotion is uncertain
)

func Plan(rec *Record, v *View, f *Facts) Action {
	r := rec.Clone()
	latest := &v.Config
	if len(latest.Members) == 0 {
		return wait("no configuration known yet")
	}
	isMember := func(id qpb.ReplicaID) (qpb.Member, bool) { return latest.Member(id) }
	known := func(id qpb.ReplicaID) bool { return id <= latest.HighestID() }
	eff := v.effective()

	// 1. Catch the record up with reality.
	for _, g := range r.Voters {
		m, ok := isMember(g.ID)
		if !ok || m.Learner {
			return wait("view is behind the record (voter %d)", g.ID)
		}
	}
	if u := r.Uncertain; u != nil {
		m, ok := isMember(u.Reg.ID)
		switch {
		case !known(u.Reg.ID):
			return wait("view is behind the record (uncertain %d)", u.Reg.ID)
		case u.Phase == Promoting && ok && !m.Learner && (eff || planBug == bugFinalizeEarly):
			r.Voters = append(r.Voters, u.Reg)
			r.Uncertain = nil
			return update(&r, fmt.Sprintf("promotion of %d is effective", u.Reg.ID))
		case !ok && eff:
			r.drop(u.Reg.ID)
			return update(&r, fmt.Sprintf("removal of %d is effective", u.Reg.ID))
		}
	}
	for _, g := range r.Joiners {
		if _, ok := isMember(g.ID); ok {
			r.drop(g.ID)
			r.Learners = append(r.Learners, g)
			slices.SortFunc(r.Learners, func(a, b Reg) int { return int(a.ID) - int(b.ID) })
			return update(&r, fmt.Sprintf("joiner %d is a learner", g.ID))
		}
		if known(g.ID) {
			r.drop(g.ID)
			return update(&r, fmt.Sprintf("joiner %d can no longer be added", g.ID))
		}
	}
	for _, g := range r.Learners {
		if !known(g.ID) {
			return wait("view is behind the record (learner %d)", g.ID)
		}
		if m, ok := isMember(g.ID); !ok {
			r.drop(g.ID)
			return update(&r, fmt.Sprintf("learner %d was removed", g.ID))
		} else if !m.Learner {
			return wait("learner %d is a voter, but no promotion is uncertain", g.ID)
		}
	}
	inRecord := map[qpb.ReplicaID]bool{}
	for _, g := range r.All() {
		inRecord[g.ID] = true
	}
	for _, m := range latest.Members {
		if !m.Learner && !inRecord[m.ID] {
			return wait("real voter %d is not in the record", m.ID)
		}
	}

	// 2. Formed.
	if !r.Formed && len(r.Voters) >= r.Target && r.Uncertain == nil {
		r.Formed = true
		return update(&r, "voters reached the target")
	}

	// 3. One change at a time.
	if !eff {
		return wait("the last change is not effective yet")
	}

	// 4. The uncertain change.
	if u := r.Uncertain; u != nil && planBug == bugSecondUncertain && u.Phase == Promoting {
		for _, g := range r.Voters {
			if f.Dead[g.ID] && len(r.Voters) > 1 {
				r.Learners = append(r.Learners, u.Reg)
				return removeMember(&r, g, "dead voter (canary)")
			}
		}
	}
	if u := r.Uncertain; u != nil {
		switch {
		case u.Phase == Promoting && f.Dead[u.Reg.ID] && planBug == bugAbandonIntent:
			r.drop(u.Reg.ID)
			return update(&r, "promotion abandoned (canary)")
		case u.Phase == Promoting && f.Dead[u.Reg.ID]:
			r.Uncertain.Phase = Removing
			return update(&r, fmt.Sprintf("promotion of %d abandoned: it died", u.Reg.ID))
		case u.Phase == Promoting:
			return propose(qpb.ConfChange{Type: qpb.ConfPromote, ID: u.Reg.ID}, "uncertain promotion")
		default:
			return propose(qpb.ConfChange{Type: qpb.ConfRemove, ID: u.Reg.ID}, "uncertain removal")
		}
	}

	// 5. Dead voters, removed first.
	if len(r.Voters) > 1 {
		for _, g := range r.Voters {
			if f.Dead[g.ID] {
				return removeMember(&r, g, "dead voter")
			}
		}
	}

	// 6. Dead or orphan learners; dead joiners. A learner is removed under
	// a Removing intent too: a reconciler acting on a stale record must not
	// be able to remove a learner that has since been promoted.
	for _, g := range r.Learners {
		if f.Dead[g.ID] {
			return removeMember(&r, g, "dead learner")
		}
	}
	for _, m := range latest.Members {
		if m.Learner && !inRecord[m.ID] {
			return removeMember(&r, Reg{ID: m.ID}, "learner not in the record")
		}
	}
	for _, g := range r.Joiners {
		if f.Dead[g.ID] || r.IsLeaving(g.ID) {
			r.drop(g.ID)
			return update(&r, fmt.Sprintf("joiner %d is gone", g.ID))
		}
	}

	live := func(g Reg) bool { return !f.Dead[g.ID] && !r.IsLeaving(g.ID) }
	var readyLearner *Reg
	pendingLearner := false
	for i, g := range r.Learners {
		if !live(g) {
			continue
		}
		pendingLearner = true
		if f.Ready[g.ID] && readyLearner == nil {
			readyLearner = &r.Learners[i]
		}
	}
	liveJoiner := len(r.Joiners) > 0

	// 7. Leaving members.
	for _, g := range r.Learners {
		if r.IsLeaving(g.ID) {
			return removeMember(&r, g, "leaving learner")
		}
	}
	var staying []Reg
	var leaver *Reg
	for i, g := range r.Voters {
		if r.IsLeaving(g.ID) {
			if leaver == nil {
				leaver = &r.Voters[i]
			}
		} else {
			staying = append(staying, g)
		}
	}
	if leaver != nil {
		switch {
		case len(staying) >= r.Target:
			return removeMember(&r, *leaver, "leaving voter, replaced")
		case readyLearner != nil:
			return promote(&r, *readyLearner, "replacing a leaving voter")
		case pendingLearner:
			return wait("a learner is catching up to replace leaving voter %d", leaver.ID)
		case liveJoiner:
			// Fall through: add the joiner as a learner first.
		case len(staying) >= 1:
			return removeMember(&r, *leaver, "leaving voter, no replacement: shrink")
		default:
			return wait("leaving voter %d is the last voter", leaver.ID)
		}
	}

	// 8. Voter count, then joiners.
	switch {
	case leaver == nil && len(r.Voters) > r.Target:
		return removeMember(&r, r.Voters[0], "more voters than the target")
	case len(r.Voters) < r.Target && readyLearner != nil:
		return promote(&r, *readyLearner, "fewer voters than the target")
	}
	if liveJoiner {
		g := r.Joiners[0]
		return propose(qpb.ConfChange{Type: qpb.ConfAddLearner, ID: g.ID, UUID: g.UUID, Context: []byte(g.Addr)}, "first joiner")
	}
	return Action{}
}

// removeMember records the intent to remove g (a voter or a learner).
func removeMember(r *Record, g Reg, why string) Action {
	leaving := r.IsLeaving(g.ID)
	r.drop(g.ID)
	if leaving {
		r.Leaving = append(r.Leaving, g.ID) // until the removal is effective
	}
	r.Uncertain = &Uncertain{Reg: g, Phase: Removing}
	return update(r, fmt.Sprintf("%s %d", why, g.ID))
}

func promote(r *Record, g Reg, why string) Action {
	r.drop(g.ID)
	r.Uncertain = &Uncertain{Reg: g, Phase: Promoting}
	return update(r, fmt.Sprintf("%s: promote %d", why, g.ID))
}

// Settled reports whether the cluster has absorbed every change: the
// record is formed with no uncertain change, nobody leaving or joining
// pending, and the member's view is settled. Pods turn ready only then.
func Settled(rec *Record, v *View) bool {
	return rec.Formed && rec.Uncertain == nil && len(rec.Leaving) == 0 && len(rec.Voters) >= rec.Target && v.Settled && v.effective()
}
