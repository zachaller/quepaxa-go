package membership

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

// A small-scope model of the reconciler against the real cluster.
//
// State: the record (and the previous record, for reconcilers acting on a
// stale read), the real configuration history with an "effective" flag
// for the newest one, the set of pending proposals (decided arbitrarily
// late, in any order, or lost), and which processes are alive. Actions:
//   - a new process registers; a process dies (its pod is deleted, which
//     certifies its death); a process asks to leave;
//   - a reconciler plans with the newest view or a lagging one, on the
//     current record or the previous one (a stale read: its record
//     updates fail the compare-and-swap, its proposals go through);
//   - a pending proposal is decided, or lost; the newest configuration
//     becomes effective;
//   - a process restarts the store under a new generation, if MayRestart.
//
// Invariants:
//   - the real voter set (newest and effective) is one of the record's
//     candidate voter sets;
//   - a restart happens only if neither the newest nor the effective real
//     configuration has a live quorum.

type mstate struct {
	rec, prev Record
	older     []Record     // records before prev (at most 2), for staler reads
	hist      []qpb.Config // real configuration history; the last is newest
	effIdx    int          // hist[effIdx] governs slots
	prevView  View         // the real view before the last change: a lagging member's
	pending   []qpb.ConfChange
	alive     map[qpb.ReplicaID]bool
	pods      map[qpb.ReplicaID]string
	kills     int
	regs      int
	leaves    int
}

type mlimits struct {
	regs, kills, leaves, pending int
}

func (s *mstate) clone() *mstate {
	c := *s
	c.rec, c.prev = s.rec.Clone(), s.prev.Clone()
	c.older = slices.Clone(s.older)
	c.hist = slices.Clone(s.hist)
	c.pending = slices.Clone(s.pending)
	c.alive = map[qpb.ReplicaID]bool{}
	for k, v := range s.alive {
		c.alive[k] = v
	}
	c.pods = map[qpb.ReplicaID]string{}
	for k, v := range s.pods {
		c.pods[k] = v
	}
	return &c
}

// setRecord replaces the record, keeping the old ones for stale reads.
func (s *mstate) setRecord(r Record) {
	s.older = append(s.older, s.prev)
	if len(s.older) > 2 {
		s.older = s.older[1:]
	}
	s.prev, s.rec = s.rec, r
}

func (s *mstate) newest() *qpb.Config { return &s.hist[len(s.hist)-1] }
func (s *mstate) effCfg() *qpb.Config { return &s.hist[s.effIdx] }
func (s *mstate) eff() bool           { return s.effIdx == len(s.hist)-1 }
func (s *mstate) view() View          { return View{Config: *s.newest(), Effective: *s.effCfg()} }

func (s *mstate) key() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s|%s|", s.rec.Encode(), s.prev.Encode())
	for _, o := range s.older {
		b.Write(o.Encode())
	}
	fmt.Fprintf(&b, "%s|%d|%s|%s|", s.newest(), len(s.hist)-1-s.effIdx, s.effCfg(), s.prevView.Config.String()+"/"+s.prevView.Effective.String())
	p := make([]string, len(s.pending))
	for i, cc := range s.pending {
		p[i] = fmt.Sprintf("%v%d", cc.Type, cc.ID)
	}
	sort.Strings(p)
	fmt.Fprintf(&b, "|%v|", p)
	var ids []int
	for id, a := range s.alive {
		if a {
			ids = append(ids, int(id))
		}
	}
	sort.Ints(ids)
	fmt.Fprintf(&b, "%v|%d%d%d", ids, s.kills, s.regs, s.leaves)
	return b.String()
}

func initialModel(target int) *mstate {
	s := &mstate{alive: map[qpb.ReplicaID]bool{}, pods: map[qpb.ReplicaID]string{}}
	s.rec = Record{Generation: 1, ClusterID: 1, NextID: qpb.ReplicaID(target + 1), Target: target, Formed: true}
	var c qpb.Config
	for i := 1; i <= target; i++ {
		id := qpb.ReplicaID(i)
		g := Reg{ID: id, PodName: fmt.Sprintf("p%d", i), PodUID: "u"}
		s.rec.Voters = append(s.rec.Voters, g)
		c.Members = append(c.Members, qpb.Member{ID: id})
		s.alive[id] = true
		s.pods[id] = g.PodName
	}
	c.MaxID = qpb.ReplicaID(target)
	s.hist = []qpb.Config{c}
	s.prevView = s.view()
	s.prev = s.rec.Clone()
	return s
}

// apply decides cc against the newest configuration, as the core does.
func applyChange(c qpb.Config, cc qpb.ConfChange) (qpb.Config, bool) {
	n := c.Clone()
	m, ok := n.Member(cc.ID)
	switch cc.Type {
	case qpb.ConfAddLearner:
		if cc.ID <= n.HighestID() {
			return c, false
		}
		n.Members = append(n.Members, qpb.Member{ID: cc.ID, Learner: true})
		slices.SortFunc(n.Members, func(a, b qpb.Member) int { return int(a.ID) - int(b.ID) })
		n.MaxID = cc.ID
	case qpb.ConfPromote:
		if !ok {
			return c, false
		}
		if !m.Learner {
			return c, false // no-op
		}
		for i := range n.Members {
			if n.Members[i].ID == cc.ID {
				n.Members[i].Learner = false
			}
		}
	case qpb.ConfRemove:
		if !ok {
			return c, false
		}
		n.MaxID = max(n.HighestID(), cc.ID)
		n.Members = slices.DeleteFunc(n.Members, func(x qpb.Member) bool { return x.ID == cc.ID })
	}
	return n, true
}

func voterKey(ids []qpb.ReplicaID) string {
	s := slices.Clone(ids)
	slices.Sort(s)
	return fmt.Sprint(s)
}

func regIDs(rs []Reg) []qpb.ReplicaID {
	var out []qpb.ReplicaID
	for _, g := range rs {
		out = append(out, g.ID)
	}
	return out
}

func (s *mstate) check() string {
	if err := s.rec.Validate(); err != nil {
		return err.Error()
	}
	sets := map[string]bool{}
	for _, set := range s.rec.VoterSets() {
		sets[voterKey(regIDs(set))] = true
	}
	for name, c := range map[string]*qpb.Config{"newest": s.newest(), "effective": s.effCfg()} {
		if k := voterKey(c.Voters()); !sets[k] {
			return fmt.Sprintf("real %s voters %s are not a candidate set of the record %s", name, k, s.rec.Encode())
		}
	}
	return ""
}

func liveQuorum(c *qpb.Config, alive map[qpb.ReplicaID]bool) bool {
	v := c.Voters()
	n := 0
	for _, id := range v {
		if alive[id] {
			n++
		}
	}
	return len(v) > 0 && n >= quorum(len(v))
}

func (s *mstate) facts(ready bool) *Facts {
	f := &Facts{Dead: map[qpb.ReplicaID]bool{}, Ready: map[qpb.ReplicaID]bool{}}
	for _, g := range s.rec.All() {
		if !s.alive[g.ID] {
			f.Dead[g.ID] = true
		}
		f.Ready[g.ID] = ready
	}
	for _, g := range append(s.prev.All(), olderRegs(s.older)...) {
		if !s.alive[g.ID] {
			f.Dead[g.ID] = true
		}
		f.Ready[g.ID] = ready
	}
	return f
}

type succ struct {
	what string
	s    *mstate
	// restart: the action restarts the store (checked, then the path ends).
	restart bool
}

func (s *mstate) successors(lim mlimits) []succ {
	var out []succ
	add := func(what string, n *mstate) { out = append(out, succ{what: what, s: n}) }
	// Processes.
	if s.regs < lim.regs {
		n := s.clone()
		r := n.rec.Clone()
		g := r.Register(Reg{PodName: fmt.Sprintf("j%d", r.NextID), PodUID: "u"})
		n.setRecord(r)
		n.alive[g.ID] = true
		n.pods[g.ID] = g.PodName
		n.regs++
		add(fmt.Sprintf("register %d", g.ID), n)
	}
	for _, g := range s.rec.All() {
		if s.alive[g.ID] && s.kills < lim.kills {
			n := s.clone()
			n.alive[g.ID] = false
			n.kills++
			add(fmt.Sprintf("kill %d", g.ID), n)
		}
		if s.alive[g.ID] && s.leaves < lim.leaves && !s.rec.IsLeaving(g.ID) {
			n := s.clone()
			r := n.rec.Clone()
			r.Leaving = append(r.Leaving, g.ID)
			n.setRecord(r)
			n.leaves++
			add(fmt.Sprintf("leave %d", g.ID), n)
		}
	}
	// Reconcilers: newest or lagging view; current or stale record; with
	// learners ready or not.
	views := []View{s.view(), s.prevView}
	recs := append([]Record{s.rec, s.prev}, s.older...)
	for vi, v := range views {
		for ri := range recs {
			stale := ri > 0
			for _, ready := range []bool{true, false} {
				rec := &recs[ri]
				a := Plan(rec, &v, s.facts(ready))
				switch {
				case a.Record != nil && !stale:
					n := s.clone()
					n.setRecord(*a.Record)
					add(fmt.Sprintf("plan(view %d): %v", vi, a), n)
				case a.Propose != nil && len(s.pending) < lim.pending:
					n := s.clone()
					n.pending = append(n.pending, *a.Propose)
					add(fmt.Sprintf("plan(view %d, record -%d): %v", vi, ri, a), n)
				}
			}
		}
	}
	// The real cluster.
	for i, cc := range s.pending {
		n := s.clone()
		n.pending = slices.Delete(n.pending, i, i+1)
		if c, ok := applyChange(*s.newest(), cc); ok {
			// The new configuration governs slots only after the α-window.
			n.prevView = s.view()
			n.hist = append(n.hist, c)
		}
		add(fmt.Sprintf("decide %v %d", cc.Type, cc.ID), n)
		m := s.clone()
		m.pending = slices.Delete(m.pending, i, i+1)
		add(fmt.Sprintf("lose %v %d", cc.Type, cc.ID), m)
	}
	if !s.eff() {
		n := s.clone()
		n.prevView = s.view()
		n.effIdx++
		add("effective", n)
	}
	// Restart.
	if MayRestart(&s.rec, s.facts(false).Dead) {
		out = append(out, succ{what: "restart", s: s, restart: true})
	}
	return out
}

func checkRestart(s *mstate) string {
	for i := s.effIdx; i < len(s.hist); i++ {
		if liveQuorum(&s.hist[i], s.alive) {
			return fmt.Sprintf("restart while real configuration %s (newest %s, effective %s) has a live quorum: alive %v", &s.hist[i], s.newest(), s.effCfg(), s.alive)
		}
	}
	return ""
}

// explore runs a depth-bounded search and returns the first violation.
func explore(t *testing.T, target, depth int, lim mlimits) (string, int) {
	seen := map[string]int{}
	var trail []string
	var violation string
	var dfs func(s *mstate, d int)
	dfs = func(s *mstate, d int) {
		if violation != "" {
			return
		}
		if v := s.check(); v != "" {
			violation = v + "\n  trace: " + strings.Join(trail, "\n         ")
			return
		}
		if d == 0 {
			return
		}
		k := s.key()
		if seen[k] >= d {
			return
		}
		seen[k] = d
		for _, x := range s.successors(lim) {
			trail = append(trail, x.what)
			if x.restart {
				if v := checkRestart(x.s); v != "" && violation == "" {
					violation = v + "\n  trace: " + strings.Join(trail, "\n         ")
				}
			} else {
				dfs(x.s, d-1)
			}
			trail = trail[:len(trail)-1]
			if violation != "" {
				return
			}
		}
	}
	dfs(initialModel(target), depth)
	return violation, len(seen)
}

func TestPlanModel(t *testing.T) {
	depth := 14
	if testing.Short() {
		depth = 8 // make membership-model runs the full depth
	}
	v, states := explore(t, 3, depth, mlimits{regs: 2, kills: 2, leaves: 1, pending: 2})
	t.Logf("explored %d states", states)
	if v != "" {
		t.Fatal(v)
	}
}

// TestPlanRandomWalks covers longer runs than the exhaustive search.
func TestPlanRandomWalks(t *testing.T) {
	walks := 3000
	if testing.Short() {
		walks = 100
	}
	lim := mlimits{regs: 6, kills: 3, leaves: 2, pending: 3}
	for w := 0; w < walks; w++ {
		rng := rand.New(rand.NewPCG(uint64(w), 9))
		s := initialModel(3 + 2*(w%2))
		var trail []string
		for step := 0; step < 200; step++ {
			if v := s.check(); v != "" {
				t.Fatalf("walk %d: %s\n  trace: %s", w, v, strings.Join(trail, "\n         "))
			}
			next := s.successors(lim)
			if len(next) == 0 {
				break
			}
			x := next[rng.IntN(len(next))]
			trail = append(trail, x.what)
			if x.restart {
				if v := checkRestart(x.s); v != "" {
					t.Fatalf("walk %d: %s\n  trace: %s", w, v, strings.Join(trail, "\n         "))
				}
				break
			}
			s = x.s
		}
	}
}

// TestPlanCanaries: each broken planner must be caught.
func TestPlanCanaries(t *testing.T) {
	for _, c := range []struct {
		name string
		bug  int
	}{{"abandon-intent", bugAbandonIntent}, {"finalize-before-effective", bugFinalizeEarly}, {"second-uncertain", bugSecondUncertain}} {
		t.Run(c.name, func(t *testing.T) {
			planBug = c.bug
			defer func() { planBug = 0 }()
			depth := 14
			if testing.Short() {
				depth = 12
			}
			v, states := explore(t, 3, depth, mlimits{regs: 2, kills: 2, leaves: 1, pending: 2})
			if v == "" {
				t.Fatalf("canary not caught in %d states", states)
			}
			t.Logf("caught: %s", strings.SplitN(v, "\n", 2)[0])
		})
	}
}

func olderRegs(rs []Record) []Reg {
	var out []Reg
	for i := range rs {
		out = append(out, rs[i].All()...)
	}
	return out
}

// TestPlanConverges: after arbitrary faults stop, a fair reconciler
// reaches a settled record with the target number of live voters, if
// enough live members are registered.
func TestPlanConverges(t *testing.T) {
	walks := 2000
	if testing.Short() {
		walks = 100
	}
	lim := mlimits{regs: 5, kills: 2, leaves: 1, pending: 2}
	for w := 0; w < walks; w++ {
		rng := rand.New(rand.NewPCG(uint64(w), 11))
		target := 3 + 2*(w%2)
		s := initialModel(target)
		var trail []string
		for step := 0; step < rng.IntN(60); step++ {
			next := s.successors(lim)
			x := next[rng.IntN(len(next))]
			if x.restart {
				continue
			}
			trail = append(trail, x.what)
			s = x.s
		}
		if MayRestart(&s.rec, s.facts(false).Dead) {
			continue // the generation is lost; nothing to converge
		}
		// Fair, fault-free reconciliation; dead leavers' pods are gone, and
		// enough new processes register to reach the target.
		for i := 0; i < 400; i++ {
			for len(s.pending) > 0 {
				c, ok := applyChange(*s.newest(), s.pending[0])
				s.pending = s.pending[1:]
				if ok {
					s.prevView = s.view()
					s.hist = append(s.hist, c)
				}
			}
			s.effIdx = len(s.hist) - 1
			liveRegs := 0
			for _, g := range s.rec.All() {
				if s.alive[g.ID] && !s.rec.IsLeaving(g.ID) {
					liveRegs++
				}
			}
			if liveRegs < target {
				r := s.rec.Clone()
				g := r.Register(Reg{PodName: fmt.Sprintf("j%d", r.NextID), PodUID: "u"})
				s.alive[g.ID] = true
				s.setRecord(r)
			}
			// Leavers whose removal is effective exit.
			for _, id := range s.rec.Leaving {
				if _, ok := s.newest().Member(id); !ok {
					s.alive[id] = false
				}
			}
			v := s.view()
			a := Plan(&s.rec, &v, s.facts(true))
			trail = append(trail, "fair: "+a.String())
			switch {
			case a.Record != nil:
				s.setRecord(*a.Record)
			case a.Propose != nil:
				s.pending = append(s.pending, *a.Propose)
			default:
				if Settled(&s.rec, &View{Config: v.Config, Effective: v.Effective, Settled: true}) {
					live := 0
					for _, g := range s.rec.Voters {
						if s.alive[g.ID] {
							live++
						}
					}
					if live != target || len(s.rec.Voters) != target {
						t.Fatalf("walk %d: settled with %d live of %d voters", w, live, len(s.rec.Voters))
					}
					goto next
				}
			}
			if v := s.check(); v != "" {
				t.Fatalf("walk %d: %s", w, v)
			}
		}
		t.Fatalf("walk %d: did not settle: record %s config %s\n  trace: %s", w, s.rec.Encode(), s.newest(), strings.Join(trail[max(0, len(trail)-30):], "\n         "))
	next:
	}
}
