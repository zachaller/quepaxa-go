// Package membership runs memory-only members as short-lived processes,
// such as the pods of a Kubernetes Deployment, with no operator steps.
//
// A cluster record, kept on the platform and changed only by
// compare-and-swap, registers every process and mirrors the cluster's real
// voter set. Each process start is a new member with a fresh ID. A reconciler
// adds, promotes and removes members one change at a time, following an
// intent discipline that keeps the record's view of the real voter set
// exact; and if a majority of the voters is provably gone, a process
// restarts the store, empty, under a new generation.
//
// The package is platform-neutral: Platform abstracts the record store and
// pod facts. The kube module implements it with client-go.
package membership

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/zachaller/quepaxa-go/qpb"
)

// Reg registers one process (one member incarnation).
type Reg struct {
	ID      qpb.ReplicaID `json:"id"`
	UUID    uint64        `json:"uuid"`
	PodName string        `json:"pod"`
	PodUID  string        `json:"podUID"`
	Addr    string        `json:"addr"`
}

// Phase is the kind of an uncertain change.
type Phase string

// Phases of an uncertain change.
const (
	Promoting Phase = "promoting"
	Removing  Phase = "removing"
)

// Uncertain is a change that has been, or may have been, proposed but is
// not yet known to be applied and effective: the promotion of a learner,
// or the removal of a voter or a learner. The real voter set is Voters, or
// Voters plus Reg; Reg is in neither Voters nor Learners.
type Uncertain struct {
	Reg   Reg   `json:"reg"`
	Phase Phase `json:"phase"`
}

// Record is the cluster record.
//
// Invariants (checked by Validate):
//   - IDs are unique across Voters, Uncertain, Learners and Joiners, and
//     below NextID; Joiners are in ascending ID order;
//   - Leaving names registered members only.
//
// Intent discipline (kept by Plan): a Promote or Remove of a voter is
// proposed only while Uncertain names it; Uncertain is cleared only once a
// member sees the change applied and effective; a Promoting intent may only
// turn into Removing of the same member. So the real voter set is always
// Voters or Voters ∪ {Uncertain.Reg}.
type Record struct {
	Generation uint64          `json:"generation"`
	ClusterID  uint64          `json:"clusterID"`
	NextID     qpb.ReplicaID   `json:"nextID"`
	Target     int             `json:"target"`
	Formed     bool            `json:"formed"`
	Voters     []Reg           `json:"voters"`
	Uncertain  *Uncertain      `json:"uncertain,omitempty"`
	Learners   []Reg           `json:"learners,omitempty"`
	Joiners    []Reg           `json:"joiners,omitempty"`
	Leaving    []qpb.ReplicaID `json:"leaving,omitempty"`
}

// Epoch identifies one incarnation of the store. A new generation (or a
// record recreated from scratch, which draws a new cluster ID) starts
// empty: callers that cache what they read must drop it when the epoch
// changes.
type Epoch struct {
	Generation uint64
	ClusterID  uint64
}

// Epoch returns the record's epoch.
func (r *Record) Epoch() Epoch { return Epoch{r.Generation, r.ClusterID} }

// Clone returns a deep copy.
func (r *Record) Clone() Record {
	c := *r
	c.Voters = slices.Clone(r.Voters)
	c.Learners = slices.Clone(r.Learners)
	c.Joiners = slices.Clone(r.Joiners)
	c.Leaving = slices.Clone(r.Leaving)
	if r.Uncertain != nil {
		u := *r.Uncertain
		c.Uncertain = &u
	}
	return c
}

// Encode serialises the record.
func (r *Record) Encode() []byte {
	b, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	return b
}

// DecodeRecord parses and validates a record.
func DecodeRecord(b []byte) (Record, error) {
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return Record{}, fmt.Errorf("membership: decoding record: %w", err)
	}
	if err := r.Validate(); err != nil {
		return Record{}, err
	}
	return r, nil
}

// Validate checks the record's invariants.
func (r *Record) Validate() error {
	seen := map[qpb.ReplicaID]bool{}
	check := func(g Reg) error {
		if g.ID == 0 || g.ID >= r.NextID {
			return fmt.Errorf("membership: record: ID %d outside [1, %d)", g.ID, r.NextID)
		}
		if seen[g.ID] {
			return fmt.Errorf("membership: record: ID %d registered twice", g.ID)
		}
		seen[g.ID] = true
		return nil
	}
	for _, g := range r.All() {
		if err := check(g); err != nil {
			return err
		}
	}
	for i := 1; i < len(r.Joiners); i++ {
		if r.Joiners[i-1].ID >= r.Joiners[i].ID {
			return fmt.Errorf("membership: record: joiners out of order")
		}
	}
	for _, id := range r.Leaving {
		if !seen[id] {
			return fmt.Errorf("membership: record: leaving member %d is not registered", id)
		}
	}
	if r.Uncertain != nil && r.Uncertain.Phase != Promoting && r.Uncertain.Phase != Removing {
		return fmt.Errorf("membership: record: bad phase %q", r.Uncertain.Phase)
	}
	if r.Target < 1 {
		return fmt.Errorf("membership: record: target %d", r.Target)
	}
	return nil
}

// All returns every registration: voters, uncertain, learners, joiners.
func (r *Record) All() []Reg {
	out := slices.Clone(r.Voters)
	if r.Uncertain != nil {
		out = append(out, r.Uncertain.Reg)
	}
	out = append(out, r.Learners...)
	return append(out, r.Joiners...)
}

// Find returns the registration of id.
func (r *Record) Find(id qpb.ReplicaID) (Reg, bool) {
	for _, g := range r.All() {
		if g.ID == id {
			return g, true
		}
	}
	return Reg{}, false
}

// IsLeaving reports whether id asked to leave.
func (r *Record) IsLeaving(id qpb.ReplicaID) bool { return slices.Contains(r.Leaving, id) }

// VoterSets returns the candidate real voter sets: Voters, and Voters plus
// the uncertain member.
func (r *Record) VoterSets() [][]Reg {
	sets := [][]Reg{slices.Clone(r.Voters)}
	if r.Uncertain != nil {
		sets = append(sets, append(slices.Clone(r.Voters), r.Uncertain.Reg))
	}
	return sets
}

// drop removes id from every list (and Leaving).
func (r *Record) drop(id qpb.ReplicaID) {
	del := func(s []Reg) []Reg { return slices.DeleteFunc(s, func(g Reg) bool { return g.ID == id }) }
	r.Voters, r.Learners, r.Joiners = del(r.Voters), del(r.Learners), del(r.Joiners)
	if r.Uncertain != nil && r.Uncertain.Reg.ID == id {
		r.Uncertain = nil
	}
	r.Leaving = slices.DeleteFunc(r.Leaving, func(x qpb.ReplicaID) bool { return x == id })
}

// Register appends a new joiner with the next ID and returns its
// registration.
func (r *Record) Register(g Reg) Reg {
	g.ID = r.NextID
	r.NextID++
	r.Joiners = append(r.Joiners, g)
	return g
}

// NewRecord returns the record of a new generation whose sole voter is
// self (which receives the first ID of the generation).
func NewRecord(prev *Record, clusterID uint64, target int, self Reg) (Record, Reg) {
	r := Record{Generation: 1, ClusterID: clusterID, NextID: 1, Target: target}
	if prev != nil {
		r.Generation = prev.Generation + 1
		r.NextID = prev.NextID // IDs stay unique across generations
	}
	self.ID = r.NextID
	r.NextID++
	r.Voters = []Reg{self}
	r.Formed = target <= 1
	return r, self
}
