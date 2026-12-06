package quepaxa

import (
	"slices"

	"github.com/zachaller/quepaxa-go/qpb"
)

// dedupState filters duplicate batches out of the decided log. Hedging can
// decide the same batch in two slots; only its first occurrence is applied.
// The state is a pure function of the decided prefix, so every replica makes
// identical choices. Within an incarnation an origin proposes every batch
// until it is applied, so each origin's floor advances; a batch from an
// older incarnation than one already applied is dropped (its origin
// restarted and never acknowledged it).
type dedupState struct {
	origins map[qpb.ReplicaID]*originState
}

type originState struct {
	incarnation uint64
	floor       uint64 // every seq < floor applied
	applied     map[uint64]struct{}
}

func newDedup(states []qpb.OriginState) *dedupState {
	d := &dedupState{origins: map[qpb.ReplicaID]*originState{}}
	for _, s := range states {
		o := &originState{incarnation: s.Incarnation, floor: s.Floor, applied: map[uint64]struct{}{}}
		for _, a := range s.Applied {
			o.applied[a] = struct{}{}
		}
		d.origins[s.Origin] = o
	}
	return d
}

// admit reports whether a batch should be applied, and records it.
func (d *dedupState) admit(id qpb.BatchID) bool {
	o := d.origins[id.Origin]
	if o == nil || id.Incarnation > o.incarnation {
		o = &originState{incarnation: id.Incarnation, floor: 1, applied: map[uint64]struct{}{}}
		d.origins[id.Origin] = o
	} else if id.Incarnation < o.incarnation {
		return false
	}
	if id.Seq < o.floor {
		return false
	}
	if _, dup := o.applied[id.Seq]; dup {
		return false
	}
	o.applied[id.Seq] = struct{}{}
	for {
		if _, ok := o.applied[o.floor]; !ok {
			break
		}
		delete(o.applied, o.floor)
		o.floor++
	}
	return true
}

// done reports whether a batch is already applied or can never be.
func (d *dedupState) done(id qpb.BatchID) bool {
	o := d.origins[id.Origin]
	if o == nil || id.Incarnation > o.incarnation {
		return false
	}
	if id.Incarnation < o.incarnation || id.Seq < o.floor {
		return true
	}
	_, ok := o.applied[id.Seq]
	return ok
}

func (d *dedupState) export() []qpb.OriginState {
	out := make([]qpb.OriginState, 0, len(d.origins))
	for _, id := range sortedKeys(d.origins) {
		o := d.origins[id]
		s := qpb.OriginState{Origin: id, Incarnation: o.incarnation, Floor: o.floor}
		if len(o.applied) > 0 {
			s.Applied = sortedKeys(o.applied)
		}
		out = append(out, s)
	}
	return out
}

type ordered interface {
	~uint64 | ~int | ~uint32
}

func sortedKeys[K ordered, V any](m map[K]V) []K {
	out := make([]K, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
