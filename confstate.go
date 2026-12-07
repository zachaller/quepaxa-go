package quepaxa

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/zachaller/quepaxa-go/qpb"
)

// confHistory maps slots to the configuration governing them. Under the
// α-window rule, a change decided at slot i governs slots >= i+α, so
// config(k) depends only on decisions at slots <= k-α.
type confHistory struct {
	entries []qpb.ConfigAt // ascending by Effective
	// removedAt records the first slot not governed by a config containing
	// each removed member, while known.
	removedAt map[qpb.ReplicaID]uint64
}

func newConfHistory(entries []qpb.ConfigAt) *confHistory {
	h := &confHistory{removedAt: map[qpb.ReplicaID]uint64{}}
	for _, e := range entries {
		h.entries = append(h.entries, qpb.ConfigAt{Effective: e.Effective, Config: e.Config.Clone()})
	}
	for i := 1; i < len(h.entries); i++ {
		h.noteRemovals(&h.entries[i-1].Config, &h.entries[i])
	}
	return h
}

func (h *confHistory) empty() bool { return len(h.entries) == 0 }

// at returns the configuration governing slot k. The caller must know that
// every change that could govern k has been derived.
func (h *confHistory) at(k uint64) *qpb.Config {
	i, _ := slices.BinarySearchFunc(h.entries, k+1, func(e qpb.ConfigAt, t uint64) int { return cmp.Compare(e.Effective, t) })
	if i == 0 {
		return &h.entries[0].Config
	}
	return &h.entries[i-1].Config
}

// latest returns the newest decided configuration (possibly not yet effective).
func (h *confHistory) latest() *qpb.Config { return &h.entries[len(h.entries)-1].Config }

// latestEffective returns the first slot governed by the newest decided
// configuration.
func (h *confHistory) latestEffective() uint64 { return h.entries[len(h.entries)-1].Effective }

func (h *confHistory) alpha() uint64 { return h.entries[0].Config.Params.Alpha }

// Errors returned for rejected configuration changes.
var (
	ErrConfMember    = errors.New("replica is already a member")
	ErrConfNotMember = errors.New("replica is not a member")
	ErrConfIDReused  = errors.New("replica ID is not above every ID ever used, and IDs are never reused")
	ErrConfLastVoter = errors.New("cannot remove the last voter")
	ErrConfState     = errors.New("change does not apply in the current state")
	ErrConfBadOrder  = errors.New("hedge order must list every voter exactly once")
	ErrConfStale     = errors.New("hedge order epoch is not newer than the current one")
)

// apply validates cc against the newest configuration and, if accepted,
// records the new configuration as effective from slot+α.
func (h *confHistory) apply(slot uint64, cc qpb.ConfChange) (uint64, error) {
	cur := h.latest()
	next := cur.Clone()
	switch cc.Type {
	case qpb.ConfAddLearner:
		if cc.ID == qpb.None {
			return 0, fmt.Errorf("%w: ID 0", ErrConfState)
		}
		if _, ok := next.Member(cc.ID); ok {
			return 0, ErrConfMember
		}
		if cc.ID <= next.HighestID() {
			return 0, fmt.Errorf("%w: %d <= %d", ErrConfIDReused, cc.ID, next.HighestID())
		}
		next.Members = append(next.Members, qpb.Member{ID: cc.ID, UUID: cc.UUID, Learner: true, Context: slices.Clone(cc.Context)})
		sortMembers(next.Members)
	case qpb.ConfPromote:
		i := memberIndex(next.Members, cc.ID)
		if i < 0 {
			return 0, ErrConfNotMember
		}
		if !next.Members[i].Learner {
			return 0, fmt.Errorf("%w: already a voter", ErrConfState)
		}
		next.Members[i].Learner = false
		next.HedgeOrder = append(next.HedgeOrder, cc.ID)
	case qpb.ConfRemove:
		i := memberIndex(next.Members, cc.ID)
		if i < 0 {
			return 0, ErrConfNotMember
		}
		if !next.Members[i].Learner && len(next.HedgeOrder) == 1 {
			return 0, ErrConfLastVoter
		}
		next.Members = slices.Delete(next.Members, i, i+1)
		next.HedgeOrder = slices.DeleteFunc(next.HedgeOrder, func(id qpb.ReplicaID) bool { return id == cc.ID })
	case qpb.ConfBindUUID:
		i := memberIndex(next.Members, cc.ID)
		if i < 0 {
			return 0, ErrConfNotMember
		}
		if next.Members[i].UUID != 0 || cc.UUID == 0 {
			return 0, fmt.Errorf("%w: UUID already bound", ErrConfState)
		}
		next.Members[i].UUID = cc.UUID
	case qpb.ConfSetHedgeOrder:
		if cc.Epoch <= next.HedgeEpoch {
			return 0, ErrConfStale
		}
		if !isPermutation(cc.Order, next.Voters()) {
			return 0, ErrConfBadOrder
		}
		next.HedgeOrder = slices.Clone(cc.Order)
		next.HedgeEpoch = cc.Epoch
	default:
		return 0, fmt.Errorf("%w: unknown change type %d", ErrConfState, cc.Type)
	}
	// The high-water mark only grows: it covers every member of cur and next,
	// so a removed member's ID can never be added again.
	next.MaxID = max(cur.HighestID(), next.HighestID())
	eff := slot + h.alpha()
	last := &h.entries[len(h.entries)-1]
	if last.Effective == eff {
		prev := &h.entries[0].Config
		if len(h.entries) > 1 {
			prev = &h.entries[len(h.entries)-2].Config
		}
		last.Config = next
		h.noteRemovals(prev, last)
	} else {
		h.entries = append(h.entries, qpb.ConfigAt{Effective: eff, Config: next})
		h.noteRemovals(cur, &h.entries[len(h.entries)-1])
	}
	return eff, nil
}

func (h *confHistory) noteRemovals(prev *qpb.Config, next *qpb.ConfigAt) {
	for _, m := range prev.Members {
		if _, ok := next.Config.Member(m.ID); !ok {
			if _, seen := h.removedAt[m.ID]; !seen {
				h.removedAt[m.ID] = next.Effective
			}
		}
	}
}

// export returns the history needed to answer at(k) for every k >= from.
func (h *confHistory) export(from uint64) []qpb.ConfigAt {
	start := 0
	for i := range h.entries {
		if h.entries[i].Effective <= from {
			start = i
		}
	}
	out := make([]qpb.ConfigAt, 0, len(h.entries)-start)
	for _, e := range h.entries[start:] {
		out = append(out, qpb.ConfigAt{Effective: e.Effective, Config: e.Config.Clone()})
	}
	return out
}

// prune drops configurations that cannot govern any slot >= from.
//
// It also forgets removals that took effect at or before the oldest kept
// configuration. removalEffective then answers with that configuration's
// first slot, which is no earlier than the true one, so decisions based on it
// stay conservative; and removedAt stays bounded by the kept history.
func (h *confHistory) prune(from uint64) {
	start := 0
	for i := range h.entries {
		if h.entries[i].Effective <= from {
			start = i
		}
	}
	if start > 0 {
		h.entries = slices.Delete(h.entries, 0, start)
	}
	for id, e := range h.removedAt {
		if e <= h.entries[0].Effective {
			delete(h.removedAt, id)
		}
	}
}

// removalEffective returns the first slot not governed by a configuration
// containing id, for a replica that was a member and has been removed. For a
// removal older than the kept history it returns the oldest kept
// configuration's first slot, which is at or after the true one.
func (h *confHistory) removalEffective(id qpb.ReplicaID) (uint64, bool) {
	if !h.latest().WasMember(id) {
		return 0, false
	}
	if e, ok := h.removedAt[id]; ok {
		return e, true
	}
	return h.entries[0].Effective, true
}

func memberIndex(ms []qpb.Member, id qpb.ReplicaID) int {
	for i := range ms {
		if ms[i].ID == id {
			return i
		}
	}
	return -1
}

func sortMembers(ms []qpb.Member) {
	slices.SortFunc(ms, func(a, b qpb.Member) int { return cmp.Compare(a.ID, b.ID) })
}

// hedgeOrder returns the hedging order for slot k under configuration c.
func hedgeOrder(c *qpb.Config, k uint64) []qpb.ReplicaID {
	order := c.HedgeOrder
	n := uint64(len(order))
	if n == 0 || c.Params.EpochLength == 0 {
		return order
	}
	epoch := (k - 1) / c.Params.EpochLength
	switch c.Params.Policy {
	case qpb.PolicyRoundRobin:
		return rotate(order, epoch%n)
	case qpb.PolicyAdaptive:
		if c.HedgeEpoch == 0 {
			return rotate(order, epoch%n)
		}
	}
	return order
}

func rotate(order []qpb.ReplicaID, by uint64) []qpb.ReplicaID {
	if by == 0 {
		return order
	}
	out := make([]qpb.ReplicaID, 0, len(order))
	out = append(out, order[by:]...)
	return append(out, order[:by]...)
}
