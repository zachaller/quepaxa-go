// Package qpb defines the data types exchanged between QuePaxa replicas and
// persisted by them, together with a compact, versioned binary encoding.
//
// The package has no dependencies outside the standard library. Every type
// that crosses a process boundary has a Marshal/Unmarshal pair in codec.go;
// decoding never panics on malformed input.
package qpb

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
)

// ReplicaID identifies a replica. IDs are never reused within a cluster.
type ReplicaID uint64

// None is the zero ReplicaID; it never names a replica.
const None ReplicaID = 0

// MaxPriority is the reserved top priority H. Only the designated leader of a
// slot may use it, and only at step 4 (the first phase of round 1).
const MaxPriority uint64 = math.MaxUint64

// FirstStep is the first step of a consensus instance: round 1, phase 0.
const FirstStep uint32 = 4

// Phase returns the phase (0..3) of a step.
func Phase(step uint32) uint32 { return step & 3 }

// Round returns the round of a step.
func Round(step uint32) uint32 { return step >> 2 }

// ProposalID names a proposal. The value carried by a proposal is immutable
// once its ID has been chosen, so two proposals with the same ID always carry
// the same value.
type ProposalID struct {
	Replica     ReplicaID
	Incarnation uint64
	Seq         uint64
}

// IsZero reports whether id is the zero ProposalID.
func (id ProposalID) IsZero() bool { return id == ProposalID{} }

// Compare orders proposal IDs lexicographically by (Replica, Incarnation, Seq).
func (id ProposalID) Compare(o ProposalID) int {
	if c := cmp.Compare(id.Replica, o.Replica); c != 0 {
		return c
	}
	if c := cmp.Compare(id.Incarnation, o.Incarnation); c != 0 {
		return c
	}
	return cmp.Compare(id.Seq, o.Seq)
}

func (id ProposalID) String() string {
	return fmt.Sprintf("%d.%d.%d", id.Replica, id.Incarnation, id.Seq)
}

// Proposal is a value tagged with a priority, as recorded by recorders.
// The zero Proposal (priority 0) is the nil proposal, smaller than any other.
type Proposal struct {
	Priority uint64
	ID       ProposalID
	Value    Value
}

// IsNil reports whether p is the nil proposal.
func (p Proposal) IsNil() bool { return p.Priority == 0 }

// Compare totally orders proposals by (Priority, ID). Values are not compared:
// an ID determines its value.
func (p Proposal) Compare(o Proposal) int {
	if c := cmp.Compare(p.Priority, o.Priority); c != 0 {
		return c
	}
	return p.ID.Compare(o.ID)
}

// Same reports whether p and o are the same proposal (priority and ID).
func (p Proposal) Same(o Proposal) bool { return p.Priority == o.Priority && p.ID == o.ID }

// MaxProposal returns the larger of a and b.
func MaxProposal(a, b Proposal) Proposal {
	if b.Compare(a) > 0 {
		return b
	}
	return a
}

func (p Proposal) String() string {
	if p.IsNil() {
		return "nil"
	}
	pr := fmt.Sprint(p.Priority)
	if p.Priority == MaxPriority {
		pr = "H"
	}
	return fmt.Sprintf("<%s,%s,%s>", pr, p.ID, p.Value)
}

// EntryType distinguishes entries in the replicated log.
type EntryType uint8

const (
	// EntryNormal carries application data.
	EntryNormal EntryType = iota
	// EntryConfChange carries an encoded ConfChange.
	EntryConfChange
	// EntryBarrier carries no data; it is used for linearizable reads and
	// other ordering barriers.
	EntryBarrier
)

func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "Normal"
	case EntryConfChange:
		return "ConfChange"
	case EntryBarrier:
		return "Barrier"
	}
	return fmt.Sprintf("EntryType(%d)", uint8(t))
}

// Entry is one command in the replicated log.
type Entry struct {
	Type EntryType
	Data []byte
}

// BatchID identifies a batch of entries submitted at an origin replica.
// Seq starts at 1 for every incarnation and increases by one per batch.
type BatchID struct {
	Origin      ReplicaID
	Incarnation uint64
	Seq         uint64
}

func (b BatchID) String() string { return fmt.Sprintf("b%d.%d.%d", b.Origin, b.Incarnation, b.Seq) }

// Batch is a group of entries submitted together at one origin replica.
type Batch struct {
	ID      BatchID
	Entries []Entry
}

// Value is the content decided for one slot: an ordered list of batches. An
// empty Value is a no-op.
type Value struct {
	Batches []Batch
}

// IsNoop reports whether v carries no batches.
func (v Value) IsNoop() bool { return len(v.Batches) == 0 }

// Contains reports whether v carries a batch with the given ID.
func (v Value) Contains(id BatchID) bool {
	for i := range v.Batches {
		if v.Batches[i].ID == id {
			return true
		}
	}
	return false
}

// Size returns an estimate of the encoded size of v in bytes.
func (v Value) Size() int {
	n := 0
	for _, b := range v.Batches {
		n += 24
		for _, e := range b.Entries {
			n += 2 + len(e.Data)
		}
	}
	return n
}

func (v Value) String() string {
	if v.IsNoop() {
		return "noop"
	}
	var sb strings.Builder
	sb.WriteByte('[')
	for i, b := range v.Batches {
		if i > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString(b.ID.String())
		fmt.Fprintf(&sb, "/%d", len(b.Entries))
	}
	sb.WriteByte(']')
	return sb.String()
}

// Equal reports whether two values are identical.
func (v Value) Equal(o Value) bool {
	if len(v.Batches) != len(o.Batches) {
		return false
	}
	for i := range v.Batches {
		a, b := v.Batches[i], o.Batches[i]
		if a.ID != b.ID || len(a.Entries) != len(b.Entries) {
			return false
		}
		for j := range a.Entries {
			if a.Entries[j].Type != b.Entries[j].Type || !bytes.Equal(a.Entries[j].Data, b.Entries[j].Data) {
				return false
			}
		}
	}
	return true
}

// Decision records the proposal decided for a slot. The priority of the
// decided proposal is not significant and is not compared.
type Decision struct {
	Slot     uint64
	Proposal Proposal
}

// RecorderState is the durable state of one slot's interval summary register.
type RecorderState struct {
	Step  uint32   // current step S
	First Proposal // first proposal recorded in step S
	Agg   Proposal // maximum proposal recorded in step S
	Prev  Proposal // maximum proposal recorded in step S-1, nil if S-1 was skipped
}

// RecorderEntry pairs a slot with its recorder state.
type RecorderEntry struct {
	Slot  uint64
	State RecorderState
}

// HardState is the small amount of per-replica state that must be durable
// independently of slots.
type HardState struct {
	// Incarnation increases on every boot. Proposal and batch IDs embed it,
	// so a restarted replica never reuses an ID with a different value.
	Incarnation uint64
	// Fence bounds the slots for which this replica may still use the top
	// priority H. A replica only uses H for slot k when BootFence < k <= Fence,
	// where BootFence is the fence found at boot.
	Fence uint64
	// Floor is the compaction floor: every slot <= Floor is decided and
	// covered by the latest snapshot. Recorder state at or below Floor never
	// exists.
	Floor uint64
}

// IsEmpty reports whether hs is the zero HardState.
func (hs HardState) IsEmpty() bool { return hs == HardState{} }

// Policy selects how the hedging order of a slot is chosen.
type Policy uint8

const (
	// PolicyStatic uses the configured hedging order for every slot.
	PolicyStatic Policy = iota
	// PolicyRoundRobin rotates the configured order by one position per epoch.
	PolicyRoundRobin
	// PolicyAdaptive explores like PolicyRoundRobin for the first 2n+1 epochs
	// and afterwards uses the order agreed through SetHedgeOrder log entries.
	PolicyAdaptive
)

func (p Policy) String() string {
	switch p {
	case PolicyStatic:
		return "static"
	case PolicyRoundRobin:
		return "round-robin"
	case PolicyAdaptive:
		return "adaptive"
	}
	return fmt.Sprintf("Policy(%d)", uint8(p))
}

// Member describes one replica in a configuration.
type Member struct {
	ID ReplicaID
	// UUID identifies the replica's storage. Zero means not yet bound; it
	// is bound by the first BindUUID change decided for the member.
	UUID    uint64
	Learner bool
	// Context is opaque application data, typically a network address.
	Context []byte
}

// ClusterParams are fixed when the cluster is bootstrapped and never change.
type ClusterParams struct {
	ClusterID uint64
	// Alpha is the reconfiguration window: a change decided at slot i
	// governs slots >= i+Alpha.
	Alpha       uint64
	Policy      Policy
	EpochLength uint64 // slots per tuning epoch; 0 disables epochs
}

// Config is the membership and hedging configuration governing a slot.
type Config struct {
	Params  ClusterParams
	Members []Member // sorted by ID
	// HedgeOrder lists every voter exactly once, in hedging preference order.
	HedgeOrder []ReplicaID
	// HedgeEpoch is the epoch of the last SetHedgeOrder applied, 0 if none.
	HedgeEpoch uint64
	// MaxID is the highest replica ID that has ever been a member. A new
	// member's ID must be greater, so an ID never returns after removal. Use
	// HighestID, which also covers configurations written before MaxID
	// existed (where it is 0).
	MaxID ReplicaID
}

// HighestID returns the highest replica ID ever used in c's history: MaxID,
// or a current member's ID if that is higher.
func (c *Config) HighestID() ReplicaID {
	h := c.MaxID
	for _, m := range c.Members {
		h = max(h, m.ID)
	}
	return h
}

// WasMember reports whether id was a member of an earlier configuration and
// has since been removed: it is no longer a member, but not above HighestID.
func (c *Config) WasMember(id ReplicaID) bool {
	if id == None || id > c.HighestID() {
		return false
	}
	_, ok := c.Member(id)
	return !ok
}

// Voters returns the IDs of voting members in ascending order.
func (c *Config) Voters() []ReplicaID {
	out := make([]ReplicaID, 0, len(c.Members))
	for _, m := range c.Members {
		if !m.Learner {
			out = append(out, m.ID)
		}
	}
	return out
}

// Member returns the member with the given ID.
func (c *Config) Member(id ReplicaID) (Member, bool) {
	i, ok := slices.BinarySearchFunc(c.Members, id, func(m Member, id ReplicaID) int { return cmp.Compare(m.ID, id) })
	if !ok {
		return Member{}, false
	}
	return c.Members[i], true
}

// IsVoter reports whether id is a voting member.
func (c *Config) IsVoter(id ReplicaID) bool {
	m, ok := c.Member(id)
	return ok && !m.Learner
}

// Quorum returns the number of voters forming a majority.
func (c *Config) Quorum() int {
	n := 0
	for _, m := range c.Members {
		if !m.Learner {
			n++
		}
	}
	return n/2 + 1
}

// Clone returns a deep copy of c.
func (c Config) Clone() Config {
	out := c
	out.Members = make([]Member, len(c.Members))
	for i, m := range c.Members {
		m.Context = slices.Clone(m.Context)
		out.Members[i] = m
	}
	out.HedgeOrder = slices.Clone(c.HedgeOrder)
	return out
}

func (c Config) String() string {
	var sb strings.Builder
	sb.WriteString("voters=")
	sb.WriteString(fmt.Sprint(c.Voters()))
	var learners []ReplicaID
	for _, m := range c.Members {
		if m.Learner {
			learners = append(learners, m.ID)
		}
	}
	if len(learners) > 0 {
		fmt.Fprintf(&sb, " learners=%v", learners)
	}
	fmt.Fprintf(&sb, " order=%v", c.HedgeOrder)
	return sb.String()
}

// ConfigAt is a configuration together with the first slot it governs.
type ConfigAt struct {
	Effective uint64
	Config    Config
}

// ConfChangeType enumerates configuration changes.
type ConfChangeType uint8

const (
	// ConfAddLearner adds a non-voting member.
	ConfAddLearner ConfChangeType = iota
	// ConfPromote turns a learner into a voter.
	ConfPromote
	// ConfRemove removes a member permanently.
	ConfRemove
	// ConfBindUUID binds a member's storage UUID if it is not bound yet.
	ConfBindUUID
	// ConfSetHedgeOrder replaces the hedging order (leader tuning).
	ConfSetHedgeOrder
)

func (t ConfChangeType) String() string {
	switch t {
	case ConfAddLearner:
		return "AddLearner"
	case ConfPromote:
		return "Promote"
	case ConfRemove:
		return "Remove"
	case ConfBindUUID:
		return "BindUUID"
	case ConfSetHedgeOrder:
		return "SetHedgeOrder"
	}
	return fmt.Sprintf("ConfChangeType(%d)", uint8(t))
}

// ConfChange is a membership or hedging-order change carried in an
// EntryConfChange entry.
type ConfChange struct {
	Type    ConfChangeType
	ID      ReplicaID
	UUID    uint64
	Context []byte
	Order   []ReplicaID // SetHedgeOrder
	Epoch   uint64      // SetHedgeOrder
}

// OriginState is the deduplication state of one origin replica.
type OriginState struct {
	Origin      ReplicaID
	Incarnation uint64
	// Floor: every Seq < Floor of this incarnation has been applied.
	Floor uint64
	// Applied lists applied sequence numbers >= Floor, ascending.
	Applied []uint64
}

// SnapshotMeta describes the consensus state at a snapshot's index.
type SnapshotMeta struct {
	// Index is the last slot reflected in the snapshot.
	Index uint64
	// Configs holds the configuration governing Index+1 followed by every
	// configuration decided at or before Index that takes effect later.
	Configs []ConfigAt
	// Dedup is the batch deduplication state after applying Index.
	Dedup []OriginState
}

// Snapshot is a point-in-time image of the replicated state machine.
type Snapshot struct {
	Meta SnapshotMeta
	Data []byte
}

// IsEmpty reports whether s carries no configuration, i.e. is the zero value.
func (s *Snapshot) IsEmpty() bool { return s == nil || len(s.Meta.Configs) == 0 }
