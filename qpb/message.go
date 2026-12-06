package qpb

import (
	"fmt"
	"strings"
)

// MessageType enumerates the messages exchanged between replicas.
type MessageType uint8

const (
	// MsgRecord asks a recorder to record Proposal at (Slot, Step).
	MsgRecord MessageType = iota + 1
	// MsgRecordReply returns a recorder's (Step, First, Prev) for Slot,
	// echoing the request's step, proposal ID and the requester incarnation.
	MsgRecordReply
	// MsgDecide announces one or more decisions.
	MsgDecide
	// MsgFetch asks for decisions in [Slot, FetchTo]. Slot 0 asks for a
	// snapshot first.
	MsgFetch
	// MsgSnapshot carries a snapshot.
	MsgSnapshot
	// MsgForward hands batches to a replica better placed to propose them.
	MsgForward
	// MsgHeartbeat carries only the header (liveness and watermarks).
	MsgHeartbeat
)

var msgNames = [...]string{
	MsgRecord:      "Record",
	MsgRecordReply: "RecordReply",
	MsgDecide:      "Decide",
	MsgFetch:       "Fetch",
	MsgSnapshot:    "Snapshot",
	MsgForward:     "Forward",
	MsgHeartbeat:   "Heartbeat",
}

func (t MessageType) String() string {
	if int(t) < len(msgNames) && msgNames[t] != "" {
		return msgNames[t]
	}
	return fmt.Sprintf("MessageType(%d)", uint8(t))
}

// Reply flags.
const (
	// FlagCompacted: the requested slot is at or below the sender's floor.
	FlagCompacted uint8 = 1 << iota
	// FlagFirstElided: Proposal.Value was omitted because Proposal.ID equals ReqID.
	FlagFirstElided
	// FlagPrevElided: Prev.Value was omitted because Prev.ID equals ReqID.
	FlagPrevElided
	// FlagIdentityRejected (on a Heartbeat): the recipient's ID is bound to
	// different storage; the recipient was replaced and must halt.
	FlagIdentityRejected
)

// Message is the unit of communication between replicas. Fields not used by
// a message type are left zero and cost one byte or less on the wire.
type Message struct {
	Type MessageType
	From ReplicaID
	To   ReplicaID
	// FromUUID is the sender's storage UUID.
	FromUUID uint64
	// Incarnation is the sender's current incarnation.
	Incarnation uint64
	// Commit is the sender's durable decided watermark: every slot <= Commit
	// is decided and durable at the sender.
	Commit uint64

	Slot     uint64
	Step     uint32   // Record: requested step. Reply: recorder's step.
	Proposal Proposal // Record: proposal to record. Reply: First.
	Prev     Proposal // Reply: Prev.
	Flags    uint8

	// Reply only: the request being answered.
	ReqStep        uint32
	ReqID          ProposalID
	ReqIncarnation uint64

	FetchTo   uint64     // Fetch
	Decisions []Decision // Decide
	Batches   []Batch    // Forward
	Snapshot  *Snapshot  // Snapshot
}

func (m *Message) String() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "%d->%d %s", m.From, m.To, m.Type)
	switch m.Type {
	case MsgRecord:
		fmt.Fprintf(&sb, " slot=%d step=%d %s", m.Slot, m.Step, m.Proposal)
	case MsgRecordReply:
		if m.Flags&FlagCompacted != 0 {
			fmt.Fprintf(&sb, " slot=%d compacted", m.Slot)
			break
		}
		fmt.Fprintf(&sb, " slot=%d req=%d step=%d first=%s prev=%s", m.Slot, m.ReqStep, m.Step, m.Proposal, m.Prev)
	case MsgDecide:
		for _, d := range m.Decisions {
			fmt.Fprintf(&sb, " %d:%s", d.Slot, d.Proposal.Value)
		}
	case MsgFetch:
		fmt.Fprintf(&sb, " [%d,%d]", m.Slot, m.FetchTo)
	case MsgSnapshot:
		if m.Snapshot != nil {
			fmt.Fprintf(&sb, " index=%d", m.Snapshot.Meta.Index)
		}
	case MsgForward:
		for _, b := range m.Batches {
			fmt.Fprintf(&sb, " %s", b.ID)
		}
	}
	fmt.Fprintf(&sb, " commit=%d", m.Commit)
	return sb.String()
}
