package quepaxa

import "github.com/zachaller/quepaxa-go/qpb"

// TraceKind enumerates traced protocol events.
type TraceKind uint8

const (
	// TraceRecord: a recorder handled a Record. Before/After hold its state.
	TraceRecord TraceKind = iota + 1
	// TraceSendRecord: a proposer emitted a Record to Peer.
	TraceSendRecord
	// TraceStepComplete: a proposer gathered a quorum for Step.
	TraceStepComplete
	// TraceCatchUp: a proposer jumped to Step with Proposal.
	TraceCatchUp
	// TraceDecide: this replica learned the decision for Slot.
	TraceDecide
	// TraceFastPath: a proposer decided Slot on the fast path.
	TraceFastPath
	// TraceStartProposer: this replica began proposing in Slot.
	TraceStartProposer
	// TraceBoot: a RawNode started with Incarnation.
	TraceBoot
)

// TraceEvent describes one protocol event.
type TraceEvent struct {
	Kind        TraceKind
	Replica     qpb.ReplicaID
	Incarnation uint64
	Peer        qpb.ReplicaID
	Slot        uint64
	Step        uint32
	Proposal    qpb.Proposal
	Before      qpb.RecorderState
	After       qpb.RecorderState
}

// Tracer observes protocol events synchronously. Implementations must not
// call back into the RawNode.
type Tracer interface {
	Trace(TraceEvent)
}
