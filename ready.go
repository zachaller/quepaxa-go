package quepaxa

import (
	"fmt"
	"strings"

	"github.com/zachaller/quepaxa-go/qpb"
)

// Ready is a batch of work for the application. Process it in this order:
//
//  1. Send Messages. They do not depend on anything in this Ready being
//     durable and may be sent while persisting.
//  2. Persist Snapshot, HardState, Recorder and Decisions, in that order,
//     then fsync if MustSync. The order matters if a crash keeps only a
//     prefix of the writes: the snapshot must be durable before the floor
//     in HardState covers it, and HardState must be durable before the
//     recorder states of the same Ready, because a recorder state carrying
//     the top priority may only survive together with the fence covering it.
//     After the sync, delete recorder state for every slot in Decisions and
//     everything at or below HardState.Floor (MemoryStorage.Apply and the
//     wal-backed storage do this).
//  3. Send MessagesAfterSync.
//  4. If InstallSnapshot, replace the state machine with Snapshot.Data.
//  5. Apply Committed in order.
//  6. Call Advance.
type Ready struct {
	// HardState is non-nil when it changed and must be persisted.
	HardState *qpb.HardState
	// Recorder holds recorder states that changed.
	Recorder []qpb.RecorderEntry
	// Decisions holds newly learned decisions.
	Decisions []qpb.Decision
	// Snapshot, if non-nil, must be persisted as the latest snapshot.
	Snapshot *qpb.Snapshot
	// InstallSnapshot: Snapshot came from a peer and replaces the state
	// machine. Otherwise Snapshot is a local compaction of applied state.
	InstallSnapshot bool
	// WipeRecorder is only ever set by a testing knob.
	WipeRecorder bool

	// Committed holds the deduplicated entries of newly committed slots.
	Committed []CommittedEntry
	// CommitIndex is the last slot covered by Committed (and Snapshot).
	// After Advance it is the applied index.
	CommitIndex uint64

	Messages          []qpb.Message
	MessagesAfterSync []qpb.Message
	// MustSync is set when anything above must be fsynced before
	// MessagesAfterSync are sent or Advance is called.
	MustSync bool
}

// IsEmpty reports whether rd carries no work.
func (rd *Ready) IsEmpty() bool {
	return rd.HardState == nil && len(rd.Recorder) == 0 && len(rd.Decisions) == 0 && rd.Snapshot == nil &&
		len(rd.Committed) == 0 && len(rd.Messages) == 0 && len(rd.MessagesAfterSync) == 0
}

// CommittedEntry is one entry of the deduplicated, committed log.
type CommittedEntry struct {
	Slot  uint64
	Batch qpb.BatchID
	// Index is the entry's position within its batch.
	Index int
	Entry qpb.Entry
	// ConfChange is the decoded change for EntryConfChange entries.
	ConfChange *qpb.ConfChange
	// ConfErr is non-nil if the change was rejected (it then has no effect).
	ConfErr error
	// Effective is the first slot governed by an accepted change.
	Effective uint64
}

func (rd Ready) String() string {
	var sb strings.Builder
	if rd.HardState != nil {
		fmt.Fprintf(&sb, "HardState inc=%d fence=%d floor=%d\n", rd.HardState.Incarnation, rd.HardState.Fence, rd.HardState.Floor)
	}
	for _, r := range rd.Recorder {
		fmt.Fprintf(&sb, "Recorder slot=%d step=%d first=%s agg=%s prev=%s\n", r.Slot, r.State.Step, r.State.First, r.State.Agg, r.State.Prev)
	}
	for _, d := range rd.Decisions {
		fmt.Fprintf(&sb, "Decision slot=%d %s\n", d.Slot, d.Proposal.Value)
	}
	if rd.Snapshot != nil {
		fmt.Fprintf(&sb, "Snapshot index=%d install=%v\n", rd.Snapshot.Meta.Index, rd.InstallSnapshot)
	}
	for _, c := range rd.Committed {
		fmt.Fprintf(&sb, "Committed slot=%d %s[%d] %s %q", c.Slot, c.Batch, c.Index, c.Entry.Type, c.Entry.Data)
		if c.ConfChange != nil {
			if c.ConfErr != nil {
				fmt.Fprintf(&sb, " rejected: %v", c.ConfErr)
			} else {
				fmt.Fprintf(&sb, " effective=%d", c.Effective)
			}
		}
		sb.WriteByte('\n')
	}
	if len(rd.Committed) > 0 || rd.Snapshot != nil {
		fmt.Fprintf(&sb, "CommitIndex %d\n", rd.CommitIndex)
	}
	for _, m := range rd.Messages {
		fmt.Fprintf(&sb, "Msg %s\n", m.String())
	}
	for _, m := range rd.MessagesAfterSync {
		fmt.Fprintf(&sb, "MsgAfterSync %s\n", m.String())
	}
	return sb.String()
}
