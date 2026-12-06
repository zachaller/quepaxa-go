// Package quepaxa implements the QuePaxa consensus protocol (Tennage et al.,
// SOSP 2023) as a deterministic, sans-I/O state machine.
//
// QuePaxa decides each slot of a replicated log with an asynchronous
// randomized protocol whose safety never depends on timing. A designated
// leader can decide a slot in one round trip using the top priority H; other
// replicas start proposing only after a hedging delay that grows with their
// position in the slot's hedging order. Unlike leader-based protocols, a slow
// or failed leader costs at most one hedging delay, never a view change.
//
// # Usage
//
// RawNode follows the shape of etcd's raft.RawNode. The application owns all
// I/O: it feeds received messages to Step, calls Tick at a fixed interval,
// submits commands with Propose, and repeatedly drains Ready:
//
//	for rn.HasReady() {
//	    rd := rn.Ready()
//	    send(rd.Messages)                 // may be sent before persisting
//	    persist(rd)                       // HardState, Recorder, Decisions, Snapshot; fsync if rd.MustSync
//	    send(rd.MessagesAfterSync)        // only after persist returned
//	    restore(rd.Snapshot)              // if rd.InstallSnapshot
//	    apply(rd.Committed)               // in order
//	    rn.Advance()
//	}
//
// # Durability contract
//
// A recorder reply externalises recorder state, so it is only placed in
// MessagesAfterSync. Records carrying the top priority H are delayed until
// the replica's fast-path fence is durable. Nothing that carries this
// replica's incarnation leaves before the incarnation is durable. Recorder
// state for a slot is deleted only after the slot's decision is durable, and
// state at or below the compaction floor never exists.
//
// # Extensions beyond the paper
//
// The paper assumes crash-stop replicas with a fixed membership and
// in-memory state. This package adds crash recovery (incarnations and a
// fast-path fence), a pipelined multi-slot log with batch deduplication,
// decision dissemination and catch-up, snapshots with a compaction floor,
// membership changes through a Lamport α-window, storage-identity binding,
// and agreed leader tuning. docs/design.md argues the safety of each.
package quepaxa
