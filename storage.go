package quepaxa

import (
	"errors"
	"slices"
	"sync"

	"github.com/zachaller/quepaxa-go/qpb"
)

// BootState is everything a RawNode needs from durable storage at startup.
type BootState struct {
	HardState qpb.HardState
	// Snapshot is the most recent snapshot. A bootstrapped replica always
	// has one (index 0 for a new cluster). A replica joining an existing
	// cluster has none until a peer sends it one.
	Snapshot *qpb.Snapshot
	// Decisions holds every durable decision above the snapshot index.
	Decisions []qpb.Decision
	// Recorder holds every live recorder state.
	Recorder []qpb.RecorderEntry
}

// Storage is the read side of a replica's durable state. The write side is
// the application's: it persists each Ready (see Ready) before Advance.
type Storage interface {
	// Load returns the persisted state. It is called once by NewRawNode.
	Load() (BootState, error)
	// Snapshot returns the most recent snapshot, including its data, for
	// sending to a lagging peer. It may return ErrSnapshotUnavailable.
	Snapshot() (*qpb.Snapshot, error)
}

// ErrSnapshotUnavailable is returned by Storage.Snapshot when no snapshot can
// be produced right now; the requester will retry.
var ErrSnapshotUnavailable = errors.New("quepaxa: snapshot temporarily unavailable")

// MemoryStorage is an in-memory Storage that applies Ready values
// atomically. It is safe for concurrent use. It is used by tests and by
// applications that do not need durability.
type MemoryStorage struct {
	mu        sync.Mutex
	hs        qpb.HardState
	snap      *qpb.Snapshot
	decisions map[uint64]qpb.Decision
	rec       map[uint64]qpb.RecorderState
}

// NewMemoryStorage returns an empty MemoryStorage (a replica joining an
// existing cluster).
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{decisions: map[uint64]qpb.Decision{}, rec: map[uint64]qpb.RecorderState{}}
}

// Bootstrap initialises s for a member of a new cluster with the given
// configuration. It must be called before the first RawNode is created.
func (s *MemoryStorage) Bootstrap(c qpb.Config) error {
	if err := ValidateBootstrap(c); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap != nil {
		return errors.New("quepaxa: storage already initialised")
	}
	s.snap = &qpb.Snapshot{Meta: qpb.SnapshotMeta{Configs: []qpb.ConfigAt{{Effective: 1, Config: c.Clone()}}}}
	return nil
}

// Load implements Storage.
func (s *MemoryStorage) Load() (BootState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bs := BootState{HardState: s.hs, Snapshot: cloneSnapshot(s.snap)}
	for _, slot := range sortedKeys(s.decisions) {
		bs.Decisions = append(bs.Decisions, s.decisions[slot])
	}
	for _, slot := range sortedKeys(s.rec) {
		bs.Recorder = append(bs.Recorder, qpb.RecorderEntry{Slot: slot, State: s.rec[slot]})
	}
	return bs, nil
}

// Snapshot implements Storage.
func (s *MemoryStorage) Snapshot() (*qpb.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap == nil {
		return nil, ErrSnapshotUnavailable
	}
	return cloneSnapshot(s.snap), nil
}

// HardState returns the stored HardState.
func (s *MemoryStorage) HardState() qpb.HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs
}

// Apply persists the durable parts of rd. It implements the write half of
// the Ready contract, including deletion of recorder state for slots whose
// decision is now durable and of everything at or below the floor.
func (s *MemoryStorage) Apply(rd *Ready) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ApplyToMaps(rd, &s.hs, &s.snap, s.decisions, s.rec)
}

// ApplyToMaps applies the durable parts of rd to plain maps. It is the
// reference semantics of persisting a Ready, shared by MemoryStorage and
// the simulator.
func ApplyToMaps(rd *Ready, hs *qpb.HardState, snap **qpb.Snapshot, decisions map[uint64]qpb.Decision, rec map[uint64]qpb.RecorderState) {
	oldFloor := hs.Floor
	if rd.HardState != nil {
		*hs = *rd.HardState
	}
	for _, r := range rd.Recorder {
		rec[r.Slot] = r.State
	}
	for _, d := range rd.Decisions {
		decisions[d.Slot] = d
	}
	if rd.Snapshot != nil {
		*snap = cloneSnapshot(rd.Snapshot)
	}
	// Deletions happen only after everything above is durable.
	for _, d := range rd.Decisions {
		delete(rec, d.Slot)
	}
	if rd.WipeRecorder {
		clear(rec)
	}
	// Prune at or below the floor. Only a raised floor can make anything
	// prunable, except recorder states written in this Ready.
	if hs.Floor > oldFloor {
		for slot := range rec {
			if slot <= hs.Floor {
				delete(rec, slot)
			}
		}
		for slot := range decisions {
			if slot <= hs.Floor {
				delete(decisions, slot)
			}
		}
	} else {
		for _, r := range rd.Recorder {
			if r.Slot <= hs.Floor {
				delete(rec, r.Slot)
			}
		}
		for _, d := range rd.Decisions {
			if d.Slot <= hs.Floor {
				delete(decisions, d.Slot)
			}
		}
	}
}

func cloneSnapshot(s *qpb.Snapshot) *qpb.Snapshot {
	if s == nil {
		return nil
	}
	out := &qpb.Snapshot{Meta: s.Meta, Data: slices.Clone(s.Data)}
	out.Meta.Configs = make([]qpb.ConfigAt, len(s.Meta.Configs))
	for i, c := range s.Meta.Configs {
		out.Meta.Configs[i] = qpb.ConfigAt{Effective: c.Effective, Config: c.Config.Clone()}
	}
	out.Meta.Dedup = make([]qpb.OriginState, len(s.Meta.Dedup))
	for i, o := range s.Meta.Dedup {
		o.Applied = slices.Clone(o.Applied)
		out.Meta.Dedup[i] = o
	}
	return out
}
