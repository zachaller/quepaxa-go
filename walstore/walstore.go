// Package walstore is a durable node.Storage built on the wal package.
//
// A data directory holds:
//
//	IDENTITY            replica ID, cluster ID and storage UUID (written once)
//	wal/                the write-ahead log of HardState, recorder states,
//	                    decisions and snapshot references
//	snap/%016x.snap     snapshots, each written to a temporary file, synced,
//	                    renamed and the directory synced before the WAL
//	                    references it
//
// Persist appends the records of a Ready in the order of the Ready
// contract (snapshot reference, HardState, recorder states, decisions), so
// a crash keeps a prefix of them, and syncs when the Ready requires it.
// Recorder states of decided slots and everything at or below the floor
// are dropped from memory only after that sync, and from disk at the next
// checkpoint, which re-logs exactly the live state.
package walstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/internal/failpoint"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/vfs"
	"github.com/zachaller/quepaxa-go/wal"
)

// WAL record types.
const (
	recHardState uint8 = iota + 1
	recRecorder
	recDecision
	recSnapshotRef
	recWipeRecorder
)

const (
	identityFile  = "IDENTITY"
	identityMagic = "QPXID1"
	snapDir       = "snap"
	walDir        = "wal"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrNotInitialized is returned by Open for a directory without identity.
var ErrNotInitialized = errors.New("walstore: data directory not initialised")

// Identity is the permanent identity of a data directory.
type Identity struct {
	ID        qpb.ReplicaID
	ClusterID uint64
	UUID      uint64
}

// Options configures a Store.
type Options struct {
	FS  vfs.FS // default vfs.Default
	Dir string
	// SegmentSize of the WAL. Default wal.DefaultSegmentSize.
	SegmentSize int64
	// CheckpointRatio: checkpoint when the WAL is larger than this many
	// times the live state (and larger than SegmentSize). Default 4.
	CheckpointRatio int64
	Logger          *slog.Logger
}

// Store implements node.Storage.
type Store struct {
	opts Options
	fs   vfs.FS
	id   Identity
	w    *wal.WAL

	mu        sync.Mutex
	hs        qpb.HardState
	snapIndex uint64
	snapCRC   uint32
	hasSnap   bool
	decisions map[uint64]qpb.Decision
	rec       map[uint64]qpb.RecorderState
	lastLive  int64 // WAL size right after the last checkpoint or open
	snapCache *qpb.Snapshot
	err       error
}

// Init initialises an empty data directory with a fresh storage UUID. It
// fails if the directory is already initialised.
func Init(opts Options, id qpb.ReplicaID, clusterID uint64) (Identity, error) {
	fs := opts.fs()
	if _, err := fs.Stat(fs.PathJoin(opts.Dir, identityFile)); err == nil {
		return Identity{}, fmt.Errorf("walstore: %s is already initialised", opts.Dir)
	}
	if id == qpb.None {
		return Identity{}, errors.New("walstore: replica ID must be non-zero")
	}
	ident := Identity{ID: id, ClusterID: clusterID, UUID: rand.Uint64() | 1}
	if err := mkdirAllDurable(fs, opts.Dir); err != nil {
		return Identity{}, err
	}
	b := []byte(identityMagic)
	b = binary.LittleEndian.AppendUint64(b, uint64(ident.ID))
	b = binary.LittleEndian.AppendUint64(b, ident.ClusterID)
	b = binary.LittleEndian.AppendUint64(b, ident.UUID)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	if err := writeFileAtomic(fs, opts.Dir, identityFile, b); err != nil {
		return Identity{}, err
	}
	return ident, nil
}

func (o Options) fs() vfs.FS {
	if o.FS == nil {
		return vfs.Default
	}
	return o.FS
}

func readIdentity(fs vfs.FS, dir string) (Identity, error) {
	f, err := fs.Open(fs.PathJoin(dir, identityFile))
	if err != nil {
		return Identity{}, ErrNotInitialized
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return Identity{}, err
	}
	n := len(identityMagic)
	if len(b) != n+28 || string(b[:n]) != identityMagic || crc32.Checksum(b[:n+24], castagnoli) != binary.LittleEndian.Uint32(b[n+24:]) {
		return Identity{}, fmt.Errorf("walstore: corrupt identity file in %s", dir)
	}
	return Identity{
		ID:        qpb.ReplicaID(binary.LittleEndian.Uint64(b[n:])),
		ClusterID: binary.LittleEndian.Uint64(b[n+8:]),
		UUID:      binary.LittleEndian.Uint64(b[n+16:]),
	}, nil
}

// mkdirAllDurable creates dir and its missing parents and makes each
// creation durable by syncing the parent directory.
func mkdirAllDurable(fs vfs.FS, dir string) error {
	dir = filepath.Clean(dir)
	var missing []string
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := fs.Stat(d); err == nil {
			break
		}
		missing = append(missing, d)
		if filepath.Dir(d) == d {
			break
		}
	}
	if err := fs.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for i := len(missing) - 1; i >= 0; i-- {
		if err := fs.SyncDir(filepath.Dir(missing[i])); err != nil {
			return err
		}
	}
	return nil
}

// writeFileAtomic writes dir/name via a synced temporary file and rename.
func writeFileAtomic(fs vfs.FS, dir, name string, data []byte) error {
	tmp := fs.PathJoin(dir, name+".tmp")
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	failpoint.Inject("walstoreBeforeRename")
	if err := fs.Rename(tmp, fs.PathJoin(dir, name)); err != nil {
		return err
	}
	return fs.SyncDir(dir)
}

// Open opens an initialised data directory and replays its WAL.
func Open(opts Options) (*Store, error) {
	fs := opts.fs()
	if opts.CheckpointRatio <= 0 {
		opts.CheckpointRatio = 4
	}
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = wal.DefaultSegmentSize
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	ident, err := readIdentity(fs, opts.Dir)
	if err != nil {
		return nil, err
	}
	s := &Store{opts: opts, fs: fs, id: ident, decisions: map[uint64]qpb.Decision{}, rec: map[uint64]qpb.RecorderState{}}
	if err := mkdirAllDurable(fs, fs.PathJoin(opts.Dir, snapDir)); err != nil {
		return nil, err
	}
	w, err := wal.Open(wal.Options{FS: fs, Dir: fs.PathJoin(opts.Dir, walDir), SegmentSize: opts.SegmentSize, Logger: opts.Logger}, s.replay)
	if err != nil {
		return nil, err
	}
	s.w = w
	s.lastLive = w.Size()
	s.prune()
	if s.hasSnap {
		snap, err := s.readSnapshot(s.snapIndex, s.snapCRC)
		if err != nil {
			_ = w.Close()
			return nil, err
		}
		s.snapCache = snap
	}
	if err := s.removeStaleSnapshots(); err != nil {
		opts.Logger.Warn("removing stale snapshots", "err", err)
	}
	return s, nil
}

func (s *Store) replay(r wal.Record) error {
	switch r.Type {
	case recHardState:
		hs, err := qpb.UnmarshalHardState(r.Data)
		if err != nil {
			return err
		}
		s.hs = hs
	case recRecorder:
		e, err := qpb.UnmarshalRecorderEntry(r.Data)
		if err != nil {
			return err
		}
		s.rec[e.Slot] = e.State
	case recDecision:
		d, err := qpb.UnmarshalDecision(r.Data)
		if err != nil {
			return err
		}
		s.decisions[d.Slot] = d
		delete(s.rec, d.Slot)
	case recSnapshotRef:
		if len(r.Data) != 12 {
			return fmt.Errorf("walstore: bad snapshot reference")
		}
		s.snapIndex = binary.LittleEndian.Uint64(r.Data)
		s.snapCRC = binary.LittleEndian.Uint32(r.Data[8:])
		s.hasSnap = true
	case recWipeRecorder:
		clear(s.rec)
	default:
		return fmt.Errorf("walstore: unknown record type %d", r.Type)
	}
	return nil
}

// prune drops state at or below the floor.
func (s *Store) prune() {
	for k := range s.rec {
		if k <= s.hs.Floor {
			delete(s.rec, k)
		}
	}
	for k := range s.decisions {
		if k <= s.hs.Floor {
			delete(s.decisions, k)
		}
	}
}

func snapName(index uint64) string { return fmt.Sprintf("%016x.snap", index) }

func (s *Store) readSnapshot(index uint64, sum uint32) (*qpb.Snapshot, error) {
	f, err := s.fs.Open(s.fs.PathJoin(s.opts.Dir, snapDir, snapName(index)))
	if err != nil {
		return nil, fmt.Errorf("walstore: snapshot %d referenced by the WAL is missing: %w", index, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	if crc32.Checksum(b, castagnoli) != sum {
		return nil, fmt.Errorf("walstore: snapshot %d is corrupt (checksum mismatch)", index)
	}
	return qpb.UnmarshalSnapshot(b)
}

// removeStaleSnapshots deletes snapshot files other than the current one.
func (s *Store) removeStaleSnapshots() error {
	dir := s.fs.PathJoin(s.opts.Dir, snapDir)
	names, err := s.fs.List(dir)
	if err != nil {
		return err
	}
	keep := ""
	if s.hasSnap {
		keep = snapName(s.snapIndex)
	}
	removed := false
	for _, n := range names {
		if n != keep && (strings.HasSuffix(n, ".snap") || strings.HasSuffix(n, ".tmp")) {
			if err := s.fs.Remove(s.fs.PathJoin(dir, n)); err != nil {
				return err
			}
			removed = true
		}
	}
	if removed {
		return s.fs.SyncDir(dir)
	}
	return nil
}

// Identity returns the directory's identity.
func (s *Store) Identity() Identity { return s.id }

// Bootstrap initialises the store for a member of a new cluster.
func (s *Store) Bootstrap(c qpb.Config) error {
	if err := quepaxa.ValidateBootstrap(c); err != nil {
		return err
	}
	s.mu.Lock()
	has := s.hasSnap
	s.mu.Unlock()
	if has {
		return errors.New("walstore: already bootstrapped")
	}
	c.Params.ClusterID = s.id.ClusterID
	snap := &qpb.Snapshot{Meta: qpb.SnapshotMeta{Configs: []qpb.ConfigAt{{Effective: 1, Config: c.Clone()}}}}
	return s.Persist(&quepaxa.Ready{Snapshot: snap, MustSync: true})
}

// Bootstrapped reports whether the store has a snapshot (it was
// bootstrapped or received one).
func (s *Store) Bootstrapped() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.hasSnap }

// Load implements quepaxa.Storage.
func (s *Store) Load() (quepaxa.BootState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return quepaxa.BootState{}, s.err
	}
	bs := quepaxa.BootState{HardState: s.hs, Snapshot: s.snapCache}
	for _, k := range sortedKeys(s.decisions) {
		bs.Decisions = append(bs.Decisions, s.decisions[k])
	}
	for _, k := range sortedKeys(s.rec) {
		bs.Recorder = append(bs.Recorder, qpb.RecorderEntry{Slot: k, State: s.rec[k]})
	}
	return bs, nil
}

// Snapshot implements quepaxa.Storage.
func (s *Store) Snapshot() (*qpb.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapCache == nil {
		return nil, quepaxa.ErrSnapshotUnavailable
	}
	return s.snapCache, nil
}

// HardState returns the persisted hard state.
func (s *Store) HardState() qpb.HardState { s.mu.Lock(); defer s.mu.Unlock(); return s.hs }

// Persist implements node.Storage.
func (s *Store) Persist(rd *quepaxa.Ready) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if err := s.persist(rd); err != nil {
		s.err = err
		return err
	}
	return nil
}

func (s *Store) persist(rd *quepaxa.Ready) error {
	var recs []wal.Record
	if rd.Snapshot != nil {
		b := qpb.MarshalSnapshot(rd.Snapshot)
		sum := crc32.Checksum(b, castagnoli)
		idx := rd.Snapshot.Meta.Index
		if err := writeFileAtomic(s.fs, s.fs.PathJoin(s.opts.Dir, snapDir), snapName(idx), b); err != nil {
			return fmt.Errorf("walstore: writing snapshot %d: %w", idx, err)
		}
		ref := binary.LittleEndian.AppendUint64(nil, idx)
		ref = binary.LittleEndian.AppendUint32(ref, sum)
		recs = append(recs, wal.Record{Type: recSnapshotRef, Data: ref})
	}
	if rd.HardState != nil {
		recs = append(recs, wal.Record{Type: recHardState, Data: qpb.MarshalHardState(*rd.HardState)})
	}
	for _, r := range rd.Recorder {
		recs = append(recs, wal.Record{Type: recRecorder, Data: qpb.MarshalRecorderEntry(r)})
	}
	for _, d := range rd.Decisions {
		recs = append(recs, wal.Record{Type: recDecision, Data: qpb.MarshalDecision(d)})
	}
	if rd.WipeRecorder {
		recs = append(recs, wal.Record{Type: recWipeRecorder})
	}
	if len(recs) > 0 {
		if err := s.w.Append(recs...); err != nil {
			return err
		}
	}
	failpoint.Inject("walstoreBeforeSync")
	if rd.MustSync || rd.Snapshot != nil {
		if err := s.w.Sync(); err != nil {
			return err
		}
	}
	failpoint.Inject("walstoreAfterSync")
	// Everything is durable: update the in-memory view (the reference
	// semantics of quepaxa.ApplyToMaps).
	oldSnap := s.snapIndex
	hadSnap := s.hasSnap
	if rd.Snapshot != nil {
		s.snapCache = rd.Snapshot
		s.snapIndex = rd.Snapshot.Meta.Index
		s.snapCRC = crc32.Checksum(qpb.MarshalSnapshot(rd.Snapshot), castagnoli)
		s.hasSnap = true
	}
	var snapPtr *qpb.Snapshot
	quepaxa.ApplyToMaps(&quepaxa.Ready{HardState: rd.HardState, Recorder: rd.Recorder, Decisions: rd.Decisions, WipeRecorder: rd.WipeRecorder}, &s.hs, &snapPtr, s.decisions, s.rec)
	if rd.Snapshot != nil && hadSnap && oldSnap != s.snapIndex {
		// The previous snapshot file is still referenced by older WAL
		// records until the next checkpoint; checkpoint now so it can go.
		return s.checkpoint()
	}
	return s.maybeCheckpoint()
}

func (s *Store) maybeCheckpoint() error {
	size := s.w.Size()
	if size < s.opts.SegmentSize || size < s.opts.CheckpointRatio*max(s.lastLive, 1) {
		return nil
	}
	return s.checkpoint()
}

// checkpoint rewrites the WAL to exactly the live state.
func (s *Store) checkpoint() error {
	var live []wal.Record
	if s.hasSnap {
		ref := binary.LittleEndian.AppendUint64(nil, s.snapIndex)
		ref = binary.LittleEndian.AppendUint32(ref, s.snapCRC)
		live = append(live, wal.Record{Type: recSnapshotRef, Data: ref})
	}
	live = append(live, wal.Record{Type: recHardState, Data: qpb.MarshalHardState(s.hs)})
	for _, k := range sortedKeys(s.decisions) {
		live = append(live, wal.Record{Type: recDecision, Data: qpb.MarshalDecision(s.decisions[k])})
	}
	for _, k := range sortedKeys(s.rec) {
		live = append(live, wal.Record{Type: recRecorder, Data: qpb.MarshalRecorderEntry(qpb.RecorderEntry{Slot: k, State: s.rec[k]})})
	}
	failpoint.Inject("walstoreBeforeCheckpoint")
	if err := s.w.Checkpoint(live); err != nil {
		return err
	}
	s.lastLive = s.w.Size()
	if err := s.removeStaleSnapshots(); err != nil {
		s.opts.Logger.Warn("removing stale snapshots", "err", err)
	}
	return nil
}

// Close implements node.Storage.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Close()
}

// Stats describes the store's on-disk and in-memory state.
type Stats struct {
	WALBytes      int64
	Decisions     int
	RecorderSlots int
	SnapshotIndex uint64
}

// Stats returns current statistics.
func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{WALBytes: s.w.Size(), Decisions: len(s.decisions), RecorderSlots: len(s.rec), SnapshotIndex: s.snapIndex}
}

func sortedKeys[V any](m map[uint64]V) []uint64 {
	ks := make([]uint64, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
	return ks
}
