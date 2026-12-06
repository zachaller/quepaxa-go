package wal

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"slices"
	"sync"

	"github.com/zachaller/quepaxa-go/vfs"
)

// flushThreshold is the amount of encoded data buffered in memory before
// it is written to the segment file. Buffered data is lost in a crash
// exactly like written-but-unsynced data.
const (
	flushThreshold = 256 << 10
	maxRetainedBuf = 4 * flushThreshold
)

// Record is an opaque, typed log record. Type 0 is reserved for internal
// use.
type Record struct {
	Type uint8
	Data []byte
}

// Options configures a WAL.
type Options struct {
	// FS is the filesystem to use. Default: vfs.Default.
	FS vfs.FS
	// Dir is the directory holding the segment files. It is created if
	// needed. Required.
	Dir string
	// SegmentSize is a soft limit on the size of a segment: once the current
	// segment has reached it, the next record is written to a new segment.
	// A single record or checkpoint can make a segment exceed it. Default
	// DefaultSegmentSize.
	SegmentSize int64
	// Logger receives recovery and maintenance messages. Default: discard.
	Logger *slog.Logger
}

// WAL is a segmented, checksummed, append-only log of records with
// checkpoint-based garbage collection. See the package documentation for
// the format and guarantees.
//
// All methods are safe for concurrent use. They are serialised by a mutex:
// Sync blocks concurrent Appends for the duration of the fsync.
type WAL struct {
	mu          sync.Mutex
	fs          vfs.FS
	dir         string
	segmentSize int64
	log         *slog.Logger
	lock        io.Closer

	f         vfs.File // current segment; nil if a segment switch failed
	seq       uint64   // sequence number of the current segment
	segSize   int64    // size of the current segment, including buffered bytes
	baseSeq   uint64   // first live segment (the base checkpoint)
	olderSize int64    // total size of the live segments before the current one
	lastCRC   uint32   // checksum of the last frame appended (chain state)
	buf       []byte   // encoded frames not yet written to f
	unsynced  bool     // f has been written since its last Sync
	obsolete  []uint64 // superseded segments whose removal failed

	err    error // sticky failure; the WAL is unusable once set
	closed bool
}

// Open opens the WAL in opts.Dir, creating the directory and an empty log
// if needed. It takes an exclusive lock on the directory, recovers the log
// after a crash, and calls replay (if non-nil) for every record of the live
// state in order: the records of the newest committed checkpoint, followed
// by every record appended after it that survived. The Data slices passed
// to replay are owned by the callee.
//
// Recovery truncates a torn write at the end of the last segment and
// removes segments made obsolete by a checkpoint, as well as an
// incomplete checkpoint or segment creation interrupted by a crash. Damage
// that cannot be explained by a crash yields an error wrapping ErrCorrupt
// (a *CorruptionError); the log is left untouched in that case.
//
// Before returning, Open fsyncs the live segments and the directory:
// what it replayed may have been read from the page cache, written by a
// process that died (or failed an fsync) before making it durable, and the
// caller is entitled to act on replayed records as durable.
//
// If replay returns an error, Open stops and returns it (wrapped). If Open
// returns any error, records already passed to replay must be discarded.
func Open(opts Options, replay func(Record) error) (*WAL, error) {
	if opts.Dir == "" {
		return nil, errors.New("wal: Options.Dir is required")
	}
	w := &WAL{
		fs:          opts.FS,
		dir:         opts.Dir,
		segmentSize: opts.SegmentSize,
		log:         opts.Logger,
	}
	if w.fs == nil {
		w.fs = vfs.Default
	}
	if w.segmentSize <= 0 {
		w.segmentSize = DefaultSegmentSize
	}
	if w.log == nil {
		w.log = slog.New(slog.DiscardHandler)
	}
	if err := w.ensureDir(); err != nil {
		return nil, err
	}
	lock, err := w.fs.Lock(w.fs.PathJoin(w.dir, lockFileName))
	if err != nil {
		return nil, fmt.Errorf("wal: locking %s: %w", w.dir, err)
	}
	w.lock = lock
	if err := w.recover(replay); err != nil {
		if w.f != nil {
			_ = w.f.Close()
		}
		_ = lock.Close()
		return nil, err
	}
	return w, nil
}

// ensureDir creates the WAL directory if needed and makes the entry of
// every directory level it created durable.
func (w *WAL) ensureDir() error {
	var missing []string // directories to create, deepest first
	for p := w.dir; ; {
		fi, err := w.fs.Stat(p)
		if err == nil {
			if !fi.IsDir() {
				return fmt.Errorf("wal: %s is not a directory", p)
			}
			break
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("wal: %w", err)
		}
		missing = append(missing, p)
		parent := w.fs.PathJoin(p, "..")
		if parent == p {
			break
		}
		p = parent
	}
	if len(missing) == 0 {
		return nil
	}
	if err := w.fs.MkdirAll(w.dir, 0o755); err != nil {
		return fmt.Errorf("wal: creating directory: %w", err)
	}
	for _, d := range slices.Backward(missing) {
		if err := w.fs.SyncDir(w.fs.PathJoin(d, "..")); err != nil {
			return fmt.Errorf("wal: syncing parent of %s: %w", d, err)
		}
	}
	return nil
}

func (w *WAL) segPath(seq uint64) string { return w.fs.PathJoin(w.dir, segmentName(seq)) }

// segInfo describes a segment file found during recovery.
type segInfo struct {
	seq    uint64
	size   int64
	hdr    segmentHeader
	hdrErr error // damaged header (wraps errBadHeader)
}

func (w *WAL) readHeader(s *segInfo) error {
	f, err := w.fs.Open(w.segPath(s.seq))
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	s.size = fi.Size()
	b := make([]byte, min(s.size, segmentHeaderSize))
	if err := readAt(f, b, 0); err != nil {
		return fmt.Errorf("wal: reading segment %s: %w", segmentName(s.seq), err)
	}
	s.hdr, err = decodeHeader(b)
	switch {
	case errors.Is(err, errBadHeader):
		s.hdrErr = err
	case err != nil:
		return fmt.Errorf("%w (segment %s)", err, segmentName(s.seq))
	case s.hdr.seq != s.seq:
		return corruptf(s.seq, 0, "header names segment %d", s.hdr.seq)
	case s.hdr.flags&flagGenesis != 0 && s.seq != 1:
		return corruptf(s.seq, 0, "genesis flag on a segment other than the first")
	}
	return nil
}

// recover implements Open's recovery. It does not modify the directory
// until the whole log has been validated and replayed.
func (w *WAL) recover(replay func(Record) error) error {
	names, err := w.fs.List(w.dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	var segs []segInfo
	for _, name := range names {
		if seq, ok := parseSegmentName(name); ok {
			segs = append(segs, segInfo{seq: seq})
		} else if name != lockFileName {
			w.log.Debug("wal: ignoring unexpected file", "dir", w.dir, "name", name)
		}
	}
	slices.SortFunc(segs, func(a, b segInfo) int { return cmp.Compare(a.seq, b.seq) })

	// Phase 1: walk back from the newest segment to the newest committed
	// checkpoint, dropping debris of an interrupted segment creation or
	// checkpoint at the end of the log.
	tail, base := len(segs)-1, -1
	var drop []uint64
	// Segments older than the base checkpoint are never read: they are
	// obsolete whatever their state.
	for i := len(segs) - 1; i >= 0; i-- {
		s := &segs[i]
		if err := w.readHeader(s); err != nil {
			return err
		}
		if s.hdrErr != nil {
			// Segment headers are synced before anything else is written
			// to a segment, so a damaged header on a segment holding no
			// more than a header is an interrupted creation.
			if i == tail && s.size <= segmentHeaderSize {
				w.log.Info("wal: discarding incompletely created segment", "segment", segmentName(s.seq))
				drop = append(drop, s.seq)
				tail--
				continue
			}
			return corruptf(s.seq, 0, "%v", s.hdrErr)
		}
		if !s.hdr.isCheckpoint() {
			continue
		}
		committed, err := w.checkCheckpoint(s, i == tail)
		if err != nil {
			return err
		}
		if committed {
			base = i
			break
		}
		if i != tail {
			return corruptf(s.seq, -1, "checkpoint without commit record is followed by later segments")
		}
		w.log.Info("wal: discarding incomplete checkpoint", "segment", segmentName(s.seq))
		drop = append(drop, s.seq)
		tail--
	}
	if base < 0 {
		if tail >= 0 {
			return corruptf(segs[tail].seq, -1, "no committed checkpoint precedes this segment")
		}
		// Only the first segment of a new log may legitimately be
		// incomplete without an earlier checkpoint to fall back to.
		for _, seq := range drop {
			if seq != 1 {
				return corruptf(seq, -1, "incomplete segment without a preceding committed checkpoint")
			}
		}
	}

	// Phase 2: replay from the base checkpoint, validating the chain across
	// segments.
	var (
		validLen  int64
		prev      uint32
		olderSize int64
		records   int
	)
	for i := base; base >= 0 && i <= tail; i++ {
		s := &segs[i]
		if i > base {
			if want := segs[i-1].seq + 1; s.seq != want {
				return corruptf(want, -1, "segment is missing")
			}
			if s.hdr.isCheckpoint() {
				return corruptf(s.seq, 0, "unexpected checkpoint segment")
			}
			if s.hdr.seed != prev {
				return corruptf(s.seq, 0, "chain seed does not match the end of the previous segment")
			}
		}
		end, last, n, err := w.replaySegment(s, i == base, i == tail, replay)
		if err != nil {
			return err
		}
		records += n
		prev = last
		if i < tail {
			olderSize += s.size
		} else {
			validLen = end
		}
	}

	// Phase 3: the log is valid. What was replayed may have been read from
	// the page cache of a previous incarnation that never managed to fsync
	// it, so make it durable before acting on it (deleting the segments it
	// supersedes, or appending after it).
	if base < 0 {
		if err := w.removeSegments(drop); err != nil {
			return err
		}
		w.log.Info("wal: creating new log", "dir", w.dir)
		return w.createGenesis()
	}
	for i := base; i < tail; i++ {
		if err := w.syncSegment(segs[i].seq); err != nil {
			return err
		}
	}
	t := &segs[tail]
	f, err := w.fs.OpenReadWrite(w.segPath(t.seq))
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	w.f = f
	if validLen < t.size {
		w.log.Warn("wal: truncating torn write at end of log",
			"segment", segmentName(t.seq), "offset", validLen, "discarded_bytes", t.size-validLen)
		if err := f.Truncate(validLen); err != nil {
			return fmt.Errorf("wal: truncating torn tail: %w", err)
		}
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("wal: syncing segment: %w", err)
	}
	if err := w.fs.SyncDir(w.dir); err != nil {
		return fmt.Errorf("wal: syncing directory: %w", err)
	}
	remove := drop
	for i := 0; i < base; i++ {
		remove = append(remove, segs[i].seq)
	}
	if err := w.removeSegments(remove); err != nil {
		return err
	}
	w.seq = t.seq
	w.segSize = validLen
	w.baseSeq = segs[base].seq
	w.olderSize = olderSize
	w.lastCRC = prev
	w.log.Info("wal: recovered", "dir", w.dir, "segments", tail-base+1, "records", records,
		"removed_segments", len(remove))
	return nil
}

// syncSegment fsyncs an existing segment.
func (w *WAL) syncSegment(seq uint64) error {
	f, err := w.fs.Open(w.segPath(seq))
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(serr, cerr); err != nil {
		return fmt.Errorf("wal: syncing segment %s: %w", segmentName(seq), err)
	}
	return nil
}

// removeSegments durably removes segments during recovery.
func (w *WAL) removeSegments(seqs []uint64) error {
	for _, seq := range seqs {
		if err := w.fs.Remove(w.segPath(seq)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("wal: removing obsolete segment: %w", err)
		}
	}
	if len(seqs) == 0 {
		return nil
	}
	if err := w.fs.SyncDir(w.dir); err != nil {
		return fmt.Errorf("wal: syncing directory: %w", err)
	}
	return nil
}

// checkCheckpoint reports whether checkpoint segment s contains a valid
// commit record. A damaged frame before the commit is acceptable only in
// the last segment and only if it looks like a torn write.
func (w *WAL) checkCheckpoint(s *segInfo, isTail bool) (bool, error) {
	if s.hdr.seed != checkpointSeed(s.seq) {
		return false, corruptf(s.seq, 0, "checkpoint segment has a wrong chain seed")
	}
	f, err := w.fs.Open(w.segPath(s.seq))
	if err != nil {
		return false, fmt.Errorf("wal: %w", err)
	}
	defer f.Close()
	r := newSegReader(f, s.seq, s.size, s.hdr.seed)
	var count uint64
	for {
		off := r.off
		typ, data, err := r.next()
		if err == io.EOF {
			return false, nil
		}
		var bad *badFrame
		if errors.As(err, &bad) {
			if !isTail {
				return false, corruptf(s.seq, bad.off, "%s", bad.reason)
			}
			why, err := r.classifyBad(bad)
			if err != nil {
				return false, err
			}
			if why != "" {
				return false, corruptf(s.seq, bad.off, "%s followed by %s", bad.reason, why)
			}
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if typ == recTypeInternal {
			if err := decodeCommit(data, s.seq, count); err != nil {
				return false, corruptf(s.seq, off, "%v", err)
			}
			return true, nil
		}
		count++
	}
}

// replaySegment replays the records of segment s. It returns the length of
// the valid prefix of the segment, the checksum of its last frame and the
// number of records replayed. A damaged frame is tolerated (as a torn
// write, ending the valid prefix) only in the last segment.
func (w *WAL) replaySegment(s *segInfo, isBase, isTail bool, replay func(Record) error) (int64, uint32, int, error) {
	f, err := w.fs.Open(w.segPath(s.seq))
	if err != nil {
		return 0, 0, 0, fmt.Errorf("wal: %w", err)
	}
	defer f.Close()
	r := newSegReader(f, s.seq, s.size, s.hdr.seed)
	inCheckpoint := isBase // reading the checkpoint's live records
	var count uint64
	n := 0
	for {
		off := r.off
		typ, data, err := r.next()
		if err == io.EOF {
			break
		}
		var bad *badFrame
		if errors.As(err, &bad) {
			if !isTail {
				return 0, 0, 0, corruptf(s.seq, bad.off, "%s", bad.reason)
			}
			why, err := r.classifyBad(bad)
			if err != nil {
				return 0, 0, 0, err
			}
			if why != "" {
				return 0, 0, 0, corruptf(s.seq, bad.off, "%s followed by %s", bad.reason, why)
			}
			if inCheckpoint {
				// checkCheckpoint found the commit; reaching here means the
				// file changed under us.
				return 0, 0, 0, corruptf(s.seq, bad.off, "checkpoint commit record missing")
			}
			return bad.off, r.prev, n, nil
		}
		if err != nil {
			return 0, 0, 0, err
		}
		if typ == recTypeInternal {
			if !inCheckpoint {
				return 0, 0, 0, corruptf(s.seq, off, "unexpected internal record")
			}
			if err := decodeCommit(data, s.seq, count); err != nil {
				return 0, 0, 0, corruptf(s.seq, off, "%v", err)
			}
			inCheckpoint = false
			continue
		}
		if inCheckpoint {
			count++
		}
		if replay != nil {
			if err := replay(Record{Type: typ, Data: data}); err != nil {
				return 0, 0, 0, fmt.Errorf("wal: replay: %w", err)
			}
		}
		n++
	}
	if inCheckpoint {
		return 0, 0, 0, corruptf(s.seq, -1, "checkpoint commit record missing")
	}
	return r.off, r.prev, n, nil
}

// createSegment creates segment seq and makes its header and directory
// entry durable before returning, so that a segment holding records always
// has a valid header and every segment preceding it exists.
func (w *WAL) createSegment(seq uint64, flags uint8, seed uint32) (vfs.File, error) {
	f, err := w.fs.Create(w.segPath(seq))
	if err != nil {
		return nil, err
	}
	hdr := segmentHeader{flags: flags, seq: seq, seed: seed}
	if _, err := f.Write(hdr.encode()); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := w.fs.SyncDir(w.dir); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// createGenesis creates the first segment of a new log: an empty, committed
// checkpoint.
func (w *WAL) createGenesis() error {
	const seq = 1
	seed := checkpointSeed(seq)
	f, err := w.createSegment(seq, flagCheckpoint|flagGenesis, seed)
	if err != nil {
		return fmt.Errorf("wal: creating segment: %w", err)
	}
	buf, crc := appendFrame(nil, seed, recTypeInternal, encodeCommit(seq, 0))
	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: writing segment: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: syncing segment: %w", err)
	}
	w.f = f
	w.seq, w.baseSeq = seq, seq
	w.segSize = segmentHeaderSize + int64(len(buf))
	w.lastCRC = crc
	return nil
}

func validate(recs []Record) error {
	for i := range recs {
		if recs[i].Type == recTypeInternal {
			return ErrReservedType
		}
		if len(recs[i].Data) > MaxRecordSize {
			return fmt.Errorf("%w: %d bytes", ErrRecordTooLarge, len(recs[i].Data))
		}
	}
	return nil
}

// usable returns the error that prevents the WAL from being used, if any.
func (w *WAL) usable() error {
	if w.closed {
		return ErrClosed
	}
	return w.err
}

// fail makes err sticky. Any failed write, fsync or segment switch leaves
// the files in an unknown state (and a failed fsync may have discarded
// dirty pages), so the WAL refuses further use; reopening recovers.
func (w *WAL) fail(op string, err error) error {
	w.err = fmt.Errorf("wal: %s failed, log is unusable until reopened: %w", op, err)
	w.log.Error("wal: fatal I/O error", "op", op, "segment", segmentName(w.seq), "err", err)
	return w.err
}

// Append adds records to the log. They are buffered and written to the
// current segment, and become durable only once Sync (or Close) returns
// nil. Records are validated before anything is appended: Append returns
// ErrReservedType or ErrRecordTooLarge without appending anything. An I/O
// error makes the WAL unusable.
//
// Append may switch to a new segment; doing so fsyncs the current segment.
// The caller may reuse the Data buffers once Append returns.
func (w *WAL) Append(recs ...Record) error {
	if err := validate(recs); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	for i := range recs {
		if w.segSize >= w.segmentSize && w.segSize > segmentHeaderSize {
			if err := w.roll(); err != nil {
				return err
			}
		}
		w.buf, w.lastCRC = appendFrame(w.buf, w.lastCRC, recs[i].Type, recs[i].Data)
		w.segSize += frameHeaderSize + int64(len(recs[i].Data))
		if len(w.buf) >= flushThreshold {
			if err := w.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

// flush writes the buffered frames to the current segment.
func (w *WAL) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	if _, err := w.f.Write(w.buf); err != nil {
		return w.fail("write", err)
	}
	w.unsynced = true
	if cap(w.buf) > maxRetainedBuf {
		w.buf = nil
	} else {
		w.buf = w.buf[:0]
	}
	return nil
}

func (w *WAL) syncLocked() error {
	if err := w.flush(); err != nil {
		return err
	}
	if !w.unsynced {
		return nil
	}
	if err := w.f.Sync(); err != nil {
		return w.fail("fsync", err)
	}
	w.unsynced = false
	return nil
}

// Sync makes every record appended so far durable. If it returns an error
// the WAL is unusable: fsync failures are not retryable, because the
// kernel may have dropped the dirty data it failed to write. Every later
// call returns the same error; Close and reopen to recover.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	return w.syncLocked()
}

// roll switches to a new segment. The current segment is synced first so
// that only the last segment can ever end in a torn write.
func (w *WAL) roll() error {
	if err := w.syncLocked(); err != nil {
		return err
	}
	old := w.f
	w.f = nil
	if err := old.Close(); err != nil {
		return w.fail("close segment", err)
	}
	f, err := w.createSegment(w.seq+1, 0, w.lastCRC)
	if err != nil {
		return w.fail("create segment", err)
	}
	w.f = f
	w.olderSize += w.segSize
	w.seq++
	w.segSize = segmentHeaderSize
	return nil
}

// Checkpoint atomically replaces the whole content of the log with live:
// after it returns nil, a reopened WAL replays exactly live followed by the
// records appended after the checkpoint. Records appended before the
// checkpoint that were not yet synced need not be made durable.
//
// Checkpoint writes live and a commit record to a new checkpoint segment,
// makes it durable, and then deletes all older segments. If it returns an
// error the WAL is unusable, and a reopened WAL replays either the state
// before the checkpoint (some prefix of the unsynced records included) or
// live. Failure to delete an obsolete segment is not an error: the
// segment is deleted later (by the next Checkpoint or Open).
func (w *WAL) Checkpoint(live []Record) error {
	if err := validate(live); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	// Write out what is buffered so the old segment stays a consistent
	// prefix of what was appended; it need not be synced.
	if err := w.flush(); err != nil {
		return err
	}
	seq := w.seq + 1
	seed := checkpointSeed(seq)
	f, err := w.createSegment(seq, flagCheckpoint, seed)
	if err != nil {
		return w.fail("create checkpoint segment", err)
	}
	size := int64(segmentHeaderSize)
	prev := seed
	buf := w.buf[:0]
	for i := range live {
		buf, prev = appendFrame(buf, prev, live[i].Type, live[i].Data)
		size += frameHeaderSize + int64(len(live[i].Data))
		if len(buf) >= flushThreshold {
			if _, err := f.Write(buf); err != nil {
				_ = f.Close()
				return w.fail("write checkpoint", err)
			}
			buf = buf[:0]
		}
	}
	buf, prev = appendFrame(buf, prev, recTypeInternal, encodeCommit(seq, uint64(len(live))))
	size += int64(frameHeaderSize + commitDataSize)
	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		return w.fail("write checkpoint", err)
	}
	if cap(buf) <= maxRetainedBuf {
		w.buf = buf[:0]
	} else {
		w.buf = nil
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return w.fail("fsync checkpoint", err)
	}

	// The checkpoint is committed. Switch to it and delete history.
	old, oldSeq := w.f, w.seq
	w.f = f
	w.seq = seq
	w.segSize = size
	w.lastCRC = prev
	w.unsynced = false
	w.olderSize = 0
	if err := old.Close(); err != nil {
		w.log.Warn("wal: closing superseded segment", "segment", segmentName(oldSeq), "err", err)
	}
	obsolete := w.obsolete
	w.obsolete = nil
	for s := w.baseSeq; s < seq; s++ {
		obsolete = append(obsolete, s)
	}
	w.baseSeq = seq
	for _, s := range obsolete {
		if err := w.fs.Remove(w.segPath(s)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			w.log.Warn("wal: removing obsolete segment", "segment", segmentName(s), "err", err)
			w.obsolete = append(w.obsolete, s)
		}
	}
	if err := w.fs.SyncDir(w.dir); err != nil {
		return w.fail("sync directory", err)
	}
	return nil
}

// Size returns the total size in bytes of the live segments, including
// buffered data. It can be used to decide when to Checkpoint.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.olderSize + w.segSize
}

// Close syncs any appended records, closes the current segment and
// releases the directory lock. If the WAL had failed, Close releases its
// resources and returns the sticky error. Calling Close twice returns
// ErrClosed.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	err := w.err
	if err == nil {
		err = w.syncLocked()
	}
	w.closed = true
	if w.f != nil {
		if cerr := w.f.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("wal: closing segment: %w", cerr)
		}
		w.f = nil
	}
	if lerr := w.lock.Close(); lerr != nil && err == nil {
		err = fmt.Errorf("wal: releasing lock: %w", lerr)
	}
	return err
}
