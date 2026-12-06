// Package wal implements a segmented, checksummed, append-only write-ahead
// log of opaque typed records, with checkpoint-based garbage collection and
// torn-write repair. It stores consensus state, so its first priority is to
// never lose or reorder a record after Sync has returned, and never to
// silently drop data because of corruption it cannot explain.
//
// # Guarantees
//
//   - After Sync (or Close, or Checkpoint) returns nil, every record
//     appended before it survives any crash.
//   - After a crash, Open replays every synced record followed by a
//     (possibly empty) prefix of the records appended after the last
//     successful Sync, in append order. Nothing else is ever replayed.
//   - Checkpoint(live) is atomic: after a crash, the log holds either the
//     previous content or live (plus records appended after the
//     checkpoint).
//   - A failed write or fsync makes the WAL permanently unusable (every
//     method returns the sticky error). fsync failures are not retryable:
//     the kernel may already have discarded the dirty pages. Reopening the
//     WAL recovers from what actually reached the disk.
//   - Damage that a crash cannot explain is reported as an error wrapping
//     ErrCorrupt, not repaired.
//
// The directory is locked with vfs.FS.Lock for the lifetime of the WAL.
//
// # On-disk format
//
// The directory holds a LOCK file and segment files named
// "%016x.wal" after their sequence number (starting at 1, consecutive).
// All integers are little-endian. Each segment starts with a 24-byte
// header:
//
//	magic   [6]byte  "QPXWAL"
//	version uint8    1
//	flags   uint8    bit 0: checkpoint segment; bit 1: genesis (first segment)
//	seq     uint64   segment sequence number (must match the file name)
//	seed    uint32   chain seed (see below)
//	hcrc    uint32   CRC-32C of the preceding 20 bytes
//
// followed by frames:
//
//	crc     uint32   CRC-32C(prev || length || type || data)
//	length  uint32   len(data), at most MaxRecordSize
//	type    uint8    record type; 0 is reserved for internal records
//	data    [length]byte
//
// where prev is the crc of the previous frame, or the segment's seed for
// its first frame. Checksums are thus chained across the whole log: the
// seed of a non-checkpoint segment is the crc of the last frame of the
// previous segment, and the seed of a checkpoint segment is a fixed
// function of its sequence number. Chaining makes stale or misplaced
// frames (from a recycled block, another segment or a lost segment) fail
// validation, and lets recovery verify that consecutive segments really
// follow each other.
//
// A checkpoint segment begins with the live records of the checkpoint,
// followed by a commit record (type 0; data: kind byte 1, segment seq
// uint64, live record count uint64), followed by ordinary records appended
// after the checkpoint. A new log consists of a genesis checkpoint segment
// with zero live records, so every valid log has a committed checkpoint.
//
// # Write protocol
//
//   - A segment's header is written and fsynced, and the directory
//     fsynced, before any record is written to it. Hence a segment with a
//     damaged header can only be an interrupted creation, which must also
//     be no longer than a header.
//   - Before switching to a new segment, the current one is fsynced. Hence
//     only the last segment can end in a torn write.
//   - Checkpoint creates segment N+1 as above, writes the live records and
//     the commit record, fsyncs it, and only then deletes all older
//     segments and fsyncs the directory.
//
// # Recovery
//
// Open walks back from the newest segment to the newest checkpoint segment
// with a valid commit record (the base). Trailing debris of an interrupted
// segment creation or checkpoint is discarded. From the base, it replays
// the checkpoint's live records and every later record, checking segment
// continuity and the checksum chain. In the last segment, a damaged frame
// is treated as a torn write and the segment is truncated there, unless
// valid frames follow it (see below), in which case it is corruption. Any
// damage elsewhere is corruption. Only after the whole log validated and
// replayed does Open act on it: it fsyncs the live segments (what it read
// may only have been in the page cache), truncates the torn tail, fsyncs
// the directory, and then deletes obsolete segments.
//
// One hazard is outside the WAL's control: on some kernels, after an fsync
// failure the dirty pages are marked clean although they never reached the
// disk, so a later reader (even a new process) sees data that is not
// durable and a new fsync reports success. The WAL refuses use after an
// fsync failure; operators should treat such a failure as a reason to
// restart the node from a state that does not depend on the page cache
// (for example after a reboot).
//
// Distinguishing a torn write from corruption is heuristic: a zero-filled
// tail, or a damaged frame with nothing valid after it, is torn; a damaged
// frame followed by a frame that validates (chained from the damaged
// frame's stored or recomputed checksum), or by a pair of adjacent chained
// frames within the next MiB, is corruption.
//
// Recovery reads each segment sequentially and holds at most one record in
// memory at a time, plus about 1 MiB when analysing a damaged tail.
package wal
