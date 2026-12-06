package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
)

// On-disk format constants. See doc.go for the layout.
const (
	// MaxRecordSize is the largest Record.Data accepted by Append and
	// Checkpoint.
	MaxRecordSize = 256 << 20

	// DefaultSegmentSize is the default Options.SegmentSize.
	DefaultSegmentSize = 64 << 20

	segmentHeaderSize = 24
	frameHeaderSize   = 9 // crc(4) length(4) type(1)

	formatVersion = 1

	flagCheckpoint = 1 << 0 // segment starts with a checkpoint
	flagGenesis    = 1 << 1 // first segment of a new WAL (always a checkpoint)
	knownFlags     = flagCheckpoint | flagGenesis

	// recTypeInternal is the reserved record type used for internal
	// records. The first data byte selects the internal record kind.
	recTypeInternal = 0
	internalCommit  = 1
	commitDataSize  = 1 + 8 + 8 // kind, segment seq, live record count

	segmentSuffix = ".wal"
	lockFileName  = "LOCK"
)

var segmentMagic = [6]byte{'Q', 'P', 'X', 'W', 'A', 'L'}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Errors returned by the WAL.
var (
	// ErrCorrupt is wrapped (via *CorruptionError) by errors that report
	// damage to the log that cannot be explained by a crash during a
	// write: for example a checksum mismatch followed by valid records, a
	// bad record in a segment that is not the last one, or a missing
	// segment.
	ErrCorrupt = errors.New("wal: corrupt log")

	// ErrClosed is returned by operations on a closed WAL.
	ErrClosed = errors.New("wal: closed")

	// ErrReservedType is returned when a record uses type 0, which is
	// reserved for internal records.
	ErrReservedType = errors.New("wal: record type 0 is reserved")

	// ErrRecordTooLarge is returned for records larger than MaxRecordSize.
	ErrRecordTooLarge = errors.New("wal: record too large")
)

// CorruptionError describes mid-log corruption. It wraps ErrCorrupt.
type CorruptionError struct {
	Segment string // segment file name (base name)
	Offset  int64  // byte offset of the damaged frame or header; -1 if not applicable
	Reason  string
}

func (e *CorruptionError) Error() string {
	if e.Offset < 0 {
		return fmt.Sprintf("%v: segment %s: %s", ErrCorrupt, e.Segment, e.Reason)
	}
	return fmt.Sprintf("%v: segment %s at offset %d: %s", ErrCorrupt, e.Segment, e.Offset, e.Reason)
}

// Unwrap returns ErrCorrupt.
func (e *CorruptionError) Unwrap() error { return ErrCorrupt }

func corruptf(seq uint64, off int64, format string, args ...any) error {
	return &CorruptionError{Segment: segmentName(seq), Offset: off, Reason: fmt.Sprintf(format, args...)}
}

func segmentName(seq uint64) string { return fmt.Sprintf("%016x%s", seq, segmentSuffix) }

// parseSegmentName parses a segment file name, accepting only the exact
// form produced by segmentName.
func parseSegmentName(name string) (uint64, bool) {
	hex, ok := strings.CutSuffix(name, segmentSuffix)
	if !ok || len(hex) != 16 {
		return 0, false
	}
	for _, c := range []byte(hex) {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return 0, false
		}
	}
	seq, err := strconv.ParseUint(hex, 16, 64)
	if err != nil || seq == 0 {
		return 0, false
	}
	return seq, true
}

// checkpointSeed is the chain seed of a checkpoint segment. It depends on
// the segment's sequence number so that frames copied from another
// checkpoint segment do not validate.
func checkpointSeed(seq uint64) uint32 {
	var b [len("quepaxa-wal-checkpoint") + 8]byte
	n := copy(b[:], "quepaxa-wal-checkpoint")
	binary.LittleEndian.PutUint64(b[n:], seq)
	return crc32.Checksum(b[:], castagnoli)
}

type segmentHeader struct {
	flags uint8
	seq   uint64
	seed  uint32
}

func (h segmentHeader) isCheckpoint() bool { return h.flags&flagCheckpoint != 0 }

func (h segmentHeader) encode() []byte {
	b := make([]byte, segmentHeaderSize)
	copy(b, segmentMagic[:])
	b[6] = formatVersion
	b[7] = h.flags
	binary.LittleEndian.PutUint64(b[8:], h.seq)
	binary.LittleEndian.PutUint32(b[16:], h.seed)
	binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli))
	return b
}

// errBadHeader marks a header that is damaged (as opposed to well-formed
// but unsupported). A damaged header on a segment no longer than a header
// is a torn segment creation.
var errBadHeader = errors.New("damaged segment header")

func decodeHeader(b []byte) (segmentHeader, error) {
	if len(b) < segmentHeaderSize {
		return segmentHeader{}, fmt.Errorf("%w: short header (%d bytes)", errBadHeader, len(b))
	}
	if [6]byte(b[:6]) != segmentMagic {
		return segmentHeader{}, fmt.Errorf("%w: bad magic", errBadHeader)
	}
	if got, want := binary.LittleEndian.Uint32(b[20:]), crc32.Checksum(b[:20], castagnoli); got != want {
		return segmentHeader{}, fmt.Errorf("%w: header checksum mismatch", errBadHeader)
	}
	h := segmentHeader{
		flags: b[7],
		seq:   binary.LittleEndian.Uint64(b[8:]),
		seed:  binary.LittleEndian.Uint32(b[16:]),
	}
	if b[6] != formatVersion {
		return h, fmt.Errorf("wal: unsupported segment format version %d", b[6])
	}
	if h.flags&^knownFlags != 0 {
		return h, fmt.Errorf("wal: unsupported segment flags %#x", h.flags)
	}
	if h.flags&flagGenesis != 0 && h.flags&flagCheckpoint == 0 {
		return h, fmt.Errorf("%w: genesis segment is not a checkpoint", errBadHeader)
	}
	return h, nil
}

// frameCRC computes the chained checksum of a frame: CRC-32C over the
// previous frame's checksum (or the segment seed), the length and type
// fields, and the data.
func frameCRC(prev uint32, lenType []byte, data []byte) uint32 {
	// Equivalent to crc32.Update(0, castagnoli, littleEndian(prev)), folded
	// in by hand so that no scratch buffer escapes to the heap.
	c := ^uint32(0)
	for i := range 4 {
		c = castagnoli[byte(c)^byte(prev>>(8*i))] ^ (c >> 8)
	}
	c = crc32.Update(^c, castagnoli, lenType)
	return crc32.Update(c, castagnoli, data)
}

// appendFrame appends the encoding of a frame to buf and returns the new
// buffer and the frame's checksum.
func appendFrame(buf []byte, prev uint32, typ uint8, data []byte) ([]byte, uint32) {
	start := len(buf)
	buf = append(buf, make([]byte, frameHeaderSize)...)
	buf = append(buf, data...)
	h := buf[start : start+frameHeaderSize]
	binary.LittleEndian.PutUint32(h[4:], uint32(len(data)))
	h[8] = typ
	crc := frameCRC(prev, h[4:9], data)
	binary.LittleEndian.PutUint32(h[0:], crc)
	return buf, crc
}

func encodeCommit(seq, count uint64) []byte {
	b := make([]byte, commitDataSize)
	b[0] = internalCommit
	binary.LittleEndian.PutUint64(b[1:], seq)
	binary.LittleEndian.PutUint64(b[9:], count)
	return b
}

// decodeCommit validates a checkpoint-commit payload.
func decodeCommit(data []byte, seq, count uint64) error {
	if len(data) != commitDataSize || data[0] != internalCommit {
		return errors.New("malformed internal record")
	}
	if got := binary.LittleEndian.Uint64(data[1:]); got != seq {
		return fmt.Errorf("checkpoint commit names segment %d", got)
	}
	if got := binary.LittleEndian.Uint64(data[9:]); got != count {
		return fmt.Errorf("checkpoint commit counts %d records, found %d", got, count)
	}
	return nil
}
