package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/zachaller/quepaxa-go/vfs"
)

// Limits of the search for valid frames after a damaged one (see
// classifyBad). They bound recovery time on a large garbage tail.
const (
	resyncWindow   = 1 << 20 // candidate frame start offsets examined
	resyncMaxFrame = 1 << 16 // largest second frame verified during the search
	readBufferSize = 64 << 10
)

// segReader decodes the frames of one segment sequentially.
type segReader struct {
	f    vfs.File
	seq  uint64
	br   *bufio.Reader
	off  int64  // offset of the next frame
	size int64  // segment size
	prev uint32 // checksum of the previous frame (or the seed)
	hdr  [frameHeaderSize]byte
}

func newSegReader(f vfs.File, seq uint64, size int64, seed uint32) *segReader {
	sr := io.NewSectionReader(f, segmentHeaderSize, size-segmentHeaderSize)
	return &segReader{
		f:    f,
		seq:  seq,
		br:   bufio.NewReaderSize(sr, readBufferSize),
		off:  segmentHeaderSize,
		size: size,
		prev: seed,
	}
}

// badFrame describes a frame that failed validation. It is an internal
// error; callers convert it into a torn-tail truncation or a
// *CorruptionError.
type badFrame struct {
	off      int64
	reason   string
	hasHdr   bool   // the frame header was complete
	stored   uint32 // stored checksum (if hasHdr)
	length   uint32 // stored length (if hasHdr)
	hasData  bool   // the data was read and its checksum computed
	computed uint32
}

func (b *badFrame) Error() string { return fmt.Sprintf("offset %d: %s", b.off, b.reason) }

// next returns the next record. It returns io.EOF at a clean end of the
// segment, a *badFrame if the next frame is invalid, or another error for
// I/O failures.
func (r *segReader) next() (uint8, []byte, error) {
	rem := r.size - r.off
	if rem == 0 {
		return 0, nil, io.EOF
	}
	bad := &badFrame{off: r.off}
	if rem < frameHeaderSize {
		bad.reason = "truncated frame header"
		return 0, nil, bad
	}
	if _, err := io.ReadFull(r.br, r.hdr[:]); err != nil {
		return 0, nil, r.ioErr(err)
	}
	stored := binary.LittleEndian.Uint32(r.hdr[0:])
	n := binary.LittleEndian.Uint32(r.hdr[4:])
	typ := r.hdr[8]
	bad.hasHdr, bad.stored, bad.length = true, stored, n
	if n > MaxRecordSize {
		bad.reason = fmt.Sprintf("record length %d exceeds maximum", n)
		return 0, nil, bad
	}
	if int64(n) > rem-frameHeaderSize {
		bad.reason = fmt.Sprintf("record length %d extends past end of segment", n)
		return 0, nil, bad
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r.br, data); err != nil {
		return 0, nil, r.ioErr(err)
	}
	if c := frameCRC(r.prev, r.hdr[4:9], data); c != stored {
		bad.reason = "checksum mismatch"
		bad.hasData, bad.computed = true, c
		return 0, nil, bad
	}
	r.off += frameHeaderSize + int64(n)
	r.prev = stored
	return typ, data, nil
}

func (r *segReader) ioErr(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = fmt.Errorf("segment shrank while being read: %w", err)
	}
	return fmt.Errorf("wal: reading segment %s: %w", segmentName(r.seq), err)
}

// classifyBad decides whether the damaged frame b at the end of the last
// segment is a torn write (returns "", nil) or mid-log corruption (returns
// a description of the valid data found after it).
//
// A torn write leaves an incomplete or garbled suffix: there is no valid
// frame after the damaged one. Corruption of a frame that was written
// completely (bit rot, a misdirected write, a bug) generally leaves valid
// frames after it. Three checks, from cheapest to most expensive:
//
//  1. If everything from the damaged frame to the end is zero, it is torn
//     (unwritten blocks of a file whose size was extended).
//  2. If the damaged frame's length field is plausible, the frame that
//     would follow it is checked, chained from either the stored or the
//     recomputed checksum of the damaged frame. This detects damage to the
//     data, type or checksum fields of a frame followed by at least one
//     valid frame.
//  3. Otherwise (e.g. a damaged length field), the first resyncWindow
//     bytes after the damaged frame are searched for a pair of adjacent
//     chained frames (the second at most resyncMaxFrame bytes long). A
//     random pair validates with probability 2^-32.
//
// The classification is necessarily heuristic; it errs towards reporting
// corruption only when there is positive evidence of valid later data.
func (r *segReader) classifyBad(b *badFrame) (string, error) {
	zero, err := allZero(r.f, b.off, r.size)
	if err != nil || zero {
		return "", r.wrapIOErr(err)
	}
	if b.hasHdr && b.length <= MaxRecordSize {
		next := b.off + frameHeaderSize + int64(b.length)
		prevs := []uint32{b.stored}
		if b.hasData && b.computed != b.stored {
			prevs = append(prevs, b.computed)
		}
		for _, p := range prevs {
			ok, err := frameValidAt(r.f, next, r.size, p)
			if err != nil {
				return "", r.wrapIOErr(err)
			}
			if ok {
				return fmt.Sprintf("a valid frame at offset %d", next), nil
			}
		}
	}
	start := b.off + 1
	if start >= r.size {
		return "", nil
	}
	end := min(r.size, start+resyncWindow+2*frameHeaderSize+2*resyncMaxFrame)
	buf := make([]byte, end-start)
	if err := readAt(r.f, buf, start); err != nil {
		return "", r.wrapIOErr(err)
	}
	if off := findChainedPair(buf); off >= 0 {
		return fmt.Sprintf("valid frames at offset %d", start+int64(off)), nil
	}
	return "", nil
}

func (r *segReader) wrapIOErr(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("wal: reading segment %s: %w", segmentName(r.seq), err)
}

// findChainedPair returns the offset in buf of the first frame A (starting
// within the first resyncWindow bytes) such that the frame B immediately
// following A validates chained from A's stored checksum, or -1.
func findChainedPair(buf []byte) int {
	limit := min(len(buf), resyncWindow)
	for i := 0; i < limit; i++ {
		if len(buf)-i < 2*frameHeaderSize {
			break
		}
		la := binary.LittleEndian.Uint32(buf[i+4:])
		if uint64(la) > uint64(len(buf)-i-2*frameHeaderSize) {
			continue
		}
		j := i + frameHeaderSize + int(la)
		lb := binary.LittleEndian.Uint32(buf[j+4:])
		if lb > resyncMaxFrame || uint64(lb) > uint64(len(buf)-j-frameHeaderSize) {
			continue
		}
		prev := binary.LittleEndian.Uint32(buf[i:])
		data := buf[j+frameHeaderSize : j+frameHeaderSize+int(lb)]
		if frameCRC(prev, buf[j+4:j+9], data) == binary.LittleEndian.Uint32(buf[j:]) {
			return i
		}
	}
	return -1
}

// frameValidAt reports whether a complete frame at off validates when
// chained from prev.
func frameValidAt(f vfs.File, off, size int64, prev uint32) (bool, error) {
	if off < segmentHeaderSize || size-off < frameHeaderSize {
		return false, nil
	}
	var hdr [frameHeaderSize]byte
	if err := readAt(f, hdr[:], off); err != nil {
		return false, err
	}
	n := binary.LittleEndian.Uint32(hdr[4:])
	if n > MaxRecordSize || int64(n) > size-off-frameHeaderSize {
		return false, nil
	}
	data := make([]byte, n)
	if err := readAt(f, data, off+frameHeaderSize); err != nil {
		return false, err
	}
	return frameCRC(prev, hdr[4:9], data) == binary.LittleEndian.Uint32(hdr[0:]), nil
}

// allZero reports whether f[from:to] contains only zero bytes.
func allZero(f vfs.File, from, to int64) (bool, error) {
	buf := make([]byte, min(to-from, readBufferSize))
	for off := from; off < to; {
		n := min(int64(len(buf)), to-off)
		if err := readAt(f, buf[:n], off); err != nil {
			return false, err
		}
		for _, c := range buf[:n] {
			if c != 0 {
				return false, nil
			}
		}
		off += n
	}
	return true, nil
}

// readAt reads exactly len(b) bytes at off. A short read is reported as
// io.ErrUnexpectedEOF.
func readAt(f vfs.File, b []byte, off int64) error {
	if len(b) == 0 {
		return nil
	}
	n, err := f.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return err
}
