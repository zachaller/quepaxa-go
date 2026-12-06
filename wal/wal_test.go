package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/zachaller/quepaxa-go/vfs"
)

func TestOpenEmpty(t *testing.T) {
	m := vfs.NewMem()
	w, got := mustOpen(t, m, 0)
	if len(got) != 0 {
		t.Fatalf("fresh WAL replayed %d records", len(got))
	}
	if !slices.Equal(segments(t, m), []uint64{1}) {
		t.Fatalf("segments = %v", segments(t, m))
	}
	if w.Size() != dirSize(t, m) {
		t.Fatalf("Size = %d, files = %d", w.Size(), dirSize(t, m))
	}
	mustClose(t, w)
	// The fresh log is durable even without a Sync by the user.
	c := m.CrashClone(vfs.CrashOptions{})
	w, got = mustOpen(t, c, 0)
	defer w.Close()
	if len(got) != 0 || !slices.Equal(segments(t, c), []uint64{1}) {
		t.Fatalf("after crash: %d records, segments %v", len(got), segments(t, c))
	}
}

func TestOpenOptions(t *testing.T) {
	if _, err := Open(Options{FS: vfs.NewMem()}, nil); err == nil {
		t.Fatal("Open without Dir succeeded")
	}
	m := vfs.NewMem()
	if err := m.MkdirAll("/db", 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := m.Create(testDir)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := Open(Options{FS: m, Dir: testDir}, nil); err == nil {
		t.Fatal("Open on a file succeeded")
	}
	// Defaults: OS filesystem, default segment size, nil replay, logger.
	var logs bytes.Buffer
	dir := t.TempDir() + "/sub/wal"
	w, err := Open(Options{Dir: dir, Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if w.segmentSize != DefaultSegmentSize {
		t.Fatalf("segment size = %d", w.segmentSize)
	}
	mustAppend(t, w, recs(0, 10)...)
	mustClose(t, w)
	w, err = Open(Options{Dir: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustClose(t, w)
	if !strings.Contains(logs.String(), "creating new log") {
		t.Fatalf("logger not used: %s", logs.String())
	}
}

func TestAppendSyncReopen(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	want := recs(0, 100)
	mustAppend(t, w, want[:50]...)
	mustSync(t, w)
	for _, r := range want[50:] {
		mustAppend(t, w, r)
	}
	mustSync(t, w)
	if w.Size() != dirSize(t, m) {
		t.Fatalf("Size = %d, files = %d", w.Size(), dirSize(t, m))
	}
	// Synced records survive a crash.
	w2, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 0)
	assertRecords(t, got, want)
	mustClose(t, w2)
	mustClose(t, w)
	w, got = mustOpen(t, m, 0)
	assertRecords(t, got, want)
	mustClose(t, w)
}

func TestEmptyAndLargeRecords(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	want := []Record{{Type: 1}, {Type: 255, Data: bytes.Repeat([]byte{7}, 3<<20)}, {Type: 2, Data: []byte{}}}
	mustAppend(t, w, want...)
	mustAppend(t, w) // no-op
	mustClose(t, w)
	w, got := mustOpen(t, m, 0)
	defer w.Close()
	assertRecords(t, got, want)
}

func TestReplayDataIsOwned(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	mustAppend(t, w, recs(0, 3)...)
	mustClose(t, w)
	w, got := mustOpen(t, m, 0)
	defer w.Close()
	for i := range got {
		clear(got[i].Data)
	}
	w2, got2 := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 0)
	defer w2.Close()
	assertRecords(t, got2, recs(0, 3))
}

func TestCloseSyncs(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	mustAppend(t, w, recs(0, 5)...)
	mustClose(t, w)
	w, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 0)
	defer w.Close()
	assertRecords(t, got, recs(0, 5))
}

func TestUnsyncedLostDeterministically(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	defer w.Close()
	mustAppend(t, w, recs(0, 5)...)
	mustSync(t, w)
	mustAppend(t, w, recs(5, 5)...)
	w2, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 0)
	defer w2.Close()
	assertRecords(t, got, recs(0, 5))
}

func TestClosed(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	mustClose(t, w)
	if err := w.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close: %v", err)
	}
	if err := w.Append(rec(0)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sync: %v", err)
	}
	if err := w.Checkpoint(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Checkpoint: %v", err)
	}
}

func TestLocked(t *testing.T) {
	for name, fsys := range map[string]vfs.FS{"mem": vfs.NewMem(), "os": vfs.Default} {
		t.Run(name, func(t *testing.T) {
			dir := testDir
			if name == "os" {
				dir = t.TempDir()
			}
			w, err := Open(Options{FS: fsys, Dir: dir}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Open(Options{FS: fsys, Dir: dir}, nil); !errors.Is(err, vfs.ErrLocked) {
				t.Fatalf("second Open: %v", err)
			}
			mustClose(t, w)
			w, err = Open(Options{FS: fsys, Dir: dir}, nil)
			if err != nil {
				t.Fatalf("Open after Close: %v", err)
			}
			mustClose(t, w)
		})
	}
}

func TestInvalidRecords(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	defer w.Close()
	if err := w.Append(rec(0), Record{Type: 0}); !errors.Is(err, ErrReservedType) {
		t.Fatalf("Append type 0: %v", err)
	}
	if err := w.Checkpoint([]Record{{Type: 0}}); !errors.Is(err, ErrReservedType) {
		t.Fatalf("Checkpoint type 0: %v", err)
	}
	big := Record{Type: 1, Data: make([]byte, MaxRecordSize+1)}
	if err := w.Append(big); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("Append too large: %v", err)
	}
	// Invalid input is not sticky and appends nothing.
	mustAppend(t, w, rec(1))
	mustSync(t, w)
	w2, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 0)
	defer w2.Close()
	assertRecords(t, got, []Record{rec(1)})
}

func TestSegmentRollover(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 300)
	var want []Record
	for i := range 200 {
		want = append(want, rec(i))
		mustAppend(t, w, rec(i))
		if i%7 == 0 {
			mustSync(t, w)
		}
	}
	mustSync(t, w)
	segs := segments(t, m)
	if len(segs) < 10 {
		t.Fatalf("only %d segments", len(segs))
	}
	for i, s := range segs {
		if s != uint64(i+1) {
			t.Fatalf("segments not consecutive: %v", segs)
		}
		fi, err := m.Stat(segPath(s))
		if err != nil {
			t.Fatal(err)
		}
		// Soft limit: exceeded by at most one record.
		if fi.Size() > 300+frameHeaderSize+100 {
			t.Fatalf("segment %d has %d bytes", s, fi.Size())
		}
	}
	if w.Size() != dirSize(t, m) {
		t.Fatalf("Size = %d, files = %d", w.Size(), dirSize(t, m))
	}
	// A crash keeps all segments: each is synced before the next exists.
	w2, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 300)
	assertRecords(t, got, want)
	mustClose(t, w2)
	mustClose(t, w)
	w, got = mustOpen(t, m, 300)
	assertRecords(t, got, want)
	if w.Size() != dirSize(t, m) {
		t.Fatalf("after reopen Size = %d, files = %d", w.Size(), dirSize(t, m))
	}
	// Appending continues in the last segment.
	mustAppend(t, w, rec(1000))
	mustClose(t, w)
	w, got = mustOpen(t, m, 300)
	defer w.Close()
	assertRecords(t, got, append(want, rec(1000)))
}

func TestBatchSpansSegments(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 128)
	mustAppend(t, w, recs(0, 50)...)
	mustClose(t, w)
	if n := len(segments(t, m)); n < 5 {
		t.Fatalf("%d segments", n)
	}
	w, got := mustOpen(t, m, 128)
	defer w.Close()
	assertRecords(t, got, recs(0, 50))
}

func TestCheckpointReopen(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 256)
	mustAppend(t, w, recs(0, 100)...)
	mustSync(t, w)
	before := w.Size()
	live := recs(1000, 3)
	if err := w.Checkpoint(live); err != nil {
		t.Fatal(err)
	}
	segs := segments(t, m)
	if len(segs) != 1 {
		t.Fatalf("segments after checkpoint = %v", segs)
	}
	if w.Size() >= before || w.Size() != dirSize(t, m) {
		t.Fatalf("Size = %d (before %d), files = %d", w.Size(), before, dirSize(t, m))
	}
	// The checkpoint is durable without a further Sync.
	w2, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 256)
	assertRecords(t, got, live)
	mustClose(t, w2)

	mustAppend(t, w, recs(2000, 40)...)
	mustClose(t, w)
	w, got = mustOpen(t, m, 256)
	want := append(slices.Clone(live), recs(2000, 40)...)
	assertRecords(t, got, want)
	if err := w.Checkpoint(nil); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, w, rec(5))
	mustClose(t, w)
	w, got = mustOpen(t, m, 256)
	defer w.Close()
	assertRecords(t, got, []Record{rec(5)})
	if s := segments(t, m); len(s) != 1 {
		t.Fatalf("segments = %v", s)
	}
}

func TestCheckpointLarge(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 1024)
	live := make([]Record, 2000)
	for i := range live {
		live[i] = Record{Type: 3, Data: bytes.Repeat([]byte{byte(i)}, 500)}
	}
	if err := w.Checkpoint(live); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, w, rec(1)) // rolls: the checkpoint segment exceeds the limit
	mustClose(t, w)
	if s := segments(t, m); len(s) != 2 {
		t.Fatalf("segments = %v", s)
	}
	w, got := mustOpen(t, m, 1024)
	defer w.Close()
	assertRecords(t, got, append(live, rec(1)))
}

// appendFile durably appends raw bytes to a file.
func appendFile(t *testing.T, fsys vfs.FS, name string, data []byte) {
	t.Helper()
	f, err := fsys.OpenReadWrite(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTornTail(t *testing.T) {
	// A valid frame that the damaged tails below are derived from.
	frame, _ := appendFrame(nil, 12345, 9, bytes.Repeat([]byte("z"), 100))
	cases := map[string][]byte{
		"partial header":         frame[:5],
		"partial data":           frame[:50],
		"length past EOF":        func() []byte { b := slices.Clone(frame[:frameHeaderSize]); b[7] = 0x7f; return b }(),
		"length above max":       func() []byte { b := slices.Clone(frame); b[7] = 0xff; return b }(),
		"zero tail":              make([]byte, 3000),
		"zero tail after header": append(slices.Clone(frame[:frameHeaderSize]), make([]byte, 50)...),
		"bad checksum, last":     func() []byte { b := slices.Clone(frame); b[0] ^= 1; return b }(),
		"random garbage":         []byte("this is not a frame, just garbage that was never synced......"),
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			m := vfs.NewMem()
			w, _ := mustOpen(t, m, 0)
			mustAppend(t, w, recs(0, 10)...)
			mustClose(t, w)
			sizeBefore := dirSize(t, m)
			appendFile(t, m, segPath(1), tail)

			w, got := mustOpen(t, m, 0)
			assertRecords(t, got, recs(0, 10))
			if dirSize(t, m) != sizeBefore {
				t.Fatalf("torn tail not truncated: %d != %d", dirSize(t, m), sizeBefore)
			}
			// The truncation is durable and appending continues correctly.
			mustAppend(t, w, rec(99))
			mustSync(t, w)
			w2, got := mustOpen(t, m.CrashClone(vfs.CrashOptions{}), 0)
			assertRecords(t, got, append(recs(0, 10), rec(99)))
			mustClose(t, w2)
			mustClose(t, w)
		})
	}
}

// buildLog creates a log with two segments of records and returns the
// records and the bytes of the last segment.
func buildLog(t *testing.T) (*vfs.MemFS, []Record) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 600)
	want := recs(0, 80)
	for _, r := range want {
		mustAppend(t, w, r)
	}
	mustClose(t, w)
	if n := len(segments(t, m)); n < 3 {
		t.Fatalf("only %d segments", n)
	}
	return m, want
}

func expectCorrupt(t *testing.T, m *vfs.MemFS, substr string) {
	t.Helper()
	before := dumpDir(t, m)
	_, err := Open(Options{FS: m, Dir: testDir, SegmentSize: 600}, nil)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
	var ce *CorruptionError
	if !errors.As(err, &ce) || ce.Segment == "" {
		t.Fatalf("error %v is not a *CorruptionError with a location", err)
	}
	if !strings.Contains(err.Error(), substr) {
		t.Fatalf("error %q does not mention %q", err, substr)
	}
	if after := dumpDir(t, m); after != before {
		t.Fatal("Open modified a corrupt log")
	}
	// The lock was released.
	l, lerr := m.Lock(testDir + "/LOCK")
	if lerr != nil {
		t.Fatalf("lock not released: %v", lerr)
	}
	_ = l.Close()
}

func dumpDir(t *testing.T, m vfs.FS) string {
	var b strings.Builder
	for _, s := range segments(t, m) {
		fmt.Fprintf(&b, "%d:%x\n", s, crc32.ChecksumIEEE(readFile(t, m, segPath(s))))
	}
	return b.String()
}

// mutate applies fn to the content of a segment file.
func mutate(t *testing.T, m vfs.FS, seq uint64, fn func(b []byte) []byte) {
	t.Helper()
	writeFile(t, m, segPath(seq), fn(readFile(t, m, segPath(seq))))
}

func TestCorruption(t *testing.T) {
	type tc struct {
		mutate func(t *testing.T, m *vfs.MemFS, last uint64)
		substr string
	}
	frameAt := func(t *testing.T, m *vfs.MemFS, seq uint64, i int) int {
		offs := frameOffsets(t, readFile(t, m, segPath(seq)))
		if i < 0 {
			i += len(offs)
		}
		return offs[i]
	}
	cases := map[string]tc{
		"data flip in last segment followed by valid frames": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, last, 0)
			mutate(t, m, last, func(b []byte) []byte { b[off+frameHeaderSize] ^= 0x10; return b })
		}, "checksum mismatch followed by a valid frame"},
		"crc flip in last segment followed by valid frames": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, last, 0)
			mutate(t, m, last, func(b []byte) []byte { b[off] ^= 0x01; return b })
		}, "followed by a valid frame"},
		"type flip in last segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, last, 0)
			mutate(t, m, last, func(b []byte) []byte { b[off+8] ^= 0x40; return b })
		}, "followed by a valid frame"},
		"length corruption in last segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, last, 0)
			mutate(t, m, last, func(b []byte) []byte { b[off+4] += 3; return b })
		}, "followed by valid frames"},
		"length past EOF in last segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, last, 0)
			mutate(t, m, last, func(b []byte) []byte { b[off+6] = 0x01; return b })
		}, "followed by valid frames"},
		"bad frame in earlier segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, 2, -1)
			mutate(t, m, 2, func(b []byte) []byte { b[off+frameHeaderSize] ^= 1; return b })
		}, "checksum mismatch"},
		"truncated earlier segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, 2, func(b []byte) []byte { return b[:len(b)-3] })
		}, "extends past end"},
		"earlier segment lost its last frame": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			off := frameAt(t, m, 2, -1)
			mutate(t, m, 2, func(b []byte) []byte { return b[:off] })
		}, "chain seed"},
		"missing segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			if err := m.Remove(segPath(2)); err != nil {
				t.Fatal(err)
			}
		}, "segment is missing"},
		"missing checkpoint": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			if err := m.Remove(segPath(1)); err != nil {
				t.Fatal(err)
			}
		}, "no committed checkpoint"},
		"damaged header of earlier segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, 2, func(b []byte) []byte { b[10] ^= 1; return b })
		}, "header checksum"},
		"damaged header of last segment with records": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, last, func(b []byte) []byte { b[0] = 'X'; return b })
		}, "bad magic"},
		"header names another segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, 2, func(b []byte) []byte {
				binary.LittleEndian.PutUint64(b[8:], 7)
				binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli))
				return b
			})
		}, "header names segment 7"},
		"checkpoint commit damaged": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, 1, func(b []byte) []byte { b[len(b)-1] ^= 1; return b })
		}, "checksum mismatch"},
		"wrong chain seed": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, last, func(b []byte) []byte {
				b[16] ^= 1
				binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli))
				return b
			})
		}, "chain seed"},
		"genesis flag on later segment": {func(t *testing.T, m *vfs.MemFS, last uint64) {
			mutate(t, m, last, func(b []byte) []byte {
				b[7] = flagGenesis | flagCheckpoint
				binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli))
				return b
			})
		}, "genesis"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			m, _ := buildLog(t)
			segs := segments(t, m)
			c.mutate(t, m, segs[len(segs)-1])
			expectCorrupt(t, m, c.substr)
		})
	}
}

func TestCorruptCheckpointSegment(t *testing.T) {
	newLog := func(t *testing.T) *vfs.MemFS {
		m := vfs.NewMem()
		w, _ := mustOpen(t, m, 0)
		mustAppend(t, w, recs(0, 5)...)
		if err := w.Checkpoint(recs(100, 10)); err != nil {
			t.Fatal(err)
		}
		mustAppend(t, w, recs(200, 5)...)
		mustClose(t, w)
		return m
	}
	t.Run("live record damaged, followed by valid frames", func(t *testing.T) {
		m := newLog(t)
		off := frameOffsets(t, readFile(t, m, segPath(2)))[3]
		mutate(t, m, 2, func(b []byte) []byte { b[off+frameHeaderSize+1] ^= 0x80; return b })
		expectCorrupt(t, m, "followed by a valid frame")
	})
	t.Run("checkpoint segment with wrong seed", func(t *testing.T) {
		m := newLog(t)
		mutate(t, m, 2, func(b []byte) []byte {
			b[16] ^= 1
			binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli))
			return b
		})
		expectCorrupt(t, m, "wrong chain seed")
	})
	t.Run("commit names wrong segment", func(t *testing.T) {
		m := newLog(t)
		seg := readFile(t, m, segPath(2))
		offs := frameOffsets(t, seg)
		off := offs[10] // the commit record
		// Re-encode the segment with a bad commit and valid checksums.
		hdr := seg[:segmentHeaderSize]
		b := slices.Clone(hdr)
		prev := checkpointSeed(2)
		for _, o := range offs {
			n := int(binary.LittleEndian.Uint32(seg[o+4:]))
			typ, data := seg[o+8], seg[o+frameHeaderSize:o+frameHeaderSize+n]
			if o == off {
				data = encodeCommit(9, 10)
			}
			b, prev = appendFrame(b, prev, typ, data)
		}
		writeFile(t, m, segPath(2), b)
		expectCorrupt(t, m, "commit names segment 9")
	})
	t.Run("commit counts wrong number of records", func(t *testing.T) {
		m := vfs.NewMem()
		if err := m.MkdirAll(testDir, 0o755); err != nil {
			t.Fatal(err)
		}
		b := segmentHeader{flags: flagCheckpoint | flagGenesis, seq: 1, seed: checkpointSeed(1)}.encode()
		b, prev := appendFrame(b, checkpointSeed(1), 1, []byte("x"))
		b, _ = appendFrame(b, prev, 0, encodeCommit(1, 5))
		writeFile(t, m, segPath(1), b)
		expectCorrupt(t, m, "counts 5 records, found 1")
	})
	t.Run("malformed internal record", func(t *testing.T) {
		m := vfs.NewMem()
		if err := m.MkdirAll(testDir, 0o755); err != nil {
			t.Fatal(err)
		}
		b := segmentHeader{flags: flagCheckpoint | flagGenesis, seq: 1, seed: checkpointSeed(1)}.encode()
		b, prev := appendFrame(b, checkpointSeed(1), 0, encodeCommit(1, 0))
		b, _ = appendFrame(b, prev, 0, []byte{9})
		writeFile(t, m, segPath(1), b)
		expectCorrupt(t, m, "unexpected internal record")
	})
	t.Run("incomplete checkpoint followed by a segment", func(t *testing.T) {
		m := newLog(t)
		seg := readFile(t, m, segPath(2))
		offs := frameOffsets(t, seg)
		writeFile(t, m, segPath(2), seg[:offs[10]]) // drop the commit and later frames
		writeFile(t, m, segPath(3), segmentHeader{seq: 3, seed: 1}.encode())
		expectCorrupt(t, m, "checkpoint without commit record is followed by later segments")
	})
	t.Run("incomplete non-genesis checkpoint is the only segment", func(t *testing.T) {
		m := newLog(t)
		seg := readFile(t, m, segPath(2))
		writeFile(t, m, segPath(2), seg[:frameOffsets(t, seg)[10]])
		expectCorrupt(t, m, "incomplete segment without a preceding committed checkpoint")
	})
	t.Run("damaged earlier checkpoint segment", func(t *testing.T) {
		m := newLog(t)
		w, _ := mustOpen(t, m, 128)
		mustAppend(t, w, recs(300, 20)...) // rolls into more segments
		mustClose(t, w)
		off := frameOffsets(t, readFile(t, m, segPath(2)))[2]
		mutate(t, m, 2, func(b []byte) []byte { b[off] ^= 1; return b })
		expectCorrupt(t, m, "checksum mismatch")
	})
}

func TestUnsupportedVersion(t *testing.T) {
	for name, fn := range map[string]func(b []byte){
		"version": func(b []byte) { b[6] = 2 },
		"flags":   func(b []byte) { b[7] |= 0x80 },
	} {
		t.Run(name, func(t *testing.T) {
			m, _ := buildLog(t)
			mutate(t, m, 1, func(b []byte) []byte {
				fn(b)
				binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli))
				return b
			})
			// Only checked for segments recovery reads: put the damage in
			// the last one by making it the only one.
			for _, s := range segments(t, m)[1:] {
				if err := m.Remove(segPath(s)); err != nil {
					t.Fatal(err)
				}
			}
			_, err := Open(Options{FS: m, Dir: testDir}, nil)
			if err == nil || errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "unsupported") {
				t.Fatalf("Open = %v", err)
			}
		})
	}
}

func TestTornSegmentCreation(t *testing.T) {
	for _, n := range []int{0, 7, segmentHeaderSize} {
		m, want := buildLog(t)
		last := segments(t, m)[len(segments(t, m))-1]
		hdr := segmentHeader{seq: last + 1, seed: 1}.encode()
		hdr[3] ^= 0xff // damaged
		writeFile(t, m, segPath(last+1), hdr[:n])
		w, got := openOpts(t, Options{FS: m, Dir: testDir, SegmentSize: 600})
		assertRecords(t, got, want)
		if s := segments(t, m); s[len(s)-1] != last {
			t.Fatalf("torn segment not removed: %v", s)
		}
		mustAppend(t, w, rec(77))
		mustClose(t, w)
		w, got = openOpts(t, Options{FS: m, Dir: testDir, SegmentSize: 600})
		assertRecords(t, got, append(want, rec(77)))
		mustClose(t, w)
	}
}

func TestObsoleteSegmentsIgnored(t *testing.T) {
	// Segments older than the base checkpoint are deleted without being
	// read, whatever their content.
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	if err := w.Checkpoint(recs(0, 2)); err != nil {
		t.Fatal(err)
	}
	mustClose(t, w)
	writeFile(t, m, segPath(1), []byte("garbage that is obsolete anyway"))
	if err := m.Remove(testDir + "/LOCK"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, m, testDir+"/notes.txt", []byte("x"))
	writeFile(t, m, testDir+"/0000000000000000.wal", []byte("x")) // seq 0 is invalid: ignored
	writeFile(t, m, testDir+"/000000000000000G.wal", []byte("x"))
	writeFile(t, m, testDir+"/0000000000000001.wal.tmp", []byte("x"))
	w, got := mustOpen(t, m, 0)
	defer w.Close()
	assertRecords(t, got, recs(0, 2))
	if s := segments(t, m); !slices.Equal(s, []uint64{2}) {
		t.Fatalf("segments = %v", s)
	}
	if _, err := m.Stat(testDir + "/notes.txt"); err != nil {
		t.Fatal("unrelated file removed")
	}
}

func TestReplayError(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	mustAppend(t, w, recs(0, 5)...)
	mustClose(t, w)
	boom := errors.New("boom")
	n := 0
	_, err := Open(Options{FS: m, Dir: testDir}, func(Record) error {
		n++
		if n == 3 {
			return boom
		}
		return nil
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Open = %v", err)
	}
	w, got := mustOpen(t, m, 0) // lock released, log intact
	defer w.Close()
	assertRecords(t, got, recs(0, 5))
}

func TestStickySyncError(t *testing.T) {
	m := vfs.NewMem()
	inj := &toggle{}
	fsys := vfs.NewFaulty(m, inj)
	w, _ := mustOpen(t, fsys, 0)
	mustAppend(t, w, recs(0, 5)...)
	mustSync(t, w)
	mustAppend(t, w, recs(5, 5)...)
	inj.set(vfs.OpSync)
	err := w.Sync()
	if !errors.Is(err, vfs.ErrInjected) {
		t.Fatalf("Sync = %v", err)
	}
	inj.set(numOps)
	// Even though the fault is gone, the WAL stays failed.
	for name, fn := range map[string]func() error{
		"Sync":       w.Sync,
		"Append":     func() error { return w.Append(rec(1)) },
		"Checkpoint": func() error { return w.Checkpoint(nil) },
	} {
		if e := fn(); !errors.Is(e, vfs.ErrInjected) || e.Error() != err.Error() {
			t.Fatalf("%s after failure = %v", name, e)
		}
	}
	if e := w.Close(); !errors.Is(e, vfs.ErrInjected) {
		t.Fatalf("Close = %v", e)
	}
	w, got := mustOpen(t, m, 0)
	defer w.Close()
	// The unsynced batch was written (but not synced); either outcome is
	// allowed after a failed sync, here it was not lost because MemFS kept
	// the page cache.
	if !sameRecords(got, recs(0, 5)) && !sameRecords(got, recs(0, 10)) {
		t.Fatalf("got %s", describe(got))
	}
}

const numOps = vfs.Op(255) // an op kind that never occurs

// toggle fails the selected op kind until changed.
type toggle struct {
	mu sync.Mutex
	op vfs.Op
	ok bool
}

func (g *toggle) set(op vfs.Op) {
	g.mu.Lock()
	g.op, g.ok = op, true
	g.mu.Unlock()
}

func (g *toggle) MaybeError(op vfs.Op, path string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ok && op == g.op {
		return fmt.Errorf("%w: %s", vfs.ErrInjected, op)
	}
	return nil
}

func TestStickyWriteError(t *testing.T) {
	m := vfs.NewMem()
	inj := vfs.NewRandomInjector(3, 1, vfs.OpWrite)
	gate := &toggle{}
	pw := partialFS{inj: inj, gate: gate}
	w, _ := mustOpen(t, vfs.NewFaulty(m, pw), 0)
	mustAppend(t, w, recs(0, 5)...)
	mustSync(t, w)
	big := Record{Type: 1, Data: bytes.Repeat([]byte("b"), flushThreshold)}
	gate.set(vfs.OpWrite)
	err := w.Append(big) // exceeds the flush threshold: written immediately
	if !errors.Is(err, vfs.ErrInjected) {
		t.Fatalf("Append = %v", err)
	}
	if e := w.Sync(); e == nil || e.Error() != err.Error() {
		t.Fatalf("Sync after write failure = %v", e)
	}
	_ = w.Close()
	w, got := mustOpen(t, m, 0)
	defer w.Close()
	assertRecords(t, got, recs(0, 5))
	mustAppend(t, w, rec(9))
	mustSync(t, w)
}

// partialFS is an injector failing writes (with a partial write) only
// while gate is set.
type partialFS struct {
	inj  *vfs.RandomInjector
	gate *toggle
}

func (p partialFS) MaybeError(op vfs.Op, path string) error {
	if p.gate.MaybeError(op, path) != nil {
		return p.inj.MaybeError(op, path)
	}
	return nil
}

func (p partialFS) PartialWriteLen(path string, n int) int { return n / 2 }

// outcome describes the states a reopened WAL may legitimately hold after
// a failure: a prefix of all at least as long as durable, or exactly live
// if a Checkpoint(live) was in progress.
type outcome struct {
	durable, all, live []Record
}

func (o outcome) allows(got []Record) bool {
	if o.live != nil && sameRecords(got, o.live) {
		return true
	}
	return isPrefixFrom(got, o.all, len(o.durable))
}

// TestFaultsEverywhere fails each kind of FS operation at each possible
// point of a workload, and checks that the error is reported and that a
// reopened WAL (with or without a crash) holds an allowed state.
func TestFaultsEverywhere(t *testing.T) {
	workload := func(w *WAL) (outcome, error) {
		var o outcome
		for i := range 6 {
			rs := recs(i*10, 10)
			o.all = append(o.all, rs...)
			if err := w.Append(rs...); err != nil {
				return o, err
			}
			if err := w.Sync(); err != nil {
				return o, err
			}
			o.durable = slices.Clone(o.all)
			if i == 3 {
				o.live = recs(500, 4)
				if err := w.Checkpoint(o.live); err != nil {
					return o, err
				}
				o = outcome{durable: o.live, all: slices.Clone(o.live)}
			}
		}
		return o, w.Close()
	}
	ops := []vfs.Op{vfs.OpCreate, vfs.OpOpen, vfs.OpWrite, vfs.OpSync, vfs.OpRemove, vfs.OpSyncDir,
		vfs.OpTruncate, vfs.OpRead, vfs.OpMkdirAll, vfs.OpList, vfs.OpStat, vfs.OpLock}
	for _, op := range ops {
		for n := 0; ; n++ {
			if n > 500 {
				t.Fatalf("%s: workload never completed", op)
			}
			m := vfs.NewMem()
			w, err := Open(Options{FS: vfs.NewFaulty(m, vfs.NewCountInjector(op, n)), Dir: testDir, SegmentSize: 400}, nil)
			var o outcome
			if err == nil {
				o, err = workload(w)
				if err == nil {
					break // fewer than n+1 operations of this kind
				}
				_ = w.Close()
			}
			if !errors.Is(err, vfs.ErrInjected) {
				t.Fatalf("%s#%d: unexpected error %v", op, n, err)
			}
			// First a crash, then a plain restart of the process (the page
			// cache survives). In both cases what Open replays must be
			// durable, which recoverAndCheckDurable verifies.
			for _, crash := range []bool{true, false} {
				fsys := m
				if crash {
					fsys = m.CrashClone(vfs.CrashOptions{})
				}
				got := recoverAndCheckDurable(t, fsys, 400, fmt.Sprintf("%s#%d crash=%v", op, n, crash))
				if !o.allows(got) {
					t.Fatalf("%s#%d crash=%v: got %s; durable %s; all %s; live %s", op, n, crash,
						describe(got), describe(o.durable), describe(o.all), describe(o.live))
				}
			}
		}
	}
}

// isPrefixFrom reports whether got is a prefix of all of length >= min.
func isPrefixFrom(got, all []Record, min int) bool {
	return len(got) >= min && len(got) <= len(all) && sameRecords(got, all[:len(got)])
}

func TestCheckpointRemoveFailure(t *testing.T) {
	m := vfs.NewMem()
	gate := &toggle{}
	w, _ := mustOpen(t, vfs.NewFaulty(m, gate), 200)
	mustAppend(t, w, recs(0, 30)...)
	mustSync(t, w)
	old := segments(t, m)
	gate.set(vfs.OpRemove)
	if err := w.Checkpoint(recs(100, 2)); err != nil {
		t.Fatalf("Checkpoint = %v", err)
	}
	if got := segments(t, m); len(got) != len(old)+1 {
		t.Fatalf("segments = %v", got)
	}
	if w.Size() >= dirSize(t, m) {
		t.Fatal("Size counts obsolete segments")
	}
	// The next checkpoint retries the removal.
	gate.set(numOps)
	if err := w.Checkpoint(recs(200, 2)); err != nil {
		t.Fatal(err)
	}
	if got := segments(t, m); len(got) != 1 {
		t.Fatalf("segments = %v", got)
	}
	mustClose(t, w)

	// And reopening removes them too.
	m = vfs.NewMem()
	gate = &toggle{}
	w, _ = mustOpen(t, vfs.NewFaulty(m, gate), 200)
	mustAppend(t, w, recs(0, 30)...)
	gate.set(vfs.OpRemove)
	if err := w.Checkpoint(recs(100, 2)); err != nil {
		t.Fatal(err)
	}
	mustClose(t, w)
	w, got := mustOpen(t, m, 200)
	defer w.Close()
	assertRecords(t, got, recs(100, 2))
	if s := segments(t, m); len(s) != 1 {
		t.Fatalf("segments = %v", s)
	}
}

func TestConcurrentUse(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 4096)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				if err := w.Append(Record{Type: uint8(g + 1), Data: []byte{byte(i)}}); err != nil {
					t.Error(err)
					return
				}
				if i%10 == 0 {
					if err := w.Sync(); err != nil {
						t.Error(err)
						return
					}
					_ = w.Size()
				}
			}
		}()
	}
	wg.Wait()
	mustClose(t, w)
	w, got := mustOpen(t, m, 4096)
	defer w.Close()
	if len(got) != 800 {
		t.Fatalf("got %d records", len(got))
	}
	// Per-writer order is preserved.
	next := map[uint8]byte{}
	for _, r := range got {
		if r.Data[0] != next[r.Type] {
			t.Fatalf("writer %d: got %d, want %d", r.Type, r.Data[0], next[r.Type])
		}
		next[r.Type]++
	}
}

func TestOSFilesystem(t *testing.T) {
	dir := t.TempDir()
	open := func() (*WAL, []Record) {
		return openOpts(t, Options{Dir: dir, SegmentSize: 1024})
	}
	w, _ := open()
	mustAppend(t, w, recs(0, 100)...)
	mustSync(t, w)
	if err := w.Checkpoint(recs(0, 10)); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, w, recs(10, 50)...)
	mustClose(t, w)
	w, got := open()
	defer w.Close()
	assertRecords(t, got, recs(0, 60))
}

func TestCorruptionErrorFormat(t *testing.T) {
	e := corruptf(3, -1, "x %d", 1)
	if e.Error() != "wal: corrupt log: segment 0000000000000003.wal: x 1" {
		t.Fatal(e.Error())
	}
	e = corruptf(3, 40, "y")
	if e.Error() != "wal: corrupt log: segment 0000000000000003.wal at offset 40: y" {
		t.Fatal(e.Error())
	}
	if !errors.Is(e, ErrCorrupt) {
		t.Fatal("not ErrCorrupt")
	}
}

func TestParseSegmentName(t *testing.T) {
	for name, want := range map[string]uint64{
		"0000000000000001.wal": 1,
		"00000000000000ff.wal": 255,
		"ffffffffffffffff.wal": 1<<64 - 1,
	} {
		if got, ok := parseSegmentName(name); !ok || got != want {
			t.Errorf("%s: %d %v", name, got, ok)
		}
		if segmentName(want) != name {
			t.Errorf("segmentName(%d) = %s", want, segmentName(want))
		}
	}
	for _, name := range []string{"", "1.wal", "0000000000000000.wal", "00000000000000FF.wal", "000000000000000g.wal", "0000000000000001.log", "00000000000000001.wal", "LOCK"} {
		if _, ok := parseSegmentName(name); ok {
			t.Errorf("%q accepted", name)
		}
	}
}

func TestDecodeHeader(t *testing.T) {
	good := segmentHeader{flags: flagCheckpoint, seq: 9, seed: 77}.encode()
	h, err := decodeHeader(good)
	if err != nil || h.seq != 9 || h.seed != 77 || !h.isCheckpoint() {
		t.Fatalf("decode = %+v, %v", h, err)
	}
	bad := func(fn func(b []byte)) error {
		b := slices.Clone(good)
		fn(b)
		_, err := decodeHeader(b)
		return err
	}
	if err := bad(func(b []byte) { b[9] ^= 1 }); !errors.Is(err, errBadHeader) {
		t.Fatal(err)
	}
	if _, err := decodeHeader(good[:10]); !errors.Is(err, errBadHeader) {
		t.Fatal(err)
	}
	reseal := func(b []byte) { binary.LittleEndian.PutUint32(b[20:], crc32.Checksum(b[:20], castagnoli)) }
	if err := bad(func(b []byte) { b[7] = flagGenesis; reseal(b) }); !errors.Is(err, errBadHeader) {
		t.Fatal(err)
	}
}

func TestDecodeCommit(t *testing.T) {
	if err := decodeCommit(encodeCommit(3, 4), 3, 4); err != nil {
		t.Fatal(err)
	}
	for _, d := range [][]byte{nil, {1}, append([]byte{2}, make([]byte, 16)...)} {
		if decodeCommit(d, 0, 0) == nil {
			t.Fatalf("accepted %x", d)
		}
	}
}

func TestZeroFrameNeverValidates(t *testing.T) {
	// The torn-tail heuristics rely on a zero-filled frame never
	// validating, whatever the chain state.
	var zero [frameHeaderSize]byte
	if frameCRC(0, zero[4:9], nil) == 0 {
		t.Fatal("an all-zero frame validates after a zero checksum")
	}
	if findChainedPair(make([]byte, 4096)) >= 0 {
		t.Fatal("zeros contain a chained pair")
	}
}

func TestReadErrorsDuringRecovery(t *testing.T) {
	m, want := buildLog(t)
	for n := 0; ; n++ {
		inj := vfs.NewCountInjector(vfs.OpRead, n)
		w, err := Open(Options{FS: vfs.NewFaulty(m, inj), Dir: testDir, SegmentSize: 600}, nil)
		if err == nil {
			mustClose(t, w)
			break
		}
		if !errors.Is(err, vfs.ErrInjected) || errors.Is(err, ErrCorrupt) {
			t.Fatalf("read failure %d: %v", n, err)
		}
	}
	w, got := mustOpen(t, m, 600)
	defer w.Close()
	assertRecords(t, got, want)
}

func TestReadErrorsDuringTailAnalysis(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	mustAppend(t, w, recs(0, 5)...)
	mustClose(t, w)
	appendFile(t, m, segPath(1), []byte("garbage tail that needs analysis......"))
	for n := 0; ; n++ {
		inj := vfs.NewCountInjector(vfs.OpRead, n)
		w, err := Open(Options{FS: vfs.NewFaulty(m, inj), Dir: testDir}, nil)
		if err == nil {
			mustClose(t, w)
			break
		}
		if !errors.Is(err, vfs.ErrInjected) {
			t.Fatalf("read failure %d: %v", n, err)
		}
	}
}

func TestSegmentShrinksDuringRecovery(t *testing.T) {
	m, _ := buildLog(t)
	last := segments(t, m)[len(segments(t, m))-1]
	shrunk := false
	fsys := vfs.NewFaulty(m, vfs.InjectorFunc(func(op vfs.Op, path string) error {
		if op == vfs.OpRead && strings.HasSuffix(path, segmentName(last)) && !shrunk {
			shrunk = true
			f, err := m.OpenReadWrite(path)
			if err != nil {
				return err
			}
			defer f.Close()
			return f.Truncate(segmentHeaderSize + 3)
		}
		return nil
	}))
	_, err := Open(Options{FS: fsys, Dir: testDir}, nil)
	if err == nil || !strings.Contains(err.Error(), "shrank") {
		t.Fatalf("Open = %v", err)
	}
}

func TestSizeIgnoresUnrelatedFiles(t *testing.T) {
	m := vfs.NewMem()
	w, _ := mustOpen(t, m, 0)
	defer w.Close()
	mustAppend(t, w, rec(1))
	if w.Size() != segmentHeaderSize+int64(frameHeaderSize+commitDataSize)+int64(frameHeaderSize+len(rec(1).Data)) {
		t.Fatalf("Size = %d", w.Size())
	}
	if _, err := m.Stat(testDir + "/LOCK"); err != nil {
		t.Fatal(err)
	}
}
