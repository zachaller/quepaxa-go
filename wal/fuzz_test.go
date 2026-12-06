package wal

import (
	"slices"
	"testing"

	"github.com/zachaller/quepaxa-go/vfs"
)

// FuzzWALRecovery feeds damaged segment files to Open. Open must never
// panic. When it succeeds, it must replay a valid prefix of the original
// records (all of them, if the damage is confined to bytes after them),
// its recovery must be durable, and the log must accept appends.
//
// Modes:
//
//	0: arbitrary bytes as the only segment file
//	1: arbitrary bytes appended after a valid log
//	2: arbitrary bytes written over a valid log at an offset
//	3: arbitrary bytes as an extra segment after a valid log
func FuzzWALRecovery(f *testing.F) {
	valid := func(n int) []byte {
		m := vfs.NewMem()
		w, err := Open(Options{FS: m, Dir: testDir}, nil)
		if err != nil {
			f.Fatal(err)
		}
		_ = w.Append(recs(0, n)...)
		_ = w.Close()
		f, err := m.Open(segPath(1))
		if err != nil {
			panic(err)
		}
		defer f.Close()
		fi, _ := f.Stat()
		b := make([]byte, fi.Size())
		_, _ = f.ReadAt(b, 0)
		return b
	}
	seg3 := valid(3)
	frames := seg3[segmentHeaderSize:]
	f.Add(uint8(0), uint8(0), uint16(0), []byte{})
	f.Add(uint8(0), uint8(0), uint16(0), seg3)
	f.Add(uint8(0), uint8(0), uint16(0), seg3[:len(seg3)-4])
	f.Add(uint8(0), uint8(0), uint16(0), seg3[:segmentHeaderSize])
	f.Add(uint8(1), uint8(5), uint16(0), []byte("garbage"))
	f.Add(uint8(1), uint8(5), uint16(0), make([]byte, 100))
	f.Add(uint8(1), uint8(5), uint16(0), frames)
	f.Add(uint8(1), uint8(2), uint16(0), frames[:20])
	f.Add(uint8(2), uint8(5), uint16(60), []byte{0xff})
	f.Add(uint8(2), uint8(5), uint16(30), []byte{0, 0, 0, 0})
	f.Add(uint8(2), uint8(9), uint16(200), frames)
	f.Add(uint8(3), uint8(4), uint16(0), seg3)
	f.Add(uint8(3), uint8(4), uint16(0), segmentHeader{seq: 2, seed: 7}.encode())

	f.Fuzz(func(t *testing.T, mode uint8, nrec uint8, off uint16, payload []byte) {
		m := vfs.NewMem()
		orig := recs(0, int(nrec%16))
		w, err := Open(Options{FS: m, Dir: testDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Append(orig...); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		seg := readFile(t, m, segPath(1))
		mustKeep := 0 // leading original records that must be replayed on success
		switch mode % 4 {
		case 0:
			writeFile(t, m, segPath(1), payload)
			orig = nil
		case 1:
			writeFile(t, m, segPath(1), append(slices.Clone(seg), payload...))
			mustKeep = len(orig)
		case 2:
			o := int(off) % (len(seg) + 1)
			b := slices.Clone(seg)
			if end := o + len(payload); end > len(b) {
				b = append(b, make([]byte, end-len(b))...)
			}
			copy(b[o:], payload)
			writeFile(t, m, segPath(1), b)
			// Records whose frames end before o are intact. The first
			// frame is the genesis commit.
			offs := frameOffsets(t, seg)
			for i := 1; i < len(offs); i++ {
				end := len(seg)
				if i+1 < len(offs) {
					end = offs[i+1]
				}
				if end <= o {
					mustKeep = i
				}
			}
		case 3:
			writeFile(t, m, segPath(2), payload)
			mustKeep = len(orig)
		}

		var got []Record
		w, err = Open(Options{FS: m, Dir: testDir}, collector(&got))
		if err != nil {
			return // rejecting damaged input is fine; panicking is not
		}
		_ = w.Close()
		if len(got) < mustKeep || !sameRecords(got[:mustKeep], orig[:mustKeep]) {
			t.Fatalf("mode %d: replayed %s, want prefix %s", mode%4, describe(got), describe(orig[:mustKeep]))
		}
		if orig != nil && mode%4 != 2 && !sameRecords(got[:min(len(got), len(orig))], orig[:min(len(got), len(orig))]) {
			t.Fatalf("mode %d: replayed %s, not consistent with %s", mode%4, describe(got), describe(orig))
		}
		// Recovery is idempotent, durable, and leaves a usable log.
		again := recoverAndCheckDurable(t, m, DefaultSegmentSize, "fuzz")
		if !sameRecords(again, got) {
			t.Fatalf("second recovery replayed %d records, first %d", len(again), len(got))
		}
	})
}
