package wal

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/zachaller/quepaxa-go/vfs"
)

const testDir = "/db/wal"

func rec(i int) Record {
	return Record{
		Type: uint8(1 + i%250),
		Data: []byte(fmt.Sprintf("record-%d-%s", i, strings.Repeat("x", i%37))),
	}
}

func recs(from, n int) []Record {
	out := make([]Record, n)
	for i := range out {
		out[i] = rec(from + i)
	}
	return out
}

func collector(dst *[]Record) func(Record) error {
	return func(r Record) error {
		*dst = append(*dst, r)
		return nil
	}
}

func openOpts(t testing.TB, opts Options) (*WAL, []Record) {
	t.Helper()
	var got []Record
	w, err := Open(opts, collector(&got))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return w, got
}

func mustOpen(t testing.TB, fsys vfs.FS, segSize int64) (*WAL, []Record) {
	t.Helper()
	return openOpts(t, Options{FS: fsys, Dir: testDir, SegmentSize: segSize})
}

func sameRecords(a, b []Record) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type || !bytes.Equal(a[i].Data, b[i].Data) {
			return false
		}
	}
	return true
}

func describe(rs []Record) string {
	var b strings.Builder
	for i, r := range rs {
		if i == 8 {
			fmt.Fprintf(&b, "... (%d total)", len(rs))
			break
		}
		fmt.Fprintf(&b, "{%d %.20q} ", r.Type, r.Data)
	}
	return b.String()
}

func assertRecords(t testing.TB, got, want []Record) {
	t.Helper()
	if !sameRecords(got, want) {
		t.Fatalf("records mismatch:\n got  %d: %s\n want %d: %s", len(got), describe(got), len(want), describe(want))
	}
}

func mustAppend(t testing.TB, w *WAL, rs ...Record) {
	t.Helper()
	if err := w.Append(rs...); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func mustSync(t testing.TB, w *WAL) {
	t.Helper()
	if err := w.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func mustClose(t testing.TB, w *WAL) {
	t.Helper()
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func readFile(t testing.TB, fsys vfs.FS, name string) []byte {
	t.Helper()
	f, err := fsys.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// writeFile durably replaces the content of name.
func writeFile(t testing.TB, fsys vfs.FS, name string, data []byte) {
	t.Helper()
	f, err := fsys.Create(name)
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
	if err := fsys.SyncDir(testDir); err != nil {
		t.Fatal(err)
	}
}

func segPath(seq uint64) string { return testDir + "/" + segmentName(seq) }

// segments returns the sequence numbers of the segment files in testDir.
func segments(t testing.TB, fsys vfs.FS) []uint64 {
	t.Helper()
	names, err := fsys.List(testDir)
	if err != nil {
		t.Fatal(err)
	}
	var out []uint64
	for _, n := range names {
		if seq, ok := parseSegmentName(n); ok {
			out = append(out, seq)
		}
	}
	return out
}

// dirSize returns the total size of the segment files in testDir.
func dirSize(t testing.TB, fsys vfs.FS) int64 {
	t.Helper()
	var total int64
	for _, seq := range segments(t, fsys) {
		fi, err := fsys.Stat(segPath(seq))
		if err != nil {
			t.Fatal(err)
		}
		total += fi.Size()
	}
	return total
}

// frameOffsets returns the offsets of the frames in a valid segment.
func frameOffsets(t testing.TB, seg []byte) []int {
	t.Helper()
	var offs []int
	for off := segmentHeaderSize; off < len(seg); {
		offs = append(offs, off)
		n := int(uint32(seg[off+4]) | uint32(seg[off+5])<<8 | uint32(seg[off+6])<<16 | uint32(seg[off+7])<<24)
		off += frameHeaderSize + n
		if off > len(seg) {
			t.Fatalf("segment is not valid at offset %d", offs[len(offs)-1])
		}
	}
	return offs
}
