package wal

import (
	"testing"

	"github.com/zachaller/quepaxa-go/vfs"
)

func benchmarkAppendSync(b *testing.B, batch int) {
	run := func(b *testing.B, fsys vfs.FS, dir string) {
		w, err := Open(Options{FS: fsys, Dir: dir}, nil)
		if err != nil {
			b.Fatal(err)
		}
		data := make([]byte, 1024)
		for i := range data {
			data[i] = byte(i)
		}
		rs := make([]Record, batch)
		for i := range rs {
			rs[i] = Record{Type: 1, Data: data}
		}
		b.SetBytes(int64(batch * len(data)))
		b.ReportAllocs()
		for b.Loop() {
			if err := w.Append(rs...); err != nil {
				b.Fatal(err)
			}
			if err := w.Sync(); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "records/s")
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("os", func(b *testing.B) { run(b, vfs.Default, b.TempDir()) })
	b.Run("mem", func(b *testing.B) { run(b, vfs.NewMem(), "/wal") })
}

// BenchmarkAppendSync1KiB appends one 1 KiB record per Sync.
func BenchmarkAppendSync1KiB(b *testing.B) { benchmarkAppendSync(b, 1) }

// BenchmarkAppendSyncBatch64 appends a batch of 64 1 KiB records per Sync.
func BenchmarkAppendSyncBatch64(b *testing.B) { benchmarkAppendSync(b, 64) }
