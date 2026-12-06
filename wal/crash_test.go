package wal

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/vfs"
)

// crashPoint is an injector that snapshots the filesystem as it would be
// after a power loss just before the at-th operation (counted from the
// last reset). It never fails operations.
type crashPoint struct {
	mem  *vfs.MemFS
	at   int
	n    int
	opts vfs.CrashOptions
	snap *vfs.MemFS
}

// mutating reports whether op can change the filesystem. Crashing before a
// read-only operation is equivalent to crashing before the next mutating
// one, so only mutating operations are crash points.
func mutating(op vfs.Op) bool {
	switch op {
	case vfs.OpCreate, vfs.OpWrite, vfs.OpSync, vfs.OpRename, vfs.OpRemove,
		vfs.OpSyncDir, vfs.OpTruncate, vfs.OpMkdirAll, vfs.OpLock:
		return true
	}
	return false
}

func (c *crashPoint) MaybeError(op vfs.Op, path string) error {
	if !mutating(op) {
		return nil
	}
	c.n++
	if c.n == c.at && c.snap == nil {
		c.snap = c.mem.CrashClone(c.opts)
	}
	return nil
}

func (c *crashPoint) arm(at int, opts vfs.CrashOptions) {
	c.n, c.at, c.opts, c.snap = 0, at, opts, nil
}

// crashVariants returns the crash models exercised at each crash point:
// the minimal durable state, and randomised partial persistence of
// unsynced data with torn writes.
func crashVariants() []func() vfs.CrashOptions {
	v := []func() vfs.CrashOptions{func() vfs.CrashOptions { return vfs.CrashOptions{} }}
	for seed := range uint64(6) {
		v = append(v, func() vfs.CrashOptions {
			return vfs.CrashOptions{Rand: rand.New(rand.NewPCG(seed, 99)), TornWrites: seed%2 == 0, SectorSize: 64}
		})
	}
	return v
}

// recoverAndCheckDurable opens fsys, returns the replayed records, and
// verifies that the recovered state is itself durable: a crash right after
// Open (before any Sync) must recover the same records.
func recoverAndCheckDurable(t *testing.T, fsys *vfs.MemFS, segSize int64, ctx string) []Record {
	t.Helper()
	var got []Record
	w, err := Open(Options{FS: fsys, Dir: testDir, SegmentSize: segSize}, collector(&got))
	if err != nil {
		t.Fatalf("%s: reopen: %v", ctx, err)
	}
	var again []Record
	w2, err := Open(Options{FS: fsys.CrashClone(vfs.CrashOptions{}), Dir: testDir, SegmentSize: segSize}, collector(&again))
	if err != nil {
		t.Fatalf("%s: reopen after crash following recovery: %v", ctx, err)
	}
	if !sameRecords(got, again) {
		t.Fatalf("%s: recovery not durable: %d records, then %d", ctx, len(got), len(again))
	}
	_ = w2.Close()
	// The recovered log accepts appends.
	if err := w.Append(rec(424242)); err != nil {
		t.Fatalf("%s: append after recovery: %v", ctx, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("%s: close after recovery: %v", ctx, err)
	}
	var after []Record
	w3, err := Open(Options{FS: fsys, Dir: testDir, SegmentSize: segSize}, collector(&after))
	if err != nil {
		t.Fatalf("%s: reopen after append: %v", ctx, err)
	}
	_ = w3.Close()
	if !sameRecords(after, append(slices.Clone(got), rec(424242))) {
		t.Fatalf("%s: append after recovery: got %s", ctx, describe(after))
	}
	return got
}

// TestCrashDuringCheckpoint crashes before every filesystem operation
// performed by Checkpoint, under several crash models, and checks that the
// log recovers either the old state (synced records plus a prefix of the
// unsynced ones) or exactly the checkpoint.
func TestCrashDuringCheckpoint(t *testing.T) {
	synced, unsynced, live := recs(0, 40), recs(40, 5), recs(900, 7)
	old := append(slices.Clone(synced), unsynced...)
	sawOld, sawLive := false, false
	for at := 1; ; at++ {
		done := false
		for vi, variant := range crashVariants() {
			m := vfs.NewMem()
			cp := &crashPoint{mem: m}
			w, _ := mustOpen(t, vfs.NewFaulty(m, cp), 300)
			mustAppend(t, w, synced...)
			mustSync(t, w)
			mustAppend(t, w, unsynced...)
			cp.arm(at, variant())
			if err := w.Checkpoint(live); err != nil {
				t.Fatal(err)
			}
			if cp.snap == nil {
				done = true
				break
			}
			_ = w.Close()
			ctx := fmt.Sprintf("crash before op %d, variant %d", at, vi)
			got := recoverAndCheckDurable(t, cp.snap, 300, ctx)
			switch {
			case sameRecords(got, live):
				sawLive = true
			case isPrefixFrom(got, old, len(synced)):
				sawOld = true
			default:
				t.Fatalf("%s: got %s", ctx, describe(got))
			}
		}
		if done {
			t.Logf("Checkpoint performs %d mutating filesystem operations", at-1)
			break
		}
	}
	if !sawOld || !sawLive {
		t.Fatalf("outcomes: old=%v live=%v", sawOld, sawLive)
	}
}

// TestCrashDuringRoll crashes before every operation of an Append+Sync
// that switches segments.
func TestCrashDuringRoll(t *testing.T) {
	const segSize = 200
	for at := 1; ; at++ {
		done := false
		for vi, variant := range crashVariants() {
			m := vfs.NewMem()
			cp := &crashPoint{mem: m}
			w, _ := mustOpen(t, vfs.NewFaulty(m, cp), segSize)
			var synced []Record
			for i := 0; w.Size() < 3*segSize+segSize/2; i++ {
				mustAppend(t, w, rec(i))
				synced = append(synced, rec(i))
			}
			mustSync(t, w)
			batch := recs(1000, 12) // spans at least one segment switch
			cp.arm(at, variant())
			mustAppend(t, w, batch...)
			mustSync(t, w)
			if cp.snap == nil {
				done = true
				break
			}
			_ = w.Close()
			ctx := fmt.Sprintf("crash before op %d, variant %d", at, vi)
			got := recoverAndCheckDurable(t, cp.snap, segSize, ctx)
			if !isPrefixFrom(got, append(slices.Clone(synced), batch...), len(synced)) {
				t.Fatalf("%s: got %s", ctx, describe(got))
			}
		}
		if done {
			break
		}
	}
}

const damagedSegSize = 250

// buildDamaged returns a log that needs every kind of repair: segments made
// obsolete by a checkpoint (whose removal failed), several live segments,
// an incomplete checkpoint at the end, and a possibly torn segment before
// it. The state is fully durable.
func buildDamaged(t *testing.T, seed uint64) *vfs.MemFS {
	t.Helper()
	const segSize = damagedSegSize
	m := vfs.NewMem()
	gate := &toggle{}
	var (
		damaged *vfs.MemFS
		armed   bool
		target  string
		syncs   int
	)
	inj := vfs.InjectorFunc(func(op vfs.Op, path string) error {
		if err := gate.MaybeError(op, path); err != nil {
			return err
		}
		// Once armed, snapshot just before the commit fsync of the
		// checkpoint segment being created.
		if armed && op == vfs.OpCreate && target == "" {
			target = path
		}
		if op == vfs.OpSync && damaged == nil && path == target {
			if syncs++; syncs == 2 {
				damaged = m.CrashClone(vfs.CrashOptions{Rand: rand.New(rand.NewPCG(seed, 5)), TornWrites: true})
			}
		}
		return nil
	})
	w, _ := mustOpen(t, vfs.NewFaulty(m, inj), segSize)
	mustAppend(t, w, recs(0, 20)...)
	gate.set(vfs.OpRemove)
	if err := w.Checkpoint(recs(100, 5)); err != nil { // obsolete segments stay
		t.Fatal(err)
	}
	gate.set(numOps)
	for w.Size() < 6*segSize {
		mustAppend(t, w, rec(int(w.Size())))
		mustSync(t, w)
	}
	mustAppend(t, w, recs(500, 4)...) // unsynced: may be torn
	armed = true
	if err := w.Checkpoint(recs(600, 30)); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if damaged == nil {
		t.Fatal("damaged state not captured")
	}
	if n := len(segments(t, damaged)); n < 4 {
		t.Fatalf("damaged state has only %d segments", n)
	}
	return damaged
}

// TestCrashDuringRecovery crashes before every operation of an Open that
// repairs a damaged log. Recovery is idempotent: every crash must recover
// exactly the same records.
func TestCrashDuringRecovery(t *testing.T) {
	const segSize = damagedSegSize
	for seed := range uint64(4) {
		damaged := buildDamaged(t, seed)
		want := recoverAndCheckDurable(t, damaged.CrashClone(vfs.CrashOptions{}), segSize, "reference")

		for at := 1; ; at++ {
			done := false
			for vi, variant := range crashVariants() {
				fsys := damaged.CrashClone(vfs.CrashOptions{})
				cp := &crashPoint{mem: fsys}
				cp.arm(at, variant())
				w, err := Open(Options{FS: vfs.NewFaulty(fsys, cp), Dir: testDir, SegmentSize: segSize}, nil)
				if err != nil {
					t.Fatal(err)
				}
				_ = w.Close()
				if cp.snap == nil {
					done = true
					break
				}
				ctx := fmt.Sprintf("seed %d: crash before recovery op %d, variant %d", seed, at, vi)
				got := recoverAndCheckDurable(t, cp.snap, segSize, ctx)
				if !sameRecords(got, want) {
					t.Fatalf("%s: got %s, want %s", ctx, describe(got), describe(want))
				}
			}
			if done {
				break
			}
		}
	}
}

// model tracks what a crash may legitimately leave of the log.
type model struct {
	log    []Record // logical content of the log
	synced int      // log[:synced] is durable
}

// allowed describes the acceptable recovery outcomes while an operation is
// in flight: a prefix of all of length >= minLen, or exactly live.
type allowed struct {
	all    []Record
	minLen int
	live   []Record
}

func (a allowed) check(got []Record) bool {
	if a.live != nil && sameRecords(got, a.live) {
		return true
	}
	return isPrefixFrom(got, a.all, a.minLen)
}

// TestRandomizedCrashRecovery runs random workloads of appends, syncs and
// checkpoints (with random record sizes and segment sizes, and occasional
// injected I/O errors), crashes before a random filesystem operation with
// a random crash model (partial persistence, torn writes, reordered
// namespace operations), and checks the recovered records against a model:
// all records synced before the crash, followed by a prefix of the
// unsynced ones, or the checkpoint in flight.
func TestRandomizedCrashRecovery(t *testing.T) {
	iterations := 3000
	if raceEnabled {
		iterations = 1000 // the race detector slows MemFS down ~3x
	}
	if testing.Short() {
		iterations = 300
	}
	start := time.Now()
	for iter := range iterations {
		runCrashIteration(t, uint64(iter))
	}
	t.Logf("%d iterations in %v", iterations, time.Since(start))
}

func runCrashIteration(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 0xc0ffee))
	segSize := []int64{64, 200, 1024, 1 << 20}[rng.IntN(4)]
	m := vfs.NewMem()
	crashAt := 1 + rng.IntN(100)
	errProb := 0.0
	if rng.IntN(4) == 0 {
		errProb = 0.02
	}
	var (
		mdl     model
		inFlite allowed
		ops     int
		snap    *vfs.MemFS
		snapAt  allowed
		failed  bool
	)
	crashOpts := vfs.CrashOptions{Rand: rand.New(rand.NewPCG(seed, 7)), TornWrites: rng.IntN(2) == 0, SectorSize: []int{16, 512}[rng.IntN(2)]}
	if rng.IntN(5) == 0 {
		crashOpts = vfs.CrashOptions{}
	}
	faultRng := rand.New(rand.NewPCG(seed, 13))
	inj := vfs.InjectorFunc(func(op vfs.Op, path string) error {
		if !mutating(op) {
			return nil
		}
		ops++
		if ops == crashAt && snap == nil {
			snap = m.CrashClone(crashOpts)
			snapAt = inFlite
		}
		if errProb > 0 && (op == vfs.OpWrite || op == vfs.OpSync || op == vfs.OpCreate || op == vfs.OpSyncDir) && faultRng.Float64() < errProb {
			return vfs.ErrInjected
		}
		return nil
	})
	fsys := vfs.NewFaulty(m, inj)

	nextID := int(seed) * 1_000_000
	newRec := func() Record {
		nextID++
		data := make([]byte, rng.IntN(300))
		for i := range data {
			data[i] = byte(rng.Uint32())
		}
		return Record{Type: uint8(1 + rng.IntN(255)), Data: append([]byte(fmt.Sprint(nextID)), data...)}
	}

	inFlite = allowed{}
	w, err := Open(Options{FS: fsys, Dir: testDir, SegmentSize: segSize}, nil)
	if err != nil {
		failed = true
	}
	for step := 0; !failed && snap == nil && step < 60; step++ {
		switch r := rng.IntN(10); {
		case r < 6:
			batch := make([]Record, 1+rng.IntN(5))
			for i := range batch {
				batch[i] = newRec()
			}
			all := append(slices.Clone(mdl.log), batch...)
			inFlite = allowed{all: all, minLen: mdl.synced}
			if err := w.Append(batch...); err != nil {
				failed = true
			}
			mdl.log = all
		case r < 9:
			inFlite = allowed{all: mdl.log, minLen: mdl.synced}
			if err := w.Sync(); err != nil {
				failed = true
			} else {
				mdl.synced = len(mdl.log)
			}
		default:
			// Checkpoint a random subset of the log (the "live state").
			var live []Record
			for _, r := range mdl.log {
				if rng.IntN(3) == 0 {
					live = append(live, r)
				}
			}
			if live == nil {
				live = []Record{}
			}
			inFlite = allowed{all: mdl.log, minLen: mdl.synced, live: live}
			if err := w.Checkpoint(live); err != nil {
				failed = true
			} else {
				mdl = model{log: live, synced: len(live)}
			}
		}
	}
	if w != nil {
		if snap == nil && !failed {
			inFlite = allowed{all: mdl.log, minLen: mdl.synced}
		}
		if err := w.Close(); err != nil {
			failed = true
		}
	}
	if snap == nil {
		// No crash happened during the workload: crash now.
		snap = m.CrashClone(crashOpts)
		snapAt = inFlite
		if !failed {
			snapAt = allowed{all: mdl.log, minLen: len(mdl.log)} // Close synced everything
		}
	}
	ctx := fmt.Sprintf("seed %d (segSize %d, crash at op %d, opts %+v)", seed, segSize, crashAt, crashOpts.TornWrites)
	got := recoverAndCheckDurable(t, snap, segSize, ctx)
	if !snapAt.check(got) {
		t.Fatalf("%s: recovered %s\nallowed prefix (min %d) of %s or live %s", ctx, describe(got),
			snapAt.minLen, describe(snapAt.all), describe(snapAt.live))
	}
}

// TestFaultsDuringRecovery fails each kind of operation at every point of
// an Open that repairs a damaged log. Open must report the injected error
// (never ErrCorrupt), and a later Open must recover the reference state.
func TestFaultsDuringRecovery(t *testing.T) {
	damaged := buildDamaged(t, 1)
	want := recoverAndCheckDurable(t, damaged.CrashClone(vfs.CrashOptions{}), damagedSegSize, "reference")
	ops := []vfs.Op{vfs.OpOpen, vfs.OpRead, vfs.OpStat, vfs.OpList, vfs.OpSync, vfs.OpTruncate,
		vfs.OpRemove, vfs.OpSyncDir, vfs.OpLock, vfs.OpCreate, vfs.OpWrite}
	for _, op := range ops {
		for n := 0; ; n++ {
			fsys := damaged.CrashClone(vfs.CrashOptions{})
			w, err := Open(Options{FS: vfs.NewFaulty(fsys, vfs.NewCountInjector(op, n)), Dir: testDir, SegmentSize: damagedSegSize}, nil)
			if err == nil {
				_ = w.Close()
				break
			}
			if !errors.Is(err, vfs.ErrInjected) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s#%d: Open = %v", op, n, err)
			}
			// Crash first: the no-crash pass appends a probe record.
			for _, crash := range []bool{true, false} {
				fs2 := fsys
				if crash {
					fs2 = fsys.CrashClone(vfs.CrashOptions{})
				}
				ctx := fmt.Sprintf("%s#%d crash=%v", op, n, crash)
				if got := recoverAndCheckDurable(t, fs2, damagedSegSize, ctx); !sameRecords(got, want) {
					t.Fatalf("%s: got %s, want %s", ctx, describe(got), describe(want))
				}
			}
		}
	}
}
