package vfs

import (
	"errors"
	"strings"
	"testing"
)

// failOnly returns an injector that fails exactly the given op kind and
// records every op it sees.
func failOnly(target Op, seen *[]Op) Injector {
	return InjectorFunc(func(op Op, path string) error {
		*seen = append(*seen, op)
		if op == target {
			return errors.New("boom: " + op.String())
		}
		return nil
	})
}

func TestFaultyRoutesEveryOp(t *testing.T) {
	setup := func(t *testing.T) *MemFS {
		m := NewMem()
		if err := m.MkdirAll("/d", 0o755); err != nil {
			t.Fatal(err)
		}
		mustWriteFile(t, m, "/d/f", []byte("data"))
		return m
	}
	type action func(fsys FS) error
	fileAction := func(fn func(f File) error) action {
		return func(fsys FS) error {
			f, err := fsys.OpenReadWrite("/d/f")
			if err != nil {
				return err
			}
			defer f.Close()
			return fn(f)
		}
	}
	cases := []struct {
		op  Op
		act action
	}{
		{OpCreate, func(fsys FS) error { _, err := fsys.Create("/d/new"); return err }},
		{OpOpen, func(fsys FS) error { _, err := fsys.Open("/d/f"); return err }},
		{OpOpen, func(fsys FS) error { _, err := fsys.OpenReadWrite("/d/f"); return err }},
		{OpWrite, fileAction(func(f File) error { _, err := f.Write([]byte("x")); return err })},
		{OpSync, fileAction(func(f File) error { return f.Sync() })},
		{OpRename, func(fsys FS) error { return fsys.Rename("/d/f", "/d/g") }},
		{OpRemove, func(fsys FS) error { return fsys.Remove("/d/f") }},
		{OpSyncDir, func(fsys FS) error { return fsys.SyncDir("/d") }},
		{OpTruncate, fileAction(func(f File) error { return f.Truncate(1) })},
		{OpRead, fileAction(func(f File) error { _, err := f.Read(make([]byte, 1)); return err })},
		{OpRead, fileAction(func(f File) error { _, err := f.ReadAt(make([]byte, 1), 0); return err })},
		{OpMkdirAll, func(fsys FS) error { return fsys.MkdirAll("/d/e", 0o755) }},
		{OpList, func(fsys FS) error { _, err := fsys.List("/d"); return err }},
		{OpStat, func(fsys FS) error { _, err := fsys.Stat("/d/f"); return err }},
		{OpStat, fileAction(func(f File) error { _, err := f.Stat(); return err })},
		{OpLock, func(fsys FS) error { _, err := fsys.Lock("/d/LOCK"); return err }},
	}
	for _, c := range cases {
		t.Run(c.op.String(), func(t *testing.T) {
			var seen []Op
			if err := c.act(NewFaulty(setup(t), failOnly(c.op, &seen))); err == nil || !strings.Contains(err.Error(), "boom") {
				t.Fatalf("expected injected error, got %v", err)
			}
			// The same action succeeds without injection.
			var seen2 []Op
			if err := c.act(NewFaulty(setup(t), failOnly(numOps, &seen2))); err != nil {
				t.Fatalf("without injection: %v", err)
			}
			if seen2[len(seen2)-1] != c.op {
				t.Fatalf("last op seen = %v, want %v", seen2[len(seen2)-1], c.op)
			}
		})
	}
}

func TestFaultyFailedOpHasNoEffect(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/f", []byte("x"))
	var seen []Op
	fsys := NewFaulty(m, failOnly(OpRemove, &seen))
	if err := fsys.Remove("/f"); err == nil {
		t.Fatal("expected error")
	}
	if !exists(t, m, "/f") {
		t.Fatal("failed Remove removed the file")
	}
	if fsys.PathJoin("a", "b") != "a/b" {
		t.Fatal("PathJoin not delegated")
	}
}

func TestRandomInjectorPartialWrite(t *testing.T) {
	m := NewMem()
	fsys := NewFaulty(m, NewRandomInjector(7, 1, OpWrite))
	f, err := fsys.Create("/f")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	partial := 0
	for range 20 {
		data := []byte("0123456789abcdef")
		before := len(readFile(t, m, "/f"))
		n, err := f.Write(data)
		if !errors.Is(err, ErrInjected) {
			t.Fatalf("Write err = %v", err)
		}
		if n < 0 || n >= len(data) {
			t.Fatalf("partial write wrote %d of %d", n, len(data))
		}
		got := readFile(t, m, "/f")
		if len(got) != before+n || string(got[before:]) != string(data[:n]) {
			t.Fatalf("file has %q after partial write of %d", got, n)
		}
		if n > 0 {
			partial++
		}
	}
	if partial == 0 {
		t.Fatal("no partial writes happened")
	}
	if n, err := f.Write(nil); n != 0 || !errors.Is(err, ErrInjected) {
		t.Fatalf("empty failed write = %d, %v", n, err)
	}
}

type clampInjector struct{ n int }

func (c clampInjector) MaybeError(op Op, path string) error {
	if op == OpWrite {
		return ErrInjected
	}
	return nil
}
func (c clampInjector) PartialWriteLen(path string, n int) int { return c.n }

func TestPartialWriteLenClamped(t *testing.T) {
	for _, tc := range []struct{ ret, want int }{{-5, 0}, {100, 3}, {2, 2}} {
		m := NewMem()
		f, err := NewFaulty(m, clampInjector{tc.ret}).Create("/f")
		if err != nil {
			t.Fatal(err)
		}
		n, err := f.Write([]byte("abcd"))
		if n != tc.want || !errors.Is(err, ErrInjected) {
			t.Fatalf("ret %d: Write = %d, %v; want %d", tc.ret, n, err, tc.want)
		}
		_ = f.Close()
	}
}

func TestRandomInjectorDeterministic(t *testing.T) {
	seq := func(seed uint64) string {
		inj := NewRandomInjector(seed, 0.3)
		var b strings.Builder
		for i := range 200 {
			if inj.MaybeError(Op(i%int(numOps)), "p") != nil {
				b.WriteByte('x')
			} else {
				b.WriteByte('.')
			}
		}
		return b.String()
	}
	a := seq(1)
	if a != seq(1) {
		t.Fatal("same seed, different faults")
	}
	if !strings.Contains(a, "x") || !strings.Contains(a, ".") {
		t.Fatalf("degenerate sequence %s", a)
	}
	if a == seq(2) {
		t.Fatal("different seeds, same faults")
	}
	never := NewRandomInjector(1, 0)
	always := NewRandomInjector(1, 1, OpSync)
	for range 100 {
		if never.MaybeError(OpWrite, "p") != nil {
			t.Fatal("prob 0 failed")
		}
		if always.MaybeError(OpSync, "p") == nil {
			t.Fatal("prob 1 succeeded")
		}
		if always.MaybeError(OpWrite, "p") != nil {
			t.Fatal("unselected op failed")
		}
	}
	if always.MaybeError(Op(200), "p") != nil {
		t.Fatal("out-of-range op failed")
	}
	if always.PartialWriteLen("p", 0) != 0 {
		t.Fatal("PartialWriteLen(0) != 0")
	}
}

func TestCountInjector(t *testing.T) {
	inj := NewCountInjector(OpSync, 3)
	for i := range 3 {
		if err := inj.MaybeError(OpSync, "p"); err != nil {
			t.Fatalf("op %d failed early: %v", i, err)
		}
		if err := inj.MaybeError(OpWrite, "p"); err != nil {
			t.Fatal("other op failed")
		}
	}
	for range 3 {
		if err := inj.MaybeError(OpSync, "p"); !errors.Is(err, ErrInjected) {
			t.Fatalf("op after N = %v", err)
		}
	}
	if inj.Count() != 6 {
		t.Fatalf("Count = %d", inj.Count())
	}
	// Failed writes write nothing.
	m := NewMem()
	f, err := NewFaulty(m, NewCountInjector(OpWrite, 0)).Create("/f")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := f.Write([]byte("abc")); n != 0 || err == nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if got := readFile(t, m, "/f"); len(got) != 0 {
		t.Fatalf("file = %q", got)
	}
}

func TestOpString(t *testing.T) {
	for op := range numOps {
		if s := op.String(); s == "" || strings.HasPrefix(s, "Op(") {
			t.Errorf("op %d has no name", op)
		}
	}
	if Op(99).String() != "Op(99)" {
		t.Error(Op(99).String())
	}
}
