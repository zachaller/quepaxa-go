package store

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

type fakeClock struct{ t time.Duration }

func (c *fakeClock) now() time.Duration { return c.t }

func applyOp(t *testing.T, s *sm, o op) any {
	t.Helper()
	return s.Apply(quepaxa.CommittedEntry{Entry: qpb.Entry{Data: o.encode()}})
}

func put(t *testing.T, s *sm, key, val string, ttl uint64, c Cond) Result {
	t.Helper()
	return applyOp(t, s, op{kind: opPut, key: key, value: []byte(val), ttlMs: ttl, cond: c}).(Result)
}

func advance(t *testing.T, s *sm, delta uint64) advanced {
	t.Helper()
	seq, _, _ := s.clockState()
	return applyOp(t, s, op{kind: opAdvance, seq: seq, delta: delta}).(advanced)
}

func TestConditionsAndVersions(t *testing.T) {
	c := &fakeClock{}
	s := newSM(1000, 64, c.now)
	r := put(t, s, "a", "1", 0, IfAbsent())
	if !r.OK || r.Version != 1 || r.Rev != 1 || r.Found {
		t.Fatalf("create: %+v", r)
	}
	if r := put(t, s, "a", "2", 0, IfAbsent()); r.OK || r.Version != 1 || !r.Found || r.Rev != 1 {
		t.Fatalf("create again: %+v", r)
	}
	if r := put(t, s, "a", "2", 0, IfVersion(7)); r.OK {
		t.Fatalf("wrong version: %+v", r)
	}
	if r := put(t, s, "a", "2", 0, IfVersion(1)); !r.OK || r.Version != 2 {
		t.Fatalf("cas version: %+v", r)
	}
	if r := put(t, s, "a", "3", 0, IfValue([]byte("1"))); r.OK {
		t.Fatalf("wrong value: %+v", r)
	}
	if r := put(t, s, "a", "3", 0, IfValue([]byte("2"))); !r.OK || r.Version != 3 {
		t.Fatalf("cas value: %+v", r)
	}
	if r := put(t, s, "b", "x", 0, IfVersion(0)); r.OK {
		t.Fatalf("IfVersion(0) on absent key must fail: %+v", r)
	}
	del := func(key string, cnd Cond) Result {
		return applyOp(t, s, op{kind: opDelete, key: key, cond: cnd}).(Result)
	}
	if r := del("a", IfVersion(2)); r.OK {
		t.Fatalf("delete wrong version: %+v", r)
	}
	if r := del("a", IfVersion(3)); !r.OK || !r.Found || r.Rev != 4 {
		t.Fatalf("delete: %+v", r)
	}
	if r := del("a", Cond{}); !r.OK || r.Found || r.Rev != 4 {
		t.Fatalf("delete absent: %+v", r)
	}
	if r := applyOp(t, s, op{kind: opTouch, key: "a", ttlMs: 5}).(Result); r.OK {
		t.Fatalf("touch absent: %+v", r)
	}
	if _, ok, rev := s.get("a"); ok || rev != 4 {
		t.Fatal("a still present")
	}
	if err, ok := s.Apply(quepaxa.CommittedEntry{Entry: qpb.Entry{Data: []byte{9, 9}}}).(error); !ok || !errors.Is(err, errBadOp) {
		t.Fatalf("malformed entry: %v", err)
	}
}

// TestIdleThenArm: after an idle hour, the first Advance carries the whole
// hour, but a key written just before it must not expire on it.
func TestIdleThenArm(t *testing.T) {
	c := &fakeClock{}
	s := newSM(1000, 64, c.now)
	put(t, s, "old", "v", 10, Cond{})
	advance(t, s, 1)
	advance(t, s, 20) // old expires
	if _, ok, _ := s.get("old"); ok {
		t.Fatal("old did not expire")
	}
	if _, _, work := s.clockState(); work {
		t.Fatal("idle store still wants time")
	}
	seq0, _, _ := s.clockState()
	c.t += time.Hour
	put(t, s, "k", "v", 10_000, Cond{})
	seq1, at, work := s.clockState()
	if !work || seq1 != seq0+1 || at != c.t {
		t.Fatalf("first TTL must bump the sequence: seq %d->%d at %v work %v", seq0, seq1, at, work)
	}
	// A stale proposer that measured the idle hour against the old sequence.
	if a := applyOp(t, s, op{kind: opAdvance, seq: seq0, delta: uint64(time.Hour / time.Millisecond)}).(advanced); a.applied {
		t.Fatal("advance for an old sequence applied")
	}
	// Even an Advance that does carry an hour arms the key after it.
	if a := advance(t, s, uint64(time.Hour/time.Millisecond)); !a.applied || a.expired != 0 {
		t.Fatalf("arming advance: %+v", a)
	}
	advance(t, s, 9_999)
	if _, ok, _ := s.get("k"); !ok {
		t.Fatal("k expired early")
	}
	advance(t, s, 1)
	if _, ok, _ := s.get("k"); ok {
		t.Fatal("k did not expire")
	}
}

func TestTouchAndOverwrite(t *testing.T) {
	c := &fakeClock{}
	s := newSM(1000, 64, c.now)
	put(t, s, "k", "v", 100, Cond{})
	advance(t, s, 0) // armed at 100
	advance(t, s, 90)
	if r := applyOp(t, s, op{kind: opTouch, key: "k", ttlMs: 100, cond: IfVersion(1)}).(Result); !r.OK || r.Version != 1 {
		t.Fatalf("touch: %+v", r)
	}
	advance(t, s, 50) // the touch arms first (expiry 190), so the old 100 does not fire
	if _, ok, _ := s.get("k"); !ok {
		t.Fatal("touched key expired on its old TTL")
	}
	put(t, s, "k", "w", 0, Cond{}) // overwrite without TTL clears it
	advance(t, s, 1000)
	if kv, ok, _ := s.get("k"); !ok || kv.TTL || string(kv.Value) != "w" {
		t.Fatalf("overwritten key: %+v %v", kv, ok)
	}
	if _, _, work := s.clockState(); work {
		t.Fatal("no TTL left but time still wanted")
	}
}

func TestExpireCapAndOrder(t *testing.T) {
	c := &fakeClock{}
	s := newSM(2, 64, c.now)
	for _, k := range []string{"d", "c", "b", "a"} {
		put(t, s, k, "v", 10, Cond{})
	}
	put(t, s, "z", "v", 5, Cond{})
	advance(t, s, 0)
	from := s.watch.lo + uint64(s.watch.n)
	if a := advance(t, s, 100); a.expired != 2 {
		t.Fatalf("expired %d, want the cap of 2", a.expired)
	}
	advance(t, s, 0)
	advance(t, s, 0)
	var got []string
	for _, ev := range ringSince(s.watch, from) {
		got = append(got, ev.Key)
	}
	if want := "[z a b c d]"; fmtSlice(got) != want {
		t.Fatalf("expiry order %v, want %s", got, want)
	}
}

func fmtSlice(s []string) string {
	b := []byte("[")
	for i, x := range s {
		if i > 0 {
			b = append(b, ' ')
		}
		b = append(b, x...)
	}
	return string(append(b, ']'))
}

func TestSnapshotRoundTrip(t *testing.T) {
	c := &fakeClock{}
	s := newSM(1000, 64, c.now)
	put(t, s, "a", "1", 0, Cond{})
	put(t, s, "b", "2", 50, Cond{})
	advance(t, s, 10)
	put(t, s, "c", "3", 70, Cond{}) // pending
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	s2 := newSM(1000, 64, c.now)
	if err := s2.Restore(snap); err != nil {
		t.Fatal(err)
	}
	snap2, _ := s2.Snapshot()
	if !bytes.Equal(snap, snap2) {
		t.Fatal("snapshot does not round-trip")
	}
	for _, x := range []*sm{s, s2} {
		advance(t, x, 60)
	}
	a, _ := s.Snapshot()
	b, _ := s2.Snapshot()
	if !bytes.Equal(a, b) {
		t.Fatal("restored replica diverged")
	}
	for _, bad := range [][]byte{{2}, snap[:len(snap)-1], append(append([]byte{}, snap...), 0)} {
		if err := newSM(1, 1, c.now).Restore(bad); err == nil {
			t.Fatalf("malformed snapshot %x accepted", bad)
		}
	}
}

func TestWatchResets(t *testing.T) {
	c := &fakeClock{}
	s := newSM(1000, 4, c.now)
	st := &Store{sm: s}
	st.synced.Store(true)
	ctx := context.Background()
	_, w, err := st.ListAndWatch(ctx, "", Stale())
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "a", "1", 0, Cond{})
	evs, err := w.Next(ctx)
	if err != nil || len(evs) != 1 || evs[0].Rev != 1 {
		t.Fatalf("next: %v %v", evs, err)
	}
	for i := 0; i < 5; i++ {
		put(t, s, "a", "x", 0, Cond{})
	}
	if _, err := w.Next(ctx); !errors.Is(err, ErrReset) {
		t.Fatalf("overflowed watcher: %v", err)
	}
	_, w, _ = st.ListAndWatch(ctx, "", Stale())
	snap, _ := s.Snapshot()
	if err := s.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, ErrReset) {
		t.Fatalf("watcher across a restore: %v", err)
	}
	// Prefix filtering, and waiting for an event.
	_, w, _ = st.ListAndWatch(ctx, "p/", Stale())
	go func() {
		time.Sleep(10 * time.Millisecond)
		s.mu.Lock()
		s.put(&op{kind: opPut, key: "q", value: []byte("1")})
		s.put(&op{kind: opPut, key: "p/1", value: []byte("1")})
		s.watch.notify()
		s.mu.Unlock()
	}()
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	evs, err = w.Next(tctx)
	if err != nil || len(evs) != 1 || evs[0].Key != "p/1" {
		t.Fatalf("prefix watch: %v %v", evs, err)
	}
}

func FuzzDecodeOp(f *testing.F) {
	for _, o := range []op{
		{kind: opPut, key: "k", value: []byte("v"), ttlMs: 5, cond: IfValue([]byte("x"))},
		{kind: opDelete, key: "k", cond: IfVersion(3)},
		{kind: opTouch, key: "k", ttlMs: 9, cond: IfAbsent()},
		{kind: opAdvance, seq: 4, delta: 100},
	} {
		f.Add(o.encode())
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		o, err := decodeOp(data)
		if err != nil {
			return
		}
		// Varints need not be minimal, so compare decoded forms.
		o2, err := decodeOp(o.encode())
		if err != nil || !reflect.DeepEqual(norm(o), norm(o2)) {
			t.Fatalf("re-encoding %x changed it: %+v -> %+v (%v)", data, o, o2, err)
		}
	})
}

func norm(o op) op {
	if len(o.value) == 0 {
		o.value = nil
	}
	if len(o.cond.Value) == 0 {
		o.cond.Value = nil
	}
	return o
}

// FuzzApply applies an arbitrary sequence of entries to two replicas, one
// of which restores from the other's snapshot midway, and checks they agree.
func FuzzApply(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, uint8(3))
	f.Fuzz(func(t *testing.T, script []byte, cut uint8) {
		c := &fakeClock{}
		a := newSM(2, 8, c.now)
		b := newSM(2, 8, c.now)
		keys := []string{"a", "b", "c"}
		for i := 0; i+1 < len(script); i += 2 {
			x, y := script[i], script[i+1]
			var o op
			switch x % 5 {
			case 0, 1:
				o = op{kind: opPut, key: keys[y%3], value: []byte{y}, ttlMs: uint64(y % 7 * 10)}
			case 2:
				o = op{kind: opDelete, key: keys[y%3]}
			case 3:
				o = op{kind: opTouch, key: keys[y%3], ttlMs: uint64(y % 5 * 10)}
			case 4:
				seq, _, _ := a.clockState()
				o = op{kind: opAdvance, seq: seq - uint64(y%2), delta: uint64(y)}
			}
			switch x / 5 % 4 {
			case 1:
				o.cond = IfAbsent()
			case 2:
				o.cond = IfVersion(uint64(y % 8))
			}
			e := quepaxa.CommittedEntry{Entry: qpb.Entry{Data: o.encode()}}
			a.Apply(e)
			if i/2 == int(cut) {
				snap, _ := a.Snapshot()
				if err := b.Restore(snap); err != nil {
					t.Fatal(err)
				}
			} else if i/2 > int(cut) {
				b.Apply(e)
			}
		}
		if len(script)/2 <= int(cut) {
			return
		}
		sa, _ := a.Snapshot()
		sb, _ := b.Snapshot()
		if !bytes.Equal(sa, sb) {
			t.Fatal("replicas diverged")
		}
		if a.armed < 0 || len(a.exp) < a.armed {
			t.Fatalf("bookkeeping: armed %d heap %d", a.armed, len(a.exp))
		}
	})
}
