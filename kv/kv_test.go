package kv

import (
	"bytes"
	"reflect"
	"testing"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

func apply(s *Store, slot uint64, r Request) Response {
	return s.Apply(quepaxa.CommittedEntry{Slot: slot, Entry: qpb.Entry{Type: qpb.EntryNormal, Data: EncodeRequest(r)}}).(Response)
}

func TestOps(t *testing.T) {
	s := New(0)
	r := apply(s, 1, Request{Op: OpPut, Key: "a", Value: []byte("1")})
	if r.Found || r.Err != "" {
		t.Fatal(r)
	}
	r = apply(s, 2, Request{Op: OpCAS, Key: "a", Expected: []byte("2"), ExpectPresent: true, Value: []byte("3")})
	if r.Succeeded {
		t.Fatal("cas with wrong expectation succeeded")
	}
	r = apply(s, 3, Request{Op: OpCAS, Key: "a", Expected: []byte("1"), ExpectPresent: true, Value: []byte("3")})
	if !r.Succeeded || string(r.Value) != "1" {
		t.Fatal(r)
	}
	r = apply(s, 4, Request{Op: OpCAS, Key: "b", ExpectPresent: false, Value: []byte("x")})
	if !r.Succeeded {
		t.Fatal("create-if-absent failed")
	}
	r = apply(s, 5, Request{Op: OpGet, Key: "a"})
	if !r.Found || string(r.Value) != "3" {
		t.Fatal(r)
	}
	r = apply(s, 6, Request{Op: OpDelete, Key: "a"})
	if !r.Found {
		t.Fatal(r)
	}
	if _, _, ok := s.Get("a"); ok {
		t.Fatal("deleted key present")
	}
	if v, rev, ok := s.Get("b"); !ok || string(v) != "x" || rev != 4 {
		t.Fatal(v, rev, ok)
	}
}

func TestSessions(t *testing.T) {
	s := New(2)
	r1 := apply(s, 1, Request{ClientID: 7, Seq: 1, Op: OpPut, Key: "k", Value: []byte("a")})
	// A retry returns the cached response and does not apply again.
	apply(s, 2, Request{Op: OpPut, Key: "k", Value: []byte("other")})
	r2 := apply(s, 3, Request{ClientID: 7, Seq: 1, Op: OpPut, Key: "k", Value: []byte("a")})
	if !reflect.DeepEqual(r1, r2) {
		t.Fatalf("retry: %v vs %v", r1, r2)
	}
	if v, _, _ := s.Get("k"); string(v) != "other" {
		t.Fatal("retry was applied again")
	}
	apply(s, 4, Request{ClientID: 7, Seq: 2, Op: OpPut, Key: "k", Value: []byte("b")})
	if r := apply(s, 5, Request{ClientID: 7, Seq: 1, Op: OpPut, Key: "k"}); r.Err != ErrStaleSeq.Error() {
		t.Fatal(r)
	}
	// Unknown session with Seq > 1: expired.
	if r := apply(s, 6, Request{ClientID: 8, Seq: 5, Op: OpPut, Key: "k"}); r.Err != ErrSessionExpired.Error() {
		t.Fatal(r)
	}
	// Eviction keeps at most maxSessions (+ amortisation slack).
	for c := uint64(10); c < 20; c++ {
		apply(s, 10+c, Request{ClientID: c, Seq: 1, Op: OpPut, Key: "x"})
	}
	if len(s.sessions) > 2 {
		t.Fatalf("%d sessions", len(s.sessions))
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New(0)
	for i := uint64(1); i <= 50; i++ {
		apply(s, i, Request{ClientID: i % 5, Seq: i/5 + 1, Op: OpPut, Key: string(rune('a' + i%26)), Value: []byte{byte(i)}})
	}
	b1, _ := s.Snapshot()
	s2 := New(0)
	if err := s2.Restore(b1); err != nil {
		t.Fatal(err)
	}
	b2, _ := s2.Snapshot()
	if !bytes.Equal(b1, b2) {
		t.Fatal("snapshot not stable across restore")
	}
	if err := s2.Restore(b1[:len(b1)/2]); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(EncodeRequest(Request{ClientID: 1, Seq: 2, Op: OpCAS, Key: "k", Value: []byte("v"), Expected: []byte("e"), ExpectPresent: true}))
	s := New(0)
	apply(s, 1, Request{ClientID: 1, Seq: 1, Op: OpPut, Key: "k", Value: []byte("v")})
	snap, _ := s.Snapshot()
	f.Add(snap)
	f.Fuzz(func(t *testing.T, b []byte) {
		if r, err := DecodeRequest(b); err == nil {
			r2, err := DecodeRequest(EncodeRequest(r))
			if err != nil || !reflect.DeepEqual(r, r2) {
				t.Fatalf("round trip: %v %v %v", r, r2, err)
			}
		}
		_ = New(0).Restore(b)
	})
}
