package membership

import (
	"context"
	"strings"
	"testing"

	"github.com/zachaller/quepaxa-go/qpb"
)

func TestRecordCodecAndValidate(t *testing.T) {
	r, self := NewRecord(nil, 42, 3, Reg{UUID: 7, PodName: "a", PodUID: "ua", Addr: "a:1"})
	if self.ID != 1 || r.NextID != 2 || r.Formed || r.Generation != 1 {
		t.Fatalf("new record: %+v self %+v", r, self)
	}
	j := r.Register(Reg{PodName: "b", PodUID: "ub"})
	if j.ID != 2 || r.NextID != 3 || len(r.Joiners) != 1 {
		t.Fatalf("register: %+v", r)
	}
	r.Leaving = []qpb.ReplicaID{2}
	got, err := DecodeRecord(r.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Encode()) != string(r.Encode()) {
		t.Fatalf("round trip: %s != %s", got.Encode(), r.Encode())
	}
	next, s2 := NewRecord(&r, 43, 3, Reg{PodName: "b", PodUID: "ub"})
	if next.Generation != 2 || s2.ID != 3 || next.NextID != 4 {
		t.Fatalf("next generation: %+v %+v", next, s2)
	}
	bad := map[string]func(*Record){
		"duplicate ID":   func(r *Record) { r.Learners = append(r.Learners, r.Voters[0]) },
		"ID past NextID": func(r *Record) { r.Joiners[0].ID = 9 },
		"leaving ghost":  func(r *Record) { r.Leaving = []qpb.ReplicaID{5} },
		"bad phase": func(r *Record) {
			r.Uncertain = &Uncertain{Reg: Reg{ID: 2}, Phase: "x"}
			r.Joiners = nil
			r.Leaving = nil
		},
		"zero target": func(r *Record) { r.Target = 0 },
	}
	for name, f := range bad {
		c := r.Clone()
		f(&c)
		if _, err := DecodeRecord(c.Encode()); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := DecodeRecord([]byte("{")); err == nil || !strings.Contains(err.Error(), "decoding") {
		t.Fatalf("garbage: %v", err)
	}
}

type podMap map[string]Pod

func (m podMap) LoadRecord(context.Context) ([]byte, string, error)          { return nil, "", ErrNoRecord }
func (m podMap) StoreRecord(context.Context, []byte, string) (string, error) { return "", ErrConflict }
func (m podMap) Pod(_ context.Context, name string) (Pod, error)             { return m[name], nil }

func TestCertificatesAndRestartRule(t *testing.T) {
	rec := Record{Generation: 1, NextID: 7, Target: 3,
		Voters: []Reg{{ID: 1, PodName: "a", PodUID: "ua"}, {ID: 2, PodName: "b", PodUID: "ub"}, {ID: 3, PodName: "c", PodUID: "uc"}},
		// 5 is c's restarted container: 3 is dead.
		Joiners:   []Reg{{ID: 5, PodName: "c", PodUID: "uc"}, {ID: 6, PodName: "e", PodUID: "ue"}},
		Uncertain: &Uncertain{Reg: Reg{ID: 4, PodName: "d", PodUID: "ud"}, Phase: Promoting},
	}
	pods := podMap{
		"a": {Exists: true, UID: "ua"},
		"b": {Exists: true, UID: "other"}, // the name was reused: 2 is dead
		"c": {Exists: true, UID: "uc"},    // alive, but 3 was superseded by 5
		"d": {Exists: true, UID: "ud", Terminal: true},
		// e does not exist
	}
	dead, err := Certificates(context.Background(), pods, &rec)
	if err != nil {
		t.Fatal(err)
	}
	want := map[qpb.ReplicaID]bool{2: true, 3: true, 4: true, 6: true}
	for id := qpb.ReplicaID(1); id <= 6; id++ {
		if dead[id] != want[id] {
			t.Errorf("member %d: dead = %v, want %v", id, dead[id], want[id])
		}
	}
	// Voters {1,2,3}: one live of three; {1,2,3,4}: one of four. Restart.
	if !MayRestart(&rec, dead) {
		t.Fatal("restart refused with no live quorum in either candidate set")
	}
	// If the uncertain member were alive, {1,2,3,4} would still have only
	// two live of four: restart. If 2 were alive too, {1,2,3} has a quorum.
	delete(dead, 2)
	if MayRestart(&rec, dead) {
		t.Fatal("restart allowed while voters {1,2} of {1,2,3} are alive")
	}
	// A candidate set with a live quorum blocks a restart even if the
	// other has none: {1,2,3} has 1 live; {1,2,3,4} would need 3.
	dead = map[qpb.ReplicaID]bool{2: true, 3: true}
	rec.Voters = rec.Voters[:2] // {1,2}; with 4: {1,2,4}, live {1,4}
	if MayRestart(&rec, dead) {
		t.Fatal("restart allowed while {1,2,4} may be the real voters with live {1,4}")
	}
}
