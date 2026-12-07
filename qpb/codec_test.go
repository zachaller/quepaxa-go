package qpb

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"reflect"
	"testing"
)

// gen produces random, canonically-shaped values (nil instead of empty
// slices) so that decode(encode(x)) can be compared with reflect.DeepEqual.
type gen struct{ r *rand.Rand }

func (g gen) bytes() []byte {
	if g.r.IntN(3) == 0 {
		return nil
	}
	b := make([]byte, 1+g.r.IntN(16))
	for i := range b {
		b[i] = byte(g.r.Uint32())
	}
	return b
}

func (g gen) u64() uint64 {
	switch g.r.IntN(4) {
	case 0:
		return 0
	case 1:
		return uint64(g.r.IntN(300))
	default:
		return g.r.Uint64()
	}
}

func (g gen) value() Value {
	n := g.r.IntN(3)
	if n == 0 {
		return Value{}
	}
	v := Value{Batches: make([]Batch, n)}
	for i := range v.Batches {
		b := Batch{ID: BatchID{ReplicaID(g.u64()), g.u64(), g.u64()}}
		if k := g.r.IntN(3); k > 0 {
			b.Entries = make([]Entry, k)
			for j := range b.Entries {
				b.Entries[j] = Entry{Type: EntryType(g.r.IntN(3)), Data: g.bytes()}
			}
		}
		v.Batches[i] = b
	}
	return v
}

func (g gen) proposal() Proposal {
	if g.r.IntN(4) == 0 {
		return Proposal{}
	}
	p := Proposal{Priority: g.u64() | 1, ID: ProposalID{ReplicaID(g.u64()), g.u64(), g.u64()}, Value: g.value()}
	if g.r.IntN(5) == 0 {
		p.Priority = MaxPriority
	}
	return p
}

func (g gen) ids() []ReplicaID {
	n := g.r.IntN(4)
	if n == 0 {
		return nil
	}
	out := make([]ReplicaID, n)
	for i := range out {
		out[i] = ReplicaID(g.u64())
	}
	return out
}

func (g gen) config() Config {
	c := Config{
		Params:     ClusterParams{ClusterID: g.u64(), Alpha: g.u64(), Policy: Policy(g.r.IntN(3)), EpochLength: g.u64()},
		HedgeOrder: g.ids(),
		HedgeEpoch: g.u64(),
		MaxID:      ReplicaID(g.u64()),
	}
	if n := g.r.IntN(4); n > 0 {
		c.Members = make([]Member, n)
		for i := range c.Members {
			c.Members[i] = Member{ID: ReplicaID(g.u64()), UUID: g.u64(), Learner: g.r.IntN(2) == 0, Context: g.bytes()}
		}
	}
	return c
}

func (g gen) snapshot() *Snapshot {
	s := &Snapshot{Meta: SnapshotMeta{Index: g.u64()}, Data: g.bytes()}
	if n := g.r.IntN(3); n > 0 {
		s.Meta.Configs = make([]ConfigAt, n)
		for i := range s.Meta.Configs {
			s.Meta.Configs[i] = ConfigAt{Effective: g.u64(), Config: g.config()}
		}
	}
	if n := g.r.IntN(3); n > 0 {
		s.Meta.Dedup = make([]OriginState, n)
		for i := range s.Meta.Dedup {
			o := OriginState{Origin: ReplicaID(g.u64()), Incarnation: g.u64(), Floor: g.u64()}
			if k := g.r.IntN(3); k > 0 {
				o.Applied = make([]uint64, k)
				for j := range o.Applied {
					o.Applied[j] = g.u64()
				}
			}
			s.Meta.Dedup[i] = o
		}
	}
	return s
}

func (g gen) message() Message {
	m := Message{
		Type:        MessageType(1 + g.r.IntN(int(MsgHeartbeat))),
		From:        ReplicaID(g.u64()),
		To:          ReplicaID(g.u64()),
		FromUUID:    g.u64(),
		Incarnation: g.u64(),
		Commit:      g.u64(),
		Slot:        g.u64(),
		Step:        uint32(g.u64()),
		Proposal:    g.proposal(),
		Prev:        g.proposal(),
		Flags:       uint8(g.r.IntN(8)),
		ReqStep:     uint32(g.u64()),
		ReqID:       ProposalID{ReplicaID(g.u64()), g.u64(), g.u64()},
		FetchTo:     g.u64(),
	}
	if m.Flags&FlagFirstElided != 0 {
		m.Proposal.Value = Value{}
	}
	if m.Flags&FlagPrevElided != 0 {
		m.Prev.Value = Value{}
	}
	if m.Proposal.IsNil() {
		m.Proposal = Proposal{}
	}
	if m.Prev.IsNil() {
		m.Prev = Proposal{}
	}
	if n := g.r.IntN(3); n > 0 {
		m.Decisions = make([]Decision, n)
		for i := range m.Decisions {
			p := g.proposal()
			if p.IsNil() {
				p = Proposal{}
			}
			m.Decisions[i] = Decision{Slot: g.u64(), Proposal: p}
		}
	}
	if n := g.r.IntN(3); n > 0 {
		m.Batches = g.value().Batches
	}
	if g.r.IntN(4) == 0 {
		m.Snapshot = g.snapshot()
	}
	return m
}

func TestMessageRoundTrip(t *testing.T) {
	g := gen{rand.New(rand.NewPCG(1, 2))}
	for i := 0; i < 20000; i++ {
		m := g.message()
		b := MarshalMessage(&m)
		got, err := UnmarshalMessage(b)
		if err != nil {
			t.Fatalf("iteration %d: unmarshal: %v\n%+v", i, err, m)
		}
		if !reflect.DeepEqual(m, got) {
			t.Fatalf("iteration %d: round trip mismatch\nwant %+v\ngot  %+v", i, m, got)
		}
	}
}

func TestPersistedRoundTrip(t *testing.T) {
	g := gen{rand.New(rand.NewPCG(3, 4))}
	for i := 0; i < 5000; i++ {
		hs := HardState{g.u64(), g.u64(), g.u64()}
		if got, err := UnmarshalHardState(MarshalHardState(hs)); err != nil || got != hs {
			t.Fatalf("hardstate: %v %+v %+v", err, got, hs)
		}
		re := RecorderEntry{Slot: g.u64(), State: RecorderState{Step: uint32(g.u64()), First: canon(g.proposal()), Agg: canon(g.proposal()), Prev: canon(g.proposal())}}
		if got, err := UnmarshalRecorderEntry(MarshalRecorderEntry(re)); err != nil || !reflect.DeepEqual(got, re) {
			t.Fatalf("recorder: %v\n%+v\n%+v", err, got, re)
		}
		dc := Decision{Slot: g.u64(), Proposal: canon(g.proposal())}
		if got, err := UnmarshalDecision(MarshalDecision(dc)); err != nil || !reflect.DeepEqual(got, dc) {
			t.Fatalf("decision: %v", err)
		}
		s := g.snapshot()
		if got, err := UnmarshalSnapshot(MarshalSnapshot(s)); err != nil || !reflect.DeepEqual(got, s) {
			t.Fatalf("snapshot: %v", err)
		}
		cc := ConfChange{Type: ConfChangeType(g.r.IntN(5)), ID: ReplicaID(g.u64()), UUID: g.u64(), Context: g.bytes(), Order: g.ids(), Epoch: g.u64()}
		if got, err := UnmarshalConfChange(MarshalConfChange(cc)); err != nil || !reflect.DeepEqual(got, cc) {
			t.Fatalf("confchange: %v", err)
		}
		v := g.value()
		if got, err := UnmarshalValue(MarshalValue(v)); err != nil || !reflect.DeepEqual(got, v) {
			t.Fatalf("value: %v", err)
		}
	}
}

func canon(p Proposal) Proposal {
	if p.IsNil() {
		return Proposal{}
	}
	return p
}

func TestUnmarshalRejectsTruncationAndTrailing(t *testing.T) {
	g := gen{rand.New(rand.NewPCG(5, 6))}
	for i := 0; i < 500; i++ {
		m := g.message()
		b := MarshalMessage(&m)
		for cut := 0; cut < len(b); cut++ {
			if _, err := UnmarshalMessage(b[:cut]); err == nil {
				t.Fatalf("truncated message at %d/%d decoded without error", cut, len(b))
			} else if !errors.Is(err, ErrMalformed) {
				t.Fatalf("error does not wrap ErrMalformed: %v", err)
			}
		}
		if _, err := UnmarshalMessage(append(bytes.Clone(b), 0)); err == nil {
			t.Fatal("trailing byte accepted")
		}
	}
}

func TestUnmarshalRejectsBadVersion(t *testing.T) {
	m := Message{Type: MsgHeartbeat, From: 1, To: 2}
	b := MarshalMessage(&m)
	b[0] = Version + 1
	if _, err := UnmarshalMessage(b); err == nil {
		t.Fatal("bad version accepted")
	}
}

func TestHugeCountsDoNotAllocate(t *testing.T) {
	// A message claiming 2^60 decisions must fail fast.
	e := encoder{}
	e.u8(Version)
	e.u8(uint8(MsgDecide))
	for i := 0; i < 5; i++ {
		e.uv(0)
	}
	e.uv(uint64(hasDecisions))
	e.u8(0)
	e.uv(1 << 60)
	if _, err := UnmarshalMessage(e.buf); err == nil {
		t.Fatal("huge count accepted")
	}
}

func TestProposalOrdering(t *testing.T) {
	a := Proposal{Priority: 5, ID: ProposalID{1, 1, 1}}
	b := Proposal{Priority: 5, ID: ProposalID{2, 1, 1}}
	c := Proposal{Priority: 6, ID: ProposalID{1, 1, 1}}
	h := Proposal{Priority: MaxPriority, ID: ProposalID{1, 1, 1}}
	order := []Proposal{{}, a, b, c, h}
	for i := range order {
		for j := range order {
			got := order[i].Compare(order[j])
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got != want {
				t.Errorf("Compare(%v,%v)=%d want %d", order[i], order[j], got, want)
			}
		}
	}
	if !MaxProposal(a, c).Same(c) || !MaxProposal(c, a).Same(c) {
		t.Error("MaxProposal")
	}
}

func FuzzUnmarshalMessage(f *testing.F) {
	g := gen{rand.New(rand.NewPCG(7, 8))}
	for i := 0; i < 32; i++ {
		m := g.message()
		f.Add(MarshalMessage(&m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := UnmarshalMessage(b)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode to an equivalent message.
		b2 := MarshalMessage(&m)
		m2, err := UnmarshalMessage(b2)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !reflect.DeepEqual(normalize(m), normalize(m2)) {
			t.Fatalf("unstable encoding\n%+v\n%+v", m, m2)
		}
	})
}

// normalize maps semantically equal messages to the same representation.
func normalize(m Message) Message {
	if m.Decisions != nil && len(m.Decisions) == 0 {
		m.Decisions = nil
	}
	if m.Batches != nil && len(m.Batches) == 0 {
		m.Batches = nil
	}
	return m
}

func FuzzUnmarshalPersisted(f *testing.F) {
	g := gen{rand.New(rand.NewPCG(9, 10))}
	for i := 0; i < 16; i++ {
		f.Add(MarshalSnapshot(g.snapshot()))
		f.Add(MarshalRecorderEntry(RecorderEntry{Slot: 3, State: RecorderState{Step: 5, First: canon(g.proposal())}}))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = UnmarshalSnapshot(b)
		_, _ = UnmarshalRecorderEntry(b)
		_, _ = UnmarshalDecision(b)
		_, _ = UnmarshalHardState(b)
		_, _ = UnmarshalConfChange(b)
		_, _ = UnmarshalConfig(b)
		_, _ = UnmarshalValue(b)
	})
}

func BenchmarkMarshalRecord(b *testing.B) {
	m := Message{Type: MsgRecord, From: 1, To: 2, Commit: 100, Slot: 101, Step: 4,
		Proposal: Proposal{Priority: MaxPriority, ID: ProposalID{1, 3, 77},
			Value: Value{Batches: []Batch{{ID: BatchID{1, 3, 9}, Entries: []Entry{{Data: make([]byte, 128)}}}}}}}
	buf := make([]byte, 0, 512)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf = AppendMessage(buf[:0], &m)
	}
}

func BenchmarkUnmarshalRecord(b *testing.B) {
	m := Message{Type: MsgRecord, From: 1, To: 2, Commit: 100, Slot: 101, Step: 4,
		Proposal: Proposal{Priority: MaxPriority, ID: ProposalID{1, 3, 77},
			Value: Value{Batches: []Batch{{ID: BatchID{1, 3, 9}, Entries: []Entry{{Data: make([]byte, 128)}}}}}}}
	buf := MarshalMessage(&m)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := UnmarshalMessage(buf); err != nil {
			b.Fatal(err)
		}
	}
}

// Version 1 encodings, produced by the version 1 encoder (the Config of
// that version listed removed IDs instead of MaxID).
const (
	v1Snapshot             = "010c010a0704000003042c00000642010009630000020409000601020305070800057374617465"
	v1SnapshotRemovedAbove = "010c010a0704000003042c0000064201000963000002040900070102030507080b0000"
	v1ConfChange           = "01000cbc09000000"
)

func mustHex(t testing.TB, s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestDecodeVersion1: version 2 decodes what version 1 wrote. The removed
// list becomes the high-water mark MaxID: the highest ID ever used.
func TestDecodeVersion1(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hex   string
		maxID ReplicaID
		data  string
	}{
		{"removed below the highest member", v1Snapshot, 9, "state"},
		{"removed above every member", v1SnapshotRemovedAbove, 11, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := UnmarshalSnapshot(mustHex(t, tc.hex))
			if err != nil {
				t.Fatal(err)
			}
			if s.Meta.Index != 12 || len(s.Meta.Configs) != 1 || s.Meta.Configs[0].Effective != 10 || string(s.Data) != tc.data {
				t.Fatalf("decoded %+v", s)
			}
			c := s.Meta.Configs[0].Config
			if c.MaxID != tc.maxID {
				t.Fatalf("MaxID = %d, want %d", c.MaxID, tc.maxID)
			}
			want := []Member{{ID: 4, UUID: 44}, {ID: 6, UUID: 66, Learner: true}, {ID: 9, UUID: 99}}
			if !reflect.DeepEqual(c.Members, want) || !reflect.DeepEqual(c.HedgeOrder, []ReplicaID{4, 9}) || c.Params.ClusterID != 7 || c.Params.Alpha != 4 {
				t.Fatalf("decoded config %+v", c)
			}
			for _, id := range []ReplicaID{1, 2, 3, 5, 7, 8} {
				if !c.WasMember(id) {
					t.Errorf("WasMember(%d) = false for an ID the v1 config listed as removed", id)
				}
			}
			// Re-encoded, it is version 2 and round-trips.
			b := MarshalSnapshot(s)
			if b[0] != Version {
				t.Fatalf("re-encoded with version %d", b[0])
			}
			s2, err := UnmarshalSnapshot(b)
			if err != nil || !reflect.DeepEqual(s2, s) {
				t.Fatalf("v2 round trip: %v\n%+v\n%+v", err, s, s2)
			}
		})
	}
	cc, err := UnmarshalConfChange(mustHex(t, v1ConfChange))
	if err != nil || !reflect.DeepEqual(cc, ConfChange{Type: ConfAddLearner, ID: 12, UUID: 1212}) {
		t.Fatalf("v1 conf change: %+v, %v", cc, err)
	}
}

// encodeConfigV1 writes c in the version 1 layout, with the given removed IDs.
func encodeConfigV1(c Config, removed []ReplicaID) []byte {
	e := encoder{}
	e.u8(1)
	e.uv(c.Params.ClusterID)
	e.uv(c.Params.Alpha)
	e.u8(uint8(c.Params.Policy))
	e.uv(c.Params.EpochLength)
	e.uv(uint64(len(c.Members)))
	for _, m := range c.Members {
		e.uv(uint64(m.ID))
		e.uv(m.UUID)
		e.bool(m.Learner)
		e.bytes(m.Context)
	}
	e.ids(c.HedgeOrder)
	e.uv(c.HedgeEpoch)
	e.ids(removed)
	return e.buf
}

// FuzzDecodeConfigVersion1: any version 1 config decodes to the same config
// with MaxID the highest of its member and removed IDs, and then
// round-trips through version 2.
func FuzzDecodeConfigVersion1(f *testing.F) {
	for i := uint64(0); i < 16; i++ {
		f.Add(i, i*31+7)
	}
	f.Fuzz(func(t *testing.T, s1, s2 uint64) {
		g := gen{rand.New(rand.NewPCG(s1, s2))}
		c := g.config()
		c.MaxID = 0
		removed := g.ids()
		want := c.HighestID()
		for _, id := range removed {
			want = max(want, id)
		}
		got, err := UnmarshalConfig(encodeConfigV1(c, removed))
		if err != nil {
			t.Fatal(err)
		}
		if got.MaxID != want {
			t.Fatalf("MaxID = %d, want %d (members %v, removed %v)", got.MaxID, want, c.Members, removed)
		}
		got.MaxID = 0
		if !reflect.DeepEqual(got, c) {
			t.Fatalf("v1 decode changed the config\n%+v\n%+v", c, got)
		}
		got.MaxID = want
		back, err := UnmarshalConfig(MarshalConfig(got))
		if err != nil || !reflect.DeepEqual(back, got) {
			t.Fatalf("v2 round trip: %v", err)
		}
	})
}
