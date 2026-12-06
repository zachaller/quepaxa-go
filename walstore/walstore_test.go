package walstore

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/vfs"
)

// model is the expected durable state.
type model struct {
	hs   qpb.HardState
	snap *qpb.Snapshot
	dec  map[uint64]qpb.Decision
	rec  map[uint64]qpb.RecorderState
}

func newModel() *model {
	return &model{dec: map[uint64]qpb.Decision{}, rec: map[uint64]qpb.RecorderState{}}
}

func (m *model) clone() *model {
	c := newModel()
	c.hs, c.snap = m.hs, m.snap
	for k, v := range m.dec {
		c.dec[k] = v
	}
	for k, v := range m.rec {
		c.rec[k] = v
	}
	return c
}

// applyPrefix applies the first n writes of rd (snapshot, HardState,
// recorder states, decisions), then the deletions that recovery performs
// for what survived.
func (m *model) applyPrefix(rd *quepaxa.Ready, n int) {
	i := 0
	take := func() bool { i++; return i <= n }
	var decided []uint64
	if rd.Snapshot != nil && take() {
		m.snap = rd.Snapshot
	}
	if rd.HardState != nil && take() {
		m.hs = *rd.HardState
	}
	for _, r := range rd.Recorder {
		if take() {
			m.rec[r.Slot] = r.State
		}
	}
	for _, d := range rd.Decisions {
		if take() {
			m.dec[d.Slot] = d
			decided = append(decided, d.Slot)
		}
	}
	for _, k := range decided {
		delete(m.rec, k)
	}
	for k := range m.rec {
		if k <= m.hs.Floor {
			delete(m.rec, k)
		}
	}
	for k := range m.dec {
		if k <= m.hs.Floor {
			delete(m.dec, k)
		}
	}
}

func nWrites(rd *quepaxa.Ready) int {
	n := len(rd.Recorder) + len(rd.Decisions)
	if rd.Snapshot != nil {
		n++
	}
	if rd.HardState != nil {
		n++
	}
	return n
}

func (m *model) check(t *testing.T, s *Store) {
	t.Helper()
	if err := m.matches(s); err != nil {
		t.Fatal(err)
	}
}

func (m *model) matches(s *Store) error {
	bs, err := s.Load()
	if err != nil {
		return err
	}
	if bs.HardState != m.hs {
		return fmt.Errorf("hard state %+v, want %+v", bs.HardState, m.hs)
	}
	if (bs.Snapshot == nil) != (m.snap == nil) || (m.snap != nil && !reflect.DeepEqual(qpb.MarshalSnapshot(bs.Snapshot), qpb.MarshalSnapshot(m.snap))) {
		return fmt.Errorf("snapshot mismatch")
	}
	dec := map[uint64]qpb.Decision{}
	for _, d := range bs.Decisions {
		dec[d.Slot] = d
	}
	rec := map[uint64]qpb.RecorderState{}
	for _, r := range bs.Recorder {
		rec[r.Slot] = r.State
	}
	if len(dec) != len(m.dec) {
		return fmt.Errorf("%d decisions, want %d", len(dec), len(m.dec))
	}
	for k, d := range m.dec {
		if !reflect.DeepEqual(qpb.MarshalDecision(dec[k]), qpb.MarshalDecision(d)) {
			return fmt.Errorf("decision %d mismatch", k)
		}
	}
	if len(rec) != len(m.rec) {
		return fmt.Errorf("%d recorder states, want %d", len(rec), len(m.rec))
	}
	for k, r := range m.rec {
		if !reflect.DeepEqual(qpb.MarshalRecorderEntry(qpb.RecorderEntry{Slot: k, State: rec[k]}), qpb.MarshalRecorderEntry(qpb.RecorderEntry{Slot: k, State: r})) {
			return fmt.Errorf("recorder %d mismatch", k)
		}
	}
	return nil
}

// gen produces a plausible random sequence of Readys.
type gen struct {
	rng   *rand.Rand
	hs    qpb.HardState
	slot  uint64 // highest decided
	snapI uint64
}

func prop(rng *rand.Rand, slot uint64) qpb.Proposal {
	return qpb.Proposal{Priority: rng.Uint64(), ID: qpb.ProposalID{Replica: 1, Incarnation: 1, Seq: slot},
		Value: qpb.Value{Batches: []qpb.Batch{{ID: qpb.BatchID{Origin: 1, Incarnation: 1, Seq: slot}, Entries: []qpb.Entry{{Data: []byte(fmt.Sprint(slot))}}}}}}
}

func (g *gen) next() quepaxa.Ready {
	rd := quepaxa.Ready{MustSync: true}
	if g.rng.IntN(4) == 0 {
		g.hs.Incarnation++
		g.hs.Fence += uint64(g.rng.IntN(200))
		hs := g.hs
		rd.HardState = &hs
	}
	for range g.rng.IntN(5) {
		k := g.slot + 1 + uint64(g.rng.IntN(8))
		rd.Recorder = append(rd.Recorder, qpb.RecorderEntry{Slot: k, State: qpb.RecorderState{Step: 4 + uint32(g.rng.IntN(8)), First: prop(g.rng, k), Agg: prop(g.rng, k)}})
	}
	for range g.rng.IntN(4) {
		g.slot++
		rd.Decisions = append(rd.Decisions, qpb.Decision{Slot: g.slot, Proposal: prop(g.rng, g.slot)})
	}
	if g.rng.IntN(10) == 0 && g.slot > g.snapI {
		g.snapI = g.slot - uint64(g.rng.IntN(int(g.slot-g.snapI)))
		rd.Snapshot = &qpb.Snapshot{Meta: qpb.SnapshotMeta{Index: g.snapI, Configs: []qpb.ConfigAt{{Effective: 1, Config: quepaxa.NewBootstrapConfig(qpb.ClusterParams{Alpha: 8}, 1, 2, 3)}}}, Data: []byte(fmt.Sprint("state", g.snapI))}
		g.hs.Floor = g.snapI
		hs := g.hs
		rd.HardState = &hs
	}
	return rd
}

func TestRoundTrip(t *testing.T) {
	fs := vfs.NewMem()
	opts := Options{FS: fs, Dir: "/data", SegmentSize: 4 << 10}
	ident, err := Init(opts, 3, 99)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Init(opts, 3, 99); err == nil {
		t.Fatal("re-init succeeded")
	}
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if s.Identity() != ident || ident.UUID == 0 {
		t.Fatalf("identity %+v vs %+v", s.Identity(), ident)
	}
	if _, err := s.Snapshot(); !errors.Is(err, quepaxa.ErrSnapshotUnavailable) {
		t.Fatal("snapshot before bootstrap:", err)
	}
	if err := s.Bootstrap(quepaxa.NewBootstrapConfig(qpb.ClusterParams{Alpha: 8}, 1, 2, 3)); err != nil {
		t.Fatal(err)
	}
	m := newModel()
	m.snap, _ = s.Snapshot()
	g := &gen{rng: rand.New(rand.NewPCG(1, 2))}
	for i := range 2000 {
		rd := g.next()
		if err := s.Persist(&rd); err != nil {
			t.Fatal(err)
		}
		m.applyPrefix(&rd, nWrites(&rd))
		m.check(t, s)
		if i%300 == 0 {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if s, err = Open(opts); err != nil {
				t.Fatal(err)
			}
			m.check(t, s)
		}
	}
	st := s.Stats()
	if st.WALBytes > 64<<10 {
		t.Fatalf("WAL not checkpointed: %d bytes", st.WALBytes)
	}
	names, _ := fs.List("/data/snap")
	if len(names) != 1 {
		t.Fatalf("snapshot files: %v", names)
	}
	_ = s.Close()
}

func TestOpenUninitialised(t *testing.T) {
	if _, err := Open(Options{FS: vfs.NewMem(), Dir: "/x"}); !errors.Is(err, ErrNotInitialized) {
		t.Fatal(err)
	}
}

// TestCrashes persists random Readys, crashing (power loss) at random points,
// including in the middle of a Persist, and checks that recovery yields the
// state after every completed Persist plus a prefix of the interrupted one.
func TestCrashes(t *testing.T) {
	for seed := uint64(0); seed < 60; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			mem := vfs.NewMem()
			base := Options{Dir: "/d", SegmentSize: 2 << 10}
			o := base
			o.FS = mem
			if _, err := Init(o, 1, 1); err != nil {
				t.Fatal(err)
			}
			s, err := Open(o)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Bootstrap(quepaxa.NewBootstrapConfig(qpb.ClusterParams{Alpha: 8}, 1, 2, 3)); err != nil {
				t.Fatal(err)
			}
			m := newModel()
			m.snap, _ = s.Snapshot()
			g := &gen{rng: rng}
			for round := 0; round < 8; round++ {
				// Arm a fault after a random number of filesystem writes.
				inj := vfs.NewCountInjector(vfs.OpWrite, rng.IntN(200))
				inj2 := vfs.InjectorFunc(func(op vfs.Op, path string) error {
					if op == vfs.OpSync || op == vfs.OpRename || op == vfs.OpSyncDir {
						if rng.IntN(150) == 0 {
							return vfs.ErrInjected
						}
					}
					return inj.MaybeError(op, path)
				})
				_ = s.Close()
				o.FS = vfs.NewFaulty(mem, inj2)
				s, err = Open(o)
				if err != nil {
					// The fault hit recovery itself; retry without faults.
					o.FS = mem
					if s, err = Open(o); err != nil {
						t.Fatal(err)
					}
				}
				m.check(t, s)
				var failed *quepaxa.Ready
				for range 100 {
					rd := g.next()
					if err := s.Persist(&rd); err != nil {
						failed = &rd
						break
					}
					m.applyPrefix(&rd, nWrites(&rd))
				}
				// Power loss.
				mem = mem.CrashClone(vfs.CrashOptions{Rand: rng, TornWrites: true})
				o.FS = mem
				s, err = Open(o)
				if err != nil {
					t.Fatalf("round %d: recovery: %v", round, err)
				}
				if failed == nil {
					m.check(t, s)
					continue
				}
				ok := false
				for n := 0; n <= nWrites(failed) && !ok; n++ {
					c := m.clone()
					c.applyPrefix(failed, n)
					if c.matches(s) == nil {
						m, ok = c, true
					}
				}
				if !ok {
					t.Fatalf("round %d: recovered state is not a prefix of the interrupted Persist: %v", round, m.matches(s))
				}
				// The generator's view must follow what survived.
				g.hs = m.hs
				if m.snap != nil {
					g.snapI = m.snap.Meta.Index
				}
				for k := range m.dec {
					g.slot = max(g.slot, k)
				}
			}
			_ = s.Close()
		})
	}
}
