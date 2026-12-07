package store

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

// timeModel drives several replicas of the state machine against one log
// with an adversarial schedule: proposals (client writes and Advances from
// any replica, measured on that replica's clock) are decided arbitrarily
// late and in any order, replicas apply at their own pace, idle gaps of an
// hour occur, clocks run at slightly different rates, and replicas restore
// from each other's snapshots. It checks that
//   - no key expires before its TTL has elapsed since the write that set
//     it was issued (allowing for the clock-rate skew),
//   - every replica applying the log reaches the same state and emits the
//     same events, including one restored from a snapshot midway.
type timeModel struct {
	t    *testing.T
	rng  *rand.Rand
	bug  bug
	now  time.Duration // real time
	reps []*modelRep
	log  [][]byte
	// for each log index: when the proposal was issued, and when the
	// entry was first applied anywhere
	issued    []time.Duration
	firstAt   []time.Duration
	inflight  []proposal
	keys      []string
	violation string
}

type modelRep struct {
	sm       *sm
	rate     float64
	applied  int
	restored bool
	events   []Event // every event, for replicas never restored
}

type proposal struct {
	data   []byte
	issued time.Duration
}

const maxSkew = 0.01

func newTimeModel(t *testing.T, seed uint64, b bug) *timeModel {
	m := &timeModel{t: t, rng: rand.New(rand.NewPCG(seed, seed^0x5eed)), bug: b}
	for i := 0; i < 3; i++ {
		r := &modelRep{rate: 1 - maxSkew + 2*maxSkew*m.rng.Float64()}
		r.sm = newSM(3, 1<<16, func() time.Duration { return time.Duration(float64(m.now) * r.rate) })
		r.sm.bug = b
		m.reps = append(m.reps, r)
	}
	for i := 0; i < 6; i++ {
		m.keys = append(m.keys, fmt.Sprintf("k%d", i))
	}
	return m
}

func (m *timeModel) step() {
	switch x := m.rng.IntN(100); {
	case x < 2:
		m.now += time.Hour // idle
	case x < 40:
		m.now += time.Duration(m.rng.IntN(300)) * time.Millisecond
	case x < 55:
		m.clientWrite()
	case x < 75:
		m.proposeAdvance(m.reps[m.rng.IntN(len(m.reps))])
	case x < 90:
		m.decide()
	case x < 99:
		m.apply(m.reps[m.rng.IntN(len(m.reps))], 1+m.rng.IntN(4))
	default:
		m.restore()
	}
}

func (m *timeModel) clientWrite() {
	o := op{key: m.keys[m.rng.IntN(len(m.keys))]}
	switch m.rng.IntN(5) {
	case 0, 1:
		o.kind, o.value = opPut, []byte(fmt.Sprint(m.rng.IntN(100)))
		if m.rng.IntN(4) != 0 {
			o.ttlMs = uint64(100 + m.rng.IntN(5000))
		}
	case 2:
		o.kind = opTouch
		o.ttlMs = uint64(m.rng.IntN(5000))
	case 3:
		o.kind = opDelete
	case 4:
		o.kind, o.value = opPut, []byte("c")
		o.cond = IfAbsent()
		o.ttlMs = uint64(100 + m.rng.IntN(2000))
	}
	m.inflight = append(m.inflight, proposal{data: o.encode(), issued: m.now})
}

// proposeAdvance proposes what a time proposer at r could: any Delta up to
// the elapsed time on r's clock since r applied the sequence it holds.
func (m *timeModel) proposeAdvance(r *modelRep) {
	seq, at, work := r.sm.clockState()
	if !work {
		return
	}
	elapsed := r.sm.clock() - at
	if elapsed < 0 {
		return
	}
	d := uint64(elapsed / time.Millisecond)
	if m.rng.IntN(3) == 0 && d > 0 {
		d = m.rng.Uint64N(d + 1)
	}
	o := op{kind: opAdvance, seq: seq, delta: d}
	m.inflight = append(m.inflight, proposal{data: o.encode(), issued: m.now})
}

func (m *timeModel) decide() {
	if len(m.inflight) == 0 {
		return
	}
	i := m.rng.IntN(len(m.inflight))
	p := m.inflight[i]
	m.inflight = append(m.inflight[:i], m.inflight[i+1:]...)
	m.log = append(m.log, p.data)
	m.issued = append(m.issued, p.issued)
	m.firstAt = append(m.firstAt, -1)
}

func (m *timeModel) apply(r *modelRep, n int) {
	for ; n > 0 && r.applied < len(m.log); n-- {
		idx := r.applied
		before := r.sm.watch.lo + uint64(r.sm.watch.n)
		r.sm.Apply(quepaxa.CommittedEntry{Slot: uint64(idx + 1), Entry: qpb.Entry{Data: m.log[idx]}})
		r.applied++
		if m.firstAt[idx] < 0 {
			m.firstAt[idx] = m.now
		}
		evs := ringSince(r.sm.watch, before)
		if !r.restored {
			r.events = append(r.events, evs...)
		}
		for _, ev := range evs {
			if ev.Type == EventExpire {
				m.checkExpiry(idx, ev.Key)
			}
		}
	}
}

// checkExpiry checks the expiry of key by entry idx against the log: the
// last Put or Touch of key before idx set the TTL.
func (m *timeModel) checkExpiry(idx int, key string) {
	for j := idx - 1; j >= 0; j-- {
		o, err := decodeOp(m.log[j])
		if err != nil || o.key != key || o.kind == opAdvance {
			continue
		}
		if o.kind == opDelete {
			continue // a failed conditional delete; keep looking
		}
		if o.ttlMs == 0 {
			continue // a failed write, or one that did not set a TTL
		}
		minLife := time.Duration(float64(time.Duration(o.ttlMs)*time.Millisecond)*(1-maxSkew)/(1+maxSkew)) - time.Millisecond
		if lived := m.firstAt[idx] - m.issued[j]; lived < minLife && m.violation == "" {
			m.violation = fmt.Sprintf("key %s (ttl %dms, written by entry %d) expired by entry %d after only %v", key, o.ttlMs, j, idx, lived)
		}
		return
	}
}

// ringSince returns the events with Rev >= from still in the ring.
func ringSince(r *ring, from uint64) []Event {
	var out []Event
	for i := 0; i < r.n; i++ {
		ev := r.buf[(r.start+i)%len(r.buf)]
		if ev.Rev >= from {
			out = append(out, ev)
		}
	}
	return out
}

func (m *timeModel) restore() {
	from := m.reps[m.rng.IntN(len(m.reps))]
	to := m.reps[m.rng.IntN(len(m.reps))]
	if from == to || from.applied <= to.applied {
		return
	}
	snap, err := from.sm.Snapshot()
	if err != nil {
		m.t.Fatal(err)
	}
	if err := to.sm.Restore(snap); err != nil {
		m.t.Fatal(err)
	}
	to.applied, to.restored = from.applied, true
}

func (m *timeModel) finish() {
	for len(m.inflight) > 0 {
		m.decide()
	}
	for _, r := range m.reps {
		m.apply(r, len(m.log))
	}
	var want []byte
	var events []Event
	for i, r := range m.reps {
		snap, _ := r.sm.Snapshot()
		if i == 0 {
			want = snap
		} else if !bytes.Equal(snap, want) {
			m.t.Fatalf("replica %d diverged from replica 0", i)
		}
		if r.restored {
			continue
		}
		if events == nil {
			events = r.events
		} else if fmt.Sprint(events) != fmt.Sprint(r.events) {
			m.t.Fatalf("replica %d emitted different events", i)
		}
	}
}

func runTimeModel(t *testing.T, seed uint64, b bug, steps int) string {
	m := newTimeModel(t, seed, b)
	for i := 0; i < steps && m.violation == ""; i++ {
		m.step()
	}
	if m.violation == "" {
		m.finish()
	}
	return m.violation
}

func TestTimeModel(t *testing.T) {
	seeds := 300
	if testing.Short() {
		seeds = 50
	}
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		if v := runTimeModel(t, seed, bugNone, 3000); v != "" {
			t.Fatalf("seed %d: %s", seed, v)
		}
	}
}

// TestTimeModelCanaries: broken variants of the time rules must be caught.
func TestTimeModelCanaries(t *testing.T) {
	for _, c := range []struct {
		name string
		bug  bug
	}{{"arm-at-write", bugArmAtWrite}, {"no-seq", bugNoSeq}} {
		t.Run(c.name, func(t *testing.T) {
			for seed := uint64(1); seed <= 200; seed++ {
				if v := runTimeModel(t, seed, c.bug, 3000); v != "" {
					t.Logf("caught at seed %d: %s", seed, v)
					return
				}
			}
			t.Fatal("canary not caught in 200 seeds")
		})
	}
}
