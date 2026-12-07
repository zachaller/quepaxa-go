package quepaxa

import (
	"cmp"
	"slices"

	"github.com/zachaller/quepaxa-go/qpb"
)

// tuner implements leader tuning for PolicyAdaptive (§5.3 of the paper).
// Each replica measures how long every epoch took to commit and attributes
// the time to the epoch's leader. After an exploration phase in which the
// order rotates every epoch (2n+1 epochs), any replica may propose a
// SetHedgeOrder entry sorting voters by their average epoch time. The order
// is agreed through the log under the α-window rule, so every replica
// always agrees on each slot's leader; the first proposal decided for an
// epoch wins and later ones are rejected as stale.
type tuner struct {
	epochStart map[uint64]uint64 // epoch -> tick its first slot committed... or was first seen
	avg        map[qpb.ReplicaID]float64
	samples    map[qpb.ReplicaID]int
	proposed   uint64 // last epoch for which we proposed an order
}

const tunerEWMA = 0.3

func (t *tuner) init() {
	t.epochStart = map[uint64]uint64{}
	t.avg = map[qpb.ReplicaID]float64{}
	t.samples = map[qpb.ReplicaID]int{}
}

func (t *tuner) tick(rn *RawNode) {}

// prune forgets measurements of replicas that are no longer voters.
func (t *tuner) prune(c *qpb.Config) {
	for id := range t.avg {
		if !c.IsVoter(id) {
			delete(t.avg, id)
			delete(t.samples, id)
		}
	}
}

func epochOf(k, length uint64) uint64 { return (k - 1) / length }

// onCommit is called when the decided prefix advances from prev.
func (t *tuner) onCommit(rn *RawNode, prev uint64) {
	if rn.confs.empty() {
		return
	}
	c := rn.confs.at(rn.commit)
	L := c.Params.EpochLength
	if c.Params.Policy != qpb.PolicyAdaptive || L == 0 {
		return
	}
	if _, ok := t.epochStart[epochOf(prev+1, L)]; !ok {
		t.epochStart[epochOf(prev+1, L)] = rn.now
	}
	for e := epochOf(prev+1, L); (e+1)*L <= rn.commit; e++ {
		start, ok := t.epochStart[e]
		delete(t.epochStart, e)
		if !ok {
			continue
		}
		first := e*L + 1
		if !rn.knowsConfig(first) {
			continue
		}
		order := hedgeOrder(rn.configAt(first), first)
		if len(order) == 0 {
			continue
		}
		leader := order[0]
		d := float64(rn.now - start)
		if t.samples[leader] == 0 {
			t.avg[leader] = d
		} else {
			t.avg[leader] = (1-tunerEWMA)*t.avg[leader] + tunerEWMA*d
		}
		t.samples[leader]++
		t.epochStart[e+1] = rn.now
		t.maybePropose(rn, e)
	}
}

// maybePropose proposes a tuned order for the epochs after e.
func (t *tuner) maybePropose(rn *RawNode, e uint64) {
	if rn.cfg.DisableTuner || !rn.incDurable {
		return
	}
	c := rn.confs.latest()
	voters := c.Voters()
	n := uint64(len(voters))
	if e+1 < 2*n+1 || e <= t.proposed || e < c.HedgeEpoch {
		return
	}
	for _, v := range voters {
		if t.samples[v] == 0 {
			return // keep exploring until every voter has led
		}
	}
	order := slices.Clone(voters)
	slices.SortFunc(order, func(a, b qpb.ReplicaID) int {
		if c := cmp.Compare(t.avg[a], t.avg[b]); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	if c.HedgeEpoch != 0 && slices.Equal(order, c.HedgeOrder) {
		return
	}
	t.proposed = e
	_, _ = rn.ProposeConfChange(qpb.ConfChange{Type: qpb.ConfSetHedgeOrder, Order: order, Epoch: e + 1})
}
