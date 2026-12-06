package sim

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/fnv"
	"sort"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

// app is the replicated state machine used by the simulator: a key-value
// map plus a hash chain over every applied entry, and the set of applied
// operation IDs (to detect duplicate application).
type app struct {
	KV      map[string]string
	Chain   uint64
	Ops     map[uint64]bool
	Applied uint64
}

func newApp() *app { return &app{KV: map[string]string{}, Ops: map[uint64]bool{}} }

// appSnap is the deterministic (sorted) serialised form of app: gob
// encodes maps in random order, which would break trace reproducibility.
type appSnap struct {
	Keys, Vals []string
	Chain      uint64
	Ops        []uint64
	Applied    uint64
}

func (a *app) encode() []byte {
	sn := appSnap{Chain: a.Chain, Applied: a.Applied, Ops: sortedKeys(a.Ops)}
	keys := make([]string, 0, len(a.KV))
	for k := range a.KV {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		sn.Keys = append(sn.Keys, k)
		sn.Vals = append(sn.Vals, a.KV[k])
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&sn); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeApp(b []byte) (*app, error) {
	a := newApp()
	if len(b) == 0 {
		return a, nil
	}
	var sn appSnap
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&sn); err != nil {
		return nil, err
	}
	if len(sn.Keys) != len(sn.Vals) {
		return nil, fmt.Errorf("corrupt app snapshot")
	}
	for i, k := range sn.Keys {
		a.KV[k] = sn.Vals[i]
	}
	for _, id := range sn.Ops {
		a.Ops[id] = true
	}
	a.Chain, a.Applied = sn.Chain, sn.Applied
	return a, nil
}

// op is a workload operation: set Key to Val. Encoded as an entry payload.
type op struct {
	ID  uint64
	Key string
	Val string
}

func (o op) encode() []byte {
	b := binary.AppendUvarint(nil, o.ID)
	b = binary.AppendUvarint(b, uint64(len(o.Key)))
	b = append(b, o.Key...)
	return append(b, o.Val...)
}

func decodeOp(b []byte) (op, error) {
	id, n := binary.Uvarint(b)
	if n <= 0 {
		return op{}, fmt.Errorf("bad op")
	}
	b = b[n:]
	kl, n := binary.Uvarint(b)
	if n <= 0 || uint64(len(b)-n) < kl {
		return op{}, fmt.Errorf("bad op")
	}
	b = b[n:]
	return op{ID: id, Key: string(b[:kl]), Val: string(b[kl:])}, nil
}

// apply applies one committed entry and returns the operation, if any.
func (a *app) apply(e quepaxa.CommittedEntry) (op, bool, error) {
	h := fnv.New64a()
	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], a.Chain)
	h.Write(scratch[:])
	binary.LittleEndian.PutUint64(scratch[:], e.Slot)
	h.Write(scratch[:])
	_, _ = fmt.Fprintf(h, "%s/%d/%d", e.Batch, e.Index, e.Entry.Type)
	h.Write(e.Entry.Data)
	a.Chain = h.Sum64()
	if e.Entry.Type != qpb.EntryNormal {
		return op{}, false, nil
	}
	o, err := decodeOp(e.Entry.Data)
	if err != nil {
		return op{}, false, err
	}
	a.KV[o.Key] = o.Val
	return o, true, nil
}
