package store

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// opKind identifies a replicated operation.
type opKind uint8

const (
	opPut opKind = iota + 1
	opDelete
	opTouch
	opAdvance
)

func (k opKind) String() string {
	switch k {
	case opPut:
		return "put"
	case opDelete:
		return "delete"
	case opTouch:
		return "touch"
	case opAdvance:
		return "advance"
	}
	return fmt.Sprintf("op(%d)", uint8(k))
}

// CondKind is the kind of a write condition.
type CondKind uint8

// Condition kinds.
const (
	CondNone    CondKind = iota // always holds
	CondAbsent                  // the key does not exist
	CondVersion                 // the key exists with Version
	CondValue                   // the key exists with Value
)

// Cond is a condition evaluated atomically with a write; the write takes
// effect only if it holds.
type Cond struct {
	Kind    CondKind
	Version uint64
	Value   []byte
}

// IfAbsent holds if the key does not exist.
func IfAbsent() Cond { return Cond{Kind: CondAbsent} }

// IfVersion holds if the key exists and its version is v.
func IfVersion(v uint64) Cond { return Cond{Kind: CondVersion, Version: v} }

// IfValue holds if the key exists and its value equals v.
func IfValue(v []byte) Cond { return Cond{Kind: CondValue, Value: v} }

// op is the decoded form of an entry.
type op struct {
	kind  opKind
	key   string
	value []byte
	ttlMs uint64 // put, touch: 0 means no expiry
	cond  Cond
	seq   uint64 // advance
	delta uint64 // advance, in milliseconds
}

const opFormat = 1

var errBadOp = errors.New("store: malformed entry")

// Bounds on what an entry may carry, so a hostile or corrupt entry cannot
// make a replica allocate without limit.
const (
	MaxKeySize   = 4 << 10
	MaxValueSize = 4 << 20
)

func (o *op) encode() []byte {
	b := make([]byte, 0, 32+len(o.key)+len(o.value)+len(o.cond.Value))
	b = append(b, opFormat, byte(o.kind))
	switch o.kind {
	case opAdvance:
		b = binary.AppendUvarint(b, o.seq)
		b = binary.AppendUvarint(b, o.delta)
		return b
	}
	b = appendBytes(b, []byte(o.key))
	b = append(b, byte(o.cond.Kind))
	switch o.cond.Kind {
	case CondVersion:
		b = binary.AppendUvarint(b, o.cond.Version)
	case CondValue:
		b = appendBytes(b, o.cond.Value)
	}
	switch o.kind {
	case opPut:
		b = appendBytes(b, o.value)
		b = binary.AppendUvarint(b, o.ttlMs)
	case opTouch:
		b = binary.AppendUvarint(b, o.ttlMs)
	}
	return b
}

func appendBytes(b, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) byte() byte {
	if r.err != nil || len(r.b) == 0 {
		r.err = errBadOp
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errBadOp
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) bytes(max int) []byte {
	n := r.uvarint()
	if r.err != nil {
		return nil
	}
	if n > uint64(max) || n > uint64(len(r.b)) {
		r.err = errBadOp
		return nil
	}
	v := make([]byte, n)
	copy(v, r.b)
	r.b = r.b[n:]
	return v
}

func decodeOp(data []byte) (op, error) {
	r := &reader{b: data}
	var o op
	if r.byte() != opFormat {
		return op{}, errBadOp
	}
	o.kind = opKind(r.byte())
	switch o.kind {
	case opAdvance:
		o.seq = r.uvarint()
		o.delta = r.uvarint()
	case opPut, opDelete, opTouch:
		o.key = string(r.bytes(MaxKeySize))
		o.cond.Kind = CondKind(r.byte())
		switch o.cond.Kind {
		case CondNone, CondAbsent:
		case CondVersion:
			o.cond.Version = r.uvarint()
		case CondValue:
			o.cond.Value = r.bytes(MaxValueSize)
		default:
			return op{}, errBadOp
		}
		switch o.kind {
		case opPut:
			o.value = r.bytes(MaxValueSize)
			o.ttlMs = r.uvarint()
		case opTouch:
			o.ttlMs = r.uvarint()
		}
	default:
		return op{}, errBadOp
	}
	if r.err != nil {
		return op{}, r.err
	}
	if len(r.b) != 0 {
		return op{}, errBadOp
	}
	return o, nil
}
