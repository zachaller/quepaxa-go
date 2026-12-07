package qpb

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Version is the encoding version written at the start of every top-level
// encoded object. Decoders accept this version and every version back to
// MinVersion, and reject others.
//
// Version 2 replaced Config.Removed (a list of removed IDs) with
// Config.MaxID; a version-1 Removed list decodes into MaxID.
const Version uint8 = 2

// MinVersion is the oldest encoding version decoders accept.
const MinVersion uint8 = 1

// Decoding limits. They bound the memory a malformed input can make the
// decoder allocate before the input is found to be invalid.
const (
	MaxDataSize = 64 << 20 // largest single byte string
)

// ErrMalformed is wrapped by every decoding error.
var ErrMalformed = errors.New("qpb: malformed input")

type encoder struct{ buf []byte }

func (e *encoder) u8(v uint8)       { e.buf = append(e.buf, v) }
func (e *encoder) uv(v uint64)      { e.buf = binary.AppendUvarint(e.buf, v) }
func (e *encoder) fixed64(v uint64) { e.buf = binary.LittleEndian.AppendUint64(e.buf, v) }
func (e *encoder) bool(v bool) {
	if v {
		e.u8(1)
	} else {
		e.u8(0)
	}
}
func (e *encoder) bytes(b []byte) { e.uv(uint64(len(b))); e.buf = append(e.buf, b...) }

type decoder struct {
	buf []byte
	off int
	err error
	ver uint8 // encoding version, set by version()
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s at offset %d", ErrMalformed, fmt.Sprintf(format, args...), d.off)
	}
}

func (d *decoder) u8() uint8 {
	if d.err != nil {
		return 0
	}
	if d.off >= len(d.buf) {
		d.fail("unexpected end of input")
		return 0
	}
	v := d.buf[d.off]
	d.off++
	return v
}

func (d *decoder) uv() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf[d.off:])
	if n <= 0 {
		d.fail("bad uvarint")
		return 0
	}
	d.off += n
	return v
}

func (d *decoder) u32() uint32 {
	v := d.uv()
	if v > 1<<32-1 {
		d.fail("uint32 overflow")
		return 0
	}
	return uint32(v)
}

func (d *decoder) fixed64() uint64 {
	if d.err != nil {
		return 0
	}
	if len(d.buf)-d.off < 8 {
		d.fail("unexpected end of input")
		return 0
	}
	v := binary.LittleEndian.Uint64(d.buf[d.off:])
	d.off += 8
	return v
}

func (d *decoder) bool() bool {
	switch d.u8() {
	case 0:
		return false
	case 1:
		return true
	default:
		d.fail("bad bool")
		return false
	}
}

func (d *decoder) bytes() []byte {
	n := d.uv()
	if d.err != nil {
		return nil
	}
	if n > MaxDataSize || n > uint64(len(d.buf)-d.off) {
		d.fail("byte string length %d exceeds input", n)
		return nil
	}
	if n == 0 {
		return nil
	}
	out := make([]byte, n)
	copy(out, d.buf[d.off:])
	d.off += int(n)
	return out
}

// count reads an element count and checks that the remaining input could
// hold that many elements of at least minSize bytes each.
func (d *decoder) count(minSize int) int {
	n := d.uv()
	if d.err != nil {
		return 0
	}
	if minSize < 1 {
		minSize = 1
	}
	if n > uint64((len(d.buf)-d.off)/minSize) {
		d.fail("element count %d exceeds input", n)
		return 0
	}
	return int(n)
}

func (d *decoder) version() {
	v := d.u8()
	if d.err == nil && (v < MinVersion || v > Version) {
		d.fail("unsupported version %d", v)
	}
	d.ver = v
}

func (d *decoder) finish() error {
	if d.err == nil && d.off != len(d.buf) {
		d.fail("%d trailing bytes", len(d.buf)-d.off)
	}
	return d.err
}

// --- leaf types -------------------------------------------------------------

func (e *encoder) proposalID(id ProposalID) {
	e.uv(uint64(id.Replica))
	e.uv(id.Incarnation)
	e.uv(id.Seq)
}
func (d *decoder) proposalID() ProposalID {
	return ProposalID{Replica: ReplicaID(d.uv()), Incarnation: d.uv(), Seq: d.uv()}
}

func (e *encoder) batchID(id BatchID) { e.uv(uint64(id.Origin)); e.uv(id.Incarnation); e.uv(id.Seq) }
func (d *decoder) batchID() BatchID {
	return BatchID{Origin: ReplicaID(d.uv()), Incarnation: d.uv(), Seq: d.uv()}
}

func (e *encoder) value(v Value) {
	e.uv(uint64(len(v.Batches)))
	for _, b := range v.Batches {
		e.batch(b)
	}
}

func (d *decoder) value() Value {
	n := d.count(4)
	var v Value
	if n > 0 {
		v.Batches = make([]Batch, n)
		for i := range v.Batches {
			v.Batches[i] = d.batch()
		}
	}
	return v
}

func (e *encoder) batch(b Batch) {
	e.batchID(b.ID)
	e.uv(uint64(len(b.Entries)))
	for _, en := range b.Entries {
		e.u8(uint8(en.Type))
		e.bytes(en.Data)
	}
}

func (d *decoder) batch() Batch {
	b := Batch{ID: d.batchID()}
	n := d.count(2)
	if n > 0 {
		b.Entries = make([]Entry, n)
		for i := range b.Entries {
			t := EntryType(d.u8())
			if t > EntryBarrier {
				d.fail("unknown entry type %d", t)
			}
			b.Entries[i] = Entry{Type: t, Data: d.bytes()}
		}
	}
	return b
}

// proposal encodes a proposal. withValue=false omits the value (elision).
func (e *encoder) proposal(p Proposal, withValue bool) {
	e.fixed64(p.Priority)
	if p.IsNil() {
		return
	}
	e.proposalID(p.ID)
	if withValue {
		e.value(p.Value)
	}
}

func (d *decoder) proposal(withValue bool) Proposal {
	p := Proposal{Priority: d.fixed64()}
	if p.IsNil() {
		return p
	}
	p.ID = d.proposalID()
	if withValue {
		p.Value = d.value()
	}
	return p
}

func (e *encoder) decision(x Decision) { e.uv(x.Slot); e.proposal(x.Proposal, true) }
func (d *decoder) decision() Decision {
	return Decision{Slot: d.uv(), Proposal: d.proposal(true)}
}

func (e *encoder) recorderState(s RecorderState) {
	e.uv(uint64(s.Step))
	e.proposal(s.First, true)
	e.proposal(s.Agg, true)
	e.proposal(s.Prev, true)
}

func (d *decoder) recorderState() RecorderState {
	return RecorderState{Step: d.u32(), First: d.proposal(true), Agg: d.proposal(true), Prev: d.proposal(true)}
}

func (e *encoder) ids(ids []ReplicaID) {
	e.uv(uint64(len(ids)))
	for _, id := range ids {
		e.uv(uint64(id))
	}
}

func (d *decoder) ids() []ReplicaID {
	n := d.count(1)
	if n == 0 {
		return nil
	}
	out := make([]ReplicaID, n)
	for i := range out {
		out[i] = ReplicaID(d.uv())
	}
	return out
}

func (e *encoder) config(c Config) {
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
	e.uv(uint64(c.MaxID))
}

func (d *decoder) config() Config {
	var c Config
	c.Params.ClusterID = d.uv()
	c.Params.Alpha = d.uv()
	c.Params.Policy = Policy(d.u8())
	if c.Params.Policy > PolicyAdaptive {
		d.fail("unknown policy %d", c.Params.Policy)
	}
	c.Params.EpochLength = d.uv()
	n := d.count(4)
	if n > 0 {
		c.Members = make([]Member, n)
		for i := range c.Members {
			c.Members[i] = Member{ID: ReplicaID(d.uv()), UUID: d.uv(), Learner: d.bool(), Context: d.bytes()}
		}
	}
	c.HedgeOrder = d.ids()
	c.HedgeEpoch = d.uv()
	if d.ver == 1 {
		// Version 1 listed removed IDs; IDs were never reused, so the
		// highest of them (or of the members) is the high-water mark.
		for _, id := range d.ids() {
			c.MaxID = max(c.MaxID, id)
		}
		c.MaxID = max(c.MaxID, c.HighestID())
	} else {
		c.MaxID = ReplicaID(d.uv())
	}
	return c
}

func (e *encoder) snapshotMeta(m SnapshotMeta) {
	e.uv(m.Index)
	e.uv(uint64(len(m.Configs)))
	for _, c := range m.Configs {
		e.uv(c.Effective)
		e.config(c.Config)
	}
	e.uv(uint64(len(m.Dedup)))
	for _, o := range m.Dedup {
		e.uv(uint64(o.Origin))
		e.uv(o.Incarnation)
		e.uv(o.Floor)
		e.uv(uint64(len(o.Applied)))
		for _, s := range o.Applied {
			e.uv(s)
		}
	}
}

func (d *decoder) snapshotMeta() SnapshotMeta {
	m := SnapshotMeta{Index: d.uv()}
	if n := d.count(8); n > 0 {
		m.Configs = make([]ConfigAt, n)
		for i := range m.Configs {
			m.Configs[i] = ConfigAt{Effective: d.uv(), Config: d.config()}
		}
	}
	if n := d.count(4); n > 0 {
		m.Dedup = make([]OriginState, n)
		for i := range m.Dedup {
			o := OriginState{Origin: ReplicaID(d.uv()), Incarnation: d.uv(), Floor: d.uv()}
			if k := d.count(1); k > 0 {
				o.Applied = make([]uint64, k)
				for j := range o.Applied {
					o.Applied[j] = d.uv()
				}
			}
			m.Dedup[i] = o
		}
	}
	return m
}

func (e *encoder) snapshot(s *Snapshot) {
	e.snapshotMeta(s.Meta)
	e.bytes(s.Data)
}

func (d *decoder) snapshot() *Snapshot {
	return &Snapshot{Meta: d.snapshotMeta(), Data: d.bytes()}
}

// --- Message ----------------------------------------------------------------

// field presence bits for Message
const (
	hasProposal uint16 = 1 << iota
	hasPrev
	hasReq
	hasFetch
	hasDecisions
	hasBatches
	hasSnapshot
	hasSlot
)

// AppendMessage appends the encoding of m to buf.
func AppendMessage(buf []byte, m *Message) []byte {
	e := encoder{buf: buf}
	e.u8(Version)
	e.u8(uint8(m.Type))
	e.uv(uint64(m.From))
	e.uv(uint64(m.To))
	e.uv(m.FromUUID)
	e.uv(m.Incarnation)
	e.uv(m.Commit)
	var bits uint16
	if m.Slot != 0 || m.Step != 0 {
		bits |= hasSlot
	}
	if !m.Proposal.IsNil() {
		bits |= hasProposal
	}
	if !m.Prev.IsNil() {
		bits |= hasPrev
	}
	if m.ReqStep != 0 || !m.ReqID.IsZero() || m.ReqIncarnation != 0 {
		bits |= hasReq
	}
	if m.FetchTo != 0 {
		bits |= hasFetch
	}
	if len(m.Decisions) > 0 {
		bits |= hasDecisions
	}
	if len(m.Batches) > 0 {
		bits |= hasBatches
	}
	if m.Snapshot != nil {
		bits |= hasSnapshot
	}
	e.uv(uint64(bits))
	e.u8(m.Flags)
	if bits&hasSlot != 0 {
		e.uv(m.Slot)
		e.uv(uint64(m.Step))
	}
	if bits&hasProposal != 0 {
		e.proposal(m.Proposal, m.Flags&FlagFirstElided == 0)
	}
	if bits&hasPrev != 0 {
		e.proposal(m.Prev, m.Flags&FlagPrevElided == 0)
	}
	if bits&hasReq != 0 {
		e.uv(uint64(m.ReqStep))
		e.proposalID(m.ReqID)
		e.uv(m.ReqIncarnation)
	}
	if bits&hasFetch != 0 {
		e.uv(m.FetchTo)
	}
	if bits&hasDecisions != 0 {
		e.uv(uint64(len(m.Decisions)))
		for _, x := range m.Decisions {
			e.decision(x)
		}
	}
	if bits&hasBatches != 0 {
		e.uv(uint64(len(m.Batches)))
		for _, b := range m.Batches {
			e.batch(b)
		}
	}
	if bits&hasSnapshot != 0 {
		e.snapshot(m.Snapshot)
	}
	return e.buf
}

// MarshalMessage returns the encoding of m.
func MarshalMessage(m *Message) []byte { return AppendMessage(nil, m) }

// UnmarshalMessage decodes a message. It never panics.
func UnmarshalMessage(b []byte) (Message, error) {
	d := decoder{buf: b}
	var m Message
	d.version()
	m.Type = MessageType(d.u8())
	if d.err == nil && (m.Type < MsgRecord || m.Type > MsgHeartbeat) {
		d.fail("unknown message type %d", m.Type)
	}
	m.From = ReplicaID(d.uv())
	m.To = ReplicaID(d.uv())
	m.FromUUID = d.uv()
	m.Incarnation = d.uv()
	m.Commit = d.uv()
	bits := d.uv()
	if bits >= uint64(hasSlot)<<1 {
		d.fail("unknown field bits %#x", bits)
	}
	m.Flags = d.u8()
	if bits&uint64(hasSlot) != 0 {
		m.Slot = d.uv()
		m.Step = d.u32()
	}
	if bits&uint64(hasProposal) != 0 {
		m.Proposal = d.proposal(m.Flags&FlagFirstElided == 0)
		if d.err == nil && m.Proposal.IsNil() {
			d.fail("nil proposal marked present")
		}
	}
	if bits&uint64(hasPrev) != 0 {
		m.Prev = d.proposal(m.Flags&FlagPrevElided == 0)
		if d.err == nil && m.Prev.IsNil() {
			d.fail("nil prev marked present")
		}
	}
	if bits&uint64(hasReq) != 0 {
		m.ReqStep = d.u32()
		m.ReqID = d.proposalID()
		m.ReqIncarnation = d.uv()
	}
	if bits&uint64(hasFetch) != 0 {
		m.FetchTo = d.uv()
	}
	if bits&uint64(hasDecisions) != 0 {
		n := d.count(9)
		m.Decisions = make([]Decision, n)
		for i := range m.Decisions {
			m.Decisions[i] = d.decision()
		}
	}
	if bits&uint64(hasBatches) != 0 {
		n := d.count(4)
		m.Batches = make([]Batch, n)
		for i := range m.Batches {
			m.Batches[i] = d.batch()
		}
	}
	if bits&uint64(hasSnapshot) != 0 {
		m.Snapshot = d.snapshot()
	}
	if err := d.finish(); err != nil {
		return Message{}, err
	}
	return m, nil
}

// --- persisted types --------------------------------------------------------

func marshal(f func(*encoder)) []byte {
	e := encoder{}
	e.u8(Version)
	f(&e)
	return e.buf
}

func unmarshal(b []byte, f func(*decoder)) error {
	d := decoder{buf: b}
	d.version()
	f(&d)
	return d.finish()
}

// MarshalHardState encodes a HardState.
func MarshalHardState(hs HardState) []byte {
	return marshal(func(e *encoder) { e.uv(hs.Incarnation); e.uv(hs.Fence); e.uv(hs.Floor) })
}

// UnmarshalHardState decodes a HardState.
func UnmarshalHardState(b []byte) (HardState, error) {
	var hs HardState
	err := unmarshal(b, func(d *decoder) { hs = HardState{Incarnation: d.uv(), Fence: d.uv(), Floor: d.uv()} })
	return hs, err
}

// MarshalRecorderEntry encodes a RecorderEntry.
func MarshalRecorderEntry(r RecorderEntry) []byte {
	return marshal(func(e *encoder) { e.uv(r.Slot); e.recorderState(r.State) })
}

// UnmarshalRecorderEntry decodes a RecorderEntry.
func UnmarshalRecorderEntry(b []byte) (RecorderEntry, error) {
	var r RecorderEntry
	err := unmarshal(b, func(d *decoder) { r = RecorderEntry{Slot: d.uv(), State: d.recorderState()} })
	return r, err
}

// MarshalDecision encodes a Decision.
func MarshalDecision(x Decision) []byte { return marshal(func(e *encoder) { e.decision(x) }) }

// UnmarshalDecision decodes a Decision.
func UnmarshalDecision(b []byte) (Decision, error) {
	var x Decision
	err := unmarshal(b, func(d *decoder) { x = d.decision() })
	return x, err
}

// MarshalSnapshotMeta encodes a SnapshotMeta.
func MarshalSnapshotMeta(m SnapshotMeta) []byte {
	return marshal(func(e *encoder) { e.snapshotMeta(m) })
}

// UnmarshalSnapshotMeta decodes a SnapshotMeta.
func UnmarshalSnapshotMeta(b []byte) (SnapshotMeta, error) {
	var m SnapshotMeta
	err := unmarshal(b, func(d *decoder) { m = d.snapshotMeta() })
	return m, err
}

// MarshalSnapshot encodes a Snapshot.
func MarshalSnapshot(s *Snapshot) []byte { return marshal(func(e *encoder) { e.snapshot(s) }) }

// UnmarshalSnapshot decodes a Snapshot.
func UnmarshalSnapshot(b []byte) (*Snapshot, error) {
	var s *Snapshot
	err := unmarshal(b, func(d *decoder) { s = d.snapshot() })
	if err != nil {
		return nil, err
	}
	return s, nil
}

// MarshalConfChange encodes a ConfChange.
func MarshalConfChange(cc ConfChange) []byte {
	return marshal(func(e *encoder) {
		e.u8(uint8(cc.Type))
		e.uv(uint64(cc.ID))
		e.uv(cc.UUID)
		e.bytes(cc.Context)
		e.ids(cc.Order)
		e.uv(cc.Epoch)
	})
}

// UnmarshalConfChange decodes a ConfChange.
func UnmarshalConfChange(b []byte) (ConfChange, error) {
	var cc ConfChange
	err := unmarshal(b, func(d *decoder) {
		cc.Type = ConfChangeType(d.u8())
		if d.err == nil && cc.Type > ConfSetHedgeOrder {
			d.fail("unknown conf change type %d", cc.Type)
		}
		cc.ID = ReplicaID(d.uv())
		cc.UUID = d.uv()
		cc.Context = d.bytes()
		cc.Order = d.ids()
		cc.Epoch = d.uv()
	})
	return cc, err
}

// MarshalConfig encodes a Config.
func MarshalConfig(c Config) []byte { return marshal(func(e *encoder) { e.config(c) }) }

// UnmarshalConfig decodes a Config.
func UnmarshalConfig(b []byte) (Config, error) {
	var c Config
	err := unmarshal(b, func(d *decoder) { c = d.config() })
	return c, err
}

// MarshalValue encodes a Value.
func MarshalValue(v Value) []byte { return marshal(func(e *encoder) { e.value(v) }) }

// UnmarshalValue decodes a Value.
func UnmarshalValue(b []byte) (Value, error) {
	var v Value
	err := unmarshal(b, func(d *decoder) { v = d.value() })
	return v, err
}
