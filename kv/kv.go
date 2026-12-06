// Package kv is a replicated key-value state machine with client sessions
// for exactly-once writes.
//
// Every write carries (ClientID, Seq). A replica remembers, per client, the
// highest Seq applied and its response; a retry of that Seq returns the
// cached response instead of applying again, and an older Seq is rejected.
// Clients must therefore issue writes of one session one at a time. Sessions
// are evicted deterministically (least recently used, by slot) when there
// are more than MaxSessions; a write on an evicted session whose Seq is not
// 1 is rejected with ErrSessionExpired, and its outcome is then unknown to
// the client.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"

	quepaxa "github.com/zachaller/quepaxa-go"
)

// Op is a request type.
type Op uint8

// Operations.
const (
	OpPut Op = iota + 1
	OpDelete
	OpCAS // set Key to Value if its current value equals Expected (or is absent when !ExpectPresent)
	OpGet // a read through the log
)

func (o Op) String() string {
	switch o {
	case OpPut:
		return "put"
	case OpDelete:
		return "delete"
	case OpCAS:
		return "cas"
	case OpGet:
		return "get"
	}
	return fmt.Sprintf("op(%d)", uint8(o))
}

// Request is a replicated command.
type Request struct {
	ClientID      uint64
	Seq           uint64 // 0: no session (not deduplicated)
	Op            Op
	Key           string
	Value         []byte
	Expected      []byte
	ExpectPresent bool
}

// Response is the result of a Request.
type Response struct {
	Found     bool   // the key existed before the operation
	Value     []byte // previous value (put/delete/cas) or current value (get)
	Succeeded bool   // cas: the comparison held
	Revision  uint64 // slot that applied the request
	Err       string // non-empty: the request was rejected
}

// Errors reported in Response.Err.
var (
	ErrSessionExpired = errors.New("kv: session expired; outcome unknown")
	ErrStaleSeq       = errors.New("kv: request older than the session's last")
)

// DefaultMaxSessions is the default session table size.
const DefaultMaxSessions = 100000

type session struct {
	seq      uint64
	resp     Response
	lastSlot uint64
}

type item struct {
	value []byte
	rev   uint64
}

// Store is the state machine. It is safe for concurrent reads while the
// node goroutine applies.
type Store struct {
	mu          sync.RWMutex
	data        map[string]item
	sessions    map[uint64]*session
	maxSessions int
	applied     uint64
}

// New returns an empty store.
func New(maxSessions int) *Store {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return &Store{data: map[string]item{}, sessions: map[uint64]*session{}, maxSessions: maxSessions}
}

// Apply implements node.StateMachine. The returned value is a Response.
func (s *Store) Apply(e quepaxa.CommittedEntry) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = e.Slot
	req, err := DecodeRequest(e.Entry.Data)
	if err != nil {
		return Response{Err: err.Error(), Revision: e.Slot}
	}
	if req.Seq == 0 {
		return s.exec(req, e.Slot)
	}
	ss := s.sessions[req.ClientID]
	switch {
	case ss == nil && req.Seq != 1:
		return Response{Err: ErrSessionExpired.Error(), Revision: e.Slot}
	case ss != nil && req.Seq == ss.seq:
		ss.lastSlot = e.Slot
		return ss.resp
	case ss != nil && req.Seq < ss.seq:
		return Response{Err: ErrStaleSeq.Error(), Revision: e.Slot}
	}
	resp := s.exec(req, e.Slot)
	if ss == nil {
		ss = &session{}
		s.sessions[req.ClientID] = ss
		s.evict(req.ClientID)
	}
	ss.seq, ss.resp, ss.lastSlot = req.Seq, resp, e.Slot
	return resp
}

func (s *Store) exec(req Request, slot uint64) Response {
	cur, found := s.data[req.Key]
	resp := Response{Found: found, Value: cur.value, Revision: slot}
	switch req.Op {
	case OpPut:
		s.data[req.Key] = item{value: req.Value, rev: slot}
	case OpDelete:
		delete(s.data, req.Key)
	case OpCAS:
		ok := found == req.ExpectPresent && (!found || string(cur.value) == string(req.Expected))
		if ok {
			s.data[req.Key] = item{value: req.Value, rev: slot}
		}
		resp.Succeeded = ok
	case OpGet:
	default:
		resp = Response{Err: fmt.Sprintf("kv: unknown op %d", req.Op), Revision: slot}
	}
	return resp
}

// evict removes least recently used sessions (never keep) beyond the limit.
func (s *Store) evict(keep uint64) {
	if len(s.sessions) <= s.maxSessions {
		return
	}
	type cand struct {
		id   uint64
		slot uint64
	}
	var cs []cand
	for id, ss := range s.sessions {
		if id != keep {
			cs = append(cs, cand{id, ss.lastSlot})
		}
	}
	sort.Slice(cs, func(i, j int) bool {
		if cs[i].slot != cs[j].slot {
			return cs[i].slot < cs[j].slot
		}
		return cs[i].id < cs[j].id
	})
	// Evict 1/16 extra so eviction is amortised.
	n := len(s.sessions) - s.maxSessions + s.maxSessions/16
	for i := 0; i < n && i < len(cs); i++ {
		delete(s.sessions, cs[i].id)
	}
}

// Get reads a key locally. Linearizable only after node.ReadBarrier.
func (s *Store) Get(key string) (value []byte, rev uint64, found bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	it, ok := s.data[key]
	return it.value, it.rev, ok
}

// Range returns up to limit keys in [start, end) in order (end "" means
// no upper bound).
func (s *Store) Range(start, end string, limit int) (keys []string, values [][]byte) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for k := range s.data {
		if k >= start && (end == "" || k < end) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	for _, k := range keys {
		values = append(values, s.data[k].value)
	}
	return keys, values
}

// Len returns the number of keys.
func (s *Store) Len() int { s.mu.RLock(); defer s.mu.RUnlock(); return len(s.data) }

// Applied returns the last applied slot.
func (s *Store) Applied() uint64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.applied }

const snapVersion = 1

// Snapshot implements node.StateMachine. The encoding is deterministic.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := []byte{snapVersion}
	b = binary.AppendUvarint(b, s.applied)
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		it := s.data[k]
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, it.value)
		b = binary.AppendUvarint(b, it.rev)
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		ss := s.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, ss.seq)
		b = binary.AppendUvarint(b, ss.lastSlot)
		b = appendResponse(b, ss.resp)
	}
	return b, nil
}

// Restore implements node.StateMachine.
func (s *Store) Restore(data []byte) error {
	data2 := map[string]item{}
	sessions := map[uint64]*session{}
	var applied uint64
	if len(data) > 0 {
		d := decoder{b: data}
		if v := d.byte(); v != snapVersion {
			return fmt.Errorf("kv: snapshot version %d", v)
		}
		applied = d.uvarint()
		n := d.count()
		for i := uint64(0); i < n && d.err == nil; i++ {
			k := string(d.bytes())
			v := d.bytes()
			data2[k] = item{value: v, rev: d.uvarint()}
		}
		n = d.count()
		for i := uint64(0); i < n && d.err == nil; i++ {
			id := d.uvarint()
			ss := &session{seq: d.uvarint(), lastSlot: d.uvarint()}
			ss.resp = d.response()
			sessions[id] = ss
		}
		if d.err != nil {
			return fmt.Errorf("kv: corrupt snapshot: %w", d.err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data, s.sessions, s.applied = data2, sessions, applied
	return nil
}

// EncodeRequest serialises a request as an entry payload.
func EncodeRequest(r Request) []byte {
	b := []byte{byte(r.Op)}
	b = binary.AppendUvarint(b, r.ClientID)
	b = binary.AppendUvarint(b, r.Seq)
	b = appendBytes(b, []byte(r.Key))
	b = appendBytes(b, r.Value)
	b = appendBytes(b, r.Expected)
	if r.ExpectPresent {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	return b
}

// DecodeRequest parses an entry payload.
func DecodeRequest(b []byte) (Request, error) {
	d := decoder{b: b}
	r := Request{Op: Op(d.byte())}
	r.ClientID = d.uvarint()
	r.Seq = d.uvarint()
	r.Key = string(d.bytes())
	r.Value = d.bytes()
	r.Expected = d.bytes()
	r.ExpectPresent = d.byte() == 1
	if d.err != nil {
		return Request{}, fmt.Errorf("kv: malformed request: %w", d.err)
	}
	return r, nil
}

func appendBytes(b, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

func appendResponse(b []byte, r Response) []byte {
	var flags byte
	if r.Found {
		flags |= 1
	}
	if r.Succeeded {
		flags |= 2
	}
	if r.Value != nil {
		flags |= 4
	}
	b = append(b, flags)
	b = appendBytes(b, r.Value)
	b = binary.AppendUvarint(b, r.Revision)
	return appendBytes(b, []byte(r.Err))
}

var errShort = errors.New("truncated")

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) byte() byte {
	if d.err != nil || len(d.b) == 0 {
		d.err = errShort
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errShort
		return 0
	}
	d.b = d.b[n:]
	return v
}

// count reads a collection length, bounded by the remaining input.
func (d *decoder) count() uint64 {
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		d.err = errShort
		return 0
	}
	return n
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil || n > uint64(len(d.b)) {
		d.err = errShort
		return nil
	}
	v := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return v
}

func (d *decoder) response() Response {
	flags := d.byte()
	r := Response{Found: flags&1 != 0, Succeeded: flags&2 != 0}
	r.Value = d.bytes()
	if flags&4 == 0 {
		r.Value = nil
	}
	r.Revision = d.uvarint()
	r.Err = string(d.bytes())
	return r
}
