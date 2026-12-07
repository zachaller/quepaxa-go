package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/internal/failpoint"
	"github.com/zachaller/quepaxa-go/kv"
	"github.com/zachaller/quepaxa-go/node"
	"github.com/zachaller/quepaxa-go/qpb"
)

// KVRequest is the body of POST /v1/kv.
type KVRequest struct {
	Op            string `json:"op"` // put, delete, cas, get
	Key           string `json:"key"`
	Value         []byte `json:"value,omitempty"`
	Expected      []byte `json:"expected,omitempty"`
	ExpectPresent bool   `json:"expect_present,omitempty"`
	// ClientID and Seq identify the request within a client session for
	// exactly-once execution across retries. Seq 0 disables deduplication.
	ClientID uint64 `json:"client_id,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

// KVResponse is the result of a request.
type KVResponse struct {
	Found     bool   `json:"found"`
	Value     []byte `json:"value,omitempty"`
	Succeeded bool   `json:"succeeded,omitempty"`
	Revision  uint64 `json:"revision"`
}

// ErrorResponse is returned with a non-2xx status.
type ErrorResponse struct {
	Error string `json:"error"`
	// Code is a stable machine-readable error code.
	Code string `json:"code"`
}

// Error codes.
const (
	CodeBadRequest     = "bad_request"
	CodeUnavailable    = "unavailable"     // replica stopped or overloaded; retry elsewhere
	CodeTimeout        = "timeout"         // outcome unknown; retry with the same seq
	CodeSessionExpired = "session_expired" // outcome unknown; start a new session
	CodeStaleSeq       = "stale_seq"
	CodeRejected       = "rejected"          // e.g. invalid configuration change
	CodeLearnerBehind  = "learner_not_ready" // promotion refused until the learner catches up
	CodeInternal       = "internal"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code string, err error) {
	writeJSON(w, status, ErrorResponse{Error: err.Error(), Code: code})
}

func (s *Server) nodeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, node.ErrResultCompacted):
		// Applied, result unknown here: a retry within the client session
		// returns the cached result.
		writeErr(w, http.StatusGatewayTimeout, CodeTimeout, err)
	case errors.Is(err, node.ErrOutcomeUnknown):
		// Removed; the write may or may not have been applied. Retrying
		// within the client session at another member settles it.
		writeErr(w, http.StatusGatewayTimeout, CodeTimeout, err)
	case errors.Is(err, node.ErrRemoved):
		// Removed; the write was not applied. Retry at another member.
		writeErr(w, http.StatusServiceUnavailable, CodeUnavailable, err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeErr(w, http.StatusGatewayTimeout, CodeTimeout, err)
	case errors.Is(err, node.ErrStopped), errors.Is(err, quepaxa.ErrNoConfig):
		writeErr(w, http.StatusServiceUnavailable, CodeUnavailable, err)
	default:
		writeErr(w, http.StatusServiceUnavailable, CodeUnavailable, err)
	}
}

func (s *Server) ctx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), s.cfg.RequestTimeout)
}

func parseOp(op string) (kv.Op, bool) {
	switch op {
	case "put":
		return kv.OpPut, true
	case "delete":
		return kv.OpDelete, true
	case "cas":
		return kv.OpCAS, true
	case "get":
		return kv.OpGet, true
	}
	return 0, false
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	var req KVRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, err)
		return
	}
	op, ok := parseOp(req.Op)
	if !ok || req.Key == "" {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, fmt.Errorf("bad op %q or empty key", req.Op))
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	data := kv.EncodeRequest(kv.Request{ClientID: req.ClientID, Seq: req.Seq, Op: op, Key: req.Key, Value: req.Value, Expected: req.Expected, ExpectPresent: req.ExpectPresent})
	s.metrics.proposals.Inc()
	res, err := s.node.Propose(ctx, data)
	if err != nil {
		s.metrics.proposalErrors.Inc()
		s.nodeErr(w, err)
		return
	}
	resp, ok := res.Value.(kv.Response)
	if !ok {
		writeErr(w, http.StatusInternalServerError, CodeInternal, errors.New("unexpected apply result"))
		return
	}
	switch resp.Err {
	case "":
	case kv.ErrSessionExpired.Error():
		writeErr(w, http.StatusConflict, CodeSessionExpired, errors.New(resp.Err))
		return
	case kv.ErrStaleSeq.Error():
		writeErr(w, http.StatusConflict, CodeStaleSeq, errors.New(resp.Err))
		return
	default:
		writeErr(w, http.StatusBadRequest, CodeBadRequest, errors.New(resp.Err))
		return
	}
	writeJSON(w, http.StatusOK, KVResponse{Found: resp.Found, Value: resp.Value, Succeeded: resp.Succeeded, Revision: resp.Revision})
}

// handleGet serves a read. By default it is linearizable (a read barrier
// through the log); ?consistency=serializable reads local state.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if r.URL.Query().Get("consistency") != "serializable" {
		ctx, cancel := s.ctx(r)
		defer cancel()
		s.metrics.reads.Inc()
		if err := s.node.ReadBarrier(ctx); err != nil {
			s.nodeErr(w, err)
			return
		}
	}
	v, rev, found := s.kv.Get(key)
	writeJSON(w, http.StatusOK, KVResponse{Found: found, Value: v, Revision: rev})
}

// RangeResponse is the result of GET /v1/range.
type RangeResponse struct {
	Keys   []string `json:"keys"`
	Values [][]byte `json:"values"`
}

func (s *Server) handleRange(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if q.Get("consistency") != "serializable" {
		ctx, cancel := s.ctx(r)
		defer cancel()
		if err := s.node.ReadBarrier(ctx); err != nil {
			s.nodeErr(w, err)
			return
		}
	}
	keys, vals := s.kv.Range(q.Get("start"), q.Get("end"), limit)
	writeJSON(w, http.StatusOK, RangeResponse{Keys: keys, Values: vals})
}

// MemberJSON describes a member.
type MemberJSON struct {
	ID       uint64 `json:"id"`
	Voter    bool   `json:"voter"`
	UUID     uint64 `json:"uuid,omitempty"`
	PeerAddr string `json:"peer_addr,omitempty"`
}

// StatusJSON is the body of GET /v1/status.
type StatusJSON struct {
	ID            uint64       `json:"id"`
	UUID          uint64       `json:"uuid"`
	ClusterID     uint64       `json:"cluster_id"`
	Incarnation   uint64       `json:"incarnation"`
	Commit        uint64       `json:"commit"`
	DurableCommit uint64       `json:"durable_commit"`
	Applied       uint64       `json:"applied"`
	Floor         uint64       `json:"floor"`
	Fence         uint64       `json:"fence"`
	Leader        uint64       `json:"leader"`
	PendingWork   int          `json:"pending_work"`
	Proposers     int          `json:"proposers"`
	RecorderSlots int          `json:"recorder_slots"`
	WALBytes      int64        `json:"wal_bytes"`
	Members       []MemberJSON `json:"members"`
	HedgeOrder    []uint64     `json:"hedge_order"`
	Halted        string       `json:"halted,omitempty"`
}

func membersJSON(c qpb.Config) []MemberJSON {
	var out []MemberJSON
	for _, m := range c.Members {
		out = append(out, MemberJSON{ID: uint64(m.ID), Voter: !m.Learner, UUID: m.UUID, PeerAddr: string(m.Context)})
	}
	return out
}

func (s *Server) status(ctx context.Context) (StatusJSON, error) {
	st, err := s.node.Status(ctx)
	if err != nil {
		return StatusJSON{}, err
	}
	out := StatusJSON{
		ID: uint64(st.ID), UUID: s.UUID(), ClusterID: s.cfg.ClusterID, Incarnation: st.Incarnation,
		Commit: st.Commit, DurableCommit: st.DurableCommit, Applied: st.Applied, Floor: st.Floor, Fence: st.Fence,
		Leader: uint64(st.Leader), PendingWork: st.PendingWork, Proposers: st.Proposers, RecorderSlots: st.RecorderSlots,
		WALBytes: s.m.WAL().Stats().WALBytes, Members: membersJSON(st.Config),
	}
	for _, id := range st.Config.HedgeOrder {
		out.HedgeOrder = append(out.HedgeOrder, uint64(id))
	}
	if st.Halted != nil {
		out.Halted = st.Halted.Error()
	}
	return out, nil
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := s.ctx(r)
	defer cancel()
	st, err := s.status(ctx)
	if err != nil {
		s.nodeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleMembers(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := s.ctx(r)
	defer cancel()
	if r.URL.Query().Get("consistency") != "serializable" {
		if err := s.node.ReadBarrier(ctx); err != nil {
			s.nodeErr(w, err)
			return
		}
	}
	st, err := s.node.Status(ctx)
	if err != nil {
		s.nodeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, membersJSON(st.Config))
}

// MemberChange is the body of POST /v1/members.
type MemberChange struct {
	Op       string `json:"op"` // add-learner, promote, remove
	ID       uint64 `json:"id"`
	PeerAddr string `json:"peer_addr,omitempty"`
	UUID     uint64 `json:"uuid,omitempty"`
	// Force skips the catch-up check on promote.
	Force bool `json:"force,omitempty"`
}

// MemberChangeResponse reports where a change takes effect.
type MemberChangeResponse struct {
	Slot      uint64 `json:"slot"`
	Effective uint64 `json:"effective"`
}

func (s *Server) handleMemberChange(w http.ResponseWriter, r *http.Request) {
	var req MemberChange
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, err)
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	id := qpb.ReplicaID(req.ID)
	var ch embed.Change
	var err error
	switch req.Op {
	case "add-learner":
		if req.PeerAddr == "" {
			writeErr(w, http.StatusBadRequest, CodeBadRequest, errors.New("peer_addr is required"))
			return
		}
		ch, err = s.m.AddLearner(ctx, id, req.UUID, req.PeerAddr)
	case "promote":
		ch, err = s.m.Promote(ctx, id, req.Force)
	case "remove":
		ch, err = s.m.Remove(ctx, id)
	default:
		writeErr(w, http.StatusBadRequest, CodeBadRequest, fmt.Errorf("unknown op %q", req.Op))
		return
	}
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, MemberChangeResponse{Slot: ch.Slot, Effective: ch.Effective})
	case errors.Is(err, embed.ErrLearnerNotReady):
		writeErr(w, http.StatusConflict, CodeLearnerBehind, err)
	case errors.Is(err, embed.ErrRejected):
		writeErr(w, http.StatusConflict, CodeRejected, err)
	default:
		s.nodeErr(w, err)
	}
}

// SafeResponse is the body of GET /v1/members/{id}/safe-to-decommission.
type SafeResponse struct {
	Safe bool `json:"safe"`
}

func (s *Server) handleSafe(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, err)
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	safe, err := s.m.SafeToDecommission(ctx, id)
	switch {
	case errors.Is(err, embed.ErrRejected):
		writeErr(w, http.StatusConflict, CodeRejected, err)
		return
	case err != nil:
		s.nodeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, SafeResponse{Safe: safe})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*s.cfg.RequestTimeout/10+1)
	defer cancel()
	st, err := s.node.Status(ctx)
	if err != nil || st.Halted != nil {
		writeErr(w, http.StatusServiceUnavailable, CodeUnavailable, fmt.Errorf("unhealthy: %v %v", err, st.Halted))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"healthy": true, "has_config": st.Config.Members != nil})
}

func (s *Server) handleFailpoints(w http.ResponseWriter, r *http.Request) {
	if !failpoint.Enabled {
		writeErr(w, http.StatusNotFound, CodeBadRequest, errors.New("built without failpoints"))
		return
	}
	writeJSON(w, http.StatusOK, failpoint.List())
}

func (s *Server) handleFailpointSet(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	if err := failpoint.Enable(r.PathValue("name"), string(b)); err != nil {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleFailpointDel(w http.ResponseWriter, r *http.Request) {
	failpoint.Disable(r.PathValue("name"))
	w.WriteHeader(http.StatusNoContent)
}
