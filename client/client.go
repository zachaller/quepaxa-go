// Package client is a Go client for the QuePaxa key-value server.
//
// Any replica accepts reads and writes. The client spreads requests over
// its endpoints and fails over on errors. Writes run in client sessions: a
// write keeps its (ClientID, Seq) across retries, so the server applies it
// at most once, and a successful response means it was applied exactly
// once. The client keeps a pool of sessions so concurrent writes do not
// wait for each other.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"
)

// Errors.
var (
	// ErrUnknownOutcome: the write may or may not have been applied (the
	// deadline passed while retrying, or its session expired).
	ErrUnknownOutcome = errors.New("client: outcome unknown")
	// ErrNoEndpoints: no endpoint was configured.
	ErrNoEndpoints = errors.New("client: no endpoints")
)

// APIError is an error returned by the server.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("server: %s (%s, HTTP %d)", e.Message, e.Code, e.Status)
}

// Config configures a Client.
type Config struct {
	// Endpoints are base URLs such as http://10.0.0.1:2379.
	Endpoints []string
	// HTTPClient, if set, is used for requests (for TLS settings).
	HTTPClient *http.Client
	// AttemptTimeout bounds one attempt against one endpoint. Default 3s.
	AttemptTimeout time.Duration
	// Sessions is the number of concurrent write sessions. Default 64.
	Sessions int
}

// Client is safe for concurrent use.
type Client struct {
	cfg      Config
	eps      atomic.Pointer[[]string]
	hc       *http.Client
	next     atomic.Uint64
	sessions chan *session
}

type session struct {
	id  uint64
	seq uint64
}

func randUint64() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint64(b[:]) | 1
}

// New returns a client.
func New(cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, ErrNoEndpoints
	}
	if cfg.AttemptTimeout <= 0 {
		cfg.AttemptTimeout = 3 * time.Second
	}
	if cfg.Sessions <= 0 {
		cfg.Sessions = 64
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: cfg.Sessions, IdleConnTimeout: 90 * time.Second}}
	}
	c := &Client{cfg: cfg, hc: hc, sessions: make(chan *session, cfg.Sessions)}
	for range cfg.Sessions {
		c.sessions <- &session{id: randUint64()}
	}
	c.next.Store(randUint64())
	c.SetEndpoints(cfg.Endpoints)
	return c, nil
}

// SetEndpoints replaces the endpoints (for example after a membership
// change). In-flight requests are not affected.
func (c *Client) SetEndpoints(eps []string) {
	if len(eps) == 0 {
		return
	}
	cp := append([]string(nil), eps...)
	c.eps.Store(&cp)
}

// Endpoints returns the current endpoints.
func (c *Client) Endpoints() []string { return append([]string(nil), *c.eps.Load()...) }

// Close releases idle connections.
func (c *Client) Close() { c.hc.CloseIdleConnections() }

// Response is the result of a key-value operation.
type Response struct {
	Found     bool   `json:"found"`
	Value     []byte `json:"value,omitempty"`
	Succeeded bool   `json:"succeeded,omitempty"`
	Revision  uint64 `json:"revision"`
}

type kvRequest struct {
	Op            string `json:"op"`
	Key           string `json:"key"`
	Value         []byte `json:"value,omitempty"`
	Expected      []byte `json:"expected,omitempty"`
	ExpectPresent bool   `json:"expect_present,omitempty"`
	ClientID      uint64 `json:"client_id,omitempty"`
	Seq           uint64 `json:"seq,omitempty"`
}

// Put sets key to value. The response reports the previous value.
func (c *Client) Put(ctx context.Context, key string, value []byte) (Response, error) {
	return c.write(ctx, kvRequest{Op: "put", Key: key, Value: value})
}

// Delete removes key.
func (c *Client) Delete(ctx context.Context, key string) (Response, error) {
	return c.write(ctx, kvRequest{Op: "delete", Key: key})
}

// CompareAndSwap sets key to value if its current value equals expected
// (expectPresent true) or the key is absent (expectPresent false).
// Response.Succeeded reports whether the swap happened.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expected []byte, expectPresent bool, value []byte) (Response, error) {
	return c.write(ctx, kvRequest{Op: "cas", Key: key, Expected: expected, ExpectPresent: expectPresent, Value: value})
}

// Get reads key linearizably.
func (c *Client) Get(ctx context.Context, key string) (Response, error) {
	return c.get(ctx, key, false)
}

// GetSerializable reads key from one replica's local state, which may be
// stale.
func (c *Client) GetSerializable(ctx context.Context, key string) (Response, error) {
	return c.get(ctx, key, true)
}

func (c *Client) get(ctx context.Context, key string, serializable bool) (Response, error) {
	path := "/v1/kv/" + url.PathEscape(key)
	if serializable {
		path += "?consistency=serializable"
	}
	var out Response
	err := c.retry(ctx, func(ctx context.Context, ep string) error {
		return c.do(ctx, http.MethodGet, ep+path, nil, &out)
	})
	return out, err
}

func (c *Client) write(ctx context.Context, req kvRequest) (Response, error) {
	var s *session
	select {
	case s = <-c.sessions:
	case <-ctx.Done():
		return Response{}, ctx.Err()
	}
	defer func() { c.sessions <- s }()
	s.seq++
	req.ClientID, req.Seq = s.id, s.seq
	body, err := json.Marshal(req)
	if err != nil {
		return Response{}, err
	}
	var out Response
	attempted := false
	err = c.retry(ctx, func(ctx context.Context, ep string) error {
		attempted = true
		return c.do(ctx, http.MethodPost, ep+"/v1/kv", body, &out)
	})
	var ae *APIError
	switch {
	case err == nil:
		return out, nil
	case errors.As(err, &ae) && ae.Code == "session_expired":
		// Start over with a fresh session; the old request's fate is unknown.
		s.id, s.seq = randUint64(), 0
		return Response{}, fmt.Errorf("%w: %v", ErrUnknownOutcome, err)
	case errors.As(err, &ae) && ae.Code == "bad_request":
		return Response{}, err
	case attempted:
		return Response{}, fmt.Errorf("%w: %v", ErrUnknownOutcome, err)
	}
	return Response{}, err
}

// retryable reports whether an attempt's error may succeed elsewhere or
// later.
func retryable(err error) bool {
	var ae *APIError
	if errors.As(err, &ae) {
		return ae.Code == "unavailable" || ae.Code == "timeout" || ae.Code == "learner_not_ready" || ae.Status >= 500
	}
	return true // transport error
}

// retry runs f against endpoints in turn until it succeeds, fails with a
// non-retryable error, or ctx is done.
func (c *Client) retry(ctx context.Context, f func(ctx context.Context, ep string) error) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	backoff := 5 * time.Millisecond
	var last error
	for {
		eps := *c.eps.Load()
		ep := eps[c.next.Add(1)%uint64(len(eps))]
		actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
		err := f(actx, ep)
		cancel()
		if err == nil {
			return nil
		}
		if !retryable(err) {
			return err
		}
		last = err
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), last)
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 200*time.Millisecond)
	}
}

func (c *Client) do(ctx context.Context, method, u string, body []byte, out any) error {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		_ = json.Unmarshal(b, &e)
		if e.Error == "" {
			e.Error = string(b)
		}
		return &APIError{Status: resp.StatusCode, Code: e.Code, Message: e.Error}
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return json.Unmarshal(b, out)
}

// Member describes a cluster member.
type Member struct {
	ID       uint64 `json:"id"`
	Voter    bool   `json:"voter"`
	UUID     uint64 `json:"uuid,omitempty"`
	PeerAddr string `json:"peer_addr,omitempty"`
}

// Members returns the newest configuration.
func (c *Client) Members(ctx context.Context) ([]Member, error) {
	var out []Member
	err := c.retry(ctx, func(ctx context.Context, ep string) error {
		return c.do(ctx, http.MethodGet, ep+"/v1/members", nil, &out)
	})
	return out, err
}

// MemberChangeResult reports where a membership change takes effect.
type MemberChangeResult struct {
	Slot      uint64 `json:"slot"`
	Effective uint64 `json:"effective"`
}

func (c *Client) memberChange(ctx context.Context, op string, id uint64, peerAddr string, force bool) (MemberChangeResult, error) {
	body, _ := json.Marshal(map[string]any{"op": op, "id": id, "peer_addr": peerAddr, "force": force})
	var out MemberChangeResult
	err := c.retry(ctx, func(ctx context.Context, ep string) error {
		return c.do(ctx, http.MethodPost, ep+"/v1/members", body, &out)
	})
	return out, err
}

// AddLearner adds a non-voting member reachable by peers at peerAddr.
// Replica IDs must never be reused.
func (c *Client) AddLearner(ctx context.Context, id uint64, peerAddr string) (MemberChangeResult, error) {
	return c.memberChange(ctx, "add-learner", id, peerAddr, false)
}

// Promote makes a learner a voter. The server refuses a learner that is not
// running or not caught up; Promote keeps retrying until it is, or ctx ends.
func (c *Client) Promote(ctx context.Context, id uint64) (MemberChangeResult, error) {
	return c.memberChange(ctx, "promote", id, "", false)
}

// ForcePromote makes a learner a voter without the catch-up check.
func (c *Client) ForcePromote(ctx context.Context, id uint64) (MemberChangeResult, error) {
	return c.memberChange(ctx, "promote", id, "", true)
}

// Remove removes a member. Keep the removed replica running until
// SafeToDecommission reports true.
func (c *Client) Remove(ctx context.Context, id uint64) (MemberChangeResult, error) {
	return c.memberChange(ctx, "remove", id, "", false)
}

// SafeToDecommission reports whether a removed member may be shut down
// without risking acknowledged data.
func (c *Client) SafeToDecommission(ctx context.Context, id uint64) (bool, error) {
	var out struct {
		Safe bool `json:"safe"`
	}
	err := c.retry(ctx, func(ctx context.Context, ep string) error {
		return c.do(ctx, http.MethodGet, ep+"/v1/members/"+strconv.FormatUint(id, 10)+"/safe-to-decommission", nil, &out)
	})
	return out.Safe, err
}

// Status is a replica's status.
type Status struct {
	ID            uint64   `json:"id"`
	UUID          uint64   `json:"uuid"`
	ClusterID     uint64   `json:"cluster_id"`
	Incarnation   uint64   `json:"incarnation"`
	Commit        uint64   `json:"commit"`
	DurableCommit uint64   `json:"durable_commit"`
	Applied       uint64   `json:"applied"`
	Floor         uint64   `json:"floor"`
	Fence         uint64   `json:"fence"`
	Leader        uint64   `json:"leader"`
	PendingWork   int      `json:"pending_work"`
	Proposers     int      `json:"proposers"`
	RecorderSlots int      `json:"recorder_slots"`
	WALBytes      int64    `json:"wal_bytes"`
	Members       []Member `json:"members"`
	HedgeOrder    []uint64 `json:"hedge_order"`
	Halted        string   `json:"halted,omitempty"`
}

// StatusOf returns the status of the replica at endpoint ep.
func (c *Client) StatusOf(ctx context.Context, ep string) (Status, error) {
	var out Status
	err := c.do(ctx, http.MethodGet, ep+"/v1/status", nil, &out)
	return out, err
}

// SetFailpoint enables a failpoint on the replica at ep (servers built with
// the failpoints tag only). An empty spec disables it.
func (c *Client) SetFailpoint(ctx context.Context, ep, name, spec string) error {
	if spec == "" {
		return c.do(ctx, http.MethodDelete, ep+"/debug/failpoints/"+url.PathEscape(name), nil, nil)
	}
	return c.do(ctx, http.MethodPut, ep+"/debug/failpoints/"+url.PathEscape(name), []byte(spec), nil)
}
