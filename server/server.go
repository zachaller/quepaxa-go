// Package server runs a QuePaxa replica of the replicated key-value store:
// durable storage (walstore), the TCP peer transport, the node runtime, the
// kv state machine and an HTTP/JSON API for clients and operators.
//
// QuePaxa has no single leader for writes: every replica accepts writes and
// proposes them (forwarding to the current slot leader when that is
// faster), so clients may talk to any member.
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"sync"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/kv"
	"github.com/zachaller/quepaxa-go/node"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/vfs"
)

// Config configures a Server.
type Config struct {
	// ID is this replica's ID. Required on first start; afterwards it is
	// read from the data directory and must match if set.
	ID        qpb.ReplicaID
	ClusterID uint64
	DataDir   string
	FS        vfs.FS // default: the OS filesystem

	// PeerListen is the address peers connect to. PeerAdvertise is the
	// address announced to peers (default PeerListen).
	PeerListen    string
	PeerAdvertise string
	// ClientListen is the HTTP API address.
	ClientListen string
	// PeerListener and ClientListener, if set, replace the listen addresses
	// (tests).
	PeerListener   net.Listener
	ClientListener net.Listener

	// InitialCluster bootstraps a new cluster: voter ID → peer address. Only
	// used when the data directory has never been bootstrapped. Every
	// initial member must be started with the same InitialCluster.
	InitialCluster map[qpb.ReplicaID]string
	// Join lists peer addresses to reach before this replica learns the
	// configuration (a new member added with POST /v1/members).
	Join map[qpb.ReplicaID]string
	// Cluster parameters for bootstrap.
	Alpha       uint64     // default 64
	Policy      qpb.Policy // default PolicyStatic
	EpochLength uint64     // for PolicyRoundRobin/Adaptive; default 1024

	PeerTLS   *tls.Config
	ClientTLS *tls.Config

	// Core tunes the consensus core (durations in ticks). ID, UUID and
	// Storage are set by the server.
	Core           quepaxa.Config
	TickInterval   time.Duration // default 10ms
	SnapshotEvery  uint64        // default 10000
	MaxSessions    int           // default kv.DefaultMaxSessions
	RequestTimeout time.Duration // default 10s
	// PromoteMaxLag is how many slots behind this replica's commit index a
	// learner may be and still be promoted (default 1024).
	PromoteMaxLag uint64
	Logger        *slog.Logger
}

// Server is a running replica.
type Server struct {
	cfg     Config
	log     *slog.Logger
	m       *embed.Member
	node    *node.Node
	kv      *kv.Store
	http    *http.Server
	cln     net.Listener
	metrics *metrics

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// Start opens (initialising if needed) the data directory and starts the
// replica.
func Start(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.PromoteMaxLag == 0 {
		cfg.PromoteMaxLag = 1024
	}
	if cfg.DataDir == "" {
		return nil, errors.New("server: a data directory is required")
	}
	s := &Server{cfg: cfg, kv: kv.New(cfg.MaxSessions)}
	m, err := embed.Start(embed.Config{
		ID:             cfg.ID,
		ClusterID:      cfg.ClusterID,
		DataDir:        cfg.DataDir,
		FS:             cfg.FS,
		PeerListen:     cfg.PeerListen,
		PeerAdvertise:  cfg.PeerAdvertise,
		PeerListener:   cfg.PeerListener,
		PeerTLS:        cfg.PeerTLS,
		InitialCluster: cfg.InitialCluster,
		Join:           cfg.Join,
		Alpha:          cfg.Alpha,
		Policy:         cfg.Policy,
		EpochLength:    cfg.EpochLength,
		StateMachine:   s.kv,
		Core:           cfg.Core,
		TickInterval:   cfg.TickInterval,
		SnapshotEvery:  cfg.SnapshotEvery,
		PromoteMaxLag:  cfg.PromoteMaxLag,
		Logger:         cfg.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	s.m, s.node = m, m.Node()
	s.cfg.ID, s.cfg.ClusterID = m.ID(), m.ClusterID()
	s.log = cfg.Logger.With("replica", uint64(m.ID()))
	s.metrics = newMetrics(s)

	s.cln = cfg.ClientListener
	if s.cln == nil {
		if s.cln, err = net.Listen("tcp", cfg.ClientListen); err != nil {
			s.Stop()
			return nil, err
		}
	}
	if cfg.ClientTLS != nil {
		s.cln = tls.NewListener(s.cln, cfg.ClientTLS)
	}
	s.http = &http.Server{Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.http.Serve(s.cln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("http server", "err", err)
		}
	}()
	s.log.Info("started", "peer", m.PeerAddr().String(), "client", s.cln.Addr().String(), "uuid", m.UUID())
	return s, nil
}

// ID returns the replica ID.
func (s *Server) ID() qpb.ReplicaID { return s.cfg.ID }

// UUID returns the storage UUID.
func (s *Server) UUID() uint64 { return s.m.UUID() }

// ClientAddr returns the HTTP API address.
func (s *Server) ClientAddr() net.Addr { return s.cln.Addr() }

// PeerAddr returns the peer transport address.
func (s *Server) PeerAddr() net.Addr { return s.m.PeerAddr() }

// Member returns the embedded member.
func (s *Server) Member() *embed.Member { return s.m }

// Node returns the replica's node.
func (s *Server) Node() *node.Node { return s.node }

// KV returns the state machine.
func (s *Server) KV() *kv.Store { return s.kv }

// Done is closed when the replica stops (for example on a fatal storage
// error).
func (s *Server) Done() <-chan struct{} { return s.node.Done() }

// Err returns why the replica stopped.
func (s *Server) Err() error { return s.node.Err() }

// Stop stops the replica and releases its resources.
func (s *Server) Stop() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	// Stop the member first: requests waiting on it then fail at once and
	// the HTTP server drains quickly.
	if s.m != nil {
		s.m.Stop()
	}
	if s.http != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.http.Shutdown(ctx)
		cancel()
	}
	if s.metrics != nil {
		s.metrics.stop()
	}
	s.wg.Wait()
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/kv", s.handleKV)
	mux.HandleFunc("GET /v1/kv/{key...}", s.handleGet)
	mux.HandleFunc("GET /v1/range", s.handleRange)
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("GET /v1/members", s.handleMembers)
	mux.HandleFunc("POST /v1/members", s.handleMemberChange)
	mux.HandleFunc("GET /v1/members/{id}/safe-to-decommission", s.handleSafe)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.Handle("GET /metrics", s.metrics.handler())
	mux.HandleFunc("GET /debug/failpoints", s.handleFailpoints)
	mux.HandleFunc("PUT /debug/failpoints/{name}", s.handleFailpointSet)
	mux.HandleFunc("DELETE /debug/failpoints/{name}", s.handleFailpointDel)
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return s.metrics.instrument(mux)
}

func parseID(s string) (qpb.ReplicaID, error) {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v == 0 {
		return 0, fmt.Errorf("bad replica id %q", s)
	}
	return qpb.ReplicaID(v), nil
}
