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
	"sync/atomic"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/kv"
	"github.com/zachaller/quepaxa-go/node"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/transport/tcp"
	"github.com/zachaller/quepaxa-go/vfs"
	"github.com/zachaller/quepaxa-go/walstore"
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
	store   *walstore.Store
	tr      *tcp.Transport
	node    *node.Node
	stepTo  atomic.Pointer[node.Node] // set once the node runs
	kv      *kv.Store
	http    *http.Server
	cln     net.Listener
	metrics *metrics

	mu     sync.Mutex
	peers  map[qpb.ReplicaID]string
	closed bool
	wg     sync.WaitGroup
}

// Start opens (initialising if needed) the data directory and starts the
// replica.
func Start(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Alpha == 0 {
		cfg.Alpha = 64
	}
	if cfg.EpochLength == 0 {
		cfg.EpochLength = 1024
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.PromoteMaxLag == 0 {
		cfg.PromoteMaxLag = 1024
	}
	if cfg.PeerAdvertise == "" {
		cfg.PeerAdvertise = cfg.PeerListen
	}
	sopts := walstore.Options{FS: cfg.FS, Dir: cfg.DataDir, Logger: cfg.Logger}
	store, err := walstore.Open(sopts)
	if errors.Is(err, walstore.ErrNotInitialized) {
		if cfg.ID == qpb.None {
			return nil, errors.New("server: --id is required to initialise a data directory")
		}
		if _, err = walstore.Init(sopts, cfg.ID, cfg.ClusterID); err != nil {
			return nil, err
		}
		store, err = walstore.Open(sopts)
	}
	if err != nil {
		return nil, err
	}
	ident := store.Identity()
	if cfg.ID != qpb.None && cfg.ID != ident.ID {
		_ = store.Close()
		return nil, fmt.Errorf("server: data directory belongs to replica %d, not %d", ident.ID, cfg.ID)
	}
	if cfg.ClusterID != 0 && cfg.ClusterID != ident.ClusterID {
		_ = store.Close()
		return nil, fmt.Errorf("server: data directory belongs to cluster %d, not %d", ident.ClusterID, cfg.ClusterID)
	}
	cfg.ID, cfg.ClusterID = ident.ID, ident.ClusterID
	log := cfg.Logger.With("replica", uint64(cfg.ID))
	if !store.Bootstrapped() && len(cfg.InitialCluster) > 0 {
		if _, ok := cfg.InitialCluster[cfg.ID]; !ok {
			_ = store.Close()
			return nil, fmt.Errorf("server: replica %d is not in the initial cluster", cfg.ID)
		}
		var ids []qpb.ReplicaID
		for id := range cfg.InitialCluster {
			ids = append(ids, id)
		}
		sortIDs(ids)
		c := quepaxa.NewBootstrapConfig(qpb.ClusterParams{ClusterID: cfg.ClusterID, Alpha: cfg.Alpha, Policy: cfg.Policy, EpochLength: cfg.EpochLength}, ids...)
		for i := range c.Members {
			c.Members[i].Context = []byte(cfg.InitialCluster[c.Members[i].ID])
		}
		if err := store.Bootstrap(c); err != nil {
			_ = store.Close()
			return nil, err
		}
		log.Info("bootstrapped new cluster", "members", len(ids))
	}

	s := &Server{cfg: cfg, log: log, store: store, kv: kv.New(cfg.MaxSessions), peers: map[qpb.ReplicaID]string{}}
	s.tr, err = tcp.New(tcp.Config{ID: cfg.ID, ClusterID: cfg.ClusterID, Listen: cfg.PeerListen, Listener: cfg.PeerListener, TLS: cfg.PeerTLS, Handler: s.recv, Logger: log})
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	for id, a := range cfg.Join {
		s.peers[id] = a
	}
	s.tr.SetPeers(s.peers)

	core := cfg.Core
	core.ID, core.UUID = cfg.ID, ident.UUID
	if core.Logger == nil {
		core.Logger = log
	}
	s.node, err = node.Start(node.Config{
		Core:          core,
		Storage:       store,
		Transport:     s.tr,
		StateMachine:  s.kv,
		TickInterval:  cfg.TickInterval,
		SnapshotEvery: cfg.SnapshotEvery,
		OnConfig:      s.onConfig,
		Logger:        log,
	})
	if err != nil {
		_ = s.tr.Close()
		_ = store.Close()
		return nil, err
	}
	s.stepTo.Store(s.node)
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
			log.Error("http server", "err", err)
		}
	}()
	log.Info("started", "peer", s.tr.Addr().String(), "client", s.cln.Addr().String(), "uuid", ident.UUID)
	return s, nil
}

func (s *Server) recv(m qpb.Message) {
	if n := s.stepTo.Load(); n != nil {
		n.Step(m)
	}
}

// onConfig runs on the node goroutine whenever the newest configuration
// changes: it refreshes the transport's address book from member contexts.
func (s *Server) onConfig(c qpb.Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range c.Members {
		if len(m.Context) > 0 {
			s.peers[m.ID] = string(m.Context)
		}
	}
	s.tr.SetPeers(s.peers)
}

// ID returns the replica ID.
func (s *Server) ID() qpb.ReplicaID { return s.cfg.ID }

// UUID returns the storage UUID.
func (s *Server) UUID() uint64 { return s.store.Identity().UUID }

// ClientAddr returns the HTTP API address.
func (s *Server) ClientAddr() net.Addr { return s.cln.Addr() }

// PeerAddr returns the peer transport address.
func (s *Server) PeerAddr() net.Addr { return s.tr.Addr() }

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
	// Stop the node first: requests waiting on it then fail at once and the
	// HTTP server drains quickly.
	if s.node != nil {
		s.node.Stop()
	}
	if s.http != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.http.Shutdown(ctx)
		cancel()
	}
	if s.tr != nil {
		_ = s.tr.Close()
	}
	if s.metrics != nil {
		s.metrics.stop()
	}
	_ = s.store.Close()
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

func sortIDs(ids []qpb.ReplicaID) {
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j] < ids[j-1]; j-- {
			ids[j], ids[j-1] = ids[j-1], ids[j]
		}
	}
}

func parseID(s string) (qpb.ReplicaID, error) {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v == 0 {
		return 0, fmt.Errorf("bad replica id %q", s)
	}
	return qpb.ReplicaID(v), nil
}
