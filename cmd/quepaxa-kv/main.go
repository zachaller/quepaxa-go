// Command quepaxa-kv runs one replica of the QuePaxa key-value store.
//
// Bootstrap a three-replica cluster (run once per replica, same
// --initial-cluster everywhere):
//
//	quepaxa-kv --id 1 --cluster-id 7 --data-dir /var/lib/qpx1 \
//	  --listen-peer :7001 --listen-client :8001 \
//	  --initial-cluster 1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001
//
// Add a fourth replica: first `quepaxactl member add-learner 4 10.0.0.4:7001`,
// then start it with --join listing existing peers instead of
// --initial-cluster, wait until it caught up, then `quepaxactl member promote 4`.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "quepaxa-kv:", err)
		os.Exit(1)
	}
}

func parsePeers(s string) (map[qpb.ReplicaID]string, error) {
	if s == "" {
		return nil, nil
	}
	out := map[qpb.ReplicaID]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", part)
		}
		v, err := strconv.ParseUint(id, 10, 64)
		if err != nil || v == 0 {
			return nil, fmt.Errorf("bad replica id %q", id)
		}
		out[qpb.ReplicaID(v)] = addr
	}
	return out, nil
}

func parsePolicy(s string) (qpb.Policy, error) {
	switch s {
	case "static", "":
		return qpb.PolicyStatic, nil
	case "round-robin":
		return qpb.PolicyRoundRobin, nil
	case "adaptive":
		return qpb.PolicyAdaptive, nil
	}
	return 0, fmt.Errorf("unknown policy %q", s)
}

func tlsConfig(cert, key, ca string, server bool) (*tls.Config, error) {
	if cert == "" && ca == "" {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	if cert != "" {
		c, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{c}
	}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("no certificates in " + ca)
		}
		cfg.RootCAs = pool
		if server {
			cfg.ClientCAs = pool
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	return cfg, nil
}

func run() error {
	var (
		id             = flag.Uint64("id", 0, "replica ID (required when initialising a data directory)")
		clusterID      = flag.Uint64("cluster-id", 0, "cluster ID (required when initialising)")
		dataDir        = flag.String("data-dir", "", "data directory")
		listenPeer     = flag.String("listen-peer", "127.0.0.1:7001", "peer listen address")
		advertisePeer  = flag.String("advertise-peer", "", "peer address announced to the cluster (default --listen-peer)")
		listenClient   = flag.String("listen-client", "127.0.0.1:8001", "client (HTTP) listen address")
		initialCluster = flag.String("initial-cluster", "", "bootstrap a new cluster: id=peer-addr,...")
		join           = flag.String("join", "", "join an existing cluster through these peers: id=peer-addr,...")
		alpha          = flag.Uint64("alpha", 64, "α-window for configuration changes (bootstrap only)")
		policy         = flag.String("policy", "static", "hedging policy: static, round-robin, adaptive (bootstrap only)")
		epoch          = flag.Uint64("epoch-length", 1024, "slots per tuning epoch (bootstrap only)")
		tick           = flag.Duration("tick", 10*time.Millisecond, "logical tick")
		hedge          = flag.Int("hedge-ticks", 0, "hedging delay Δ in ticks (0: default)")
		window         = flag.Int("window", 0, "pipelining window in slots (0: default)")
		snapEvery      = flag.Uint64("snapshot-every", 10000, "compact after this many applied slots")
		timeout        = flag.Duration("request-timeout", 10*time.Second, "server-side request timeout")
		peerCert       = flag.String("peer-cert", "", "peer TLS certificate")
		peerKey        = flag.String("peer-key", "", "peer TLS key")
		peerCA         = flag.String("peer-ca", "", "peer TLS CA (enables mutual TLS)")
		clientCert     = flag.String("client-cert", "", "client API TLS certificate")
		clientKey      = flag.String("client-key", "", "client API TLS key")
		clientCA       = flag.String("client-ca", "", "client API CA (requires client certificates)")
		logLevel       = flag.String("log-level", "info", "debug, info, warn, error")
		logJSON        = flag.Bool("log-json", false, "log in JSON")
	)
	flag.Parse()
	if *dataDir == "" {
		return errors.New("--data-dir is required")
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		return err
	}
	var h slog.Handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})
	if *logJSON {
		h = slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})
	}
	logger := slog.New(h)
	initial, err := parsePeers(*initialCluster)
	if err != nil {
		return err
	}
	joinPeers, err := parsePeers(*join)
	if err != nil {
		return err
	}
	pol, err := parsePolicy(*policy)
	if err != nil {
		return err
	}
	peerTLS, err := tlsConfig(*peerCert, *peerKey, *peerCA, true)
	if err != nil {
		return err
	}
	clientTLS, err := tlsConfig(*clientCert, *clientKey, *clientCA, true)
	if err != nil {
		return err
	}
	srv, err := server.Start(server.Config{
		ID: qpb.ReplicaID(*id), ClusterID: *clusterID, DataDir: *dataDir,
		PeerListen: *listenPeer, PeerAdvertise: *advertisePeer, ClientListen: *listenClient,
		InitialCluster: initial, Join: joinPeers,
		Alpha: *alpha, Policy: pol, EpochLength: *epoch,
		PeerTLS: peerTLS, ClientTLS: clientTLS,
		Core:         quepaxa.Config{HedgeTicks: *hedge, Window: *window},
		TickInterval: *tick, SnapshotEvery: *snapEvery, RequestTimeout: *timeout,
		Logger: logger,
	})
	if err != nil {
		return err
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case s := <-sig:
		logger.Info("shutting down", "signal", s.String())
		srv.Stop()
		return nil
	case <-srv.Done():
		err := srv.Err()
		srv.Stop()
		return fmt.Errorf("replica stopped: %w", err)
	}
}
