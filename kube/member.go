package kube

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/membership"
	"github.com/zachaller/quepaxa-go/store"
)

// Defaults for Options.
const (
	DefaultPeerPort   = 7480
	DefaultTLSDir     = "/etc/quepaxa/tls"
	DefaultServerName = "quepaxa-peer"
)

// Options configures a Member. The pod identity fields default to the
// environment variables that the manifests in kube/manifests set through
// the downward API.
type Options struct {
	// Namespace, PodName, PodUID and PodIP identify this pod. Defaults:
	// $POD_NAMESPACE, $POD_NAME, $POD_UID, $POD_IP.
	Namespace, PodName, PodUID, PodIP string
	// RecordName names the ConfigMap holding the cluster record. Required:
	// use a name unique to this Deployment.
	RecordName string
	// RecordLabels are set on the ConfigMap when it is created.
	RecordLabels map[string]string
	// PeerPort is the port members talk to each other on. Default 7480.
	PeerPort int
	// TLSDir holds tls.crt, tls.key and ca.crt for mutual peer TLS (a
	// mounted Secret, such as one cert-manager issues). Default
	// /etc/quepaxa/tls. Every pod uses the same certificate, issued for
	// ServerName. The certificate and key are reloaded when they change;
	// the CA bundle is read at start.
	TLSDir string
	// ServerName is the name in the peer certificate. Default quepaxa-peer.
	ServerName string
	// PeerTLS, if set, is used instead of the files in TLSDir.
	PeerTLS *tls.Config
	// InsecurePeers turns peer TLS off. Development only: anyone who can
	// reach the peer port can then change the store and its membership.
	InsecurePeers bool
	// Voters is the number of voting members: 3 (default) or 5. Run at
	// least Voters+1 replicas so that a ready learner can replace a voter.
	Voters int
	// Store configures the state machine.
	Store store.Options
	// LeaveTimeout bounds the graceful leave on shutdown. Keep it below
	// both the pod's terminationGracePeriodSeconds and the manager's
	// GracefulShutdownTimeout. Default 45s.
	LeaveTimeout time.Duration
	// Interval is how often the cluster record is reconciled. Default 1s.
	Interval time.Duration
	// Embed adjusts each member's configuration.
	Embed  func(*embed.Config)
	Logger *slog.Logger
}

// Member runs this pod's QuePaxa member and serves its Store. It
// implements controller-runtime's manager.Runnable, and runs in every
// replica (it does not need leader election).
type Member struct {
	store  *store.Store
	runner *membership.Runner
	opts   Options
}

var (
	_ manager.Runnable               = (*Member)(nil)
	_ manager.LeaderElectionRunnable = (*Member)(nil)
)

// New returns a Member that uses cfg to reach the API server.
func New(cfg *rest.Config, opts Options) (*Member, error) {
	c, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return NewWithClient(c, opts)
}

// NewWithClient is New with a client. The client must not read pods from
// a cache: certificates of death rely on uncached reads.
func NewWithClient(c kubernetes.Interface, opts Options) (*Member, error) {
	env := func(v *string, name string) {
		if *v == "" {
			*v = os.Getenv(name)
		}
	}
	env(&opts.Namespace, "POD_NAMESPACE")
	env(&opts.PodName, "POD_NAME")
	env(&opts.PodUID, "POD_UID")
	env(&opts.PodIP, "POD_IP")
	for _, f := range []struct{ v, what, env string }{
		{opts.Namespace, "Namespace", "POD_NAMESPACE"},
		{opts.PodName, "PodName", "POD_NAME"},
		{opts.PodUID, "PodUID", "POD_UID"},
		{opts.PodIP, "PodIP", "POD_IP"},
		{opts.RecordName, "RecordName", ""},
	} {
		if f.v == "" {
			return nil, errMissing(f.what, f.env)
		}
	}
	if opts.PeerPort == 0 {
		opts.PeerPort = DefaultPeerPort
	}
	if opts.TLSDir == "" {
		opts.TLSDir = DefaultTLSDir
	}
	if opts.ServerName == "" {
		opts.ServerName = DefaultServerName
	}
	if opts.Voters == 0 {
		opts.Voters = 3
	}
	if opts.Voters != 3 && opts.Voters != 5 {
		return nil, fmt.Errorf("kube: Voters must be 3 or 5, not %d", opts.Voters)
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	ptls := opts.PeerTLS
	if ptls == nil && !opts.InsecurePeers {
		var err error
		if ptls, err = peerTLS(opts.TLSDir, opts.ServerName); err != nil {
			return nil, fmt.Errorf("kube: loading peer TLS from %s (set InsecurePeers for development only): %w", opts.TLSDir, err)
		}
	}
	m := &Member{store: store.New(opts.Store), opts: opts}
	addr := net.JoinHostPort(opts.PodIP, strconv.Itoa(opts.PeerPort))
	r, err := membership.New(membership.Config{
		Platform: &Platform{
			Client: c, Namespace: opts.Namespace, RecordName: opts.RecordName, Labels: opts.RecordLabels,
		},
		PodName: opts.PodName, PodUID: opts.PodUID, Addr: addr,
		Listen: func() (net.Listener, error) {
			return net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(opts.PeerPort)))
		},
		PeerTLS: ptls, InsecurePeers: opts.InsecurePeers,
		Target: opts.Voters, Store: m.store,
		Interval: opts.Interval, LeaveTimeout: opts.LeaveTimeout,
		Embed: opts.Embed, Logger: opts.Logger,
	})
	if err != nil {
		return nil, err
	}
	m.runner = r
	return m, nil
}

// Store returns the shared store. It can be used before Start: calls fail
// with store.ErrNotRunning until this pod's member runs, and writes fail
// with membership.ErrNotFormed until the cluster has first formed.
func (m *Member) Store() *store.Store { return m.store }

// Start implements manager.Runnable: it runs the member until ctx ends,
// then leaves the cluster gracefully (bounded by LeaveTimeout).
func (m *Member) Start(ctx context.Context) error { return m.runner.Run(ctx) }

// NeedLeaderElection implements manager.LeaderElectionRunnable: every
// replica runs a member.
func (m *Member) NeedLeaderElection() bool { return false }

// Ready reports whether this pod's member is caught up and the cluster is
// settled. It stays true while the member runs.
func (m *Member) Ready() bool { return m.runner.Ready() }

// ErrNotReady is returned by ReadyCheck before the member is ready.
var ErrNotReady = errors.New("kube: store member not ready")

// ReadyCheck is a healthz.Checker for the manager's readiness endpoint.
// Rollouts rely on it: with maxUnavailable 0, the Deployment controller
// replaces the next pod only once a new pod is ready, and a pod turns
// ready only once the cluster is settled again.
func (m *Member) ReadyCheck(*http.Request) error {
	if !m.Ready() {
		return ErrNotReady
	}
	return nil
}

var _ healthz.Checker = (*Member)(nil).ReadyCheck

// Epoch returns the store's current epoch. A change of Generation means
// the store restarted empty after losing a majority of its voters.
func (m *Member) Epoch() membership.Epoch { return m.runner.Epoch() }

// SetupWithManager adds the member to mgr and registers its readiness
// check as "quepaxa". Set the manager's GracefulShutdownTimeout above
// LeaveTimeout.
func (m *Member) SetupWithManager(mgr manager.Manager) error {
	if err := mgr.Add(m); err != nil {
		return err
	}
	return mgr.AddReadyzCheck("quepaxa", m.ReadyCheck)
}
