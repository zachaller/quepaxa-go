// Package embed runs a QuePaxa member inside another program: storage, the
// TCP peer transport and the node runtime, wired together, around a state
// machine the program supplies.
//
// A member is either durable (Config.DataDir, a walstore WAL that survives
// restarts) or ephemeral (Config.Ephemeral, memory only). An ephemeral member
// that stops is gone for good: a restarted process must join again as a new
// member under a new, higher ID (see docs/design.md, section 5.1).
//
// Membership is changed with AddLearner, Promote and Remove. A removed member
// must keep running until SafeToDecommission reports true. Peers' addresses
// travel in the configuration (each member's Context); a member keeps the
// address of a removed member until that member's decommission gate holds,
// so the leaver keeps hearing the watermarks it waits for.
package embed

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/node"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/transport/tcp"
	"github.com/zachaller/quepaxa-go/vfs"
	"github.com/zachaller/quepaxa-go/walstore"
)

// Config configures a Member.
type Config struct {
	// ID is this member's ID. Required for an ephemeral member and when a
	// data directory is initialised; afterwards it is read from the data
	// directory and must match if set.
	ID qpb.ReplicaID
	// ClusterID names the cluster; peers of another cluster are refused.
	// Required for an ephemeral member and when a data directory is
	// initialised.
	ClusterID uint64

	// DataDir makes the member durable. Exactly one of DataDir and
	// Ephemeral must be set.
	DataDir string
	FS      vfs.FS // default: the OS filesystem
	// Ephemeral keeps all state in memory.
	Ephemeral bool
	// UUID is an ephemeral member's storage UUID: random if zero. A member
	// added with AddLearner must be started with the UUID given there.
	// Durable members take theirs from the data directory.
	UUID uint64

	// PeerListen is the address peers connect to; PeerAdvertise is the
	// address announced to them (default: the listening address).
	PeerListen    string
	PeerAdvertise string
	// PeerListener, if set, is used instead of listening on PeerListen.
	PeerListener net.Listener
	// PeerTLS secures the peer transport. Use mutual TLS (tcp.MutualTLS)
	// in production: the peer port accepts proposals, membership changes
	// included, from anyone who knows the cluster ID. An ephemeral member
	// refuses to start without it unless InsecurePeers is set.
	PeerTLS       *tls.Config
	InsecurePeers bool

	// InitialCluster bootstraps a new cluster: voter ID → peer address.
	// Every initial member must be started with the same InitialCluster
	// and InitialUUIDs. Ignored if storage already holds a configuration.
	InitialCluster map[qpb.ReplicaID]string
	// InitialUUIDs pre-binds initial members' storage UUIDs (optional).
	InitialUUIDs map[qpb.ReplicaID]uint64
	// Join lists peers to contact before this member learns the
	// configuration (a member added with AddLearner): ID → address.
	Join map[qpb.ReplicaID]string
	// Cluster parameters for bootstrap.
	Alpha       uint64     // default 64
	Policy      qpb.Policy // default PolicyStatic
	EpochLength uint64     // for PolicyRoundRobin/Adaptive; default 1024

	// StateMachine is the replicated application. Required.
	StateMachine node.StateMachine
	// OnConfig, if set, is called from the node goroutine whenever the
	// newest configuration changes. It must not block.
	OnConfig func(qpb.Config)

	// Core tunes the consensus core (durations in ticks). ID, UUID,
	// Storage and Ephemeral are set by the member.
	Core          quepaxa.Config
	TickInterval  time.Duration // default 10ms
	SnapshotEvery uint64        // default 10000
	// PromoteMaxLag is how many slots behind this member's commit index a
	// learner may be and still be promoted (default 1024).
	PromoteMaxLag uint64
	// AddressGrace is how long a removed member's address is kept after its
	// decommission gate first holds here (default 10s).
	AddressGrace time.Duration
	Logger       *slog.Logger
}

// Errors returned by Member.
var (
	// ErrRejected: the configuration change was decided but rejected (for
	// example an ID that is already used); it has no effect. The wrapped
	// error says why.
	ErrRejected = errors.New("embed: configuration change rejected")
	// ErrLearnerNotReady: Promote found the learner not caught up. Retry.
	ErrLearnerNotReady = quepaxa.ErrLearnerNotReady
	// ErrRemoved: this member has been removed from the cluster.
	ErrRemoved = node.ErrRemoved
)

// Member is a running member.
type Member struct {
	cfg   Config
	log   *slog.Logger
	uuid  uint64
	wal   *walstore.Store // nil for an ephemeral member
	store node.Storage
	tr    *tcp.Transport
	node  *node.Node

	mu      sync.Mutex
	addrs   map[qpb.ReplicaID]string    // the transport's address book
	members map[qpb.ReplicaID]bool      // members of the newest config
	gateAt  map[qpb.ReplicaID]time.Time // removed members whose gate holds
	closed  bool
	stopc   chan struct{}
	wg      sync.WaitGroup
}

// Start opens (initialising if needed) storage and starts the member.
func Start(cfg Config) (*Member, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.StateMachine == nil {
		return nil, errors.New("embed: StateMachine is required")
	}
	if (cfg.DataDir == "") == !cfg.Ephemeral {
		return nil, errors.New("embed: set exactly one of DataDir and Ephemeral")
	}
	if cfg.Ephemeral && cfg.PeerTLS == nil && !cfg.InsecurePeers {
		return nil, errors.New("embed: an ephemeral member needs PeerTLS (or InsecurePeers for development)")
	}
	if cfg.Alpha == 0 {
		cfg.Alpha = 64
	}
	if cfg.EpochLength == 0 {
		cfg.EpochLength = 1024
	}
	if cfg.PromoteMaxLag == 0 {
		cfg.PromoteMaxLag = 1024
	}
	if cfg.AddressGrace <= 0 {
		cfg.AddressGrace = 10 * time.Second
	}
	m := &Member{
		cfg:     cfg,
		addrs:   map[qpb.ReplicaID]string{},
		members: map[qpb.ReplicaID]bool{},
		gateAt:  map[qpb.ReplicaID]time.Time{},
		stopc:   make(chan struct{}),
	}
	if err := m.openStorage(); err != nil {
		return nil, err
	}
	m.log = cfg.Logger.With("replica", uint64(m.cfg.ID))
	if err := m.bootstrap(); err != nil {
		_ = m.store.Close()
		return nil, err
	}

	var err error
	m.tr, err = tcp.New(tcp.Config{ID: m.cfg.ID, ClusterID: m.cfg.ClusterID, Listen: cfg.PeerListen, Listener: cfg.PeerListener, Advertise: cfg.PeerAdvertise, TLS: cfg.PeerTLS, Handler: m.recv, Logger: m.log})
	if err != nil {
		_ = m.store.Close()
		return nil, err
	}
	for id, a := range cfg.Join {
		m.addrs[id] = a
	}
	m.tr.SetPeers(m.addrs)

	core := cfg.Core
	core.ID, core.UUID, core.Ephemeral = m.cfg.ID, m.uuid, cfg.Ephemeral
	if core.Logger == nil {
		core.Logger = m.log
	}
	nd, err := node.Start(node.Config{
		Core:          core,
		Storage:       m.store,
		Transport:     m.tr,
		StateMachine:  cfg.StateMachine,
		TickInterval:  cfg.TickInterval,
		SnapshotEvery: cfg.SnapshotEvery,
		OnConfig:      m.onConfig,
		Logger:        m.log,
	})
	if err != nil {
		_ = m.tr.Close()
		_ = m.store.Close()
		return nil, err
	}
	m.mu.Lock()
	m.node = nd
	m.mu.Unlock()
	m.wg.Add(1)
	go m.pruneLoop()
	m.log.Info("member started", "peer", m.tr.Addr().String(), "uuid", m.uuid, "ephemeral", cfg.Ephemeral)
	return m, nil
}

func (m *Member) openStorage() error {
	cfg := &m.cfg
	if cfg.Ephemeral {
		if cfg.ID == qpb.None || cfg.ClusterID == 0 {
			return errors.New("embed: an ephemeral member needs ID and ClusterID")
		}
		m.uuid = cfg.UUID
		for m.uuid == 0 {
			var b [8]byte
			if _, err := rand.Read(b[:]); err != nil {
				return err
			}
			m.uuid = binary.LittleEndian.Uint64(b[:])
		}
		m.store = node.NewMemStorage()
		return nil
	}
	if cfg.UUID != 0 {
		return errors.New("embed: UUID is only for ephemeral members; a durable member's is in its data directory")
	}
	sopts := walstore.Options{FS: cfg.FS, Dir: cfg.DataDir, Logger: cfg.Logger}
	wal, err := walstore.Open(sopts)
	if errors.Is(err, walstore.ErrNotInitialized) {
		if cfg.ID == qpb.None {
			return errors.New("embed: ID is required to initialise a data directory")
		}
		if _, err = walstore.Init(sopts, cfg.ID, cfg.ClusterID); err != nil {
			return err
		}
		wal, err = walstore.Open(sopts)
	}
	if err != nil {
		return err
	}
	ident := wal.Identity()
	if cfg.ID != qpb.None && cfg.ID != ident.ID {
		_ = wal.Close()
		return fmt.Errorf("embed: data directory belongs to replica %d, not %d", ident.ID, cfg.ID)
	}
	if cfg.ClusterID != 0 && cfg.ClusterID != ident.ClusterID {
		_ = wal.Close()
		return fmt.Errorf("embed: data directory belongs to cluster %d, not %d", ident.ClusterID, cfg.ClusterID)
	}
	cfg.ID, cfg.ClusterID, m.uuid = ident.ID, ident.ClusterID, ident.UUID
	m.wal, m.store = wal, wal
	return nil
}

// bootstrap writes the initial configuration if storage holds none.
func (m *Member) bootstrap() error {
	cfg := m.cfg
	if len(cfg.InitialCluster) == 0 {
		return nil
	}
	bootstrapped := false
	var write func(qpb.Config) error
	if m.wal != nil {
		bootstrapped, write = m.wal.Bootstrapped(), m.wal.Bootstrap
	} else {
		ms := m.store.(*node.MemStorage)
		write = ms.Bootstrap
	}
	if bootstrapped {
		return nil
	}
	if _, ok := cfg.InitialCluster[cfg.ID]; !ok {
		return fmt.Errorf("embed: replica %d is not in the initial cluster", cfg.ID)
	}
	var ids []qpb.ReplicaID
	for id := range cfg.InitialCluster {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	c := quepaxa.NewBootstrapConfig(qpb.ClusterParams{ClusterID: cfg.ClusterID, Alpha: cfg.Alpha, Policy: cfg.Policy, EpochLength: cfg.EpochLength}, ids...)
	for i := range c.Members {
		mb := &c.Members[i]
		mb.Context = []byte(cfg.InitialCluster[mb.ID])
		mb.UUID = cfg.InitialUUIDs[mb.ID]
	}
	if u := cfg.InitialUUIDs[cfg.ID]; u != 0 && u != m.uuid {
		return fmt.Errorf("embed: InitialUUIDs binds replica %d to %d, but its storage UUID is %d", cfg.ID, u, m.uuid)
	}
	if err := write(c); err != nil {
		return err
	}
	m.log.Info("bootstrapped new cluster", "members", len(ids))
	return nil
}

func (m *Member) recv(msg qpb.Message) {
	m.mu.Lock()
	n := m.node
	m.mu.Unlock()
	if n != nil {
		n.Step(msg)
	}
}

// onConfig runs on the node goroutine whenever the newest configuration
// changes: members' addresses come from their contexts. Addresses of peers
// that are no longer members are kept until pruneLoop drops them.
func (m *Member) onConfig(c qpb.Config) {
	m.mu.Lock()
	clear(m.members)
	for _, mb := range c.Members {
		m.members[mb.ID] = true
		if len(mb.Context) > 0 {
			m.addrs[mb.ID] = string(mb.Context)
		}
	}
	m.tr.SetPeers(m.addrs)
	m.mu.Unlock()
	if m.cfg.OnConfig != nil {
		m.cfg.OnConfig(c)
	}
}

// pruneLoop drops the addresses of peers that are not members: a removed
// member once its decommission gate has held here for AddressGrace (the core
// keeps heartbeating it until then), and a peer that never was a member once
// the configuration is known.
func (m *Member) pruneLoop() {
	defer m.wg.Done()
	t := time.NewTicker(min(time.Second, m.cfg.AddressGrace/2))
	defer t.Stop()
	for {
		select {
		case <-m.stopc:
			return
		case <-m.node.Done():
			return
		case <-t.C:
		}
		m.mu.Lock()
		var others []qpb.ReplicaID
		for id := range m.addrs {
			if !m.members[id] {
				others = append(others, id)
			}
		}
		m.mu.Unlock()
		if len(others) == 0 {
			continue
		}
		type verdict struct{ drop, safe bool }
		vs := map[qpb.ReplicaID]verdict{}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := m.node.Do(ctx, func(rn *quepaxa.RawNode) {
			st := rn.Status()
			if st.Config.Members == nil {
				return // configuration not known yet: keep the join seeds
			}
			for _, id := range others {
				if _, ok := st.Config.Member(id); ok {
					continue
				}
				if !st.Config.WasMember(id) {
					vs[id] = verdict{drop: true}
					continue
				}
				safe, _ := rn.SafeToDecommission(id)
				vs[id] = verdict{safe: safe}
			}
		})
		cancel()
		if err != nil {
			continue
		}
		now := time.Now()
		m.mu.Lock()
		changed := false
		for id, v := range vs {
			if m.members[id] {
				continue
			}
			if v.safe {
				if _, ok := m.gateAt[id]; !ok {
					m.gateAt[id] = now
				}
			}
			if at, ok := m.gateAt[id]; v.drop || ok && now.Sub(at) >= m.cfg.AddressGrace {
				delete(m.addrs, id)
				delete(m.gateAt, id)
				changed = true
			}
		}
		if changed {
			m.tr.SetPeers(m.addrs)
		}
		m.mu.Unlock()
	}
}

// ID returns the member's ID.
func (m *Member) ID() qpb.ReplicaID { return m.cfg.ID }

// ClusterID returns the cluster ID.
func (m *Member) ClusterID() uint64 { return m.cfg.ClusterID }

// UUID returns the member's storage UUID.
func (m *Member) UUID() uint64 { return m.uuid }

// Ephemeral reports whether the member keeps its state only in memory.
func (m *Member) Ephemeral() bool { return m.cfg.Ephemeral }

// PeerAddr returns the peer transport's listening address.
func (m *Member) PeerAddr() net.Addr { return m.tr.Addr() }

// AdvertiseAddr returns the address to announce to peers: PeerAdvertise,
// or the listening address.
func (m *Member) AdvertiseAddr() string {
	if m.cfg.PeerAdvertise != "" {
		return m.cfg.PeerAdvertise
	}
	return m.tr.Addr().String()
}

// Node returns the node runtime: Propose, ReadBarrier and Do.
func (m *Member) Node() *node.Node { return m.node }

// WAL returns the durable storage, or nil for an ephemeral member.
func (m *Member) WAL() *walstore.Store { return m.wal }

// Done is closed when the member stops, for any reason.
func (m *Member) Done() <-chan struct{} { return m.node.Done() }

// Err returns why the member stopped, or nil while it runs.
func (m *Member) Err() error { return m.node.Err() }

// Stop stops the member and releases its resources. An ephemeral member's
// state is gone afterwards.
func (m *Member) Stop() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	m.mu.Unlock()
	close(m.stopc)
	m.node.Stop()
	_ = m.tr.Close()
	m.wg.Wait()
	_ = m.store.Close()
}

// Change reports where a configuration change was decided and from which
// slot it governs.
type Change struct {
	Slot      uint64
	Effective uint64
}

func (m *Member) change(ctx context.Context, cc qpb.ConfChange) (Change, error) {
	res, err := m.node.ProposeConfChange(ctx, cc)
	if err != nil {
		if res.Entry.ConfErr != nil {
			return Change{}, fmt.Errorf("%w: %w", ErrRejected, res.Entry.ConfErr)
		}
		return Change{}, err
	}
	return Change{Slot: res.Entry.Slot, Effective: res.Entry.Effective}, nil
}

// AddLearner adds a non-voting member with the given ID (above every ID
// ever used), storage UUID (zero: bound later by the member itself) and
// peer address. Start the new member with Join pointing at existing
// members; it catches up by snapshot.
func (m *Member) AddLearner(ctx context.Context, id qpb.ReplicaID, uuid uint64, addr string) (Change, error) {
	if addr == "" {
		return Change{}, errors.New("embed: AddLearner needs the new member's peer address")
	}
	return m.change(ctx, qpb.ConfChange{Type: qpb.ConfAddLearner, ID: id, UUID: uuid, Context: []byte(addr)})
}

// Promote makes a learner a voter. Unless force is set it first checks that
// the learner is running and within PromoteMaxLag slots of this member's
// commit index, and returns ErrLearnerNotReady if not.
func (m *Member) Promote(ctx context.Context, id qpb.ReplicaID, force bool) (Change, error) {
	if !force {
		var rerr error
		if err := m.node.Do(ctx, func(rn *quepaxa.RawNode) { rerr = rn.LearnerReady(id, m.cfg.PromoteMaxLag) }); err != nil {
			return Change{}, err
		}
		switch {
		case errors.Is(rerr, quepaxa.ErrLearnerNotReady):
			return Change{}, rerr
		case rerr != nil:
			return Change{}, fmt.Errorf("%w: %w", ErrRejected, rerr)
		}
	}
	return m.change(ctx, qpb.ConfChange{Type: qpb.ConfPromote, ID: id})
}

// Remove removes a member. The removed member must keep running until
// SafeToDecommission reports true for it.
func (m *Member) Remove(ctx context.Context, id qpb.ReplicaID) (Change, error) {
	return m.change(ctx, qpb.ConfChange{Type: qpb.ConfRemove, ID: id})
}

// SafeToDecommission reports whether removed member id may be stopped (and
// its storage destroyed), as far as this member knows. A removed member can
// ask about itself.
func (m *Member) SafeToDecommission(ctx context.Context, id qpb.ReplicaID) (bool, error) {
	var safe bool
	var serr error
	if err := m.node.Do(ctx, func(rn *quepaxa.RawNode) { safe, serr = rn.SafeToDecommission(id) }); err != nil {
		return false, err
	}
	if serr != nil {
		return false, fmt.Errorf("%w: %w", ErrRejected, serr)
	}
	return safe, nil
}

// View is a member's view of the cluster.
type View struct {
	ID qpb.ReplicaID
	// Config is the newest decided configuration; Effective governs the
	// next slot (they differ while a change is inside the α-window).
	Config    qpb.Config
	Effective qpb.Config
	// Settled: the newest configuration governs, all its voters are alive
	// and a majority of them hold every slot before it.
	Settled bool
	// Removed: this member was removed.
	Removed bool
	// Commit is the decided prefix this member knows; DurableCommit the
	// prefix it holds durably (in memory for an ephemeral member).
	Commit, DurableCommit uint64
	Leader                qpb.ReplicaID
	Halted                error
}

// View returns the member's view of the cluster.
func (m *Member) View(ctx context.Context) (View, error) {
	var v View
	err := m.node.Do(ctx, func(rn *quepaxa.RawNode) {
		st := rn.Status()
		v = View{ID: st.ID, Config: st.Config, Effective: st.Effective, Settled: st.Settled, Removed: rn.Removed(),
			Commit: st.Commit, DurableCommit: st.DurableCommit, Leader: st.Leader, Halted: st.Halted}
	})
	return v, err
}

// Status returns the core's full status.
func (m *Member) Status(ctx context.Context) (quepaxa.Status, error) { return m.node.Status(ctx) }
