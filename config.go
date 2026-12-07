package quepaxa

import (
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"

	"github.com/zachaller/quepaxa-go/qpb"
)

// Rand is the source of randomness for proposal priorities. Implementations
// need not be safe for concurrent use. Priorities must be unpredictable to
// the network adversary, so production code should use the default
// (ChaCha8 seeded from crypto/rand).
type Rand interface {
	Uint64() uint64
}

// NewCryptoSeededRand returns a fast ChaCha8 generator seeded from crypto/rand.
func NewCryptoSeededRand() Rand {
	var seed [32]byte
	if _, err := crand.Read(seed[:]); err != nil {
		panic(fmt.Sprintf("quepaxa: crypto/rand: %v", err))
	}
	return rand.NewChaCha8(seed)
}

// NewSeededRand returns a deterministic generator for tests and simulation.
func NewSeededRand(seed uint64) Rand {
	var s [32]byte
	binary.LittleEndian.PutUint64(s[:], seed)
	binary.LittleEndian.PutUint64(s[8:], seed^0x9e3779b97f4a7c15)
	return rand.NewChaCha8(s)
}

// Config configures a RawNode. Durations are in ticks.
type Config struct {
	// ID is this replica's identity. Required, non-zero.
	ID qpb.ReplicaID
	// UUID identifies this replica's storage. It is generated when the data
	// directory is initialised and never changes. Zero disables identity
	// binding for this replica.
	UUID uint64
	// Storage provides the persisted state at boot and snapshots for lagging
	// peers. Required.
	Storage Storage
	// Applied is the last slot already applied to the application state
	// machine (at least the snapshot index). Committed entries are emitted
	// from Applied+1.
	Applied uint64
	// Ephemeral declares that replicas keep their state only in memory: a
	// replica that fails is gone for good and comes back, if at all, as a
	// new member with a new ID. The decommission gate and ConfSettled then
	// stop counting peers suspected of having failed, since their copies
	// may no longer exist. Every replica of a cluster must agree on this.
	Ephemeral bool

	// HeartbeatTicks is the interval at which an otherwise idle replica
	// sends its watermark to each peer. Default 2.
	HeartbeatTicks int
	// RetransmitTicks is how long a proposer waits for a recorder's reply
	// before resending the current step. Default 3.
	RetransmitTicks int
	// HedgeTicks is the hedging delay Δ: the replica at effective position j
	// in a slot's hedging order starts proposing j·Δ after the slot became
	// active. Default 6.
	HedgeTicks int
	// SuspectTicks: a peer silent for longer is skipped when computing
	// effective hedging positions and forwarding targets. Suspicion only
	// affects performance, never safety or eventual progress. Default 4·HeartbeatTicks+HedgeTicks.
	SuspectTicks int
	// FetchTicks is how long to wait for a fetch reply before retrying.
	// Default 6.
	FetchTicks int
	// Window is the number of slots this replica may have in flight beyond
	// its decided prefix. It is capped at the cluster's Alpha. Default 32.
	Window int
	// MaxProposalBytes caps the size of the value proposed for one slot.
	// Default 1 MiB.
	MaxProposalBytes int
	// MaxFetchDecisions caps the decisions returned for one fetch. Default 256.
	MaxFetchDecisions int
	// MaxSlotsAhead bounds how far beyond its decided prefix this replica
	// will keep recorder state. Default 1<<16.
	MaxSlotsAhead uint64
	// FenceChunk is how many slots the fast-path fence advances at a time.
	// After a restart the leader loses the fast path for at most this many
	// slots; each advance costs one extra fsync before an H Record leaves.
	// Default 128.
	FenceChunk uint64

	// Rand supplies proposal priorities. Default NewCryptoSeededRand().
	Rand Rand
	// Logger receives diagnostic logs. Default discards.
	Logger *slog.Logger
	// Tracer, if set, observes protocol events (testing and validation).
	Tracer Tracer
	// DisableTuner stops this replica from proposing hedging orders under
	// PolicyAdaptive.
	DisableTuner bool
	// Knobs inject deliberate bugs. Testing only; never set in production.
	Knobs *TestingKnobs
}

// TestingKnobs reintroduce known-fatal bugs so that tests can prove they
// would be caught. Every field defaults to correct behaviour.
type TestingKnobs struct {
	IgnoreFence            bool // use H for slots at or below the boot fence
	NoSameIDFastPath       bool // fast path checks only the H priority
	NoStepEcho             bool // count replies to earlier steps' requests
	NoFloor                bool // create recorder state at or below the floor
	WipeRecorderOnSnapshot bool // snapshot install deletes all recorder state
	IgnoreAlpha            bool // use the newest configuration for every slot
	NoDedup                bool // apply duplicate batches
	EarlyDecommission      bool // report removed members safe immediately
}

func (k *TestingKnobs) on(f func(*TestingKnobs) bool) bool { return k != nil && f(k) }

// ErrInvalidConfig is wrapped by configuration validation errors.
var ErrInvalidConfig = errors.New("quepaxa: invalid config")

func (c *Config) validateAndDefault() error {
	if c.ID == qpb.None {
		return fmt.Errorf("%w: ID must be non-zero", ErrInvalidConfig)
	}
	if c.Storage == nil {
		return fmt.Errorf("%w: Storage is required", ErrInvalidConfig)
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&c.HeartbeatTicks, 2)
	def(&c.RetransmitTicks, 3)
	def(&c.HedgeTicks, 6)
	def(&c.SuspectTicks, 4*c.HeartbeatTicks+c.HedgeTicks)
	def(&c.FetchTicks, 6)
	def(&c.Window, 32)
	def(&c.MaxProposalBytes, 1<<20)
	def(&c.MaxFetchDecisions, 256)
	if c.MaxSlotsAhead == 0 {
		c.MaxSlotsAhead = 1 << 16
	}
	if c.FenceChunk == 0 {
		c.FenceChunk = 128
	}
	if c.Rand == nil {
		c.Rand = NewCryptoSeededRand()
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

// ValidateBootstrap checks a bootstrap configuration.
func ValidateBootstrap(c qpb.Config) error {
	if c.Params.Alpha == 0 {
		return fmt.Errorf("%w: Alpha must be >= 1", ErrInvalidConfig)
	}
	voters := 0
	seen := map[qpb.ReplicaID]bool{}
	for i, m := range c.Members {
		if m.ID == qpb.None {
			return fmt.Errorf("%w: member ID 0", ErrInvalidConfig)
		}
		if seen[m.ID] {
			return fmt.Errorf("%w: duplicate member %d", ErrInvalidConfig, m.ID)
		}
		if i > 0 && c.Members[i-1].ID > m.ID {
			return fmt.Errorf("%w: members not sorted by ID", ErrInvalidConfig)
		}
		seen[m.ID] = true
		if !m.Learner {
			voters++
		}
	}
	if voters == 0 {
		return fmt.Errorf("%w: no voters", ErrInvalidConfig)
	}
	if !isPermutation(c.HedgeOrder, c.Voters()) {
		return fmt.Errorf("%w: HedgeOrder must list every voter once", ErrInvalidConfig)
	}
	return nil
}

func isPermutation(order, voters []qpb.ReplicaID) bool {
	if len(order) != len(voters) {
		return false
	}
	set := make(map[qpb.ReplicaID]int, len(voters))
	for _, v := range voters {
		set[v]++
	}
	for _, o := range order {
		if set[o] != 1 {
			return false
		}
		set[o]--
	}
	return true
}

// NewBootstrapConfig returns a configuration with the given voters, in the
// given hedging order, and cluster parameters.
func NewBootstrapConfig(params qpb.ClusterParams, voters ...qpb.ReplicaID) qpb.Config {
	c := qpb.Config{Params: params, HedgeOrder: append([]qpb.ReplicaID(nil), voters...)}
	for _, v := range voters {
		c.Members = append(c.Members, qpb.Member{ID: v})
	}
	sortMembers(c.Members)
	return c
}
