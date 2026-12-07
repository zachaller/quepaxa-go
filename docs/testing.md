# Testing

The test framework is layered. Each layer catches a different class of bug,
and every layer is runnable locally with `make`.

| Layer | Where | Run |
|---|---|---|
| Unit and table tests | every package | `make test` |
| Data-driven interaction tests (golden files) | `quepaxatest/` | `make test`; `make rewrite` after intentional changes |
| Deterministic simulation with invariants | `internal/sim/` | `make sim SEEDS=300`, `make sim-long` |
| Canary bugs (the simulator must catch each) | `internal/sim/` | `make canary` |
| Native fuzzing | `qpb`, `wal`, `kv` | `make fuzz-smoke FUZZTIME=30s` |
| WAL crash, fault-injection and randomized recovery | `wal/`, `walstore/`, `vfs/` | `make test` |
| Linearizability under faults, in-process | `tests/robustness/` | `make robustness` |
| Multi-process chaos | `tests/e2e/` | `make e2e` |
| Membership planner model | `membership/` | `make membership-model` |
| Kubernetes adapter, manifests | `kube/` (nested module) | `make kube-test` |
| Kubernetes end-to-end (kind) | `kube/e2e/` | `make kube-e2e` (needs a kind cluster; CI) |
| TLA+ model checking | `tla/` | `make tla` |
| Benchmarks | root, `qpb`, `wal`, `tests/bench` | `make bench` |

## Data-driven interaction tests

`quepaxatest` scripts clusters of `RawNode`s step by step and compares the
transcript with golden files in `quepaxatest/testdata/`. These tests pin down
exact protocol behaviour:

- the fast path;
- forwarding to the leader;
- hedging;
- the fence after a restart;
- snapshot install;
- membership changes and the decommission gate;
- memory-only members (`ephemeral.txt`): ID reuse rejected, a removed
  member's batch dropped the same way everywhere, an idle leaver reaching
  its gate.

`TestEphemeralStateBounded` (root package) replaces members 10,000 times and
checks that configuration, dedup, peer and tuner state stay bounded.

Commands include:

- cluster setup: `add-nodes`, `add-learner`, `crash`, `restart`;
- proposals: `propose`, `propose-conf-change`;
- driving the cluster: `process-ready`, `deliver-msgs`, `drop`, `stabilize`,
  `tick`, `run`, `settle` (like `run`, but prints nothing);
- inspection and maintenance: `compact`, `status`, `log`, `conf`,
  `safe-to-decommission`.

## Deterministic simulation

`internal/sim` runs whole clusters on virtual time from one seed. The same
seed produces the same execution: `TestDeterminism` asserts the trace hash.
Every message goes through the wire codec.

**Faults.**

- Network: loss, duplication, reordering, delay, symmetric and asymmetric
  partitions.
- Crashes: crashes that lose unsynced writes, and crashes in the middle of
  persisting a Ready (an arbitrary prefix of its writes survives).
- Membership churn: add learner, promote, remove, decommission.
- Compaction pressure.
- Memory-only members (`Profile.Ephemeral`): every crash is permanent. The
  real `membership.Plan` replaces dead members under new IDs, from a
  cluster record that the simulator keeps. Processes register as a
  Deployment would start pods, and graceful rollouts mark an old voter as
  leaving. The fault injector follows
  the repair budget exactly: at most f voter losses per repair window, and
  the window closes only once the cluster is settled (see
  `docs/design.md`, section 5.1).

**Profiles.** `calm`, `default`, `five-replicas`, `lossy`, `crashy`,
`compacting`, `churn`, `churn-five`, `round-robin`, `adaptive`,
`ephemeral`, `ephemeral-5`.

**Invariants, checked continuously.**

- **Agreement.** At most one decided value per slot, across replicas and
  across restarts.
- **Validity.** Decided values were proposed.
- **Consistency.** Applied prefixes are identical (hash chain), and no batch
  is applied twice.
- **Durability.** Acknowledged operations are never lost.
- **Externalisation.** No message carries an incarnation before it is
  durable.
- **Fence.**
  - No two different `H` proposals in one slot are sent on the wire.
  - A replica's own step-4 `H` Record is never sent above its durable fence.
- **Storage.**
  - No state is held at or below the floor.
  - Installing a snapshot preserves recorder state above its index.
  - Recorder steps never go backwards, and recorder state never regresses
    within a step.
- **Config agreement.** Every slot is governed by one configuration on every
  replica.
- **Quorum alive (ephemeral).** No configuration that still governs slots
  has a majority of its voters destroyed.
- **End of run.** Convergence, and liveness after healing: operations
  submitted after the network heals must be applied. In ephemeral profiles,
  the supervisor must also have restored a full configuration whose members
  are all up.

Reproduce a failure exactly:

```
go test ./internal/sim -run 'TestSim/churn-five$' -sim.seed=41 -v
```

### Canaries

`quepaxa.TestingKnobs` reintroduce known-fatal bugs, and `TestCanaries`
asserts that the simulator reports each one:

- skipping fsync;
- ignoring the fence;
- not echoing the step;
- no compaction floor;
- wiping recorder state on snapshot;
- ignoring α;
- no dedup;
- recorder amnesia.

Two more canaries break the memory-only rules rather than the code:
`ephemeral-same-id-restart` restarts a destroyed replica empty under its old
ID, and `ephemeral-draft-budget` closes the repair window too early.

`EarlyDecommission` needs a disk loss right after a decommission, which the
simulator rarely produces; TLA+ refutes it instead (see below).
`NoSameIDFastPath` is not a fatal bug on its own: the fence already rules
out a second `H` proposal (see `docs/design.md`, section 3.1).

## Embedded members and the transport

- `embed` tests run memory-only members over real TCP, with a test network
  that cuts a member off by reading the handshake's sender:
  - a new member that knows one seed address learns every peer from its
    snapshot, so the cluster keeps working after the seed is removed;
  - a member removed while partitioned, whose address the others have
    since dropped, still learns after healing that it may stop;
  - a durable member keeps its identity and data across restarts.
- `transport/tcp` tests check that with `tcp.MutualTLS` a peer holding a
  certificate from another CA, or using no TLS, delivers nothing, and that
  an unlisted peer is answered at its advertised address while a listed one
  is never overridden.

## The store

- **Time model** (`TestTimeModel`). Several replicas of the store's state
  machine run against one log, under an adversarial schedule:
  - proposals (client writes, and `Advance`s measured on any replica's
    clock) are decided arbitrarily late and in any order;
  - replicas apply at their own pace;
  - idle gaps of an hour occur, and clocks run up to 1% apart;
  - replicas restore from each other's snapshots.

  It checks that no key expires before its TTL has elapsed since the write
  that set it was issued, and that every replica reaches the same state with
  the same events. `TestTimeModelCanaries` breaks the rules on purpose, and
  both broken variants must be caught: arming at write time, and accepting
  `Advance`s for an old sequence.
- **Unit tests.** Conditions, versions, `Touch`, expiry order and cap, the
  idle-then-arm case, snapshot round trips, and watch resets.
- **Fuzzing.** `FuzzDecodeOp` checks the entry codec. `FuzzApply` applies
  arbitrary entries to two replicas, one restored midway from the other's
  snapshot, and checks that they agree.
- **Real members** (`store/store_test.go`), over TCP:
  - linearizable reads and CAS across members;
  - TTLs expire everywhere, never early, and `Touch` keeps a key alive;
  - with concurrent writers, list plus events equals the final state on
    every member;
  - a timed-out write's pending handle resolves to its real outcome;
  - a removed member's writes fail with `ErrNotApplied`.

## Membership

- **Planner model** (`membership/plan_model_test.go`, `make
  membership-model`). An exhaustive depth-bounded search (about 227k
  states), plus random walks, runs the real `Plan` against a model of the
  real cluster:
  - proposals decide arbitrarily late, in any order, or are lost;
  - configurations become effective one at a time;
  - reconcilers act on the newest or a lagging view, and on the current
    record or one of the last three (a stale read, whose record updates
    fail the compare-and-swap but whose proposals go through);
  - processes register, die (with a death certificate) or ask to leave;
  - a process restarts the store whenever `MayRestart` allows.

  It checks that every governing real voter set is one of the record's
  candidate sets, and that a restart happens only when no governing
  configuration has a live quorum. `TestPlanConverges` checks that, once
  faults stop, a fair reconciler settles with the target number of live
  voters. Canaries, each of which must be caught:
  - abandoning a dead member's promotion;
  - finalizing a promotion before it is effective;
  - starting a second change while one is uncertain.

  The search found one real bug while it was being written: a learner
  removal proposed without an intent (see `docs/design.md`, section 5.2).
- **Deployment robustness** (`TestMembershipRobustness`). A modelled
  Kubernetes Deployment (`framework.Deployment` on `framework.FakePlatform`)
  runs pods that embed members through `membership.Runner`, with peer
  traffic through the fault proxy.
  - The model covers:
    - SIGTERM, then a kill after the grace period;
    - pod objects that disappear once their process exits;
    - container restarts in the same pod;
    - rollouts with `maxSurge 1`, `maxUnavailable 0` and a
      PodDisruptionBudget of 1, which wait for the readiness latch.
  - Store traffic is tagged with its epoch and checked per epoch.
  - Scenarios:
    - `rolling-replacement`
    - `crash-during-rollout`
    - `n-minus-one-terminated` (all pods but one, at once)
    - `lagging-record-cache` (30% of record reads stale)
    - `isolate-pod-during-rollout`
    - `majority-loss` (the generation must advance, and a survivor's
      watch must get `ErrReset`)
    - `record-deleted`
  - Every scenario except the last two must finish in its first
    generation.

## Kubernetes

- **`kube` unit tests** (`make kube-test`) run with client-go's fake
  clientset, plus a reactor that enforces resourceVersions as the API
  server does (the fake tracker ignores them).
  - **Platform.** The record's compare-and-swap: create, stale update,
    deleted record, a ConfigMap made by hand. Pod reads, including
    terminal phases.
  - **`TestMembersOnFakeAPI`.** Real `kube.Member`s, over mutual TLS:
    - they form a cluster through the ConfigMap and serve the store;
    - they survive a rolling replacement of every original pod: surge
      one, wait until it is ready, stop an old one gracefully;
    - the epoch, the data and the record are checked afterwards.
  - **Peer TLS.**
    - Renewed certificates are picked up.
    - A half-written update keeps the last good pair.
    - A foreign CA is refused, as is another name.
  - **`TestManifests`** checks the shipped manifests against the settings
    that keep rollouts safe, and against the code's defaults:
    - surge and unavailability, the PDB and the readiness probe path;
    - the grace period against `LeaveTimeout`, and the downward-API
      environment;
    - RBAC on the record and pods, the network policy on the peer port,
      and the certificate's name and usages.
  - The e2e test is compiled (`go vet -tags e2e`).
- **Kind end-to-end** (`make kube-e2e`, workflow `kind`). On a kind
  cluster with three workers it deploys the shipped manifests:
  - the test image (`kube/e2e/app`): a controller-runtime manager with a
    `kube.Member` and an HTTP API for store operations;
  - a generated peer certificate, and a NodePort Service for the test
    API.

  Each scenario runs Porcupine-checked traffic, through the Service, over
  every ready pod. It waits until the Deployment and the record have
  settled, then checks the history per epoch:
  - **rollout restart** (template change);
  - **pod deletion** (a voter, graceful);
  - **node drain** (cordon, then evict through the PDB, which lets one
    pod go at a time);
  - **force-deleted voter** (the pod object goes at once);
  - **majority loss**: two of three voters' processes exit at once with no
    graceful leave, through the test app's `/crash` endpoint reached
    over the API server's pod proxy. A force deletion is not enough: the
    kubelet still sends SIGTERM, and a fast cluster hands the votes over
    within the short grace.

  Each scenario's traffic uses its own key prefix, because the store
  outlives the scenario. Majority loss must start a new generation; no
  other scenario may. On failure, pod logs,
  events and the record go to the uploaded artifacts.

  The kind test cannot run in the development container: nested
  containers there cannot set `oom_score_adj`, so kind's pods never start.
  It runs in GitHub Actions.

## Robustness suite (Porcupine)

`tests/robustness` runs real servers (WAL, TCP, HTTP API) in the test
process.

- **Disks.** Each disk is a `vfs.MemFS` with power-loss semantics.
- **Peer traffic.** All peer traffic goes through a fault proxy
  (`tests/framework/proxy.go`). The proxy reads the transport handshake to
  learn the sender, so faults apply per directed link.
- **Power-loss crash.**
  1. Isolate the replica.
  2. Take a crash clone of its disk, which keeps only what was synced, with
     torn unsynced writes.
  3. Stop the replica.
  4. Restart it on the clone.

Scenarios:

- `no-faults`
- `crash-restart`
- `crash-two-of-five`
- `whole-cluster-power-loss`
- `isolate-member`
- `split-five`
- `slow-flaky-network`
- `compaction-with-crashes` (a snapshot every 10 slots)
- `replace-members` (continuous learner → voter → remove → decommission)
- `replace-member-with-crashes`

Each scenario does the following:

1. Clients issue random `put`, `get`, `delete` and `cas` requests on a small
   key space, with unique written values and session retries.
2. The history is checked with Porcupine against a key-partitioned model that
   also checks the previous values reported by writes.
3. All replicas must converge to byte-identical state machine snapshots.

`TestStoreRobustness` runs embedded members serving the `store` package,
with static membership. Members are memory-only unless a scenario is marked
durable. Traffic goes through the same `framework.Driver` interface as the
HTTP client: `get`, `put`, `delete`, `cas`, `create` (`IfAbsent`) and
`casv` (`IfVersion`). The history is checked against `framework.StoreModel`,
which also checks versions:

- a write's version exceeds every earlier one;
- a read reports the version of the write it sees;
- after a write with an unknown outcome, the version is unknown until an
  operation reports it.

A background writer keeps TTL keys expiring outside the checked keys, so
time entries interleave with the traffic. Every TTL key must expire once
the faults stop.

Store scenarios:

- `no-faults`
- `isolate-member`
- `split-five`
- `slow-flaky-network`
- `lose-one-member` (memory-only: a crashed member is gone for good)
- `durable-crash-restart`
- `durable-compaction-with-crashes`
- `compaction-with-partitions`

`TestCanaryStaleReads` shows the checker has teeth. Serializable (local)
reads under partitions must be reported as non-linearizable.
`TestStoreCanaryStaleReads` does the same for `store.Stale()` reads.

Environment variables:

- `QUEPAXA_ROBUSTNESS_DURATION`: length of the fault phase (default 5s; 2s
  with `-short`).
- `QUEPAXA_SEED`: replay a run.
- `QUEPAXA_ARTIFACTS`: where reports are kept. A failing run writes
  `linearizability.html` (a visualization) and `history.json` there.

## Multi-process chaos

`tests/e2e` builds `quepaxa-kv` with `-tags failpoints` and runs replicas as
OS processes behind the same proxy.

Scenarios:

- SIGKILL;
- SIGSTOP/SIGCONT;
- process exits at failpoints on the write path, under heavy compaction:
  - `beforePersist`, `afterPersist`, `afterApply`;
  - `walstoreBeforeSync`, `walstoreAfterSync`;
  - `walstoreBeforeCheckpoint`, `walstoreBeforeRename`;
- partitions combined with kills, on five members.

Failpoints are compiled in only with the `failpoints` build tag, and are
no-ops otherwise. They are armed over HTTP
(`PUT /debug/failpoints/{name}` with a spec such as `10%exit`, `3*panic` or
`sleep(50)`), or through `QUEPAXA_FAILPOINTS=name=spec;...`.

## TLA+

`tla/` holds two specs:

- **`QuePaxa.tla`** covers a single slot with crash recovery, incarnations,
  the fast-path fence and reply matching.
- **`Reconfig.tla`** abstracts consensus to choose-once slots. It checks:
  - the α-window;
  - durable watermarks, copying and snapshot install;
  - disk loss: at most f per configuration (disk-backed), or the repair
    budget of memory-only mode (`BUDGET = "window"`);
  - the decommission gate.

Each model is `tla/models/<Spec>_<name>.cfg`. `make tla` (`tla/run.sh`)
downloads a pinned, checksum-verified TLC release and checks every model.

- **Main models must pass.**
- **Canary models** start with `\* expect: <Invariant>`. Each one turns on a
  deliberately broken variant, and TLC must report that exact invariant
  violated.
- **Large models** are marked `\* nightly`. `make tla TLAFLAGS=--quick`
  skips them; that is what runs on every push.

| Model | Checks | Result |
|---|---|---|
| `QuePaxa_main_round1` | 2 proposers, round 1, priorities {1,2} plus H | passes (64k states) |
| `QuePaxa_main_rounds` | 2 proposers, two full rounds | passes (221k states) |
| `QuePaxa_main_restart` | leader restarts once with the fence | passes (708k states) |
| `QuePaxa_nightly_restart` | as above, with priorities {1,2} plus H | passes (3.6M states, nightly) |
| `QuePaxa_canary_amnesia` | a restarted recorder forgets its state | Agreement violated |
| `QuePaxa_canary_secondH` | a restarted leader ignores the fence | Agreement violated |
| `QuePaxa_canary_noStepEcho` | replies to an earlier step count toward the quorum | Agreement violated (round 2) |
| `Reconfig_alpha1`, `Reconfig_alpha2` | 4 replicas, 4 slots, add or replace a member | pass (~170k states each) |
| `Reconfig_canary_noAlphaWait` | deciding slot k before knowing slots through k−α | SlotAgreement violated |
| `Reconfig_canary_earlyDecommission` | decommissioning without the gate | Recoverability violated |
| `Reconfig_canary_installTruncates` | snapshot install discards log entries above the snapshot | Recoverability violated |
| `Reconfig_ephemeral` | memory-only: every failure permanent, the repair-window budget, remove-first replacement | passes (1.26M states) |
| `Reconfig_canary_draftBudget` | the repair window closes once no lost replica is in the newest configuration | Recoverability violated |
| `Generation_main` | the membership record and restart rule against the real configuration: three voters, a joiner, two deaths, late and repeated proposals | passes (383k states) |
| `Generation_canary_abandonIntent` | a dead member's promotion is dropped | RecordCoversReal violated |
| `Generation_canary_finalizeEarly` | a promotion is finalized before it is effective | SafeRestart violated |
| `Generation_canary_twoUncertain` | a second change starts while one is uncertain | SafeRestart violated |

The abstractions are explained in each spec's header comment. Each one is
sound for the properties checked. What is **not** model-checked:

- proposer restarts other than the leader's;
- restarts beyond round 1;
- three or more proposers;
- reconfiguration beyond 4 slots.

The simulator and the robustness suites cover these.

### Trace validation

`make tla-trace` checks that the Go code behaves as the spec says:

1. **Export.** The simulator exports traces (`internal/sim/tlatrace.go`, test
   `TestExportTLATrace`). Each trace covers the six busiest slots of one
   seed: recorder transitions, Records sent, fast-path decisions, decisions
   and restarts.
2. **Normalise.** Priorities and proposal IDs become dense ranks, which
   keeps the order `Proposal.Compare` uses.
3. **Check.** `tla/trace.sh` runs TLC on `tla/TraceValidation.tla` for each
   trace. That module instantiates `QuePaxa.tla` and checks:
   - every recorder transition is the spec's `RecordStep`;
   - recorder state for a slot changes only through Record steps within an
     incarnation;
   - H is used only at step 4, with one H proposal per slot;
   - the fast path decides only H proposals;
   - agreement and validity per slot;
   - incarnations only grow.

A trace that fails is copied, with the TLC log, to `tla/_artifacts/`.
Altered traces (a lost maximum, a second H proposal, a conflicting decision)
are each rejected, so the check is not vacuous.

## CI

| Workflow | What it runs |
|---|---|
| `ci` | build, vet, lint, `make test` (race detector), canaries, the membership model, a 300-seed simulator sweep, fuzz smoke; a `kube` job: lint and `make kube-test` |
| `kind` | the Kubernetes end-to-end test on a kind cluster, uploading logs on failure |
| `robustness` | in-process robustness and multi-process e2e, uploading reports on failure |
| `nightly` | 20,000-seed simulator sweep, 5-minute fuzzing per target, long robustness and e2e runs |
| `bench` | on pull requests: protocol, codec and WAL micro-benchmarks of head vs. base, compared with benchstat in the job summary |
