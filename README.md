# quepaxa-go

A Go implementation of **QuePaxa** (Tennage et al., SOSP 2023), plus a
replicated key-value server built on it and a test framework modelled on
etcd's.

QuePaxa is asynchronous, randomized consensus with a one-round-trip leader
fast path. Where Raft or Multi-Paxos wait for a failure-detector timeout
and then run a view change, QuePaxa uses *hedging*. Each other replica starts
proposing after a delay set by its place in the slot's hedging order. Timing
never affects safety, and a slow or failed leader costs at most one hedging
delay.

The paper and its reference implementation assume crash-stop replicas,
in-memory state and a fixed membership. This library adds what a production
system needs:

- crash recovery (incarnations and a durable fast-path fence);
- a pipelined, batched multi-slot log with hedge deduplication;
- catch-up and snapshots with a compaction floor;
- membership changes through a Lamport α-window, with a decommission gate;
- storage-identity binding;
- agreed leader tuning;
- an optional memory-only mode for deployments without disks, where every
  restart joins as a new member (`Config.Ephemeral`);
- a shared, linearizable store for the replicas of a Kubernetes controller,
  run as a plain Deployment with no volumes or operator steps
  ([`docs/kubernetes.md`](docs/kubernetes.md)).

[`docs/design.md`](docs/design.md) argues the safety of each extension.

## Layout

| Package | What it is |
|---|---|
| `quepaxa` (root) | Sans-I/O core. `RawNode` follows the shape of etcd's `raft.RawNode`: `Tick`, `Step`, `Propose`, `ProposeConfChange`, `Ready`, `Advance`. Standard library only. |
| `qpb` | Messages and entries, with a hand-written binary codec (fuzzed). |
| `vfs`, `wal`, `walstore` | Filesystem abstraction with a power-loss model; a CRC-chained, segmented WAL; durable storage for the core. |
| `transport/tcp`, `transport/memnet` | TCP transport (mutual TLS helper, cluster/sender handshake) and an in-process network. |
| `node` | Runtime: Ready loop, `StateMachine` interface, propose and read-barrier futures, snapshots. |
| `kv` | Replicated KV state machine with client sessions (exactly-once). |
| `store` | Replicated KV for embedded members: versions, compare-and-swap, TTLs on log time, watches, pending handles for timed-out writes. Runs on durable or memory-only members. |
| `membership` | Memory-only members as short-lived processes (Deployment pods): a compare-and-swap cluster record, a pure planner, automatic restart under a new generation, readiness latch, graceful leave. Platform-neutral. |
| `kube` (nested module) | Runs the memory-only store inside a Kubernetes controller deployed as a plain Deployment: client-go platform, controller-runtime `Runnable`, manifests, kind end-to-end test. See [`docs/kubernetes.md`](docs/kubernetes.md). |
| `embed` | A member embedded in your program: storage (durable or memory-only), transport, runtime and membership helpers around your `StateMachine`. |
| `server`, `client` | HTTP/JSON KV and admin API (built on `embed`), Prometheus metrics, failpoints; Go client with endpoint failover. |
| `cmd/quepaxa-kv`, `cmd/quepaxactl`, `cmd/quepaxa-bench` | Server binary, CLI and load generator. |
| `quepaxatest`, `internal/sim`, `tests/…`, `tla/` | The test framework (below). |

## Quick start

Start a three-replica cluster on one machine:

```sh
go build -o bin/ ./cmd/...

CLUSTER=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for i in 1 2 3; do
  bin/quepaxa-kv --id $i --cluster-id 1 --data-dir /tmp/qpx$i \
    --listen-peer 127.0.0.1:700$i --listen-client 127.0.0.1:800$i \
    --initial-cluster $CLUSTER &
done
```

Use it:

```sh
EP=--endpoints=http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003
bin/quepaxactl $EP put greeting hello
bin/quepaxactl $EP get greeting
bin/quepaxactl $EP cas greeting hello world      # use "-" as the old value for "absent"
bin/quepaxactl $EP status
bin/quepaxactl $EP members
bin/quepaxa-bench $EP --clients 64 --duration 10s --workload mixed
```

Replace replica 3 with a new replica 4:

```sh
bin/quepaxactl $EP member add-learner 4 127.0.0.1:7004
bin/quepaxa-kv --id 4 --cluster-id 1 --data-dir /tmp/qpx4 \
  --listen-peer 127.0.0.1:7004 --listen-client 127.0.0.1:8004 --join $CLUSTER &
bin/quepaxactl $EP member promote 4         # waits until 4 has caught up
bin/quepaxactl $EP member remove --wait 3   # returns once 3 is safe to decommission
```

`promote` refuses a learner that isn't running or is more than
`PromoteMaxLag` slots behind (1024 by default). The CLI keeps retrying until
the learner catches up; `--force` skips the check.

Wait for `remove --wait` before you shut down a removed replica. Until a
majority of the new configuration has durably passed the change, the removed
replica may hold the only durable copy of recent decisions.

For TLS, see `--peer-cert/--peer-key/--peer-ca` and
`--client-cert/--client-key/--client-ca`. Run `quepaxa-kv -h` for every flag.

## Using the library

Embed a member with `embed.Start` and your own `node.StateMachine`; it
wires storage, the transport and the runtime, and offers membership changes
(`AddLearner`, `Promote`, `Remove`, `SafeToDecommission`). Or use the runtime
in `node` directly, or drive `RawNode` yourself:

```go
for rn.HasReady() {
    rd := rn.Ready()
    send(rd.Messages)          // may leave before persisting
    persist(rd)                // fsync if rd.MustSync
    send(rd.MessagesAfterSync) // only after persist returned
    apply(rd.Committed)
    rn.Advance()
}
```

The package documentation states the full durability contract.

For a ready-made state machine, use `store`:

```go
st := store.New(store.Options{})
m, err := embed.Start(embed.Config{ /* ... */ StateMachine: st.StateMachine()})
go st.Run(ctx, m.Node())

r, err := st.Put(ctx, "lock/a", []byte("me"), store.When(store.IfAbsent()), store.WithTTL(10*time.Second))
kvs, w, err := st.ListAndWatch(ctx, "lock/")
```

## Testing

[`docs/testing.md`](docs/testing.md) describes each layer. In short:

```sh
make test         # unit tests, datadriven goldens, short simulation and robustness, -race
make canary       # every reintroduced fatal bug must be caught by the simulator
make membership-model  # exhaustive search of the membership planner, with canaries
make kube-test    # the kube module: fake API server, mutual TLS, manifest checks
make kube-e2e     # kind: rollout, pod deletion, node drain, majority loss (CI)
make sim SEEDS=1000
make robustness   # Porcupine linearizability, in-process cluster under faults
make e2e          # multi-process chaos: SIGKILL, SIGSTOP, partitions, failpoints
make tla          # TLC model checking of the protocol and reconfiguration specs
make tla-trace    # simulator traces of the Go code checked against the TLA+ spec
make fuzz-smoke
make bench
```

The layers:

- **Deterministic simulation.** A seeded, virtual-time simulator with
  crashes that lose unsynced writes, torn writes, partitions, membership
  churn and compaction. It checks invariants continuously: agreement,
  externalisation ≤ durable state, recoverability, fence discipline, and
  others.
- **Canaries.** Test-only knobs reintroduce known-fatal bugs, and CI asserts
  the simulator catches each one.
- **Linearizability under faults.** Real servers, WAL and TCP behind a fault
  proxy, power-loss crashes, member replacement; the history is checked with
  Porcupine.
- **Multi-process chaos.** The same checks against OS processes, with
  build-tagged failpoints.
- **TLA+.** A single-slot spec with crash recovery and the fence, and a
  reconfiguration spec, each with canary models TLC must refute. Trace
  validation checks simulator traces of the Go code against the spec's
  operators.
