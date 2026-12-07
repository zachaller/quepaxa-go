# QuePaxa for Go: design

This document describes the protocol as implemented, the parts that go
beyond the paper, and why each of them is safe. The per-slot consensus
algorithm follows *QuePaxa: Escaping the Tyranny of Timeouts in Consensus*
(SOSP 2023), Algorithms 3 and 4. Everything about crash recovery, durability,
multi-slot logs, catch-up, compaction, membership and identity is original
to this implementation, because the paper and its reference implementation
assume crash-stop processes with in-memory state and a static membership.

## 1. Model

- Crash-recovery processes with durable storage. A process may lose
  everything it did not fsync. Disks may tear the tail of a write.
- Asynchronous network: messages can be lost, duplicated, reordered and
  delayed arbitrarily. Safety never depends on timing.
- Liveness needs a majority of each configuration's voters to be up and
  connected, and needs the adversary not to see message contents. The
  paper's randomized rounds assume a content-oblivious scheduler, so use TLS
  between replicas in production.
- No Byzantine faults. Replica IDs are never reused.

## 2. Per-slot consensus

### Recorder (Interval Summary Register)

Every replica keeps, per slot, `RecorderState{Step, First, Agg, Prev}`.

`record(s, v)` (recorder.go) does the following:

- `s == Step`: `Agg = max(Agg, v)`.
- `s > Step`: `Prev = (s == Step+1 ? Agg : nil)`, `Step = s`, `First = Agg = v`.
- `s < Step`: ignored.

It always replies `(Step, First, Prev)`. This is the paper's interval summary
register, which summarises the proposals of step `s` (first and maximum) and
the maximum of step `s-1`.

### Proposer

Steps are numbered `step = 4·round + phase`, starting at 4 (round 1,
phase 0). In each step the proposer sends `Record` to every voter of the
slot's configuration and waits for a majority of matching replies.

- **Priority.** Phase 0 picks a fresh random 64-bit priority. The one
  exception is the slot's leader at step 4, which uses the top priority `H`.
- **Catch-up.** A reply with a higher step makes the proposer jump to that
  step and adopt its `First`.
- **Phase 0.** If every reply's `First` carries priority `H` and the *same
  proposal ID*, the proposer decides. This is the fast path: one round trip.
  Otherwise `p = max(First)`.
- **Phase 1.** No-op.
- **Phase 2.** If `p` equals `max(Prev)`, the proposer decides.
- **Phase 3.** `p = max(Prev)`, then the next round starts.

Proposals are totally ordered by `(priority, replica, incarnation, seq)`. From
round 2 on, each round decides with probability above ½ whatever the
scheduling, so termination never depends on timeouts.

## 3. Crash recovery and durability

| Hazard | Rule | Where |
|---|---|---|
| A recorder forgets what it told a proposer | Recorder state is fsynced before the `RecordReply` leaves, including the reply to itself (stepped back in at `Advance`) | `Ready.MessagesAfterSync` |
| A restarted proposer reuses proposal IDs | Every boot persists a new *incarnation* before anything carrying it is sent; IDs are `(replica, incarnation, seq)` | `NewRawNode`, `incDurable` |
| Replies from an old step or incarnation are miscounted | Replies are matched on `(ReqStep, ReqID, ReqIncarnation)` and counted once per voter. Matching is not on a retransmit counter, which livelocks when RTT exceeds the retransmit interval | `proposer.onReply` |
| Two different `H` proposals in one slot | See §3.1 | `fastPathAllowed` |
| A torn write damages the log | WAL frames are CRC-chained, and torn tails are repaired. Unexplained damage is a hard error, never silently skipped | `wal` |

### 3.1 The fast-path fence

The fast path is safe only if step 4 of a slot never sees two *different*
proposals with priority `H`. A leader that crashes after sending an `H`
Record and restarts with a new incarnation could propose again in the same
slot. Three rules prevent this:

1. `H` is used only at step 4, and only by the slot's leader under the
   slot's configuration (`config(k)` is unique, §5).
2. **The fence.** `HardState.Fence` is durable, and `H` is used only for slots
   `> bootFence`, the fence read at boot. Before the first `H` Record for a
   slot above the durable fence leaves, the fence is raised in chunks
   (`FenceChunk`, default 128) and fsynced. An `H` Record above the durable
   fence is held in `MessagesAfterSync`. So a restarted replica never uses `H`
   in any slot an earlier incarnation could have used it in. The cost is at
   most `FenceChunk` slots without the fast path after each restart.
3. **Within an incarnation**, `H` is used at most once per slot: only for slots
   above `lastHSlot`. A proposer can be abandoned and the slot re-proposed,
   for example after a `Compacted` reply, and that re-proposal must not use
   `H` again.

The fast-path check also requires one identical *proposal ID* across the
quorum, not just priority `H`. This is defence in depth, not a separate
safety rule. While the fence holds, a slot never has two `H` proposals (the
TLA+ invariant `UniqueH`), so the same-ID check is implied. TLC confirms that
removing it alone does not break agreement. It matters only if the fence
fails, and that bug (canary `secondH`) breaks agreement by itself.

### 3.2 The `Ready` contract

| Outgoing | Must be durable first |
|---|---|
| `RecordReply`, including to self | that slot's recorder state |
| `Record` with `H` above the durable fence | the raised fence |
| anything carrying a new incarnation | the incarnation |
| `Record` without `H`, `Decide`, `Fetch`, `Forward`, heartbeats | nothing |
| deleting recorder state of a decided slot | the decision and its payload |
| deleting anything at or below the floor | the snapshot covering it |

Write order within a Ready is: snapshot, then HardState, then recorder
states, then decisions. A crash can keep any prefix of these writes, and
every prefix is safe:

- the snapshot is durable before a floor that covers it;
- the fence is durable before any recorder state carrying `H` for slots
  under it.

At boot the floor is reset to the snapshot index, which repairs a crash
between the snapshot and the HardState.

## 4. The multi-slot log

- **Independent instances.** Each slot is an independent consensus instance.
  A slot's value is a list of batches, and the log is applied in slot order.
- **Pipelining.** Each replica keeps at most `Window` slots in flight beyond
  its decided prefix, where `Window ≤ α`.
- **Batching.** The runtime drains concurrent proposals into one batch per
  loop iteration. A proposer packs idle batches up to `MaxProposalBytes`.
- **Hedging.** Each slot has an order: its configuration's `HedgeOrder`,
  rotated per epoch under the round-robin and adaptive policies. The replica
  at *effective* position `j` acts after `j·HedgeTicks` ticks; effective
  positions skip suspected peers. Suspicion affects only performance, never
  safety. Non-leaders forward their batches to the effective leader and
  propose themselves when their turn comes.
- **Gap filling.** An open but undecided slot (seen in a Record) is finished
  by whoever's turn it is. Such a replica proposes its own idle work, or else
  the value it saw in its recorder's `Agg`, so it helps rather than competes.
  A proposer never sends a no-op while it holds a real batch.
- **Exactly-once batches.** A batch carries `(origin, incarnation, seq)`. The
  dedup state is a pure function of the decided prefix, kept in snapshots as
  a per-origin floor plus the set of applied sequence numbers above it.
  Duplicates are dropped deterministically on every replica. A batch from an
  older incarnation of its origin is never applied after a newer one. Client
  exactly-once across retries is a separate, higher layer: KV sessions (§8).
- **Pending configuration changes.** While a decided change is not yet
  effective, replicas drive the log to its effective slot with hedged no-op
  slots. Without client traffic, a removed member would otherwise never
  become safe to decommission.

## 5. Configurations and membership

- **α-window.** A change decided at slot `i` governs slots `≥ i+α`. A
  replica proposes in slot `k` only when it knows the decided prefix through
  `k−α`, so `config(k)`, its voters, quorum and leader are unique and agreed
  on by every replica. This is checked by the simulator's
  `CONFIG AGREEMENT` invariant and by TLA+ `Reconfig.tla`.
- **Change types.**
  - `AddLearner` adds a non-voting member that receives decisions.
  - `Promote` makes a learner a voter.
  - `Remove` removes a member.
  - `BindUUID` binds a member's storage UUID.
  - `SetHedgeOrder` changes the hedging order (tuner).

  Invalid changes are rejected deterministically. Examples:
  - an unknown ID;
  - a reused ID, or any ID not above every ID ever used (see below);
  - removing the last voter;
  - a stale tuning epoch.

  A rejected change has no effect, and the origin receives the error.
- **Promotion gate.** Before it proposes `Promote`, the server checks
  `RawNode.LearnerReady`. The learner must have been heard from recently and
  must report a durable watermark within `PromoteMaxLag` slots of the
  server's commit index. This is an admission check, not a safety rule:
  promoting a learner that is far behind is safe, but the learner adds no
  fault tolerance until it catches up, and while it lags one more failure
  can cost the quorum. `--force` skips it.
- **Decommission gate.** A removed replica must keep serving fetches and
  snapshots until `SafeToDecommission` reports true. That happens once a
  majority of `config(e)`, where `e` is the effective slot of the removal,
  reports a durable watermark `≥ e−1`. Without this gate, one disk loss in
  the new configuration right after the change could lose acknowledged
  writes that only the removed member and a minority held durably. The
  canary `EarlyDecommission` demonstrates this in TLA+.
- **Identity.** Each data directory has a random storage UUID. A member
  binds it through the log (`BindUUID`), and every message carries the
  sender's UUID. A replica refuses messages whose UUID differs from the
  bound one and tells the sender, which halts with `ErrIdentityReplaced`.
  This happens, for example, when a replica restarted on a wiped disk: it has
  lost recorder state it promised to keep, so it must rejoin as a new member
  with a new ID.
- **Lagging non-members.** A replica answers messages from a lagging
  non-member with a heartbeat. A member removed while it was behind gets no
  regular heartbeats, so without this it would never learn it lags.
- **Removed members still hear heartbeats.** Members keep heartbeating a
  removed member until its decommission gate holds on their side, and for a
  few suspect timeouts after that, and they answer every message from a
  removed member with a heartbeat (rate-limited). A leaver on an idle
  cluster otherwise never learns the watermarks it waits for, because
  nothing else is sent to a non-member; and in ephemeral mode a peer it
  stops hearing from no longer counts towards its gate. The answers stop
  when the leaver stops.
- **ID high-water mark.** A configuration records `MaxID`, the highest ID
  that has ever been a member, instead of a list of removed IDs. `AddLearner`
  requires an ID above it, and a member is "removed" exactly when its ID is
  at most `MaxID` and it is not in the configuration. The state stays the
  same size however many members come and go. This is the version 2
  encoding; version 2 still decodes version 1 (the highest listed ID becomes
  `MaxID`). Mixed-version clusters are not supported.
- **Batches from non-members.** A batch is applied only if its origin is a
  member of the newest decided configuration when its slot is applied.
  Every replica applies the same decided prefix, so every replica drops the
  same batches. When a member is removed, its deduplication state is
  dropped, which keeps that state bounded by the membership. A removed
  replica's `Propose` fails with `ErrRemoved`, and the `node` runtime fails
  its waiting proposals with `ErrRemoved`: they were not applied and never
  will be. If the replica learns of its own removal from a snapshot, which
  no longer says whether an earlier proposal was applied first, they fail
  with `ErrOutcomeUnknown` instead.
- **Settled.** `RawNode.ConfSettled` (and `Status.Settled`) reports that
  the cluster has absorbed its newest configuration:
  - that configuration already governs the next slot;
  - none of its voters is suspected;
  - a majority of them durably hold every slot before it took effect.

  `Status.Effective` is the configuration governing the next slot.

### 5.1 Memory-only members

`Config.Ephemeral` is for deployments with no disks, such as a Kubernetes
Deployment. A crash then destroys a replica for good. The rules:

- **Every process start is a new member** with a new ID and storage UUID.
  Reusing an ID after a restart is the recorder-amnesia bug (the simulator
  canary `ephemeral-same-id-restart`).
- **The decommission gate does not count suspected peers.** A peer that may
  have died may have lost its copy along with its memory.
- **Repair budget.** The cluster survives `f = (n−1)/2` permanent losses
  per *repair window*. The window closes only when the cluster is settled
  again: `ConfSettled` holds, the configuration is back to full size, and
  all its voters are alive. A second loss inside the window can lose
  acknowledged writes or the whole store. Graceful replacements (add a
  learner, promote it, remove the leaver after its gate) spend no budget.
  The weaker rule "the window closes once no dead member is left in the
  configuration" is not enough: TLA+ refutes it
  (`Reconfig_canary_draftBudget`) and so does the simulator
  (`ephemeral-draft-budget`).
- **Replacement order.** Remove a dead voter first, then add its
  replacement. Adding first passes through an even-sized configuration in
  which the newcomer is in every quorum. For a graceful leaver, add first.
- **One change at a time, and never abandon one.** A proposed change can be
  decided arbitrarily late. A supervisor keeps it as pending until it is
  seen applied, and re-proposes only that change, so two different changes
  can never both apply.

### 5.2 Running as a Deployment: the `membership` package

`membership.Runner` runs memory-only members as short-lived processes, such
as the pods of a Kubernetes Deployment, with no operator steps. It is
platform-neutral: a `Platform` provides a record store with
compare-and-swap and uncached pod reads. The `kube` module implements it
with client-go.

**The cluster record.**

```
Record{Generation, ClusterID, NextID, Target, Formed,
       Voters []Reg, Uncertain *{Reg, Phase: promoting|removing},
       Learners, Joiners []Reg (ascending ID), Leaving []ID}
Reg{ID, UUID, PodName, PodUID, Addr}
```

- **Registration.** A process registers with one compare-and-swap: it
  takes `NextID` and appends itself to `Joiners`. Only the first joiner is
  added, because with `MaxID` a later ID added first would lock an earlier
  one out.
- **Intent discipline.**
  - Every Promote, and every Remove (of a voter *or a learner*), is
    proposed only while `Uncertain` names it.
  - `Uncertain` is cleared only once a member sees the change applied and
    effective.
  - A promotion may only turn into the removal of the same member.
  - So the real voter set is always `Voters` or `Voters ∪ {Uncertain}`.
    The model checker found why learner removals need an intent: a
    reconciler acting on a stale record could otherwise remove a learner
    that has since been promoted.
  - AddLearner needs no intent: IDs are never reused, so a late duplicate
    is rejected.
- **Formed.** Writes are refused (`ErrNotFormed`) until the voters first
  reach the target. Otherwise one loss in the bootstrap window would
  discard acknowledged writes.
- **The record is authoritative.** A member halts and registers again
  (after it has fully stopped) if any of these holds:
  - the record is missing;
  - the record shows another epoch;
  - the record no longer lists the member;
  - the member learns it was removed.

**The planner** (`membership.Plan`) is a pure function of the record, a
member's view and the facts (death certificates, ready learners). It
returns one action: update the record, propose one change, or wait.

1. **Catch up.** Bring the record up to date with changes seen applied
   and effective. A view that is behind the record waits.
2. **One change at a time.** Wait until the last change is effective.
3. **Uncertain change.** Re-propose it. A promotion of a dead member
   becomes its removal.
4. **Dead voter.** Remove it first, then add a replacement.
5. **Dead or orphan learners.** Remove them; drop dead joiners.
6. **Graceful leaver.**
   - Replace it first: promote a ready learner, then remove the leaver.
   - With no learner coming, shrink, as long as one voter that is not
     leaving remains.
7. **Voter count.**
   - Remove extra voters.
   - Promote ready learners up to the target.
   - Add the first joiner as a learner.

The member that acts is the leader, or any voter if no leader is known.
Several members acting at once is safe, because record updates are
compare-and-swap and proposals follow intents.

**Automatic restart.**

- **Death certificate.** A registration has one when an uncached pod read,
  made after the record read, shows any of these:
  - the pod is gone, or has another UID;
  - the pod is in a terminal phase;
  - the record holds a higher-ID registration for the same pod (its
    container restarted).
- **Rule.** A process may write a new generation (a new cluster ID, itself
  as the sole voter) only if both candidate voter sets (`Voters` and
  `Voters ∪ {Uncertain}`) have fewer certificate-free members than a
  quorum.
- **Assumption.** Pods are not force-deleted while their node is
  partitioned, the assumption StatefulSets also make.
- **Limit.** A hard-dead node gives no certificate until its pod objects
  are removed, so a restart waits for that.
- **Fencing.** The epoch (generation and cluster ID) is exposed. A new
  member's snapshot install resets every store watcher.

**Readiness latch.** A pod turns ready once its member is caught up (a
read barrier succeeds) and the cluster is settled:

- the record is formed with the target number of voters;
- nothing is uncertain and nobody is leaving;
- the view is settled and effective.

The latch stays set while the member runs. With `maxSurge: 1,
maxUnavailable: 0` and a PodDisruptionBudget of 1, rollouts and drains
then replace one pod at a time.

**Graceful leave.** On shutdown the process adds itself to `Leaving` and
keeps reconciling, because it may be the member that acts. It exits once
the record no longer lists it and its decommission gate holds, or when
`LeaveTimeout` passes; keep `LeaveTimeout` below the grace period. A
leaver whose grace runs out is simply a dead voter.

### 5.3 The `kube` adapter

The nested `kube` module implements `membership.Platform` with client-go,
and wraps the runner as a controller-runtime `Runnable`.
[`docs/kubernetes.md`](kubernetes.md) is the deployment guide.

- **The record**
  - It is one ConfigMap, under the key `record`. Compare-and-swap is an
    update that carries the resourceVersion that was read, so the API
    server refuses it if the object changed since.
  - Creation uses `Create`, which fails if the object exists.
  - A ConfigMap without a record (made by hand) counts as no record and
    is filled in place.
- **Pod reads** are direct `GET`s with no resourceVersion. The API server
  serves those from etcd with a quorum read, so a death certificate
  reflects every change made before the read. The adapter never reads
  pods from an informer cache. A cached *record* read is harmless,
  because changes go through compare-and-swap.
- **Runnable.** `Member.Start` runs the runner; `NeedLeaderElection` is
  false. On shutdown the manager cancels the context and the member
  leaves gracefully. So the manager's `GracefulShutdownTimeout` must
  exceed `LeaveTimeout`, and the pod's grace period must exceed both.
- **Peer TLS.**
  - The adapter reads `tls.crt`, `tls.key` and `ca.crt` from a mounted
    Secret, and verifies the fixed name `quepaxa-peer`.
  - It reloads the certificate and key when they change, checking at
    most every 10 s. A long-lived pod therefore keeps a valid certificate
    across cert-manager renewals, and keeps the last good pair if an
    update is half written.
  - The CA bundle is read once at start.

## 6. Catch-up, compaction and snapshots

- **Learning decisions.**
  - Decisions are broadcast (`Decide`).
  - Every message piggybacks the sender's durable-commit watermark.
  - A `Record` for an already-decided slot is answered with the decision.
- **Fetching.** A replica that lags behind a live peer's watermark for longer
  than a hysteresis interval sends `Fetch` to the most advanced peer. The
  answer is a run of decisions, or a snapshot when the range was compacted.
- **Compaction floor.** `Compact` records a snapshot of the applied state
  together with the configuration history and dedup state, and raises the
  durable `Floor`.
  - A `Record` at or below the floor gets `Compacted` and never creates
    recorder state, because state below the floor would be garbage that could
    later be mistaken for a promise.
  - Installing a snapshot deletes recorder state only at or below its index.
    State above it may be part of a quorum for a later slot.
- **Proposals settled by a snapshot.** A replica that catches up through a
  snapshot never sees the committed entries it covers. The runtime settles
  every pending proposal and read barrier that the dedup state shows as
  applied. A proposal then returns `ErrResultCompacted`, meaning applied but
  with its result unknown on this replica. A KV session retry returns the
  cached result.

## 7. Leader tuning

There are three hedging policies:

- **`Static`** always uses the configured order.
- **`RoundRobin`** rotates the order by one every epoch, where an epoch is
  `EpochLength` slots.
- **`Adaptive`** first explores for `2n+1` epochs with round-robin. After
  that, each replica measures epoch commit times, attributes them to the
  epoch's leader with an EWMA, and may propose a `SetHedgeOrder` for a
  future epoch, sorted by speed. The order is agreed through the log under
  the α rule. The first proposal decided for an epoch wins, and later ones
  are rejected as stale.

## 8. Runtime and KV service

- **`embed`** runs a member inside another program: storage (a `walstore`
  data directory, or memory with `Ephemeral`), the TCP transport and the
  `node` runtime, around the program's `StateMachine`. It offers
  `AddLearner`, `Promote` (with the promotion gate), `Remove`,
  `SafeToDecommission` and `View`. Peer addresses travel in member contexts;
  a removed member's address is kept until its gate has held for
  `AddressGrace`. The `server` package is built on it.
- **Peer handshake.** A TCP connection starts with the cluster ID, the
  sender, the recipient and the sender's advertised address. A peer that
  the address book does not list (a member removed while partitioned, whose
  address the others have since dropped) is answered at that address for as
  long as it keeps talking; a listed address is never replaced this way.
  `tcp.MutualTLS` builds a mutually authenticated TLS configuration that
  verifies a fixed server name, so members can share one certificate. An
  ephemeral `embed` member refuses to start without peer TLS unless
  `InsecurePeers` is set: the peer port accepts proposals, membership
  changes included, from anyone who can connect.

- **`node`** drives one `RawNode` from one goroutine:
  1. tick;
  2. step received messages (drained in bulk);
  3. batch proposals;
  4. handle `Ready` by the contract above;
  5. apply committed entries to the `StateMachine`;
  6. resolve futures.

  Read barriers are an `EntryBarrier` shared by all readers waiting at the
  same moment. A local read after the barrier is linearizable. Quorum
  `ReadIndex` is not used, because it is unsafe across membership changes
  unless it is iterated over configurations.
- **`walstore`** persists a Ready in contract order to the WAL. Snapshots are
  separate files, written to a temporary file, synced, renamed, and the
  directory synced, before the WAL references them. A checkpoint re-logs
  exactly the live state, and old segments are then garbage-collected.
- **`kv`** applies `put`, `delete`, `cas` and `get` with client sessions:
  - each session remembers the highest sequence number applied and its
    response, so a retry gets the cached response and an older sequence
    number is rejected;
  - sessions are evicted deterministically, least recently used by slot;
  - snapshots encode deterministically.
- **`server`, `client`, `cmd`.**
  - The server offers an HTTP/JSON API, Prometheus metrics, health checks,
    pprof and failpoints.
  - The client fails over between endpoints and pools exactly-once write
    sessions.
  - The command-line tools are the `quepaxa-kv` server, `quepaxactl` and
    `quepaxa-bench`.

## 8.1 The `store` package

`store` is a replicated key-value store for programs that embed a member,
durable or memory-only. Create a `store.Store`, give `StateMachine()` to
`embed`, and call `Run` with the started node.

- **Data.** Each key has a value, a version and an optional expiry. Every
  change bumps a store-wide revision by one, and a key's version is the
  revision of its last `Put`. The revision is part of the snapshot.
- **Writes.** `Put` and `Delete` take an optional condition: `IfAbsent`,
  `IfVersion` or `IfValue`. `Put` can also take a TTL. `Touch` replaces a
  key's TTL without changing its value or version. A failed condition
  reports the version it saw.
- **Reads.** `Get`, `List` and `ListAndWatch` are linearizable: a read
  barrier, then a local read. With `Stale()` they are local reads; a stale
  read still waits for this replica's first barrier, so it never shows a
  state older than when `Run` started.
- **Outcomes.** A write whose context ends first returns a `*PendingError`.
  Its `Wait` reports the real outcome later, because the write may still be
  applied and re-reading the key does not settle that. This uses
  `node.ProposeAsync`, whose futures outlive their waits.
  - `ErrNotApplied` is definite: the write never reached the node, or the
    member has been removed, so its batches are refused everywhere.
  - `ErrOutcomeUnknown` is kept for the member stopping, or learning the
    outcome only through a snapshot.

**Time.** Replicas never read a clock while applying. Expiry follows a *log
time* that moves only through `Advance{Seq, DeltaMs}` entries.

- An `Advance` applies only if `Seq` is still the current time sequence.
  Each applied `Advance` bumps the sequence, so at most one `Advance` per
  sequence applies, however many replicas propose one.
- A proposer measures `Delta` on its own monotonic clock, starting when it
  applied (or restored) the entry that set the current sequence. That entry
  was decided after every earlier entry, so the sum of applied deltas
  between two entries never exceeds the real time between them.
- A TTL is *armed* at the next applied `Advance`, after that `Advance`'s
  delta has been added: expiry = log time + TTL. The arming delta may cover
  time before the write, such as an idle hour, but it can never count
  against the key. Every later delta was measured from a moment after the
  write was applied.
- So a key never expires before its TTL has elapsed on the writer's clock,
  up to clock-rate skew. There is no upper bound: expiry waits for
  `Advance`s.
- The sequence also bumps when the first TTL appears while none is pending
  or armed. Proposers are idle while nothing can expire, and this gives
  every replica a fresh, common starting point.
- Every replica runs a proposer. The replica of rank *r* (its position
  among the members in ID order, voters first) proposes once the elapsed
  time reaches `TickInterval × (r+1)`. So time keeps moving while any
  replica can reach a quorum.
- Due keys expire in (expiry, key) order, at most `MaxExpirePerTick` per
  `Advance`.

**Watch.** `Apply` appends every change to a bounded ring of events and
never blocks. `ListAndWatch` lists keys and opens a watcher atomically. A
watcher gets `ErrReset`, and must list again, when:

- it falls further behind than the ring holds;
- the replica installs a snapshot.

PR 4 adds one more reset: a generation change.

**Size.** A new member copies the whole state in one snapshot frame, and
memory holds about two copies while a snapshot is taken. Keep the store to
tens of megabytes.

## 9. Known limitations

- Memory-only mode loses everything if a majority of the voters is lost
  within one repair window; see section 5.1. With `membership`, the store
  then restarts empty under a new generation (section 5.2).
- With `membership`, a hard-dead node gives no death certificate until its
  pod objects are removed. If it held a majority of the voters, the store
  is unavailable until then (`docs/kubernetes.md`, "Failures").

- Values travel by value. Replies elide values equal to the request's, but
  there is no value-by-reference scheme for large batches.
- Persisting is synchronous per Ready (one fsync per loop iteration).
  Asynchronous, pipelined storage writes would raise throughput on slow
  disks.
- The client API is HTTP/JSON. There is no gRPC (no `protoc` in the build
  environment).
- `fsync` failure handling follows the fsyncgate conclusion: the WAL becomes
  permanently unusable and the replica stops. Some kernels mark pages clean
  after a failed fsync, and no WAL can detect that.
