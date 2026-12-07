# Running the store in a Kubernetes controller

The `kube` module gives the replicas of a controller a shared,
linearizable key-value store, held in memory by the replicas themselves.
The controller runs as a plain Deployment: no StatefulSet, no volumes and
no operator steps. Each pod embeds a QuePaxa member. The pods find each
other through a ConfigMap (the *cluster record*) and the Kubernetes API.

Use it for state that the controller can rebuild: caches, work claims,
rate limits, coordination state. It is not a database. If a majority of
the voting pods is lost at once, the store restarts **empty** (see
[Failures](#failures)).

## Contents

- [Quick start](#quick-start)
- [Required settings](#required-settings)
- [Using the store](#using-the-store)
- [Failures](#failures)
- [Observing](#observing)
- [Security](#security)
- [Sizing and tuning](#sizing-and-tuning)
- [How it is tested](#how-it-is-tested)

## Quick start

Add the module:

```sh
go get github.com/zachaller/quepaxa-go/kube@<commit> github.com/zachaller/quepaxa-go@<commit>
```

`kube` is a separate module, so that the root module does not depend on
client-go. Until releases are tagged, pin both modules to the same commit.

Add a `kube.Member` to the controller-runtime manager:

```go
mgr, err := ctrl.NewManager(cfg, ctrl.Options{
    HealthProbeBindAddress:  ":8081",
    GracefulShutdownTimeout: ptr(50 * time.Second), // above LeaveTimeout (45s)
})
m, err := kube.New(cfg, kube.Options{RecordName: "my-controller-kv"})
err = m.SetupWithManager(mgr) // runs in every replica; adds the "quepaxa" readiness check

// In a reconciler:
r, err := m.Store().Put(ctx, "claim/"+req.Name, []byte(podName),
    store.When(store.IfAbsent()), store.WithTTL(30*time.Second))
```

[`kube/example`](../kube/example/main.go) is a complete controller. Every
replica reconciles without leader election, and the store splits the
work: a replica claims each object, with a TTL, before handling it.

Then deploy with the manifests in [`kube/manifests`](../kube/manifests),
changing the image and names:

```sh
kubectl apply -k kube/manifests   # certificate.yaml needs cert-manager
```

`kube.Member` works without controller-runtime too: call `Start(ctx)` in a
goroutine, and serve `ReadyCheck` as the readiness probe.

## Required settings

Each of these keeps a routine operation from losing the store. The
shipped manifests set all of them, and a test checks them
(`kube/manifests_test.go`).

| Setting | Why |
|---|---|
| Deployment `maxSurge: 1`, `maxUnavailable: 0` | A rollout replaces one pod at a time, and only after a new pod is ready. |
| Readiness probe on `/readyz` (`Member.ReadyCheck`) | A pod turns ready only once the store has settled after the last change: the voters are complete, and nothing is in flight. Rollouts and drains wait for this. |
| PodDisruptionBudget `maxUnavailable: 1` | A node drain evicts one pod, then waits until the store has settled again. |
| `replicas` ≥ voters + 1 (4 for 3 voters) | A warm learner is ready to replace a voter, so a rollout never shrinks the voter set. |
| `terminationGracePeriodSeconds` (60) > manager `GracefulShutdownTimeout` (50s) > `LeaveTimeout` (45s) | A stopping pod hands its vote over before it exits. |
| `POD_NAMESPACE`, `POD_NAME`, `POD_UID` and `POD_IP` from the downward API | Pod identity. The UID tells a replacement pod from the one it replaced. |
| `RecordName` (`RECORD_NAME` in the manifests) | The ConfigMap holding the cluster record. It must be unique to each Deployment. |
| RBAC: `create` configmaps; `get` and `update` on the record; `get` pods | See `rbac.yaml`. |
| Peer TLS Secret mounted at `/etc/quepaxa/tls` | Mutual TLS between members (see [Security](#security)). |

Spread the pods over nodes (the manifest's topology spread constraint).
If several voters share a node, losing that node can take a majority with
it.

## Using the store

`m.Store()` returns a [`store.Store`](../store); `docs/design.md`, section
8.1, describes it fully.

- **Operations**
  - `Put`, `Delete` and `Touch` take conditions (`IfAbsent`, `IfVersion`,
    `IfValue`) and TTLs.
  - `Get` and `List` are linearizable by default. `store.Stale()` reads
    this pod's copy instead.
  - `ListAndWatch` returns a snapshot and a watcher in one call.
- **Before the store is ready**
  - Calls fail with `store.ErrNotRunning` until this pod's member runs.
  - Writes fail with `membership.ErrNotFormed` (wrapped in
    `store.ErrNotApplied`) until the cluster first reaches its voter
    count. Requeue and try again.
- **Timeouts**
  - A write whose context ends first returns a `*store.PendingError`:
    its outcome is not known yet. `Wait` reports it.
  - `store.ErrNotApplied` means the write certainly did not happen.
  - `store.ErrOutcomeUnknown` means it may or may not have happened.
- **TTLs** run on time agreed through the log. A key never expires
  before its TTL has passed (up to clock-rate skew), but it may expire
  later, for example while the store has no quorum.
- **Watches** can fail with `store.ErrReset`: list again and continue.
  This happens when the watcher falls behind, when this pod's member
  installs a snapshot, and when the store restarts.
- **Restarts.** `m.Epoch()` returns the generation and cluster ID. A new
  generation means that the store restarted empty. Rebuild any state that
  matters from the API server.

## Failures

The store tolerates the loss of one voter (3 voters) or two (5 voters)
**per repair window**. The window closes once the store has settled again,
usually seconds after a replacement pod is ready.

| Event | Effect |
|---|---|
| Rolling update, node drain, scale up or down | No data loss and no unavailability: pods are replaced one at a time, and the leaving pod hands over its vote first. |
| One pod crashes, is OOM-killed, or its node dies (and its pod object is removed) | The dead voter is removed, a learner is promoted, and the Deployment's replacement pod joins as a learner. The store stays available. |
| A container restarts in place | Same as a crash: the restarted process joins as a new member. |
| A second voter is lost within the repair window | The store may lose recent writes, or restart, depending on timing. |
| A majority of voters is lost | The store restarts empty under a new generation, as soon as the loss is certain (below). Watches reset. |
| The record ConfigMap is deleted | All members stop and the store restarts empty under a new generation. |
| The API server is unavailable | Members keep serving reads and writes. Membership changes, joins and replacements wait. |

**When is a loss certain?** A pod gives a *death certificate* when an
uncached read finds any of these:
- its pod object is gone, or has another UID;
- the pod is in phase Failed or Succeeded;
- a newer registration exists for the same pod (its container restarted).

The store restarts only when no quorum of either possible voter set is
free of certificates.

**Do not force-delete the pods of a partitioned node** unless the node is
really dead. A force deletion produces a certificate for a pod that may
still be running. If it was one of a majority, the store can then restart
while the old members still serve (split brain until they notice). This
is the same assumption StatefulSets make.

**A hard-dead node** gives no certificate until its pod objects are
removed. If it held a majority of the voters, the store stays unavailable
until then. That happens when:
- the node object is deleted;
- you taint the node `node.kubernetes.io/out-of-service` after confirming
  that it is down;
- you force-delete its pods after confirming that it is down.

## Observing

- **The record**
  - `kubectl get configmap my-controller-kv -o jsonpath='{.data.record}' | jq`
    shows the generation, the voters, learners and joiners (with their pods
    and IDs), any change in flight (`Uncertain`), and the pods leaving.
- **Logs**
  - `registered`: the process joined, with its ID and the generation.
  - `ready`: the pod passed the readiness latch.
  - `reconcile`: each membership step, with its reason.
  - `left`: the pod handed over its vote on shutdown.
  - `started a new generation`: the store restarted after a majority
    loss.
- **Code:** `Member.Epoch()` and `Member.Ready()`.

## Security

- **Peer TLS.** Any process that reaches the peer port and passes its
  handshake can propose writes and membership changes. So mutual TLS is
  required:
  - every pod mounts the same certificate, issued for the name
    `quepaxa-peer`, and verifies peers against the CA in `ca.crt`;
  - `certificate.yaml` issues one with cert-manager, but any tool works;
  - renewals of `tls.crt` and `tls.key` are picked up without a restart;
  - to rotate the CA, publish a bundle holding both CAs, roll the
    Deployment, then switch the issuer.
- **`InsecurePeers`** turns TLS off. Use it only in development.
- **NetworkPolicy.** `networkpolicy.yaml` admits only the Deployment's own
  pods to the peer port. It denies all other ingress to those pods except
  probes, so add rules for your webhook and metrics ports.
- **RBAC.** Members read and write only their record and read pods. Note
  that `create` on configmaps cannot be limited by name.

## Sizing and tuning

- **Voters.** 3 (default) or 5, set with `Options.Voters`. Five voters
  tolerate two losses per repair window, but every write waits for three
  pods.
- **Data size.** Keep it to tens of megabytes:
  - a new member receives the whole store in one snapshot;
  - each pod holds about two copies in memory during a snapshot.
- **Intervals.**
  - `Options.Interval` (1s): how often the record is reconciled.
  - `Options.LeaveTimeout` (45s): how long a stopping pod waits to hand
    over its vote.
  - Replacing a dead voter takes a few intervals once its certificate
    exists.
- **Every replica is a member.** Pods beyond the voters are learners:
  they serve linearizable reads (through a barrier) and watches.

## How it is tested

- **The membership rules.** An exhaustive model check, a TLA+ model, and
  robustness scenarios on a modelled Deployment
  (`docs/testing.md`, "Membership").
- **The `kube` module's unit tests** (`make kube-test`):
  - real members on a fake API server that enforces resourceVersions;
  - mutual TLS;
  - certificate reloading;
  - the manifest checks.
- **The kind end-to-end test** (`make kube-e2e`;
  `.github/workflows/kind.yml`). It deploys the shipped manifests to a
  four-node kind cluster and checks store traffic with Porcupine during:
  - a rollout restart;
  - a pod deletion;
  - a node drain through the PDB;
  - a force-deleted voter;
  - two voters crashing at once, which must start a new generation.
