------------------------------ MODULE Reconfig -----------------------------
(***************************************************************************)
(* Membership changes for the quepaxa-go replicated log, with consensus   *)
(* abstracted away.                                                        *)
(*                                                                         *)
(* Every log slot k is a choose-once object decided by a majority of the   *)
(* voters of config(k).  config(k) is determined by the Lamport alpha      *)
(* window: a ConfChange decided at slot i governs slots >= i + Alpha, so   *)
(* config(k) depends only on decisions at slots <= k - Alpha, and a        *)
(* replica may decide (propose) slot k only when it knows every decision  *)
(* through k - Alpha.                                                      *)
(*                                                                         *)
(* Storage is explicit.  Replica r durably holds every slot <= wm[r]     *)
(* (its durable decided watermark; slots at or below the compaction floor *)
(* are held in the snapshot, the others in the log) and the slots in       *)
(* ext[r] (decided slots above wm[r] + 1, held out of order).  Replicas    *)
(* copy slots from peers, install snapshots from peers, can lose their    *)
(* disk (the replica is then gone for good: the implementation refuses a  *)
(* wiped replica and it must rejoin under a new id; at most f members of  *)
(* any configuration), and removed members can be decommissioned          *)
(* (storage gone forever) once the decommission gate holds.  The gate     *)
(* reads rwm[r], the highest watermark r ever reported, which (like the   *)
(* implementation's per-peer record) is not lowered when r loses its disk.*)
(*                                                                         *)
(* Compaction itself is not an action: moving held slots from the log     *)
(* into a snapshot changes nothing any replica knows, and the only thing  *)
(* the floor restricts (which peer can serve which slot individually) is  *)
(* relaxed here: a peer can serve any slot it holds, and a snapshot can   *)
(* be cut at the serving peer's watermark.  This is a superset of the     *)
(* implementation's behaviour.  The floor's other rule (no recorder state *)
(* at or below it) is the no-amnesia rule of QuePaxa.tla.                  *)
(*                                                                         *)
(* Values.  Which value a durable copy holds is not tracked per copy: a   *)
(* copy of slot k always holds the first value decided for k (chosen[k]). *)
(* This is exact as long as SlotAgreement holds, because every copy is    *)
(* made from a decision or from another copy; the first time two          *)
(* different values are decided for a slot, SlotAgreement is violated in  *)
(* that very state, so TLC reports it before any copy could diverge.      *)
(*                                                                         *)
(* CANARY selects a deliberately broken variant that TLC must refute:      *)
(*   "none"              the design as implemented                         *)
(*   "earlyDecommission" a removed member may be decommissioned without    *)
(*                       the gate                                          *)
(*   "noAlphaWait"       a replica may decide slot k without knowing all   *)
(*                       decisions through k - Alpha (unknown slots are    *)
(*                       treated as non-ConfChanges)                       *)
(*   "installTruncates"  snapshot install also deletes the slots the       *)
(*                       installing replica holds above the snapshot index *)
(*                                                                         *)
(* BUDGET bounds the disk losses (permanent failures):                     *)
(*   "static"  at most f members of any configuration, ever (disk-backed  *)
(*             replicas, where a crash keeps the disk)                     *)
(*   "window"  memory-only replicas, where every failure is permanent:    *)
(*             at most f(InitConfig) members per repair window, and the   *)
(*             window closes only when the cluster is settled: the newest *)
(*             configuration governs every undecided slot, a majority of  *)
(*             it holds every slot before that, all its voters are alive  *)
(*             and it is back to the size of InitConfig.  This is the rule *)
(*             the memory-only mode documents.                             *)
(*   "draft"   a canary: the window closes as soon as the newest          *)
(*             configuration contains no lost replica                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Replicas,      \* all replica ids (model values)
    InitConfig,    \* voters of config(k) before any ConfChange takes effect
    ConfChanges,   \* set of voter sets a ConfChange may install
    MaxSlot,       \* slots are 1..MaxSlot
    Alpha,         \* reconfiguration window
    CANARY,        \* see above
    BUDGET         \* see above

ASSUME /\ InitConfig \subseteq Replicas
       /\ ConfChanges \subseteq SUBSET Replicas
       /\ MaxSlot \in Nat \ {0}
       /\ Alpha \in Nat \ {0}
       /\ CANARY \in {"none", "earlyDecommission", "noAlphaWait", "installTruncates"}
       /\ BUDGET \in {"static", "window", "draft"}

Slots   == 1..MaxSlot
AllCfgs == {InitConfig} \cup ConfChanges

(* Slot values: a normal command or a ConfChange to voter set c.          *)
Normal   == [t |-> "N", c |-> {}]
Conf(c)  == [t |-> "C", c |-> c]
Nil      == [t |-> "nil", c |-> {}]
Vals     == {Normal} \cup {Conf(c) : c \in ConfChanges}

Majorities(C)    == {Q \in SUBSET C : 2 * Cardinality(Q) > Cardinality(C)}
MinMajorities(C) == {Q \in SUBSET C : Cardinality(Q) = Cardinality(C) \div 2 + 1}
F(C)             == (Cardinality(C) - 1) \div 2
Max(S)           == CHOOSE x \in S : \A y \in S : y <= x

VARIABLES
    wm,        \* wm[r]: durable decided watermark: r holds every slot <= wm[r]
    ext,       \* ext[r]: slots > wm[r] + 1 that r holds (out of order)
    rwm,       \* rwm[r]: highest watermark r ever reported (gate input)
    decom,     \* decommissioned replicas (storage gone forever)
    lost,      \* replicas that lost their disk (gone for good)
    inst,      \* inst[k]: set of <<voters, value>> decided for slot k (ghost)
    chosen,    \* chosen[k]: first value decided for slot k, Nil if none (ghost)
    wl         \* disk losses in the current repair window (BUDGET # "static")

vars == <<wm, ext, rwm, decom, lost, inst, chosen, wl>>

TypeOK ==
    /\ wm \in [Replicas -> 0..MaxSlot]
    /\ ext \in [Replicas -> SUBSET Slots]
    /\ rwm \in [Replicas -> 0..MaxSlot]
    /\ decom \subseteq Replicas
    /\ lost \subseteq Replicas
    /\ inst \in [Slots -> SUBSET (AllCfgs \X Vals)]
    /\ chosen \in [Slots -> Vals \cup {Nil}]
    /\ wl \in Nat

Init ==
    /\ wm = [r \in Replicas |-> 0]
    /\ ext = [r \in Replicas |-> {}]
    /\ rwm = [r \in Replicas |-> 0]
    /\ decom = {}
    /\ lost = {}
    /\ inst = [k \in Slots |-> {}]
    /\ chosen = [k \in Slots |-> Nil]
    /\ wl = 0

-----------------------------------------------------------------------------
(* A replica's knowledge *)

Alive(r) == r \notin decom \cup lost

(* r durably holds slot k (in its snapshot or its log).                   *)
Known(r, k)        == k <= wm[r] \/ k \in ext[r]
KnowsThrough(r, j) == j <= wm[r]

(* config(k) computed from r's knowledge: the latest ConfChange at a slot *)
(* <= k - Alpha, else InitConfig.  Unknown slots count as non-changes     *)
(* (only used that way by the "noAlphaWait" canary).                      *)
CfgOf(r, k) ==
    LET cs == {i \in 1..(k - Alpha) : Known(r, i) /\ chosen[i].t = "C"}
    IN IF cs = {} THEN InitConfig ELSE chosen[Max(cs)].c

CanCompute(r, k) == KnowsThrough(r, k - Alpha)

(* Ground truth (from the ghost chosen[]), for the gate and invariants.   *)
TrueCfg(k) ==
    LET cs == {i \in 1..(k - Alpha) : chosen[i].t = "C"}
    IN IF cs = {} THEN InitConfig ELSE chosen[Max(cs)].c

-----------------------------------------------------------------------------
(* Actions *)

(* r now holds slots S in addition to the slots <= w: the durable         *)
(* watermark advances (eagerly) over every contiguous held slot.  A lazier *)
(* watermark only makes the gate harder to pass, so eager is the most     *)
(* permissive choice.                                                      *)
Hold(r, w, S) ==
    LET top == Max({j \in w..MaxSlot : \A i \in (w + 1)..j : i \in S})
    IN /\ wm' = [wm EXCEPT ![r] = top]
       /\ ext' = [ext EXCEPT ![r] = {k \in S : k > top}]
       /\ rwm' = [rwm EXCEPT ![r] = IF top > @ THEN top ELSE @]

(* Replica ids are never reused: the implementation rejects a ConfChange  *)
(* that re-adds a removed id.  Here this is a bound on the scenarios: the *)
(* sequence of configurations (by slot) never re-adds a removed replica.  *)
NoReAdd(ch) ==
    LET cs     == {0} \cup {i \in Slots : ch[i].t = "C"}
        Cfg(i) == IF i = 0 THEN InitConfig ELSE ch[i].c
    IN \A i, j, l \in cs : i < j /\ j < l =>
         \A x \in Cfg(i) \ Cfg(j) : x \notin Cfg(l)

(* Some replica r decides value v for slot k with a majority Q of         *)
(* config(k) as r computes it; every member of Q stores it durably.  Only *)
(* minimal majorities are used: a larger quorum, or the decider keeping a *)
(* copy, is a minimal one followed by Learn steps.  The consensus object  *)
(* of (k, voters) is choose-once (that is QuePaxa, checked in             *)
(* QuePaxa.tla).  Two different voter sets for the same slot are two      *)
(* independent objects, which is what makes config agreement essential.  *)
Decide(r, k, v) ==
    /\ Alive(r)
    /\ CanCompute(r, k) \/ CANARY = "noAlphaWait"
    /\ ~Known(r, k)
    /\ LET C == CfgOf(r, k) IN
       /\ \A e \in inst[k] : e[1] = C => e[2] = v
       /\ v.t = "C" => NoReAdd([chosen EXCEPT ![k] = IF @ = Nil THEN v ELSE @])
       /\ \E Q \in MinMajorities(C) :
            /\ \A q \in Q : Alive(q) /\ ~Known(q, k)
            /\ LET top(q) == Max({j \in wm[q]..MaxSlot :
                                   \A i \in (wm[q] + 1)..j : i \in ext[q] \cup {k}})
               IN /\ wm' = [x \in Replicas |-> IF x \in Q THEN top(x) ELSE wm[x]]
                  /\ ext' = [x \in Replicas |->
                               IF x \in Q THEN {i \in ext[x] \cup {k} : i > top(x)}
                               ELSE ext[x]]
                  /\ rwm' = [x \in Replicas |->
                               IF x \in Q /\ top(x) > rwm[x] THEN top(x) ELSE rwm[x]]
       /\ inst' = [inst EXCEPT ![k] = @ \cup {<<C, v>>}]
       /\ chosen' = [chosen EXCEPT ![k] = IF @ = Nil THEN v ELSE @]
    /\ UNCHANGED <<decom, lost, wl>>

(* Log catch-up: r copies its first missing slot from a live peer.        *)
(* (Out-of-order holdings still arise from Decide, which stores at an     *)
(* arbitrary quorum.)                                                      *)
Learn(r) ==
    /\ Alive(r)
    /\ wm[r] < MaxSlot
    /\ \E s \in Replicas \ {r} : Alive(s) /\ Known(s, wm[r] + 1)
    /\ Hold(r, wm[r], ext[r] \cup {wm[r] + 1})
    /\ UNCHANGED <<decom, lost, inst, chosen, wl>>

(* r installs a snapshot from live peer s, cut at s's watermark.  It      *)
(* keeps what it holds above the snapshot index (canary: deletes it).     *)
Install(r) ==
    /\ Alive(r)
    /\ \E s \in Replicas \ {r} :
         /\ Alive(s) /\ wm[s] > wm[r]
         /\ Hold(r, wm[s], IF CANARY = "installTruncates" THEN {} ELSE ext[r])
    /\ UNCHANGED <<decom, lost, inst, chosen, wl>>

(* The newest decided configuration change, as a slot (0: none).          *)
LastConfSlot == Max({0} \cup {i \in Slots : chosen[i].t = "C"})
LatestCfg    == IF LastConfSlot = 0 THEN InitConfig ELSE chosen[LastConfSlot].c
LatestEff    == IF LastConfSlot = 0 THEN 1 ELSE LastConfSlot + Alpha

(* The repair window may close (BUDGET "window"); see the header.          *)
Settled ==
    /\ \A k \in 1..(LatestEff - 1) : k <= MaxSlot => chosen[k] # Nil
    /\ \E M \in Majorities(LatestCfg) :
         \A m \in M : Alive(m) /\ wm[m] >= LatestEff - 1
    /\ \A v \in LatestCfg : Alive(v)
    /\ Cardinality(LatestCfg) = Cardinality(InitConfig)

(* Draft rule (canary): no lost replica in the newest configuration.       *)
DraftSettled == \A v \in LatestCfg : v \notin lost

(* A replica that was never a member holds nothing; losing it is free.     *)
EverMember(r) == r \in InitConfig \/ \E i \in Slots : chosen[i].t = "C" /\ r \in chosen[i].c

(* r loses its disk.  The implementation detects the replaced storage     *)
(* (storage UUID) and the replica halts; it may only rejoin under a new   *)
(* id, so here it is simply gone.  BUDGET bounds how many may be lost.    *)
DiskLoss(r) ==
    /\ Alive(r)
    /\ CASE BUDGET = "static" ->
              /\ \A C \in AllCfgs : Cardinality((lost \cup {r}) \cap C) <= F(C)
              /\ UNCHANGED wl
         [] OTHER ->
              IF EverMember(r)
              THEN /\ wl < F(InitConfig)
                   /\ wl' = wl + 1
              ELSE UNCHANGED wl
    /\ lost' = lost \cup {r}
    /\ wm' = [wm EXCEPT ![r] = 0]
    /\ ext' = [ext EXCEPT ![r] = {}]
    /\ UNCHANGED <<rwm, decom, inst, chosen>>

(* The repair window closes.                                               *)
CloseWindow ==
    /\ wl > 0
    /\ \/ BUDGET = "window" /\ Settled
       \/ BUDGET = "draft" /\ DraftSettled
    /\ wl' = 0
    /\ UNCHANGED <<wm, ext, rwm, decom, lost, inst, chosen>>

(* Decommission gate for a member removed by the ConfChange decided at    *)
(* slot i (effective slot e = i + Alpha): a majority of config(e) has     *)
(* reported a durable watermark >= e - 1.                                  *)
Gate(i) ==
    \E M \in Majorities(TrueCfg(i + Alpha)) :
        \A m \in M : rwm[m] >= i + Alpha - 1

(* A member removed by the ConfChange decided at slot i (and a member of  *)
(* no configuration from i + Alpha on) is decommissioned: its storage is  *)
(* gone forever.                                                           *)
Decommission(x) ==
    /\ Alive(x)
    /\ \E i \in Slots :
         /\ chosen[i].t = "C"
         /\ x \notin chosen[i].c
         /\ \A k \in (i + Alpha)..(MaxSlot + Alpha) : x \notin TrueCfg(k)
         /\ Gate(i) \/ CANARY = "earlyDecommission"
    /\ decom' = decom \cup {x}
    /\ wm' = [wm EXCEPT ![x] = 0]
    /\ ext' = [ext EXCEPT ![x] = {}]
    /\ UNCHANGED <<rwm, lost, inst, chosen, wl>>

Next ==
    \/ \E r \in Replicas, k \in Slots, v \in Vals : Decide(r, k, v)
    \/ \E r \in Replicas : Learn(r) \/ Install(r) \/ DiskLoss(r) \/ Decommission(r)
    \/ CloseWindow

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants *)

(* All replicas that can compute config(k) compute the same, and it is    *)
(* the ground-truth one.                                                   *)
ConfigAgreement ==
    \A k \in Slots, r \in Replicas :
        Alive(r) /\ CanCompute(r, k) => CfgOf(r, k) = TrueCfg(k)

(* Every slot has at most one decided value (across all voter sets).      *)
SlotAgreement ==
    \A k \in Slots : \A e1, e2 \in inst[k] : e1[2] = e2[2]

(* Every decided slot is still durably held, in a log or a snapshot, by  *)
(* some replica that is neither decommissioned nor lost.                  *)
Recoverability ==
    \A k \in Slots :
        chosen[k] # Nil => \E r \in Replicas : Alive(r) /\ Known(r, k)

(* Only decided slots are held; gone replicas hold nothing; the reported *)
(* watermark of a live replica is its durable watermark.                  *)
StorageOK ==
    /\ \A r \in Replicas : \A k \in Slots : Known(r, k) => chosen[k] # Nil
    /\ \A r \in Replicas : \A k \in ext[r] : k > wm[r] + 1
    /\ \A r \in decom \cup lost : wm[r] = 0 /\ ext[r] = {}
    /\ \A r \in Replicas : Alive(r) => rwm[r] = wm[r]

(* Replicas that are voters of every configuration play identical roles  *)
(* (no constant distinguishes them), so permuting them is a symmetry.     *)
Sym == Permutations({r \in Replicas : \A C \in AllCfgs : r \in C})

=============================================================================
