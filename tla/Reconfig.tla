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
(* Storage is explicit: log[r] is the set of slots replica r holds         *)
(* durably in its log, snap[r] the index covered by its snapshot (the      *)
(* compaction floor), wm[r] its durable decided watermark.  Replicas can   *)
(* compact, install snapshots from peers, copy slots from peers, lose     *)
(* their disk (at most f members of any configuration), and removed        *)
(* members can be decommissioned (storage gone forever) once the           *)
(* decommission gate holds.                                                *)
(*                                                                         *)
(* Values.  Which value a durable copy holds is not tracked per copy: a   *)
(* copy of slot k always holds the first value decided for k (chosen[k]). *)
(* This is exact as long as SlotAgreement holds, because every copy is    *)
(* made from a decision or from another copy; and the first time two      *)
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
(*   "installTruncates"  snapshot install also deletes log entries above   *)
(*                       the snapshot index (but keeps the watermark)      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Replicas,      \* all replica ids (model values)
    InitConfig,    \* voters of config(k) before any ConfChange takes effect
    ConfChanges,   \* set of voter sets a ConfChange may install
    MaxSlot,       \* slots are 1..MaxSlot
    Alpha,         \* reconfiguration window
    CANARY         \* see above

ASSUME /\ InitConfig \subseteq Replicas
       /\ ConfChanges \subseteq SUBSET Replicas
       /\ MaxSlot \in Nat \ {0}
       /\ Alpha \in Nat \ {0}
       /\ CANARY \in {"none", "earlyDecommission", "noAlphaWait", "installTruncates"}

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
    log,       \* log[r] \subseteq Slots: slots above snap[r] that r holds durably
    snap,      \* snap[r]: index covered by r's snapshot (compaction floor)
    wm,        \* wm[r]: r's durable decided watermark
    decom,     \* decommissioned replicas (storage gone forever)
    lost,      \* replicas that ever lost their disk
    inst,      \* inst[k]: set of <<voters, value>> decided for slot k (ghost)
    chosen     \* chosen[k]: first value decided for slot k, Nil if none (ghost)

vars == <<log, snap, wm, decom, lost, inst, chosen>>

TypeOK ==
    /\ log \in [Replicas -> SUBSET Slots]
    /\ snap \in [Replicas -> 0..MaxSlot]
    /\ wm \in [Replicas -> 0..MaxSlot]
    /\ decom \subseteq Replicas
    /\ lost \subseteq Replicas
    /\ inst \in [Slots -> SUBSET (AllCfgs \X Vals)]
    /\ chosen \in [Slots -> Vals \cup {Nil}]

Init ==
    /\ log = [r \in Replicas |-> {}]
    /\ snap = [r \in Replicas |-> 0]
    /\ wm = [r \in Replicas |-> 0]
    /\ decom = {}
    /\ lost = {}
    /\ inst = [k \in Slots |-> {}]
    /\ chosen = [k \in Slots |-> Nil]

-----------------------------------------------------------------------------
(* A replica's knowledge *)

Alive(r) == r \notin decom

(* r durably knows slot k: from its snapshot or its log.                  *)
Known(r, k)        == k <= snap[r] \/ k \in log[r]
KnowsThrough(r, j) == \A i \in 1..j : Known(r, i)
Prefix(r)          == Max({j \in 0..MaxSlot : KnowsThrough(r, j)})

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

(* The durable watermark is advanced eagerly: after every step that adds  *)
(* knowledge it becomes the longest known prefix; it is only lowered by   *)
(* losing the disk or being decommissioned.  A lazier watermark only      *)
(* makes the gate and compaction harder to pass, so eager is the most     *)
(* permissive choice.                                                      *)
PrefixP(r) == Max({j \in 0..MaxSlot : \A i \in 1..j : i <= snap'[r] \/ i \in log'[r]})
EagerWM    == wm' = [r \in Replicas |-> IF PrefixP(r) > wm[r] THEN PrefixP(r) ELSE wm[r]]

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
       \* scenario bound: at most one slot ever decides a ConfChange
       /\ v.t = "C" => \A i \in Slots \ {k} : chosen[i].t # "C"
       /\ \E Q \in MinMajorities(C) :
            /\ \A q \in Q : Alive(q) /\ ~Known(q, k)
            /\ log' = [x \in Replicas |-> IF x \in Q THEN log[x] \cup {k} ELSE log[x]]
       /\ inst' = [inst EXCEPT ![k] = @ \cup {<<C, v>>}]
       /\ chosen' = [chosen EXCEPT ![k] = IF @ = Nil THEN v ELSE @]
    /\ UNCHANGED <<snap, decom, lost>>
    /\ EagerWM

(* r copies a slot from a live peer that knows it (log catch-up).  Catch- *)
(* up proceeds in log order: the slot is the first one r does not know.   *)
(* (Out-of-order knowledge still arises from Decide, which stores at an   *)
(* arbitrary quorum.)                                                      *)
Learn(r) ==
    /\ Alive(r)
    /\ LET k == Prefix(r) + 1 IN
       /\ k <= MaxSlot
       /\ \E s \in Replicas \ {r} : Alive(s) /\ Known(s, k)
       /\ log' = [log EXCEPT ![r] = @ \cup {k}]
    /\ UNCHANGED <<snap, decom, lost, inst, chosen>>
    /\ EagerWM

(* r takes a snapshot through its watermark and truncates its log below  *)
(* it.  (Compacting to a lower index changes no replica's knowledge, so   *)
(* only the maximal choice is explored.)                                  *)
Compact(r) ==
    /\ Alive(r)
    /\ wm[r] > snap[r]
    /\ snap' = [snap EXCEPT ![r] = wm[r]]
    /\ log' = [log EXCEPT ![r] = {k \in @ : k > wm[r]}]
    /\ UNCHANGED <<wm, decom, lost, inst, chosen>>

(* r installs the snapshot of live peer s.  Installation never deletes    *)
(* log entries above the snapshot index (canary: it does).                *)
Install(r) ==
    /\ Alive(r)
    /\ \E s \in Replicas \ {r} :
         /\ Alive(s) /\ snap[s] > snap[r]
         /\ snap' = [snap EXCEPT ![r] = snap[s]]
         /\ log' = [log EXCEPT ![r] = IF CANARY = "installTruncates" THEN {}
                                     ELSE {k \in @ : k > snap[s]}]
    /\ EagerWM
    /\ UNCHANGED <<decom, lost, inst, chosen>>

(* r loses its disk and comes back empty.  At most f members of any       *)
(* configuration ever lose their disk.                                     *)
DiskLoss(r) ==
    /\ Alive(r) /\ r \notin lost
    /\ \A C \in AllCfgs : Cardinality((lost \cup {r}) \cap C) <= F(C)
    /\ lost' = lost \cup {r}
    /\ log' = [log EXCEPT ![r] = {}]
    /\ snap' = [snap EXCEPT ![r] = 0]
    /\ wm' = [wm EXCEPT ![r] = 0]
    /\ UNCHANGED <<decom, inst, chosen>>

(* Decommission gate for a member removed by the ConfChange decided at    *)
(* slot i: a majority of config(i + Alpha) has durable watermark          *)
(* >= i + Alpha - 1.                                                       *)
Gate(i) ==
    \E M \in Majorities(TrueCfg(i + Alpha)) :
        \A m \in M : Alive(m) /\ wm[m] >= i + Alpha - 1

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
    /\ log' = [log EXCEPT ![x] = {}]
    /\ snap' = [snap EXCEPT ![x] = 0]
    /\ wm' = [wm EXCEPT ![x] = 0]
    /\ UNCHANGED <<lost, inst, chosen>>

Next ==
    \/ \E r \in Replicas, k \in Slots, v \in Vals : Decide(r, k, v)
    \/ \E r \in Replicas : \/ Learn(r) \/ Compact(r) \/ Install(r)
                           \/ DiskLoss(r) \/ Decommission(r)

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
(* some replica that has not been decommissioned.                         *)
Recoverability ==
    \A k \in Slots :
        chosen[k] # Nil => \E r \in Replicas : Alive(r) /\ Known(r, k)

(* The durable watermark never claims a slot the replica does not hold.   *)
WatermarkOK ==
    \A r \in Replicas : Alive(r) => KnowsThrough(r, wm[r])

(* Only decided slots are held; logs hold nothing at or below the floor;  *)
(* decommissioned replicas hold nothing.                                   *)
StorageOK ==
    /\ \A r \in Replicas : \A k \in log[r] : k > snap[r] /\ chosen[k] # Nil
    /\ \A r \in Replicas : \A k \in 1..snap[r] : chosen[k] # Nil
    /\ \A r \in decom : log[r] = {} /\ snap[r] = 0 /\ wm[r] = 0

(* Replicas that are voters of every configuration play identical roles  *)
(* (no constant distinguishes them), so permuting them is a symmetry.     *)
Sym == Permutations({r \in Replicas : \A C \in AllCfgs : r \in C})

=============================================================================
