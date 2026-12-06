------------------------------ MODULE QuePaxa ------------------------------
(***************************************************************************)
(* Single-slot QuePaxa (Tennage et al., SOSP'23, Algorithms 3 and 4) with  *)
(* the extensions of the quepaxa-go implementation:                        *)
(*                                                                         *)
(*   - crash-recovery: recorder state is durable (persisted before a reply *)
(*     is sent, so a recorder crash is indistinguishable from a pause plus *)
(*     message loss and needs no action); proposer state is volatile: a    *)
(*     restarted proposer is a new incarnation that starts again at step 4 *)
(*     with a new proposal id and possibly a different value.              *)
(*   - fast-path fence: the slot leader durably sets usedH before sending  *)
(*     any H proposal; a later incarnation never uses H for the slot.      *)
(*   - reply matching: a reply counts toward the quorum of the current     *)
(*     step only if it echoes the request's (incarnation, step).  Catch-up *)
(*     may use any reply addressed to the proposer with a higher step.     *)
(*                                                                         *)
(* Network.  Conceptually a monotone message set (loss, duplication and  *)
(* reordering implicit).  To keep the model checkable it is represented   *)
(* by the set `msgs` of record() requests that may still have an effect:  *)
(* a request can be processed at any later time (also after its sender    *)
(* crashed or moved on) or never.  Processing an already-processed or a   *)
(* stale request (step < recorder's S) cannot change recorder state, and  *)
(* its reply can only serve catch-up, which CatchUp models directly from  *)
(* the recorder's (durable, monotone) state; so such requests are         *)
(* dropped.  Replies are delivered into the proposer's volatile buffer    *)
(* got[p].  See README.md, "Abstractions", for the full argument.          *)
(*                                                                         *)
(* CANARY selects a deliberately broken variant that TLC must refute:      *)
(*   "none"       the protocol as implemented                              *)
(*   "amnesia"    a restarted recorder loses its state                     *)
(*   "secondH"    a restarted leader ignores the fence and uses H again    *)
(*   "noSameID"   fast path checks priority = H only, not the same id      *)
(*   "noStepEcho" replies to an earlier step's request (same incarnation)  *)
(*                count toward the current step's quorum                   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Recorders,     \* set of recorder ids (model values), n = 2f+1
    NumProposers,  \* proposers are 1..NumProposers; proposer 1 is the leader
    Values,        \* set of client values (model values)
    H,             \* top priority, used only by the leader at step 4
    MaxStep,       \* last step explored (11 = round 2 phase 3)
    MaxRestarts,   \* max proposer restarts in total (and recorder crashes, "amnesia")
    Restartable,   \* subset of 1..NumProposers that may crash and restart
    CANARY,        \* "none" | "amnesia" | "secondH" | "noSameID" | "noStepEcho"
    NoVal          \* model value standing for "no value" (inside Nil)

ASSUME /\ NumProposers \in Nat \ {0}
       /\ H \in Nat /\ H >= 2
       /\ MaxStep \in Nat /\ MaxStep >= 4
       /\ MaxRestarts \in Nat
       /\ CANARY \in {"none", "amnesia", "secondH", "noSameID", "noStepEcho"}
       /\ NoVal \notin Values
       /\ Restartable \subseteq 1..NumProposers

Proposers == 1..NumProposers
Leader    == 1
RandPrio  == 1..(H-1)          \* priorities drawn by random(1..H-1)
Steps     == 4..MaxStep

(* Proposal ids.  The implementation orders ProposalIDs lexicographically *)
(* by (replica, incarnation, seq); we encode (replica, incarnation) as a   *)
(* single integer with the same order.  0 is reserved for Nil.            *)
Id(p, i) == (p - 1) * (MaxRestarts + 1) + i + 1
Ids      == {Id(p, i) : p \in Proposers, i \in 0..MaxRestarts}

Nil   == [pr |-> 0, id |-> 0, v |-> NoVal]
Props == [pr : 1..H, id : Ids, v : Values]

(* Proposals are totally ordered by (priority, id); Nil is the minimum.   *)
(* As in the implementation, values are not compared: an id determines    *)
(* its value.                                                             *)
Less(a, b) == \/ a.pr < b.pr
              \/ a.pr = b.pr /\ a.id < b.id
Same(a, b) == a.pr = b.pr /\ a.id = b.id
Max2(a, b) == IF Less(a, b) THEN b ELSE a
MaxOf(S)   == CHOOSE m \in S : \A x \in S : ~Less(m, x)

QuorumSize == Cardinality(Recorders) \div 2 + 1
(* Only minimal quorums are enumerated: every outcome a proposer can     *)
(* reach with a larger reply set it can also reach with a minimal subset *)
(* that contains the maximum, so this loses no behaviours that matter.    *)
Quorums == {Q \in SUBSET Recorders : Cardinality(Q) = QuorumSize}

VARIABLES
    rec,          \* rec[r] = [S, Fc, Ac, Ap]: durable recorder state
    pc,           \* pc[p] \in {"idle", "run", "done"}
    inc,          \* inc[p]: current incarnation of proposer p
    step,         \* step[p]: current step of proposer p
    prop,         \* prop[p]: the proposer's current proposal "p"
    usedH,        \* usedH[p]: durable fast-path fence
    msgs,         \* record() requests that may still have an effect
    got,          \* got[p][r]: reply [Fc, Ap] from r for p's current step
    hSent,        \* history: H proposals ever sent
    proposed,     \* history: values ever proposed
    decided,      \* history: values ever decided
    fastDecided,  \* history: values decided via the fast path
    recCrashes    \* number of amnesia crashes so far (canary only)

vars == <<rec, pc, inc, step, prop, usedH, msgs, got, hSent, proposed,
          decided, fastDecided, recCrashes>>

RecInit == [S |-> 0, Fc |-> Nil, Ac |-> Nil, Ap |-> Nil]
NoReply == [Fc |-> NoVal, Ap |-> NoVal]
NoReplies == [r \in Recorders |-> NoReply]

ReqMsgs == [src : Proposers, inc : 0..MaxRestarts, step : Steps,
            dst : Recorders, prop : Props]
Replies == [Fc : Props \cup {Nil}, Ap : Props \cup {Nil}]

TypeOK ==
    /\ rec \in [Recorders -> [S : {0} \cup Steps, Fc : Props \cup {Nil},
                              Ac : Props \cup {Nil}, Ap : Props \cup {Nil}]]
    /\ pc \in [Proposers -> {"idle", "run", "done"}]
    /\ inc \in [Proposers -> 0..MaxRestarts]
    /\ step \in [Proposers -> Steps]
    /\ prop \in [Proposers -> Props \cup {Nil}]
    /\ usedH \in [Proposers -> BOOLEAN]
    /\ msgs \subseteq ReqMsgs
    /\ got \in [Proposers -> [Recorders -> Replies \cup {NoReply}]]
    /\ hSent \subseteq Props
    /\ proposed \subseteq Values
    /\ decided \subseteq Values \cup {NoVal}
    /\ fastDecided \subseteq decided
    /\ recCrashes \in 0..MaxRestarts

Init ==
    /\ rec = [r \in Recorders |-> RecInit]
    /\ pc = [p \in Proposers |-> "idle"]
    /\ inc = [p \in Proposers |-> 0]
    /\ step = [p \in Proposers |-> 4]
    /\ prop = [p \in Proposers |-> Nil]
    /\ usedH = [p \in Proposers |-> FALSE]
    /\ msgs = {}
    /\ got = [p \in Proposers |-> NoReplies]
    /\ hSent = {}
    /\ proposed = {}
    /\ decided = {}
    /\ fastDecided = {}
    /\ recCrashes = 0

-----------------------------------------------------------------------------
(* Proposer side (Algorithm 3) *)

Req(p, i, s, r, x) == [src |-> p, inc |-> i, step |-> s, dst |-> r, prop |-> x]

(* Requests that can no longer change anything are not kept (see above). *)
(* With CANARY "noStepEcho" stale requests are kept, because there their  *)
(* replies may wrongly count toward a later step's quorum.                *)
Live(M, R) == IF CANARY = "noStepEcho" THEN M
              ELSE {m \in M : m.step >= R[m.dst].S}

(* Enter step s with base proposal `base`: send record(s, pj) to every    *)
(* recorder and clear the reply buffer.  At phase 0 the priority is       *)
(* re-drawn independently for each recorder (id and value of base are     *)
(* kept, so an id always determines its value); the leader's step-4 H     *)
(* proposal is sent unchanged.  The base kept in prop[] at phase 0 only   *)
(* matters for its value (phase 0 replaces it), so its priority is        *)
(* normalised to 1 to keep the state space small.                         *)
EnterStep(p, i, s, base, useH) ==
    /\ step' = [step EXCEPT ![p] = s]
    /\ got' = [got EXCEPT ![p] = NoReplies]
    /\ IF s % 4 = 0
       THEN IF useH
            THEN /\ msgs' = msgs \cup Live({Req(p, i, s, r, [base EXCEPT !.pr = H]) : r \in Recorders}, rec)
                 /\ prop' = [prop EXCEPT ![p] = [base EXCEPT !.pr = H]]
                 /\ hSent' = hSent \cup {[base EXCEPT !.pr = H]}
            ELSE /\ \E pri \in [Recorders -> RandPrio] :
                       msgs' = msgs \cup Live({Req(p, i, s, r, [base EXCEPT !.pr = pri[r]]) : r \in Recorders}, rec)
                 /\ prop' = [prop EXCEPT ![p] = [base EXCEPT !.pr = 1]]
                 /\ UNCHANGED hSent
       ELSE /\ msgs' = msgs \cup Live({Req(p, i, s, r, base) : r \in Recorders}, rec)
            /\ prop' = [prop EXCEPT ![p] = base]
            /\ UNCHANGED hSent

(* Whether the given incarnation of p may use the top priority at step 4. *)
MayUseH(p) == p = Leader /\ (~usedH[p] \/ CANARY = "secondH")

(* Incarnation i of p starts the slot with value v at step 4.  usedH is   *)
(* persisted before the H proposal is sent (modelled atomically:          *)
(* "persisted, then crashed before sending" equals "sent, all lost").     *)
Begin(p, i, v) ==
    LET useH == MayUseH(p)
    IN /\ pc' = [pc EXCEPT ![p] = "run"]
       /\ inc' = [inc EXCEPT ![p] = i]
       /\ usedH' = [usedH EXCEPT ![p] = usedH[p] \/ useH]
       /\ proposed' = proposed \cup {v}
       /\ EnterStep(p, i, 4, [pr |-> 1, id |-> Id(p, i), v |-> v], useH)

Start(p) ==
    /\ pc[p] = "idle"
    /\ \E v \in Values : Begin(p, 0, v)
    /\ UNCHANGED <<rec, decided, fastDecided, recCrashes>>

RECURSIVE SumInc(_)
SumInc(S) == IF S = {} THEN 0
             ELSE LET p == CHOOSE x \in S : TRUE IN inc[p] + SumInc(S \ {p})

(* Restarts are bounded globally: MaxRestarts proposer restarts in total. *)
TotalRestarts == SumInc(Proposers)

(* Crash at any time and restart as a new incarnation (volatile state is  *)
(* lost; usedH is durable).  A crash without restart is just inaction.    *)
Restart(p) ==
    /\ p \in Restartable
    /\ pc[p] # "idle"
    /\ TotalRestarts < MaxRestarts
    /\ \E v \in Values : Begin(p, inc[p] + 1, v)
    /\ UNCHANGED <<rec, decided, fastDecided, recCrashes>>

(* A proposer that decided stops working on the slot.  Its volatile state *)
(* is irrelevant from then on (only Restart can follow, which resets it),  *)
(* so it is normalised to keep the state space small.                     *)
Decide(p, v, fast) ==
    /\ decided' = decided \cup {v}
    /\ fastDecided' = IF fast THEN fastDecided \cup {v} ELSE fastDecided
    /\ pc' = [pc EXCEPT ![p] = "done"]
    /\ step' = [step EXCEPT ![p] = 4]
    /\ prop' = [prop EXCEPT ![p] = Nil]
    /\ got' = [got EXCEPT ![p] = NoReplies]
    /\ UNCHANGED <<msgs, hSent>>

Next1(p, newp) ==
    /\ step[p] < MaxStep
    /\ EnterStep(p, inc[p], step[p] + 1, newp, FALSE)
    /\ UNCHANGED <<pc, decided, fastDecided>>

FastOK(fcs) ==
    /\ \A f \in fcs : f.pr = H
    /\ CANARY = "noSameID" \/ \A f, g \in fcs : f.id = g.id

(* A quorum of buffered replies, all reporting the proposer's own step.   *)
Advance(p) ==
    /\ pc[p] = "run"
    /\ \E Q \in Quorums :
         /\ \A r \in Q : got[p][r] # NoReply
         /\ LET s   == step[p]
                fcs == {got[p][r].Fc : r \in Q}
                aps == {got[p][r].Ap : r \in Q}
            IN CASE s % 4 = 0 ->
                      IF FastOK(fcs)
                      THEN \E f \in fcs : Decide(p, f.v, TRUE)
                      ELSE Next1(p, MaxOf(fcs))
                 [] s % 4 = 1 -> Next1(p, prop[p])
                 [] s % 4 = 2 ->
                      IF Same(prop[p], MaxOf(aps))
                      THEN Decide(p, prop[p].v, FALSE)
                      ELSE Next1(p, prop[p])
                 [] s % 4 = 3 -> Next1(p, MaxOf(aps))
    /\ UNCHANGED <<rec, inc, usedH, proposed, recCrashes>>

(* Catch up: some recorder r replied to p with a higher step s' (Fc of a  *)
(* step never changes once the recorder entered it, so the reply to any   *)
(* of p's requests to r, including a duplicate of the current one, is     *)
(* (rec[r].S, rec[r].Fc) at processing time): s, p := s', f'.             *)
CatchUp(p) ==
    /\ pc[p] = "run"
    /\ \E r \in Recorders :
         /\ rec[r].S > step[p]
         /\ EnterStep(p, inc[p], rec[r].S, rec[r].Fc, FALSE)
    /\ UNCHANGED <<rec, pc, inc, usedH, proposed, decided, fastDecided, recCrashes>>

-----------------------------------------------------------------------------
(* Recorder side (Algorithm 4: interval summary register) *)

(* State-space normalisation (sound, it only forgets values that are     *)
(* never read): Ap is only read by proposers in phases 2 and 3, and Ac is  *)
(* only read when it becomes Ap, i.e. when it is the Ac of phase 1 or 2.   *)
(* Fc is always relevant (phase 0 and catch-up).                           *)
NormRec(st) ==
    [st EXCEPT !.Ac = IF st.S % 4 \in {1, 2} THEN st.Ac ELSE Nil,
               !.Ap = IF st.S % 4 \in {2, 3} THEN st.Ap ELSE Nil]

RecordStep(st, s, x) ==
    NormRec(
      IF s = st.S THEN [st EXCEPT !.Ac = Max2(st.Ac, x)]
      ELSE IF s > st.S
           THEN [S |-> s, Fc |-> x, Ac |-> x,
                 Ap |-> IF s = st.S + 1 THEN st.Ac ELSE Nil]
           ELSE st)

(* Does the sender count a reply to request m, reporting recorder step S, *)
(* toward the quorum of its current step?  Only if it echoes the sender's *)
(* current incarnation and step, and S is that step.  (Replies with a     *)
(* higher step serve catch-up, modelled by CatchUp.)                      *)
Accepts(m, S) ==
    LET p == m.src IN
    /\ pc[p] = "run"
    /\ m.inc = inc[p]
    /\ S = step[p]
    /\ m.step = step[p] \/ CANARY = "noStepEcho"

(* Handle a request (at any time after it was sent), persist the new      *)
(* state, and reply with (S, Fc, Ap).  Once processed, a request is        *)
(* removed: processing it again could not change the recorder (Ac is       *)
(* already >= its proposal, or the recorder has moved past its step) and  *)
(* would produce a reply its sender no longer counts or already holds.    *)
Record(r) ==
    /\ \E m \in msgs :
         /\ m.dst = r
         /\ LET st == RecordStep(rec[r], m.step, m.prop)
                \* normalised: phase 0 reads only Fc, phases 2-3 only Ap,
                \* phase 1 reads neither (the reply is just an ack)
                rp == [Fc |-> IF st.S % 4 = 0 THEN st.Fc ELSE Nil,
                       Ap |-> st.Ap]
            IN /\ rec' = [rec EXCEPT ![r] = st]
               /\ got' = IF Accepts(m, st.S)
                         THEN [got EXCEPT ![m.src][r] = rp]
                         ELSE got
               /\ msgs' = Live(msgs \ {m}, rec')
    /\ UNCHANGED <<pc, inc, step, prop, usedH, hSent, proposed, decided,
                   fastDecided, recCrashes>>

(* CANARY "amnesia": a restarted recorder comes back with initial state. *)
RecorderAmnesia(r) ==
    /\ CANARY = "amnesia"
    /\ recCrashes < MaxRestarts
    /\ rec[r] # RecInit
    /\ rec' = [rec EXCEPT ![r] = RecInit]
    /\ recCrashes' = recCrashes + 1
    /\ UNCHANGED <<pc, inc, step, prop, usedH, msgs, got, hSent, proposed,
                   decided, fastDecided>>

-----------------------------------------------------------------------------

Next ==
    \/ \E p \in Proposers : Start(p) \/ Restart(p) \/ Advance(p) \/ CatchUp(p)
    \/ \E r \in Recorders : Record(r) \/ RecorderAmnesia(r)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties *)

Agreement == \A v, w \in decided : v = w

Validity == decided \subseteq proposed

(* A running proposer never holds Nil: the max of a quorum's Fc / Ap is   *)
(* never Nil, so it never sends or decides a non-value.                    *)
PropNonNil == \A p \in Proposers : pc[p] = "run" => prop[p] # Nil

RecorderOK ==
    \A r \in Recorders :
        /\ rec[r].S = 0 <=> rec[r].Fc = Nil
        /\ rec[r].S % 4 \in {1, 2} => ~Less(rec[r].Ac, rec[r].Fc)

(* Fast-path lock: once v is decided on the fast path, every proposal     *)
(* held, sent or recorded at any step >= 5 carries v.                     *)
FastLock ==
    \A v \in fastDecided :
        /\ \A p \in Proposers : pc[p] = "run" /\ step[p] >= 5 => prop[p].v = v
        /\ \A r \in Recorders : rec[r].S >= 5 => /\ rec[r].Fc.v = v
                                                 /\ rec[r].Ac \in {Nil} \cup [pr : 1..H, id : Ids, v : {v}]
        /\ \A m \in msgs : m.step >= 5 => m.prop.v = v

(* At most one distinct H proposal is ever sent (what the fence buys).    *)
UniqueH == Cardinality(hSent) <= 1

Symmetry == Permutations(Recorders) \cup Permutations(Values)

=============================================================================
