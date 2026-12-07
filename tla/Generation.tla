----------------------------- MODULE Generation -----------------------------
(***************************************************************************)
(* The cluster record of the membership package and its automatic restart *)
(* rule, against the real configuration of the replicated log.            *)
(*                                                                         *)
(* The record mirrors the real voter set: Voters, plus at most one        *)
(* uncertain change (a learner being promoted, or a member being removed). *)
(* The intent discipline:                                                  *)
(*   - a Promote or Remove is proposed only while the record names it as  *)
(*     uncertain (AddLearner needs no intent: ids are never reused);      *)
(*   - the uncertain change is cleared only once it is seen applied and   *)
(*     effective;                                                          *)
(*   - a promotion may only turn into the removal of the same member.     *)
(* Proposals are decided arbitrarily late, in any order, or lost, and any *)
(* proposal ever made may be made again (a reconciler acting on a stale   *)
(* record re-proposes an old intent).  A configuration decided by the log *)
(* governs slots only once it is effective; until then the previous ones  *)
(* still do, so both count.                                               *)
(*                                                                         *)
(* Processes die (their pod object disappears: a sound death certificate) *)
(* and a process may restart the store under a new generation when every  *)
(* candidate voter set of the record has fewer live members than a        *)
(* quorum.  SafeRestart: no restart while a configuration that governs or *)
(* will govern slots still has a live quorum (it could still acknowledge  *)
(* writes that the new, empty generation would not have).                 *)
(*                                                                         *)
(* CANARY selects a broken variant TLC must refute:                       *)
(*   "none"           the design as implemented                           *)
(*   "abandonIntent"  a promotion of a dead member is dropped instead of  *)
(*                    turned into a removal                                *)
(*   "finalizeEarly"  a promotion is finalized once decided, before it is *)
(*                    effective                                            *)
(*   "twoUncertain"   a new change may be started while one is uncertain  *)
(*                    (the old intent is dropped)                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Ids, InitVoters, MaxKills, CANARY

None == 0
Quorum(S) == Cardinality(S) \div 2 + 1

VARIABLES
    voters,     \* record: voters
    unc,        \* record: [id, phase] or NoUnc
    learners,   \* record: learners
    joiners,    \* record: registered, not yet added
    registered, \* every id ever registered
    cfgs,       \* real configurations decided by the log, oldest first
    eff,        \* index of the configuration governing the next slot
    pending,    \* proposals not yet decided or lost
    proposed,   \* every proposal ever made (may be made again)
    alive,      \* processes that are alive
    kills,
    restarted,
    badRestart

vars == <<voters, unc, learners, joiners, registered, cfgs, eff, pending, proposed, alive, kills, restarted, badRestart>>

NoUnc == [id |-> None, phase |-> "none"]
Newest == cfgs[Len(cfgs)]
Effective == eff = Len(cfgs)
CandidateSets == IF unc = NoUnc THEN {voters} ELSE {voters, voters \cup {unc.id}}
LiveQuorum(S) == S # {} /\ Cardinality(S \cap alive) >= Quorum(S)
\* Configurations that govern, or will govern, slots.
Governing == {cfgs[i] : i \in eff..Len(cfgs)}

Init ==
    /\ voters = InitVoters
    /\ unc = NoUnc
    /\ learners = {}
    /\ joiners = {}
    /\ registered = InitVoters
    /\ cfgs = <<[voters |-> InitVoters, learners |-> {}, maxID |-> CHOOSE m \in InitVoters : \A x \in InitVoters : x <= m]>>
    /\ eff = 1
    /\ pending = {}
    /\ proposed = {}
    /\ alive = InitVoters
    /\ kills = 0
    /\ restarted = FALSE
    /\ badRestart = FALSE

\* Processes -------------------------------------------------------------

Register(j) ==
    /\ j \notin registered
    /\ \A x \in registered : x < j
    /\ registered' = registered \cup {j}
    /\ joiners' = joiners \cup {j}
    /\ alive' = alive \cup {j}
    /\ UNCHANGED <<voters, unc, learners, cfgs, eff, pending, proposed, kills, restarted, badRestart>>

Kill(i) ==
    /\ i \in alive
    /\ kills < MaxKills
    /\ alive' = alive \ {i}
    /\ kills' = kills + 1
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, eff, pending, proposed, restarted, badRestart>>

\* Reconciler -------------------------------------------------------------

Propose(p) ==
    /\ pending' = pending \cup {p}
    /\ proposed' = proposed \cup {p}

ProposeAdd(j) ==
    /\ j \in joiners
    /\ Propose([type |-> "add", id |-> j])
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, eff, alive, kills, restarted, badRestart>>

Repropose(p) ==
    /\ p \in proposed
    /\ pending' = pending \cup {p}
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, eff, proposed, alive, kills, restarted, badRestart>>

ProposeUncertain ==
    /\ unc # NoUnc
    /\ Propose([type |-> IF unc.phase = "promoting" THEN "promote" ELSE "remove", id |-> unc.id])
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, eff, alive, kills, restarted, badRestart>>

JoinerAdded(j) ==
    /\ j \in joiners
    /\ j \in Newest.learners
    /\ joiners' = joiners \ {j}
    /\ learners' = learners \cup {j}
    /\ UNCHANGED <<voters, unc, registered, cfgs, eff, pending, proposed, alive, kills, restarted, badRestart>>

\* With no uncertain change (or, for the canary, regardless), start one.
CanStart == unc = NoUnc \/ CANARY = "twoUncertain"

\* The canary drops the old intent: its member goes back where it was.
DropOld ==
    IF unc # NoUnc /\ unc.phase = "promoting" THEN learners \cup {unc.id} ELSE learners

StartPromote(l) ==
    /\ CanStart /\ Effective
    /\ l \in learners /\ l \in alive
    /\ unc' = [id |-> l, phase |-> "promoting"]
    /\ learners' = DropOld \ {l}
    /\ UNCHANGED <<voters, joiners, registered, cfgs, eff, pending, proposed, alive, kills, restarted, badRestart>>

StartRemove(m) ==
    /\ CanStart /\ Effective
    /\ \/ m \in voters /\ Cardinality(voters) > 1
       \/ m \in learners
    /\ unc' = [id |-> m, phase |-> "removing"]
    /\ voters' = voters \ {m}
    /\ learners' = DropOld \ {m}
    /\ UNCHANGED <<joiners, registered, cfgs, eff, pending, proposed, alive, kills, restarted, badRestart>>

TurnToRemoving ==
    /\ unc # NoUnc /\ unc.phase = "promoting" /\ unc.id \notin alive
    /\ unc' = IF CANARY = "abandonIntent" THEN NoUnc ELSE [unc EXCEPT !.phase = "removing"]
    /\ UNCHANGED <<voters, learners, joiners, registered, cfgs, eff, pending, proposed, alive, kills, restarted, badRestart>>

Finalize ==
    /\ unc # NoUnc
    /\ Effective \/ CANARY = "finalizeEarly"
    /\ \/ /\ unc.phase = "promoting" /\ unc.id \in Newest.voters
          /\ voters' = voters \cup {unc.id}
       \/ /\ unc.id \notin Newest.voters \cup Newest.learners
          /\ unc.id <= Newest.maxID
          /\ Effective
          /\ UNCHANGED voters
    /\ unc' = NoUnc
    /\ UNCHANGED <<learners, joiners, registered, cfgs, eff, pending, proposed, alive, kills, restarted, badRestart>>

\* The real cluster ----------------------------------------------------------

Apply(c, p) ==
    CASE p.type = "add" ->
            IF p.id > c.maxID THEN [c EXCEPT !.learners = @ \cup {p.id}, !.maxID = p.id] ELSE c
      [] p.type = "promote" ->
            IF p.id \in c.learners THEN [c EXCEPT !.learners = @ \ {p.id}, !.voters = @ \cup {p.id}] ELSE c
      [] p.type = "remove" ->
            IF p.id \in c.voters \cup c.learners
            THEN [c EXCEPT !.voters = @ \ {p.id}, !.learners = @ \ {p.id}] ELSE c

\* A decision needs a live quorum of the governing configuration.
Decide(p) ==
    /\ p \in pending
    /\ LiveQuorum(cfgs[eff].voters)
    /\ pending' = pending \ {p}
    /\ LET c == Apply(Newest, p) IN
         cfgs' = IF c = Newest THEN cfgs ELSE Append(cfgs, c)
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, eff, proposed, alive, kills, restarted, badRestart>>

Lose(p) ==
    /\ p \in pending
    /\ pending' = pending \ {p}
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, eff, proposed, alive, kills, restarted, badRestart>>

BecomeEffective ==
    /\ eff < Len(cfgs)
    /\ LiveQuorum(cfgs[eff].voters)
    /\ eff' = eff + 1
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, pending, proposed, alive, kills, restarted, badRestart>>

\* Restart ------------------------------------------------------------------

MayRestart == \A S \in CandidateSets : Cardinality(S \cap alive) < Quorum(S)

Restart ==
    /\ MayRestart
    /\ restarted' = TRUE
    /\ badRestart' = \E c \in Governing : LiveQuorum(c.voters)
    /\ UNCHANGED <<voters, unc, learners, joiners, registered, cfgs, eff, pending, proposed, alive, kills>>

Next ==
    \/ ~restarted /\
        \/ \E j \in Ids : Register(j)
        \/ \E i \in Ids : Kill(i)
        \/ \E j \in Ids : ProposeAdd(j)
        \/ \E p \in proposed : Repropose(p)
        \/ ProposeUncertain
        \/ \E j \in Ids : JoinerAdded(j)
        \/ \E l \in Ids : StartPromote(l)
        \/ \E m \in Ids : StartRemove(m)
        \/ TurnToRemoving
        \/ Finalize
        \/ \E p \in pending : Decide(p) \/ Lose(p)
        \/ BecomeEffective
        \/ Restart
    \/ restarted /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars

\* Invariants ---------------------------------------------------------------

TypeOK ==
    /\ voters \subseteq Ids /\ learners \subseteq Ids /\ joiners \subseteq Ids
    /\ unc = NoUnc \/ (unc.id \in Ids /\ unc.phase \in {"promoting", "removing"})
    /\ eff \in 1..Len(cfgs)

\* The record's candidate voter sets cover every governing configuration.
RecordCoversReal ==
    ~restarted => \A c \in Governing : c.voters \in CandidateSets

SafeRestart == ~badRestart
=============================================================================
