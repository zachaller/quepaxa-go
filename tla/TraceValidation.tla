------------------------- MODULE TraceValidation -------------------------
(***************************************************************************)
(* Trace validation: checks a trace of the Go implementation, exported    *)
(* by the deterministic simulator (internal/sim, TLATrace), against the   *)
(* operators of the QuePaxa spec.  TraceData is a generated module (see   *)
(* trace.sh) that defines Trace, TraceH, TraceSlots and Nil.              *)
(*                                                                         *)
(* Proposals in the trace are dense ranks of the implementation's        *)
(* priorities and ids, so the spec's order (Less, Same, Max2) agrees with *)
(* Proposal.Compare in Go.  Events:                                       *)
(*   "rec"  recorder r handled Record(s, x) in slot: state b became a     *)
(*   "send" proposer r sent Record(s, x) to peer                          *)
(*   "fast" proposer r decided x on the fast path                         *)
(*   "dec"  replica r learned that slot decided x                         *)
(*   "boot" replica r restarted with incarnation inc                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TraceData

(* The spec's operators used here read no variables and only these         *)
(* constants; everything else is a placeholder that satisfies ASSUME.     *)
Q == INSTANCE QuePaxa WITH
        Recorders <- {}, NumProposers <- 1, Values <- {}, H <- TraceH,
        MaxStep <- 4, MaxRestarts <- 0, Restartable <- {}, CANARY <- "none",
        NoVal <- 0,
        rec <- 0, pc <- 0, inc <- 0, step <- 0, prop <- 0, usedH <- 0,
        msgs <- 0, got <- 0, hSent <- 0, proposed <- 0, decided <- 0,
        fastDecided <- 0, recCrashes <- 0

Idx      == 1..Len(Trace)
E(i)     == Trace[i]
Recs     == {i \in Idx : E(i).k = "rec"}
Sends    == {i \in Idx : E(i).k = "send"}
Decs     == {i \in Idx : E(i).k = "dec"}

(* The interval summary register exactly as the implementation keeps it  *)
(* (the spec's RecordStep additionally forgets fields no proposer reads). *)
ISR(st, s, x) ==
    IF s = st.S THEN [st EXCEPT !.Ac = Q!Max2(st.Ac, x)]
    ELSE IF s > st.S
         THEN [S |-> s, Fc |-> x, Ac |-> x, Ap |-> IF s = st.S + 1 THEN st.Ac ELSE Nil]
         ELSE st

(* 1. Every recorder transition is the spec's Record step.               *)
RecorderConforms ==
    \A i \in Recs :
        /\ Q!NormRec(E(i).a) = Q!RecordStep(E(i).b, E(i).s, E(i).x)
        /\ E(i).a = ISR(E(i).b, E(i).s, E(i).x)

(* 2. Within one incarnation a recorder's state for a slot only changes  *)
(*    through Record steps: each event starts where the previous ended.   *)
(*    Across a restart it starts from the durable state, which the       *)
(*    simulator checks against what was externalised.                     *)
BootBetween(r, i, j) == \E b \in Idx : i < b /\ b < j /\ E(b).k = "boot" /\ E(b).r = r
PrevRec(i) == {j \in Recs : j < i /\ E(j).r = E(i).r /\ E(j).slot = E(i).slot}
Continuity ==
    \A i \in Recs :
        LET P == PrevRec(i) IN
        P # {} =>
            LET j == CHOOSE j \in P : \A m \in P : m <= j IN
            BootBetween(E(i).r, j, i) \/ E(i).b = E(j).a

(* 3. H discipline: H is used only at step 4, and one slot never sees two *)
(*    different H proposals (the spec's UniqueH, per slot).                *)
HDiscipline ==
    \A i, j \in Sends :
        /\ E(i).x.pr = TraceH => E(i).s = 4
        /\ (E(i).x.pr = TraceH /\ E(j).x.pr = TraceH /\ E(i).slot = E(j).slot)
              => E(i).x.id = E(j).x.id

(* 4. The fast path decides only an H proposal.                           *)
FastIsH == \A i \in Idx : E(i).k = "fast" => E(i).x.pr = TraceH

(* 5. Agreement and validity per slot.                                     *)
Agreement == \A i, j \in Decs : E(i).slot = E(j).slot => Q!Same(E(i).x, E(j).x)
Validity  == \A i \in Decs :
                \E j \in Sends : E(j).slot = E(i).slot /\ Q!Same(E(j).x, E(i).x)

(* 6. Incarnations of a replica only grow.                                 *)
IncMonotone ==
    \A i, j \in Idx : i < j /\ E(i).r = E(j).r /\ E(i).k # "boot" /\ E(j).k # "boot"
                      => E(i).inc <= E(j).inc

NonEmpty == Len(Trace) > 0

TraceOK ==
    /\ NonEmpty
    /\ RecorderConforms
    /\ Continuity
    /\ HDiscipline
    /\ FastIsH
    /\ Agreement
    /\ Validity
    /\ IncMonotone

(* A one-state "spec" so TLC evaluates TraceOK as an invariant.           *)
VARIABLE checked
Init == checked = TRUE
Next == UNCHANGED checked
Spec == Init /\ [][Next]_checked
=============================================================================
