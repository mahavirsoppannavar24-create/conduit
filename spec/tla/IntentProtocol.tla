--------------------------- MODULE IntentProtocol ---------------------------
(***************************************************************************)
(* The write-intent protocol of the entity engine (ARCHITECTURE 8.1, 11).  *)
(*                                                                         *)
(* One entity, one target member, one create intent. Workers claim the     *)
(* entity under a fenced lease, mark the intent SENDING, send the create,  *)
(* record the outcome, and verify UNKNOWN outcomes by lookup after the     *)
(* settle delay. The model includes:                                       *)
(*   - the three create mechanisms: upsert by identity marker, request-id  *)
(*     de-duplication, and lookup-only;                                    *)
(*   - lookup lag up to MaxLag (a record younger than MaxLag may or may    *)
(*     not be returned by a lookup);                                       *)
(*   - lost responses, client timeouts with the provider applying the      *)
(*     request later, definite retryable failures, lookup read errors;     *)
(*   - worker crashes at every step, lease expiry, takeover with a new     *)
(*     fence, and renewals;                                                *)
(*   - a discrete clock bounded by MaxTime.                                *)
(*                                                                         *)
(* Store writes are fenced: a commit succeeds only when the writer holds   *)
(* the current lease fence. Provider writes cannot be fenced; the protocol *)
(* relies on SENDING-before-request, verification and the settle delay.    *)
(*                                                                         *)
(* IntentProtocol.cfg checks the documented guarantee (MaxLag within the   *)
(* settle delay). IntentProtocolLag.cfg uses a lookup lag beyond what two  *)
(* spaced lookups cover and must violate NoDuplicateCreate in lookup-only  *)
(* mode: the residual risk ARCHITECTURE 13 documents.                      *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Workers,        \* worker processes
    Mechanisms,     \* subset of {"upsert", "request_id", "lookup"}
    MaxLag,         \* maximum lookup lag of the target
    SettleDelay,    \* wait after SentAt before verifying
    Timeout,        \* a request is processed (or never) before SentAt + Timeout
    LeaseTTL,       \* lease duration
    MaxTime,        \* clock bound for model checking
    MaxClaims,      \* bound on claims and takeovers (lease fences)
    None            \* model value

ASSUME Timeout >= 1 /\ Timeout <= SettleDelay /\ LeaseTTL >= 1

VARIABLES
    clock,
    mech,       \* the target's create mechanism (chosen initially)
    recs,       \* creation times of target records carrying our marker
    reqSeen,    \* request_id: the provider has seen this intent's id
    ist,        \* intent state
    ifence,     \* intent fence (lease fence of its last SENDING mark)
    isent,      \* intent SentAt
    inext,      \* intent NextAttemptAt
    imiss,      \* lookup-only: one spaced lookup miss recorded
    link,       \* index into recs of the linked target record, 0 if none
    shadow,     \* "none" or "written": link shadow from the create
    lease,      \* the entity's work-queue row
    pc,         \* per worker
    wfence,     \* per worker: fence of the lease it believes it holds
    resp,       \* per worker: response being recorded
    respRec,    \* per worker: record index in an "ok" response
    vres,       \* per worker: verification read result
    net,        \* the request in flight to the provider
    fenceOK     \* history: every committed store write carried the current fence

vars == <<clock, mech, recs, reqSeen, ist, ifence, isent, inext, imiss, link, shadow,
          lease, pc, wfence, resp, respRec, vres, net, fenceOK>>
intentVars == <<ist, ifence, isent, inext, imiss, link, shadow>>
workerVars == <<pc, wfence, resp, respRec, vres>>

States == {"PLANNED", "SENDING", "UNKNOWN", "APPLIED"}
PCs == {"idle", "fold", "hold", "wait", "outcome", "vcommit"}

TypeOK ==
    /\ clock \in 0..MaxTime
    /\ mech \in Mechanisms
    /\ ist \in States
    /\ link \in 0..Len(recs)
    /\ shadow \in {"none", "written"}
    /\ pc \in [Workers -> PCs]
    /\ resp \in [Workers -> {"none", "ok", "uncertain", "retry"}]
    /\ lease.owner \in Workers \cup {None}

(* The store's fence check: w's lease is the current one. *)
Holds(w) == lease.owner = w /\ wfence[w] = lease.fence

(* A committed store write by w, checked for FencedWritesOnly. *)
Wrote(w) == fenceOK' = (fenceOK /\ lease.owner = w /\ wfence[w] = lease.fence)

(* The worker ends its turn and forgets its per-turn state. *)
Stop(w) ==
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ wfence' = [wfence EXCEPT ![w] = 0]
    /\ resp' = [resp EXCEPT ![w] = "none"]
    /\ respRec' = [respRec EXCEPT ![w] = 0]
    /\ vres' = [vres EXCEPT ![w] = 0]

(* A fenced write: rejected, nothing changes, the worker stops its turn. *)
Fenced(w) ==
    /\ Stop(w)
    /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, lease, net, fenceOK>>

Init ==
    /\ clock = 0
    /\ mech \in Mechanisms
    /\ recs = <<>>
    /\ reqSeen = FALSE
    /\ ist = "PLANNED" /\ ifence = 0 /\ isent = 0 /\ inext = 0 /\ imiss = 0
    /\ link = 0 /\ shadow = "none"
    /\ lease = [owner |-> None, fence |-> 0, expires |-> 0, queued |-> TRUE, due |-> 0]
    /\ pc = [w \in Workers |-> "idle"]
    /\ wfence = [w \in Workers |-> 0]
    /\ resp = [w \in Workers |-> "none"]
    /\ respRec = [w \in Workers |-> 0]
    /\ vres = [w \in Workers |-> 0]
    /\ net = [active |-> FALSE, sent |-> 0, from |-> None, fence |-> 0]
    /\ fenceOK = TRUE

(* Time passes. A request in flight is processed before SentAt + Timeout. *)
Tick ==
    /\ clock < MaxTime
    /\ ~net.active \/ clock + 1 < net.sent + Timeout
    /\ clock' = clock + 1
    /\ UNCHANGED <<mech, recs, reqSeen, intentVars, lease, workerVars, net, fenceOK>>

(* Claim a due entity, or take over an expired lease with a new fence. *)
Claim(w) ==
    /\ pc[w] = "idle"
    /\ lease.fence < MaxClaims
    /\ \/ lease.owner = None /\ lease.queued /\ lease.due <= clock
       \/ lease.owner # None /\ lease.expires <= clock
    /\ lease' = [owner |-> w, fence |-> lease.fence + 1, expires |-> clock + LeaseTTL, queued |-> FALSE, due |-> 0]
    /\ wfence' = [wfence EXCEPT ![w] = lease.fence + 1]
    /\ pc' = [pc EXCEPT ![w] = "fold"]
    /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, resp, respRec, vres, net, fenceOK>>

(* Renewal extends a lease the worker still holds (also an expired one   *)
(* nobody has reclaimed).                                                 *)
Renew(w) ==
    /\ pc[w] # "idle"
    /\ Holds(w)
    /\ lease' = [lease EXCEPT !.expires = clock + LeaseTTL]
    /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, workerVars, net, fenceOK>>

(* The fold: an intent left SENDING by an earlier lease holder becomes    *)
(* UNKNOWN, to be verified after its settle delay.                        *)
Fold(w) ==
    /\ pc[w] = "fold"
    /\ IF Holds(w)
       THEN /\ IF ist = "SENDING" /\ ifence < wfence[w]
               THEN /\ ist' = "UNKNOWN" /\ ifence' = wfence[w]
                    /\ inext' = isent + SettleDelay /\ imiss' = 0
               ELSE UNCHANGED <<ist, ifence, inext, imiss>>
            /\ pc' = [pc EXCEPT ![w] = "hold"]
            /\ Wrote(w)
            /\ UNCHANGED <<clock, mech, recs, reqSeen, isent, link, shadow, lease, wfence, resp, respRec, vres, net>>
       ELSE Fenced(w)

(* Mark SENDING (committed before the request), then send. *)
Send(w) ==
    /\ pc[w] = "hold"
    /\ ist = "PLANNED" /\ inext <= clock
    /\ IF Holds(w)
       THEN /\ ist' = "SENDING" /\ ifence' = wfence[w] /\ isent' = clock /\ imiss' = 0
            /\ net' = [active |-> TRUE, sent |-> clock, from |-> w, fence |-> wfence[w]]
            /\ pc' = [pc EXCEPT ![w] = "wait"]
            /\ Wrote(w)
            /\ UNCHANGED <<clock, mech, recs, reqSeen, inext, link, shadow, lease, wfence, resp, respRec, vres>>
       ELSE Fenced(w)

(* The provider processes the request: applied or not, response delivered  *)
(* or lost. A response reaches only the turn that sent it.                 *)
Process ==
    /\ net.active
    /\ \E applied \in BOOLEAN, r \in {"ok", "uncertain", "retry"}:
        /\ applied => r \in {"ok", "uncertain"}
        /\ ~applied => r \in {"retry", "uncertain"}
        /\ LET new == CASE mech = "upsert"     -> Len(recs) = 0
                        [] mech = "request_id" -> ~reqSeen
                        [] mech = "lookup"     -> TRUE
               idx == IF new THEN Len(recs) + 1 ELSE 1
               w == net.from
               delivered == pc[w] = "wait" /\ wfence[w] = net.fence
           IN /\ recs' = IF applied /\ new THEN Append(recs, clock) ELSE recs
              /\ reqSeen' = (reqSeen \/ (applied /\ mech = "request_id"))
              /\ IF delivered
                 THEN /\ pc' = [pc EXCEPT ![w] = "outcome"]
                      /\ resp' = [resp EXCEPT ![w] = r]
                      /\ respRec' = [respRec EXCEPT ![w] = idx]
                 ELSE UNCHANGED <<pc, resp, respRec>>
    /\ net' = [net EXCEPT !.active = FALSE]
    /\ UNCHANGED <<clock, mech, intentVars, lease, wfence, vres, fenceOK>>

(* The client gives up (request timeout); the provider may still apply.  *)
GiveUp(w) ==
    /\ pc[w] = "wait"
    /\ pc' = [pc EXCEPT ![w] = "outcome"]
    /\ resp' = [resp EXCEPT ![w] = "uncertain"]
    /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, lease, wfence, respRec, vres, net, fenceOK>>

(* Record the send outcome (table 11.1). *)
Outcome(w) ==
    /\ pc[w] = "outcome"
    /\ IF Holds(w)
       THEN /\ CASE resp[w] = "ok" ->
                    /\ ist' = "APPLIED" /\ link' = respRec[w] /\ shadow' = "written"
                    /\ UNCHANGED <<inext, imiss>>
                 [] resp[w] = "uncertain" ->
                    /\ ist' = "UNKNOWN" /\ inext' = isent + SettleDelay /\ imiss' = 0
                    /\ UNCHANGED <<link, shadow>>
                 [] resp[w] = "retry" ->
                    /\ ist' = "PLANNED" /\ inext' = clock + 1
                    /\ UNCHANGED <<imiss, link, shadow>>
            /\ pc' = [pc EXCEPT ![w] = "hold"]
            /\ resp' = [resp EXCEPT ![w] = "none"]
            /\ respRec' = [respRec EXCEPT ![w] = 0]
            /\ Wrote(w)
            /\ UNCHANGED <<clock, mech, recs, reqSeen, ifence, isent, lease, wfence, vres, net>>
       ELSE Fenced(w)

(* Verification read of an UNKNOWN create: LookupByIdentity. A record at   *)
(* least MaxLag old is always found; a younger one may or may not be.     *)
(* vres: a record index, 0 for an empty result, -1 for a read error.      *)
VerifyRead(w) ==
    /\ pc[w] = "hold"
    /\ ist = "UNKNOWN" /\ inext <= clock
    /\ LET settled == {i \in 1..Len(recs): clock - recs[i] >= MaxLag}
       IN \E v \in {-1, 0} \cup 1..Len(recs):
            /\ v = 0 => settled = {}
            /\ vres' = [vres EXCEPT ![w] = v]
    /\ pc' = [pc EXCEPT ![w] = "vcommit"]
    /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, lease, wfence, resp, respRec, net, fenceOK>>

(* Record the verification outcome. Read errors keep UNKNOWN; an empty     *)
(* lookup resends, except lookup-only mode needs two empty lookups spaced  *)
(* by the settle delay.                                                    *)
VerifyCommit(w) ==
    /\ pc[w] = "vcommit"
    /\ IF Holds(w)
       THEN /\ CASE vres[w] = -1 ->
                    /\ inext' = clock + 1
                    /\ UNCHANGED <<ist, imiss, link, shadow>>
                 [] vres[w] > 0 ->
                    /\ ist' = "APPLIED" /\ link' = vres[w] /\ shadow' = "written"
                    /\ UNCHANGED <<inext, imiss>>
                 [] vres[w] = 0 /\ mech = "lookup" /\ imiss = 0 ->
                    /\ imiss' = 1 /\ inext' = clock + SettleDelay
                    /\ UNCHANGED <<ist, link, shadow>>
                 [] OTHER ->
                    /\ ist' = "PLANNED" /\ inext' = clock
                    /\ UNCHANGED <<imiss, link, shadow>>
            /\ pc' = [pc EXCEPT ![w] = "hold"]
            /\ vres' = [vres EXCEPT ![w] = 0]
            /\ Wrote(w)
            /\ UNCHANGED <<clock, mech, recs, reqSeen, ifence, isent, lease, wfence, resp, respRec, net>>
       ELSE Fenced(w)

(* Release: the entity is due again at the intent's next attempt unless   *)
(* the intent is terminal.                                                *)
Release(w) ==
    /\ pc[w] = "hold"
    /\ IF Holds(w)
       THEN /\ lease' = [owner |-> None, fence |-> lease.fence, expires |-> 0,
                         queued |-> ist # "APPLIED", due |-> inext]
            /\ Stop(w)
            /\ Wrote(w)
            /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, net>>
       ELSE Fenced(w)

(* A worker dies at any point; its lease runs until expiry. *)
Crash(w) ==
    /\ pc[w] # "idle"
    /\ Stop(w)
    /\ UNCHANGED <<clock, mech, recs, reqSeen, intentVars, lease, net, fenceOK>>

Next ==
    \/ Tick
    \/ Process
    \/ \E w \in Workers:
        \/ Claim(w) \/ Renew(w) \/ Fold(w) \/ Send(w) \/ GiveUp(w) \/ Outcome(w)
        \/ VerifyRead(w) \/ VerifyCommit(w) \/ Release(w) \/ Crash(w)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
(* Invariants *)

(* At most one target record carries the entity's identity marker. *)
NoDuplicateCreate == Len(recs) <= 1

(* A non-terminal intent always has a worker on it or a queued entity, and *)
(* an APPLIED create is linked to a record that exists.                    *)
NoLostIntent ==
    /\ ist # "APPLIED" => (lease.owner # None \/ lease.queued)
    /\ ist = "APPLIED" => link \in 1..Len(recs)
    /\ net.active => ist \in {"SENDING", "UNKNOWN"}

(* Link and shadow reflect only verified outcomes: nothing is written into *)
(* the shadow while the create's outcome is unknown.                      *)
ShadowNotAheadOfUnverified ==
    (link # 0 \/ shadow # "none") => (ist = "APPLIED" /\ link \in 1..Len(recs))

(* Every committed store write carried the current lease fence and owner. *)
FencedWritesOnly ==
    /\ fenceOK
    /\ ifence <= lease.fence

Symmetry == Permutations(Workers)

=============================================================================
