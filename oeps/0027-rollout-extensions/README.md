# OEP-0027: Rollout extensions — pairs, splits, targeted rollback, windows, cross-cluster progression, capacity loss

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
- [Terminology](#terminology)
- [Goals and Non-Goals](#goals-and-non-goals)
- [Proposal 1: prefill and decode as a pair](#proposal-1-prefill-and-decode-as-a-pair)
- [Proposal 2: long-lived two-revision serving](#proposal-2-long-lived-two-revision-serving)
- [Proposal 3: rollback to any retained revision](#proposal-3-rollback-to-any-retained-revision)
- [Proposal 4: rollout windows](#proposal-4-rollout-windows)
- [Proposal 5: cross-cluster progression](#proposal-5-cross-cluster-progression)
- [Proposal 6: capacity loss mid-roll](#proposal-6-capacity-loss-mid-roll)
- [API changes](#api-changes)
- [Ordering and dependencies](#ordering-and-dependencies)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** Six things operators ask a rollout to do that `spec.rollout` cannot
say today. Each becomes one field, or one member of an existing one-of, on an
object that already exists. None adds a CRD. None lets the controller pick a
strategy the user did not write: every extension either moves information
earlier (a token, a condition) or adds a switch whose absence is exactly today's
behavior. Five of the six change nothing in the workload engine; the one that
does is named. Each claim is checked against the Instance state machine and
the recorded engine behaviour.

| # | Name | The one field | Engine change | Tests |
|---|---|---|---|---|
| 1 | Prefill and decode as a pair | `spec.rollout.groups[].paired: true` | **Yes** — two denials in the pairing gate (coordination side); the Instance state machine is untouched | a KIND test; the engine's replay driver runs one Component, so it cannot reach a pair |
| 2 | Long-lived two-revision serving | `spec.rollout.groups[].split: {capacity, traffic}` (fourth one-of member) | No — an Instance held by the partition already rests at `Ready` and defers the update; only the rule that chooses the held Instances changes | a replay scenario that holds two Instances for 30 days; a KIND test |
| 3 | Rollback to any retained revision | `ome.io/rollout-rollback: <revision-name>` (existing annotation takes a value) | No — the IR controller already takes a named ControllerRevision of the IR as the roll target (`inferencereplica/reconciler.go`) | replay scenarios of a rollback under each update strategy, and a new one that goes back two revisions; a KIND test |
| 4 | Rollout windows | `spec.rollout.window` and `RolloutPolicy.spec.window` (one type, two homes) | No — the engine sees `spec.paused`, an input it already handles | unit tests and an envtest on a fake clock; a KIND test; the engine's recorded behaviour does not change |
| 5 | Cross-cluster progression | `spec.placement.rollout: {order, soak, onFailure}` (hub only) | No — members run an ordinary derived ISVC that is paused or not | a multi-cluster envtest; a multi-cluster KIND test |
| 6 | Capacity loss mid-roll | `spec.rollout.groups[].onCapacityLoss: {action, threshold}` plus a derived condition | No — condition derived from IR rows; `Hold` is a run-level gate, never a hold token | a replay scenario that loses three surge targets; an envtest; a KIND test that stops a node |

## Motivation

Each paragraph states a problem in today's behaviour and the defect behind it.
*Fixed independently of this OEP* marks a defect whose fix does not depend on
this OEP.

**1. A prefill/decode rollout can serve mixed revisions.** Every engine pod can
reach decoders through the stable Service `<isvc>-decoder`, whose selector is
isvc + component + managed-by — every revision (`components/base.go`).
OEP-0007.1 designed `OME_<PEER>_REVISION_ENDPOINT` so blue-green pods talk only
to same-revision peers. OME emits it when the service declares rollout groups: a
pod of the new revision gets the peer's new revision, and every other pod gets
the peer's last fully rolled revision (`inferencereplica/peer_revisions.go`,
`omenative/coordination/discovery.go`). A runtime that reads only
`OME_<PEER>_ENDPOINT` still serves mixed pairs for the whole roll. The pairing
gates act only while the operator's `pairingProtocol` token changes. Outside a
token change the only ordering is the operator's
`lifecycle.prefillDecodeRoll.firstSide`, which makes a batch's engines wait for
that batch's new decoders; nothing keeps old decoders until the old engines are
gone. The `GroupBlueGreen` doc's "flips traffic atomically" (`rollout_types.go`)
describes the external hop at best. The doc correction is independent; the
ordering is Proposal 1, because only a run-level token changes on every roll.

**2. A canary cannot rest at 50% as a steady state.** A canary must end: its
last step must be `traffic: 100` (`pkg/validation/canary.go`), and a manual step
is a hold with no clock inside a run that stays open. The IR itself rests well.
A canary held at its partition reads `Ready=True / Staged`
(`inferencereplica/status.go`), and the canary sizes each step from the
replica's live `spec.replicas`, so the share survives a scale-out. What is
missing is a progression that is *meant* to stay: while the run is open, any
`spec.rollout` edit is inert as `RolloutPlanDrift`, and a third revision can
leave rows of both older revisions held.

**3. Rollback can only reach the pre-canary stable, only while the canary is
armed.** `ome.io/rollout-rollback` is a boolean at admission
(`pkg/validation/traffic_annotations.go`) and the executor accepts only `"true"`
(`canary/promotion.go`); blueGreen and rollingUpdate groups have no rollback
verb. Yet the IR primitive takes the name of any ControllerRevision the IR
controls (`inferencereplica_types.go`), and the Instance state machine already
handles a rollback target being set or cleared. Only the chooser is missing.

**4. Nothing keeps a rollout out of business hours.** The only hold is the
user's `ome.io/rollout-paused` annotation, set and cleared by hand or by a
CronJob that then fights a human unpause.

**5. A spec change on a hub ISVC reaches every member in one loop.** The
placement controller writes the new spec to every connected home in one pass
(`placement/planned_member.go`); nothing reads a member's run outcome first. The
manual verbs are stripped from derived copies (`placement/constants.go`) and the
hub warns that a placed manual gate can only be advanced on each member
(`rolloutpreflight.go`). Worse: `ome.io/rollout-paused` is *not* stripped, and
the hub stamps a derived copy's annotations with `mergeOwnedKeys`, which
overlays keys and never deletes (`placement/controller.go`) — a pause set on the
hub cannot be cleared from the hub. *Fixed independently of this OEP*, and a
prerequisite for Proposal 5.

**6. When surge targets lose their nodes, the run cannot tell loss from slow
model load.** The canary sees fewer ready canary Instances than the step asks
for, and fails when `readyTimeout` passes with no further Instance serving
(`canary/reconciler.go`). Its status records the hold, the capacity progress
and, on failure, the reason `CapacityTimeout`; in the Terminating shape the pods
add `PodForceDeleted` events. None of these says that the targets were lost with
their nodes.

## Terminology

Each term is defined once; the consequence is part of the definition.

- **Component / Instance / IR**: a serving role (`engine` = prefill in a PD
  topology, `decoder`, `router`), materialized as one InferenceReplica (IR)
  whose reconciler owns its pods; an Instance is one replica — a pod or a gang —
  with one row in the IR's status and one copy of the Instance state machine.
- **Revision / retained revision**: one ControllerRevision per Component, a hash
  of that Component's own pod template; retained = in the live set (current,
  update, every row's running/target, `workload/revision/revision.go`) or among
  the newest N under the configured limit (`inferencereplica/retention.go`).
- **Group / progression / run**: one `spec.rollout.groups[]` entry and its
  one-of `canary | blueGreen | rollingUpdate` (OEP-0017); a run is the pinned
  execution of the plan for one target set, opened by `openRun`
  (`rolloutrun.go`), closed `Completed | RolledBack | Superseded`
  (`rollout_run_types.go`).
- **Step boundary**: where an in-flight operation finishes its current step
  (`Surge`, `SurgeDrain`, `InPlace`, `Drain`, …). A pause acts at the boundary,
  never inside a step (`workload/holds/doc.go`): a hold set at 04:59 lets a step
  begun at 04:58 finish after 05:00.
- **Hold token**: the short string an external authority writes on
  `Operation.Waiting` (`Paused`, `NodeUnknown`, `Unschedulable`, quota,
  PodGroup, source-unrouted and others). Most of them, the first five included,
  park the InstanceReadyTimeout (`externalHoldTokens`, `types/scheduling.go`);
  the source-unrouted token does not. A row with a token starts no new operation
  — which is why Proposal 6 must not use one.
- **Gate**: a read-only check before one Instance's update starts, and again
  before a surge's old pod leaves service; a denial is the state-machine event
  `gate.deny` with one of seven names
  (`Plan, Pairing, Ratio, Sequential, Budget, RetryBlock, Held`).
- **Pairing protocol / pair / cohort**: the operator's opaque token
  `spec.rollout.pairingProtocol` (`rollout_types.go`), folded into engine and
  decoder revision hashes and stamped on pods (`inferencereplica_types.go`;
  `projector.go`). A pair is one engine and one decoder that may serve a request
  together; a cohort is the set of pods carrying the same token — today "same
  operator token", after Proposal 1 "same run".
- **Split**: two revisions of one group serving side by side as a steady state
  with a fixed capacity share and traffic weight; no ladder ends it.
- **Sticky reject**: the hash a rollback refused, kept so clearing the
  annotation never retries it (`canary/holds.go`).
- **Window**: a daily wall-clock interval in a named IANA zone, on named days,
  inside which a rollout may *advance*; outside it nothing new starts.
- **Hub / member / derived ISVC**: the control-plane cluster running the
  placement controller; a workload cluster registered as a `WorkloadCluster`;
  the copy of the hub ISVC the hub writes onto a member (`placement/derive.go`),
  an ordinary ISVC to that member (OEP-0018).
- **Rollout-control field**: an IR spec field the composer (the ISVC controller
  steering a rollout) may write — `pacing.partition`,
  `pacing.rollbackToRevision`, `paused`, `pauseMode`, `pairingProtocol`
  (OEP-0026 §4). Every IR write below is to one of these.

## Goals and Non-Goals

Goals: the six Summary rows, each with semantics an engineer can implement
without asking, each covered by the kind of test that can reach it.

Non-goals: **reloadable rollout config and image pre-pull**, which this OEP
leaves out. **No strategy inference** — the controller never derives a
progression, window, order or hold the user did not write; every default is
"what happens today". **No new CRD, no new annotation key.** **No cross-cluster
traffic weighting** — `TrafficMap` weights homes from admitted capacity and
lists per-revision canary weights as a non-goal (OEP-0025, Non-Goals); Proposal
5 sequences runs, it does not steer requests. **No merged reconciler and no
general group sequencer** — OEP-0017's open item and OEP-0017.3 respectively.

## Proposal 1: prefill and decode as a pair

### What happens today

Motivation 1, plus the gate. `CheckPairing` runs right after the plan check in
the gate stack (`coordination/gate_eval.go`) but is inactive unless the group
spans engine and decoder, the token is non-empty, and some serving Instance runs
a *different* non-empty token (`pairing.go`). Active, it promises that **at
least one** pairable pair remains, and a drain-first or in-place step must also
keep desired minus maxUnavailable Instances paired (`pairableMinimumOf`) — a
floor, not a fence. The stable Service never filters on the token
(`components/base.go`). While the token changes, an old pod stays in service
until the other side serves a pod of the new protocol (`EvaluatePairingDrain`,
`pairing_drain.go`); otherwise it drains as soon as **its own** replacement is
Ready. The canary's secondary gate holds only the *external* weight
(`canary/dispatch.go`).

### The change

**Field.** `spec.rollout.groups[].paired: true` (bool, default false).
Admission: components exactly `[engine, decoder]`, as the pairing-protocol rule
already requires both roles in one group (`pkg/validation/coordination.go`);
progression `blueGreen` or `canary`; rejected on `rollingUpdate`, whose
definition is mixed revisions (`rollout_types.go`).

**Cohort token.** At run open (`openRun`, `rolloutrun.go`) the controller
computes `cohort = digest(pairingProtocol, engineTargetHash, decoderTargetHash)`
and projects it as `IR.spec.pairingProtocol` on both Components in place of the
bare operator token (`projector.go`); the operator token is folded in, so its
equality contract survives. The token already enters both hashes and pod labels
(`inferencereplica_types.go`), and `CheckPairing` activates because a non-empty
token is changing (`pairing.go`). Cost, stated plainly: an engine-only image
change re-mints the decoder revision too, because the decoder's hash now carries
a token derived from the engine's target. That is what "one unit" means, and why
`paired` is opt-in.

**Data-path pin.** Coordination ensures one Service per (peer, cohort),
`<isvc>-<peer>-pair-<cohort>`, built like the per-revision Service
(`services.go`) but selected by component + `ome.io/pairing-protocol`. The
render hook then names the cohort's Service in `OME_<PEER>_REVISION_ENDPOINT`,
in place of the peer revision's (`discovery.go`). The cohort is a run-level
value, so it is known at render time.

**Two denials**, inside `CheckPairing`'s step simulation (`pairing.go`), active
only when the group is `paired`: (a) *decoders in first* — deny an engine step
onto the new cohort while no new-cohort decoder is serving; (b) *decoders out
last* — deny a decoder step whose simulated outcome leaves the old cohort with
no serving decoder while any old-cohort engine serves. The gate evaluates at
operation start over the simulated step, so a denial lands before a surge, not
at its drain; the floor and the 1×1 escapes (`pairing.go`) stay. Timeline for
4+4 blueGreen: t0 decoder targets surge; t1 first new decoder Ready → engines
admitted; t2 engines move, each draining its own source; t3 the last old decoder
drains after the last old engine is gone.

**Completion** is run completion, which already requires both Components at
their pinned revisions (`rolloutrun.go`); with the cohort in the hash, "on
target" implies "paired". **Failure**: decoder v2 never Ready → rule (a) keeps
engines on the old cohort, group `Failed` (`state.go`), stable serving; a
decoder that fails *after* engines moved leaves a pair Service with no endpoints
— loud, not silently mispaired; the operator acts. **Pause/freeze** compose as
today (a denial is a `defer`, a pause a token). **Rollback**: canary rollback
re-targets both Components (`canary/dispatch.go`) to the closed run's stable
pair; blueGreen has no rollback verb (OEP-0017) and a spec revert mints a
**third** cohort — Proposal 3 gives it a verb. **Scale**: the group's surge
budget applies; `maintainRatio` bounds skew, not total (`rollout_types.go`).
**Spec change** closes the run `Superseded`; the next run mints a new cohort.

### Engine impact

The Instance state machine sees a gate verdict and env vars; its scope is one
Instance of one Component. Rules (a) and (b) are new *reasons* for the existing
event `gate.deny[Pairing]`, which already defers the update in every state it
applies to, so the Instance state machine does not change. The coordination
layer gains the two guards in `pairing.go`; that is the engine change the
Summary names.

### Tests

- **Today:** the blueGreen KIND tests for "traffic stays on v1 until all v2
  serving" and "atomic flip" are pending, so no test covers the window.
- **KIND:** PD blueGreen `[engine, decoder]`, `paired: true`, both images
  bumped. `Consistently`: every serving engine's `OME_DECODER_REVISION_ENDPOINT`
  Service selects only its cohort's decoders, and no old-cohort engine serves
  after the last old-cohort decoder is gone; `Eventually`: run `Completed`. A
  second test: decoder v2 image broken → engines never move, group `Failed`.
- **Replay:** unreachable — the engine's replay driver runs one owner and one
  Component (`workload/replay/driver.go`) and renders no peer env. Seeding a
  peer IR's `instanceStatuses` would make (a)/(b) replayable — Open Question 5.

### Alternatives rejected

Pin by operator token alone: the gate stays a floor and the Service
revision-blind, so mismatched pairs remain. Decoders first as two ordered
groups: one-way mixing for the decoder roll plus soak, twice the wall clock,
correct only with backward-compatible decoders — today's recipe (OEP-0007.1),
still available.

### Risks

Double surge: both Components surge under the 25% default
(`coordination/status.go`) and no new engine serves until a new decoder does, so
peak is old + new of both sets for the pin window.

## Proposal 2: long-lived two-revision serving

### What happens today

A canary must end: the last step must be `traffic: 100`, and `capacity: 100%`
when capacity is a percentage (`pkg/validation/canary.go`); a manual step is a
hold with no clock (`canary/promotion.go`). Held rows carry nothing — no
Operation, deadline or token, and no `RolloutHold` unless a held Instance
carries a failed attempt toward the target (`workload/plan_decision.go`;
`workload/pass_update.go`). Any `spec.rollout` edit is inert as
`RolloutPlanDrift` until repin (`rolloutrun.go`), and on the next spec change a
fresh run keeps the *original* stable while the held rows are the lowest-indexed
rows not on the target, regardless of revision (`query.PartitionHeldIndices`,
`workload/query/partition.go`), so v1 and v2 rows may both be held while traffic
names only v3 and v1.

### The change

**Field.** `split: {capacity: <IntOrString>, traffic: <0..100>}` as a fourth
member of the group one-of (`rollout_types.go`, the count-≤-1 rule gains a
term). Same meanings as a canary step (`rollout_types.go`): `capacity` is the
share of the group's replicas on the target revision, `traffic` the
service-level weight for it. No ladder, pause or analysis. Admission: `traffic`
below 100 allowed; `maintainRatio` allowed on multi-Component splits; `soak`
rejected (nothing follows a resting group). `RolloutPolicy` is unchanged in v1 —
its exactly-one rule (`rolloutpolicy_types.go`) would need a fourth arm, a
second change (Open Question 2).

**Semantics and completion.** A split is a canary with one step and no end: the
dispatcher stamps the partition for `capacity` exactly as `StepPartition` does
(`canary/effective.go`) and writes `traffic` into
`status.components[c].traffic[]`; the group rests `Staged`, a terminal resting
phase (`coordination_types.go`; `state.go`); the run closes `Completed` when it
does — the branch exists (`rolloutrun.go`) and the outcome doc names it
(`rollout_run_types.go`). A split is therefore *never in flight*:
`RolloutPlanReady=True/NoActiveRun`, IR `Ready=True/Staged`, and spec edits take
effect on the next run instead of parking as drift.

**Ends.** (1) Remove `split`, or set `capacity: 100%, traffic: 100` → the group
is plain blueGreen, converges, the old revision drains. (2) A third revision →
the run reopens with pinned stable v1, target v3: v2 rows roll to v3, v1 rows
stay held. (2) requires **hold-by-revision**: `query.PartitionHeldIndices`
prefers stable-revision rows for the held set, then lowest index. Without it a
split silently becomes a three-revision serve.

**Failure**: target pods never Ready → the group is `Surging`, not `Staged`; the
run stays open and `readyTimeout` parks it `Failed` as any blueGreen. **Pause**
holds partition changes at the boundary. **Rollback**: `split` never arms the
sticky reject or writes `rollbackToRevision`; "rollback" is `traffic: 0` or
removing the field. **Scale**: the partition is recomputed from live
`ir.spec.replicas`, as a canary step's is, so the share survives an HPA
scale-out. **Spec change** on the target side is end (2).

### Engine impact

No new state, no new token: a held row has no Operation, so nothing parks. A
`Ready` Instance already defers on a partition change and ignores a pause. Those
two rules are the whole steady state, so the Instance state machine does not
change. Hold-by-revision changes *which* rows are held, not what a held row
does: a `Ready` Instance still defers on a partition change and on a revision
change. One change
sits outside the state machine: hold-by-revision in
`query.PartitionHeldIndices`.

### Tests

- **Replay:** a scenario through the engine's replay driver with replicas 4,
  partition 2, image v1. The revision changes to v2, the pods of Instances 2 and
  3 turn ready, and the clock advances 720h. Assert rows 0,1 `Ready` on v1 with
  `Operation == nil`, rows 2,3 `Ready` on v2, no `RolloutHold`, no
  `DeadlineExceeded` (`escalation/deadline.go`). A companion for
  hold-by-revision: then v3 — the held rows are the v1 rows.
- **KIND:** 4×v1 → `split {50%, 50}` + v2 → 2/2 Ready by revision label, traffic
  50/50, IR `Ready=True/Staged`, `RolloutRunClosed … Completed`, `Consistently`
  unchanged; bump v3 → v1 rows held, v2→v3; drop `split` → all v3, v1
  per-revision Service gone.

### Alternatives rejected

`pause: {indefinite: true}` on a step keeps the run pinned forever and the third
revision undefined. Two ISVCs behind one gateway: two uncoordinated rollouts,
two model caches. OEP-0026 referenced IRs are the long-term home ("not a canary
that ends", OEP-0026 Motivation); `split` ships now on partition + Staged +
per-revision Services and becomes two refs with per-ref weights later (OEP-0026
Phase 4).

### Risks

`split` divides the *same* replicas (`effective.go`), so an equal-quality A/B
needs more replicas; one HPA averages both arms; PD arms need one
`pairingProtocol`, or Proposal 1's cohort per arm.

## Proposal 3: rollback to any retained revision

### What happens today

The target is always the pre-canary stable `cs.StableRevisionHash`
(`canary/reconciler.go`); the dispatcher resolves its CR name by hash and writes
`spec.pacing.rollbackToRevision` on every group Component
(`canary/dispatch.go`). When that CR has been collected, the canary stops as
`Failed` with reason `StableRevisionMissing`. The IR controller reports the spec
target as `UpdateRevision`, then, if the named CR exists and is the IR's own,
passes that CR as the roll target to the engine
(`inferencereplica/reconciler.go`); a missing CR falls through to the spec, and
one the IR does not control raises `RollbackRevisionForeign` and is ignored.
`CurrentRevision` is promoted only toward the **spec** target
(`inferencereplica/convert.go`), so a pinned IR reads
`current=<pre-roll>, update=Y, instances running X`. Capacity gating is not a
separate path: the pinned CR is a different target in `planUpdateSelection`
(`plan_decision.go`), so budgets, the coordination gate, quota and
InstanceReadyTimeout all apply. Nothing keeps a CR *because* it is a rollback
target.

### The change

**Field.** The existing annotation `ome.io/rollout-rollback` takes a value:
`"true"` keeps today's meaning; `<revision-name>` names the ControllerRevision
to pin to and is valid **without** an armed canary — so blueGreen and
rollingUpdate groups, and "rollback after promote", are covered. Admission
widens `kindBool` to `bool | revision-name` (the promote precedent,
`validation/traffic_annotations.go`); shape only. At reconcile: X must exist in
this Component's retained list (`stableRevisionName`'s selector, `dispatch.go`),
X ≠ the sticky rejected hash, X ≠ the current target; a failure emits a Warning
`RollbackRejected` and consumes the annotation (`promotion.go`), so it never
loops silently.

**Semantics.** Pinned-until-spec-moves, generalized from today: the controller
writes `rollbackToRevision = X` on every group Component's IR, records
`rejected = Y` as the sticky reject, and closes the run `RolledBack` with each
Component's `stableRevision = X` (`rollout_run_types.go`; no new status field).
`UpdateRevision` keeps saying Y. The pin releases only when the spec's template
changes to something ≠ Y (`canary/holds.go` does this for the canary case); a
spec revert *to X* lifts the pin with nothing to move. **Multi-Component
groups**: one value, resolved for the primary; a secondary's X is the same run's
`targetRevisions[]` pair when X was a run target; otherwise `RollbackRejected`
rather than a guess.

**Completion**: `RollingBack` until every non-X pod is gone, then `RolledBack`
(`canary/reconciler.go`). **Failure**: X's image gone → ImagePullBackOff →
`Failed` row as any forward roll. **Pause** and **freeze** hold the revert at
the boundary (a revert is an Update). **Window** (Proposal 4) never gates it.
**Scale** during the pin: new rows are created on X. **Spec change**: any
template ≠ Y lifts the pin. **Retention**: X joins `LiveRevisionNames` while
`pacing.rollbackToRevision` names it, closing the window between the write and
the first Instance moving.

### Engine impact

Target selection in the IR controller only; the engine takes a
`*ControllerRevision` and does not know it is older. The Instance state machine
already handles a rollback target in every state. A `Ready` Instance starts an
update by its strategy: surge, in-place or drain. An Instance mid-surge unwinds,
and one draining its surge source defers. An Instance updating in place or
draining retargets. An empty or pending Instance ignores the target. ISVC-side
work only: `stableRevisionName` accepts any name; `stickyRejectHashes`,
`divergedMember`, `retargeted` (`rolloutrun/observe.go`; `rolloutrun.go`) treat
"pinned to X while spec says Y" as a hold for non-canary groups too.

### Tests

- **Replay:** scenarios already roll v1→v2 and back to v1 under each update
  strategy: surge, in-place and recreate. A new one rolls v1→v2→v3 and then sets
  the rollback target to v1 — the pin is by CR identity, not "previous". A unit
  test of revision retention goes with it.
- **KIND:** extend the rollback test that goes A→B→C→rollback→A with
  A→B(complete)→C(complete)→`rollout-rollback: <A>` under
  `ome.io/revision-history-limit ≥ 2`.

### Alternatives rejected

A field `spec.rollout.rollbackTo` is a pin that stays in spec after the revert.
A CLI or GitOps re-apply of the old template mints a *new* CR and runs a forward
roll — no sticky reject, no identity, no immediate traffic cut; fine as sugar
over the primitive.

### Risks

X incompatible with today's runtime or BaseModel — the CR payload is a pod
template only; nothing re-validates it (Open Question 3).

## Proposal 4: rollout windows

### What happens today

One verb, `ome.io/rollout-paused: "true" | "freeze"`
(`pkg/constants/traffic_annotations.go`), parsed by `RolloutPauseState` and
projected onto the IR as `spec.paused` / `spec.pauseMode`
(`irprojector/projector.go`). Engine contract: no new operation or new step, and
an attempt in flight runs to its step boundary (`workload/types/plan.go`). One
exception: a paused prefill/decode group may still start an update that finishes
a batch it already began (`EvaluatePauseGate`, `coordination/gate_eval.go`). The
token parks the deadline (`escalation/deadline.go`). The canary layer under
pause keeps its step timers and clears its ready-timeout clock, and its pause
gate also blocks the rollback verb (`canary/reconciler.go`). The ISVC reconciler
has an injected clock that feeds the run layer and the canary
(`inferenceservice/controller.go`); coordination still defaults to `time.Now()`
(`coordination/reconciler.go`).

### The change

**Field.** One type, two homes:

```yaml
window: { start: "02:00", end: "05:00", timezone: "UTC", days: [Mon, Tue, Wed, Thu] }
```

at `spec.rollout.window` on the ISVC and `spec.window` on `RolloutPolicy`. The
inline value outranks the ref, the rule the run model already reports as
`ShadowedPolicyRef` (`rollout_run_types.go`). The window is pinned into
`status.rollout.activeRun` at run open, so a mid-run policy edit surfaces as
`PolicyNewerThanRun` and does not move a live window. A window is behavior, not
shape, so it fits the policy's rule (`rolloutpolicy_types.go`); it is not under
`lifecycle`, which is per-Component and projected to the IR. Admission:
`start ≠ end`; `timezone` a required, loadable IANA name (no in-code default
zone); `days` non-empty when set (absent = every day); the window at least the
operator-configured minimum from the rollout block of the ConfigMap, so the hold
cannot flap. Midnight-crossing (`22:00`–`02:00`) is legal.

**Semantics.** The window gates **advancement only**: canary — opening the next
step (its traffic/capacity write) and the completion scale-down; blueGreen — the
cutover (traffic shift and drain start); rollingUpdate — starting the next
Instance's update. Each is what `ComponentPlan.Paused` withholds today plus what
the canary and coordination pause gates skip, so the mapping is free. A step
begun inside the window finishes outside it; repair continues; the window is
never a freeze. **User pause ORs**: either alone holds, both must clear; if the
user set `freeze`, freeze wins. **Rollback is never window-gated**:
`windowHold = closed && !rollbackRequested`, a rollback being requested when the
annotation is present or `CanaryStatus.RolledBackRevisionHash != ""`
(`canary/reconciler.go`). A window keeps *forward* risk out of business hours; a
rollback removes risk. A concurrent user pause still holds the revert.

**Status, clock, requeue.** Condition `RolloutWindowClosed=True`, reason
`OutsideWindow`, message with the next open instant (RFC3339, in the window's
zone); `rolloutPhase` stays `Paused` (`traffic_status_types.go`). Waiting is not
`Stalled`: the deadline is parked. A non-existent local time (spring-forward)
counts as open; an ambiguous one (fall-back) as its first occurrence. The ISVC
reconciler's injected clock feeds the run layer and the canary; the window needs
it to feed coordination's `obs.Now` too, so all three read one instant per pass.
`RequeueAfter = nextBoundary − now` joins the other requeue asks, of which the
soonest wins (`SoonestRequeue`, `inferenceservice/controller.go`);
`ConfigCacheTTL` is the safety resync.

**Which field is written.**
`InferenceReplica.spec.paused = userPaused || windowHold` in the projector
(`projector.go`); `pauseMode` from the user's value only. OEP-0026 classifies
both as rollout-control fields the composer writes on inline IRs (§3–4); the
user's annotation is never touched, so a human unpause and the window cannot
fight over one key. **Scale/spec change** while closed: scale-up creates proceed
(pause narrows creates to committed indices, `workload/reconcile.go`); a spec
change opens a run whose first step waits.

### Engine impact

None. The engine consumes one boolean and never learns why. A `Ready` Instance
ignores a pause, and an Instance mid-operation waits at its step boundary under
the pause token. The engine's recorded behaviour does not change, because
`Paused` is an input of the replay driver (`workload/replay/scenario.go`).

### Tests

- **Unit/envtest**, `clock.NewFakeClock`: a pure `windowState(spec, now)
  (open, next)` at boundaries, midnight-crossing, `days`, DST both directions, a
  non-UTC zone, `RequeueAfter` arithmetic.
- **KIND:** closed window → step 0 holds past its timer,
  `RolloutWindowClosed=True`, `ir.spec.paused=true`; open it → the step
  advances; a second test: rollback annotation while closed → the revert runs.

### Alternatives rejected

A CronJob toggling the annotation: two writers on the user's key, no status,
no pin. Argo sync windows gate manifest sync, not step advance — a canary
opened at 04:59 keeps stepping all day. A maintenance-window CRD: a third
object to bind; the policy already is the shared object.

### Risks

Clock skew: leader election means one writer; skew shifts the boundary by
seconds. A window shorter than a step is legal; the step finishes past the close.

## Proposal 5: cross-cluster progression

### What happens today

Motivation 5. Each member runs its own run; the hub lifts a bounded view into
`status.placement.candidates[].rollout` (`inference_service_status.go`;
`rolloutpreflight.go`) — run id, digests, `lastRun.outcome`, no phase — and only
when the groups reference a RolloutPolicy (`rolloutpreflight.go`). The
`Dispatcher` (`placement/dispatcher.go`) widens the initial candidate race in
Single mode; it is not a stagger.

### The change

**Field.** Hub-only, under the block that already holds hub-only knobs
(`placement_types.go`):

```yaml
spec:
  placement:
    mode: All
    rollout:
      order: [canary-cluster, eu-1, us-1, us-2]   # WorkloadCluster names; required
      soak: 10m                                   # optional; absent = no wait
      onFailure: Hold                             # only value in v1
```

`DeriveISVC` strips it with the rest of `spec.placement` (`derive.go`); members
never see a cluster list. Admission: mode `All` or `Split`; unique names; at
least one OMENative Component (a RawDeployment member honors no pause). Unlisted
homes roll last, lexically — a stated rule, not an inference.

**Mechanism.** The hub keeps writing the new spec to every home, as it does
today, and stamps `ome.io/rollout-paused: "true"` on every derived ISVC not yet
released, deleting the key on release. The derived object is hub-written, so
this is not the user's annotation; the user's hub value still copies through and
ORs. Members honor the key with clocks intact (`canary/reconciler.go`;
`coordination/state.go`). Prerequisites: (1) the hub deletes hub-owned keys it
no longer sets on a derived copy (the `mergeOwnedKeys` fix); (2) the lifted view
carries phase and the closed run's target digest, and is populated for inline
groups too.

**Completion per member** = `lastRun.outcome == Completed`, `activeRunID` empty,
and the closed run's digest equal to the hub's expected render — a stale earlier
`Completed` is never mistaken for this one; then `soak`, then the next release.
**Failure** = `RolledBack`, `status.rolloutPhase == Failed`
(`inference_service_status.go`), or Pending past the run's `readyTimeout`. The
hub then stops releasing: later homes were never released and still serve
stable; completed homes keep the new revision (`Hold`); a hub-driven revert
needs a spec snapshot per home and is deferred (Open Question 4).
**Unreachable** member (one the hub cannot write) is
`Waiting / MemberUnreachable`, never Completed. **Pause** on the hub ORs over
every member; **rollback** on the hub stays stripped — the operator rolls a
member back on the member, which the hub reads as failure. **Spec change**
restarts at position 0 against the new digest. **Hub restart**: position is
derived from `status.placement.rollout` alone — the preflight's in-memory map is
rebuilt from scratch (`rolloutpreflight.go`).

**Status.** `status.placement.rollout: {position, current, clusters: [{cluster,
state: Waiting|Released|Running|Soaking|Completed|Failed, runID, waitingReason:
AwaitingTurn|Soak|PriorClusterFailed|MemberUnreachable}], stoppedReason}`.

### Engine impact

None on the Instance state machine and none on the per-ISVC run machine: a
member executes an ordinary derived ISVC and sees "paused" or "not paused". The
hub sequencer is a run-of-runs keyed by cluster, in
`pkg/controller/v1beta1/placement`. It shares vocabulary
(`Completed | RolledBack | Superseded`, a persisted cursor, a completion
predicate per progression) with the group sequencer of OEP-0017.3, one level up
and in a different process — shared shape, not shared code.

### Tests

- **envtest**, multi-cluster, writing a derived ISVC's status directly: after a
  bump only home 1's derived lacks the key; setting home 1's
  `lastRun.outcome=Completed` with the matching digest clears home 2 after
  `soak`; `RolledBack` on home 1 leaves homes 2..n paused with `stoppedReason`;
  hub restart resumes at the same position.
- **KIND**, multi-cluster: a spec change with two ordered members — A's run
  closes before B's pods change; with a broken image on A, B's pods never
  change.
- No replay scenario: the sequencer's inputs are lifted status fields.

### Alternatives rejected

GitOps promotion per environment gives up the single hub ISVC that All/Split,
TrafficMap and quota accounting are built around and cannot gate on a member's
run outcome. A cluster dimension on `spec.rollout.groups` is wrong-shaped: a
group is a set of Components inside one ISVC, and the derived copy must not see
clusters.

### Risks

Member-local edits change a member's run without the hub knowing; the hub
re-stamps annotations every pass (`placement/controller.go`), so a local unpause
is overwritten. Document that the hub owns the derived pause key once
`placement.rollout` is set; a member's `Superseded` marks it Failed-by-drift.

## Proposal 6: capacity loss mid-roll

### What happens today

Per Instance: Node deleted → PodGC deletes the target → the engine recreates it
at the same surge ordinal, with the same deadline. Node NotReady with the object
kept → the target's containers turn not-ready, then the pod turns Terminating
and is swept at max(DeletionTimestamp + slack, NotReady +
`nodeUnreachableThreshold`) (`evidence/terminating.go`). The budget counts rows
at `Surge`/`SurgeDrain` from *status* (`escalation/budget.go`;
`coordination/ratio.go`), so a dead target still counts: loss never exceeds
MaxSurge; it parks budget until the rows fail out. Per run: a step that has not
served waits, and turns `Failed` when `readyTimeout` passes with no further
Instance serving (`canary/reconciler.go`). Run conditions are
`RolloutPlanReady`, `RolloutPlanDrift` and `TrafficIntentReady`
(`rollout_run_types.go`; `rolloutrun/conditions.go`). Per-row
`Operation.Waiting` tokens exist (`lifecycle_types.go`); coordination names one
in a hold reason, and the ISVC never aggregates them.

### The change

**Derived signal, always on.** ISVC condition `RolloutCapacityDegraded`, set as
`rolloutrun/conditions.go` sets `RolloutPlanReady`: True while a run is active
and, for any group Component, ready target capacity < the step's asked capacity
**and** at least one target Instance carries environment evidence already on its
IR row — `Operation.Waiting ∈ {NodeUnknown, Unschedulable}`, a target pod
Terminating or `Ready=False` whose node is not Ready, or an in-flight
`AutoRecover` ledger row (`workload/audit/autorecover.go`). Reason
`TargetsRelocating`; message `surge capacity lost: 3 of 6 targets relocating
(engine: 2 recreating, 1 NodeUnknown)`. Events `RolloutCapacityLost` on the
False→True edge only and `RolloutCapacityRestored` on True→False (edge rule as
`holds/table.go`). Inputs are at the dispatcher already (`canary/dispatch.go`);
no Node reads on the ISVC path.

**Optional field.** `spec.rollout.groups[].onCapacityLoss: {action:
Continue|Hold, threshold: <IntOrString>}`, on the group so it covers every
progression. Absent = `Continue` = today. `threshold` is required with `Hold`: a
count of lost targets or a percent of the step's asked capacity (ceil via
`utils.ScaledCountFromIntOrString`, as `escalation/budget.go` does).

**`Hold` semantics.** While the condition is True and lost ≥ threshold: canary —
no step advance, no traffic raise, and `capacityGateExpired` suspended (the wait
is proven environmental, so the ready-timeout does not park it `Failed`);
blueGreen/rollingUpdate — the coordination `UpdateGate` denies fresh Instance
starts. Release = condition False. Precedence: global pause first
(`canary/reconciler.go`); `ome.io/rollout-promote` overrides the hold as it
overrides a step hold — an explicit promote is the user's decision; rollback
always works. `Hold` + freeze holds until unfrozen, because freeze stops the
repair that would release it — documented, not special-cased. **Scale**: creates
proceed; a scale-down that removes the lost targets releases the hold. **Spec
change**: the run closes `Superseded`; the condition is recomputed against the
new run.

**Why not the pause token.** Pause blocks new operations, and both a re-entered
surge after a disposable failure and a relocation are new operations; pausing
the IR would stall the recovery that releases the hold. So the canary-side hold
is a run-layer return (shaped like `pausedResult`, `canary/reconciler.go`) and
the coordination-side hold is a gate denial the rows already model as
`gate.deny`, recorded under the existing `Budget` gate name — the group's surge
budget is literally what the relocating targets hold — so no eighth gate name
enters `lifecycle_types.go` or the state machine's event variants; the message
names capacity loss.

### Engine impact

None: the condition is derived from IR status and pods, no IR write, no new
token, no new event variant.

### Tests

- **Replay:** a scenario with replicas 6, all six at `Step=Surge`, in which the
  pods of three targets turn `Unknown` in one tick, with `forceDelete`
  configured. The replay driver seeds no Node objects, so it can express a
  deleted node and not an unreachable one (`workload/replay/events.go`). Assert
  the condition's *inputs*: three rows recreating, `CurrentSurgeInFlight == 6`,
  no seventh admitted, deadlines unchanged; run the derivation as a pure
  function over the row store and pod list.
- **envtest**: an IR with three rows `Waiting=NodeUnknown` under an active run
  → `RolloutCapacityDegraded=True` with the exact counts, one
  `RolloutCapacityLost`, then False + `RolloutCapacityRestored` when Ready.
- **KIND:** a canary loses its new pods when a worker node stops (`docker pause`
  on the node's container until the node is NotReady): condition True, phase
  Pending, `Hold` survives `readyTimeout`, releases after `docker unpause`;
  `Continue` parks `Failed` as today.

### Alternatives rejected

Do nothing: a blind `Pending` and a `Failed` exit the user did not choose.
PodDisruptionBudget guards voluntary eviction only. Node-pool pinning is a
pod-template choice the user owns. A "spot-aware" strategy the engine picks
violates the rule.

### Risks

Flapping: a node bouncing inside `nodeUnreachableThreshold` is
`NodeNotDeadLongEnough`, not loss; inputs are edge-stable tokens. A hold that
never releases (no capacity anywhere): targets sit `Unschedulable` → grace →
re-enter → loop; exits are `action: Continue`, promote, rollback, or
scale-down, all visible in the condition's counts.

## API changes

Writers follow OEP-0026: users write ISVC/RolloutPolicy spec and annotations;
the ISVC controller (as composer) writes IR rollout-control fields on inline
IRs; the hub writes the derived ISVC.

| Object | Path | Type | Default | Validation | Writer |
|---|---|---|---|---|---|
| InferenceService | `spec.rollout.groups[].paired` | bool | false | components exactly `[engine, decoder]`; progression blueGreen or canary | user |
| InferenceService | `spec.rollout.groups[].split` | `{capacity IntOrString, traffic int32}` | absent | fourth one-of member (count ≤ 1); `traffic` 0–100 allowed; `soak` rejected | user |
| InferenceService | `metadata.annotations["ome.io/rollout-rollback"]` | `"true"` \| revision name | — | shape at admission; existence, ≠ rejected, ≠ target at reconcile | user (consumed by controller) |
| InferenceService | `spec.rollout.window` | `RolloutWindow{start, end, timezone, days[]}` | absent | `start ≠ end`; IANA `timezone` required; `days` non-empty if set; ≥ configured minimum | user |
| RolloutPolicy | `spec.window` | `RolloutWindow` | absent | same; inline outranks | user |
| InferenceService | `spec.placement.rollout` | `{order []string, soak Duration, onFailure enum}` | absent | mode All/Split; unique names; `order` required; `onFailure ∈ {Hold}` | user; stripped by `DeriveISVC` |
| InferenceService | `spec.rollout.groups[].onCapacityLoss` | `{action enum, threshold IntOrString}` | absent (= Continue) | `threshold` required when `Hold` | user |
| InferenceService | `status.rollout.activeRun.window` | `RolloutWindow` | — | pinned copy | ISVC controller |
| InferenceService | `status.conditions[RolloutWindowClosed]` | condition | — | reason `OutsideWindow`, next-open in message | ISVC controller |
| InferenceService | `status.conditions[RolloutCapacityDegraded]` | condition | — | reason `TargetsRelocating` | ISVC controller |
| InferenceService | `status.placement.rollout` | `{position, current, clusters[], stoppedReason}` | — | hub only | hub placement controller |
| InferenceService | `status.placement.candidates[].rollout` | existing, gains `phase`, `targetDigest` | — | populated for inline groups too | hub placement controller |
| InferenceService (derived) | `metadata.annotations["ome.io/rollout-paused"]` | existing | — | set/deleted by the hub on the derived object only | hub placement controller |
| InferenceReplica | `spec.pairingProtocol` | existing | — | value becomes the cohort digest when `paired` | ISVC controller (composer) |
| InferenceReplica | `spec.paused` | existing | — | `userPaused \|\| windowHold` | ISVC controller (composer) |
| InferenceReplica | `spec.pacing.rollbackToRevision` | existing | — | any retained CR name | ISVC controller (composer) |
| Events | `RollbackRejected`, `RolloutCapacityLost`, `RolloutCapacityRestored` | Warning/Normal | — | edge-triggered | ISVC controller |

Seventeen rows: seven new spec fields or values; the rest are status, events,
or new values in existing controller-written fields.

## Ordering and dependencies

1. **Independent fixes first**, each valuable alone: (a) `mergeOwnedKeys`
   deletes hub-owned keys no longer set; (b) the `GroupBlueGreen` doc stops
   claiming an atomic internal flip.
2. **No prerequisite:** Proposal 4 (zero engine change); Proposal 6; Proposal 1;
   Proposal 3.
3. **After a fix:** Proposal 2 needs hold-by-revision; Proposal 5 needs fix (a)
   and the lift change.
4. **Waits on other OEPs:** Proposal 5's completion predicate should match the
   per-progression predicate OEP-0017.3 defines, so it lands after that OEP is
   accepted. Proposal 4's IR write on a *referenced* IR follows OEP-0026, which
   lets the composer write `paused` there; on inline IRs it is today's projector
   path. Proposal 2's long-term home is OEP-0026 refs; `split` is not blocked on
   it.

## Test Plan

- **Replay**: four new scenarios through the engine's replay driver (a 30-day
  partition hold and its third-revision companion, a rollback two revisions
  back, a surge that loses three targets) plus the existing rollback scenarios.
  The engine's recorded behaviour must not change for Proposals 3–6;
  hold-by-revision changes none (held rows write nothing); Proposal 1 is out of
  the replay driver's reach.
- **State machine**: the Instance state machine stays as it is;
  hold-by-revision changes the selection rule of two `Ready` entries, not their
  outcome.
- **envtest**: window arithmetic; rollback annotation admission; `split`
  admission; `RolloutCapacityDegraded` derivation; the multicluster ordered
  progression.
- **KIND**: one new test per proposal, as each proposal describes; Proposal 5's
  runs on two member clusters.

## Graduation Criteria

| Proposal | Alpha | Beta | Stable |
|---|---|---|---|
| 1 pair | field + cohort Service + two denials; KIND test passes | replay can seed a peer IR and cover rules (a)/(b) | runtime doc for `OME_<PEER>_REVISION_ENDPOINT` |
| 2 split | `split` on blueGreen-shaped groups; KIND | hold-by-revision; PD split | aligned with OEP-0026 refs |
| 3 rollback | annotation value; canary groups; replay + KIND | blueGreen/rollingUpdate via the run-hold rule | payload re-validation decided (OQ 3) |
| 4 window | ISVC field; fake-clock tests; KIND | policy field; pinned into runs | — |
| 5 cross-cluster | fix (a); envtest ordered run; `Hold` | multi-cluster KIND test; unreachable handling | revert of completed homes decided (OQ 4) |
| 6 capacity | condition + events | `onCapacityLoss: Hold`; KIND dead-node test | — |

## Alternatives

Two alternatives were weighed for the whole set. A **`RolloutPlan` CRD**
carrying pairs, splits, windows, cluster order and loss policy in one object:
rejected — a fourth rollout object beside `spec.rollout`, `RolloutPolicy` and
`status.rollout`, every field mirroring one that already has a home, and this
OEP's own constraint excludes a new CRD. **Letting the engine infer**
(spot-aware strategies, auto-pairing on PD topologies, a business-hours window
from a cluster annotation): rejected by rule — the engine never substitutes for
a user decision. Per-proposal alternatives are in each section.

## Open Questions

1. **Cohort token composition.**
   `digest(pairingProtocol, engineHash, decoderHash)` re-rolls the decoder on an
   engine-only change. An asymmetric form (engine cohort includes the decoder
   hash, not the reverse) would break rule (b), since old engines could not be
   told apart by their decoder's token. I lean symmetric.
2. **`split` on `RolloutPolicy`.** A fourth arm in the policy's exactly-one rule
   is a second change; is a fleet-shared split wanted before OEP-0026 refs?
3. **Rollback payload re-validation.** Re-run the webhook validator on X's pod
   template against today's ServingRuntime at pin time, or document it as
   operator responsibility?
4. **Cross-cluster revert.** `onFailure: RollbackCompleted` needs the hub to
   snapshot the previous spec per home; where does that live so it survives a
   hub restart?
5. **Replay peer seeding.** A scenario event seeding a peer IR's
   `instanceStatuses` is the only thing keeping Proposal 1 KIND-only. Owner
   and sequencing TBD.

Open Question 1 is decided before Proposal 1's cohort digest is implemented.
Scope: the OMENative path; RawDeployment and MultiNode are unaffected.
