# OEP-0013.2: Cross-Component Scaling Coordinator

> **Status: implemented.** Follow-up to OEP-0013. The coordinator runs the
> `Proportional` mode; admission rejects `Pinned`.

<!-- toc -->
- [The decision](#the-decision)
- [Summary](#summary)
- [Motivation](#motivation) — goals, non-goals
- [Proposal](#proposal) — terminology, what must be true
- [Design Details](#design-details) — policy resolution, mechanism, rounding,
  follower rules, projector, API, Pinned, failure modes, OEP-0026 dependency
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## The decision

**The fact.** `InferenceService.spec.scalingPolicy` (and the same field as a
default on ServingRuntime / ClusterServingRuntime) declares a ratio between
Components. `pkg/validation/scalingpolicy.go` validates it for the two
webhooks that call it (`pkg/webhook/admission/isvc`,
`pkg/webhook/admission/servingruntime`), and the coordinator in
`pkg/controller/v1beta1/inferenceservice/reconcilers/scaling` enforces it.
The webhooks reject a new or changed `mode: Pinned` with reason
`ScalingModeNotImplemented`. `Independent`, empty, and `nil` are accepted
because they need no coordinator. An object stored with a rejected mode
still accepts unrelated updates and scales exactly like `Independent`; its
`status.scalingPolicy` says so with `Ready=False / ModeNotImplemented`.

**The rule.** The engine never acts on the user's behalf beyond what
the spec says. A ratio the user wrote *is* the spec, so a coordinator that
enforces `decoder: "1"` is allowed. A coordinator that guesses a ratio, tunes
one from traffic, or scales a Component the user did not list is not.

A ratio that the API stores and no controller enforces is a manifest that
lies: the service scales as `Independent` and nothing delivers the ratio. The
field therefore has three possible answers:

| Option | What the user gets | Cost |
|---|---|---|
| (a) Build the coordinator | The ratio in the manifest becomes true in the cluster | A new source of follower counts; one reconciler package; the projector and admission rules below |
| (b) Reject `Proportional` and `Pinned` at admission | No silent no-op | The field promises a feature the product lacks; PD operators hand-roll the loop against `/scale` with no status or tests |
| (c) Remove the field | An honest API | Breaks a stored alpha field; the PD ratio requirement (OEP-0013) has no home |

**The choice.** This OEP takes (a) and specifies the coordinator. Admission
accepts `Proportional` only in a build that carries the coordinator, never
before, so (b) describes every build without one. `Pinned` stays rejected and
leaves the API ([Pinned: remove it](#pinned-remove-it)). Option (c) would
withdraw this document together with the field.

## Summary

**Tl;dr:** one Component (the anchor) keeps scaling through its own HPA /
KEDA ScaledObject or fixed replica count; the ISVC controller multiplies
the anchor's *desired* count by each declared ratio, rounds up, and writes
the result as each follower InferenceReplica's desired count. Followers may
not carry their own autoscaler. The resolved policy and each follower's
target-versus-actual count appear in the `status.scalingPolicy` block. No
new CRD, no new spec field.

## Motivation

OEP-0013 added the field and sketched a coordinator; this OEP specifies it.

The gap matters most for prefill/decode (PD) disaggregated serving, where a
decoder serves a fixed number of prefill engines and that ratio belongs to
the service, not to either Component. Take engine `minReplicas: 2`, decoder
`minReplicas: 1` and the ratio `decoder: "1"`. With no coordinator the
decoder stays at 1 and the manifest lies. With the mode rejected at
admission the manifest is refused. Neither delivers the ratio: the decoder
must run 2.

### Goals

- Give each behaviour of the ratio one section here that a test can check.
- State who writes each replica count, the rounding rule, what happens on
  conflict, and how failure shows up in status.
- Add no CRD and no spec field.

### Non-Goals

- No new autoscaler; the anchor scales as OEP-0013 built it.
- No ratio inference ([the rule](#the-decision)).
- No coordinator for RawDeployment or MultiNode: no InferenceReplica, so
  `Proportional` stays rejected there (admission rule 5).
- No multi-cluster rule and no scale-to-zero (Open Questions 1 and 3).

## Proposal

### Terminology

- **Component** — an InferenceService's engine, decoder, encoder, or router.
- **InferenceReplica (IR)** — the per-Component object that owns the pods of
  an OMENative Component. `spec.replicas` is the *desired* Instance count and
  the target of the `/scale` subresource; `status.replicas` is the *observed*
  count. HPA and KEDA already write `spec.replicas` through `/scale`
  (`inferencereplica_types.go`, `component_dispatch.go`).
- **Anchor** — the one Component whose desired count drives the others. If
  the anchor is wrong, every follower is wrong.
- **Follower** — a Component listed in `proportional.ratios`. The coordinator
  alone decides its desired count.
- **Resolved policy** — the policy after ISVC-over-runtime resolution; `nil`
  means Independent, i.e. every Component scales on its own.

### What must be true

1. **No silent no-op.** An admitted policy is enforced, or its failure to
   apply is written to `status.scalingPolicy`.
2. **One writer per desired count.** Follower: the projector, with the count
   the coordinator resolved. Anchor: its autoscaler, or the projector when it
   has none. A second writer is rejected at admission or held with a
   condition — never fought at reconcile cadence.
3. **One rounding rule, integer arithmetic.** The same anchor count gives the
   same follower target on every controller build.
4. **Level-based.** After a restart or missed event, the live pair (anchor
   desired, follower desired) fully determines the next write. Status is
   never an input to a follower's target. The coordinator reads its last
   status for two things only: the record of a released follower
   ([below](#the-projector-must-not-undo-the-coordinator)), and the last
   condition, so a standing warning fires once.
5. **No hardcoded defaults.** This design adds no tunable; if one appears it
   lives in `inferenceservice-config` and the chart, not in a Go literal.

## Design Details

### Which policy applies

ISVC block wins over the runtime block, whole-block, no merge — the rule
`ResolveComponentAutoscaler` already uses for the per-Component autoscaler
(`reconcilers/autoscaler/resolve.go`) and the rule the runtime field's doc
comment states ("Replaced wholesale by isvc.spec.scalingPolicy").

```go
// Resolve returns the policy that applies and where it came from:
//  1. isvc.Spec.ScalingPolicy != nil    -> (isvc copy, "isvc")
//  2. runtime.Spec.ScalingPolicy != nil -> (runtime copy, "runtime")
//  3. otherwise                          -> (nil, "")  — Independent.
```

An ISVC `mode: Independent` therefore masks a runtime `Proportional` default:
the opt-out for one tenant of a shared runtime, visible through the status
`source` field. A merge (ISVC anchor, runtime ratios) would be a policy
nobody wrote.

### How the coordinator scales followers

The coordinator is the package
`pkg/controller/v1beta1/inferenceservice/reconcilers/scaling`, called from
the ISVC reconcile — not a separate controller. The ISVC controller already
`Owns(&v1beta1.InferenceReplica{})` (`inferenceservice/controller.go`), so an
HPA or KEDA write to the anchor IR already enqueues the parent ISVC.

**Input: the anchor IR's `spec.replicas`**, the desired count, and not
`status.replicas`, the observed one. Latency: when KEDA scales the engine,
the decoder must start provisioning in the same reconcile, not after the
engine pods are Ready, or the ratio is broken for the whole warm-up window.
Stability: observed counts move during every rollout; desired counts move
only when a scaler or a human acts. For an anchor with
`autoscaler: {class: None}`, `spec.replicas` is the projector's stamp of
`minReplicas`, so a fixed-count anchor takes the same path. The cost: if the
anchor cannot schedule, followers match a count that never arrives —
accepted, since in PD serving an idle decoder costs money and a missing one
blocks the pipeline.

**Output: each follower IR's `spec.replicas`, written by that follower's own
projection.** Before the projectors run, the coordinator resolves every
follower's target (`ResolveTargets`) and hands it to the follower's
projection. The projection writes the count and the canary partition sized
from it in one update, so no pass leaves a partition sized for another
count. Steady state is a read and no write. After the projectors run, the
coordinator publishes `status.scalingPolicy` (`Reconcile`); it writes no
replica itself. A follower that does not yet carry its target shows
`Ready=False / FollowerPending`, and the next pass writes it. A failed read
or write returns the error and controller-runtime requeues; followers
already written stay written, since each is independently the correct
level-based target.

### The rounding rule

```
wanted = ceil(anchorDesired × ratio)
target = max(wanted, follower minimum)
if follower.maxReplicas is set: target = min(target, follower.maxReplicas)
```

**Round up**, because the two directions cost different things: rounding
down under-provisions the follower (for a decoder, prefill work with nowhere
to go); rounding up over-provisions by at most one replica. With
`ratio: "0.25"` and 5 anchor replicas the target is 2, not 1. No per-follower
rounding knob.

**Integer arithmetic.** `ratios` values are `resource.Quantity`. Admission
bounds them to `(0, 1000]` with at most three decimal places; the coordinator
computes `(anchorDesired*ratio.MilliValue() + 999) / 1000`. No float
conversion, so two controller builds agree on the same manifest. A ratio of
`0` is rejected: holding a follower at zero is a bounds question.

**Clamping is visible.** When a bound moves the target, the coordinator
writes the bounded value, sets `clamped: true` on that follower's status
entry, names the bound and the count the ratio asked for in the `Ready`
condition, and emits a warning event once. The follower minimum is the
follower's `minReplicas`, else `deploy.replicas.defaultMinReplicas` from
`inferenceservice-config` — the minimum the autoscaler path uses
(`EffectiveComponentBounds`). A follower with neither has no floor: the
coordinator resolves no count and reports `Ready=False / InvalidPolicy`,
naming both settings.

**An unset follower `maxReplicas` is no bound.** The coordinator is the
follower's only writer, and the anchor's own bounds already cap the product,
so a follower that declares only a minimum follows the anchor all the way.
When the anchor has no ceiling either — no `maxReplicas` and no HPA or KEDA
scaler, whose maximum is never below its minimum — nothing in the spec caps
the follower: the `Ready` condition says so and a `ScalingFollowerUnbounded`
warning fires once.

### Followers cannot have their own autoscaler

Admission rules when the policy on the object being admitted is
`Proportional`; the same rules run on ServingRuntime / ClusterServingRuntime
against the runtime's own `scalingPolicy` and per-Component blocks.

1. `proportional` is required and `ratios` is non-empty. A `proportional`
   block under a non-Proportional mode is rejected: a stored block that does
   nothing is a stored lie.
2. `anchor` names a Component present in the spec and is not in `ratios`.
3. Every `ratios` key names a Component present in the spec; values are
   bounded per the rounding rule.
4. A follower with an explicit `autoscaler` block of class `HPA`, `KEDA`, or
   `External` is rejected, and so is a follower with an
   `autoscalerPolicyRef`; `None` is accepted. `External` is rejected because
   two writers of one `/scale` target cannot both win, and "someone else
   scales this Component" already has a spelling — leave it out of `ratios`.
5. The anchor and every follower must be OMENative (have an IR). For
   RawDeployment and MultiNode there is no scale target the coordinator owns.
6. `spec.scalingPolicy` beside `spec.replicaRefs` is rejected: the
   coordinator needs IRs the service owns
   ([Dependency on OEP-0026](#dependency-on-oep-0026)).

**What admission cannot see.** A follower with no autoscaler block resolves
to the default CPU HPA (`SpecSourceDefault`), which would conflict.
Rather than require `autoscaler: {class: None}` on every follower, a
default-sourced block on a `ratios` Component resolves to `{Class: None}` and
dispatch generates nothing for it. An *explicit* HPA/KEDA/External block
admission could not see — a runtime edited after the ISVC was admitted — is
not overridden; the coordinator holds: no follower writes, `Ready=False /
FollowerAutoscalerConflict`, warning event. Deleting the operator's
ScaledObject as a side effect of a policy is the kind of unrequested action
the rule forbids, and the dispatch layer already preserves foreign scalers
(`reconcilers/autoscaler/dispatch.go`).

### The projector must not undo the coordinator

`desiredReplicas` in `irprojector/projector.go` preserves the live
`spec.replicas` when the resolved class is not `None`; for `None` it
re-stamps `minReplicas` on every update. A follower resolves to `None`, so
without a case of its own each ISVC reconcile would reset it to
`minReplicas` and the coordinator would raise it again — a permanent write
loop. The projector therefore has one case for a follower of the resolved
policy: it writes the coordinator's target when the pass resolved one, on
create and on update alike, and otherwise keeps the live count. A new
follower with no resolved target starts at its minimum.

A *released* follower is a Component that stops following: the policy is
removed, its ratio is dropped, the mode becomes `Independent`, or the anchor
moves onto it. It keeps the count the coordinator left it at, because
writing `minReplicas` again would drop it there in one write. When the
Component declares `autoscaler: {class: None}`, nothing else owns that
count. Status then lists it with `released: true` until the operator edits
its `minReplicas`, gives it an autoscaler, or a policy names it again. A
`ScalingFollowerReleased` warning fires once, in the pass the Component
stops following.

### API: the existing field plus one status block

No new CRD, no new spec field. `ScalingPolicy`, `ScalingMode`, and
`ProportionalPolicy` in `pkg/apis/ome/v1beta1/autoscaler_types.go` stay as
they are, except that `Pinned` leaves the enum in Beta.
`InferenceServiceStatus` carries one block:

```go
// ScalingPolicyStatus reports the resolved cross-Component scaling policy
// and the coordinator's last decisions.
type ScalingPolicyStatus struct {
    Mode          ScalingMode   `json:"mode,omitempty"`   // "" when nothing resolves
    Source        string        `json:"source,omitempty"` // isvc | runtime
    Anchor        ComponentType `json:"anchor,omitempty"`
    AnchorDesired int32         `json:"anchorDesired,omitempty"`
    Followers     []FollowerScalingStatus `json:"followers,omitempty"` // one per ratios key
    Conditions    []metav1.Condition      `json:"conditions,omitempty"` // Ready
}

type FollowerScalingStatus struct {
    Component ComponentType     `json:"component"`
    Ratio     resource.Quantity `json:"ratio"`
    Target    int32             `json:"target"`            // after clamping
    Current   int32             `json:"current,omitempty"` // follower IR spec.replicas
    Clamped   bool              `json:"clamped,omitempty"`
    Released  bool              `json:"released,omitempty"` // stopped following; keeps Current
}
```

`Independent` writes `mode`, `source` and a `Ready=True` condition. With no
policy and no released follower the block is absent. The block is bounded
(at most three followers: four Component types, one of them the anchor);
ISVC status size has real write cost (OEP-0007.4).

### Pinned: remove it

`Pinned` is documented in source as "Reserved for a future release; not
implemented" and rejected at admission. Its only proposed meaning — fixed
counts, no autoscaler — is already `autoscaler: {class: None}` plus
`minReplicas`; the other reading, "all Components equal", is `Proportional`
with every ratio at `1`. **Remove it**, in two phases, because dropping a
CRD enum value blocks *every* update to a stored object still carrying it:

1. **Alpha:** `Pinned` stays in the enum and stays rejected on new or changed
   writes. The coordinator treats a stored `Pinned` as unresolved:
   `Ready=False / ModeNotImplemented`.
2. **Beta:** drop `ScalingPinned` from the Go constants and the CRD schema,
   with a one-line audit in the release notes
   (`kubectl get isvc,servingruntime,clusterservingruntime -A -o json | jq
   '..|.scalingPolicy?|select(.mode=="Pinned")'`). Stragglers decode fine
   (`ScalingMode` is a string) but cannot be updated until the policy is
   removed or set to `Independent`, which is always admitted.

### Failure modes and restart

| Failure | Behavior |
|---|---|
| Anchor IR missing or `spec.replicas` nil | Hold all follower writes; `Ready=False / AnchorUnavailable`. Followers keep their last count — dropping to a floor on a transient would manufacture an outage. |
| One follower IR missing | Write the followers that exist; `Ready=False / FollowerUnavailable` naming the missing one. |
| Write conflict (409) or transient API error | Return the error; controller-runtime backoff. No bespoke retry loop. |
| Follower scaler found at reconcile (cross-object) | Hold; `Ready=False / FollowerAutoscalerConflict`; the scaler is never deleted. |
| Follower `maxReplicas` starves the ratio | Write the bounded value; `clamped: true`; the condition and a warning event name the bound. An unset `maxReplicas` is no bound (Open Question 2). |
| Human runs `kubectl scale` on a follower | Overwritten to the ratio target on the next reconcile; visible as `current` vs `target` until then. The policy owns the count while it stands. |
| Anchor desired goes to 0 | Follower clamps to the floor; Open Question 1. |
| Controller restart or missed event | Nothing to recover: the next reconcile recomputes from live desired counts. |

### Dependency on OEP-0026

OEP-0026 makes the IR public with two forms: *inline* (the ISVC creates and
owns the IR) and *referenced* (`replicaRefs`; the user owns the IR). Its
section 3 lets the ISVC write a referenced IR only in the *rollout-control*
fields (partition, pause, rollback target, pairing protocol), and its section
4 lists `replicas` as a *user* field.

The coordinator's count lands in `spec.replicas` on follower IRs. Inline,
that is within the ISVC's ownership. Referenced, it would be a write to a
user field on a user-owned IR, and 0026 answers its Open Question 1 against
that: the ISVC steers a rollout and never scales an IR it does not own.
Admission therefore rejects `spec.scalingPolicy` beside `spec.replicaRefs`,
and this OEP covers the inline form only. The cost: the referenced form has
no PD ratio. Lifting the rejection needs 0026's ownership rule to name the
follower count as a permitted write, scoped to IRs the resolved policy lists
in `ratios`. The rule must also cover the scale subresource: 0026's
admission-by-identity matches `resources=inferencereplicas` and does not see
`/scale` writes (HPA's and KEDA's included).

## Test Plan

- **Unit:** `Resolve` table (isvc, runtime, nil), including ISVC
  `Independent` masking a runtime `Proportional`; rounding table over ratios
  `1`, `0.25`, `500m`, `1.5`, `0.001` and anchors 0/1/5/1000 with clamping,
  checked against a big-decimal oracle; follower default-to-None override;
  every admission rule; projector keeps follower counts on update; status
  construction for every `Ready=False` reason.
- **envtest:** admission matrices on ISVC and runtime for every rule; the
  update ratchet still passes unrelated writes on objects stored with
  `Pinned`; `Pinned` rejected on new writes throughout.
- **KIND:** with `decoder: "1"`, `kubectl scale` the anchor IR to 3, and the
  decoder IR reaches desired 3 and 3 Ready Instances; ratio `0.25` through
  anchor 1, 4, 5, 8; manual follower scale reverted under pod churn; policy
  active during a RecreatePod rollout with no count fights; a runtime edit
  adding a follower KEDA block holds.

## Graduation Criteria

- **Alpha:** coordinator, resolution, projector case, admission rules, status
  block; `Proportional` admitted in the same build; `Pinned` still in the
  enum and rejected; unit and envtest green.
- **Beta:** `Pinned` removed with the audit note; KIND specs green; one
  release without status renames.
- **Stable:** two Beta releases without a coordination-attributed incident.

## Drawbacks

- One more source of IR desired counts, next to `minReplicas`, HPA, KEDA,
  and `kubectl scale`; bounded by the one-writer rule, but more to hold in mind.
- The projector learns about the scaling policy; the alternative (re-raising
  counts after every projector reset) is a permanent write loop.
- A follower cannot use `External`, and a rejected-but-present enum value
  lives in the API for one release.

## Alternatives

1. **Keep rejecting forever, or remove the field** — options (b) and (c) in
   [The decision](#the-decision).
2. **A standalone controller watching IRs.** Duplicates the watch the ISVC
   controller already has and adds a second writer identity.
3. **Track anchor `status.replicas`.** Breaks the ratio for every warm-up
   window and flaps during rollouts.
4. **Transfer ownership of a conflicting follower scaler** (adopt or delete
   it). A policy edit that deletes an operator's ScaledObject is the kind of
   unrequested action the rule forbids.
5. **Round to nearest or down.** Saves at most one replica at the cost of an
   under-provisioned decoder.
6. **Implement `Pinned`.** A third mode with no meaning not already spelled
   another way.
7. **Write each follower through `/scale` after its projection.** The path
   HPA, KEDA, and `kubectl scale` use, but a second write per follower: the
   projection sizes the canary partition for one count, and the count then
   changes under it.

## Open Questions

1. **Anchor at zero.** When the anchor can scale to zero, do followers track
   to zero or hold at the floor? This OEP keeps the floor; the scale-to-zero
   work owns floor semantics.
2. **Reject unsatisfiable bounds at admission?** A follower `maxReplicas`
   below `ceil(anchor.maxReplicas × ratio)` could be rejected instead of
   clamped. Stricter, but it couples two Components' bounds and breaks the
   "tighten bounds during an incident" workflow. Decided: a declared
   `maxReplicas` clamps visibly; an unset one is no bound of its own; when
   neither side declares a maximum the coordinator warns instead of refusing.
3. **Multi-cluster.** Placement copies the ISVC spec onto each member
   (`placement/derive.go`), so each member's coordinator acts on its local
   IRs. Whether the ratio must hold across members mid-migration is open.

This applies to OMENative Components with an InferenceReplica; RawDeployment
and MultiNode are unaffected. The referenced form waits on OEP-0026's
ownership rule, as [above](#dependency-on-oep-0026).
