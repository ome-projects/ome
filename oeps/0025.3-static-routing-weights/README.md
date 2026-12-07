# OEP-0025.3: Static routing weights

## Summary

Two clusters serve one InferenceService. Cluster A is guaranteed 32 replicas
and cluster B 23. In Ceiling mode each cluster weighs `min(admitted, ready)`,
so when A's autoscaler runs 21 replicas and B's runs 5, A takes 81% of the
requests. Those requests keep A's load high and B's low, A scales up, B scales
down further, and the split keeps drifting away from 32:23.
`routing.capacity.mode: StaticWeights` weighs each cluster by the replicas it
is guaranteed, the sum of its engine and decoder shares of `maxReplicas`, so A
and B split 32:23 whatever either autoscaler does. A cluster still weighs zero while
it has no ready replica or fails its endpoint probe.

## Motivation

Ceiling and Reported weights both follow live capacity, and live capacity is
what each cluster's autoscaler controls. Routing therefore closes a loop
through the autoscalers, which this document calls the **weight-follows-replicas
loop**:

1. a cluster with more ready replicas receives a larger share of requests;
2. that share keeps its load signal high, so its autoscaler adds replicas or
   keeps them;
3. a cluster with fewer ready replicas sheds share, its load falls, and its
   autoscaler removes replicas, down to its `minReplicas`.

The loop has two stable outcomes: the clusters hold their proportions, or
traffic collapses onto one cluster until it saturates while the other idles at
its minimum. `minReplicas` is the only part of the spec that stops the second
outcome, so lowering it to save idle capacity can move traffic between clusters
even when total demand is unchanged. However, `minReplicas` is a cost control;
it should not also be the only thing holding the routing split in place.

A static weight breaks the loop at step 1. A cluster's share no longer depends
on its replica count, so each autoscaler sees load proportional to its
cluster's guaranteed share and scales within it.

### Goals

- Weigh each cluster by a quantity that autoscaling does not change.
- Derive that quantity from what the InferenceService already declares, so no
  second set of weights must be kept in step with the placement spec.
- Keep the readiness gate, the endpoint probe gate, traffic drains and
  overrides exactly as in Ceiling mode: a static weight never sends requests to
  a cluster that cannot serve.
- Keep a cluster whose guaranteed count cannot be read on its replica-based
  weight, not zero.
- Poll nothing.

### Non-Goals

StaticWeights does not change autoscaling, placement admission, quota
accounting or replacement-cluster selection. It does not shed load from a
saturated cluster: a cluster that cannot reach its guaranteed count keeps its
full share (see Drawbacks). It does not choose zones or regions inside a
cluster.

## Proposal

`spec.routing.capacity.mode: StaticWeights` selects the mode, per
InferenceService or in the operator's capacity configuration. It sets **no**
poll fields: the CRD, the webhook and the controller configuration reject
StaticWeights combined with `path`, `method`, `format`, `options`, `period`,
`timeout`, `samples`, `quorum` or `maxAge`, and `disabled: true` cannot be
combined with any mode.

### Guaranteed replicas

A cluster's **guaranteed replicas** `G` is the sum, over the source's scaled
components (the engine and the decoder of a prefill/decode source), of the
`maxReplicas` its member copy gets for each component:

| Placement | Each component's count in a cluster |
|---|---|
| Split or SplitByCapacity, affinity terms with ratio weights | the member's share of the component's `maxReplicas`, divided by the max ratios |
| Split or SplitByCapacity, `split.maxPerCluster` set | `maxPerCluster`, or the member's minimum share if that is larger |
| Split or SplitByCapacity, neither | the member's minimum share, at which its member copy is fixed |
| any other placement mode | the component's whole `maxReplicas` |

A component without `maxReplicas` contributes its `minReplicas`, its fixed
size. `G` is zero when any scaled component gets no replicas in the cluster,
because the cluster cannot serve without it. The counts come from the same
bound derivation that renders the member copy, so the weight and the member's
`maxReplicas` cannot disagree.

Summing the components makes `G` proportional to the accelerators a cluster is
guaranteed whenever its engine and decoder replicas use the same accelerators,
which is how quota counts a guarantee. Alternatives 5 and 6 below weigh other
choices.

The name anticipates a separate proposal that adds `guaranteedReplicas` to each
component: the replicas whose capacity quota must cover, where unset means
`maxReplicas`. When that lands, each component's count becomes the member's
share of its `guaranteedReplicas`. A source that never sets the field keeps
exactly the weights defined here, because unset means `maxReplicas`.

### Weight

For each admitted cluster with capacity factor `F`:

- `weight ∝ G × F` while placement status shows a ready replica in the cluster
  and the probe passes;
- `weight = 0` otherwise.

The values are reduced to their smallest whole-number ratio, as in Ceiling
mode. One ready replica earns the whole `G × F`: that the replica count does
not move the weight is the point of the mode.

## Design Details

### TrafficMap

- `spec.capacityMode` is `StaticWeights`, including on an empty table.
- Each entry records `capacity.guaranteedReplicas = G` and
  `capacity.source: ControlPlane`. `allocated`, `ready` and `factor` are
  recorded as in Ceiling mode, so the gap between `G` and the live count is
  visible.
- A StaticWeights table follows the Ceiling publication rules: retained
  positive weights, all-clusters-unready handling and fallback eligibility are
  unchanged.
- An absolute-weight publisher writes `round(G × F)` replica units for a
  StaticWeights entry and `round(min(allocated, ready) × F)` for an entry that
  fell back.

### Fallback

When `G` cannot be read, the entry keeps the Ceiling weight
`min(admitted, ready) × F` and records `capacity.fallbackReason: guaranteed
capacity is unavailable: <cause>`. Two causes exist: the source declares no
scaled component, or a Split source has no placement status to divide by. The
cluster keeps serving on its replica-based weight rather than dropping to zero.

### Failure modes and mitigations

1. **A cluster far below `G` receives its whole share.** A cluster guaranteed
   32 that is recovering with 4 ready replicas receives requests for 32.
   Mitigation: its autoscaler sees the load and scales toward `G`, its
   `minReplicas` bounds how far below `G` it runs in steady state, and the
   probe gate removes it if it fails outright. A ready-proportional ramp would
   re-couple weight to replicas, so this proposal leaves it as an open question
   rather than building it in.
2. **A declared maximum the cluster can never reach.** If quota cannot admit
   `G` replicas in a cluster, the weight still asks for `G`. Mitigation:
   declare the admitted guarantee as the maximum, or as `guaranteedReplicas`
   once it exists; the entry shows `allocated` beside `guaranteedReplicas`.
3. **The guaranteed count cannot be read.** The entry falls back to its replica
   weight and records why (see Fallback).

## Test Plan

Unit tests cover:

- `MemberGuaranteedReplicas`: engine and decoder shares summed for ratio-form
  Split plans, the `maxPerCluster` and fixed-minimum cases, each checked against
  the rendered member copy, unsplit members, the decoder gate, and both errors;
- the weight table: guaranteed count over ready count, the readiness and probe
  gates, the factor, and a fallen-back cluster beside StaticWeights clusters;
- `buildSpec`: StaticWeights entries with their provenance and health, and the
  fallback with its reason;
- validation: the CRD rules, the webhook and the controller configuration
  accept `StaticWeights` alone and reject it with poll fields or `disabled`;
- the absolute-weight publisher: guaranteed units, the factor, the gate, the
  fallback, and Ceiling ignoring `guaranteedReplicas`.

## Graduation Criteria

- **Alpha:** the mode, the TrafficMap field and the tests above.
- **Beta:** a service has run StaticWeights through a scale-down of one cluster
  with each cluster's request share within 5 percentage points of its `G × F`
  share, and `G` reads `guaranteedReplicas`.

## Drawbacks

The weight is blind to load. A cluster saturated below its guaranteed count
keeps its full share until its autoscaler catches up, where Ceiling would have
moved traffic away. That coupling is exactly what this proposal removes, but it
means StaticWeights relies on every cluster being able to scale to `G`.

## Alternatives

1. **Keep Ceiling and hold `minReplicas` high.** It works, but it pays for idle
   replicas to keep the split stable, and lowering any minimum reopens the
   loop.
2. **Reported mode.** A router's report follows the replicas it sees, so it
   carries the same loop unless the report is decoupled from replica counts.
3. **Weights published by an external system.** It works, but it is a second
   source of truth that drifts from the placement spec.
4. **`min(G, ready)`.** It caps the share, but below `G` it is Ceiling, which
   is exactly where the loop runs.
5. **The engine count alone.** It is simpler, but a cluster with relatively
   fewer decoders then weighs the same as one with more.
6. **The bottleneck, `min(engines, decoders × r)`** for the fleet's
   engine-to-decoder ratio `r`. It tracks what a cluster can serve most
   closely, but the spec states no such ratio, and it departs from how quota
   counts a guarantee. When per-cluster ratios stay near `r`, choices 5, 6 and
   the sum differ by well under one percentage point of share.

## Open Questions

- Should a cluster far below `G` ramp in, e.g. `min(G, k × ready)` for a
  bounded `k`, and how is `k` chosen without re-coupling weight to replicas?
- Should StaticWeights become the default for Split sources once `G` reads
  `guaranteedReplicas`?
