# OEP-0018.7: Per-component split caps

**Status: implemented.** `split.maxPerCluster` caps each component on one
cluster. It is the only per-cluster cap: the API has no
`split.maxReplicasPerCluster`, and [Migration](#migration) covers the upgrade.

This OEP follows [OEP-0018.6](../0018.6-component-cluster-affinity/README.md),
which gave each component its own Split weight and listed per-component split
fields as a later OEP.

**Tl;dr:** `split.maxReplicasPerCluster` caps only the Engine. Every other
component's cap is the Engine's cap scaled by a ratio of minimums, so an operator
cannot let Engines grow to 30 on a cluster while holding routers to 12. This OEP
adds `split.maxPerCluster`, one cap per component plus a `default`. A source
that caps only the Engine keeps its plan.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Behavior before this OEP](#behavior-before-this-oep)
  - [The gap](#the-gap)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Terms](#terms)
  - [API](#api)
  - [Rules](#rules)
  - [Anticipated objections](#anticipated-objections)
- [Design Details](#design-details)
  - [Allocation](#allocation)
  - [Movement](#movement)
  - [Validation](#validation)
  - [Migration](#migration)
  - [Status and metrics](#status-and-metrics)
  - [Implementation](#implementation)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

Take a Split service with 10 Engines and 20 routers over 2 clusters, and
`split.maxReplicasPerCluster: 30`. Each cluster runs its share of Engines and
may autoscale them up to 30. OME scales that cap to the routers by the ratio of
their minimums: 30 × 20 / 10 = 60. So each cluster's router autoscaler may grow
to 60 routers. The operator wanted at most 12, and has no field to say so.

This OEP changes three things:

- `split.maxPerCluster` holds one cap per component, keyed `engine`,
  `decoder`, `router`, plus `default` for every component the map does not
  name. With `maxPerCluster: {engine: 30, router: 12}`, each cluster's Engines
  may grow to 30 and its routers to 12.
- A component's share above its own cap holds the plan, as an Engine share
  above the Engine's cap does.
- `split.maxReplicasPerCluster` is removed. `maxPerCluster: {engine: 30}` caps
  exactly as `maxReplicasPerCluster: 30` did.

## Motivation

### Behavior before this OEP

A *share* is the number of replicas of one component the placer gives one
cluster. A *cap* is the most replicas of that component the cluster may run.
The placer writes the share as the member copy's `minReplicas` and the cap as
its `maxReplicas`, so the member's autoscaler moves between the two.

The *primary component* is the Engine, or the Decoder when the service has no
Engine. Its count is the placement unit.

`split.maxReplicasPerCluster` caps the primary component. Each other divided
component (a Decoder, or routers that Split divides) gets the primary's cap
scaled by the ratio of their fleet minimums, rounded up. Zero means no cap: a
member's maximum equals its share, so its autoscaler cannot grow. A primary
share above the cap holds the whole plan (`PlacementConverged=False`, reason
`AllocationUnresolved`). So does the share of a component split by its own
weights, when it exceeds its scaled cap.

### The gap

Scaled caps cannot be set on their own. The router cap is the Engine cap times
the router-to-Engine ratio of minimums. Raising the router minimum to add
headroom raises the router cap with it, and lowering the Engine cap to bound the
routers also bounds the Engines.

Worse: the scaled cap is invisible in the source. An operator reading
`maxReplicasPerCluster: 30` does not see that the router autoscaler may reach
60 on every cluster. If they read the member copy, they see 60 and cannot tell
where it came from.

### Goals

1. Each divided component can carry its own cap on one cluster, set in the
   Split block.
2. A source that caps only the Engine plans exactly as it did under
   `maxReplicasPerCluster`. Moving from `maxReplicasPerCluster: N` to
   `maxPerCluster: {engine: N}` changes no member.
3. The keys read like `weights`: `engine`, `decoder`, `router`, and a
   `default` for the components the map does not name.
4. A share above any cap holds the plan rather than running past it.

### Non-Goals

- Moving `split.replicas`, the fleet minimum, into a per-component field. It
  keeps its current meaning.
- Caps in Single and All, which copy the source's bounds to every cluster
  instead of splitting them.
- Capping a router that Split does not divide. Such a router keeps the source's
  full router policy on every cluster (OEP-0018.6, rule 4).

## Proposal

### Terms

- **Share, cap, primary component:** as defined in
  [Behavior before this OEP](#behavior-before-this-oep).
- **Declared cap:** the cap the source writes for a component in
  `maxPerCluster`.
- **Scaled cap:** the primary's declared cap times the component's ratio of
  fleet minimums, rounded up. It applies only to a component without a declared
  cap.

### API

```yaml
spec:
  engine:
    minReplicas: 10
  router:
    minReplicas: 20
  placement:
    policy: ClusterAffinity
    mode: Split
    split:
      maxPerCluster:
        engine: 30
        router: 12
```

```go
type SplitSpec struct {
	Replicas      *int32
	MaxPerCluster *SplitCeilings // +optional
}

// +kubebuilder:validation:MinProperties=1
type SplitCeilings struct {
	Default *int32 // +kubebuilder:validation:Minimum=1
	Engine  *int32 // +kubebuilder:validation:Minimum=1
	Decoder *int32 // +kubebuilder:validation:Minimum=1
	Router  *int32 // +kubebuilder:validation:Minimum=1
}
```

`SplitSpec` has no `maxReplicasPerCluster`.

### Rules

1. **Each component takes its own key, then `default`.**

   | Component | Cap |
   |---|---|
   | Engine | `engine`, else `default` |
   | Decoder | `decoder`, else `default`, else the scaled cap |
   | Router | `router`, else `default`, else the scaled cap |

   Without an Engine, the Decoder takes the Engine's row and is the primary.
   *Rationale:* this is the order `weights` uses, so one rule reads both blocks.

2. **`default` is a cap, not a scale.** `maxPerCluster: {default: 18}` caps every
   component at 18. *Rationale:* `default` means "every component this map does
   not name", as `weights.default` does. The scaled behavior stays available:
   a map with only an `engine` key scales the others, as
   `maxReplicasPerCluster` did.

3. **A component without a cap is fixed at its share**, as it was without
   `maxReplicasPerCluster`.

4. **A share above a cap holds the plan.** *Rationale:* running past the cap
   would break the bound the operator set, and quietly lowering the share would
   break the fleet minimum. Holding is what the Engine cap already does. Only a
   component split by its own weights, or with a declared cap, is checked. A
   share that follows the primary's shares is the primary's share scaled by the
   ratio of minimums, rounded to a neighbouring integer. The primary's share is
   at most its cap, so that share is at most the scaled cap, and checking it
   would change nothing.

5. **`router` requires divided routers.** In Split, routers are divided unless
   the terms set weights that name only the Engine or the Decoder
   (OEP-0018.6, rule 4). SplitByCapacity never divides them. An undivided
   router keeps the source's bounds, so a `router` key there would do nothing
   and is rejected. `default` is allowed there; it caps only the divided
   components.

6. **Keys name declared components.** A `decoder` key on a service without a
   Decoder is rejected, as `weights.decoder` is.

### Anticipated objections

**Q. Why not change `maxReplicasPerCluster` into a map in place?**
A. Every stored object and every client decodes that field as an integer. A map
there fails to decode in any manager or client built before the change, and a
rollback could not read objects written after it. A new field is additive: old
readers ignore it.

**Q. Why does `default` not scale, when the old field did?**
A. Two meanings for one word across `weights` and `maxPerCluster` would be a
trap. The old field's meaning has an exact spelling: `{engine: N}`.

**Q. Why hold the plan instead of clamping the cap up to the share?**
A. A clamped cap hides the conflict, so the operator never learns the cap is
too small. A held plan names the component, the cluster and both numbers.

## Design Details

### Allocation

One resolver turns the split block into a cap per component:
`splitMinimums.ceilings` in `pkg/controller/v1beta1/placement`,
which reads `SplitSpec.Ceiling` for each declared cap.

- The primary's cap limits the primary apportionment, as
  `maxReplicasPerCluster` did.
- `desiredSplitPlan` holds the plan when a secondary share exceeds its
  cap ([rule 4](#rules)), naming the field: `router share 2 on cluster
  "cluster-a" exceeds its ceiling of 1 replicas from split.maxPerCluster`.
- `splitPlannedBounds` writes each component's cap as the member's maximum.

### Movement

A share change in place, without a member leaving or draining, needs the
member's autoscaler to run above its share. So it still needs a cap on the
primary component, which `maxPerCluster` gives. Nothing else in movement
changes.

### Validation

| Input | Rule | Enforced by |
|---|---|---|
| `maxPerCluster` | At least one key; each key at least 1. | CRD (`MinProperties`, `Minimum`). |
| `maxReplicasPerCluster` | Unknown field: rejected under strict field validation, dropped otherwise. | CRD (no such property). |
| A key for an undeclared component | Rejected. | Go. |
| `router` where routers are not divided | Rejected. | Go. |
| A Split source with an `autoscalerPolicyRef` on a component without a cap | Admission warning (`UnboundedSplitCeiling`), which names `maxPerCluster`. | Go. |

### Migration

`maxReplicasPerCluster: N` and `maxPerCluster: {engine: N}` give the same plan:
the same shares, the same caps on every component. When the service has no
Engine, the equivalent key is `decoder`. Before upgrading to a release without
the old field, check that no source sets it. The count must be 0:

```sh
kubectl get inferenceservices.ome.io -A -o json | jq '[.items[] | select((.spec.placement.split.maxReplicasPerCluster // 0) > 0)] | length'
```

**Rollback.** A manager from before this OEP does not know `maxPerCluster`.
It plans a source that uses it as if the source had no cap, so every member is
fixed at its share and its autoscaler cannot grow. Nothing shrinks below the
share. To roll back that far without losing autoscaling headroom, move each
source back to `maxReplicasPerCluster` first. Rolling back to a release that
reads `maxPerCluster` computes the same plans.

### Status and metrics

Status does not change. The gauge `ome_isvc_placement_split_max_replicas_per_cluster`
keeps its name and reports the primary component's cap from `maxPerCluster`.

### Implementation

1. `pkg/apis/ome/v1beta1/placement_types.go`: `SplitCeilings`,
   `SplitSpec.MaxPerCluster`, the CRD rule and `SplitSpec.Ceiling`. `SplitSpec`
   has no `MaxReplicasPerCluster`. Generated: deepcopy, OpenAPI and CRDs.
2. `pkg/controller/v1beta1/placement`: the resolver, the primary limit, the
   hold check, member bounds, the in-place condition and the gauge read caps
   through it.
3. `pkg/validation`: the rules in [Validation](#validation) and the warning.
4. `docs/multicluster-placement.md`: a Per-cluster caps section.

## Test Plan

- `SplitSpec.Ceiling`: each component's key, then `default`.
- Member bounds over two clusters: no cap; an `engine` key; a `router` key
  alone; `default` beside `router`.
- Holds: a router, a Decoder that follows the Engine, and an Engine through
  `default`, each above its cap.
- A raised Engine minimum ends the surge pause under an `engine` key.
- Validation: undeclared keys, `router` with undivided routers and in
  SplitByCapacity, `default` with undivided routers.
- The CRD carries the keys and their minimums, and no `maxReplicasPerCluster`.
  The API server rejects an empty map, a zero cap, an unknown key and
  `maxReplicasPerCluster`.
- A source stored with `maxReplicasPerCluster` under the earlier schema still
  reads and validates after the upgrade, without the field.
- A test with one control plane and two member clusters should check that the
  members get Engines 2..3 and routers 2..6 and 1..6 from
  `maxPerCluster: {engine: 3, router: 6}`.

## Graduation Criteria

- Alpha: `maxPerCluster` is implemented, and the deprecated
  `maxReplicasPerCluster` still works.
- Beta: `maxReplicasPerCluster` is removed. An operator runs the
  [Migration](#migration) check before the upgrade, and it must count 0.

## Drawbacks

- Between Alpha and Beta, two fields carry caps, so tools and docs must
  describe both.
- `default` does not scale. An operator who reads `default` as "the old field"
  gets every component capped at the same number. The docs and the
  [rule](#rules) say so explicitly; the cost is a misread, not an outage, since
  a too-low cap holds the plan with a message.

## Alternatives

1. **Change `maxReplicasPerCluster` to a map in place.** Rejected: it breaks
   decoding for every older reader ([objections](#anticipated-objections)).
2. **Read each component's `maxReplicas` as its per-cluster cap in Split.**
   Rejected: `maxReplicas` already means the source's own bound, which Single
   and All copy to every cluster. Split ignores it today, and giving it a second
   meaning per mode would make one field read differently in two modes.
3. **Make `default` scale like the old field.** Rejected: it gives `default`
   two meanings across `weights` and `maxPerCluster`, and `{engine: N}` already
   spells the scaled behavior.
4. **A new map keyed by component plus `default`.** The old field stays
   beside it, deprecated, for one stage and is then removed. Chosen.

## Open Questions

- **Router caps in SplitByCapacity.** SplitByCapacity does not divide routers
  today, so it rejects a `router` key. If it starts dividing them, rule 5 must
  allow the key there.
