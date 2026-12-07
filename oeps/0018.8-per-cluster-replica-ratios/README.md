# OEP-0018.8: Per-cluster replica ratios for placement

**Status: implementable.** Phase 1, the ratio form, is implemented. Phase 2 of
the [Implementation sequence](#implementation-sequence), which retires the
integer form, is open.

**Key names.** The ratio lives on the plain keys `default`, `engine`,
`decoder` and `router`. A weight key holds only a `{min, max}` ratio.
[API](#api), [Rules](#rules) and [Validation](#validation) state this
contract.

The *first form* of this design put the ratios on separate keys
(`defaultReplicas`, `engineReplicas`, `decoderReplicas` and `routerReplicas`)
and kept integer weights on the plain keys. The API has neither.
[Rollback](#rollback), [Alternatives](#alternatives), every mention of Phase 2
and the first of the [Anticipated objections](#anticipated-objections) reason
about that first form.

This OEP follows [OEP-0018.6](../0018.6-component-cluster-affinity/README.md),
which gave each component its own Split weight, and
[OEP-0018.7](../0018.7-per-component-split-caps/README.md), which gave each
component its own per-cluster cap.

**Tl;dr:** In Split, a member cluster's `maxReplicas` comes from
`split.maxPerCluster`, and that cap is the same on every cluster. The source's
own `maxReplicas` is never read. So an operator cannot give two clusters
different ceilings, and the source's `maxReplicas` looks like a limit but
limits nothing. This OEP adds a min ratio and a max ratio per component on each
`clusterAffinity` term. A cluster's member `minReplicas` is its share of the
source's `minReplicas`, and its member `maxReplicas` is its share of the
source's `maxReplicas`. A later release removes `split.replicas` and
`split.maxPerCluster` for Split. An operator moves each Split source to the
ratios before upgrading to it.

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
  - [Recipes](#recipes)
  - [Anticipated objections](#anticipated-objections)
- [Design Details](#design-details)
  - [Allocation](#allocation)
  - [Losing or adding a cluster](#losing-or-adding-a-cluster)
  - [Movement](#movement)
  - [Validation](#validation)
  - [Migration](#migration)
  - [Rollback](#rollback)
  - [Status and metrics](#status-and-metrics)
  - [Implementation sequence](#implementation-sequence)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

Take a Split service on two clusters. The Engine declares `minReplicas: 12` and
`maxReplicas: 40`. cluster-a is the larger cluster and should run two thirds of
the Engines, and may grow to 30 of them. cluster-b should run the rest and stop
at 10.

Today the operator can give cluster-a twice cluster-b's weight, so the shares
come out 8 and 4. But the only ceiling is `split.maxPerCluster.engine`, and it
applies to both clusters. Setting it to 30 lets cluster-b grow to 30 too, so
the fleet may reach 60 Engines, well past the 40 the source declares. Setting
it to 10 stops cluster-a at 10. No setting gives 30 and 10.

With this OEP the operator writes:

```yaml
spec:
  engine:
    minReplicas: 12
    maxReplicas: 40
  placement:
    policy: ClusterAffinity
    mode: Split
    clusterAffinity:
    - weights:
        engine: {min: 2, max: 3}
      matchFields:
      - {key: metadata.name, operator: In, values: [cluster-a]}
    - weights:
        engine: {min: 1, max: 1}
      matchFields:
      - {key: metadata.name, operator: In, values: [cluster-b]}
```

cluster-a's member gets Engines 8 to 30 (12 × 2/3 and 40 × 3/4), and cluster-b's
gets 4 to 10. The members' minimums add up to the source's 12, and their
maximums add up to its 40.

Both `min` and `max` may be left out. A null `min` counts as 1, and a null
`max` counts as 1; each defaults on its own. So `{min: 2}` means min 2 and
max 1, `{max: 3}` means min 1 and max 3, and `{}` means min 1 and max 1, the
same as a matching term that gives no ratio (rule 6).

## Motivation

### Behavior before this OEP

A *member* is the copy of the InferenceService that the placer writes to one
cluster. A *share* is the number of replicas of one component the placer gives
one cluster; the placer writes it as the member's `minReplicas`. A *cap* is the
most replicas of that component the cluster may run; the placer writes it as
the member's `maxReplicas`, so the member's autoscaler moves between the two.
The *primary component* is the Engine, or the Decoder when there is no Engine.

In Split, `splitPlannedBounds` and `setPlannedReplicas` in
`pkg/controller/v1beta1/placement` do this:

1. The primary's fleet minimum is `split.replicas`, else the primary's
   `minReplicas`. Each other divided component has its own `minReplicas` as its
   fleet minimum, scaled to the primary's in their declared ratio.
2. Each component's fleet minimum is divided across the matched clusters by
   its weight (OEP-0018.6). A cluster's share is the member's `minReplicas`.
3. The member's `maxReplicas` is the component's cap from `split.maxPerCluster`
   (OEP-0018.7). A component without a cap is fixed at its share: the member's
   `maxReplicas` equals its `minReplicas`, so its autoscaler cannot grow.

The source's `maxReplicas` is read nowhere in Split. Single and All copy the
source's `minReplicas` and `maxReplicas` to every cluster unchanged; this OEP
does not touch them.

### The gap

1. **One cap for every cluster.** A cap from `split.maxPerCluster` applies to
   each matched cluster alike. Clusters of different size, or with different
   quotas, cannot get different ceilings. Weights let shares differ by cluster;
   nothing lets caps differ.
2. **The source's `maxReplicas` limits nothing, and nothing says so.** An
   operator who writes `maxReplicas: 9` on a Split source has written a fixed
   size, by their reading. With `split.maxPerCluster.engine: 5` on three
   clusters, the members may grow to 15. The member copies show 5 each; nothing
   shows where the source's 9 went.
3. **The fleet total of the caps is an accident.** With caps from
   `maxPerCluster`, the fleet ceiling is the cap times the number of matched
   clusters. Adding a cluster to the affinity raises the fleet ceiling by a
   whole cap, whether the operator meant it or not.

Worse: the obvious repair, raising each cap to fit the largest cluster, lets
every smaller cluster grow just as far, past its quota or its nodes.

### Goals

1. Each divided component can have a different ceiling on each cluster.
2. The source's `minReplicas` and `maxReplicas` are the fleet totals in Split:
   the members' minimums add up to the source's `minReplicas`, and their
   maximums add up to the source's `maxReplicas`.
3. The per-cluster values are ratios, so changing a total, or the set of
   matched clusters, recomputes every member without editing per-cluster
   numbers.
4. A source that uses the ratios cannot also use `split.replicas` or
   `split.maxPerCluster`, so no source has two sources of truth.
5. Any Split source can move to the ratios and keep the same members, and
   then `split.replicas` and `split.maxPerCluster` can be removed for Split.

### Non-Goals

- **SplitByCapacity.** Its weights come from verified hardware capacity, and it
  rejects `weights` today. It keeps `split.replicas` and `split.maxPerCluster`
  unchanged. See [Open Questions](#open-questions).
- **Single and All.** They copy the source's bounds to every cluster; nothing
  changes there.
- **Automatic failover.** An unreachable cluster keeps its share, as OEP-0018.4
  specifies. Ratios make the operator's edit cheaper; they do not move work on
  their own. See [Losing or adding a cluster](#losing-or-adding-a-cluster).
- **Matching.** Which clusters a term matches is unchanged.

## Proposal

### Terms

- **Member, share, cap, primary component:** as in
  [Behavior before this OEP](#behavior-before-this-oep).
- **Source totals:** a component's `minReplicas` and `maxReplicas` on the source
  InferenceService.
- **Replica ratio:** a pair `{min, max}` on a term for one component. `min`
  divides the source's `minReplicas`; `max` divides the source's
  `maxReplicas`. A ratio is a weight, not a replica count: `{min: 2}` on one
  cluster and `{min: 1}` on another give the first cluster twice the second's
  share, whatever the total. A null `min` or `max` counts as 1 (rule 6).
- **Ratio form, split form:** a Split source uses the *ratio form* when any
  term sets a weight key, and the *split form* otherwise (no weights, with or
  without `split.replicas` and `split.maxPerCluster`).
- **Integer form:** the form of OEP-0018.6, with an integer on each weight key
  beside the split block. OME cannot read a stored source in this form;
  [Migration](#migration) maps it to the ratio form.

### API

`ClusterAffinityWeights` holds a ratio per component:

```go
type ClusterAffinityWeights struct {
	Default *ReplicaRatio `json:"default,omitempty"`
	Engine  *ReplicaRatio `json:"engine,omitempty"`
	Decoder *ReplicaRatio `json:"decoder,omitempty"`
	Router  *ReplicaRatio `json:"router,omitempty"`
}

// ReplicaRatio divides the source's minReplicas and maxReplicas across the
// clusters a term matches. Both are ratios, not replica counts.
type ReplicaRatio struct {
	// Min divides the component's minReplicas. Null counts as 1.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Min *int32 `json:"min,omitempty"`
	// Max divides the component's maxReplicas. Null counts as 1.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Max *int32 `json:"max,omitempty"`
}
```

A weight key holds only a ratio. The API server refuses an integer there. It
also refuses any other key under `weights`, such as `engineReplicas`, as an
unknown field. The field documentation and the docs say plainly that the
values are ratios.

### Rules

1. **Each component takes its own key, then `default`.**

   | Component | Ratio |
   |---|---|
   | Engine | `engine`, else `default` |
   | Decoder | `decoder`, else `default`, else the Engine's |
   | Router | `router`, else `default`, else the Engine's |

   *Rationale:* this is the lookup order OEP-0018.6 gave the integer weights,
   so a migration keeps each component's lookup.

2. **Ratios on matching terms add.** When several terms match one cluster, the
   cluster's `min` ratio is the sum of their `min` ratios for that component,
   and likewise for `max`. A matching term that gives the component no ratio
   contributes `{min: 1, max: 1}`. *Rationale:* this is how the integer
   weights of OEP-0018.6 combine, so a cluster's ratio does not depend on how
   the terms are split up.

3. **A member's minimum is its share of the source's `minReplicas`.** The
   placer divides the component's `minReplicas` across the matched clusters by
   their `min` ratios, in whole replicas, with the apportionment Split uses
   today. A component whose ratios fall back to the primary's follows the
   primary's shares in their ratio of minimums, as today, so Engine and Decoder
   units stay paired. A component with its own ratios gets at least one replica
   on each cluster that runs the primary, as today. *Rationale:* keeps today's
   shares, including the pairing guarantees OEP-0018.6 relies on.

4. **A member's maximum is its share of the source's `maxReplicas`.** The placer
   divides the component's `maxReplicas` across the clusters that receive a
   member, by their `max` ratios, with the same apportionment, so the members'
   maximums add up to the source's `maxReplicas`. A matched cluster whose
   minimum share rounds to zero gets no member today (its desired replicas are
   0), so it gets no part of the maximum either; otherwise part of the fleet
   ceiling would sit on a cluster that runs nothing. *Rationale:* the source's `maxReplicas`
   becomes the fleet ceiling, which is what an operator reading the source
   expects.

5. **A maximum below the minimum is raised to the minimum.** Min and max ratios
   are independent, so a cluster's max share can come out below its min share
   (e.g. `{min: 3, max: 1}` beside `{min: 1, max: 3}`). Then the member's
   `maxReplicas` is its `minReplicas`. *Rationale:* the fleet minimum is the
   guarantee; a member that cannot hold its share breaks it. The cost: the
   members' maximums can then add up to more than the source's `maxReplicas`,
   by at most the raised amount. Status reports it
   ([Status and metrics](#status-and-metrics)).

6. **A null `min` or `max` counts as 1, each on its own.** `{min: 2}` is
   `{min: 2, max: 1}`, `{max: 3}` is `{min: 1, max: 3}`, and `{}` is
   `{min: 1, max: 1}`. So `{min: 2}` beside `{min: 1}` divides the minimum 2 to
   1 but the maximum 1 to 1; write `max` to divide the maximum too. When a null
   `max` puts a cluster's maximum below its minimum, rule 5 raises it.
   *Rationale:* one default for both values is easy to remember, and `{}`
   weighs the same as a matching term that gives no ratio (rule 2), so leaving
   a value out never changes a cluster's weight in a surprising way.

7. **No source `maxReplicas` means no autoscaling headroom.** When the source
   leaves a component's `maxReplicas` unset, each member's `maxReplicas` equals
   its `minReplicas`, as a component without a cap is today. The existing
   admission warning for a Split source with an `autoscalerPolicyRef` and no
   cap (`UnboundedSplitCeiling`) names `maxReplicas` in the ratio form.

8. **Routers are divided unless the ratios name only the Engine or Decoder.** In
   the ratio form, routers are divided when any term sets `default` or
   `router`, and every cluster runs the source's full router policy
   otherwise. *Rationale:* this is the rule OEP-0018.6 gave the integer
   weights, so a migrated source keeps its routers.

9. **Weights replace the split block.** See [Validation](#validation).
   *Rationale:* a source with both has two answers for one member, so OME
   refuses it rather than pick one silently.

### Recipes

**Equal clusters, autoscaling to a fleet ceiling.**

```yaml
engine: {minReplicas: 9, maxReplicas: 30}
placement:
  mode: Split
  clusterAffinity:
  - weights: {default: {min: 1}}
    matchFields: [{key: metadata.name, operator: In, values: [cluster-a, cluster-b, cluster-c]}]
```

Each cluster runs Engines 3 to 10.

**A small Decoder fleet weighted differently from the Engines.**

```yaml
engine:  {minReplicas: 12, maxReplicas: 24}
decoder: {minReplicas: 6,  maxReplicas: 9}
placement:
  mode: Split
  clusterAffinity:
  - weights:
      engine:  {min: 2, max: 2}
      decoder: {min: 1, max: 2}
    matchFields: [{key: metadata.name, operator: In, values: [cluster-a]}]
  - weights:
      engine:  {min: 1, max: 1}
      decoder: {min: 1, max: 1}
    matchFields: [{key: metadata.name, operator: In, values: [cluster-b]}]
```

cluster-a: Engines 8 to 16, Decoders 3 to 6. cluster-b: Engines 4 to 8, Decoders 3
to 3. Only the Engine and Decoder are named, so every cluster runs the full
router policy (rule 8).

### Anticipated objections

**Q. Why not change `default: 5` into `default: {min: 5, max: 10}` in place?**
A. A CRD field cannot be a number in one object and a map in another: a
structural schema allows one type per field, and the only built-in union is
int-or-string. Every stored object and every client decodes `default` as an
integer, so a map there fails to decode in any manager or client built before
the change. OEP-0018.7 hit the same wall with `maxReplicasPerCluster` and chose
a new field for the same reason.

**Q. OEP-0018.7 rejected reading `maxReplicas` as the per-cluster cap in Split,
because one field would then mean different things in different modes. Doesn't
this do the same?**
A. Partly, yes. OEP-0018.7's rejected alternative made `maxReplicas` a
per-cluster number in Split while Single and All copy it per cluster too; the
same number would have meant "per cluster" in every mode, which hid nothing.
Here `maxReplicas` becomes a *fleet total* in Split while staying per-cluster in
Single and All. That is a real difference across modes, and it is the
lesser evil: in Split today the field means nothing at all, and "the fleet may
not exceed the source's `maxReplicas`" is what an operator reading a Split
source already assumes. The field documentation and the docs must say it per
mode. The alternative is an explicit fleet total under `placement`
([Alternatives](#alternatives), option 4).

**Q. Why ratios and not per-cluster replica counts?**
A. With counts, every change to a total, and every cluster added to or removed
from the affinity, means recomputing and editing each cluster's numbers by
hand. With ratios, one edit recomputes every member, and the members always add
up to the source totals.

**Q. Why raise a too-small maximum instead of holding the plan, as OEP-0018.7
holds a share above its cap?**
A. OEP-0018.7's cap is a number the operator wrote; a share above it is a real
conflict, so holding names it. Here the maximum is derived from two ratios the
operator wrote for different totals; a max share below the min share is a
rounding or ratio mismatch, not a declared limit. Holding would stop the whole
plan over a ceiling nobody wrote down. The raised amount is reported instead.

## Design Details

### Allocation

The ratio resolver sits next to the weight resolver:

1. `pkg/placement/affinity/selector.go`: `termRatio` resolves a term's ratio
   for one component, with the lookup of rule 1, and a `Match` carries the
   summed `min` and `max` ratios of rule 2.
2. `pkg/controller/v1beta1/placement/split_plan.go`: in the ratio form, the
   primary's fleet minimum is the primary's `minReplicas` (there is no
   `split.replicas`), and the primary's targets come from `min` ratios. The
   split-form path is unchanged.
3. `pkg/controller/v1beta1/placement`: `splitPlannedBounds`
   computes each component's member maximum by dividing the component's
   `maxReplicas` by the `max` ratios (rule 4), then raises it to the share
   (rule 5). `setPlannedReplicas` writes it unchanged.
4. The offline projection (`placement/projection.go`) uses the same path, so a
   projected member matches the member the placer writes.
5. The accepted plan records each cluster's `max` ratios beside its integer
   weights (`CandidateAllocationStatus` and `ComponentMatches[]` gain
   `maxWeight` beside `weight`), and the plan's input digest covers them. Both
   also gain `minWeight`, which replaces `weight` over time. `minWeight`, when
   present, equals `weight`, in both forms. A plan accepted before `minWeight`
   existed carries only `weight`, so readers fall back to `weight` when
   `minWeight` is absent. `weight` cannot be removed until every stored plan
   carries `minWeight`. The input digest and the plan ID leave `minWeight` out,
   so a plan stored before it existed keeps its digest, ID and revision on
   upgrade. Member
   bounds take the ratios from the accepted plan, while member maximums divide
   the live `maxReplicas`; the digest covers the spec, so a new plan follows
   such an edit at once.

The apportionment is the one Split uses today (`allocation.Apportion` and the
`protocol.Apportion*` helpers): whole replicas, totals preserved exactly.

### Losing or adding a cluster

OEP-0018.4 divides shares across the *matched* clusters: registered
WorkloadClusters that match the affinity and are not being deleted. This OEP
keeps that.

- **A matched cluster becomes unreachable.** It still matches, so it keeps its
  share; the share stays pending and the other clusters do not grow. This is
  OEP-0018.4's behavior, unchanged.
- **A cluster stops matching** (the operator removes it from the affinity, or
  its registration is deleted). The next plan divides the source totals across
  the clusters that remain. Each remaining cluster's minimum and maximum grow;
  the fleet totals stay.

Example: Engines `minReplicas: 9`, `maxReplicas: 30`, equal ratios on three
clusters give 3 to 10 each. With cluster-c removed from the affinity, the other
two get 5 and 4 to 15 each (9 has no even split, so one cluster carries the
extra replica).

With the split form, the same removal keeps each remaining cap at its
`maxPerCluster` value, so the fleet ceiling drops by one cap.

### Movement

A share change in place, without a member leaving or draining, needs the
member's autoscaler to run above its share. Today that requires a cap on the
primary component (`split_executor.go`). In the ratio form it requires a source
`maxReplicas` on the primary above its `minReplicas`.

During a move, the new plan's maximums are divided over the clusters the new
plan assigns. A cluster that is draining (the new plan gives it no replicas) is
fixed at its current share until it leaves: its member's `maxReplicas` equals
its `minReplicas`, so it cannot grow while it drains. So while a cluster
drains, the fleet may briefly run above the source's `maxReplicas`, by at most
the draining cluster's current share. Example: Engines `minReplicas: 9`,
`maxReplicas: 30` over three clusters at 3 to 10 each; the operator removes
cluster-c; the remaining two may grow to 15 each while cluster-c, fixed at 3,
drains, so the fleet ceiling is 33 until cluster-c is gone.
*Rationale:* placement moves already allow this order of overshoot, since a move
may hold one extra copy of the desired allocation (`placement.maxSurge`
documentation). Holding the remaining clusters at their old maximums until the
drain ends would slow every move to protect a ceiling the move already exceeds.
Nothing else in movement changes.

### Validation

| Input | Rule | Enforced by |
|---|---|---|
| A key under `weights` other than `default`, `engine`, `decoder` and `router` (for example `engineReplicas`) | Rejected as an unknown field. | CRD (schema). |
| Any weight key with `split.replicas` or `split.maxPerCluster` | Rejected. | CRD (CEL on `PlacementSpec`) and Go. |
| Any weight key outside `mode: Split` | Rejected. | CRD (CEL on `PlacementSpec`) and Go. |
| An integer on a weight key (`default: 3`) | Rejected: a key holds a ratio. | CRD (type `object`). |
| `min`, `max` | Each optional; when set, at least 1. A null value counts as 1 (rule 6). | CRD (`Minimum`). |
| A key for a component the source does not declare | Rejected. | Go. |
| A ratio-form Split source with an `autoscalerPolicyRef` on a component without `maxReplicas` | Admission warning (`UnboundedSplitCeiling`). | Go. |

The CRD rules check a source when it reaches the API server.
[Before upgrading](#before-upgrading) says how an operator can catch a mixed
manifest earlier.

#### Tests for the no-mixing rule

Two unit tests keep the no-mixing rule from regressing (items 1 and 3), and a
test against a real API server should prove the refusal (item 2).

1. **The generated CRD checks placement weights** (unit test).
   `TestInferenceServiceCRD_RatioRules` checks that weights require Split placement without a separate split block.
   It also checks the four weight keys and their optional bounds.
   The test reads the CRD that `make manifests` generates, so a missing rule fails the test before an API server receives the CRD.
   [Placement schema test](../../pkg/apis/ome/v1beta1/placement_types_test.go)
2. **A real API server should refuse every mix** (envtest). A table of
   sources, each created against envtest:

   | Source | Expected |
   |---|---|
   | weight keys only | admitted |
   | a key other than the four, such as `engineReplicas` | refused as an unknown field |
   | an integer on a weight key | refused |
   | ratio form with `split.replicas` | refused |
   | ratio form with `split.maxPerCluster` | refused |
   | ratio form in `mode: SplitByCapacity`, `All` or `Single` | refused |
   | an unweighted Split source with `split.replicas` and `split.maxPerCluster` | admitted |

   *Rationale:* CEL rules can be written correctly and still never fire (a
   wrong `has()` path, a rule on the wrong type). Only a real API server proves
   the refusal.
3. **No example in the docs mixes the forms** (unit test). A
   test reads every InferenceService YAML block in
   `docs/multicluster-placement.md` and runs the same checks the CRD rules
   express, as Go validation, and no YAML block gives a weight key an integer. *Rationale:* the docs are where operators
   copy manifests from; a mixed example would teach the mistake the rule
   refuses.

### Migration

An integer-form source moves to the ratio form with the same members when each
term's integer weight becomes the `min` ratio, every term's `max` is 1, and the
source's `maxReplicas` is the old cap times the number of matched clusters:

| Integer form | Ratio form |
|---|---|
| `weights: {default: 3, decoder: 2, router: 1}` | `weights: {default: {min: 3, max: 1}, decoder: {min: 2, max: 1}, router: {min: 1, max: 1}}` |
| `split.replicas: R` | the primary's `minReplicas: R` |
| `split.maxPerCluster: {engine: 6, decoder: 4, router: 6}` over 3 matched clusters | `engine.maxReplicas: 18`, `decoder.maxReplicas: 12`, `router.maxReplicas: 18` |
| no `maxPerCluster` for a component | that component's `maxReplicas` left unset (rule 7 fixes each member at its share) |

Equal `max` ratios split the source `maxReplicas` evenly, so with `N` matched
clusters and old cap `C` every member gets exactly `C`, as before. A component
with no old cap must leave `maxReplicas` unset rather than set it to its
`minReplicas`: equal `max` ratios would split that total evenly, so a cluster
with a small share would get a ceiling above its share (weights 3/2/1 and a
minimum of 6 would give the smallest cluster 2 instead of 1). The offline
projection must give byte-identical members before and after each migrated
manifest. Compare the two projections for every manifest before applying it.

A component whose old cap was *scaled* from the primary's (OEP-0018.7, rule 1)
has no key of its own; its new `maxReplicas` is the scaled cap times `N`.

Two cases need more than the table:

- **`split.replicas` that differs from the primary's `minReplicas`.** Today the
  other components' fleet minimums are scaled by `split.replicas` divided by the
  primary's `minReplicas`. Moving `R` into the primary's `minReplicas` must
  rescale each other component's `minReplicas` the same way, so their shares
  stay the same.
- **Overlapping terms.** Ratios add over matching terms (rule 2), so with every
  `max: 1` a cluster matched by two terms gets twice the maximum. The migration
  first rewrites the affinity so each cluster is matched by exactly one term;
  where that is not possible, it sets each term's `max` so every cluster's sum
  is equal.

A source the recipe cannot reproduce exactly is migrated by hand, with its
projected-member diff reviewed before it is applied.

#### Before upgrading

Phase 2 of the [Implementation sequence](#implementation-sequence) retires the
integer form in two releases. An operator prepares each control plane before
upgrading it:

1. **Before the release that refuses the integer form (Phase 2a).** Move each
   Split source to the ratio form, by the recipe above or by hand. Check that
   the projected members are identical for each manifest.
2. **Before the release that removes the integer weight keys (Phase 2b).**
   Count, across every namespace of that control plane, the sources that still
   set them. The count must be 0.
   [Phase 2b](#implementation-sequence) states what a missed source costs.

The no-mixing rule of [Validation](#validation) needs no step before an
upgrade, because the API server refuses a mixed source. An operator can add the
same check to whatever lint runs on their manifests, so a mixed manifest fails
before it reaches the API server.

### Rollback

- **To a manager without this OEP, with the CRD rolled back too.** The API server
  prunes the unknown `*Replicas` keys from stored objects. A migrated source
  then has no weights and no caps: every matched cluster weighs one, routers are
  divided, and each member is fixed at its even share. Nothing drops below an
  even share, but shares and ceilings change. Move each source back to the
  integer form *before* rolling back.
- **To a manager without this OEP, with the new CRD kept.** The manager ignores
  the keys it does not know, with the same result as above. Same advice.
- **To a release that has this OEP.** Plans are recomputed unchanged. Upgrade
  the CRDs before the controller. A new controller on the old CRD writes a plan
  whose `minWeight` the API server drops. The controller reports
  `PlanNotPersisted` for one reconcile, then continues with plans that carry
  only `weight`.

### Status and metrics

- Each member's `minReplicas` and `maxReplicas` are visible on its copy, as
  today. Phase 1 adds no fleet-total field to the placement status; one can
  follow if operators need to alert on it ([Open Questions](#open-questions)).
- When rule 5 raises any maximum, the placer raises one Warning event on the
  source naming the component, the cluster, and the amount the members'
  maximums exceed the source's `maxReplicas`. *Decision:* an event is enough for
  Phase 1; a status condition can follow if operators need to alert on it.
- The gauge `ome_isvc_placement_split_max_replicas_per_cluster` keeps reporting
  the primary's cap in the split form, and reports nothing new for the ratio
  form in Phase 1. A per-member maximum gauge is deferred
  ([Open Questions](#open-questions)).

### Implementation sequence

1. **Phase 1, the ratio form.** API types and CRD rules
   (`pkg/apis/ome/v1beta1/cluster_affinity_types.go`, `placement_types.go`);
   generated deepcopy, OpenAPI, CRDs and clients; the resolver, planner,
   member bounds and projection; Go validation and the warning;
   `docs/multicluster-placement.md`. The CRD rules of
   [Validation](#validation) land here.
2. **Phase 2, retiring the integer form, in two steps.**
   [Before upgrading](#before-upgrading) lists what an operator does before
   each step's release.
   - **2a, refuse.** A CRD rule refuses the integer weight keys,
     `split.replicas` and `split.maxPerCluster` on any `mode: Split` source.
     The fields stay in the schema, so objects stored with them still read,
     older clients keep working, and a rollback loses nothing. `split` stays for
     SplitByCapacity.
   - **2b, remove (a later release).** The integer weight keys leave the Go
     type and the CRD schema. An operator counts the sources that still set
     them before upgrading a control plane to this release, and the count must
     be 0, as OEP-0018.7 requires before the release that removes
     `maxReplicasPerCluster`. On a control plane where a source still sets
     them, the API server would prune them from the stored object. The placer
     would then re-plan that source as if it had no weights: every cluster
     weighing one, and pods moved across clusters with no error.

## Test Plan

- **Resolver:** each component's ratio lookup (rule 1); summing over matching
  terms, with a term that gives no ratio counting `{1, 1}` (rule 2); a null
  `min`, a null `max` and `{}`, each counting 1 (rule 6), and a null `max`
  below `min` raised by rule 5.
- **Member bounds:** the [Summary](#summary) example (8 to 30, 4 to 10); equal
  ratios; independent Decoder ratios with at least one per primary cluster;
  a Decoder that follows the primary keeps paired units; a max share below the
  min share is raised (rule 5); no source `maxReplicas` fixes each member at its
  share (rule 7).
- **Totals:** for random ratios and totals, the members' minimums add up to the
  source's `minReplicas`, and the maximums add up to its `maxReplicas` unless
  rule 5 raised one.
- **Routers:** divided with `default` or `router`; full router policy when
  only Engine or Decoder ratios are named (rule 8).
- **Losing a cluster:** removing a cluster from the affinity re-divides both
  totals over the rest; an unreachable matched cluster keeps its share.
- **Migration:** for each integer-form recipe in the docs and in
  OEP-0018.6/0018.7, the ratio-form equivalent projects identical members.
- **Validation (envtest, real API server):** the mixing table in
  [Tests for the no-mixing rule](#tests-for-the-no-mixing-rule); `min: 0` and
  `max: 0` are rejected; an undeclared component's key is rejected; the
  warning fires.
- **CRD content:** the generated CRD carries the mixing rules.
- **Docs examples:** no InferenceService example in
  `docs/multicluster-placement.md` mixes the forms.
- **Two member clusters:** a test with one control plane and two member
  clusters should check that the members get Engines 8..30 and 4..10 from the
  Summary source, and that removing one member from the affinity moves both
  totals to the other.
- **Phase 2a:** the CRD refuses `split.replicas`, `split.maxPerCluster` and
  integer weights in Split, and a source stored with them before 2a still reads;
  SplitByCapacity still accepts `split`.
- **Phase 2b:** the integer weight keys are absent from the CRD, and the
  [Before upgrading](#before-upgrading) count returns 0 against envtest.

## Graduation Criteria

- **Alpha:** Phase 1 is implemented; both forms work; mixing is rejected.
- **Beta:** Phase 2a refuses the integer form in Split.
- **Stable:** Phase 2b removes the integer weight keys from the schema. An
  operator runs the [Before upgrading](#before-upgrading) count before the
  upgrade, and it must be 0.

## Drawbacks

- **One field, two meanings across modes.** The source's `maxReplicas` is a
  fleet total in Split and a per-cluster bound in Single and All
  ([objection](#anticipated-objections)).
- **Ratios that read like counts.** `default: {min: 5}` reads as "5
  replicas" to a reader who skips the docs. The cost is a misread: the members
  still add up to the source totals, so the fleet size is what the source says.
- **Two forms until Phase 2.** Tools and docs must describe both meanwhile.
- **Rule 5 can exceed the source's `maxReplicas`.** Bounded by the raised amount
  and reported, but real.

## Alternatives

1. **New `*Replicas` keys inside `weights` (chosen).** Additive, fully
   validated, no conversion. Cost: new names beside the old ones until Phase 2.
2. **A sibling block on the term** (e.g. `shares: {default: {min, max}}`).
   Equivalent to option 1. Rejected because it puts a second block on each
   term, with the same component keys as `weights`.
3. **A new API version (`v1beta2`)** where `weights.<component>` is `{min, max}`,
   with a conversion webhook. Needs no new key names. Rejected: it adds a
   conversion webhook and a storage-version migration to the whole
   InferenceService API for one field.
4. **An explicit fleet total under `placement`** (e.g. `split.maxReplicas`)
   instead of reading the source's `maxReplicas`. Avoids the two-meanings
   drawback. Rejected for now: it keeps a third place to declare a bound, and
   [goal 5](#goals) is to remove the `split` fields. Revisit if the
   two-meanings trade is rejected.
5. **A field that is a number or a map** (`x-kubernetes-preserve-unknown-fields`).
   Rejected: the field loses schema validation, so typos pass silently.
6. **Per-cluster replica counts instead of ratios.** Rejected: every total change
   and every affinity change needs hand-computed edits
   ([objection](#anticipated-objections)).

## Open Questions

- **`min: 0`.** Should a cluster be allowed a zero minimum and a positive ceiling,
  i.e. scale-only overflow capacity? It needs at-least-one rules for paired
  components to bend. Out of scope until someone needs it. Owner: TBD.
- **Alerting on rule 5.** Phase 1 raises an event; whether a status condition,
  or a per-component fleet total of member maximums in the placement status, is
  also needed. Owner: TBD.
- **The gauge.** Keep `ome_isvc_placement_split_max_replicas_per_cluster` for the
  split form only, or add a per-member maximum gauge. Owner: TBD.
- **SplitByCapacity.** If it ever needs per-cluster ceilings, it could divide the
  source's `maxReplicas` by capacity. Out of scope until a source needs it.
