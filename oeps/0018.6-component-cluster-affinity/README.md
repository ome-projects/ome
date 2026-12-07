# OEP-0018.6: Per-component weights for placement

**Status: implemented.** Each `clusterAffinity` term carries an optional
`weights` block, and `weights` is the only way to weigh a term. A Split source
without weights divides its routers, as `weights.default: 1` on every term
would.

The *first form* of this API gave each component its own list of affinity
terms, under the `componentAffinity` field and `policy: ComponentAffinity`.
The API has neither, and [Migration](#migration) covers the move from the
first form.

[OEP-0018.8](../0018.8-per-cluster-replica-ratios/README.md) replaces each
integer weight with a `{min, max}` ratio. This document writes weights as
integers: read `engine: 2` as `engine: {min: 2}`.

This OEP extends [OEP-0018.4](../0018.4-cluster-affinity-placement/README.md):
Decoder minimums follow the prefill:decode ratio, a placement move sizes its
own surge, and affinity weights have no upper bound. It adds one thing on top:
separate Split weights for each component. In this document, *today* means
placement as OEP-0018.4 defines it, without this OEP.

**Tl;dr:** Today one list of affinity terms decides where every component of an
InferenceService runs, and in what shares. An operator who wants decode split
evenly while prefill stays 2:1 cannot say so. This OEP gives each term an
optional `weights` block with one weight per component (`engine`, `decoder`,
`router`, and a `default`). The terms still select clusters once, for the whole
service: the Engine anchors the placement, and every component runs on exactly
the clusters that hold an Engine. A service without `weights` keeps today's
Engine and Decoder plan, and its routers are divided across its clusters.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Behavior before this OEP](#behavior-before-this-oep)
  - [Two gaps in that behavior](#two-gaps-in-that-behavior)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Terms](#terms)
  - [API](#api)
  - [Recipes](#recipes)
  - [Placement rules](#placement-rules)
  - [Modes](#modes)
  - [Anticipated objections](#anticipated-objections)
- [Design Details](#design-details)
  - [Allocation](#allocation)
  - [Movement](#movement)
  - [Status](#status)
  - [Routing](#routing)
  - [Member protocol](#member-protocol)
  - [Validation](#validation)
  - [Migration](#migration)
  - [Implementation](#implementation)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

Take a prefill/decode (P/D) service with 4 prefill and 12 decode instances,
split across `cluster-a` and `cluster-b` with weights 2:1. OME places 3 prefill
and 9 decode on `cluster-a`, and 1 prefill and 3 decode on `cluster-b`. The
Decoder follows the Engine's shares.

Now suppose `cluster-b` has accelerators better suited to decode, and the
operator wants decode split evenly while prefill stays 2:1. Today there is no
way to write that: one term list carries one set of weights for every
component.

This OEP changes three things:

- Each `clusterAffinity` term gains an optional `weights` block. A term still
  selects clusters for the whole service; the block only sets each component's
  share of the clusters it matches.
- In Split, a Decoder with its own weights is apportioned by them over the
  clusters that hold an Engine. With the example above, that gives `cluster-a`
  3 prefill and 6 decode, and `cluster-b` 1 prefill and 6 decode.
- In Split, Router replicas are divided across those clusters: by the Engine
  shares when no term sets weights, and by the router weights when a term sets
  `default` or `router`. Weights that name only the Engine or the Decoder keep
  the full Router policy on every cluster, as today.

A term has no scalar `weight`; it weighs components only through `weights`.

Everything else stays as OEP-0018.4 defines it:
- The Engine is the placement unit.
- The Decoder follows the Engine's shares when the weights agree.
- A move may hold one extra full copy of the desired allocation.

## Motivation

### Behavior before this OEP

This table describes placement without this OEP. The second column names the
code that holds each behavior.

| Behavior | Where | Effect |
|---|---|---|
| One term list selects clusters, and sets Split weights, for every component. | `PlacementSpec.ClusterAffinity` in [`placement_types.go`](../../pkg/apis/ome/v1beta1/placement_types.go) | Components cannot have different weights. |
| The Engine is the placement unit. Each cluster's Decoder minimum is its share of `decoder.minReplicas`, apportioned over the clusters' Engine shares. A cluster with an Engine gets at least one Decoder, and the plan holds if there are fewer Decoders than such clusters. | `memberShares` in [`ratio_floors.go`](../../pkg/controller/v1beta1/placement/ratio_floors.go); `ApportionReplicaFloors` in [`floors.go`](../../pkg/placement/protocol/floors.go) | P/D ratios survive placement, but only as one shared distribution. |
| Placement bounds only the Engine and the Decoder on a cluster, so every cluster runs the source's full Router policy. | `setPlannedReplicas`: a component without a planned bound keeps its policy. | Router replicas cannot follow a cluster's share. |
| A move may hold one extra full copy of the desired allocation; `maxSurge` is ignored. | `allocation/transition.go`; [OEP-0018.4](../0018.4-cluster-affinity-placement/README.md) | Moves need no per-service surge setting. |
| Affinity weights have no upper bound. | `ClusterAffinityTerm` in [`cluster_affinity_types.go`](../../pkg/apis/ome/v1beta1/cluster_affinity_types.go) | Weights act as replica ratios. |

### Two gaps in that behavior

Two gaps in the shared-weights behavior matter to this OEP. Neither depends on
the API change. One rule closes each gap, and this OEP relies on both rules.

1. **A partly ready cluster can drop to zero traffic.** Placement counts a
   cluster's ready capacity in whole Engine replicas, against that cluster's
   own minimums, rounding down (`primaryUnits` in `ratio_floors.go`). With
   rounding down alone:
   - Take a Single service with minimums of 1 prefill and 3 decode. When one
     decoder restarts, it counts 0 ready.
   - Its only TrafficMap weight drops to 0, and it serves nothing until the
     decoder returns, even though 1 prefill and 2 decode could carry
     two-thirds of the load.
   - A cluster with minimums of 3 prefill and 9 decode that loses one decoder
     counts 2 of 3, which cuts its traffic by a third rather than a ninth.

   **The rule.** A cluster that has admitted a full unit and has a ready
   instance of every component counts at least one unit
   (`everyRequiredComponentPresent`), so the Single
   example keeps its traffic. The service's ratio is used only when a
   component is split by its own weights ([Routing](#routing)). A cluster that
   follows the Engine shares still rounds down: the 3 prefill and 9 decode
   cluster that loses one decoder still counts 2 of 3. See
   [Open Question 3](#open-questions).
2. **Decoders can leave a cluster before their replacements are ready.**
   Without the movement rule:
   - Each cluster's Decoder minimum is recomputed from the current Engine
     targets at every step.
   - Raise the Engine from 4 to 5 with the Decoder at 12 and weights 2:1.
     Engine targets go from `3,1` to `3,2`, and Decoder minimums jump from
     `9,3` to `7,5` in the same step.
   - `cluster-a` gives up 2 decoders while `cluster-b`'s 2 new ones are still
     starting, so ready decoders dip to 10 of 12.
   - There is also a second, earlier drop. While the Engines are still `3,1`,
     the new Engine minimum re-sizes the Decoders for 4 of 5 Engines: fleet
     Decoder minimums fall from 12 to 10 before any Engine moves.

   [Movement](#movement) states the rule that closes both drops, for Decoder
   minimums derived from Engine shares and for the per-component shares this
   OEP adds.

### Goals

1. In Split, each component can carry its own weights, set on the same terms
   that select clusters.
2. A service without `weights` keeps today's Engine and Decoder plan. Its
   routers are divided as `default: 1` on every term would divide them.
3. Every cluster that serves holds every declared model component. A cluster
   never holds prefill without decode, or the reverse.
4. In Split, Router replicas are divided across the clusters that hold an
   Engine, unless the terms set weights that name only the Engine or the
   Decoder. Then every cluster keeps the full Router policy.
5. A component's ready count never drops while its replicas move between
   clusters.
6. Rolling the manager back to any release that reads `weights` keeps the
   Engine and Decoder shares.

### Non-Goals

- Running components on different clusters. Prefill-to-decode KV transfer and
  a router's backends stay inside one cluster; [rule 1](#placement-rules)
  makes that structural.
- Weights in Single, All or SplitByCapacity.
- Changing today's ratio rules, the move allowance, Single's admission race,
  capacity normalization, or the TrafficMap schema.
- Moving `split.replicas` and `split.maxReplicasPerCluster` into a
  component-based field. This OEP keeps both.
  [OEP-0018.7](../0018.7-per-component-split-caps/README.md) adds a cap per
  component, `split.maxPerCluster`, which replaces
  `split.maxReplicasPerCluster`.
- Weights for an `encoder` component. A service that declares
  `spec.encoder` cannot set `spec.placement`, so `weights` has no `encoder`
  field.

## Proposal

### Terms

- **Model component**: the Engine (prefill) or the Decoder (decode). Both run
  the model on accelerators.
- **Primary component**: the component whose instances are placement's unit:
  the Engine, or the Decoder in a service without an Engine.
- **Engine share**: the number of Engine replicas Split assigns a cluster.
- **Minimum**: a component's guaranteed replica count, its `minReplicas`. In
  Split it is the total across clusters; in Single and All it applies to each
  cluster.
- **Term weight**: the weight one `clusterAffinity` term gives one component,
  resolved by the table in [API](#api).
- **Cluster weight**: a component's weight on one cluster: the sum of the term
  weights of the terms that match it, as OEP-0018.4 sums its term weights.

### API

The example from the Summary:

```yaml
spec:
  engine:
    minReplicas: 4
  decoder:
    minReplicas: 12
  router:
    minReplicas: 2        # no default or router weight below, so every cluster runs 2..8
    maxReplicas: 8
  placement:
    policy: ClusterAffinity
    mode: Split
    clusterAffinity:
    - weights: {engine: 2, decoder: 1}
      matchFields:
      - {key: metadata.name, operator: In, values: [cluster-a]}
    - weights: {engine: 1, decoder: 1}
      matchFields:
      - {key: metadata.name, operator: In, values: [cluster-b]}
```

`cluster-a` runs 3 prefill and 6 decode, `cluster-b` 1 prefill and 6 decode.
Each runs 2 to 8 routers.

In Go, `weights` is a struct with one optional field per component:

```go
// ClusterAffinityWeights holds one term's weight per component.
// +kubebuilder:validation:MinProperties=1
type ClusterAffinityWeights struct {
	// +optional
	// +kubebuilder:validation:Minimum=1
	Default *int32 `json:"default,omitempty"`

	// Engine, Decoder and Router carry the same validation.
	Engine  *int32 `json:"engine,omitempty"`
	Decoder *int32 `json:"decoder,omitempty"`
	Router  *int32 `json:"router,omitempty"`
}
```

Each term gives each component a weight:

| Component | Term weight | With nothing set on any term |
|---|---|---|
| Engine | `engine`, else `default` | Equal shares, as today. |
| Decoder | `decoder`, else `default`, else the Engine's term weight | The Engine's weights: the Decoder follows the Engine in clusters and shares, as today. |
| Router | `router`, else `default`, else the Engine's term weight. Read only when routers are divided. | Divided by the Engine shares, as `default: 1` on every term would divide them. |

If any term gives a component a weight, a term that gives it none contributes
one to the cluster weight; with no weights at all, every matched cluster weighs
one. This is OEP-0018.4's rule for term weights, applied per component.

Why these choices:

- **One selection.** Every component must run on the same clusters (rule 1),
  so a second selection per component could only agree with the first or
  break the service. `weights` changes shares and nothing else.
- **`default` weighs every component, routers included.** `default` is the
  weight of every component a term does not name, so setting it on any term
  divides the routers too. A service that wants the full Router policy on
  every cluster weights the Engine with `engine` and leaves `default` unset.
- **No weights divide routers too.** A service without weights reads as
  `default: 1` on every term, so its routers are divided as well. Then
  `router.minReplicas` means the same thing with or without weights: the
  routers of the whole service. A service that wants the full Router policy on
  every cluster says so with `engine`.
- **The Decoder falls back to the Engine.** A Decoder with no weight of its own
  follows the Engine, which is today's behavior and the right answer for most
  P/D services.
- **A struct, not a map.** The Kubernetes API conventions allow no maps of
  subobjects, and a struct carries per-field documentation and validation.

**No scalar `weight`.** OEP-0018.4 gave each term a scalar `weight`, and
`weights` replaces it. A term that set `weight: 3` and nothing else says
`weights: {engine: 3}`, which weighs the same: the Decoder and Router fall
back to the Engine's weight, and the routers stay undivided. Under strict
field validation, which `kubectl` uses by default, the API server rejects
`weight` as an unknown field. Other clients get a warning, and the manager
never reads it.

Placement relies on the full CRD. The minimal CRDs (`config/crd/minimal`) skip
these validations.

### Recipes

Each recipe uses two clusters unless stated. Ties go to the cluster whose name
sorts first.

1. **Engine weights only.** Minimums 4 and 12, `weights.engine` 2:1.
   `cluster-a` runs 3 prefill and 9 decode, `cluster-b` 1 and 3: the Decoder
   follows the Engine shares.
2. **Different Decoder weights.** The API example: `cluster-a` runs 3 prefill
   and 6 decode, `cluster-b` 1 and 6.
3. **A Decoder weight on a cluster without an Engine.** Minimums 1 and 3, Engine
   weights 2:1, Decoder weights 1:1.
   - The Engine lands `1,0`, so only `cluster-a` holds an Engine, and all 3
     decoders go there.
   - Status reports that `cluster-b`'s Decoder weight went unused.
4. **Divided Router.** Engine weights 3:1, `weights.router` 3 and 1, and
   `router.minReplicas: 3`. The routers follow the Engine shares `3,1` and land
   `2,1`.
   - Each cluster's router minimum is its share.
   - With `router.minReplicas: 1` there are fewer routers than clusters, so the
     plan holds.
   - Setting `router: 1` on `cluster-a`'s term alone leaves `cluster-b` with
     the Engine's weight, 1. Four routers then land `2,2`.
   - `weights.default` 3 and 1, with no Engine or router weights, divides the
     routers the same way: `2,1`.
5. **Prefill-heavy.** Minimums 4 prefill and 2 decode over three equal
   clusters. The Engine lands `2,1,1`, and 2 decoders cannot cover three
   clusters, so the plan holds with a message, as today. Narrowing the affinity
   to two clusters, or adding a decoder, resolves it.
6. **`default` and `engine` together.** One term with `weights: {default: 2,
   engine: 3}` gives the Engine 3, and the Decoder and Router 2, on the
   clusters it matches. Because it sets `default`, the routers are divided.
7. **`engine` or `default`.** Minimums 4 Engines and 4 routers, Engine weights
   3 and 1, and `weights.decoder` on each term.
   - With the Engine weights in `weights.engine`, every cluster runs 4 routers.
   - With them in `weights.default`, the routers are divided by the Engine
     shares: `3,1`.

### Placement rules

1. **The Engine anchors.** Every component runs on exactly the clusters that
   hold an Engine share; in a service without an Engine, the Decoder anchors.

   Why: a cluster with prefill but no decode, or model servers without their
   router, cannot serve. The first form of this API let each component select
   its own clusters and held the service when the selections disagreed. One
   selection makes the disagreement impossible, so there is nothing to hold.
2. **Matching weights keep today's rule.** When a component's cluster weights
   are proportional to the Engine's, it is apportioned exactly as today: over
   the Engine shares, with at least one on each cluster that holds an Engine.
   - The plan holds if the minimum is smaller than the number of such clusters.
   - Proportional means equal up to a constant factor, checked by integer
     cross-multiplication.
   - A Decoder whose term weights equal the Engine's on every term always
     takes this rule. Only a term that sets `decoder`, or `default` beside
     `engine`, gives the Decoder a different term weight.
3. **Different weights.** Otherwise, the component's minimum is apportioned by
   its own cluster weights, over the clusters that hold an Engine.
   - Each such cluster gets at least one, and the plan holds if the minimum is
     smaller than the number of those clusters.
   - A weight on a cluster with no Engine share goes unused, and status reports
     it (recipe 3).
   - Minimums and ceilings keep today's meaning: the Decoder's total scales with
     `split.replicas` in the declared ratio, and a ceiling is counted in Engine
     replicas and scaled by that ratio for other components. A target above its
     ceiling holds the plan.
4. **Router.** Routers are divided over the clusters that hold an Engine
   when no term sets weights, or when a term sets `default` or `router`.
   Weights that name only the Engine or the Decoder keep the source's full
   Router policy on every cluster, as today.
   - Without weights, the routers follow the Engine shares under rule 2. With a
     `default` or router weight, rule 2 or rule 3 applies.
   - Each such cluster gets at least one router, and the plan holds if there
     are fewer routers than clusters. Prefer two or more per cluster: a cluster
     whose only router restarts serves nothing until it returns.
   - Each cluster's routers are fixed at its share, like Engines and Decoders,
     or bounded by their cap
     ([OEP-0018.7](../0018.7-per-component-split-caps/README.md)). Dividing
     routers requires a positive `router.minReplicas`.

### Modes

| Mode | Selection | Counts per cluster | Router |
|---|---|---|---|
| Single | One cluster from the matched set, by today's admission race. `weights` is rejected. | The full policy, as today. | Full policy. |
| All | Every eligible matched cluster. `weights` is rejected. | The full policy, as today. | Full policy. |
| Split | The matched clusters, weighted per component. | Rules 2 and 3. | Rule 4. |
| SplitByCapacity | The matched clusters. Authored weights are rejected. | Rule 2 over capacity weights. | Full policy. |

### Anticipated objections

**"Why not give each component its own terms, as the first form of this API
did?"** Because the terms had to match the same clusters anyway. The first form
asked an operator to write the selection up to three times, then held the
service whenever a label edit made the copies disagree. The only thing the
copies could carry that one list cannot was the weights, and `weights` carries
them directly.

**"A `default` written for the model components now shrinks every cluster's
routers."** It does, and that is what `default` says: the weight of every
component a term does not name. Two things bound the surprise. Validation
rejects a divided Router without a positive `router.minReplicas`, and the plan
holds with a message when there are fewer routers than clusters. A service
that wants the full Router policy on every cluster says so with `engine`.

**"A service without weights now shrinks every cluster's routers."** It does,
once, on upgrade. A Split service already divides its Engines and Decoders
across the clusters, so a router count that stays per cluster is the one
minimum that does not mean the whole service. The same checks bound it, and
[Migration](#migration) gives the scan to run first.

**"Moving from rule 2 to rule 3 is a jump."** It is. Take minimums 4 and 40
over three equal clusters, where the Engine lands `2,1,1`:
- Decoder weights `99,99,99` match the Engine's, so the Decoder follows the
  Engine shares: `20,10,10`.
- Changing `cluster-c`'s weight to 100 makes the Decoder use its own weights:
  `13,13,14`. Seven decoders move for a 1% edit.

The `PlacementComponentShares` condition records which rule each component
uses, so the jump is visible before and after the edit.

## Design Details

### Allocation

For a Split plan over the matched clusters:

1. Apportion the Engine's minimum over the Engine's cluster weights, exactly as
   today.
2. For the Decoder, apply rule 2 if its cluster weights are proportional to the
   Engine's, otherwise rule 3. Do the same for a divided Router.
3. Hold the plan if a component has fewer replicas than clusters that hold an
   Engine, or if a target exceeds its ceiling.
4. Persist the Decoder's cluster weight, and the Router's when routers are
   divided, in the accepted plan before writing to any member. The targets and
   the rule each component uses are recomputed from them, so a cluster label
   change cannot alter a member's minimums without a new plan.

A plan records per-component weights only when some term sets `weights`. A
service that does not use the block therefore keeps its accepted plan, and its
plan digest, across the upgrade.

The same spec and inputs give the same plan across reconciles and restarts.
Arithmetic stays in checked wide integers, as `Apportion` does today.

### Movement

The Engine moves exactly as today: one plan, one step at a time, and one extra
full copy of the desired allocation as the allowance. This OEP adds one rule
for every other component whose per-cluster minimum changes.

**A component's minimum on a cluster may drop only after its replacements
elsewhere are ready.** The exception is a cut in that component's fleet total
that the operator asked for.

Growth needs no separate allowance. A component grows by at most its desired
total while its drops wait, which stays within one extra copy of that
component. A cluster's last replicas leave together, after its traffic weight
reaches zero, as today.

Example: Decoder weights change from 1:1 to 2:1 while the Engine stays at
`3,1`. The Decoder goes from `6,6` to `8,4`:
- `cluster-a` grows from 6 to 8 first.
- `cluster-b` drops from 6 to 4 only once `cluster-a`'s two new decoders are
  ready.
- Ready decoders never fall below 12.

The same rule closes [gap 2](#two-gaps-in-that-behavior) for Decoder
minimums derived from Engine shares, and covers a divided Router. The hub
applies it on every pass, from three numbers per cluster and component:

- the minimum written on the cluster's member copy now;
- the minimum the current step wants;
- the ready instances, counted only on clusters that serve traffic.

A minimum drops only while the ready instances on serving clusters stay at or
above the component's fleet minimum after the drop. Instances that are not
ready leave at once, because removing them costs no serving capacity. A cluster
the hub cannot read keeps its minimum. The member copy's `minReplicas` is the
record of the minimum in force, so the plan stores no per-component minimum.

### Status

- **`status.placement.candidates[].allocation.componentMatches`**: the
  Decoder's cluster weight, and the Router's when routers are divided, written
  only when some term sets `weights`. `allocation.weight` keeps holding the
  primary component's. The plan persists them; see [Allocation](#allocation).
- **`status.placement.candidates[].componentFloors`**: on each Split cluster
  with a Decoder or a divided Router, every component's `current` minimum (on
  the member copy) and `desired` minimum (at the plan's shares). A `current`
  above `desired` is being held.
- **`PlacementComponentShares`**, advisory, on Split sources whose terms set
  `weights`. It says per component whether it follows the Engine shares or its
  own weights (reason `OwnWeights` when any component does). It also lists
  weights that go unused because their cluster holds no Engine (recipe 3). It
  is outside the Ready condition set.
- **`PlacementConverged`** is False with reason `ReplacementNotReady` while a
  minimum is held, and names each held cluster.

### Routing

The TrafficMap schema does not change. Under rule 3, a cluster's mix can differ
from the service's ratio, so each cluster must be measured against the
service's ratio rather than its own minimums.

Take recipe 2 with a 1:3 service. Counting `min(3 × prefill, decode)` gives
`cluster-a` (3P 6D) 6 and `cluster-b` (1P 6D) 3, so traffic splits 2:1. Counting
against each cluster's own minimums gives 3:1, which over-weights the cluster
with more prefill.

Placement therefore measures every cluster against the fleet minimums whenever
some component is split by its own weights. Otherwise each cluster keeps its
own minimums, so services that follow the Engine shares see no change.

### Member protocol

The member protocol does not change.

- Split members already receive each component's minimum and maximum on their
  copy. Per-component weights only change those numbers.
- A divided Router adds router minimum and maximum to a Split member's copy.
- Single and All members keep their full policies and their envelopes.

Members therefore need no upgrade for this OEP. All the new behavior lives on
the hub, which strips `spec.placement` from member copies.

### Validation

Admission checks the shape. Reconciliation rechecks persisted objects, because
the hub runs without the InferenceService webhook.

| Input | Rule | Enforced by |
|---|---|---|
| `weights` | Static Split only. At least one field; each at least 1. | CRD (`MinProperties`, `Minimum`); Go for the mode. |
| `weight` on a term | Not in the schema; rejected under strict field validation. | CRD. |
| `weights.engine`, `weights.decoder` or `weights.router` for a component the service does not declare | Rejected. | Go. |
| A divided Router: a Split service that declares a Router and sets no weights, or sets `weights.default` or `weights.router` on any term | Requires a positive `router.minReplicas`. | Go. |
| `componentAffinity`, `policy: ComponentAffinity` | Not in the schema. | CRD. |

### Migration

The upgrade changes no field's type. Four changes need a check before the
upgrade, and a rollback has a limit.

**Removing `componentAffinity`.** The first form of this API had the field, and
the release with `weights` removes it without a deprecation period. The CRD
drops the field and the policy value, so check every cluster before it gets the
new CRD.
A search of the manifests in source control misses a service created outside
them, so run the check on the cluster itself:

```sh
kubectl get inferenceservices.ome.io -A -o json | jq '[.items[] | select(.spec.placement.componentAffinity != null or .spec.placement.policy == "ComponentAffinity")] | length'
```

The count must be 0. A source that is missed fails closed: the manager does
not read the field or recognize the policy, so it holds the source with
`PlacementInputValid=False` while its members keep serving. One update that
rewrites `spec.placement` with `policy: ClusterAffinity` and `weights` repairs
it.

**Rolling the manager back.** Every source weighs its terms with `weights`, so
roll back only to a release that reads the block.
- A manager that predates `weights` ignores the block, and every source splits
  evenly over its matched clusters. Do not roll back that far.
- A manager in which `default` does not divide routers reads `weights`.
  Rolling back to it gives every cluster the full Router policy again, so
  routers grow; nothing shrinks.
- A manager that still reads the scalar `weight` computes the same plans,
  because no source sets it.
- A manager in which a source without weights does not divide its routers
  also gives every cluster the full Router policy again. Routers grow; nothing
  shrinks.

**Removing `weight`.** The manager does not read `weight`, so a source that
still sets it splits as if that term had no weight, and its shares change.
Before upgrading a control plane to a release without `weight`, check that no
source sets it:

```sh
kubectl get inferenceservices.ome.io -A -o json | jq '[.items[] | select(any(.spec.placement.clusterAffinity[]?; has("weight")))] | length'
```

The count must be 0. Move a source's `weight` to `weights.engine` first: that
keeps its shares and its routers.

**Upgrading to a manager where `default` divides routers.** A Split source
that declares a Router and sets `weights.default` on any term divides its
routers once the new manager runs: each cluster drops from the full
`router.minReplicas` to its share. A source with fewer routers than clusters
holds its plan with a message instead, and a Router without
`router.minReplicas` fails validation. Run this check on each control plane
before upgrading it:

```sh
kubectl get inferenceservices.ome.io -A -o json | jq '[.items[] | select(.spec.router != null and any(.spec.placement.clusterAffinity[]?; .weights.default != null))] | length'
```

A count above 0 lists sources whose routers the upgrade divides. Move each one's
`weights.default` to `weights.engine` first if it should keep the full Router
policy on every cluster.

**Upgrading to a manager where a source without weights divides routers.** A
Split source that declares a Router and sets no weights divides its routers
once the new manager runs: each cluster drops from the full
`router.minReplicas` to its share of the Engine split. A source with fewer
routers than clusters holds its plan with a message, and a Router without
`router.minReplicas` fails validation, so the manager holds the source with
`PlacementInputValid=False` while its members keep serving. Run this on each
control plane before upgrading it:

```sh
kubectl get inferenceservices.ome.io -A -o json | jq '[.items[] | select(.spec.placement.mode == "Split" and .spec.router != null and ([.spec.placement.clusterAffinity[]? | select(.weights != null)] | length) == 0)] | length'
```

A count above 0 means the upgrade divides those sources' routers. To keep the
full Router policy on every cluster, set `weights.engine: 1` on every term. To
divide the routers evenly instead, set `weights: {default: 1, router: 1}` on
every term, and set `router.minReplicas` to the per-cluster count times the
number of clusters. Without `router` weights, routers follow the Engine shares,
which are uneven when the Engine count does not divide evenly.

### Implementation

- **API.** `ClusterAffinityWeights` and the `weights` field of
  `ClusterAffinityTerm`, in
  [`cluster_affinity_types.go`](../../pkg/apis/ome/v1beta1/cluster_affinity_types.go).
  A term has no `weight`, and `PlacementSpec` has no `componentAffinity`.
  `make manifests` and `make generate` produce the CRDs and the Go clients.
- **Matching.**
  [`affinity.CompileFor`](../../pkg/placement/affinity/selector.go) compiles
  the one term list once per component, each with that component's term
  weights. `affinity.DividesRouters`, in the same file, is true when no term
  sets weights, or when a term sets `default` or `router`.
- **Allocation and status.** The plan records per-component weights from the
  shared terms only when some term sets `weights` (`componentMatchesOn` in
  `split_plan.go`). `PlacementComponentShares` comes from
  `componentSharesCondition` in `component_status.go`.
- **Readiness and movement.** The readiness rule for gap 1 is
  `everyRequiredComponentPresent`. The movement rule is in
  `secondary_holds.go`, for every component whose
  per-cluster minimum changes.
- **Validation.** `validateComponentWeights` in `pkg/validation/placement.go`
  rejects a weight for an undeclared component. It requires a positive
  `router.minReplicas` for a divided Router in Split only, so Single, All and
  SplitByCapacity accept a Router without one.
- **Docs.** `docs/multicluster-placement.md` has a Component weights section.

Nothing further is planned.

## Test Plan

- **Weight resolution.** Each row of the term weight table, including
  `default` beside `engine`, a Decoder falling back to the Engine's weight, and
  `router` beside `engine`. The CRD has no `weight`, and the API server rejects
  it under strict field validation.
- **Equivalence.** Decoder weights equal to the Engine's give the same member
  minimums as the Engine weights alone, on five fixtures. A plan for a service
  without `weights` records no component weights.
- **Recipes 1 to 7**, plus:
  - rule 3's totals are exact, every cluster that holds an Engine gets at least
    one, and the plan holds when the minimum is smaller than the number of
    clusters;
  - an unused weight is reported;
  - the rule 2 to rule 3 jump (minimums 4 and 40).
- **Movement.** Ready decoders never fall below 12 in either case:
  - Decoder weights 1:1 to 2:1, giving `6,6` to `8,4`;
  - Engine 4 to 5, the gap 2 case.

  Also a divided Router move, and adding Decoder weights equal to the Engine's
  moving nothing.
- **Routing**, with the readiness rule: recipe 2 splits traffic 2:1.
- **Validation.** The CRD rejects `weight` on a term, an empty block, a zero
  weight, `componentAffinity`, and `policy: ComponentAffinity`. Go rejects
  `weights` outside static Split, a weight for an undeclared component, and a
  divided Router without a positive `router.minReplicas`. A service without a
  Router accepts `weights.default`, and Single, All and SplitByCapacity accept
  a Router without a minimum.
- **Router division.** `weights.default` divides routers the same way
  `weights.router` does, and a source without weights divides them by the
  Engine shares. `weights.engine` keeps the full Router policy on every
  cluster. A source without weights and fewer routers than clusters holds its
  plan.
- **Two member clusters.** A test with one control plane and two member
  clusters should run a 1:3 service with different Decoder weights, on real
  members with synthetic accelerators.

Every item above except the last is a unit test or an envtest. The last item
needs two real member clusters.

## Graduation Criteria

- **Implementable:** API review of `weights` and of removing
  `componentAffinity`; both gap rules in place.
- **Alpha:** `weights` implemented; the recipe, equivalence and validation
  tests pass.
- **Beta:** a service with Decoder weights runs on a multi-cluster
  installation through a move, and a manager rollback keeps its Engine shares.
- **Stable:** every manager release an operator can roll back to reads
  `weights`. The API without a scalar `weight` relies on this.

## Drawbacks

- Moving from rule 2 to rule 3 is a discontinuous jump.
- Upgrading changes the routers of a Split service without weights: each
  cluster drops from the full `router.minReplicas` to its share.
- SplitByCapacity cannot divide routers. Take a SplitByCapacity service whose
  capacity puts 3 Engines on `cluster-a` and 1 on `cluster-b`, with
  `router.minReplicas: 3`. Each cluster runs the full router policy: 3 routers
  each, 6 in all. The first form's `router` list divided them by the capacity
  shares, 2 and 1. Dividing is opted into by `weights.default` or
  `weights.router`, and `weights` is static Split only, so SplitByCapacity has
  no way to ask for it. [Open Question 7](#open-questions) covers adding it
  back.
- The first form of this API is removed without a deprecation period. That is
  safe only when the scan in [Migration](#migration) returns 0.

## Alternatives

1. **Per-component term lists** (the first form's `componentAffinity`, renamed
   to `clusterAffinity` later). Each component could in principle select its
   own clusters, but rule 1 forbids it, so the lists repeat one selection up to
   three times. A label edit that makes them disagree holds the service, and
   the rename needs five releases with an in-place type change.
2. **A `default` term list beside per-component lists.** It removes the
   repetition for services that want identical selection, but keeps two ways
   to select and the hold when they disagree.
3. **Per-component weight lists matched to terms by position**, such as
   `split.componentWeights.decoder: [{weight: 1}, {weight: 1}]`. Short, but
   reordering or inserting a term silently moves every weight to a different
   cluster.
4. **One shared term list plus a per-component composition**, such as
   `replicaUnit: [{component, replicas}]`. Exact ratios by construction, but no
   per-component weights, which are the requirement.
5. **Rounding over the component with the fewest replicas, instead of the
   Engine.** It avoids recipe 5's hold: the Decoder lands `1,1,0` and the
   Engine follows `2,2,0`. But it changes today's rounding, for a case that
   only arises when a service has fewer decoders than clusters. See
   [Open Question 2](#open-questions).
6. **Blending each component's weights with the Engine's.** It removes the jump
   between rules 2 and 3, but it reinterprets authored weights: recipe 2's
   Decoder would land `7,5`, not `6,6`.

I chose per-term weights (this proposal): one selection, the weights next to
the clusters they apply to, and no migration beyond removing
`componentAffinity`.

Prior art: no surveyed project splits one multi-role workload across clusters
with per-role counts. Karmada schedules a multi-component workload to
one cluster, MultiKueue sends a whole Workload to one worker, and OCM copies a
whole manifest set to each chosen cluster. This OEP keeps their rule that roles
stay together, and adds per-role weights.

## Open Questions

1. **Follower bounds in the scaling coordinator. Resolved: placement's bounds win.** The scaling coordinator
   clamps each follower to that component's `[minReplicas, maxReplicas]`, and
   a Split cluster sets `minReplicas = maxReplicas`, so the minimums placement
   writes stand. A cluster whose share differs from the policy ratio reports
   the follower as `Clamped`; for example, 1 prefill with 6 decode under a 1:3
   policy.
2. **Prefill-heavy holds.** If services with fewer decoders than clusters prove
   common, revisit rounding over the smaller component (Alternative 5). Owner:
   the OEP's authors.
3. **Readiness on Engine-following clusters.** Should every cluster count
   readiness in the service's ratio, not only when a component is split by its
   own weights? It would turn 3 prefill with 8 of 9 decode from 2 of 3 units
   into 8 of 9. It changes traffic weights for every prefill/decode service, so
   it needs its own rollout plan. Owner: the OEP's authors.
4. **Components on different clusters.** A cross-cluster data path, most
   plausibly for encoders, would let components select different
   clusters. That needs its own OEP and its own field. Owner: the OEP's
   authors.
5. **A scalar `weight` beside `weights`. Resolved: a term has none.**
   `weights.engine` weighs the same, and [Migration](#migration) gives the
   check that no source still sets `weight`.
6. **An object-shaped `clusterAffinity`. Resolved: not accepted.** Only the
   rename in Alternative 1 would make the field an object. The manager reads
   `clusterAffinity` only as a list, as the CRD schema requires.
7. **Dividing routers in SplitByCapacity.** Two ways, if a service needs it:
   a) Accept `weights.router` in SplitByCapacity as the opt-in. Tradeoff: rule
      2 would compare authored router weights with measured capacity weights,
      which are rarely proportional, so routers would split by their own
      weights instead of following the capacity shares.
   b) A separate opt-in, valid in both Split modes, that divides routers by the
      Engine shares. Tradeoff: a new field, next to `weights.router`, that
      means almost the same thing in static Split.

   I lean to (b), and only once a service asks for it. Owner: the OEP's
   authors.

Before upgrading a control plane across any of these changes, run the matching
scan in [Migration](#migration) on it: the release that removes
`componentAffinity`, the release that removes `weight`, the release in which
`default` divides routers, and the release in which a source without weights
divides routers. The open questions above have owners but no planned work.
This OEP affects only services with multicluster placement; local services are
unaffected.
