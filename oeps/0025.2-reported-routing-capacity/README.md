# OEP-0025.2: Reported routing capacity

## Summary

Two clusters have 60 prefill engines each. One has 30 decode engines; the other
has 40. A router configured for two prefills per decode reports capacity 30 for
both clusters. OME can use these reports directly instead of reconstructing
serving capacity from replica status. A cluster without a usable report keeps
its replica-based weight, so a reporter outage or a controller restart degrades
to the replica plan, not to zero.

## Motivation

The serving router knows which engines are healthy and eligible for requests.
Kubernetes replica counts cannot fully describe ejections, incompatible engine
versions, or different amounts of useful work per accelerator. Keeping a second
capacity calculation in OME introduces two authorities for the same decision.

### Goals

- Let an admitted serving cluster report its routing weight, including fractions.
- Retain placement ownership, endpoint probes, traffic drains and publication.
- Keep replica-based routing and endpoint ceilings compatible by default.
- Bound the use of cached reports and expose unavailable observations.
- Keep a cluster without a usable report on its replica-based weight, in the
  same units as its peers' reports.
- Keep one outlying reading from moving a weight in either direction.

### Non-Goals

OME does not derive or tune a router's prefill/decode target, change engine
selection, or implement a router's capacity algorithm. It does not change
placement admission, quota accounting or replacement-cluster selection.

## Proposal

`routing.capacity.mode: Reported` selects the endpoint as the weight authority.
The absent mode and `Ceiling` keep the existing replica-ceiling behavior.
The mode can be configured by the operator or in the complete per-service
capacity override. Polling must be enabled for `Reported`.

In reported mode, each admitted, addressable cluster's effective weight is its
accepted report, in replicas. A *positive* report applies only while placement
observes at least one ready replica on that cluster. This rule is the
*ready-replica gate*. A zero report always applies, because it adds neither
weight nor health. OME does not cap the report by replica counts or apply
capacity factors. The reporter already accounts for hardware and target
normalization. All clusters of a service must use the same intended workload
target. Placement retirement, drains and endpoint probes still apply. Admission
gates on the candidate's `Admitted` phase, not its replica count. A zero
allocated count does not cap a report. A zero ready count stops a positive
report from applying at all. Explicit drains and allocation retirement remove
that route independently of reports.

Why the ready-replica gate? An answered poll does not prove a serving path. Some
gateways send requests to endpoints that are not ready when too few endpoints
are healthy. Envoy calls this its panic threshold. Such a gateway can pass OME's
capacity poll to a router that is not ready, and that router can answer with a
positive capacity. For example, three clusters report 9, 9 and 6, but the third
cluster's router pods never become Ready, so placement observes zero ready
replicas there. Trusting the report would mark the third cluster healthy and
send it a quarter of the traffic. With the gate, it weighs zero and is not
healthy, and the other two clusters split the traffic evenly. One ready replica
restores the full report: the gate decides whether a report applies, never how
much of it. The gate relies on placement's count: a member that declares a
router has a ready replica only while one of its router pods is Ready. Placement
counts it that way in every pass, including a pass that only refreshes status
while placement is on hold.

A cluster *without* an applied report weighs its replica count, exactly as in
ceiling mode without a report: `min(admitted, ready) × capacity factor`. That
happens before the first quorum, after a failed poll outlives its samples, after
a controller restart, which empties every window, and while the ready-replica
gate holds a report back. In the last case the formula yields zero. The
fallback is per cluster, so the two kinds of weight meet in one table. For
example, a cluster reporting 90 beside a silent cluster with 50 ready replicas
and factor 2 splits traffic 90:100. This is why reports must be in replicas.

A router usually serves its capacity endpoint on a metrics port, while the
service's gateway hostname reaches only the serving port. The InferenceService
field `spec.router.capacityEndpoint` (`path`, `port`) closes that gap: each
serving cluster's top-level HTTPRoute sends exactly that path to that router
Service port, and every other path still reaches the serving port. Placement
strips `spec.routing` from serving-cluster copies, so this setting lives on the
router, which is copied. Admission rejects a path that differs from an inline
`spec.routing.capacity.path`, and serving runtimes reject the field because
ingress reads it from the InferenceService only. OME adds the rule only while
the router Service exposes the port: a backend on a missing port would leave
the whole route unresolved, which is worse than an unreachable capacity
endpoint.

Upgrade the CRDs first, then the controller and publisher, before enabling
Reported mode. Older schemas prune the capacity-mode fields, and older
publishers cannot interpret reported weights. Keep the mode disabled until
all three upgrades complete.

## Design Details

The timestamped `Report` format uses `weight` in reported mode and `servable` in
ceiling mode. Both are replicas, and a weight may be fractional. A weight is
finite, nonnegative and at most 2147483647, matching the existing capacity
input's upper bound. A registered format that converts its producer's figure
into replicas floors the result as a ceiling and keeps the fraction as a
weight: flooring 1.9 replicas to 1 would nearly halve a cluster's share. A
format whose producer sends no timestamp can record only the time of receipt;
it cannot detect a producer serving frozen data.

The poller uses its configured window and quorum for both modes, but derives
a different value from them. A ceiling is the quorum-th smallest reading, so
only a lower value needs corroboration. A reported weight misroutes traffic in
*either* direction: a high reading overloads the cluster as surely as a low one
starves it. Reported mode therefore applies the lower median of the window. One
outlier in a window of three cannot move it, and of two readings the smaller
wins. In reported mode a failed poll retains accepted samples only until their
original expiry. A valid zero is capacity evidence, not a network error. Once
no fresh quorum exists, or before the first quorum, the cluster falls back to
its replica count.

Each TrafficMap records its capacity mode, including when its table is empty.
An entry whose report is its weight records the accepted `reportedWeight` and
`source: Endpoint`, with no factor; its replica fields remain diagnostic. An
entry that fell back records `source: ControlPlane`, its factor and a
`fallbackReason`, and the `CapacityFallback` condition counts it. An entry whose
report the ready-replica gate holds back records no `reportedWeight`, so no
publisher can apply it, and its `fallbackReason` names the gate. The
`CapacityFallback` condition and the `ome_trafficmap_capacity_fallback_homes`
gauge do not count that entry. Its observation is current, and ceiling mode
does not count an unready cluster either. If the latest poll failed, the entry
keeps the poll's reason and still counts. Relative publishers normalize the
weights. Absolute publishers write the reported weight, or
`min(allocated, ready) × factor` for an entry that fell back, rounded to their
wire format's integer precision.

Retained-positive publication (OEP-0025.1) depends on whether the table carries
a report. A Reported table in which *any* entry carries a reported weight is
published as it is, at once. A source status or routing condition that lags
cannot delay its publication, and an earlier positive plan cannot replace it: a
report of zero means the cluster cannot serve. A table without a report, i.e.
empty or with every entry fallen back, is computed exactly like a Ceiling table,
so it follows the same rules. It waits while the source settles, and the narrow
placement-loss, address-loss and all-homes-unready states may replay the last
positive plan. Source UID and generation checks apply in both cases.

When no cluster has a ready replica and every report is positive, the gate
holds back every report. The table then carries no report, gets the
`AllHomesUnready` reason, and may replay like the Ceiling table for the same
reports. The gate never holds back a zero report. If it did, a fleet whose
engines all crashed, while its routers stay up and report zero, would replay
its last positive plan for as long as the crash lasts. Instead that table
carries its zeros and is published at once. The Ceiling table for the same
reports allocates zero, so no publisher replays it either.

Absolute publishers include the capacity mode in saved-plan compatibility.
Switching to replica-based weights cannot replay a snapshot in reported units.

Reports are scoped to service identity, cluster, endpoint and effective polling
policy. A source replacement or mode change starts a new observation window.
Repeated observations from one router are samples, not proof of agreement among
distinct routers. Operators must choose a representative endpoint; several
routers observing the same engines must not have their capacities summed.

## Test Plan

- Reports of 30 and 30 produce equal weights despite different replica counts.
- Fractional reports retain their relative proportions and absolute units.
- A positive report does not apply while placement observes zero ready replicas
  on its cluster: the entry weighs zero, is not healthy and records why, and
  PreserveTraffic cannot route to it. The capacity fallback count skips the
  entry unless its latest poll failed. One ready replica restores the full
  report.
- When no cluster has a ready replica and every report is positive, the table
  carries no report and gets the same weights and Routable reason as a Ceiling
  table with the same reports, and both keep positive allocations.
- A zero report applies without a ready replica. Its table carries the report
  and gets `NoRoutableCapacity`, and the Ceiling table allocates zero.
- Router pods without the serving condition leave their member with zero ready
  replicas, even while the member's ingress and router status report ready.
  Placement counts this way in every pass, including one that only refreshes
  status while placement is on hold.
- A zero admitted count does not cap reports; a non-admitted phase removes traffic.
- Zero, missing, stale, malformed and failed reports follow the stated policy.
- A cluster without a usable report weighs `min(admitted, ready) × factor`
  beside a reporting peer, in the controller and in absolute publication; the
  factor never scales a report.
- One low or one high reading in a window of three does not move a reported
  weight; of two readings the smaller applies.
- Drains and failed endpoint probes override reports. Retained publication never
  overrides a table that carries a report, including a report of zero.
- A table without a report classifies for retained publication exactly as a
  Ceiling table does, in every allowlisted and unknown state.
- Changing mode, endpoint or owner cannot reuse a preceding observation.
- Legacy ceiling behavior and every registered response format remain covered.
- `spec.router.capacityEndpoint` adds an exact-path rule on the top-level
  HTTPRoute, under the service prefix with a full-path rewrite on a shared
  host, and only while the router Service exposes the port.
- The generated Go code and the CRD agree.

## Graduation Criteria

Before production adoption, compare reported capacity with published weights
during asymmetric engine loss, router restart and mixed-version rollout. Confirm
that the producer excludes incompatible capacity and that all cluster reports
use the same units. Run with a representative shadow workload first.

## Drawbacks

A faulty reporter can overstate capacity because OME deliberately does not
recalculate it. The ready-replica gate trusts placement's ready count, which can
lag: a cluster whose routers just became ready waits for the next placement
observation before its report applies. A response without a producer timestamp
cannot show how old its figure is. Integer-only publishers cannot preserve
arbitrarily small absolute weights. A cluster that fell back competes with its
peers' reports through the unit conversion, so a wrong conversion setting
shifts traffic between them. These are contract and rollout constraints, not
guarantees that polling can establish.

The gate also follows placement through failed reads of a member. Placement
drops a member it cannot read to zero ready replicas once
`placement.observationGrace` has passed. The chart leaves that grace unset, so
by default the first failed read removes the member's traffic, in reported mode
exactly as in ceiling mode. If the control plane fails to read every member at
once, every positive report waits. A publisher that keeps its last positive
plan can keep serving it. A publisher that cannot, such as the built-in Gateway
API publisher, publishes an all-zero table. Installations that use reported
mode should set `placement.observationGrace`, and possibly
`placement.memberReadRetry`.

## Alternatives

1. Reconstruct independent P/D capacity in OME. This works without a reporting
   router but duplicates health, compatibility and hardware semantics.
2. Keep endpoint capacity as a ceiling. This limits over-reporting, but a stale
   or differently normalized replica count can still dictate traffic.
3. Use reports directly when explicitly configured. This delegates serving
   knowledge to the component that handles requests and is the selected design,
   with a per-cluster fallback to the replica count.
4. Zero weight without a usable report. Simpler, but a controller restart
   zeroes every cluster of the service until each window reaches quorum again,
   and a reporter outage removes capacity that is still serving.
5. Fall back for every cluster at once: reports while all clusters have one,
   replica counts otherwise. It needs no unit conversion, but one flaky
   reporter flips the whole service between two models.
6. Never retain a Reported table. Simpler, but during a placement or address
   loss the same service would withdraw its traffic in Reported mode and keep
   serving in Ceiling mode, although neither table carries a report.
7. Apply a report regardless of readiness. A report could then lead a lagging
   ready count, but a gateway that passes the poll to routers that are not
   ready sends real traffic to a cluster with no serving path. Capping the
   report by the ready count also prevents that, but it makes replica status a
   second capacity authority again. The selected design gates on a nonzero
   ready count only.
8. Hold back zero reports too. The rule would be shorter, but a fleet whose
   routers all report zero with no ready replica would leave a table without
   a report, and a publisher may replay that table indefinitely. A zero report
   adds neither weight nor health, so the selected design always applies it.

## Open Questions

Deployment owners must validate the producer's grouping, unit conversion and
freshness behavior before enabling this mode. Router-side improvements are
independent changes; this proposal defines how OME consumes their result.

1. Should the poller rebuild its window from the reports saved in the
   TrafficMap, so a controller restart keeps the reported split instead of
   briefly returning to replica counts? TBD.
2. Should the routing controller flag a cluster whose report persistently
   disagrees with its ready replicas, as a sign of a wrong unit conversion?
   TBD.
