# OEP-0018.2: Multi-cluster performance hardening + endpoint publisher

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Terminology](#terminology)
  - [The shape of the fix: read from a cache, converge on events](#the-shape-of-the-fix-read-from-a-cache-converge-on-events)
- [Design Details](#design-details)
  - [Connection-layer performance](#connection-layer-performance)
  - [Placement reconciler scale](#placement-reconciler-scale)
  - [Event-driven status (the watch-funnel)](#event-driven-status-the-watch-funnel)
  - [Fan-out breadth](#fan-out-breadth)
  - [Endpoint publisher](#endpoint-publisher)
  - [Multi-node gang](#multi-node-gang)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** OEP-0018's fan-out + race follows Kueue MultiKueue's external-reconciler model, and its placement *control logic* is correct. Control logic alone is slow and incomplete at fleet scale. It needs a **performance layer**: without one, every cross-cluster read is a **direct, uncached apiserver round-trip on a 30s poll**, remote clients run at **client-go defaults (5 QPS / 10 burst)**, and the placement reconciler runs at **concurrency 1**. It also needs a real endpoint: a **status-only** publisher (no DNS/Gateway) leaves OEP-0018's own Alpha graduation bar unmet.

This OEP hardens OME multi-cluster to MultiKueue-grade performance and closes the endpoint gap. It follows Kueue MultiKueue's connection layer. The highest-leverage change is small: serve cross-cluster reads from the **selectively-caching remote client**, which never runs a Pod informer, instead of `NewNeverCachingClient`. The event-driven and breadth layers build on that cache.

**No CRD or `InferenceService` API change.** The work is in the connection layer (`pkg/controller/v1beta1/workloadcluster`), the placement reconciler (`pkg/controller/v1beta1/placement`), and a new endpoint publisher (`pkg/controller/v1beta1/placement/endpoint`).

## Motivation

Three named failure modes at fleet scale:

1. **Uncached poll amplification.** With the never-caching remote client (`NewNeverCachingClient`), every per-poll `getDerived` / per-cluster GET / loser pre-GET is a direct remote apiserver round-trip, repeated every 30s per ISVC. With N candidate clusters that is O(N) remote GETs per ISVC per poll, and status convergence is bounded below by the 30s poll, not by events.
2. **Throttled and serialized.** Remote clients left at client-go's 5 QPS / 10 burst throttle client-side on a cache cold-sync, the GC's paged List, or a reconcile burst. A placement reconciler at concurrency 1 (no `MaxConcurrentReconciles`) serializes all ISVC placement behind one worker — multiplying the uncached latency above.
3. **Not a product end-to-end.** A publisher that only writes `status.placement.endpoint` programs no global DNS record or Gateway route to the winner. OEP-0018's Alpha criterion ("endpoint publication for one concrete global-traffic backend") is then unmet, and "OME owns the global endpoint" is silently inverted into "an external LB reads status".

### Goals

- **MultiKueue-grade connection layer:** a selectively-caching remote client (cache the low-cardinality derived `InferenceService`, never Pods), tuned QPS/Burst + per-call timeouts, and a two-backoff reconnect scheme.
- **Event-driven status:** a remote watch-funnel so winner/loss/admission converge on events, not a 30s poll.
- **A scalable placement reconciler:** configurable concurrency, an indexed cluster-change re-enqueue (no fleet-wide List), per-cluster fault isolation, and a winner-lost grace window before re-placement.
- **A real endpoint publisher** for one concrete backend (Gateway API HTTPRoute), behind a pluggable interface.
- **No `InferenceService`/CRD API change**; every new value is config-driven, with no in-code magic default.

### Non-Goals

- **Global *pooled* quota / cross-cluster borrowing.** Stays per-cluster (OEP-0018 Non-Goal); unchanged here.
- **A new control-plane API surface.** No new CRD; the winner-lost grace clock is intentionally in-memory rather than a new `PlacementStatus` timestamp field.
- **Multi-cluster *load-balanced* serving.** Still single-active; this OEP makes single-active fast + complete, not multi-active.

## Proposal

### Terminology

- **Derived ISVC:** the clone the control plane creates on a candidate cluster (OEP-0018), tagged with the `ome.io/placement-origin` label for ownership/GC.
- **Selectively-caching client:** a remote client that runs an informer cache for a small allow-list of kinds (here: the derived `InferenceService`) and reads everything else live — banning a Pod informer by construction. (`workloadcluster/remoteclient.go`)
- **Watch-funnel:** a remote watch whose events are resolved to the LOCAL source ISVC key and pushed onto a small buffered channel consumed via `source.Channel` — the event-driven alternative to polling (MultiKueue `multikueuecluster.go`).
- **Two-backoff:** an *establish* backoff (1m→10m) bounding a single hung `Watch()` call, distinct from a *retry* backoff (0→5m20s) pacing reconnect attempts.

### The shape of the fix: read from a cache, converge on events

The load-bearing observation:

> The OEP-0018 architecture is right; it needs a performance layer, not a re-architecture. The first and biggest win is to **serve the live path from the selectively-caching client** — turning every per-poll cross-cluster GET from a remote round-trip into a local cache read.

## Design Details

### Connection-layer performance
`buildRemoteClient` builds the selectively-caching client when cached kinds are configured, and `NewNeverCachingClient` when none are. This OEP caches one kind, the derived `InferenceService`. The client never caches Pods, and a cache that cannot sync fails the connection. A cancel wired into `Disconnect` tears the cache down. The cached kinds + the `ome.io/placement-origin` selector are *injected* via `SetCacheOptions` rather than imported, because `workloadcluster` must not import `placement` (which already imports it) — injection also keeps the values config-driven. `ClientTuning` (QPS/Burst/PerCallTimeout) is applied to the `rest.Config`; a two-backoff (establish 1m→10m racing a `Watch` timeout, retry 0→5m20s) spaces reconnect requeues. Timing knobs (health interval, connection grace, events-batch period, reconnect backoff) are functional options on `SetupWithManager`.

A subtlety: because the derived `InferenceService` is a cached kind, the *same* per-cluster client serves the GC's remote derived-list from the cache. That is safe (origin-scoped + the empty-live-set guard) but can transiently under-report on a cold cache (the GC then skips a delete that passes on the next cycle). The control-plane live-UID list stays uncached (it uses the GC's `APIReader`).

### Placement reconciler scale
The placement controller sets `MaxConcurrentReconciles` from configuration. `isvcsForClusterChange` uses a field-indexed lookup (`ome.io/placement-eligible`) instead of a List of all ISVCs, so a WorkloadCluster change re-enqueues only ISVCs whose candidate set includes (or just lost) the changed cluster. A per-cluster timeout (`placement.fanoutTimeout`) bounds each member read, apply and delete, so one wedged remote can't block healthy peers. A configurable winner-lost grace window distinguishes a *disconnected* winner (hold, don't arm the clock) from a derived *absent on a connected* winner (re-place only after grace). The grace clock is in-memory (keyed by source UID), strictly conservative (only ever delays a re-race).

### Event-driven status (the watch-funnel)
The watch-funnel resolves each remote event to the LOCAL source ISVC key and pushes it onto a small buffered channel consumed via `source.Channel`. A batch delay (`placement.statusBatchPeriod`, 1s by default) folds a burst of events for one ISVC into one reconcile (mirrors MultiKueue `wlUpdateCh`). Events drive status convergence; a long safety requeue (`placement.statusSafetyRequeue`) only recovers a missed event. With no funnel channel the controller stays poll-only, so the funnel is an optimization, not a dependency.

### Fan-out breadth
Nomination is split from execution: a `Dispatcher` nominates candidates, and the clone/delete executor acts on the nominations. The controller saves accepted nominations in the placement plan it persists in status. `AllAtOnce` nominates every matched candidate. `Incremental` (`placement.dispatcherMode`) nominates in batches of `placement.dispatcherStepSize`, waits `placement.dispatcherRoundTimeout` for an admission, and widens only if none admits. That bounds remote churn at high cluster counts (mirrors Kueue `incrementaldispatcher.go`).

### Endpoint publisher
Package `placement/endpoint` holds an `EndpointPublisher` interface + a Gateway API HTTPRoute backend: it programs the global host to resolve to every serving home's ingress, applies the TrafficMap weights, repoints on re-placement, and cleans up via a finalizer. The portable default uses an `ExternalName` Service. Operators independently enable per-backend hostname rewrites and BackendTLSPolicies for HTTPS origination. A separate direct-address fallback reads the matching remote HTTPRoute and its parent `Gateway.status.addresses`, then publishes those literal IPs through EndpointSlices. The publisher periodically refreshes Gateway addresses; it does not take a one-time DNS answer as durable routing state. All values are config-driven, and an unconfigured global gateway degrades to a no-op.

### Multi-node gang
**Open.** OME's scheduler-plugins `PodGroup` and Kueue's pod-group both gate a Size>1 Instance's pods; their cooperation is untested and is OEP-0018's Alpha-blocking open question. It must be proven before Alpha for PD-disaggregated/multi-node.

## Test Plan

- **Endpoint publisher:** unit coverage for per-backend hostname rewrites,
  remote Gateway selection, IPv4/IPv6 EndpointSlices, BackendTLSPolicy SNI and
  trust roots, address rotation, idempotency, stale-resource pruning, and
  teardown.
- **Multi-cluster envtest:** 1 control + 2 member envtest apiservers in one process. A source ISVC fans out to both members; the test should check winner selection + loser deletion + status flowback, re-placement when the winner's derived is deleted, and negative kubeconfig paths — all hermetic, no KIND/Docker.
- **Reconcile-throughput regression test:** a scale test on envtest, with no kubelet, should measure reconcile throughput and fail when it leaves configured bounds, so a cache or concurrency change cannot regress it unnoticed.
- **KIND e2e (authoritative):** a ≥2-cluster test against real Kueue (race, preemption, gated-wait, winner-loss re-placement, multi-node gang) — the paths that only reproduce against real Kueue.

## Graduation Criteria

- **Alpha:** the connection layer, the placement-scale changes and the endpoint publisher are wired into the control-plane manager; a multi-cluster integration test (one control plane, two member API servers) passes; one concrete endpoint backend works.
- **Beta:** the watch-funnel replaces the status poll; the Incremental dispatcher is available; the KIND e2e passes; multi-node gang proven.
- **Stable:** soak at fleet scale with a reconcile-throughput regression check calibrated on the hardware that runs it; a recorded decision on pooled quota (defer to the MultiKueue Cohort path or not).

## Drawbacks

- **Cache memory per cluster.** An informer over the derived `InferenceService` per worker cluster costs memory ∝ (#clusters × #derived); bounded because only that one low-cardinality kind is cached (Pods are banned) and scoped by the origin label.
- **Re-placement waits for the grace window.** When the winner's derived is absent on a connected cluster, the controller re-places only after the winner-lost grace window (`placement.winnerLostGrace`). A real loss therefore waits up to one window before recovery starts. A shorter window cuts that wait but re-places more often on transient gaps.
- **Endpoint backend portability.** The HTTPRoute + Service approach is vendor-neutral, but backend-level hostname rewrite and BackendTLSPolicy are extended Gateway API features. The direct-address fallback also requires permission to read the generated HTTPRoute and Gateway from each workload cluster. The interface lets a DNS/GSLB backend replace it.

## Alternatives

1. **Poll and read uncached.** Rejected: O(N) remote GETs per ISVC per 30s at 5 QPS, concurrency 1 — does not scale past a small fleet.
2. **Adopt MultiKueue wholesale** instead of porting its practices. Rejected in OEP-0018 (cedes the brain + ISVC surgery); this OEP keeps OME's control logic and only borrows the connection/perf patterns.
3. **A new `PlacementStatus` timestamp for durable winner-lost grace** (vs the in-memory clock). Deferred: the in-memory clock is strictly conservative and avoids an API change; revisit if durable grace across control-plane restarts is required.

## Open Questions

- **Watch-funnel safety requeue.** How long a safety requeue belongs behind the funnel, and should the poll→event switch be feature-gated? Owner: TBD.
- **GC vs cache.** Should the GC's remote derived-list bypass the cache (a dedicated uncached client) or accept the cold-cache under-report (safe, self-correcting)? Owner: TBD.
- **Endpoint backend.** Which environments can stay on ExternalName-only publication, and which require direct Gateway addresses? A DNS/GSLB publisher remains an option for networks where the control-plane Gateway cannot reach workload Gateway addresses. Owner: TBD.
- **Multi-node gang.** Do `PodGroup` and Kueue's pod-group cooperate for a Size>1 Instance, or deadlock/double-count? Must be proven before Alpha. Owner: TBD.

See also: OEP-0018 (the alpha this hardens) and OEP-0018.1 (the sibling fractional-admission scale-out follow-up — a complementary axis).
