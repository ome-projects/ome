# OEP-0018.5: Member informer reads for placement

## Summary

Placement reads member InferenceServices and runtime definitions from informers
running in the hub manager when member caching is enabled. Writes still reach
the member API and carry the concurrency and ownership checks that protect them.

## Motivation

Many services can share one runtime. Repeatedly fetching that runtime
over the network makes every placement reconciliation depend on API latency.
A slow read can exhaust the member operation deadline before an update starts.

The existing member cache stores selected InferenceServices, but planned
placement bypasses it. Runtime resolution also repeatedly reads dependencies.
Watching those objects amortizes network reads across services and reconciles.

### Goals

- Serve member InferenceService, ServingRuntime, and ClusterServingRuntime GET
  and LIST operations from initialized hub-side informers.
- Reconcile affected placement sources when member runtime definitions change.
- Preserve object ownership, conditional writes, member demand validation,
  drain acknowledgement, and observation grace.
- Report unavailable caches as unknown observations without a live GET fallback.

### Non-Goals

This change does not cache Pods or InferenceReplica inventories. It does not
remove live hub source checks or direct reads of other runtime dependencies,
including models, revisions, configuration, and hardware reports. It does not
promise an atomic snapshot across Kubernetes resources.

Allocation release retains a direct ISVC absence check. A cache miss can hide a
newly created service before its components exist, so it cannot prove that the
member stopped holding execution authority.

## Proposal

The existing `workloadCluster.cacheEnabled` setting enables the three cached kinds. A
separate cache belongs to each member connection and registration UID. Disabling
the setting preserves direct reads. No additional timeout default is introduced.

The member credential needs cluster-wide LIST/WATCH access for all three kinds.
The cache contains all objects of these kinds visible to that credential.
An origin label filter cannot establish absence: an unrelated same-name ISVC
must remain visible so placement can reject an ownership collision. Shared
runtimes and inheritance parents also need not carry placement labels. Event
handlers continue filtering which objects can trigger placement sources.

Each configured informer is created before initial synchronization. Placement
cannot read from an uninitialized or stopped cache. A known LIST/WATCH failure
makes its observations unavailable until its stream recovers. Normal object
inactivity is not evidence of a failed watch. Separate cluster health probes and
the configured connection grace continue detecting unreachable members.

## Design Details

### Reads and recovery

Cached GET success means an observation from a synchronized informer whose
stream has no known failure. It does not mean the object is current at the API
server. Objects may lag while watch events are processed. Reads made during a
known stream failure return a recognizable cache-unavailable error. Placement
uses its existing unknown-observation and grace behavior for that error.

A watch that the API server closes is not a known failure. client-go asks for a
timeout of five to ten minutes on every watch, then the informer reopens the
watch from its last resource version. Reads keep their current state while the
new watch opens, for at most the establishment budget. A new watch that fails to
open, or does not open within that budget, fails reads like any known failure.
A watch error event, or a LIST that replaces the store, fails reads at once.
With no establishment budget, a closed watch fails reads at once. Without this
rule every cached kind fails reads at each routine restart, several times an
hour per member, and member writes that need those reads wait for a later pass.

The informer reconnects and relists through client-go. Cache recovery, source
events, runtime events, and the configured safety requeue allow reconciliation
to resume. Replacing a cluster registration or its credentials replaces the
cache. A stopped cache cannot become a valid reader for the replacement.

The configured request timeout bounds LIST calls. The existing establishment
budget bounds opening a watch, then stops counting once the stream opens. An
ordinary request deadline must not expire an established watch. Event handlers
share the informer's stream and check connection replacement on the configured
funnel resync interval.

### Conditional member writes

Placement resolves runtime inputs and checks member ownership through the
member client. The client serves the three selected kinds from cache and sends
other requests to the API. Updates use the observed resource version. Patches
use optimistic locking. Deletes keep UID and resource-version preconditions.
Creates return AlreadyExists if a cache miss hides an existing object.

When the cache has no ISVC and the direct component and Pod inventories are
empty, placement confirms ISVC absence through the member API before releasing
allocation authority. A present object or failed confirmation keeps the
observation unknown. This check does not run for an unavailable cache or a
normal observation of an existing service.

A conflict ends this member's attempt and schedules another reconciliation.
Repeating the same cached read in an immediate write-retry loop cannot make the
cache catch up. A successful write is not proof of member execution: existing
plan, generation, workload, and routing acknowledgements remain required.
Field-pruning diagnostics inspect successful write responses, since repeated
stale observations cannot prove that the API discarded a field.

### Runtime changes and capacity

Runtime and inheritance resolution retains dependency identity checks, evaluated
against cached observations for the selected kinds. It can reject a dependency
change observed during resolution, but cannot detect an event still in transit.

Ordinary runtime changes converge when the event arrives. Capacity-based plans
also carry their existing rendering demand contract. The member compares that
contract with its actual rendering before projecting workloads. A stale hub
runtime cannot authorize a different member resource shape through that path.
Live hardware reports and workload inventories retain their existing checks.

Runtime changes enqueue eligible sources targeting the changed member. The first
implementation may conservatively enqueue more sources than directly reference
the changed runtime: automatic selection and inherited parents make a simple
name-only dependency index incomplete. Queue deduplication and the existing
concurrency limit bound reconciliation.

### Serving observations

An unavailable ISVC informer does not establish absence or reset observation
grace. Previously observed readiness is retained only under the existing grace
contract. The failure timestamp remains persisted across hub restarts. Runtime
cache unavailability blocks changes requiring that runtime while independent
serving observations continue.

## Test Plan

- Prove cached SR, CSR, and ISVC reads do not issue direct GETs after sync.
- Exercise initial sync, watch failure, reconnect, and cache teardown.
- Keep reads available while the informer reopens a watch the server closed;
  fail them when the reopen fails or outlasts the establishment budget.
- Verify shared runtimes and unrelated same-name ISVCs are visible.
- Reject stale-version updates and UID-changing deletion races, then converge
  after the informer observes the new object.
- Confirm absence before releasing allocation authority after a cache miss.
- Verify runtime changes, including parent changes, enqueue placement sources.
- Preserve unknown-observation grace and existing member demand rejection.
- Run formatting, vet, lint, unit/envtest suites, and targeted race tests.

## Graduation Criteria

Alpha requires the tests above and a reviewed implementation. Operational
graduation requires measuring direct request reduction, cache memory, watch
reconnect behavior, and placement convergence on a representative installation.

## Drawbacks

Caching unfiltered ISVCs increases hub memory compared with the origin-filtered
cache. Initial synchronization adds LIST load. Runtime edits can enqueue many
sources, and informer lag can cause retried writes. A silent stalled stream is
subject to transport and cluster-health detection rather than a per-object age
guarantee. A closed watch that never reopens leaves reads on the last state for
up to the establishment budget before they fail.

## Alternatives

1. Keep live reads and increase deadlines. This retains repeated network load
   and occupies reconcile workers longer during API delays.
2. Fall back to direct GETs whenever the cache is unavailable. This preserves
   startup progress but restores the same dependency during an outage.
3. Make every runtime an immutable revision before using caches. This is a
   larger API contract change; existing member demand validation already
   protects capacity rendering, while ordinary updates can converge eventually.

We choose cached reads with explicit unavailability and conditional writes.

## Open Questions

How much cache memory and runtime-event fan-out does a representative
installation incur? A dependency index can narrow runtime events if those
measurements justify it.
Other resource kinds require a separate memory and consistency assessment before
being added to the cache.
