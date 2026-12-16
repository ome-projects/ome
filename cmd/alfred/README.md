# Alfred

Alfred is OME's GPU cluster caretaker. It recommends defragmentation and
evacuation of workloads from unhealthy or maintenance-marked nodes. With
explicit execution opt-in, it requests whole-instance migrations through OME's
public migration API; the workload-owning controllers perform the migration.

## How it works

Every replica observes cluster state. Only the elected leader evaluates node
health and defragmentation policies, applies safety budgets, and reports
recommendations or dispatches migration requests. Before it dispatches a move
the scheduler places, Alfred simulates it in an isolated scheduler worker with
an explicitly configured Kubernetes or OME scheduler profile, then rechecks the
source and cluster state. A topology-domain move, pinned to a required target,
and a move onto a new TPU slice are not simulated; they keep the other checks.

For the bundled, pinned scheduler profiles, Namespace annotation-only updates do
not invalidate that final scheduling-state check. Namespace names, UIDs, labels,
lifecycle, membership and unknown fields still do, as do annotations on Pods,
Nodes and PodGroups. Raw simulation inputs remain unchanged. This is a narrow
noise filter, not progress under arbitrary cluster churn or a guarantee for
operator-supplied simulator binaries.

- [`main.go`](main.go): process setup, configuration, workers and leader election.
- [`pkg/alfred`](../../pkg/alfred): snapshots, policies, guards, dispatch journal,
  reporting and metrics.
- [Scheduler simulator](../../pkg/alfred/simulator/README.md): profile matching,
  execution prerequisites, supported inputs and recovery procedures.

Alfred does not import workload or OMENative controller behavior. Its bounded
status reader uses the shared IR wire codec; that read-only codec is the sole
approved controller-package dependency. Migration mechanics remain outside
Alfred.

## Configuration and limits

Start with the [Helm defaults](../../charts/ome-alfred/values.yaml) or
[Kustomize configuration](../../config/alfred). The default is `recommend-only`:
Alfred can publish reports and Events but does not request migrations. Node
health conditions and maintenance conditions, labels and taints are configurable. A maintenance
rule can also ask Alfred to cordon its nodes in execute mode; that needs the
separate `maintenanceCordon` opt-in, and Alfred never uncordons.

Execution requires compatible scheduler workers, explicit migration startup
configuration (`--migration-api-version=v1`, or `v2` for topology-domain
moves), execution policy, admission guards and a retained dispatch journal.
The OME controller also needs valid `lifecycle.audit` configuration;
Alfred's compatibility flag does not discover consumer readiness. See the
[migration API guide](../../site/content/en/docs/tasks/request-an-instance-migration.md).

New migrations respect both the replica's pause flag and the public placement
execution policy. A paused or invalid authority envelope on the replica or its
origin-marked owner prevents submission, including while owner policy projection
is pending. A valid release must clear both observed pauses before new work proceeds.
Already submitted migrations remain tracked; a pause does not cancel them or
stop reconciliation of allocated work. Alfred only reads this placement protocol;
it does not implement placement-controller or migration-controller behavior.
Pause-related recommendations and dispatch diagnostics can currently report
generic ineligibility or source-change reasons rather than identifying the pause.

Current execution supports eligible OMENative instances only. RawDeployment,
LWS and other workloads have no eviction adapter. TPU instances move only with
`tpuSliceMigrationEnabled`, when OME provisions one slice per Instance; those
moves check free slice capacity instead of simulating placement. Simulation reserves no
capacity; target hints are preferences, not scheduling-time health guarantees,
and only a topology-domain move's required target binds its replacement. One
unresolved request blocks new evacuations and defragmentation moves;
topology-domain moves have a lane and caps of their own (below). Do not erase
the journal to unblock it. These limits and the recorded qualification results are not a
production-readiness guarantee.

New prepared requests use a versioned semantic source fingerprint. Retries keep
the exact UUID and payload across diagnostic status updates or a valid, fully
observed placement pause/release. They still require unchanged source identities,
specs, gang members, lifecycle state and authority identity, plus fresh policy,
budgets, simulation and submission checks. Generations must remain stable during
each simulation attempt. Condition states and lifecycle timestamps remain fenced;
event stamps, previous-failure diagnostics and condition messages do not.

Pre-upgrade prepared requests retain their original strict fingerprint: Alfred
never rewrites their fence to authorize a retry. Unknown fingerprint versions
cannot be retried, but already published requests still reconcile. `SourceChanged`
also covers unknown or malformed stored fingerprints, so it does not always mean
the live source changed. A pause that outlasts the acknowledgement deadline can
leave a request stalled; this change does not resume stalled requests. The
pre-dispatch checks do not provide an atomic
transaction across owner and replica objects, fence future consumer acceptance,
or reserve a destination. Typed source fingerprints cover fields known to the
running Alfred binary, not unknown fields from a newer API version.

## Topology-domain moves

The `domainDefragmentation` policy plans the Instance moves that leave more
topology domains, such as racks, with room for a gang: an Instance whose pods
need several nodes of one domain. It always reports the plan. With `execute`
it also requests the moves a gang that waits for room needs, as migration
requests of version 2: each names a required target (the domain) and a
placement timeout.

**Version 2 needs a consumer that accepts it, and this repository's
controller does not yet**: its audit record reads schema version 1 only, and
it neither confines a replacement to a required target nor ends a move at its
placement timeout. Until a release of it does, leave `execute` off; the policy
then only reports.

Alfred requests these moves only when all of these hold:

1. `mode: execute`.
2. `policies.domainDefragmentation.enabled` and `execute` are `true`.
3. The command runs with `--migration-api-version=v2` (Helm
   `migration.apiVersion: v2`).
4. The observation reads the Kueue queues of GPU pods, which it does whenever
   2 holds, so that a move is requested only where its replacement can be
   admitted.

The block, under `policies.domainDefragmentation`:

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Plan and report. |
| `topologyKey` | none | The node label that names a node's domain, as the scheduler places gangs by it. Required when enabled. |
| `gangSizes` | `[16, 8, 4, 2]` | Gang sizes, in nodes, to make room for; positive and distinct. A waiting gang of another size is served too. |
| `maxMoves` | `10` | Instances one plan moves in one hardware pool. Also the requests of one pass in one pool, and the moves requested out of one domain for one waiting gang in 24 hours. |
| `maxMovesPerWorkload` | `1` | Instances of one InferenceService one plan moves. |
| `reclaimableBelowPriority` | unset | A node whose accelerator pods all run outside OME below this priority counts as free. |
| `execute` | `false` | Request the moves a waiting gang needs. |
| `placementTimeoutSeconds` | `300` | A requested move whose replacement is not placed in this time fails (30 to 7200). |
| `maxInFlight` | `3` | Requested moves at once. A pass sends as many as fit in its share of the pass deadline. |
| `maxMovesPerHour` | `20` | Moves requested in any hour. |
| `maxDomainsPerGang` | `2` | Domains freed for one waiting gang within 24 hours. |

Add `GangWaiting` and `MigrationEnded` to `earlyTickOn` when Alfred requests
these moves: a pass then starts when a gang starts to wait, and when a move
Alfred requested ends. Without them, a waiting gang waits for the regular pass
(`decisionLoopInterval`, five minutes by default).

To stop requesting moves, set `execute: false`; the policy goes on reporting,
and requests already sent run to their end. To stop the policy, set `enabled:
false`. Before rolling back to a release without version 2, follow the
[rollback steps](../../pkg/alfred/simulator/README.md#roll-back). The
[dispatch docs](../../pkg/alfred/simulator/README.md#lanes-and-budgets) give
the lane's budgets, the life of a request, its reasons and the accepted limits.

Metrics:

| Metric | Labels | Published by | Meaning |
|---|---|---|---|
| `alfred_domain_gang_headroom` | `pool`, `nodes` | Every replica, while the policy is enabled | More gangs of this many nodes that fit now, each in one domain. |
| `alfred_domain_gang_headroom_planned` | `pool`, `nodes` | Every replica, while the policy is enabled | The same once the planned moves are done. |
| `alfred_domain_gang_packing_bound` | `pool`, `nodes` | Every replica, while the policy is enabled | The same with the free nodes packed perfectly. |
| `alfred_domain_waiting_gangs` | `pool`, `nodes`, `state` | The leader, while the policy requests moves | Waiting gangs by what the pass does for them (below). |
| `alfred_dispatch_unresolved_requests` | `version` | The leader, with migration dispatch on | Requests journaled that have not ended. No series: unknown. |

The states of `alfred_domain_waiting_gangs`: `Room`, a domain has room for the
gang or is about to; `Requested`, Alfred asks for the moves of one step for it;
`DomainLimit`, it had its domains for the day; `NoQuota`, Kueue could not admit
the replacements of the Instances that would have to move; `NoPlan`, no step
within the limits frees a domain for it.

## Build and verify

From the repository root:

```sh
go build ./cmd/alfred
go test ./cmd/alfred/... ./pkg/alfred/...
(cd pkg/alfred/simulator && go test ./...)
```

Follow the [local kind/KWOK harness](../../hack/alfred-kind-e2e/README.md) for
real-controller and scheduler acceptance tests. Its
[qualification record](../../hack/alfred-kind-e2e/QUALIFICATION.md) identifies
the revisions actually tested and remaining gaps. Unit tests and virtual-GPU
acceptance tests do not establish real inference-traffic continuity.
