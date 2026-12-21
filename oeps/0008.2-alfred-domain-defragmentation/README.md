# OEP-0008.2: Alfred topology-domain defragmentation

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Terminology](#terminology)
  - [The failure: free nodes, no free domain](#the-failure-free-nodes-no-free-domain)
  - [Why Alfred does not help today](#why-alfred-does-not-help-today)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [What is counted](#what-is-counted)
  - [The plan](#the-plan)
  - [Stage 1: report](#stage-1-report)
  - [Stage 2: moves for a waiting gang](#stage-2-moves-for-a-waiting-gang)
  - [What changes in Alfred](#what-changes-in-alfred)
  - [Risks and mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Observation](#observation)
  - [Planning](#planning)
  - [Reporting](#reporting)
  - [Waiting gangs](#waiting-gangs)
  - [Requests](#requests)
  - [Dispatch](#dispatch)
  - [Configuration](#configuration)
  - [Observability](#observability)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

Tl;dr: a pool has 100 racks of 16 nodes. Ten racks hold one single-node
Instance each and nothing else. Those racks have 150 free nodes between them,
and none can take an Instance that needs 16 nodes of one rack. Moving the ten
Instances into racks that are already partly used makes room for ten such
Instances, with no capacity added.

Alfred's defragmentation policy looks inside one node at a time, so nothing
gathers the free nodes back together. This OEP adds a policy that counts how
many more multi-node Instances of each size fit, and plans the fewest Instance
moves that raise that count.

The policy has two stages. The first only plans and reports: it publishes the
gap as metrics and lists the planned moves in Alfred's existing
recommendations. The second, behind its own switch, requests moves, and only
for a gang that waits for room: the moves of one step that give that gang a
domain. Each such request names the domain its replacement must land in and a
time by which it must be placed, so a move never lands where it costs a
larger gang.

## Motivation

### Terminology

- **Domain**: the nodes that share one value of a topology label, such as the
  nodes of one rack. The scheduler places every pod of a gang inside one
  domain.
- **Gang**: an Instance whose pods run on several nodes. Its size is its
  number of nodes.
- **Unit**: an Instance that Alfred could move now. It moves whole.
- **Free node**: a node a gang could take now.
- **Headroom** of a size: how many more gangs of that size fit, each inside
  one domain.
- **Packing bound** of a size: the headroom if the free nodes were gathered in
  as few domains as possible.
- **Step**: the moves out of one domain that together make room there for one
  more gang.
- **Waiting gang**: a gang every pod of which the scheduler tried and found
  no node for.
- **Required target**: the domain a requested move's replacement must land
  in.

### The failure: free nodes, no free domain

In the pool of the summary, 150 nodes are free and the headroom for gangs of
16 is zero in those ten racks. The cause is ten single-node Instances.

Placement cannot prevent this for good. Instances come and go, a scale-down
leaves holes, and a pod that preempts another lands wherever its victim ran.

### Why Alfred does not help today

Policy #1 (OEP-0008) scores the free GPUs inside each node, for sizes up to
one node. It does not read which nodes share a domain, so a pool in the state
above scores as not fragmented. TPU partition defragmentation (OEP-0008.1)
reads TPU partitions, not GPU nodes.

### Goals

1. Publish, for each hardware pool and gang size, the headroom now, the
   headroom the planned moves reach, and the packing bound. An operator can
   then see the gap before anything moves.
2. Plan the fewest whole-Instance moves that raise headroom. A larger size
   gains first.
3. Make every planned move safe to carry out. It lands in room that is free
   before any move runs. Done in plan order, it costs no gang of the size it
   makes room for, or of a larger size.
4. Bound a plan by a number of moves, in total and per InferenceService, and
   plan only Instances that Alfred could move now.
5. Stage 1 requests nothing. The plan is advice.
6. Stage 2 requests a move only for a gang that waits for room, only the
   moves of one step that gives it a domain, and only where the replacement
   can run and be admitted.
7. A requested move's replacement lands in the planned domain or the move
   fails, within a set time, and leaves its Instance where it was.
8. Requested moves never delay a health or maintenance evacuation by more
   than one placement timeout, and have budgets of their own.

### Non-Goals

- **Moving work when no gang waits.** Stage 2 does not pack a pool ahead of
  demand. The report shows what packing would gain.
- **Changing where the scheduler places pods.** Better placement slows
  fragmentation down. It is worth doing, separately.
- **Holding freed domains back for large gangs.** A reservation is a separate
  proposal.
- **Gangs whose pods share nodes.** A node counts as free or taken as a
  whole, and an Instance that shares a node with other work is not a unit.
- **Moving work across clusters or hardware pools.** Each pool is planned on
  its own.
- **Workloads Alfred cannot move.** RawDeployment and LeaderWorkerSet
  Instances stay where they are.

## Proposal

### What is counted

A node is **free** when a gang could take it now: it is a valid migration
target and holds no accelerator pod.

A cluster that fills idle nodes with low-priority work can set
`reclaimableBelowPriority`. A node whose accelerator pods all run outside OME
below that priority then counts as free too. The scheduler can preempt those
pods for a pod at or above that priority. So only Instances at or above it
are planned.

A **unit** is an OMENative Instance that Alfred could move now, and whose
accelerator pods hold whole nodes of one domain alone. Those nodes must be
free once the Instance leaves. Its size is its number of nodes. A single-node
Instance is a unit of size one.

**Headroom** of size `s` is the sum over domains of `floor(free / s)`.

### The plan

Sizes are ranked largest first. The plan is a list of steps. A step moves
units out of one domain, so that the domain has room for one more gang of a
size. Each step works for the largest size that can still gain a gang, with
the fewest moves, then the fewest nodes moved.

- A move never costs a gang of the size its step works for, or of a larger
  size. It can cost a gang of a smaller size.
- A domain that work leaves takes no work in the same plan. So every move
  lands in room that was free before the plan.
- A unit moves once, and only to a domain it may run in.
- The moves of one step make room for their gang only once all of them are
  done.
- The same snapshot always gives the same plan.

A step can spend a unit, a move of the plan or a move of its workload that a
later step needs more. So the planner plans again with one of the first
plan's units left in place, for each of its first units in turn, and keeps
the best plan: the most headroom for the largest size, then for the next,
then the fewest moves.

A caller can say how many steps each size may get, and what each unit's
replacement draws on which quota. The plan then works only for the sizes
asked for, and keeps all its moves within every quota.

The planner searches within a bound and is not exact. It moves a unit only
when a size gains a gang, so it never moves work for a tie.

### Stage 1: report

Each planned move is an advisory Candidate. Alfred's reporter lists it in the
recommendations ConfigMap and in an Event on the InferenceService. The arbiter
and the dispatcher never see an advisory, so the report writes no migration
request in any mode.

The plan is reported whether or not Alfred is set up to request moves. An
operator can then read it before granting Alfred the permission to move
anything.

### Stage 2: moves for a waiting gang

With `execute`, in Alfred's execute mode, the policy also asks for moves. It
asks only for a waiting gang, and gangs are served oldest first.

1. A gang for which a domain has room, or is about to have room because a
   move in flight empties it, gets nothing: the scheduler places it.
2. Otherwise the policy plans one step that frees a domain the gang may run
   in, and asks for that step's moves. A gang gets one step at a time.
3. A domain started for a gang is finished for it first. Only when that is
   not possible is another started, and a gang gets at most
   `maxDomainsPerGang` domains a day.

A move is asked for only when all of this holds:

- Its replacement lands on nodes that are free now, in a domain no Instance
  is moving out of. Nodes that are only about to be free are room for the
  gang, not for a replacement.
- The replacement may run on the nodes of that domain, by the node selectors,
  required node affinity and tolerations of the Instance.
- The queue of the Instance could admit the replacement beside every
  replacement that is asked for and not admitted yet. A replacement runs
  beside its original until it serves, so it needs quota of its own.
- The gang would get nodes of the freed domain that no other gang of the pass
  was given.

The request names the planned domain as its **required target** and carries a
**placement timeout**. The consumer confines every pod of the replacement to
nodes of that domain. If they are not bound within the timeout, it fails the
move and removes the replacement; the Instance keeps running where it was.
Alfred then keeps work out of that target for an hour.

Requested moves run in a lane of their own, beside Alfred's other moves, with
their own limits. Evacuations for node health and maintenance go first in
every pass.

### What changes in Alfred

- A new policy package, `pkg/alfred/policy/domaindefrag`: the reading of
  domains and units from the snapshot, the policy and its gauges. The planner
  is a package below it that imports nothing of Alfred.
- A config block, `policies.domainDefragmentation`, off by default, with
  `execute` off by default.
- The snapshot keeps each accelerator pod's priority, tolerations and node
  selector. With `execute` it also lists the waiting gangs, and reads the
  Kueue queue of GPU pods and what those queues could admit.
- Migration requests of version 2: a required target and a placement timeout.
  Three optional fields on the migration status record them and say when a
  move failed on its placement timeout.
- The dispatcher gets a lane for these moves: budgets, a circuit breaker and
  a failure backoff of their own, and a share of each pass.
- Two triggers for an early pass: a gang starts to wait, and a move Alfred
  requested ends.
- Gauges, one Candidate reason (`DomainFragmentation`), one advisory reason
  (`DomainMovePlanned`) and its Event text.
- The per-workload cooldown check moves from Policy #1 to the shared policy
  package. Both policies use it.

Version 2 needs a consumer. Until the controller accepts version 2 requests,
stage 2 stays off: Alfred refuses to send them unless it is started for
version 2, and a consumer that knows only version 1 rejects them.

### Risks and mitigations

| Risk | Mitigation |
|---|---|
| The report is read as a promise of where a replacement lands | It is advice. The recommendation names free nodes of the planned domain as hints only, and the Event says that nothing is requested. |
| An operator carries out one move of a step and gains nothing | The moves of one step share a score in the recommendations. |
| A requested replacement lands in another domain and costs a larger gang | The request has a required target. The consumer confines the replacement to it or fails the move. |
| A replacement that cannot be placed holds quota and nodes | The placement timeout fails the move and removes the replacement. Alfred holds that target off for an hour. |
| Requested moves starve an evacuation | Evacuations go first in every pass and have their own budget. While one is held up by a replacement Alfred started, no further domain move is written. |
| Alfred moves work for a gang that no longer waits | The gang is read again, directly, before a request is journaled and before a journaled request is retried. A gang that is gone, bound, gated or not tried by the scheduler gets no request. |
| Two moves are promised the same room or quota | Room and quota of a requested move stay claimed from the request until its replacement is seen placed and admitted, also while caches lag. A claim that cannot be sized stops every move that needs quota. |
| One service takes every move | `maxMovesPerWorkload`, 1 by default. |
| A gang that can never be satisfied takes moves all day | `maxDomainsPerGang` and `maxMoves` bound the domains and the moves per domain a gang gets in a day. |
| A cluster with no topology label | The policy is off by default and refuses to load without `topologyKey`. |

## Design Details

### Observation

The policy reads the snapshot every policy reads. A GPU node joins the domain
its `topologyKey` label names, inside its hardware pool. A node without the
label is in no domain.

A node is not usable by a gang when it offers no GPUs, or is not Ready,
cordoned, unhealthy, just recovered, under maintenance, marked for scale-down,
or preemptible while the spot policy avoids such targets. A node with a
NoSchedule or NoExecute taint is usable only if a gang is taken to tolerate
that taint: at least half of the pool's nodes that run an Instance carry it.
A taint on fewer nodes marks nodes set apart for some workload. The taints
Kubernetes sets on a node in trouble (`node.kubernetes.io/...`) never count.
A node that is not usable is never free, and an Instance on it is not a unit:
moving the Instance would free nothing.

An Instance is not a unit either when:

- It spans two domains or two pools, or shares a node with another
  accelerator pod.
- Its workload opted out of moves, moved within its cooldown, or failed its
  last move within the holdoff.
- Its Component is not steady, or its model cannot be resolved or sits on a
  volume that cannot move.
- One of its GPU pods ranks below `reclaimableBelowPriority`.

Some workloads may run on some nodes only. A model can be ready on part of
the nodes, a workload can avoid preemptible nodes, and its pods can carry a
node selector, a required node affinity or lack a toleration. The scheduler
picks the nodes of a replacement. So such a workload may move only to a
domain whose free nodes all suit it.

An Instance with a pod that asks for more GPUs than a whole node of its pool
has is not a unit: a free node may be too small for it.

### Planning

The planner is a pure function of the domains, the sizes and the limits. It
imports nothing of Alfred.

Units that may move to the same domains form a class, which the caller names.
The planner keeps, per class, the domains that may take work by the room they
have left, so it does not scan every domain for each unit.

A step is searched for within a bound on the choices it tries. A search that
runs out falls back to a second one: units leave largest first, each into
the tightest room that takes it. The cheaper of the two steps is kept.

Limits bound a plan: moves in total, moves per workload, steps per size, and
what may be drawn on each quota. A limit of zero allows no move.

### Reporting

A planned move is reported with the Instance, one node it would leave, up to
three free nodes of the planned domain, reason `DomainFragmentation` and
advisory reason `DomainMovePlanned`. Nodes that hold no accelerator pod are
named first. The score is the negated number of the
move's step. Earlier steps rank first, and the moves of one step share a
score.

The Event on the InferenceService reads, for example: "Moving engine instance
3 off node n17 onto free nodes such as n42 is part of a plan to make room for
an instance that needs more nodes. The plan may need other moves too. Alfred
only reports it and requests no move." It is sent once while the move and
its target stay in the plan, not on every pass.

Alfred's prediction stage can also simulate where the scheduler would place
the replacement of an advisory, and record it beside the recommendation. For
this policy that shows whether the scheduler would choose the planned domain.
The stage runs in `recommend-only` mode when a scheduling profile and
simulation workers are configured. It simulates at most eight candidates per
pass, over all policies, so some planned moves get no prediction.

### Waiting gangs

A gang waits for room when every pod of one multi-pod Instance is pending,
not bound, not being deleted, held by no scheduling gate, nominated to no
node, and marked unschedulable by the scheduler, for at least 15 seconds. Its
workload must have no migration in flight, and its Instance must ask for as
many pods as wait. Its size is the number of whole nodes its pods need, each
pod whole on one node. A gang with a pod larger than a whole node of its pool
is not served: no move makes it room.

The gang's pods say where it may run: their node selectors, required node
affinity and tolerations rule out every domain with a usable node they do not
allow. No step frees such a domain for the gang. It still counts as room for
the gang when enough of its free nodes suit it.

A gang whose component names a topology label other than `topologyKey` is
not served: the scheduler places it by that other label.

With `reclaimableBelowPriority` set, free nodes may hold pods that only a
preempting pod at or above that priority can take. A gang that never
preempts, or ranks below it, is then not served.

### Requests

A migration request of version 2 adds two fields to version 1:

```json
{
  "schemaVersion": "v2",
  "component": "engine",
  "instance": 3,
  "from_node": "n17",
  "hint_target_nodes": ["n42"],
  "required_target": {"topology_key": "topology.example.com/rack", "values": ["r7"]},
  "placement_timeout_seconds": 300
}
```

- `required_target`: the consumer admits the replacement's pods only to nodes
  whose label `topology_key` has one of `values` (1 to 16 values). Hints stay
  preferences inside it.
- `placement_timeout_seconds` (30 to 7200): the consumer fails the move when
  the replacement's pods are not all bound this long after it was created,
  or when it has created no replacement this long after the request.

The consumer records both on the migration's status (`requiredTarget`,
`placementTimeoutSeconds`), and sets `failureReason: PlacementTimeout` when
the timeout ended the move; the status has `allocatedAt` only if a
replacement was created. A consumer that knows only version 1 rejects a
version 2 request; it never runs one without its target.

Alfred sends version 2 only when started with `--migration-api-version=v2`.
A request with a required target skips Alfred's placement simulation, which
would pick nodes for it, and keeps every other check: budgets, cooldowns,
opt-outs, the breaker, and a fresh read of the Instance and its owner.

### Dispatch

- **Lane.** Domain moves run apart from Alfred's other moves, which stay one
  at a time. Up to `maxInFlight` domain moves run at once and
  `maxMovesPerHour` are requested in any hour. They have their own circuit
  breaker and failure backoff.
- **Evacuations first.** Each pass handles the other moves first, in at most
  two thirds of the pass deadline. A domain move starts no cooldown for an
  evacuation. While a health or maintenance evacuation is held up by a pending
  pod group and a domain move of Alfred's may still have an unbound
  replacement, no further domain request is written. Such a replacement binds
  or fails within its placement timeout.
- **For whom.** A request records the gang and the domain it frees for it.
  Alfred counts the moves and the domains a gang got in the last day from
  that record. The gang is read again on a lossless reader before a request
  is journaled, and before a journaled request is retried.
- **Claims.** Every request with a required target that may be running is
  given back to the policy from the journal, with its target and its size.
  Its room and its quota stay claimed while the caches lag behind its status,
  and for a minute after it completes.
- **After a placement timeout.** The move's target is held off for an hour.
  The workload is not held off: the timeout says nothing about it. A timeout
  with no replacement created says nothing about the target: it counts as a
  failed move of the workload.
- **Journal.** The journal stays readable by a release that knows only
  version 1. What that release does not know is kept beside it. A gauge
  counts the unresolved requests by version; a rollback to such a release
  waits until it shows no version 2 request.

### Configuration

```yaml
earlyTickOn: [NodeConditionChange, NodeMaintenanceChange, GangWaiting, MigrationEnded]
policies:
  domainDefragmentation:
    enabled: false
    # The node label the scheduler places gangs by.
    topologyKey: ""
    # Gang sizes the reported plan makes room for, in nodes. A waiting gang
    # is served whatever its size.
    gangSizes: [16, 8, 4, 2]
    # Instances one plan moves in one hardware pool. Also the requests of
    # one pass in one pool, and the moves requested out of one domain for
    # one waiting gang in a day.
    maxMoves: 10
    # Instances of one InferenceService one plan moves.
    maxMovesPerWorkload: 1
    # Optional. A node whose accelerator pods all run outside OME below this
    # priority counts as free, and only Instances at or above it are planned.
    # reclaimableBelowPriority: 0

    # Stage 2. Request the moves a waiting gang needs. Takes effect in
    # execute mode with migration API version 2.
    execute: false
    # A requested move fails when its replacement is not placed in this
    # time. 30 to 7200.
    placementTimeoutSeconds: 300
    # Requested moves at once.
    maxInFlight: 3
    # Moves requested in any hour.
    maxMovesPerHour: 20
    # Domains freed for one waiting gang in a day.
    maxDomainsPerGang: 2
```

### Observability

- `alfred_domain_gang_headroom{pool, nodes}`: gangs of `nodes` nodes that fit
  now.
- `alfred_domain_gang_headroom_planned{pool, nodes}`: gangs that would fit
  once the planned moves are done.
- `alfred_domain_gang_packing_bound{pool, nodes}`: gangs that would fit with
  the free nodes packed perfectly.

- `alfred_domain_waiting_gangs{pool, nodes, state}`: waiting gangs by what
  the pass does for them. `Room`: a domain has room for the gang or is about
  to. `Requested`: Alfred asks for the moves of one step for it.
  `DomainLimit`: it had its domains for the day. `NoQuota`: quota alone keeps
  it from a step. `NoPlan`: no step within the limits frees a domain for it.
- `alfred_dispatch_unresolved_requests{version}`: requests journaled that
  have not ended. No series means unknown.

The three headroom gauges are published while the policy is enabled. A
disabled policy names no topology label, so it has no domains to count. The
waiting-gangs gauge is published by the leader while the policy requests
moves.

The gauges come from the observation loop, which runs on every replica and
does not know which workloads wait after a failed move. So the planned gauge
can count a move that the recommendations leave out.

## Test Plan

- **Unit.**
  - Planner: table cases for each rule above, and the same plan for any input
    order. Random pools are checked against the rules that make a plan safe.
    No unit moves twice, or to a domain it may not move to. No move lands in
    room that was not free at the start. Every limit and every quota holds.
    No move, done in order, costs a gang of the largest size, and every step
    leaves more headroom than the pool had. A replay of each plan finds the
    headroom the planner reports.
  - Observation: which nodes are free, with and without the reclaim
    priority. Which Instances are units. Where a workload may move. Which
    gangs wait, of which size, and where they may run.
  - Policy: the Candidate of a planned move, the limits, the largest size
    first whatever the configured order, and the gauges. For requests: no
    request without a waiting gang, room, quota, or the switch; one step a
    gang; the domain and move limits per gang; room and quota of moves in
    flight, shown by the caches or only by the journal. Random pools are
    checked for requests that break one of these rules.
  - Engine: version 1 requests are written byte for byte as before. A
    version 2 request is refused unless Alfred is started for it. The lane's
    budgets, breaker and backoff. Evacuations first. Each way a request ends,
    across leader changes and lost writes. The journal as a release that
    knows only version 1 reads it.
- **End to end, in process.** The policy, the decision loop and the real
  dispatcher against a fake API server: a waiting gang gets its move; a move
  that misses its placement timeout is asked into another domain; no request
  for a gang that is gone behind a stale cache; a planned move in report mode
  writes nothing.
- **Replay.** Run the policy on a snapshot of a real cluster and compare the
  planned headroom with the packing bound.

## Graduation Criteria

- **Alpha:** stage 1 behind `enabled`. Gauges published.
- **Beta:** stage 2 behind `execute`, with a consumer that accepts version 2
  requests, run in one cluster with the report compared against what the
  requested moves did.
- **Stable:** waiting gangs get a domain within a measured time, with a
  measured number of moves per day and no evacuation delayed beyond one
  placement timeout.

## Drawbacks

- Stage 1 changes nothing in the cluster. An operator can act on the report
  by hand.
- Stage 2 serves only gangs that already wait. A gang still waits for the
  moves that make it room.
- The plan uses nodes as its measure. A pool where gang pods share nodes gets
  no plan for those Instances.
- The plan is not always the best one: the planner searches within a bound.
- Stage 2 needs the consumer to accept version 2 requests. Until then it is
  inert.

Known limits of stage 2:

- It requests moves at any time; it has no maintenance window of its own.
- A target held off after a placement timeout takes no work for the hour.
- Gangs whose pods differ are not matched pod by pod to nodes.
- The quota check covers GPU quota per queue and cohort tree. It does not
  check flavor fit or a queue's other resources.
- Gangs of different sizes, or that may run in different domains, are
  planned apart. A step for one can take room another could have used.
- A domain move's own unbound replacement can delay an evacuation for at
  most its placement timeout.
- While the pod cache is more than a minute behind, a completed move's
  target can look free.

## Alternatives

1. **Plan inside the scheduler.** The scheduler has the domains at hand, but
   it places pods and must not move running ones. Alfred already owns moves,
   their budgets and their reporting.
2. **Add a domain term to Policy #1's score.** That score weighs free GPUs
   inside a node across sizes. This objective is ranked by size and counted in
   nodes, and its unit of work is a set of moves that frees one gang. Blending
   the two would hide both.
3. **An exact solver.** An exact plan can reach more headroom or need fewer
   moves. The greedy plan is deterministic and takes milliseconds.

## Open Questions

1. **Large services.** The shared eligibility check holds a whole Component
   while any of its Instances is not ready. A large service that is rarely
   fully steady would rarely be planned.
2. **Packing ahead of demand.** Stage 2 moves work only for a gang that
   waits. Keeping a pool near its packing bound would shorten that wait, at
   the cost of moves that may never be needed.
3. **Holding freed room.** A domain freed for a gang can be taken by another
   pod first. The gang is then served again, within its daily limits. A
   reservation would close that gap.
4. **A signal for a finished import.** When a replica is replaced, the
   consumer imports its unfinished migrations. Alfred waits a fixed time for
   that. A status field that says the import is done would replace the wait.

Answered since the first version of this proposal:

- **Steering the replacement.** The migration request carries a required
  target, and the consumer confines the replacement to it. A preferred node
  affinity is not enough: other score plugins can outweigh it, a gang's
  domain is chosen before any node is scored, and a pod that fits no node
  preempts with no regard for the preference. The author ran a model of one
  pool, which is not part of this proposal: this policy and Alfred's arbiter
  against a simulated scheduler. With a preferred target, 42% to 52% of the
  waiting 16-node gangs had a domain within ten minutes. With a required
  target, 64% had one, and no replacement landed where it cost a larger gang.
- **Stability.** A domain started for a gang is finished for it. Room and
  quota of a request stay claimed until its replacement is seen placed.
- **Whom to move for.** A gang that waits, one step at a time.
- **Quota.** A move is requested only where the replacement can be admitted.
- **Pace.** A gang that starts to wait and a requested move that ends each
  start a pass.
