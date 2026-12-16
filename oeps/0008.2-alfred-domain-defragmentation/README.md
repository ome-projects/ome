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
  - [Report only](#report-only)
  - [What changes in Alfred](#what-changes-in-alfred)
  - [Risks and mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Observation](#observation)
  - [Planning](#planning)
  - [Reporting](#reporting)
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

The first stage only plans and reports. It publishes the gap as metrics and
lists the planned moves in Alfred's existing recommendations. It requests no
move, in any Alfred mode. Requesting the moves is a later stage, because the
replacement must be steered into the planned rack first (Open Question 1).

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
5. Request nothing. The plan is advice.

### Non-Goals

- **Requesting the moves.** See Open Question 1.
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

Sizes are ranked largest first. The planner repeats one step until no step is
left or a limit is reached:

1. Take the largest size that can still gain a gang.
2. For every domain, find the cheapest moves out of it that make room for one
   more gang of that size. One unit that does it alone is preferred, the
   smallest such. Otherwise its units leave largest first.
3. Send each unit to a domain that loses no gang of that size, or of a larger
   size, by taking it. That holds when the unit fits in the domain's
   remainder, `free mod s`, for each of those sizes. Among such domains,
   prefer the smallest remainder.
4. Keep the step with the fewest moves, then the fewest nodes moved.

A domain that work leaves takes no work in the same plan, and a domain that
takes work gives none. So every move lands in room that was free before the
plan. A unit moves once. The same snapshot always gives the same plan.

The moves of one step make room for their gang only once all of them are
done. Done in plan order, no move costs a gang of the size its step works
for, or of a larger size. A move can cost a gang of a smaller size.

The planner is greedy, not exact. It moves a unit only when a size gains a
gang, so it never moves work for a tie.

### Report only

Each planned move is an advisory Candidate. Alfred's reporter lists it in the
recommendations ConfigMap and in an Event on the InferenceService. The arbiter
and the dispatcher never see an advisory, so no migration request is written
in `recommend-only` or in `execute` mode.

The policy plans whether or not Alfred is set up to request moves. An operator
can then read the plan before granting Alfred the permission to move
anything.

### What changes in Alfred

- A new policy package, `pkg/alfred/policy/domaindefrag`: the planner, the
  reading of domains and units from the snapshot, the policy and its gauges.
- A config block, `policies.domainDefragmentation`, off by default.
- The snapshot keeps each accelerator pod's priority.
- Three gauges, one Candidate reason (`DomainFragmentation`), one advisory
  reason (`DomainMovePlanned`) and its Event text.
- The per-workload cooldown check moves from Policy #1 to the shared policy
  package. Both policies use it.

### Risks and mitigations

| Risk | Mitigation |
|---|---|
| The plan is read as a promise of where a replacement lands | It is advice. The scheduler places the replacement. The recommendation names free nodes of the planned domain as hints only, and the Event says that nothing is requested. |
| An operator carries out one move of a step and gains nothing | The moves of one step share a score in the recommendations. |
| A planned move could not run | Units pass the checks every Alfred policy shares, and every move lands in room free at the start. |
| One service takes every move | `maxMovesPerWorkload`, 1 by default. |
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
the nodes, and a workload can avoid preemptible nodes. The scheduler picks the
nodes of a replacement. So such a workload may move only to a domain whose
free nodes all suit it.

### Planning

The planner is a pure function of the domains, the sizes and the limits. It
keeps the domains that may take work in lists by free room, so it does not
scan every domain for each unit.

On synthetic pools, a plan of 100 moves takes about 10 ms over 130 domains and
about one second over 5,000. A unit that may move to few domains costs more:
the planner then scans the domains for one that suits it. With every unit
limited to 1 domain in 100, 10 moves over 5,000 domains take about five
seconds.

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

### Configuration

```yaml
policies:
  domainDefragmentation:
    enabled: false
    # The node label the scheduler places gangs by.
    topologyKey: ""
    # Gang sizes to make room for, in nodes.
    gangSizes: [16, 8, 4, 2]
    # Instances one plan moves in one hardware pool.
    maxMoves: 10
    # Instances of one InferenceService one plan moves.
    maxMovesPerWorkload: 1
    # Optional. A node whose accelerator pods all run outside OME below this
    # priority counts as free, and only Instances at or above it are planned.
    # reclaimableBelowPriority: 0
```

### Observability

- `alfred_domain_gang_headroom{pool, nodes}`: gangs of `nodes` nodes that fit
  now.
- `alfred_domain_gang_headroom_planned{pool, nodes}`: gangs that would fit
  once the planned moves are done.
- `alfred_domain_gang_packing_bound{pool, nodes}`: gangs that would fit with
  the free nodes packed perfectly.

The gauges are published while the policy is enabled. A disabled policy names
no topology label, so it has no domains to count.

The gauges come from the observation loop, which runs on every replica and
does not know which workloads wait after a failed move. So the planned gauge
can count a move that the recommendations leave out.

## Test Plan

- **Unit.**
  - Planner: table cases for each rule above, and the same plan for any input
    order. 300 random pools are checked against the rules that make a plan
    safe. No unit moves twice, or to a domain it may not move to. No move
    lands in room that was not free at the start. No domain both gives and
    takes. Both limits hold. No move, done in order, costs a gang of the
    largest size, and every step leaves more headroom than the pool had.
  - Observation: which nodes are free, with and without the reclaim
    priority. Which Instances are units. Where a workload may move.
  - Policy: the Candidate of a planned move, different hint nodes for two
    moves into one domain, one score for the moves of one step, the limits,
    the largest size first whatever the configured order, and the gauges.
  - Engine: a planned move runs through the decision loop and the real
    dispatcher in both modes. It is reported as an advisory, and nothing is
    written to the InferenceService. A control marks the same move executable
    and sees it requested.
- **Replay.** Run the policy on a snapshot of a real cluster and compare the
  planned headroom with the packing bound.

## Graduation Criteria

- **Alpha:** the policy behind `enabled`, planning and reporting only. Gauges
  published.
- **Beta:** Open Question 1 answered and the moves requested through the
  arbiter, inside its budgets, cooldowns and maintenance windows.
- **Stable:** a pool kept near its packing bound for the largest configured
  size, with a measured number of moves per day.

## Drawbacks

- Until the moves are requested, the policy changes nothing in the cluster.
  An operator can act on the report by hand.
- The plan uses nodes as its measure. A pool where gang pods share nodes gets
  no plan for those Instances.
- The plan is not always the best one. On 5,000 random pools of up to 6
  domains and 8 units, 3,316 could gain a gang. The planner matched the best
  reachable headroom in 84% of them. For the largest size it fell short in 50
  pools, by one gang each.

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

1. **Steering the replacement.** A migration starts the replacement before it
   stops the original, and the scheduler picks the replacement's domain. A
   move helps only if the replacement lands where it costs no large gang.
   There are three options. Alfred can fence the domain being emptied, as
   OEP-0008.1 does with a cordon. The scheduler can honour a target domain
   carried by the migration request. Or Alfred can request a move only when
   the simulated placement lands in a domain that loses no gang.

   A preferred node affinity is not enough. Other score plugins can outweigh
   it, a gang's domain is chosen before any node is scored, and a pod that
   fits no node preempts with no regard for the preference. The author ran
   a model of one pool, which is not part of this proposal: this policy and
   Alfred's arbiter against a simulated scheduler, 49,500 runs. With a
   preferred target, 42% to 52% of the waiting 16-node gangs had a domain
   within ten minutes. With a required target domain, 64% had one, and no
   replacement landed where it cost a larger gang.
2. **Stability.** A plan is recomputed from each snapshot. Once moves are
   requested, a plan in flight must not be replaced by a different one.
3. **Large services.** The shared eligibility check holds a whole Component
   while any of its Instances is not ready. A large service that is rarely
   fully steady would rarely be planned.
4. **Whom to move for.** The plan gains room for every configured size. Once
   moves are requested, a freed domain is taken by whatever is scheduled
   next. A request should serve a gang that is waiting for room, of that
   gang's size, and stop when it has a domain.
5. **Quota.** A replacement needs admission quota while its source still
   holds its own. An Instance whose queue cannot admit a replacement must not
   be asked to move.
6. **Pace.** The decision loop wakes early for node changes only. A gang that
   waits for room should start a pass, and so should a finished move.
