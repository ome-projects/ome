# OEP-0015.3: Force an open canary to 100%: disruptive and blue-green modes

**Status:** implementable. Disruptive mode is implemented in `canary/force.go`.
A blue-green request is refused, because this version of OME runs only
disruptive mode. The events are `RolloutForceStarted`, `RolloutForceEnded` and
`RolloutForceRefused`, not the `CanaryForce*` names below, and the
`ome_canary_force_*` metrics are not in the code.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Terminology](#terminology)
  - [How a canary moves today](#how-a-canary-moves-today)
  - [User stories](#user-stories)
  - [What must be true](#what-must-be-true)
- [Design details](#design-details)
  - [The request](#the-request)
  - [Disruptive mode](#disruptive-mode)
  - [Blue-green mode](#blue-green-mode)
  - [The serving check](#the-serving-check)
  - [How a force ends](#how-a-force-ends)
  - [What the workload engine must add](#what-the-workload-engine-must-add)
  - [Placed services: one request on the hub](#placed-services-one-request-on-the-hub)
  - [Who may send the request](#who-may-send-the-request)
  - [Configuration](#configuration)
  - [Status, events and metrics](#status-events-and-metrics)
  - [Interaction with existing verbs](#interaction-with-existing-verbs)
  - [Failure modes and mitigations](#failure-modes-and-mitigations)
- [Test plan](#test-plan)
- [Graduation criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Anticipated objections](#anticipated-objections)
- [Open questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** one annotation, `ome.io/rollout-force-mode`, drives an open canary run to 100% on every cluster the
service runs on. Its value is one of two modes the operator picks:

- **Disruptive**: OME deletes every old Instance at once and creates every new one. The service is down until
  the new pods are Ready. It costs one boot and no extra capacity.
- **Blue-green**: OME creates a full new set beside the old one. Traffic moves to the new set through the
  canary's own steps. Each step opens only when enough new pods are Ready, no new pod has crashed, and the new
  pods answer real requests. Old Instances are released as traffic leaves them, once a configured share of
  traffic has moved. It costs one boot and up to twice the capacity.

Neither mode has timers, pause steps or promote waits. This OEP defines what the request does. Who may send it
is OEP-0031 (break-glass), which guards these keys behind an RBAC permission.

Scope: OMENative canary groups (`spec.rollout.groups[].canary`), on a single cluster and on placed services.

## Motivation

The failure mode, first: **an operator knows the new version is the fix, the canary is the only thing between
users and the fix, and the canary cannot go faster than one Instance batch at a time.**

For example, an engine Component has 20 Instances, each takes 80 minutes to boot, and its canary steps are
10, 30, 60 and 100%. Its update strategy is `RecreatePod` with `maxUnavailable: 10%`, a common setting for
accelerators that cannot spare room for extra pods. Each step's new Instances are replaced 2 at a time, and
each pair costs a full boot. Going from step 1 to 100% replaces 18 Instances in 9 batches: about 9 × 80
minutes, or 12 hours, before any wait between steps or analysis. A 1-hour ready timeout
stops every step on its clock, and each stop waits for a person to resume it.

Today's escape is the one-step force, `ome.io/rollout-promote-force=<hash>` (OEP-0015.1). It falls short:

1. **One force moves one step.** The next step starts a fresh capacity clock (`advanceStep` in
   `canary/promotion.go`). A 4-step canary needs 4 forces, each written after the previous step lands.
2. **It does not change the pace.** A force opens the gate, not the batch size. The 9 batches still run one
   after another.
3. **A forced step can overload one pod.** The serving rule moves a step's whole share to the new version once
   *one* new pod is Ready (`servedWeight` in `canary/traffic.go`).
4. **A force written on a hub does nothing.** The hub strips rollout verbs before it copies a service to its
   members, with no warning (`controlPlaneOnlyAnnotations` in `placement/constants.go`).

Worse: the dominant cost is boots in series. Only a change in how many Instances boot at once saves time, and
that change trades against either capacity or availability. This OEP offers both trades, explicitly.

### Goals

1. One request drives an open canary to 100% on every cluster the service runs on.
2. The new set boots **once**: every new Instance starts when the force is accepted.
3. The operator picks the trade: an outage with no extra capacity (disruptive), or extra capacity with no
   outage (blue-green).
4. In blue-green mode, traffic never reaches a new pod that is not Ready, no new pod carries more than its
   normal share, and the crash and serving checks gate every traffic step.
5. In blue-green mode, old Instances are released only after the configured share of traffic has moved to the
   new set and passed both checks.
6. Every force ends by itself: on completion, on any failure, or after a time limit.

### Non-Goals

1. **Deciding who may force.** OEP-0031 does that. This OEP names the keys it guards.
2. **Creating capacity.** Blue-green needs room for the new set. Pods that cannot be scheduled wait, as any pod
   does. The force adds no quota, slices or nodes.
3. **Skipping the crash check or the serving rule.** Both stay in force in both modes.
4. **Changing the one-step force.** It stays as it is, for ordinary pacing.
5. **Ordering clusters.** Members still roll in parallel. A one-cluster-first mode is a separate proposal.
6. **Rollback from the hub.** The hub drops `ome.io/rollout-rollback` today. Passing it through is a
   follow-up.

## Proposal

### Terminology

- **Instance**: one serving unit of a Component, a gang of pods that start and stop together (for example 1
  leader and 7 workers). Canary steps count Instances.
- **Old set / new set**: the Instances on the version being replaced (version 1) and on the version being
  rolled out (version 2).
- **Force**: one request, in this OEP, to drive one canary run to 100%. Distinct from the one-step force,
  which this OEP leaves unchanged.
- **Rollout run**: one pass of a rollout plan toward one set of target revisions. Its `RunID` is stable for the
  run's life. A new push closes the run and opens a new one with a new ID (`RolloutRun.RunID` in
  `rollout_run_types.go`). Binding a force to a `RunID` therefore makes a second push end the force.
- **Serving rule**: today's rule that traffic goes only to a revision with Ready pods
  (`servedWeight` in `canary/traffic.go`). Unchanged.
- **Crash check**: today's check that stops a canary when a new pod dies after it started serving
  (`crashedCanaryPod` in `canary/crash.go`). Unchanged.
- **Serving check**: a new check, defined below, that the new pods answer real requests successfully. It reads
  the metrics the canary's analysis already defines (OEP-0015.2).
- **Release**: OME drains an old Instance's traffic and deletes it.
- **Hub and member**: under multi-cluster placement (OEP-0018), the hub holds the service and copies it to
  member clusters, where the pods run.

### How a canary moves today

This is the fact the design rests on, so it comes first. **A canary replaces Instances in place.** A step with
capacity 30% moves 30% of the Instances from version 1 to version 2, and version 1 shrinks by the same count
(`canary/capacity.go`, a StatefulSet-style partition). The total stays at the desired count. OME keeps one old
Instance until the final step, so version 1 can serve until the end.

How an Instance is replaced is the Component's update strategy:

- `SurgeThenDrain` creates the new Instance first, waits for it to serve, then drains the old one. At most
  `maxSurge` extra Instances exist at once.
- `RecreatePod` deletes the old Instance first, then creates the new one. At most `maxUnavailable` Instances are
  down at once.

So the batch size, not the step list, sets the pace. Neither mode of this OEP can be had by opening gates on
today's path: disruptive needs every old Instance down at once, and blue-green needs a full new set beside the
old one. Both bypass the update strategy for the run. The existing `BlueGreen` group progression does not
provide the second either: its machine waits for *some* new pod per Component
(`blueGreenTransition` in `coordination/state.go`), and the per-Component strategy still decides how many exist
at once.

### User stories

**Disruptive.** Version 1 returns errors on every request after a bad configuration push. Version 2 fixes it.
The service has 20 engine Instances and no room for more. The oncall runs, against the hub:

```sh
kubectl --as=<break-glass identity> annotate isvc chat -n team-a \
  ome.io/rollout-force-mode=Disruptive \
  ome.io/rollout-force-reason="incident 42: version 1 fails every request"
```

On each member, OME deletes all 20 old Instances and creates 20 new ones. The service serves nothing for about
80 minutes, which costs little, since version 1 was failing anyway. Then the new pods come up, and the run
completes. Total: about 80 minutes instead of about 12 hours.

**Blue-green.** Version 2 fixes a slow memory leak that restarts version 1 pods every few hours. Version 1 is
degraded but serving. The cluster has room for a second full set. The oncall runs:

```sh
kubectl --as=<break-glass identity> annotate isvc chat -n team-a \
  ome.io/rollout-force-mode=BlueGreen \
  ome.io/rollout-force-reason="incident 43: version 2 fixes the leak"
```

On each member, OME creates the 18 missing version 2 Instances beside the 18 remaining version 1 Instances. As
new pods become Ready, traffic moves to 30%, 60% and 100%, each after its checks pass for 10 minutes. Once 50% of traffic is
on version 2 and has passed its checks, OME releases version 1 Instances down to what their remaining share
needs. When 100% passes its checks for 10 minutes, the last version 1 Instances go. Total: about 80 minutes of boot plus about
30 minutes of checks, with no outage.

If a new pod crashes at the 30% step, OME moves traffic back to version 1, which still has every Instance it
had, and ends the force.

### What must be true

1. A force applies to exactly one rollout run, and ends when that run ends.
2. In both modes, every new Instance the run needs is created when the force is accepted.
3. In disruptive mode, the operator's request is the explicit acceptance of an outage. OME says so in the
   admission warning and the start event.
4. In blue-green mode, no traffic step opens until the Ready new pods can carry its share, on every side of a
   prefill/decode unit.
5. In blue-green mode, no traffic step opens while a new pod has crashed, or while the serving check fails.
6. In blue-green mode, no old Instance is released before the configured share of traffic has passed both
   checks, and none beyond what the remaining old share needs.
7. When a check cannot be read, the force holds. It never treats "unknown" as "pass".
8. A force always ends: on completion, crash, serving failure, rollback, new push, pause, removal or time limit.

## Design details

### The request

| Key | Value | Rule |
|---|---|---|
| `ome.io/rollout-force-mode` | `Disruptive` or `BlueGreen` | Starts a force in that mode. Any other value is refused. |
| `ome.io/rollout-force-run` | The open run's `RunID`, from `status.rollout.activeRun.runID` | Required with the mode key on a member or single-cluster service. Not set on a hub (see [Placed services](#placed-services-one-request-on-the-hub)). A run key added or changed without a mode key is refused. One left behind when only the mode key is removed is allowed, so removing the mode alone stops a force. |
| `ome.io/rollout-force-reason` | Free text, for example an incident id and a sentence | Required with the mode key. Non-empty, at most 256 characters. |

On a single cluster the oncall writes all three:

```sh
kubectl annotate isvc chat -n team-a \
  ome.io/rollout-force-mode=Disruptive \
  ome.io/rollout-force-run=chat-7f3c2a91 \
  ome.io/rollout-force-reason="incident 42: version 1 fails every request"
```

**One mode key, so one mode at a time.** A service cannot carry both modes, so no rule is needed to refuse
both. Switching modes is one edit of the value, and admission checks it as a new request.

**A separate run key, so a request never outlives its run.** Every push opens a run with a new `RunID`. A force
acts only when its run key names the run open now. A request left on the object, because its removal failed or
an old manifest was applied again, therefore never forces the run that a later push opens. Changing the run key
is also checked as a new request.

**The two modes can still be granted separately.** OEP-0031 guards an operation on a key and one of its values,
so the operator grants `BlueGreen` to the oncall and `Disruptive` only to a smaller group. The run key is guarded
with the mode it goes with: pointing a left-over force at a new run needs the same permission as starting one.

The run must be open and contain a canary group that the run moves from an earlier version; a first rollout
has nothing to force. A canary already running counts, even when its stable revision was read from the replica
rather than recorded in the run. A force on a run that is stopped
(`Failed`) resumes it. A force on a run that is rolled back, or whose canary has finished, is refused.

The admission webhook warns on every disruptive request: `this deletes every version 1 Instance now; the
service serves nothing until version 2 pods are Ready`.

Removing the mode key or the run key stops the force (see [How a force ends](#how-a-force-ends)).

### Disruptive mode

When the canary executor finds an admitted disruptive force whose run key matches the open run, it records
`canary.forced` in status and, for every Component of the canary group:

1. **Deletes every old Instance at once** and creates every new Instance, ignoring the Component's
   `maxUnavailable`, `maxSurge` and the stable Instance the canary keeps until its final step, for this run. Prefill and decode Components go down together.
2. **Points traffic at version 2 only**, at 100%. There is nothing else to send it to.
3. **Has no timers or gates.** A slow boot just waits. The run completes when every new Instance is Ready.

The crash check and the serving check still run and still end the force with `Crash` or `ServingCheckFailed`.
**However, they can protect nothing**: no old Instance is left to take traffic back. They only stop OME from
calling the run complete, and they tell the operator to roll back. A rollback recreates version 1 with a full
boot.

The first new pod up receives all traffic the router sends. That is inherent to the mode, and it is
why the mode is meant for a service that is already failing.

### Blue-green mode

When the canary executor finds an admitted blue-green force whose run key matches the open run, it records
`canary.forced` in status and, for every Component of the canary group:

1. **Creates the full new set.** OME creates new Instances until version 2 has the Component's desired count.
   Instances already on version 2 from earlier steps count. Old Instances stay. In the example above, 2 of 20
   are already new, so OME adds 18 new Instances beside 18 old ones: 38 in total at the peak.
2. **Has no timers, pause steps or promote waits.**
3. **Opens each traffic step on three conditions**, read on every pass. The steps are the canary's own traffic
   steps from the plan its run recorded.
   - **Capacity.** The Ready new pods can carry the step's share at no more than their normal load, on every
     side of a prefill/decode unit. With 20 engines, the 30% step needs at least 6 Ready new engines. This keeps
     today's capacity rule and removes only its clock. A step can open while later new Instances still boot.
   - **No crash.** The crash check has found no crash of a new pod in this run.
   - **Serving.** The serving check passed at the current step for the pass window.
4. **Releases old Instances as traffic leaves them.** After a step at traffic share T passes its checks for the pass window, and
   only once T is at least `releaseOldFrom`, OME releases old Instances until the old set holds
   `ceil(desired × (100% − T) × (1 + oldHeadroom))`. When the 100% step passes, OME releases the rest.

Released capacity can let pending new pods schedule. That matters when the cluster has room for only part of a
second set: new pods that fit start first, traffic moves onto them, old Instances are released, and the freed
room starts more new pods. **The mode can move forward only if at least one step's worth of new pods fits**
before any release. If none fits, the force holds with `heldBy: Capacity` until its time limit.

**The tradeoff in `releaseOldFrom`.** Before the first release, a failure sends all traffic back to a full old
set: no user sees a loss. After a release, the old set is smaller, so a failure moves traffic back onto fewer
old Instances, and OME recreates the released ones with a full boot. Users then see reduced capacity for that
boot. With `releaseOldFrom: 100%`, the mode keeps every old Instance until the end, which is the safest
setting, at the cost of the full second set for the whole force.

### The serving check

**Why it exists.** A pod can be Ready and still fail every request, for example when a new prefill version
cannot pair with the decoders. Readiness alone would move traffic onto such a pod.

**What it reads.** The step's `analysis` metrics from the plan the run recorded, through the same Prometheus reader as
OEP-0015.2. A policy that already measures the new version's 5xx rate needs nothing new.

| Result | Meaning | Blue-green does | Disruptive does |
|---|---|---|---|
| Pass | Every metric meets its threshold on every sample in the pass window | The next step may open | Nothing more to open |
| Fail | A metric breaches its threshold `failureLimit` times, as in OEP-0015.2 | End the force; move traffic back to old Instances | End the force; report |
| Inconclusive | A query errors, returns no data, or too few requests arrived | Hold the step; keep old Instances; repeat a Warning event | Report |

The force never applies the analysis block's `onInconclusive` action. An unreadable metric during an incident
must hold the force, not roll it back.

**A step whose plan has no analysis block** opens on the capacity condition and the crash check alone, after
the pass window. That is the same reading a normal canary on that plan advances on today, so the force adds no
new check and no new refusal. Status records `servingCheck: NotConfigured`.

### How a force ends

| Cause | What OME does | `endReason` |
|---|---|---|
| Disruptive: every new Instance Ready. Blue-green: the 100% step passes. | The run completes | `Completed` |
| A new pod crashes | The canary stops as today's crash stop does. Traffic goes back to the old Instances, as on any canary crash. The one exception is the canary a disruptive force drove, when some member keeps no Instance on the old revision: every member stays on the new revision, Ready or not, and the event says so. A canary no force drove crashes exactly as it does without this OEP. | `Crash` |
| The serving check fails | Same as a crash, with reason `ServingCheckFailed` | `ServingCheckFailed` |
| `ome.io/rollout-rollback` | Today's rollback | `RolledBack` |
| A new push opens a new run | The new run starts normally; the force does not carry over | `RunClosed` |
| `ome.io/rollout-paused` | Today's pause | `Paused` |
| The mode key or the run key is removed | The run continues as a normal canary from its current Instance counts | `Removed` |
| The mode key or the run key is changed | Same as removal | `Changed` |
| `rollout.forceComplete.maxDuration` passes | Same as removal | `Expired` |

In every case OME removes the force keys, and the status record keeps the cause. The record survives a resume
and a retarget, so a request left on the object never starts a second force on the same run. Each canary group
forces a run at most once. The one exception is `Removed`: the operator took the request away, so a request that
appears later was written again on purpose, and it may start a new force on the same run. `Changed` is not an
exception, so correcting a mistyped key never replaces every Instance a second time. Ending a force never
removes a request that names another run, and a force on a unit a new plan no longer has as a canary group ends as
`RunClosed`. A force ends
before the replicas are written on the pass that ends it, so it never holds a replica at partition 0 and a
100% budget for one more pass. After `Removed`, `Changed` or `Expired` in
blue-green mode, surplus new Instances beyond the current step's share are released in the normal canary's
order, so the service returns to the desired count.

### What the workload engine must add

Today the canary drives one number per Component, the partition, and the update strategy does the rest. The
modes need two things the engine does not do:

1. **Disruptive**: replace every Instance at once regardless of `maxUnavailable`.
2. **Blue-green**: hold more Instances than the desired count, new and old together, and release old
   Instances only when the canary says so.

Options:

a) **A per-run strategy override.** For the forced run, the canary passes the engine an override: disruptive
   becomes `RecreatePod` with `maxUnavailable: 100%`; blue-green becomes `SurgeThenDrain` with `maxSurge: 100%`
   plus a new **old-Instance release count** the canary sets, so a surged replacement does not drain its old
   Instance until the canary releases it. Tradeoff: the release count is a new engine input that must be
   threaded through the surge and drain paths.

b) **A second InferenceReplica per Component** for the new revision, sized independently. Tradeoff: every
   reader that assumes one replica per Component (status, autoscaler, placement, traffic) changes.

c) **Raise the Component's `maxUnavailable` or `maxSurge` in spec for the run.** No engine change. Tradeoff:
   it writes to the user's spec, starts a new revision hash on some paths, and SurgeThenDrain still drains each
   old Instance as soon as its replacement serves, before any traffic step. Rejected.

I recommend (a). It keeps one replica per Component, and the release count is the only new input. **This needs
an implementation spike** to confirm the surge path can hold the drain; it is the main open risk of this OEP.

### Placed services: one request on the hub

On a hub, the request carries the mode key and the reason, and no run key, because each member has its own run.

1. The placement controller writes the force onto each member copy that has an open run. It copies the mode and
   the reason, and writes that member's run as the run key.
2. It records which run it wrote on each member, on the hub source, before it writes the members. The record
   makes the write happen once per member: a member whose run opens later gets no force.
3. It owns these keys on members. When the hub's force is removed, it deletes them from every member. This is
   explicit: the generic hub-to-member annotation merge never deletes a key (`mergeOwnedKeys` in
   `placement/controller.go`).
4. A member that refuses the write gets a Warning event on the hub source. If no member has an open run, the hub
   source gets a Warning event and nothing is written.
5. The hub's per-member status gains the force's state on each member: mode, step, or ended and why.

### Who may send the request

Until OEP-0031 is enabled, anyone with `patch` on the InferenceService may set the force keys, exactly as with
`ome.io/rollout-promote-force` today. That is the first, testable state. Production use is meant to run with
OEP-0031 on: the chart lists two guarded operations on `ome.io/rollout-force-mode`, one for the value
`BlueGreen` and one for `Disruptive`. Each guards `ome.io/rollout-force-run` with it and names
`ome.io/rollout-force-reason` as its reason key. Removing a force key needs only ordinary `patch`.

On placed services, the placement controller's identity on each member must hold the two operations, because
it writes the member copies.

### Configuration

All values live in the `inferenceservice-config` ConfigMap, under `rollout.forceComplete`, with defaults in
the chart and none in Go:

| Key | Meaning | Chart default |
|---|---|---|
| `maxDuration` | Longest a force may run before it ends with `Expired` | `6h` |
| `passWindow` | How long a blue-green step's serving check must pass before the next step opens | `10m` |
| `holdEventInterval` | How often a held force repeats its Warning event | `5m` |
| `blueGreen.releaseOldFrom` | Traffic share on the new set from which old Instances start being released | `50%` |
| `blueGreen.oldHeadroom` | Extra old capacity kept above the old set's remaining traffic share | `10%` |

**Absent the block, every force is refused** with a message naming the missing config. A cluster that does not
opt in sees no change.

**Hardcoded values, called out.** The three annotation keys are API contracts, like the existing
`ome.io/rollout-*` keys. Every behavioural value is config.

### Status, events and metrics

**Member status**, on the canary record of the unit (`status.components.<unit>.canary.forced`):

```yaml
forced:
  mode: BlueGreen                    # Disruptive | BlueGreen
  reason: "incident 43: ..."
  runID: chat-7f3c2a91
  startedAt: "2026-11-17T10:00:00Z"
  step: 2                            # the traffic step reached (blue-green)
  oldInstances: 7                    # old Instances still running
  heldBy: ""                         # Capacity | ServingInconclusive | "" while moving
  servingCheck: Passing              # Passing | Inconclusive | NotConfigured
  endedAt: null
  endReason: ""
```

**Hub status**: per member, the same `mode`, `step`, `heldBy` and `endReason`.

**Events**: `CanaryForceStarted` (with the mode, and the outage warning in disruptive mode),
`CanaryForceStepOpened`, `CanaryForceOldReleased` (with counts), `CanaryForceHeld` (repeated every
`holdEventInterval`) and `CanaryForceEnded` (with the cause, and the pod name on a crash).

**Metrics**: `ome_canary_force_active{mode}` and `ome_canary_force_ended_total{mode,cause}`.

### Interaction with existing verbs

| Verb, while a force runs | Effect |
|---|---|
| `rollout-promote`, `rollout-promote-force` | Ignored and removed with an event. The force already moves the run. |
| `rollout-resume` | Ignored and removed with an event. |
| `rollout-rollback` | Ends the force, then rolls back. |
| `rollout-paused` | Ends the force, then pauses. |
| `rollout-ready-timeout` | No effect while the force runs. |
| `reset-instances` (InferenceReplica) | Unchanged. |

### Failure modes and mitigations

1. **Blue-green with no room for a single step.** No new pod schedules, so no traffic moves and no old Instance
   is released. The force holds until `maxDuration`. Mitigation: `CanaryForceHeld` names `Capacity` and the
   pending pod count; the operator removes the force or chooses disruptive.
2. **A failure after old Instances were released.** Traffic returns to fewer old Instances than it needs while
   OME recreates the rest. Mitigation: `releaseOldFrom` and `oldHeadroom` bound the loss; `100%` removes it.
3. **Disruptive on a healthy service by mistake.** A full outage of one boot. Mitigation: the admission warning,
   the separate key so OEP-0031 can grant it narrowly, and the required reason.
4. **Prometheus is down.** Blue-green holds and keeps the old Instances. Mitigation: the held event names the
   unreadable metric.
5. **A quiet service never reaches the analysis minimum request counts.** Same as 4. Mitigation: `maxDuration`.
6. **The hub loses contact after it copies a force.** The member force runs on its own and ends by
   `maxDuration`.

## Test plan

1. **Unit tests** for both modes in each state of the canary state machine: stepping, capacity
   wait, `Failed`, crash stop, rolled back, paused and cutover.
2. **Invariant tests**:
   - blue-green never releases an old Instance before `releaseOldFrom` has passed both checks;
   - blue-green never holds fewer old Instances than the formula after a release;
   - no blue-green step opens while the Ready new pods cannot carry its share;
   - an inconclusive serving check never opens a step;
   - disruptive deletes every old Instance in one pass, on every Component of the group.
3. **Whole-run tests**: each mode completes with boots longer than every timer; a crash at a middle step;
   a failed serving check; unreadable metrics; a second push (`RunClosed`); rollback; pause; removal;
   `maxDuration`; blue-green with room for half a set.
4. **envtest webhook tests**: an unknown mode is refused; a run key added without a mode key, or a mode key
   without a run key on a member, is refused; removing only the mode key is admitted; a changed mode or run is checked as a new request; an empty or long reason
   is refused; a run key that names another run is refused; a missing `rollout.forceComplete` block refuses the force; the one-step force still
   works.
5. **Multi-cluster KIND spec**: the hub force reaches each member with that member's `RunID`; removing it clears
   every member; a member whose run opens later gets no force.

## Graduation criteria

- **Alpha**: both modes on a single cluster, behind `rollout.forceComplete`, and the engine spike resolved.
- **Beta**: the hub path, the KIND spec, OEP-0031 guarding the keys, and one exercise of each mode in a
  pre-production environment with an injected crash and a metrics outage.
- **Stable**: two releases with no change to the request contract.

## Drawbacks

1. A second escape path exists next to the one-step force. The answer: the one-step force for ordinary pacing;
   this force only during an incident.
2. Blue-green needs up to a full second set of capacity.
3. Disruptive causes an outage by design.
4. A plan without analysis metrics gives the serving check nothing to read, so blue-green decides by readiness
   alone, as the normal canary does.

## Alternatives

1. **Walk the steps in place with no timers.** No extra capacity and no outage. Tradeoff: it keeps the batch
   size, so the 20-Instance example still takes about 11.5 hours. Rejected as the incident tool.
2. **Raise `maxUnavailable` for the force, for example to 30%.** About 3 batches, a 30% capacity loss.
   Tradeoff: a middle point that both modes bound; it could become a third mode later if incidents ask for it.
3. **Reuse the `BlueGreen` group progression.** Tradeoff: it does not hold a full second set under
   `RecreatePod` and flips traffic in one step. Rejected.
4. **Jump traffic straight to 100% beside the old set.** Tradeoff: it skips the per-step checks, so a bad
   version reaches every user at once while version 1 sits idle. Rejected; disruptive is the honest version.

## Anticipated objections

**Q. Why offer disruptive at all? It causes an outage.**
A. When version 1 already fails every request, the outage exists. Disruptive then is the fastest path out and
needs no capacity. It is a separate key so it can be granted narrowly.

**Q. In disruptive mode, what do the crash and serving checks buy?**
A. Not protection; there is nothing to fall back to. They stop OME from marking a bad run complete and tell
the operator to roll back.

**Q. Why release old Instances before 100%? Blue-green usually keeps the old set to the end.**
A. Because the full second set may not fit. Releasing old Instances as traffic leaves them lets the rest of the
new set schedule. An operator who has the room sets `releaseOldFrom: 100%`.

**Q. Why one mode key with a value, instead of one key per mode?**
A. One key holds one value, so a service can never ask for both modes, and switching modes is one edit.
OEP-0031 guards a key and one of its values, so the two modes stay separate grants. The run sits in its own key
because a value that packed both would have to be parsed, and the permission check could not match the bare
mode.

**Q. Why bind to a `RunID` instead of a revision hash?**
A. The hub already reads each member's `ActiveRunID`, and a `RunID` ends the force on a second push without a
separate rule.

## Open questions

1. **The engine mechanism** (option (a) above) needs a spike before this OEP moves to implementable. Owner: the
   author.
2. **Per-force overrides of `releaseOldFrom`.** Config only for alpha; an annotation override if incidents need
   a per-service choice. TBD.

Settled:
1. Blue-green uses each canary's own traffic steps from the plan its run recorded.
2. A plan with no analysis metrics keeps today's checks: readiness and the crash check.
3. Chart defaults: `maxDuration: 6h`, `passWindow: 10m`, `holdEventInterval: 5m`.
4. Removing a force needs only ordinary `patch`.
