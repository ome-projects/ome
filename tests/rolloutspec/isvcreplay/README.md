# InferenceService pass: replay scenarios and golden traces

This directory is the behavior lock for the InferenceService controller's
OMENative pass: each scenario drives one pass per tick through the
controller's own stages and its golden records, byte for byte, what every
stage wrote. A diff means the pass behaves differently than it did when
the golden was captured.

The driver lives in
`pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay`;
this directory holds the scenarios, the goldens and the gates. The
instance machine has its own lane under `tests/rolloutspec/replay`; this
lane drives the four machines that pass decides in one tick: `run`,
`coordination`, `canary` and `revision`.

```
scenarios/<name>.yaml   one timeline; the file name is the scenario name
golden/<name>.trace     its recorded trace
```

## Running

```sh
go test ./tests/rolloutspec/isvcreplay/... -count=1 -timeout 120m
go test ./tests/rolloutspec/isvcreplay/... -run TestReplayMatchesGolden -update   # rewrite goldens
```

`ROLLOUT_LOCK_SCENARIO_SHARD=k/n` in the environment narrows the golden and
determinism gates to the k-th of n parts of the corpus, dealt out by position
in name order. The lock's CI jobs set it to spread one gate over several
jobs; a run without it replays every scenario.

Eight tests that replay many scenarios each read the same variable. Seven
keep a list of their own: `TestServiceHoldsItsCeilingAndMinimum`,
`TestServiceSettlesAtItsEnd`, `TestServiceRecordsTheEventsItsScenariosOwe`,
`TestPrefillDecodeBudgetEditWalks`, `TestPrefillDecodePairingMatrixGateProbe`,
`TestGenPDGroupEditsMidRollShape` and
`TestNodeFaultServiceWalksReadTheRatioAndStartUnderTheGate`. Each replays the
k-th of n parts of its list, dealt out by position in the list.
`TestPublishedHoldsClearWithinTheirLimit` keeps no list. It takes the
scenarios that have a hold limit, in name order, and deals them out by
position among those. For example, this replays one row in 200 of the first
list:

```sh
ROLLOUT_LOCK_SCENARIO_SHARD=1/200 go test ./tests/rolloutspec/isvcreplay \
  -run '^TestServiceHoldsItsCeilingAndMinimum$' -count=1 -timeout 30m
```

The invariant gate, the credits gate (`TestCoverageCreditsReachTheGoldens`),
the publication check and the checks for readings M, N, R and Y read each
scenario's ticks. They share one replay of each scenario, made
once per test binary with every reader on and held to the golden. Those replays run in parallel, one scenario per worker, so
the lane's wall time is set by the golden and determinism gates and the
longest scenario, not by the number of gates. The scenarios are parsed
once per test binary as well.

Both lanes run their gates under `make rollout-behavior-lock`.

| test | proves |
|---|---|
| `TestReplayMatchesGolden` | every scenario still produces its recorded trace |
| `TestRecreateUpdatesPublishDrain` | a replica that has observed its `RecreatePod` strategy publishes `Update/Drain` on the Instance it rebuilds. An extra row from an earlier gang surge can stay listed while its pods leave. |
| `TestNoOrphanGoldens` | every golden has its scenario |
| `TestReplayIsDeterministic` | ten replays of each scenario are byte-identical |
| `TestCellCitationsResolve` | every cited cell is a key of its machine's expanded grid; reports the count cited per machine |
| `TestServiceInvariantsOverTheCorpus` | on every tick of every scenario, no published traffic target with a share above zero names a revision with no serving pod (I2), no run opens unless a target differs from its stable revision, a replica pair is diverged or a row is off its update revision, and once a run closed Completed with its pinned Components Stable, no run opens toward the same revisions and no weighted traffic target moves until the service's spec changes (R, `replay.ClosedRunWatch`, which keeps the last such close across ticks); and on a push of both sides of a prefill/decode pair, the three ratio readings (`ratio_readings_test.go`): N, neither side's share of Instances on the new version leads the other's by more than the group's maintainRatio tolerance plus one step; P, each version holds at most its allowance past the fleet's prefill:decode line, the tolerance of the side ahead in its own Instances (one Instance with no tolerance), the new version on the Instances already moving to it and the old version on the Instances still serving it until the next batch lands; T, no version keeps a side serving with no serving Instance of the other side whose pairing protocol pairs with it beyond one batch; a finding is allowed only by the family files under `known-invariant-classes/`, each class for the scenarios named under it |
| `TestBatchOrderControls` | Exercises the batch-order reader with early starts and forbidden holds. The service corpus test runs that reader on eligible passes. For example, 6 prefills roll 3 at a time beside 2 decoders and 2 routers that each roll 1 at a time. Before prefill 4 starts, 3 prefills, 1 decoder and 1 participating router must finish their previous batch. |
| `TestNoWalkSendsTrafficToAVersionWithNoServingPod` | two consecutive samples refuse a positive share for the same component and version when only another version takes traffic |
| `TestTrafficPublicationsMatchTheirRecordedFindings` | every scripted publication matches the per-pass findings in `traffic-on-a-version-with-no-serving-pod.tsv` |
| `TestNoWalkMeasuresARollAgainstCountsTheSpecLeft` | on every tick of every scenario, the replica counts a ratio group records as its reference are the counts its members' specs ask for |
| `TestNoWalkChargesALostInstanceTwice` | on every tick of every scenario on which a loss takes an Instance, while the Instance is down the group's unavailability budget refuses its side one more Instance only when the Instances it charges fill the budget: the rows with an operation and the Instances the refusal names as not serving, each once and only where the pods bear the refusal out; each walk listed in `lost-instances-charged-twice-by-the-group-gate.tsv` keeps its listed finding |
| `TestNoWalkOpensAClosedRunAgain` | on every tick of every scenario, a rollout run that closed does not show as open again and its record stays as written, and once a run closed Completed with its Components at rest, no other run opens toward the same revisions and no share of their traffic moves until the operator asks something else of them; each walk listed in `runs-open-again-after-they-closed.tsv` keeps its listed findings |

The invariant gate reads each scenario's replay, made with the driver's
observer on (`replay.Options.Observer`), which hands it the service, the
replicas and the pods as the apiserver holds them after each pass and the
run layer's outcome, and holds the trace to the golden, so the observer
changes nothing the pass writes. Its record under `known-invariant-classes/`,
one file per family read together as one record, lists the finding
classes with one line each saying what the class means and the scenarios
the goldens show it in. A class seen in a scenario not listed under it
fails the gate, as does a listed scenario the class no longer shows, so
the record states what the corpus shows and allows nothing wider. The flag
`-update-known-classes` rewrites the scenario lists from a run, each
family's in its own file. A finding that one walk records of
its own, a fault the walk shows and its story names, is listed with that
walk (`recordedInvariantFindings`): the class stays refused on every other
walk, and the entry fails once the walk no longer shows the finding.

Some readings are rules that a poll of a live service's status and pods,
taken every 5 seconds, could check. Four gates make such readings on every
walk with no allow-list. Each
keeps a list file beside the tests for the walks whose recording breaks
the reading. A line names one finding, the kind of step behind it and the
reason the lane keeps the recording. The last field of a line reads
`undecided` when the finding shows what the engine does and no rule of the
lock says what it should do, and `none` on every other line. A listed walk
fails when its recording shows another finding, or stops showing its own.

Reading M samples the service's traffic table, pods and routing endpoints at
least five seconds apart. Two consecutive samples must find a positive share
for the same component and version with no pod taking traffic there to fail
the walk. Changing the percentage keeps the count going. A backed share, a
zero share or an unreadable sample breaks the count. A component with no
version taking traffic also breaks the count for that component.

A live leader or single pod backs its version through its Ready and serving
conditions, or through its UID in a matching routing Service's Ready endpoints.
A terminal pod's conditions can outlive its ability to serve. The endpoint
reader sees both the Services and EndpointSlices carrying the workload label.

For example, scaling from two engines to one leaves a 50% share on the
removed version at tick 5. Tick 6 moves that share to the serving version.
The publication test records tick 5. Reading M accepts the two samples.
Use `clock.advance: 5s` between observations in a scripted walk.
Between polls, a pass can earn credit when the pods and Ready endpoints
back its shares. After a sample finds an unsupported share, the walk must
show where traffic goes by the next poll. A walk that waits 60 seconds for
its next observation cannot show what the five-second poll would read.

`TestNoWalkMeasuresARollAgainstCountsTheSpecLeft` makes the
stale-reference kind of reading N. A ratio group records the replica
counts it measures a roll against, `observedRatio.original` in the
service's status. On every tick those are the counts the members' specs
ask for. The gate reads every group on every tick, with or without a
member held on gate Ratio. A group with a
member whose replica is absent, or asks for no Instance, is not read. At
2,690 walks the gate holds 14,653 groups on 529 walks and leaves 0
unread. No walk is listed.

`TestNoWalkChargesALostInstanceTwice` makes one half of reading Y, a loss
charged once. The replica controller does not run in this lane. The
walk's events say which pod goes and when its replacement is made, and no
side records a hold. So no gate of this lane can say that the engine
rebuilds a lost Instance: the Instance lane's gate of the same name holds
that. This gate holds the arithmetic of the group's own gate, which is
the production one here.

A loss is one of the stand-in's words. `pod.stableGone` and
`pod.canaryCrashed` always take their Instance. `member.capacityLost`
takes an Instance that served whole before, does not now, and whose row
names no attempt of the replica controller. A drain-first step staged
with its new pod on the same tick publishes Updating and takes nothing.
While a taken Instance is down, the gate asks
`coordination.CheckUnavailability` whether the group's budget refuses the
side one more Instance out of rotation. A refusal is sound when the
Instances charged, plus one, are over the budget. Charged are the rows
with an operation and the Instances the refusal names as not serving,
each once and only where the pods bear the refusal out: the Instance does
not serve whole. An Instance the refusal names as Ready again for less
than a window is charged on the gate's word, because the stand-in dates a
pod's conditions at the tick it renders the pod. One example in numbers: 12 prefill Instances under a
budget of 3, Instances 0 and 1 Failed with no serving pod, and the pod of
Instance 11 gone. The refusal names the three. That is 3 charged, and one
more is 4. A gate that counted Instance 11 twice would refuse the same
side under a budget of 4, where the three and one more fit, and this
gate fails. The answer is made from one tick's rows and pods, so the
gate waits no settle span and fails the first tick that shows a refusal
with room. It reads the replay itself, so a walk whose trace left its
golden still shows what the gate found.

At 2,912 walks a loss takes 270 Instances on 237 walks, 87 of them
through `member.capacityLost`. The gate reads 2,855 ticks. A taken
Instance is down on 1,761 of them, tick by tick, and the production gate
refuses its side 467 times. 461 refusals are sound and 6 have room, on 2
walks. On 451 of the sound refusals the rows with an operation alone
leave room: the budget is spent by Instances that do not serve, which
a count of operations alone does not see. The 2 walks are listed in
`lost-instances-charged-twice-by-the-group-gate.tsv` with one finding
each of one kind. Each fails the first batch of a surge with
`member.failed`. The failed replacement pods stand beside the serving
old pods of their Instances. The stand-in counts an Instance as serving
only when every pod of it serves, so its serving count leaves the two
out, and the gate charges three Instances where the pods show one. The
replica controller counts such an Instance as serving. Both lines read
`none`.

The pods of this lane are the walk's own: its events say which pod of
which version stands and serves. The pass is the real one, and it alone
writes the status. So the two gates hold the writer of the status to the
pods a walk shows it. No gate of this lane makes reading F, label truth.
The driver renders each pod from the template and the revision hash it
minted itself, so such a count would read the driver against itself. The
Instance lane makes readings F, G and H on pods the engine made.

The lane records credit for reading M when it checks a component's traffic.
For reading N it needs a group with a replica count to check.
The per-walk results for reading N are in `held-readings.tsv`.

Reading Y is declared for a walk on which a loss takes an Instance. At
2,912 walks that is 235 walks held, 2 named and not held, and 2,675 with
no loss. A line of this lane does not hold reading Y by itself: the
rebuild of a lost Instance shows on a walk of the Instance lane.

The controls beside `traffic_behind_pods_test.go` and `ratio_reference_test.go`
check the ticks on which each rule must fail. The lane's held readings record
which walks hold `N stale-reference`.

`TestNoWalkOpensAClosedRunAgain` makes reading R, a rollout run that
closed stays closed. A rollout run is the record OME keeps of one push
of a rollout group. The status shows it as `status.rollout.activeRun`
while the push is under way, and as `status.rollout.lastRun` once it
ended. The gate reads both on every tick of every walk. Its rules are
`rolloutspec.ClosedRunWatch` in `tests/rolloutspec/closed_runs.go`, and
the Instance lane's gate of the same name shares them.

A run closed on the tick the status shows no open run and a record the
gate has not seen. The gate knows a run across ticks by its `runID`, and
falls back on `openedAt` for a record with no id. The gate holds three things:

- A closed run does not show as open again under its id.
- The record of a closed run stays as written while the status keeps
  it: its outcome, its two times, its revisions and the source of each
  group's plan.
- Once a run closed Completed with every Component it rolled at rest, no
  other run opens toward the same revisions, and no share of a rolled
  Component's traffic moves. A Component is at rest when its rollout
  phase is Stable or empty.

The third stands until the operator asks something else of a rolled
Component. The gate reads that off the Component's replica: another
count, another revision to roll to, another partition of the operator's
own, or no replica at all. What a walk's events may do to a closed run:

- A new push names another revision. The reading ends, and the run that
  opens is the push's own.
- A take-back of the push names another revision as well, the one
  before. The reading ends.
- A scale changes the count. The reading ends.
- A pause and an unpause may not touch a closed run. The gate reads on
  through both, although the pause moves the replica's generation.
- A manager restart may not touch a closed run. It changes no spec, so
  the gate reads on.

A poll of a live service reads the service and the replicas in two calls,
so it can fail reading R only on the second sample in a row. A tick's view
is one picture of both, taken after one pass, so the gate refuses on one
tick. The ticks a walk has after the close stand for the settle span, the
time a poll keeps watching after the last step. One tick shows what the first pass after the
close does. It stands for a longer wait only when that pass changes
nothing, because the replay has no background: the next pass would read
the same objects. A reopen that waits for the clock shows only on a walk
whose timer moves the clock that far. At 2,918 walks, 1,452 of the
1,610 walks the gate reads have one tick after the close, 135 have
two and 23 have three or more.

The gate asks more than a five-second poll could in four places.

- Every pass. A poll can miss a run that opens and closes between
  two samples. On `twelve-eight-canary-step-inserted-at-the-final-step`
  the second run opens at tick 23 and closes at tick 24, one pass
  later, and the gate refuses tick 23.
- The record. The gate compares the record of a closed run: 2,333 records
  on 5,144 ticks.
- A pause. The gate reads on through it.
- A canary step. The service writes a step's partition into the
  replica, which moves the replica's generation. The gate does not end
  its reading there: it reads only a partition the operator wrote.

The invariant gate reads the third rule as well, through
`replay.ClosedRunWatch`. Its allow-list lets a listed class of finding
pass on any walk, it ends its reading when the service's generation
moves, and it does not read the record. This gate allows a finding only
on the walk whose line names it, word for word.

At 2,918 walks the gate reads 1,789 Completed closes on 1,828 ticks
of 1,610 walks. 44 readings end because the operator asks something
else. On 1,308 walks it reads no tick after any close. Of the 140 walks
that end before a tick can check their final close, 131 checked no
earlier close and 9 checked an earlier one. On the other walks with
no tick read, the gate starts no reading or the operator asks something
else on the next tick. 23 walks are listed in
`runs-open-again-after-they-closed.tsv` with 24 findings of three
kinds. On 14 walks the operator edits the step list of a canary under
a run. The run completes on the list it recorded, and a second run
opens on the edited list and completes with no pod moved. 10 of them
are prefill/decode walks. Their lines read `undecided`.
On 8 walks a pass reads a copy of the service from before the close
and closes the run again, so the close time moves. On one walk a pod of
the new version loses readiness after a run closed behind a partition,
and the split follows the Ready pods, which the third rule counts as
traffic that moved. The lines of these two kinds read `none`: the rollout lock
decided both pictures, and each line names the deciding cell.

The gate declares a walk as held where it read a tick against the last
Completed close and found nothing. Of the walks that end before such a
tick, 4 have a listed finding and keep their `named-not-held` line. The
others get `no-tick-read`, even if they checked an earlier close. One
more tick with nothing new asked gives the gate its reading. The table
covers all 2,918 walks.

| reading | walks held | named, not held | no tick read | nothing to read |
|---|---|---|---|---|
| `R closed-run-stays-closed` | 1,586 | 23 | 136 | 1,173 |

The lane's part is at the top of `closed_run_stays_closed_test.go`, with
a controls file beside it. The controls are a recorded walk with a
second run shown open on one tick, which the gate must refuse by that
tick's number, the same walk with the record's close time moved, a walk
that ends on the tick of its close, which gets the line that holds
nothing, a walk on which no run closes, which gets no line, and one tick
built by hand for what the gate reads off a view. Staged ticks for each rule are in
`tests/rolloutspec/closed_runs_test.go`. The test declares the
reading `R closed-run-stays-closed` in the lane's held readings, with the listed walks
named and not held.

A scenario is loaded through `tests/rolloutspec`, so an event, variant or
cell none of the four tables declares fails the load. The vocabulary is the
union of the four machines' events; a cell id carries its machine's prefix
(`run/Open/ctrl.staleRead[missesOpen]/before`). A scenario counts as
coverage for the cells it cites once the cell names it in
`coverage.replay`, which `rolloutspec-check` resolves to a file here and
which moves the machine's coverage floor.

These four tables have no trace floor. The instance lane's
`TestTraceFloorHolds` reads a row's state with the engine's own reader and
counts a row as proven only when a golden shows it; for these tables the
engine resolves only the canary executor's coarse states, so nothing can
read their rows off a trace the way it reads an Instance row. They stay on
the citation floor until such a reader exists.

## What one tick runs

`replica.scale: {component: decoder, to: 3}` writes the decoder
InferenceReplica's `/scale` subresource. The service keeps its bounds and
each other replica keeps its count. The write leaves pods and status as
the replica last published them. On its next publication the member plans
at the latest count it has read. Set `externalScaler: true` on an initial
component to declare autoscaler class `External`. The service projector
then preserves a positive external count on later passes. A replica whose
count the service owns takes its configured count again. A request for
zero reaches the replica, and the service projector applies its ordinary
minimum on the next pass. Use `spec.replicas` for an edit to service bounds.

The member reads the count at its next publication, which comes before
the pass of the same tick. To run the service's pass first, stage
`ir.stale: {component: decoder, lag: status}` on the tick of the write.
After a first `replica.scale` on a member, an edit of its service bounds
reaches the member at the publication after the pass that projects the
edit. By default, a member takes a bounds edit on the same tick until
it receives its first scale write. The lane does not run the scaling
coordinator, the part of the service controller that sizes the followers
of a proportional scaling policy. A follower keeps its count when a write
moves its anchor, and the service's `status.scalingPolicy` is not written.

To read a resize as the workload publishes it, set
`workloadResize: true` on the component in `initial.replicas`. For example,
a decoder with 4 Instances can still show all 4 pods and an open Delete
3 seconds after its count falls to 3.

```yaml
scenario: decoder-shrinks-by-one
cells: [run/NoRun/ctrl.resync/before]
initial:
  service:
    components:
      engine: {replicas: 12, image: example.com/runner:v1}
      decoder: {replicas: 4, image: example.com/runner:v1, externalScaler: true}
  replicas:
    decoder: {workloadResize: true}
timeline:
  - tick: 1
    events: [ctrl.resync]
  - tick: 2
    events:
      - replica.scale: {component: decoder, to: 3}
      - clock.advance: 3s
  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: decoder, index: 3, gone: true}
```

The first workload pass marks the departing Instance Deleting at step
`Delete/Drain`. A later pass takes its pods out of service. Once traffic leaves, the workload requests deletion. Scheduled pods remain visible during their grace period.
Stage their disappearance to close the Delete. A serving pod selected for removal waits
while a kept Instance rebuilds on a healthy revision. When the group uses a pairing protocol,
the workload checks that the new choice leaves a compatible prefill and decoder.

On growth, the workload creates the new rows and their pods before the
service reads them. A single-pod replacement admitted on that pass appears beside its running pod.
A paused workload waits until the parent resumes.
New pods request the revision allowed by the replica's projected template and
partition. They have no node or container report until the walk stages startup.
A group can reserve a new index for a replacement before creating its leader
and workers. That index reports an Update and stays empty until the next
workload pass creates the replacement pods.
The replica reports admission when its Instance has pods and all their scheduling gates have cleared.
To give the service the first read, add `ir.stale` with
`lag: status` on the write tick. To stop new starts on the failing revision,
stage `member.held[set]` with the recorded attempt count. The slots stay
empty until a publication can start them. Stage `member.held[released]` to
let that revision start again. Its optional `image` names a particular revision to release.
An active workload pass clears an older record once neither the rollout nor an
open operation uses that revision. A pause keeps those records until resume.
For a service bounds edit, the workload first reads the new count after the
service projects it onto the replica.

A tick applies its events, lets every replica publish, and then runs one
pass in the controller's order:

1. the pass copy of the service from the cache, and the canary base taken
   from it;
2. the run layer, with the referenced policies read from the cache, the
   replica revision pairs read live and the deployment mode of every
   declared Component;
3. the canary bind on an opened run, and the immediate flush when the run
   boundary moved (a pass whose canary record was stale ends here);
4. the replica projection through the production projector, carrying the
   step partition or the plan-gate hold;
5. when a Component has left the OMENative mode, the controller's own
   removal of what OMENative projected for it (`RemoveReplacedBackends`:
   the InferenceReplica, the per-revision Services, the OMENative status
   fields and the canary record), then the driver's untraced teardown of
   the member's pods, which stands in for the replica controller;
6. the canary dispatch per canary group, with pods and replicas read live;
7. the coordination pass, with pods and replicas read from the cache;
8. the aggregate of the replica status onto the service;
9. the final flush, then the removal of the verbs the pass applied.

The flush is the controller's own `FlushStatusThenConsume`; the stages
are the production packages. What the driver supplies is the apiserver,
the replica controller's publication, the clock and the trace.

## A pod stays Ready during deletion

With 2 Ready engine pods at rest, delete one with 30 seconds of grace. While its
runner stays Ready, the replica reports 2 Ready, 1 available and 1 serving.
The service keeps `EngineReady=True`. The pod's endpoint stops taking new
requests. It reports `ready: false` and `terminating: true`, and its
`serving` condition follows PodReady. Closing the serving gate can make
PodReady false while the runner stays Ready.

Set `initial.replicas.engine.nodeName` to the node the pod runs on. Stage
`member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}`.
Use `newRevision` for a target pod. The first delete raises the generation
and sets the deadline to the request time plus the grace period. The pod
keeps its UID, node, revision and runner status. Set
`initial.replicas.engine.terminationGracePeriodSeconds` to show the grace
period in the pod spec. Use that value in the event to request the pod's own grace.

A second delete with equal or longer grace leaves the pod as it is. A shorter
grace counts from the first request. If that deadline has passed, the pod
shows the current time and one second of grace. Advance the clock to observe
the pod again. Stage `gone: true` on the same index and revision when the
kubelet removes the pod or a force delete frees its name. A replacement gets its own UID.

If the kubelet stops during deletion, the deadline stays on the pod even
after it passes. The runner still reports Ready and the gate stays open.
The endpoint reports `ready: false`, `serving: false` and `terminating: true`.
A settled Instance with only this pod reports Restarting. The replica still
counts the Instance as Ready and excludes it from available and serving capacity.

Graceful deletion requires one listed, scheduled pod that has yet to finish
and a positive grace period that fits the walk's clock. The event refuses
`gone: true` with a grace period. It also refuses an index and revision that
match multiple pods unless the event selects one by runner and ordinal.

## The replica controller's stand-in

The walk stands in for the replica controller. It stages each Component's
two revisions, Instance rows and pods. Use `current` for the template the
service requests. An image can identify a revision when it is unique.
After an annotation edit, two revisions can share an image. Use the
ControllerRevision name to select either one.

A service push to a gang reaches its replica spec on the service pass.
On the following tick the replica can publish the new revision and start
the gang with those runner templates.

Before every pass each member publishes its status the way the replica
controller publishes it: the update revision,
the current revision the engine's own rule decides
(`status.CurrentRevisionFor` over the published rows, the revision their
live pods carry, the member's retry record and the pair published before:
promoted once every Instance is Ready on the update revision and no retry
record names it, cleared to empty while it names the update revision and
an Instance is still off it, as a push back onto the promoted revision
leaves it, and restored once no Instance is off it and no attempt a pass
still drives is open on any), the counters derived
from the rows and their pods (an Instance counts on the update revision by
`status.RowOnRevision`: running it and not held to another revision by an open
update attempt), the rows, the Ready condition and the
`CurrentRevisionWithdrawn` condition beside an empty current, and the
observed generation. The controller writes the promotion after the rows
that earn it, so a service pass can read the rows Ready beside the previous
current revision once: the stand-in lands a promotion the rows have earned
in the publication an event stands for (`member.converged`, `ir.converged`,
`replica.currentPromoted`, `ir.straggling`) and at the latest in the next
publication, before that publication's pair is decided (a push back read
after it rolls from the promoted revision; a push back read in the same
pass as the last Ready row empties the current revision); every other
answer of the rule, the cleared current revision first, is published at
once, and the pair written at a push is decided at once.
`TestPublishedCurrentRevisionFollowsTheEngine` holds every publication of
every scenario to that rule. The machines' events are the only way to move a
member: `spec.revision[new]` bumps the target, `member.surgePodCreated`,
`member.readyOnTarget`, `member.oldPodsGone` and `member.converged` walk a
roll (`member.readyOnTarget` and `member.oldPodsGone` take an optional
`index` to walk one Instance, which is how a roll that promotes its
Instances batch by batch is staged; `member.surgePodCreated` with a
`replacement` index builds the Instance's replacement as a row of its own
at that index, as a gang surge does, the source row naming it at the
Surge step and the replacement row standing at the GangSurgeTarget step
until `member.oldPodsGone` on the source promotes the replacement in its
place and removes the source row; with an `ordinal` it names the ordinal of
the pod it creates, 1 unless the scenario says otherwise), `member.surgeFailed` ends an
Instance's surge without its replacement serving (the row reads Ready
with its target kept, the shape the replica publishes while the old pod
serves, and the extra pod stays, never Ready, until a later
`member.surgePodCreated` on the Instance takes its slot; a gang surge, one
built with a `replacement` index, is given up whole instead, as the engine
gives it up: the replacement's row and pod leave, and the source reads
Ready on the revision it runs with no target and no operation; `member.failed`
and `member.surgeFailed` take a `reason`, the one the row's last failure
records: `Unschedulable` is the cluster's doing and counts nothing on the
member's retry record, so the next pass starts the attempt again and the
batch step reads the Instance as still to start, while any other reason,
or none, is a failure the schedule counted, after which the record reads
Backoff until it is Held, released or the push moves on; `member.surgePodCreated`
takes a `waiting` token, `Unschedulable`, that the open attempt's
operation carries until a pod of the attempt is Ready or the attempt
ends, and that a gang surge keeps on the replacement's row), `member.held[set]`
publishes a Held retry record for the member's target with the `attempts`
it counts (the stand-in runs no retry schedule, so the scenario names the
moment the schedule is spent) and `member.held[released]` removes it as
the operator's release would, `ir.converged`
settles a replica in one step and `ir.straggling` stands every Instance but
the named number of its lowest ones on the target (the engine's rule keeps
the current revision on the previous revision while they trail, so a
partitioned roll rests with `current` behind `update`; `replica.currentWithdrawn`
and `replica.currentPromoted` name the moment the rule's answer is written
and move nothing the rule does not), `ir.stale` publishes the
next status behind the replica's generation (or, with `lag: status`,
publishes nothing beyond a promotion the stored rows earned, so the last
written status stands as it does while the replica controller has not run
since the spec moved), `capacity.reached`
stands the Instances above the projected partition on the canary
revision. `member.capacityLost` can take a revision's pods out of readiness,
remove them with `gone: true`, or give one indexed pod a deletion deadline
with `gracePeriodSeconds`. Their rows keep their revision. An `image` can
select the version a rollback is moving away from even when the target and
current revisions agree. `pod.stableGone` stages readiness loss or removal
for one Instance's pod on the current revision, the stable side of a canary
split. `ir.missing` deletes a member's
InferenceReplica object alone (the member publishes nothing and syncs no
pod until the projector has created the object again, which the next pass
does with an empty status, so the member reads as a zero observation for
that pass and then publishes the rows it had), `replica.reprojected`
deletes a member's replica as an operator's delete does: its pods leave,
the garbage collector keeps every ControllerRevision the service still
owns and drops the rest, and the pass projects the replica again. The
member publishes nothing until the replica is back. It then comes up with
one Creating row per replica, whose attempt names the roll target and
which has run no revision, and `ir.converged` settles it there. The roll
target is the revision the replica's `spec.pacing.rollbackToRevision`
names while that revision is retained for the replica (it controls it, or
its service owns it), else the spec target, as the replica controller
rolls. And so on. An event the engines
produce inside the pass (`canary.parked`, `coord.staged`, `seq.nextTurn`,
`flush.staleOverwrite`, the `write.*` and `read.*` events of the revision
machine) cannot be staged; the loader refuses it with the reason, and a
scenario cites the cell instead.

Set `initial.replicas.decoder.headlessEndpoints: true` with the decoder node name.
The scheduled pods receive addresses, and the replica reads availability from
their headless Service endpoints.

For a single-pod decoder, stage `member.surgePodCreated: {component: decoder, index: 0}`
while its old pod serves. The decoder row then has 2 pods, 1 serving.
The replica counts 1 Ready, 1 available and 1 serving Instance while the replacement
starts. If both pods serve, they still count as 1 Instance. If both lose readiness,
the count falls to 0. During a gang rebuild, OME checks the leader and workers
of each revision together. A settled gang uses the planned pod count. After an
index leaves the plan, OME checks all pods still present at that index.

With `member.surgePodCreated`, set `containerWaiting: ContainerCreating` to stage
a new container before it starts. If its first start fails, it has zero restarts.

A single-pod replacement can pass its probe before the kubelet reports PodReady.
For example, one prefill and one decode Instance each keep their old pod
while one replacement starts. The new decoder passes its probe at 15 seconds.
Stage the two kubelet reports on the same component, Instance index and pod ordinal.
Set the member's `nodeName` under `initial.replicas` so its kubelet can report.

```yaml
  - tick: 7
    events:
      - clock.advance: 5s
      - pod.containersReady: {component: decoder, index: 0, ordinal: 1}
  - tick: 8
    events:
      - clock.advance: 5s
      - pod.ready: {component: decoder, index: 0, ordinal: 1}
```

The first report makes the runner and ContainersReady true. On the next pass,
the replica reads that probe and opens the pod's serving gate. The second report
makes the pod Ready. To observe the open gate while PodReady is still false,
leave a pass between reports. Only PodReady starts the endpoint listing delay
and allows promotion. On the second report, use `member.readyOnTarget` with
`listedAfter: 2s` to delay the routed endpoint by 2 seconds. On its own,
`member.readyOnTarget` stages the probe, gate and PodReady together.

To observe a single-pod rebuild before scheduling, declare the component's
`nodeName` and stage `member.recreateStarted`. Once the old pod leaves,
`member.surgePodCreated` with `unassigned: true` reads the replacement
from the replica controller. It has no node or container status. On a later
tick, `pod.scheduled` takes its component, index, ordinal and
`containerWaiting` reason. The kubelet can then report `pod.containersReady`.

When a kubelet stops reporting, set `kubeletStopped: true` on
`member.capacityLost`. The node controller clears only PodReady. If one of
four serving pods loses PodReady, four runners still report Ready and three
pods can receive traffic. The pod keeps its UID, container status and OME's
serving gate. A resync preserves those reports. Select the revision and
optionally an Instance index. To stop one kubelet in a gang, also name the
runner and its ordinal. The event requires a listed pod and can also start
its graceful deletion. A later event with `gone: true` removes it.

During a template annotation roll, the replica chooses the next Instance. It can patch
a pod's annotations or request its deletion while the kubelet is offline.
The last container report stays on that pod. Stage `member.readyOnTarget`
when the kubelet reports Ready again. Its optional `image` selects the
running revision if the roll target has moved. Use the ControllerRevision
name when both templates use the same image. The next batch can update
the pod, or create a replacement after a force delete.

Set `readReset: true` on a tick to record whether the InferenceService
carries `ome.io/reset-instances` after the pass. An annotation with an empty
value counts as present, including on an idle service.

`pod.image: {component: engine, index: 3, ordinal: 1, image: example.com/runner:broken}`
writes the runner image of one live pod. The ordinal defaults to 0. Set
`initial.service.containerName` to the runner's name, for example `ome-container`.
The template and kubelet status must name the same container. The pod keeps its UID and revision.
The runner reports the image of its last attempt. A failed start with
`reason: StartError` reports the image it tried. During backoff, another
image write changes the pod spec while the status keeps the attempted image.
For a crash on the target revision, stage `pod.canaryRestarted[primary]`
with `waiting: CrashLoopBackOff`, then stage it without `waiting` when
the runner restarts.

To restore the image, write the original value with the original pod's `uid`.
The first pod under a name has UID `<pod name>-uid`. The second has
`<pod name>-uid-2`, and later creations follow that count. The driver
refuses a write with a stale UID. It also refuses a pod being deleted or
in phase Failed or Succeeded.
The Instance lane can address individual leaders and workers in a gang.

`pod.canaryRestarted` takes a component and Instance index. The pod stays
Running on its node and keeps its UID. On a failed start, use
`waiting: CrashLoopBackOff` and `reason: StartError`. Its last exit then
carries code 128, Unix zero as its start, and the time of the failure.
A restart records code 1 unless the walk states `exitCode`. The fixture
shell traps TERM during its 15-second startup wait and exits 0. Use
`reason: Completed, exitCode: 0` to report that exit to the canary.
`pod.canaryCrashed` also accepts the termination's `reason` and `exitCode`.
OME recognizes repeated deaths from their times and the runner's restart count.
`exitMessage` carries the runtime's diagnostic. A pod
waiting to restart has both Ready conditions false.

To stage a runner that serves before crashing, set
`initial.service.containerName: ome-container`, the name OME watches.
After the first exit, `pod.canaryRestarted` with `ready: false` starts
the next run. Advance the clock through startup, mark the pod Ready with
`member.readyOnTarget`, then advance through the time it serves.
`pod.canaryCrashed` records the second exit and the wait. It requires a
run that started after the Instance served, with time between its start
and exit. Resuming after a wait preserves the previous exit and increments
the restart count. To report a Ready runner with `pod.canaryRestarted`,
the runner must be running and the pod's serving gate must be open.

On a single-pod Instance, these three events select the target pod by default.
Add `ordinal` to the Instance index to observe a particular live pod after another push.
A missing pod is refused. On `spec.revision[new]`, `annotations` and
`env` replace the pod-template annotations and runner environment. An
empty map or list clears the respective field. Reusing an image with a
different template gives the fix its own revision. An explicit null for
the image takes the service's image override away, so the Component
renders the runtime again:

```yaml
- spec.revision[new]: {component: engine, image: null, annotations: {perm.test/rev: v3}}
```

The service must name a runtime. The new revision carries the runtime's
image with the given annotations, and a later runtime edit moves the
Component, which proves the override is gone. The null takes the image
alone; when the edit also removes the whole runner, add `env: []`
to take the environment with it.

With `workers: 3` on an engine or decoder in `initial.service.components`,
each Instance has one leader and three workers. A push to the Component
moves the leader's runner. To change only its environment, supply `env` and
omit `image`. Each runner keeps its own service settings and inherits the
rest from the runtime. A replacement built on an earlier revision takes
that revision's worker image. Both pods of a new gang take the revision's
hash and pod-template annotations. Each pod in an explicit
`initial.replicas.<component>.pods` list names its runner and ordinal.
To delete the third worker of engine Instance 1 on the old revision, write

```yaml
- member.capacityLost[oldRevision]: {component: engine, index: 1, runner: worker, ordinal: 2, gone: true}
```

The ordinal defaults to zero for each runner. Omit `gone` to keep the same
pod listed and mark it unready. Peers keep their UIDs and readiness.
The routed Service selects leaders. Each member with a pod address appears
once in its revision's headless Service. Walks with individual starts also
publish the component's headless Service, which the replica reads to count
available Instances.

Naming a runner on a start tells the lane to report that component's pod
arrivals individually after a projected resize. The service first writes the
new count to the replica. The next workload read admits the new gangs,
unless the revision's retry record holds them. Every pod the API accepted
remains visible as Pending until its kubelet reports. A named start can
report an outstanding request after the hold begins. A deleted pod needs a
new request before the same name can start again.

When 4 engine gangs grow to 6, report each new pod's container probe with
`containersOnly: true`. After all members pass their probes, the next replica pass can open their
serving gates. A tick that defers that pass keeps the gates as they were. Each kubelet can then report its own pod Ready. On a
surviving pod, `member.capacityLost` with `containersOnly: true` preserves
the serving gate while the container probes are down.

```yaml
- tick: 5
  events: [{member.surgePodCreated: {component: engine, index: 4, runner: leader}}]
- tick: 6
  events: [{member.readyOnTarget: {component: engine, index: 4, runner: leader, containersOnly: true}}]
- tick: 7
  events:
    - member.surgePodCreated: {component: engine, index: 4, runner: worker}
    - member.readyOnTarget: {component: engine, index: 4, runner: worker, containersOnly: true}
- tick: 8
  events: [{member.readyOnTarget: {component: engine, index: 4, runner: leader}}]
- tick: 9
  events: [{member.readyOnTarget: {component: engine, index: 4, runner: worker}}]
```

OME requests the leader first, then the workers in ordinal order. A worker
can start while earlier pods are Pending. The replica counts one serving
Instance once both pods serve. A surviving pod can recover readiness under
the same UID. A Create stays open for the replica's configured Ready
window after the last new member becomes Ready.
For a surge at a separate index, name `replacement` on the first create and
use that replacement's index for subsequent events. A grouped Ready report
can represent all probes, gate writes and kubelet reports between service reads.
When the service targets a different image, name the pod's running version
with `image` on its readiness report.

Set `gracePeriodSeconds: 30` in place of `gone: true` to see the worker
during deletion. It keeps its UID, Ready condition and deletion deadline.
Its headless endpoint reports `ready: true`, `serving: true` and
`terminating: true` while the pod is Ready. A deleting leader also has a
routed endpoint with `ready: false`. With two Ready engine gangs, the replica
reports 2 Ready, 1 available and 1 serving. The affected row reports 4 pods,
3 available and 3 serving, and its phase is `Restarting`. Stage `gone: true`
for the same worker when its containers stop.

Under `restartPolicy: None`, a gang on the target version can regain a missing
pod with `member.surgePodCreated`. Stage `member.readyOnTarget` once it passes
readiness. On a settled version, `pod.stableBack` can stage that repair in one
tick. **A walk cannot restore a missing pod to an old-version gang while its
Component rolls out a new version.**

Under `RecreateInstanceOnPodRestart`, the default for gangs, OME rebuilds the
whole gang after a loss outside an update. Remove its remaining pods with
`member.capacityLost`, the index and `gone: true`, then stage the rebuild.
While a rollout builds a new gang, it can fill missing pods under either policy.
This repair keeps the row's current build count. The replay omits the Restart
operation and failure record for a same-revision repair.

The walk assigns each gang pod its own node name unless the Component's
`initial.replicas` entry names one node for all its pods. Each pod starts
scheduled. A walk cannot stage individual node assignments or a wait for a node.
Endpoint entries omit hostnames. A pod image write and a runner restart
select the gang leader by default, regardless of the order of the pods.
The service lane cannot select a particular worker for a runner restart.
A gang with pods reports `Admitted: true`. A single-pod Instance reports
`Admitted: false` even when its pod is running. A walk that needs the
single-pod admission decision must read it in the Instance lane.

The replica controller also writes per-revision Services: before it
renders a pod it creates the routing and headless Service of every serving
peer's roll target, since the pod names them by revision. The stand-in does
that write only where a scenario stages `replica.peerServicesCreated`, an
event of the harness like `clock.advance` and declared by no machine: the
named member's pass (`component`), or every member's in Component order,
creates each peer's two Services for the revision the peer's next
publication names as its roll target (the retained rollback target, else
the spec target), leaves a Service already there as found, and reports
`peers=[member:peer@hash ...] created=N kept=M`; the creates are traced as
`service create ... stage=replica` so a pass that removes them shows beside
them.

The replica controller also builds a broken pod again, and the stand-in
runs no repair. `pod.stableBack` is an event of the harness, declared by no
machine, that stages the end of that repair. It takes a `component` and an
`index`. A single-pod Instance must rest on the Component's current revision
with its pod unready, deleting or gone. The event stands
the Instance Ready again on one serving pod under the name the pod had, and
the row's Ready time is the moment of the event. The pod is a new pod with no
restart recorded. If the old pod is still listed, the event removes it first,
as its kubelet would have by then, even when the deleting pod is still Ready.
The row's count of rebuilds and its
`lastFailure` stay as they were. On a cluster the repair raises the first and
writes the second, so a walk that needs either cannot stage it with this
event. Example: eight engines serve version 1, the first canary step runs
Instance 7 on version 2, and `pod.stableGone: {component: engine, index: 0}`
breaks the pod of Instance 0.
The pass warns `CanaryStableSideShort`, because 6 of the 7 Instances the step
keeps on version 1 serve. `pod.stableBack: {component: engine, index: 0}`
puts the pod back, and the tick's pass reads 7 of 7 again and drops the mark
`stableSideShortSince` from the canary record. The event stages a repair and
no part of a roll. The driver refuses it on an Instance that runs another
revision, on one an attempt holds, and on one whose pod already serves. A
scenario cites the rows of the state the tick's pass finds.

A write of the service's status from outside the controller is staged the
same way. `record.setBack` is an event of the harness and declared by no
machine: it puts the named member's `latestRolledoutRevision` back on its
`previousRolledoutRevision` through the status subresource, as a status
restored from a backup or patched by hand reads. No generation moves, so the
tick's pass finds the record as written, and the trace reports
`latest=<was>→<now>`. A member with no earlier revision on record has nothing
to go back to, and the event is refused.

`spec.templateAnnotations` stages one operator write to the pod templates
of the named Components. For example, a service with 6 prefill pods and 4
decode pods can change both templates in one generation:

```yaml
- spec.templateAnnotations:
    annotations:
      engine: {release: two}
      decoder: {release: two}
```

Each key sets a string value. A null value removes the key. A null Component
map clears that template's annotations. Other keys, images and the service's
own annotations keep their values. Each named Component must run in OMENative
mode. The event requires valid pod annotations and a change to at least one revision.

A service with 12 prefill and 8 decode pods can push version 2 on both sides
and give only the prefill runner a failing readiness probe in the same write.

```yaml
- spec.templateAnnotations:
    annotations: {engine: {release: v2}, decoder: {release: v2}}
    readinessProbes:
      engine: {exec: {command: ["false"]}, periodSeconds: 2, failureThreshold: 2}
```

Each probe belongs to the single runner or the gang leader. An omitted
component keeps its probe. `readinessProbes: {engine: null}` removes the
prefill override. Set `initial.service.runtime.readinessProbe` to the check each
runner inherits from the runtime when the service supplies no override. Supply `groups` beside the annotations when the same
service write replaces the rollout groups. Use `groups: []` to clear them.
If the operator edits the group after the rollout holds, stage
`spec.planEdit` at that tick. The walk supplies pod readiness observations
after the replica receives the template. For a single pod with a different
probe, `InPlaceIfPossible` rebuilds the pod and `InPlaceOnly` cannot settle
the new version on the existing pod.

`spec.revisionWithAnnotations` stages one push that carries a runner and
template annotations together, the way the operator writes it: the runner
of one Component and the annotation patch of one or more Components land
in a single write, so the generation moves once. For example, a service
with 2 engines and 2 decoders under one rolling group can push a broken
engine image and mark v2 on both templates at once:

```yaml
- spec.revisionWithAnnotations:
    component: engine
    image: registry.example.com/broken:v2
    annotations:
      engine: {perm.test/rev: v2}
      decoder: {perm.test/rev: v2}
```

`component` names the runner's owner, `image` and `env` the runner it
carries, and `annotations` patches each named template the way
`spec.templateAnnotations` does. An explicit null for the image takes
the override away, so the Component renders the runtime again. The push
must change a runner or a revision annotation. Each named Component
rolls what the write changed for it: every named Component names its
revision after the projection carries the write to its replica.

The service pass projects the annotations. A later member publication names
the new revision while the old pods still serve. Stage `ir.straggling` once
for each batch, with a smaller `trailing` each time, and `ir.converged` for
the last batch. A Component of 4 Instances that rolls one at a time
takes `trailing` 3, then 2, then 1, then `ir.converged`. For a single-pod
Instance, an in-place strategy patches the annotation and revision label
together. The pod keeps its UID and container history. Other strategies give
each replacement a new UID. To stage a replacement one Instance at a time, use
`member.capacityLost[oldRevision]` with `gone: true` and
`member.surgePodCreated` in one tick, then `member.readyOnTarget` and
`member.oldPodsGone`.

A pod outside a batch keeps an image written with `pod.image`. When its
own batch patches it in place, the pod keeps its UID and requests the
revision's image. If its runner started the other image, the completed
batch shows a restart on the template image.

For a gang, both in-place strategies rebuild the entire Instance. OME drains
the old pods, deletes them, then creates the leader and workers under the same names.
With two gangs of one leader and three workers, `trailing: 1` leaves gang 0
on the old template and gives gang 1 four new UIDs. `ir.converged` rebuilds
gang 0. A gang with a deleting worker keeps its old revision while the
worker holds its name. For `SurgeThenDrain`, stage `member.surgePodCreated`
with a free `replacement` index. Ready the new gang, then stage
`member.oldPodsGone` on its source.

During the annotation roll, a pod deleted with grace keeps its UID,
revision and readiness until the walk removes it. A single-pod Instance's Ready surge peer
keeps the Instance available and serving. If only the deleting pod remains,
the batch waits for a replacement.

On a cluster an in-place roll takes each pod out of rotation before it
patches the pod, and puts it back afterwards. Stage that with
`member.capacityLost` on the pod one tick before its batch lands. The pod
reads not Ready in that tick, and its Ready time moves when the batch lands.
Without that tick the pod reads Ready throughout and keeps the Ready time it
had before the roll. The row of a pod that is out reads Restarting here. On a
cluster it reads Updating at the InPlace step, which the stand-in does not
publish.

After the first batch two revisions share one image, so an `image` argument
must name the ControllerRevision. The trace's first `publish` line shows the
name of the first revision. From then on the variant `oldRevision` and the
word `current` name the new revision.

The event refuses an edit that changes no revision, for example a key the
revision hash leaves out. A cluster accepts such a write and rolls nothing,
and the lane has no event for it. These batch events preserve a pod's UID
for a metadata edit when the runner and probes match. A batch declares its
pods Ready immediately, so it cannot describe the restart or time the new
Ready transition of an image edit. It gives the pod a new UID for that edit.

### An image edit on the original pod

For 3 single-pod engines, set `minReadySeconds: 30` on the engine Component.
Set its update strategy to `InPlaceIfPossible` with zero surge and one
unavailable Instance. Give the original pods a node and set
`headlessEndpoints: true` under `initial.replicas.engine`.
Advance the clock until the original pods have served for 30 seconds.

For an engine that inherits its image from a runtime, use
`spec.revisionWithAnnotations` to change the runner image and version annotation
in one service write. A walk can also edit the image with `spec.revision[new]`
or change the runtime itself. The replica reports the new version on its first
pass after the service writes that version to the replica. Then stage
`member.inPlaceImageRoll: {component: engine}` once. Each tick now runs
the replica controller for that Component until it promotes the revision.
When the strategy requires a drain, the replica closes its serving gate.
While the kubelet still reports the pod Ready, its endpoint can take traffic
and the replica waits. Once the endpoint drains, the replica writes the image
and revision label on the same pod. The kubelet still reports the old image.

For example, these three reports belong on separate ticks after the patch
on engine 0 at ordinal 0.

```yaml
- pod.imageRestarted: {component: engine, index: 0, ordinal: 0}
- pod.containersReady: {component: engine, index: 0, ordinal: 0}
- pod.ready: {component: engine, index: 0, ordinal: 0}
```

The restart records a new start, increments the restart count and clears
readiness. Its optional `uid` checks the pod's identity. Its optional
`image` supplies the name the runtime reports, which otherwise comes from
the patched pod spec. Wait for the replica to open the serving gate before
the last report. Its Ready transition starts the 30-second window.

An operator's edit of a Component's lifecycle is staged by two more events
of the harness, declared by no machine. `spec.strategy` takes a `component`
and a `strategy` and rewrites the type of that Component's
`lifecycle.updateStrategy`: SurgeThenDrain, RecreatePod, InPlaceIfPossible
or InPlaceOnly. `spec.restartPolicy` takes a `component` and a `policy` and
rewrites its `lifecycle.restartPolicy`: None or
RecreateInstanceOnPodRestart. Each writes its one field, as a merge patch
does, so the budgets and the partition the Component
declares stay beside a new type. Example: the engine rolls under
SurgeThenDrain with `maxSurge: 1` and `maxUnavailable: 1`, and
`spec.strategy: {component: engine, strategy: RecreatePod}` lands in the
middle of the roll. The service's generation moves by one and no revision
is minted. The tick's pass projects the new type onto the engine's replica,
and the trace reports `strategy=SurgeThenDrain→RecreatePod` on that write.
Every other replica takes the new parent generation and nothing else. The
stand-in reads the strategy projected on the replica. A walk chooses when
each Instance moves. An edit must change the value the Component declares.

With `RecreatePod`, `member.recreateStarted: {component: engine, index: 0}`
opens the update and closes the old pod's serving gate. Its containers can stay
Ready after PodReady becomes false. With 2 Ready pods
in the headless Service, the replica reports 2 Ready, 2 available and 1 serving
on the opening pass. Set `kubeletDelay` on `member.recreateStarted` for
the time before the kubelet folds the gate into PodReady. Set `endpointDelay`
for the time the routed Service keeps its old entry after PodReady falls.
A replica pass can still see the preceding PodReady value while the kubelet
updates it.

Instance 0 keeps its running revision, names its target and raises the pod set number from 1 to 2.
The row reports `incarnation: 2`.
Its operation reads `Update/Drain`. To stage a slow deletion, give the pod a node
and use `member.capacityLost[oldRevision]` with its index and `gracePeriodSeconds`.
The old pod keeps its name, UID and set number. Its runner can stay Ready
while the replica reports zero available and zero serving pods for that row.
Stage `gone: true` to remove it. The row keeps its drain with zero pods.
Then `member.surgePodCreated` builds the replacement at ordinal 0. The new
pod has a new UID and carries set number 2. For a gang, every old pod must
leave before the leader and workers take their names with the new set number.
The driver refuses a second row, another ordinal or a replacement beside
the old pod. Use `member.readyOnTarget` when the replacement serves and
`member.oldPodsGone` when the replica promotes it and clears the operation.

The batch-order and two-sides ratio readings follow a rebuild across ticks.
For example, decoder 0 starts rebuilding on tick 5 and loses its old pod.
The same attempt creates its replacement on tick 6. The readers keep checking
the rollout. If the pod disappears before the order, loses only readiness,
or never gets a replacement on that attempt, the readers set the walk aside
from the fault tick. A loss and create staged together on one tick still
represent a paired move.

The partner reading allows the missing side its longest declared pod startup
delay or the minimum start time, whichever is greater, plus scheduling time.
With the default settings, a 40-second decoder delay gives the new version
70 seconds. A first Ready at 65 seconds meets that deadline, and a first
Ready at 75 seconds misses it. A Ready partner whose routed Service has
processed the change gets one sample for listing. The second overdue
sample fails. The old version gets the slower side's window for both
readings. Its ratio fails once it reaches that window. The new ratio
counts started Instances and fails on two consecutive samples over its limit.

The minimum start time defaults to 15 seconds and the scheduling allowance
defaults to 30 seconds. `OME_TEST_STARTUP_DELAY_S` sets the first and
`OME_TEST_TIMEOUT_MULT` multiplies the second.

On a walk of single-pod Instances, stage one delete with `gracePeriodSeconds`.
On a later tick, remove that pod with the same component, index and revision.
On another tick, create its replacement at that index. The readers check that
the deleted pod's UID disappears and that a fresh UID appears. For example,
prefill 0 receives a delete on tick 3, disappears on tick 4 and returns on tick 7.

Reading N counts the running revision in each published Instance row. Reading O
counts a repair with an open update or a matching retry. It checks ordinary starts when an old replacement
serves. P and T count the Instance on the version it last served until a pod
appears on the other version. The readers set aside ambiguous or incomplete
sequences, gang losses, a second fault, and a change of target during the repair.

Set `initial.config.instanceReadyTimeout` to the operator's lifecycle setting.
A positive `instanceReadyTimeout` on `initial.service.components.<component>`
takes precedence. For example, with `30m`, a single-pod surge opened by
`member.surgePodCreated` at 15 seconds has a deadline at 1,815 seconds.
A second surge opened at 20 seconds has its own deadline at 1,820 seconds.
A pause or an external wait stops the update's clock. Its next full window
begins when the replica sees that the wait has ended.
Recreates use the same settings. Omitting both leaves the deadline empty.
An invalid operator setting still allows a component to use its own window.
An open surge keeps its deadline if its pod disappears and the replica still
wants the same revision. If the target changed, removing the old replacement
frees its slot. The next update needs permission to start.
Set `initial.replicas.<component>.rows[].surgeStartedAt` to an offset such as
`-25s` for an attempt already running when the walk starts. That row can
carry its deadline before the replacement pod exists.

A walk can also stage deletion and creation together. When the replica
declares `RecreatePod`, creating the replacement opens the same Drain
operation. A capacity loss alone still describes a pod that disappeared.
An annotation edit under `RecreatePod` follows the same order even when the
image stays the same. The event covers single-pod Instances under this strategy.
OME can also rebuild when an `InPlaceIfPossible` update cannot patch its pod.
The service replay does not stage that fallback with `member.recreateStarted`.

`member.failed` and `member.surgeFailed` take `unrecorded: true` for a
failure the member's retry record does not count. The engine counts a gang
surge once, when it gives the surge up. Before that, while the failed
replacement gang is torn down, both rows of the pair read Failed and no
record is written: stage `member.failed` with `unrecorded: true` on the
source row and on the replacement row, and `member.surgeFailed` on the
source once the replacement is gone. The engine never counts a failed surge
whose source started a newer attempt before the replacement was gone, as a
strategy switch read before the surge is given up makes it do: stage that
give-up as `member.surgeFailed` with `unrecorded: true`. The newer attempt
may be a recreate that the scenario has already staged on the source, its
old pod gone and its new pod created. The give-up then removes the
replacement row and its pod, the source stays on that recreate, and the
driver refuses a give-up without the word. The driver also refuses the word
outside those two rows. `TestAnUncountedFailureFollowsTheEnginesRecording`
holds each scenario that uses the word to the Instance walk it names in
`uncountedFailureWalks`: the rows read Failed on the tick the engine writes
them, and the replacement row leaves on the tick the engine removes it.

With 8 engines and room for 2 extra pods, both replacements can fail while
all 8 old pods serve. Set `initial.config.updateRetry` to the retry policy
and `podFailureGrace` to the time OME waits for a container to start. Stage the
pod's kubelet observation with `containerWaiting: ImagePullBackOff`. Once
the grace expires, `member.surgeFailed` records the failed replacement.
Give its sibling `recordedAttempt: 1` if it was already updating when
the first replacement failed. The number must name the current attempt on
that revision. Both failures keep the first retry date. An Instance
whose old pod serves stays Ready, including when `member.failed`
reports its sibling failure.

On the due pass, `member.surgeRetryStarted: {component: engine}` reads which
updates the replica opened and which failed pods it requested to delete.
The walk can observe those pods during their configured termination grace.
After Kubernetes removes them, a later pass can create pods with fresh UIDs.

Set `initial.config.instanceReadyTimeout` to the readiness timeout the
operator configured to publish operation clocks. For example, with
`instanceReadyTimeout: 30m`, 6 engines and 2 decoders can clear their
pairing protocol while runners take 15 seconds to start. Stage the first
admitted replacements with `member.surgePodCreated`, their assigned
`nodeName` under `initial.replicas`, and `containerWaiting: ContainerCreating`.
Use `containersOnly: true` to report a ready runner before the pod serves. After
`clock.advance: 5s`, the open updates keep their IDs, start times and
deadlines. A walk can read them directly from the replica.

Use `member.rolloutConsult: {component: engine}` to read the hold the
replica publishes for the whole component. The replica takes a pass over
the staged pods, endpoints and sibling status. With four Instances
per side, the replacement engine serves 20 seconds after admission. Its
replica first reports Pairing five seconds later. The decoder serves 60
seconds after admission. The engine sees it on the next five-second pass,
40 seconds after the first denial. The service copies the published hold.
The indexed `[start]` and `[drain]` forms also check the named candidate.
The published hold always belongs to the component. Use
`member.surgeSourceDraining` to observe the replica admitting a particular
source's drain under its current budget and pairing rules.

Stage `member.rolloutConsult[placement]: {component: engine, index: 2}`
while the pods of gang 2 wait for a node. The walk keeps the scheduling
refusal the replica writes on that Instance, including after the gang starts.

Use `spec.pairingProtocol: {protocol: pair-v2}` to change the service's
protocol while both runner images stay the same. Use `protocol: null` to
remove it. A change between two nonempty tokens needs one rollout group
containing both engine and decoder. A service with an encoder can clear
the token. An optional `annotations: {engine: {stage: next}}` changes
the named component's template in the same service write. The projector
copies the token to the pairing replicas. Their next publication records
the new revisions. Pods keep their original templates until a walk stages
the rollout. Returning to a previous template reuses its revision.

After each scripted pass, the walk reads the routing Service named by every published
traffic target. For example, when 3 prefill and 3 decode Instances adopt
`pair-v1`, the first new decoder can take traffic alongside the old ones.
Its Service must carry `ome.io/pairing-protocol: pair-v1`. The old target's
Service must still omit the label if that target has no protocol. The walk
checks the selectors of the routing and headless Services in its store.
A protocol key in a selector fails the pass.
A stale status can name a Service that OME has already deleted. The walk
allows this only if an earlier pass saw that target and its Service agree
on the protocol and the revision has no pods. OME keeps an existing Service
for the replica's rollout target. A peer replica can recreate a rollback
target's Services before its first pod starts. Otherwise the service
controller recreates them when it observes a pod of that revision.

The service's `revisionProtocols` names protocols for historical images
in the initial rows and pods. An image push inherits the live protocol.
An explicit `protocol` on `spec.revision[new]` changes it with the image.
When several versions run the same image, an event selecting a particular
version can use its ControllerRevision name in the `image` argument.
Every pod carries its revision's protocol as the cohort label,
and a row whose surge is in flight publishes the attempt at step Surge
until its old pod leaves, so the pairing gates read the stand-in the way
they read the replica controller. `member.oldPodsGone` takes an `index`
to promote one Instance at a time, and so does `member.capacityLost`, so
one Instance's pod of a revision can be lost while the rest of its side
serves. With an `image`, `member.oldPodsGone` ends the Instance on that
revision and not on the target: the engine keeps a serving replacement that
the target moved past when the drain gate refuses its removal, and the
surge then ends on the replacement's revision. The stand-in does not run
the drain-time pairing gate: a scenario stages what that gate would admit,
and the gate probe records what it answers.

The walks of a protocol change that the partner probe lists are also read for
the partners their pods have
(`prefill_decode_protocol_change_partner_count_probe_test.go`). On every
tick the probe counts, off the pods alone, the pods in rotation that have a
pod of the other side in rotation on the same protocol. It holds each side
to its minimum of Instances with such a pod: its count less the stricter of
its own `maxUnavailable` and the group's budget. The minimum is read three
ways that must agree: the walk's row, the rule rebuilt from the specs the
gates read, and the number a pairing gate names whenever it holds a step
for it. The probe asks the drain gate about a tick's old pods one after the
other, each released pod taken out of rotation before the next question, as
the engine asks. The record is held to `golden/<scenario>.partners`. A row
names a shortfall its walk records, in one sentence, and the probe fails
when the walk stops showing it. Every such row is a canary walk that
lands a step in one call, so the shortfall is the walk's own and no serving
fault. One control stages a break on a walk that
keeps its minimums, and the count must refuse it. The probe declares the
reading it holds on the walks whose row names no shortfall, with that
control, so `held-readings.tsv` names it as their holder.

The reference prefill/decode shapes have their own probe,
`prefill_decode_reference_shape_probe_test.go`: 15 prefill beside 15 decode,
20:10, 24:8, 30:10, 12:4, 16:8 and 12:8, both sides RecreatePod at
maxUnavailable 10 percent or SurgeThenDrain at maxSurge 10 percent, in one
rollingUpdate group with maintainRatio at tolerance 20 (and 5 on 15:15),
some behind four routers, through a plain push, a resize of one side, of
both sides and of the ratio itself at idle and while rotating, a pod lost
on either side while rotating, and the even shape resized to 30:10 while
rotating. Each replica copy the probe hands the gate carries its side's
strategy and percent budget, and the gate is asked with zero up to the
side's own step of starts already taken. The record is held to
`golden/<scenario>.gates`, and the walk to four readings: every start the
scenario stages was admitted on the previous tick's picture (a start on an
Instance that serves nothing is the workload's to make without a consult),
both sides end on the new version with the run closed and nothing held,
the batch step holds a start while the group reads ScalingDown between
batches, and the Instances each version runs between batches stay within
the group's tolerance of the fleet's ratio unless the shape names its
drift (the steps round off the sides' ratio at 12:4, 12:8, 18:12 and 18:6,
and a scale-up's Instances are created on the new version).

A RolloutPolicy the timeline removed with `plan.unresolved` or
`policy.unresolved` comes back with `policy.resolved`, which takes the
policy's `name` and creates it again with the body it had, as an operator
restoring a deleted policy would; the pass after it reads the reference as
resolving again.

The projection catches up one pass behind a template edit, as it does in
the controller: the run layer runs before the projector, so the pass that
first sees a new generation finds the replica's parent-generation stamp
behind it and waits, and the next pass opens the run.

A Component leaving the OMENative mode is staged as `spec.modeSwitch`,
with the Component and the groups that take the place of every group
that named it, in one write, as admission requires. From that tick the
pass resolves the Component to RawDeployment: no replica is projected or
published for it, the run layer reads it as departed, the cleanup stage
removes what OMENative projected, and the `revisions` line shows the
fields the cleanup cleared. The variant says what the run layer finds:
`lastMember` when every recorded member has left, `otherMembersRemain`
when the run still has members in the mode.

### Admission within a replica pass

With 6 prefill and 2 decode pods, the group can allow 2 extra prefills
while the replica has room for 3. Both prefills can start in one pass.
The second request sees the first source row. The group counts that
start once. A group limited to 1 holds the second request.
`TestPairingMatrixReadsEachStartedRow` checks the starts against the
production gate and reads the pods the scenario staged.

With 12 prefills and room for 3 extra pods, the surge budget admits
3 fresh starts when no earlier surge is open. A fourth needs a fourth
slot. Other group rules can hold a start before it reaches the budget.
For recovery, the group reads every open source row, including the
ones written earlier in the same pass.

`TestSurgeStartsMatchTheLiveSurgeBudget` checks staged starts in event
order, including linked gang replacements. For walks with a configured
probe, it asks the production gate about the source Instance's revision.
For other walks with recorded surge questions, it checks the group budget
and any matching refusal from the previous tick.

### A start-gate record for a walk of one Component

`TestOneComponentStartGateProbe` records, for a walk of a service with
one Component, what the production update gate answers each Instance
the pass could start. The probe runs the replica controller once on a private copy
after each service pass. It records each new update in the order the
controller writes it. A component hold appears on its own line. A
`recreate-start` begins a drain, and a `surge-start` permits an extra pod.
An `in-place-start` patches the existing pod. When a script creates the
replacement after a drain, every old pod of that Instance must first leave.

A walk opts in with one row of `oneComponentStartGateWalks`. The row names
the component and supplies its strategy and budget when the walk omits
them. With 2 engines and a limit of 1 unavailable engine, the first
pass can admit one rebuild. The second engine waits until the first can
serve again.

## A push rolled back

The `*-rolled-back-*` scenarios push version 2 on a settled service and set
version 1 back at one moment of the roll: before any Instance moved, at
the first version 2 pod, as the first old pod leaves, at the last Instance
with its attempt open, and after ten minutes on a first pod that never
turns Ready. The shapes are 4 engines alone and 4 prefill beside 4 decode
behind 2 routers, under one `rollingUpdate: {}` group (`rolling`, both
sides pushed) or none (`ungrouped`, the engine pushed alone), under
SurgeThenDrain at maxSurge 1 and 2, RecreatePod and InPlaceIfPossible at
maxUnavailable 1. A drain-first step is staged as
`member.capacityLost[oldRevision]: {index, gone: true}` beside
`member.surgePodCreated` on one tick, so the walk peaks at the count and
dips one below it; the way back of an Instance on version 2 under a
drain-first strategy names the pod to delete with `image`, since the
member's target and current revision both read version 1 by then. The pod a
surge creates holds ordinal 1 unless the event names an `ordinal`; the way
back of an Instance whose promoted pod holds ordinal 1 names 0, so the two
pods keep different names.

What the goldens show: at a push back before any Instance moved the group
reads Idle at once. At a push back with a version 2 pod standing, an
attempt open toward version 2 or an Instance promoted on it, the replica
empties its current revision in the write that records version 1 as its
update revision again, so the pair reads a roll in flight toward version 1:
the group reads Surging, Shifting or ScalingDown by the rows and pods the
way back leaves, and Idle once every Instance is back and the current
revision is restored, one pass after the last Instance returns. The run
that targeted version 2 closes on the pass after the projection; with no
Instance off version 1 the close says nothing diverges and no fresh run
opens; otherwise a fresh run opens toward version 1 with the stable carried
and closes Completed once every Instance is back. The way back is paced by
the group's budget through the update gate, one Instance at a time. A
group with an empty `rollingUpdate` block runs on a default budget of 25
percent, so a member with maxSurge 2 under it surges one Instance at a
time out and back. A service with no group opens no run and writes no
group; its revisions record follows the Ready pods. `TestRollbackGateProbe`
(`rollback_probe_test.go`) records the reference-shape probe's picture per tick
in `golden/<scenario>.gates` and holds every scenario to its ceiling and
serving minimum, the admitted starts under a group, the group Idle exactly
on the ticks after the push back where every member's pair is back on the
starting revision, no run without a group, and the end state: every
Instance Ready and serving on the starting revision with no operation, no
pod of another revision, no run open, and under a group the last run closed
as the scenario promises.

## The runtime the service names

`initial.service.runtime` is the ClusterServingRuntime the service names
(`spec.runtime`): `image` is what every piece of it renders, `env` is the
environment every piece renders at the start, `args` is the ordered argument list, `name` is
optional (`runtime-a` when absent, a fixture identity like the service
name), and `autoSync` is `spec.runtime.autoSync`. A Component that
declares no `image` renders its piece's image and follows the runtime's
image edits; a Component with its own `image` keeps it. OME merges the runtime and
service environments by variable name. A service override affects only
the variables it declares. The order of variables in the rendered runner
contributes to its revision. A service that
names no runtime needs an image on every Component.

Set `initial.service.runtime.schedulerName` to check the scheduler on every
pass. For example, a service with 12 prefill pods and 8 decode pods can use
`runtime: {image: registry.example.com/runtime:v1, schedulerName: example-scheduler}`.
Every pod must request `example-scheduler` from creation until deletion
begins, including a replacement that has yet to become Ready. A mismatch
stops the walk and reports the tick, the pod and both scheduler names.
Omit the field to leave scheduler selection to the cluster. A real scheduler
must still show how the pods bind to nodes.

In the controller a runtime edit reaches a service through the runtime
watch, not through its spec: nothing on the service changes and its
generation stays, the pass renders the live runtime again, and the new
template reaches the replica through the projection. Four events of the
revision table stage what the controller then does. `runtime.synced` and
`runtime.editRefused` stand in the table beside `runtime.drifted`.

- `replica.targetBumped[runtime]` edits the live runtime when `autoSync`
  is unset or true. Supply `image`, `env` or `args`, alone or together.
  Use `components` to name the runtime runners in one write. For example,
  `{components: [engine, decoder], image: example.com/runner:v2}` edits
  the images for 15 prefill and 15 decode pods while the router keeps its image.
  The selected roles can include a runner the service does not use.
  To describe which runners the runtime has, set `initial.service.runtime.components`,
  for example to `[engine, decoder, router]`. Omitting that list includes every role.
  The edit accepts `component` for one role. Omitting both selectors edits
  every runner on the runtime. Each omitted runner field keeps its value.
  An empty list clears the corresponding environment or arguments.
  For example, `{args: ["--rev=v2"]}` changes the command line for both
  roles of a service with three prefill and three decode pods. Each role
  keeps its own image. The apply line lists the roles whose templates
  moved. The service projects the new templates on that pass. The
  replicas publish their new revisions on the following pass, and the
  service can open the rollout. Its generation stays the same.
- `runtime.drifted` takes an image and the same optional runner selection. It edits the live runtime of a
  service that renders a recorded revision of it (`autoSync: false`). No
  template moves. The apply line prints the recorded revision's name and
  the live hash, both through the engine's own hasher over a runtime spec
  that carries the piece images, so the trace shows the hash the edit
  moved. While the two differ the driver runs no pass and writes `pass
  skipped reason=RuntimeDrifted recorded=... live=...` in its place: the
  controller's helper for the recorded runtime revision writes
  `RuntimeDrifted` and ends the pass before the run layer, the projection,
  the canary dispatch and the coordination pass, so a roll in flight
  finishes on the pods while the routed Services, the traffic and the run
  stand still. That is the
  behaviour the revision table's `runtime.drifted` rows decide. The members
  publish as before: the replica controllers keep running.
  A `spec.revision[new]` staged while the drift stands moves the service's
  generation and nothing else: the apply line says `projection=after-sync`,
  the member keeps publishing its old target, and it records the pushed
  image as its update revision on the first publication after the pass
  that follows the sync has projected it, as it records a runtime edit
  (`spec-push-under-a-runtime-drift-waits-for-the-sync`). The pause
  annotation reads the same way: `spec.pause` and `spec.unpause` under a
  drift change the service alone, and the replica keeps the pause the last
  projection wrote until the sync (`runtime-drift-holds-the-unpause`).
- `runtime.synced[annotation]: {value?}` is the operator accepting the
  drift with a new `ome.io/runtime-sync` value (the next number when the
  event names none): the recorded revision advances to the live spec, the
  annotation is written on the service, and the pass runs again with the
  live template at the service's unchanged generation.
  `runtime.synced[autoSync]` sets `spec.runtime.autoSync` true instead: a
  write of the service, so its generation moves and the projection writes
  the new parent generation; the service follows the live runtime from
  then on. Either way the Components that render the runtime get the live
  template and the run opens on the pass after the projection.
- `runtime.editRefused: {image, reason, component?}` is an edit the
  admission webhook refused, with the reason the webhook answered. The live
  runtime keeps its spec and its hash, nothing is rendered again and the
  pass changes nothing; the trace carries the attempt and the live hash.

A runtime edit that changes no template, a label touch, reaches the
service as a pass with nothing changed: stage `ctrl.resync`. The
controller's helper for the recorded runtime revision does not run here:
the `RuntimeDrifted` condition and the recorded ControllerRevision objects
are the controller's, outside the stages the lane drives, and the skipped
pass is the lane's stand-in for the helper's early return.

## The lagging cache

`ctrl.staleRead`, `pass.staleRecord` and `read.staleCopy` stage a pass
whose cached copy of the service is the one the previous pass found: it
misses what that pass flushed. Only the service lags; its replicas, pods,
Services and policies are read current, because that is what the four
tables' stale-read events describe (a copy of the service that predates a
flush). A stale pass still writes live, and the flush's live read is
current, so the preserve rules decide what survives. The variant is a
claim about what the stale copy misses, checked against the live object
before the pass runs; a claim the cluster does not bear out fails the run.
`ctrl.staleRead[missesRepin]` lags the status alone and shows the live
annotations: the verb's removal is a metadata write of its own, which the
cache delivers apart from the status flush.
`read.staleCopy[coordinationOwnedEmpty]` claims a copy from before the
Component's first record write: the live object carries a rolled-out
revision record and the copy carries none.

## The manager restart

`ctrl.crash` is the manager process restarting between two passes, and
`ctrl.crash: {leaseWait: 60s}` the same restart with the time it costs:
the new manager holds the leader Lease only once the stopped one's lease
has run out. The service, its replicas, the policies, the revisions and the
pods are durable, and no stage of the pass keeps anything between passes
that outranks them: the run layer reads the recorded run back from
`status.rollout`, the canary executor its records, the coordination pass
its group phases, and the replica controller's stand-in publishes from
the scenario's own rows. So the driver changes no object; it moves the
clock by `leaseWait`, and the pass of that tick is the new manager's
first. Every deadline the engines keep in status (a canary pause, a drain
window, a capacity wait, a Sequential wait) runs through the wait, as it does in a
cluster. The value is the operator's leader-election lease duration,
which the scenario names; without it the clock does not move. Events
staged before `ctrl.crash` in the same tick happen before the old manager
stops; a verb written in that tick is what the new manager's first pass
finds and consumes (`manager-restart-blue-green-plan-reread-pending`). What a
restart does not touch here: the lagging cache (`ctrl.staleRead` stages
that on its own), and the metric samples a scenario staged, which stand
for the provider's answers, not for the sampler's memory. The
`manager-restart-*` scenarios restart the manager in every state of the
run machine and at each moment of a blue-green roll, a canary (staging,
a timed pause, a manual pause, the final step's drain window) and a
prefill/decode roll, whose two gate records show the gate answering the
same way before and after the restart. The run machine declares
`ctrl.crash` with one row per state. The canary and coordination machines
declare no `ctrl.crash` event, so a scenario that restarts in their states
cites the cell of the moment it drives, and the restart shows in the
golden alone.
Two more restart a canary whose clock is on the record: a step whose
capacity never comes up, with the restart nine and a half minutes into a
ten-minute ready timeout
(`manager-restart-canary-capacity-wait-outlives-the-ready-timeout`: the
Lease wait counts, and the new manager's first pass stops the canary
Failed), and a final step forced while short, with the restart inside the
drain window (`manager-restart-canary-final-step-forced-while-short`: the
window's start is on the record and 100 percent stays on version 2). What
the restart loses in the controller and the lane cannot show: the
sampler's cache of metric answers (a step waits for a fresh answer after
a restart, one query later), and the work queue's timers (every tick is a
pass).

## Trace format

```
tick=3 note the replica pair is fresh and diverged, so the run opens
tick=3 apply ctrl.resync now=t+0s
tick=3 publish component=engine current=svc-a-engine-f332566b update=svc-a-engine-46e64ada observedGeneration=2 replicas=2 ready=2 serving=2 updated=0 updatedReady=0 rows=[0:Ready@f332566b 1:Ready@f332566b]
tick=3 pass cache=live generation=2
tick=3 event Normal RolloutRunOpened run svc-a-e2931de6a354 opened (rp1:8aa97d86f011)
tick=3 run outcome=opened stateChanged=true requeueAfter=10s policies=disabled
tick=3 run active id=svc-a-e2931de6a354 openedAt=t+0s pinnedAt=t+0s targets=[engine=46e64ada/stable=f332566b] digests=[Inline:rp1:cca45ec1fb0f]
tick=3 run conditions RolloutPlanReady=True(Pinned) RolloutPlanDrift=False(InSync)
tick=3 flush which=boundary result=written statusWrites=1 run=desired groups=0:unchanged
tick=3 coordination group=0 before={phase=Surging composite=Surging current=nil previous=nil transition=t+0s anchor=nil} after={phase=Surging ...}
tick=3 revisions component=engine ready=f332566b latest=f332566b previous=nil phase=nil
tick=3 flush which=final result=short-circuit
tick=3 pass result=after:10s
```

Line kinds, in the order a pass emits them: `note`, `apply` (a staged
event with the clock reading), `publish` (a member's status as the
replica controller would publish it), `pass` (which cache the pass read;
`pass skipped reason=RuntimeDrifted ...` when the live runtime differs
from the recorded revision the service renders, in place of the whole
pass),
`run` (the run layer's outcome, the pinned run with its id, clocks,
targets and digests, the last run, the two plan conditions, the policies
observed), `bind` (the record the bind left on a unit), `flush` (see
below), `dispatch` (a unit's state, phase and record, with the executor's
requeue and the verbs it applied), `traffic` (a member's targets),
`coordination` (a group's entry before and after the merge: phase,
composite, current and previous Component, transition time and ratio
anchor; then the condition), `revisions` (a Component's three rolled-out
revision fields and projected phase), the engine writes (`ir patch`,
`isvc patch`, `service create`, `service delete`, `isvc status-conflict`,
`isvc status-failed`) with the stage they landed in, `event` (a Kubernetes
event), and `pass result=` closing every tick.

The `flush` line says what the controller's flush did, derived from the
cached copy, the live object before and after:

- `result=` is `short-circuit` (desired equals the cached copy, nothing
  written), `written`, `no-change` (written with no status difference),
  `failed` (a non-conflict error) or `conflict`;
- `statusWrites=` counts the logical status writes, retries folded in;
- `run=` is `same`, `desired` (the ordinary write), `desired(overwrote-live)`
  (the pass's pair written over a live pair its copy had not seen),
  `live-kept(newer-clock)` or `live-kept` when both records come from live status,
  and `desired-active+live-close` when the pass supplies the active run and
  live status supplies the previous run’s close.
- `groups=` names, per group, `unchanged`, `added`, `updated{...}` (the
  ordinary write of a current copy) or `overwrote-newer-live{...}` (the
  pass's entry written over a live entry its copy had not seen), with the
  phase, composite, current Component, transition time and anchor that
  moved;
- `canary=kept-live` when the flush kept the live canary-owned fields over
  the pass's and marked the pass stale;
- `consume=` lists the verbs removed after the write.

An annotation removal is an `isvc patch ... stage=<stage>` line, so the
order of a verb's consumption relative to the flush is read off the stage:
`stage=run` is the run layer's own removal before the boundary flush,
`stage=flush:final` the controller's removal after the final write.

Identities print as the engines see them: run ids, canary target ids,
revision names and digests are deterministic functions of the fixture and
the injected clock. Instants render as `t+<duration>` from the scenario
start, including timestamps embedded in event messages. Nothing else is
normalized; a value that differs between runs is a determinism defect.

## Scenario format

```yaml
scenario: stale-read-misses-open      # the file name
cells:
  - run/Open/ctrl.staleRead[missesOpen]/before
intentional: >-                       # why this golden reads the way it does
  ...
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, autoSync: false}   # spec.runtime; optional
    components:
      engine: {replicas: 2}           # no image: the engine renders the runtime's piece
      decoder: {replicas: 2, image: registry.example.com/decoder:v1}     # its own image wins
    groups:                           # spec.rollout.groups, in the API's spelling
      - components: [engine]
        blueGreen: {}
    annotations: {}
  policies:                           # RolloutPolicy objects
    - name: canary-policy
      spec: {canary: {steps: [{capacity: "50%", traffic: 10, pause: {}}, {capacity: "100%", traffic: 100}]}}
  config: {requeue: 10s, parkedRequeue: 1m, defaultReadyTimeout: 10m, rolloutPolicyEnabled: true}
  replicas:                           # a member's initial publication; absent means Ready on the image
    engine: {current: current, rows: [{index: 0, phase: Ready}], pods: [{index: 0, ready: true}]}
timeline:
  - tick: 1
    note: a claim about the tick; compared as a trace line
    events:
      - clock.advance: 1m
      - ctrl.staleRead[missesOpen]
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
```

An event is a bare key, a one-key mapping or a duration scalar. Each event
declares the arguments it reads and the parser rejects anything else.

A component may declare `updateStrategy`, the service's own
`lifecycle.updateStrategy` in the API's spelling:

```yaml
      engine: {replicas: 24, image: registry.example.com/runtime:v1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: "34%", maxUnavailable: 0}}}
```

The projection writes it on the member's replica, and every probe hands
that replica to the gates as it stands. The gates then read both budgets
of the side, `maxSurge` and `maxUnavailable`, as the service set them. A
walk can declare the strategy on both sides, and then runs under that
budget. A
canary walk that declares it still lands a whole canary step of one side
in one call of the stand-in, which asks no gate. The engine asks its
update gate and its drain gate once per Instance, so only such a walk
moves more pods at once than the declared budget allows. A component that
declares none projects no
strategy: each probe then writes its own row's strategy on its copy, with
the one budget that strategy steps by and no other. A surging side so
copied has no `maxUnavailable` of its own, and the pairing gates keep it
at its count less the group's budget, which is a quarter of the side when
the group names none. The partition stays in the component's `partition`;
the parser rejects one under `updateStrategy`.

For a recreate, the replica reports a budget hold when starting another serving
instance would exceed the allowance already spent by unavailable old instances.
Use `member.capacityLost` to take the pod out of service and `member.failed` to
record the reason on its instance.

A component may also declare `restartPolicy`, the service's own
`lifecycle.restartPolicy`. The projection writes it on the member's replica
beside the strategy. A component that declares none projects none.

A cell id names the tick that shows the row. `before`: the event lands in a
tick whose pass finds the unit in the row's state, whatever that pass then
writes. `boundary@T`: the event is staged in the tick whose pass finds the
unit in T's source state and writes T's destination, the arrow's own tick.
`after@T`: the event lands in a later tick, while the unit sits in T's
destination and T is the arrow that put it there. A row keyed
`boundary|after` admits either tick; cite the key the golden shows, never
`after@T` for the arrow's own tick. The
config is explicit: an unconfigured cadence asks for the rate-limited
requeue, an unconfigured timeout never escalates, and references resolve
only with `rolloutPolicyEnabled`.

## Timer events

`timer.soak` adds the group's soak to the time its previous member finished.
`timer.readyTimeout` uses each waiting group's configured timeout. Its clock
starts when the wait begins or another instance first serves, whichever is later.
The timer moves the clock to the earliest deadline plus the scenario's `slack`.
An elapsed deadline records `already-elapsed`. A timer with no deadline fails the run.

## Changing a golden

A golden diff is either the point of the change or a regression, and the
review cannot tell which from the diff alone. A commit that rewrites a
golden must also either change the table cell the behavior belongs to, or
set `intentional:` in the scenario naming the decision.

## What the goldens record that the cells do not say

The DECIDE cells these scenarios cite describe the engine from the code;
the traces are the engine. Three differ:

- `run/Open/ctrl.staleRead[missesRepin]` says the per-unit canary record
  can lose the repin's pre-step hold because the flush re-arms it on the
  alias alone. `stale-read-misses-repin` records the flush keeping the
  live record through the canary base (`canary=kept-live`) and the hold
  still on the per-unit record on the next pass; the drift reads True for
  the one stale pass, as the cell says.
- `coordination/Surging/flush.staleOverwrite` describes the final flush
  copying the pass's entry over a newer live one. `flush-overwrites-group-fields`
  records that the boundary flush of a run opened on the stale copy
  already does it, one stage earlier, and the final flush then writes the
  restamped entry.
- `run/RepinPending/ctrl.staleRead[missesOpen]` says a copy without the pin
  never reaches the verb, so the annotation stays for the pass after.
  `unconsumed-repin-lands-on-the-first-pin` records the case the cell does
  not describe: the copy predates a re-open and carries the superseded
  pin, so the verb is reached under that pin, the repin lands on the first
  run id, and the flush writes that run with its newer pinned clock over
  the live re-minted one; the pass leaves the run Open under the first id.

## What is not modelled

A replica publishes its new target and the service runs its next pass in
the same tick. A walk can ask whether a pod may start only after both steps.
A `spec.pairingProtocol` edit and a template image edit take separate
writes. The batch events show a new pod for a protocol or image change.
Use `member.inPlaceImageRoll` for the replica's in-place image patch.
An in-place annotation edit staged with
`spec.templateAnnotations` keeps the UID of a single-pod Instance. For admission, the event calls only the two validators that
check a protocol change and rollout ordering. The full webhook runs on
the cluster.

Stageable events are the ones the scenarios here need; a scenario naming
any other declared event fails to load with that as the reason. Not
modelled yet: the sampler's own query (`analysis.unavailable[sourceError]`
is the gate's reading of a source it cannot build, which a scenario stages
through the group's metrics source, not through an event), the timed soak
and drain window timers, a replacement for the released
floor (`pod.replacementReady`), a staged member under a user partition
(`member.staged`), the record shapes of `record.legacy` other than a
Failed phase with an empty failure reason, a policy body edit (`policy.changed`), a replica read
error, a hash collision and a replica recreated under a new owner UID
(`scope.rotated`: a referenced replica recreated by its owner, or the
service itself recreated; a projected replica deleted and projected again
under the same service is `replica.reprojected`). A Component leaving
OMENative is staged as `spec.modeSwitch`; the revision machine's
`write.modeSwitch` is the cleanup's own status write, which the pass makes
at its cleanup stage and a scenario cites rather than stages. The
controller's helper for the recorded runtime revision is not run: the
`RuntimeDrifted` condition and the recorded ControllerRevision objects are
not written, and a drifted recorded runtime is a skipped pass (see
**The runtime the service names**). The scripted replica counts a gang as
Ready, Serving or Available when its leader and every declared worker meet
that condition. Updated follows the engine's `status.RowOnRevision`.
By default, a new Instance (a scale-up, a seed with
`current: none`, a re-projected replica) is a Create attempt with no running
revision and no pod until the scenario stages one (`member.surgePodCreated`
on it adds the attempt's pod), built on the revision the replica controller's
create pass chooses: the revision a canary step keeps the stable side on,
while the pacing partition the replica carries holds and the stored current
revision is another one than the roll target, else the roll target (the
retained rollback target, else the spec target); it is promoted onto the
attempt's revision once its pods are Ready. The engine creates the attempt's
pod in the same pass and writes the row only after the projection has
carried the count, one service pass later than the lane shows it.

A member answers a new replica count through the engine's own planner. It
calls the function the replica controller calls on every pass
(`workload.BuildPlan`). The plan names the Instances the count keeps and
the indexes it adds, and the stand-in holds no order of its own. So a
scale-down removes the Instances on a revision the retry record reads as
failing first, then the ones that serve nothing, then the ones that serve
another revision than the one the rollout heads for, the highest index
first among equals. A scale-up takes the lowest free indexes, so the rows
of a member need not be dense.

The function is the engine's, but what it is told is the stand-in's. Each
difference below can hide an engine defect from this lane, so a walk here
shows the order only on the rows it stages. The Instance lane (`../replay`)
runs the engine itself and is where the order is held.

- The count. By default the stand-in plans a service bounds edit with the number of the scenario's event,
  before the service pass writes it to the replica. The replica controller
  plans with the count on the replica, one service pass later, beside
  whatever else that pass wrote. With `workloadResize` the member reads the
  projected count at publication.
- The rows. With `workloadResize`, the planner reads the replica's last
  published rows. It checks live serving gates while waiting for a rebuild.
  By default the stand-in renders the rows from the member's state when the
  count lands, and the replica controller reads the status it stored. A
  publication first retargets open Create attempts, promotes the ones whose
  pods are Ready and marks the rows that serve. The plan is asked before
  those three steps, so a Create attempt whose pod turned Ready in the same
  tick still reads as an attempt.
- An update in flight. The stand-in publishes every single-pod update at
  the surge step, whatever the update strategy. The engine keeps the source
  of a surge ahead of every other Instance, but an Instance it rebuilds in
  place only behind the serving ones on the new revision.
- The retry record. By default, the stand-in supplies one Held or Backoff
  record. During a workload resize, the replica publishes the failure count
  for each revision it still uses. When it admits a retry at the end of a
  wait, it reports `RetryInProgress` with that count.
- The revision the rollout heads for. The replica controller resolves it in
  the pass that plans. The stand-in reads it from the replica as the last
  service pass wrote it. A scale-down staged in the tick of a rollback is
  therefore planned toward the pushed revision, so stage it a tick later.
- How often. The engine asks on every pass, drains an Instance over several
  passes and holds a removal back until a rebuild it keeps serves. By default
  the stand-in removes the departing rows and pods together. A member with
  `workloadResize` follows the resize until its new slots start or its
  departing pods disappear.
- Nodes. A member with `nodeName` starts on the named node. During a
  workload resize, a pod's first startup observation binds it to a node.
  The walk creates these nodes Ready and schedulable.

A settled row publishes Pending while no pod backs it and Restarting while
the pods of a row that has served are not all serving, as the controller's
publication writes it, and Pending, until a Ready pod first backs it on the
revision it runs, while none of its pods is Ready: the stand-in's shape for
a row a scenario promoted with `member.oldPodsGone` before its pod was
Ready, an open attempt in the engine. The planner reads that shape as an
Instance that serves nothing with no rebuild coming up and removes it
first. The engine keeps a rebuild coming up ahead of a serving Instance of
the old revision. A scenario that scales down beside that shape records
the stand-in's choice, so stage the scale after the pod is Ready.
