# Replay scenarios and golden traces

This directory is the behavior lock for the OMENative rollout engine: each
scenario drives `workload.Reconcile` over a scripted timeline and its
golden records, byte for byte, what the engine wrote. A diff means the
engine behaves differently than it did when the golden was captured.

The driver lives in `pkg/controller/v1beta1/workload/replay`; this
directory holds the scenarios, the goldens and the gates.

```
scenarios/<name>.yaml   one timeline; the file name is the scenario name
golden/<name>.trace     its recorded trace
```

## Running

```sh
go test ./tests/rolloutspec/replay/... -count=1 -timeout 120m
go test ./tests/rolloutspec/replay/... -run TestReplayMatchesGolden -update   # rewrite goldens
go test ./tests/rolloutspec/replay/... -run '^TestTraceFloorHolds$' -update-trace-counts   # rewrite the recorded trace counts
```

`ROLLOUT_LOCK_SCENARIO_SHARD=k/n` in the environment narrows the golden and
determinism gates to the k-th of n parts of the corpus, dealt out by position
in name order. The lock's CI jobs set it to spread one gate over several
jobs; a run without it replays every scenario.

Three tests that replay every row of a list of their own read the same
variable: `TestRollHoldsItsCeilingAndMinimum`, `TestRollPlaysToItsEnd` and
`TestWalksOpenNoTryPastTheRetryBudget`. Each replays the k-th of n parts of
its list, dealt out by position in the list. For example, this replays one
row in 200 of the first list:

```sh
ROLLOUT_LOCK_SCENARIO_SHARD=1/200 go test ./tests/rolloutspec/replay \
  -run '^TestRollHoldsItsCeilingAndMinimum$' -count=1 -timeout 30m
```

The gates that walk the whole corpus (`TestArrowCitationsWalked`,
`TestOperatorInvariantsOverTheCorpus`, `TestReadingBesideThePassReadersOverTheCorpus`,
`TestNoWalkTriesAnInstancePastItsRetryBudget`,
`TestNoWalkLeavesARollStillWithNoReason`,
`TestNoWalkPublishesAServingCountOffItsPods`,
`TestNoWalkLeavesAStepWaitingWithNoBoundAndNoReason`,
`TestNoWalkRunsAPodApartFromItsRevisionLabel`,
`TestNoReadyRowStandsOutOfRotation`,
`TestNoWalkKeepsAnOldVersionOnceTheRollSaysDone`,
`TestNoWalkChargesALostInstanceTwice`,
`TestNoWalkOpensAClosedRunAgain`,
`TestCoverageCreditsReachTheGoldens` and the three gates below that read
the goldens' rows) share one replay of each scenario, made once per test
binary with every reader on and held to the golden. Those replays run in
parallel, one scenario per worker, so the lane's wall time is set by the
golden and determinism gates and the longest scenario, not by the number
of gates.

Eighteen gates run here:

| test | proves |
|---|---|
| `TestReplayMatchesGolden` | every scenario still produces its recorded trace |
| `TestReplayIsDeterministic` | ten replays of each scenario are byte-identical |
| `TestArrowCoverage` | every cited arrow exists and is workload-lane; reports how much of the table is driven |
| `TestArrowCitationsWalked` | every cited arrow is walked by the scenario's own golden: a committed row write from the arrow's source state to its destination, read as the table reads a row; reports the moves no cited arrow accounts for and the moves no arrow describes |
| `TestCellCitationsResolve` | every cited cell is a key of the expanded grid |
| `TestOperatorInvariantsOverTheCorpus` | the operator invariants (capacity, bounded waits, status truth, single owner in its two forms, label truth, the surge ceiling) hold on every tick of every scenario, except for the finding classes the family files under `known-invariant-classes/` list, each for the scenarios named under it |
| `TestReadingBesideThePassReadersOverTheCorpus` | the one reading of an Instance's pods (`workload/reading`) and the readers the passes use answer alike on every tick of every scenario, up to the recorded advisory classes of disagreement |
| `TestNoWalkTriesAnInstancePastItsRetryBudget` | on every tick of every scenario, no Instance gets a try toward one version past the scenario's `updateRetry.maxAttempts` without a hold of the retry schedule since the try before, none gets more tries in a row than that budget without a Held one, and no retry record counts to the budget without reading Held; a rebuild after the scenario itself ends a pod of a try, under the same update operation, is the same try, and each walk listed in `tries-past-the-budget.tsv` keeps its one finding |
| `TestNoWalkLeavesARollStillWithNoReason` | on every tick of every scenario with a roll open, once nothing of the Component has moved for longer than `instanceReadyTimeout` plus `minReadySeconds`, the status shows a rollout hold, a pause, a waiting token, a Failed row with its reason or a deadline still ahead; each walk listed in `rolls-still-with-no-reason.tsv` keeps its listed finding |
| `TestNoWalkPublishesAServingCountOffItsPods` | on every tick of every scenario on which nothing touched an Instance's pods, the `servingPodCount` its row publishes is at most the pods that are standing, Ready and gated, at least those of them a Service can publish, and zero only when none of those serve |
| `TestNoWalkLeavesAStepWaitingWithNoBoundAndNoReason` | on every tick of every scenario, a row that holds an operation has pods behind it, a deadline ahead or a reason, the retry its schedule owes and progress inside the readiness window, and a rollout hold names Instances that exist and has a way out; each walk listed in `steps-that-wait-with-no-reason.tsv` keeps its listed findings |
| `TestNoWalkRunsAPodApartFromItsRevisionLabel` | on every tick of every scenario, every pod that stands runs what the revision of its revision-hash label names: the images, the literal env values, the resource requests and the template's labels and annotations of the stored revision, and the images, literal env values and resource requests of the first pod seen under the same label and runner name |
| `TestNoReadyRowStandsOutOfRotation` | on every tick of every scenario, an Instance whose row reads Ready, with its full set of standing pods Ready, has a pod with the serving gate True that a Service of its version lists; each walk listed in `ready-rows-out-of-rotation.tsv` keeps its listed findings |
| `TestNoWalkKeepsAnOldVersionOnceTheRollSaysDone` | on every tick of every scenario on which the replica controller's own rule would publish the roll's revision as current, every row that records a running revision and every standing pod is on that revision |
| `TestNoWalkChargesALostInstanceTwice` | on every tick of every scenario on which a loss takes an Instance, no taken Instance stands down with no operation on its row and no pod made after the loss while its side holds on gate Budget with room, for three ticks in a row or across 15 seconds of the walk's clock; each walk listed in `lost-instances-left-idle-under-a-budget-hold.tsv` keeps its listed finding |
| `TestNoWalkOpensAClosedRunAgain` | on every tick of every scenario, the production run layer, run on a service the gate stands in with the replica as the pass left it, opens no run again toward the revision of a run it closed Completed until the scenario asks another count, revision or partition of the replica, and the record of a closed run stays as written; each walk listed in `runs-open-again-after-they-closed.tsv` keeps its listed findings |
| `TestTraceFloorHolds` | the number of table rows a recorded golden proves (a row in the row's state receives the row's event in the row's window, and the row's outcome follows) is at or above `machines/instance.trace-floor.yaml`, and the rows that rest on a provisional reading rule match the counts pinned there; writes every row's class to the log |
| `TestDeclaredRoomIsRecountedFromThePods` | on every tick of every walk that declares its room under `room/`, the places the others and the service's pods hold stay within the declared room, a pod with no room carries the scheduler's "no node" from its second such tick on and does not report Ready, serve or stand in the endpoints before it is placed, and a pod with room is placed within two ticks (see **Room** below) |

The loader checks table events, variants, arrows and cells against the
Instance table. The driver also accepts `clock.advance`, `node.recovered`, `node.uncordoned`,
`replica.scale` and `spec.pairingProtocol`.

The invariant gate runs seven checks on every tick: I1, the pods serving in
a routed rotation number at least replicas minus maxUnavailable; the surge
ceiling, the live pods (not being deleted, not in a terminal phase) number
at most replicas plus maxSurge, in pods of one Instance each, or replicas
plus one replacement per Instance when the plan declares no maxSurge
(both budgets are the spec's, widened to the budget an attempt still open
was admitted under, since an attempt keeps the budget it opened under
until it lands, and the surge allowance to the budget a stopped attempt's
replacement was created under while that replacement stands; a budget
edit therefore binds the next start, never an attempt already in flight
or a replacement already standing); I3,
an operation past its deadline names what it waits on or the pass recorded
a hold; I4, a Ready row has a serving pod, a Failed row has none unless its
failure names a replacement, and the published pod count is the pod count;
I5 in its write form, one identity-changing write per row per tick and one
operation type per row per tick; and I5 in its ownership form, one
operation owner per Instance per tick across its row, the retry record
charged in the same status write and the migration record it is pinned
to, and no Migrate pin dropped while its record stays open and unwritten;
and I6, label truth, no pod write of the tick leaves a pod running one
revision's template (its container images, template labels and
annotations) under another revision's label, since the per-revision routing
Services select by that label.
A finding the gate makes is allowed only by the record under
`known-invariant-classes/`, one file per family read together as one
record: one entry per class, with one line saying what the class means and
the scenarios the goldens show it in. A class seen in a scenario not listed
under it fails the gate with the scenario, the tick and the class, as does
a class the record does not list and a listed scenario that does not show
its class, so the record states what the corpus shows and allows nothing
wider.
A scenario is listed by one family file (`corpus.yaml` holds the scenarios
no family claims). Each means line is written once. The file `shared.yaml`,
in the same directory, holds the line of every reading and of every class
more than one family file lists. A class one family file alone lists keeps
its line in that file. A family file with a `readings:` block repeats the
lines it uses, and the gate reads the sentence in `shared.yaml` whatever
such a copy says. So rewording a shared line edits one file. While copies
stand, a class line taken out of `shared.yaml` does not fail: the gate
reads the copies when they agree. Two family files that word one class
differently fail when `shared.yaml` does not hold the class, and the
message says to move one sentence there.
Run `go test ./tests/rolloutspec/ -run '^TestInstanceLaneKnownClassCopiesLeft$' -v`
to list the lines that need a decision first, then the plain copies. The
list prints only under `-v`, and the test passes whatever it holds.
The flag `-update-known-classes` rewrites the scenario lists from a run,
each family's in its own file. A scenario no file lists goes to the file
`-known-classes-family=<family>` names, so two families never edit one
line. The run writes no new sentence. A file with a `readings:` block takes
a copy of the shared line for a class or reading it gains. When a class or
reading the run shows has no means line, the run fails and names the file
that takes the line.
The reading gate compares twenty-one readers with the one reading: the
published pod, ready, serving and available counts and the Instance's
term in the Component's readyReplicas; the publication's availability
predicate; the promotion bar, the rotation bar and the three evidence set
readers; the escalation's capacity exemption; the roll's dark-Instance
rule; the presence count the restart trigger reads and the restart
detector's per-pod reading; adoption's Ready stamp; and the writers'
three readers, the gate admission, the gate alone and the bar every other
Ready stamp waits for.

A reading is a rule about a service that a gate checks on every tick of a
walk. Each reading has a letter and a name, such as `Q attempt-churn`.
The file `held-readings.tsv` lists the walks each test holds a reading on.
Several gates of this lane make such readings.

The try count is the attempt-churn reading, made on every walk
with no row per walk. A try is a pod set built for an Instance on a
version its row does not run. The budget is the scenario's
`updateRetry.maxAttempts` at that tick, and 1 where it names none. Take
three Instances surging to a version that crashes at every start under a
budget of 3: the first Instance gets three replacements, the retry record
reads Backoff after the first two and Held after the third, and nothing
more starts. The walk
`three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-starts-nothing-more`
stays there. Half an hour passes, longer than the schedule's longest
pause, and the broken replacement is deleted from outside. A fourth
replacement would fail the gate, and so would a record that reads Backoff
at a count of 3. An engine that counts one failed try too few builds that
fourth replacement on tick 15 of the walk, and the gate names the tick.

The count excuses one thing. The scenario itself may end a standing pod
of a try: a delete, a graceful delete, an eviction, a refused admission,
a terminal phase, a lost node or a new UID. While the row carries the
update operation the try runs under, the pods that arrive next under that
operation are the same try. That holds however often it happens: a
replacement the scenario ends ten times and the engine rebuilds ten times
inside one update operation is one try. A walk shows a pod taken from
outside only through such an event, so every such event excuses, and the
count cannot see the rebuild that follows one. An event on a pod that is
already being deleted excuses nothing, and the excuse ends when the row
drops the update operation. The gate's summary line prints what the
excuse is worth. At 4,153 walks the count takes 92 rebuilds on 87 walks
as a try going on, and 39 walks would show a try past the budget without
it.

A walk whose recording shows a try past the budget is listed in
`tries-past-the-budget.tsv` with its one finding, the kind of step behind it
and the reason the lane keeps it. The gate fails a listed walk that shows
another finding, or none. The rules and the words are at the top of
`tries_against_the_retry_budget_test.go`. Its controls are in
`tries_against_the_retry_budget_controls_test.go`: a recorded roll with
one pod shown as rebuilt on one tick in its middle, which the gate must
refuse by that tick's number; recorded walks read against a lowered
budget; the walk that stays past the longest pause, held to its purpose;
and staged ticks for each rule. The test declares the reading
`Q attempt-churn` in the lane's held readings, with the listed walks
named and not held.

Three more gates read a promise off every walk the same way, on every
tick and with no row per walk. Each keeps a list file beside the tests
for the walks whose recording breaks the promise. A line names one
finding, the kind of step behind it and the reason the lane keeps the
recording. Its last field reads `undecided` when the finding shows
what the engine does and no rule of the lock says what it should do, and
`none` otherwise. A listed walk fails when
its recording shows another finding, or stops showing its own.

`TestNoWalkLeavesARollStillWithNoReason` makes reading U. A
roll is open while a row holds an operation, or while more rows run
another revision than the partition holds back. Once nothing of the
Component has moved for longer than `instanceReadyTimeout` plus
`minReadySeconds`, the status must say why. It says why with a rollout
hold, a pause, a waiting token on a row, a Failed row that carries its
reason, or a deadline still ahead. Take `held-crash-load-move`: the retry
schedule stops a push after three crashes, and from tick 19 nothing moves.
By tick 24 that is longer than the window of 30 minutes. The status shows
the hold on each of those ticks, so the walk passes. At 4,323 walks the
gate finds a roll open on 53,360 ticks of 4,263 walks. On
15 walks a roll sits still past its window, on 20 ticks, and
the status says why on 17 of them. The other 3 ticks belong to the
3 walks listed in `rolls-still-with-no-reason.tsv`.

`TestNoWalkPublishesAServingCountOffItsPods` makes the
serving-count-drift reading. A pod serves when no delete is in flight on
it, it reports Ready and it carries the serving gate. A row's
`servingPodCount` may not exceed the pods of its Instance that serve. It
may not fall short of those of them a Service can publish, and it reads
zero only when none of those serve. The publication counts the pods a
pass started from, so the count may trail the pods by one pass. The gate
therefore holds a row on every tick on which nothing touched its pods: no
event of the tick names one, and they read as they did on the tick
before. At 4,323 walks that is 397,356 rows held. Another 91,169
rows stand on a tick that touched their pods and are not read, 24,361 of
them off their pods. No walk is listed. The lane publishes each row with
the engine's own counting function, so the gate tests that function
against the pods.

`TestNoWalkLeavesAStepWaitingWithNoBoundAndNoReason` makes seven kinds of
reading I, the ones a single Component can show. A row that
holds an operation has a pod behind it within a minute. A step with no
deadline names its wait, and so does a step past its deadline. A repair
kept at Failed gets the retry its schedule owes. An attempt does not
outlive the readiness window with no pod changing. A rollout hold names
only Instances that exist. A hold on gate Budget or RetryBlock names a
deadline ahead, or something of the Component moves within three minutes.
A tick's view is exact once the pass has run, so the gate refuses a
picture the clock makes on the first tick that shows it. A step with no
deadline is the exception. The pass that stops a step's clock writes the
reason on the pass after it, so the gate refuses that picture on its
second tick in a row. At 4,323 walks the gate lists 10 findings on
9 walks in `steps-that-wait-with-no-reason.tsv`.

One walk exists for the owed retry.
`failed-repair-retry-owed-forty-five-seconds-before-the-pass-runs` keeps a
repair at Failed, and the retry schedule owes its next attempt five
minutes later. The walk's next pass runs 45 seconds after that time and
starts the attempt. An engine that never starts an owed attempt leaves
the row at Failed there, and the gate fails at tick 5. The walk moves its
clock with `clock.advance` and stages no pod event afterwards, so it runs
to its end under such an engine.

Each test declares its readings in the lane's held readings, and it
declares a walk as held only where it put its question. For reading U
that is a walk with a roll open on some tick. For the serving count it is
a walk with a row held. For a kind of reading I it is a walk with a row
or a hold that the kind's rule read. A walk with a listed finding is
named and not held. Every other walk has nothing for the question to
read. At 4,323
walks:

| reading | walks held | named, not held | nothing to read |
|---|---|---|---|
| `U no-silent-stall` | 4,260 | 3 | 60 |
| `A serving-count-drift` | 4,175 | 0 | 148 |
| `I operation-without-pods` | 4,169 | 1 | 153 |
| `I parked-without-reason` | 63 | 2 | 4,258 |
| `I deadline-without-reason` | 4,066 | 1 | 256 |
| `I retry-never-came` | 29 | 0 | 4,294 |
| `I operation-without-progress` | 4,102 | 3 | 218 |
| `I hold-names-gone-instance` | 603 | 0 | 3,720 |
| `I hold-without-way-out` | 781 | 3 | 3,539 |

Each test logs these counts on every run.

An owed retry shows only on a walk whose clock runs 30 seconds past the
due time. One walk does, the one named above.

Some readings stay outside a walk of this lane. Two holds that wait on
each other need two Components. A hold on gate Pairing, Ratio or
Sequential waits on a Component the walk does not replay. A Terminating
pod that outlives the force-delete policy is read against the clock of
a stopped node. Reading M, traffic backed by pods, and the
stale-reference kind of reading N read the service's own status, which
one Component does not carry. Two gates of the service lane make them.

The rules of each gate are at the top of `roll_that_sits_still_test.go`,
`serving_count_test.go` and `steps_that_wait_test.go`. Each has a
controls file beside it: a recorded roll with one tick in its middle
shown broken, which the gate must refuse by that tick's number, and
staged ticks for each rule. `corpus_counts_test.go` holds the helpers the
gates share, and `tests/rolloutspec/findings_list.go` the list reader. The
tests declare the readings
`U no-silent-stall`, `A serving-count-drift` and seven kinds of `I` in
the lane's held readings, with the listed walks named and not held.

Three further gates make readings F, G and H the same way,
each with its list file.

`TestNoWalkRunsAPodApartFromItsRevisionLabel` makes reading F, label
truth. Every pod that stands runs what the revision of its revision-hash
label names. A tick's view carries, for each stored revision, the image
of every container, the env values the template sets by a literal and
its resource requests, for the leader's template and the worker's, and
the labels and annotations of the pod template. The gate checks each
template entry against the pod. It remembers each revision it has seen.
For every annotation key set by one of those revisions, the pod must
match its own revision in both presence and value. Until that revision
appears, the first pod under the same label and runner name supplies the
expected annotations. Admission can add unrelated keys. The gate skips
env names starting with `OME_`. It also compares each pod with the first
pod under its label and runner name. At 4,752 walks the gate reads
665,147 pods tick by tick, 665,147 of them against a stored revision and
652,874 against the first pod under their label. It reads 8,452 env
values of stored revisions on 103 walks, 3,692 of them on a worker, and
2,276 resource requests on 14 walks, 288 of them on a worker. A walk
whose first template sets an env value or a request must show it read,
on its pods and on its workers, or the test fails.
`TestAnEnvValueOffItsRevisionOnOneTickIsRefusedAtThatTick` and
`TestARequestOffItsRevisionOnOneTickIsRefusedAtThatTick` hold both rules
on a single pod and on the worker of a gang. No walk is listed.

`TestNoReadyRowStandsOutOfRotation` makes reading G, ready serving. An
Instance whose row reads Ready, and whose full set of standing pods
reports Ready, has a pod in rotation: one with the serving gate True
that a Service of its version lists. The lane runs no endpoints
controller. A Service lists a pod by the rule the test of reading B
derives every list by: the pod stands, reports Ready, keeps the gate and
is no gang worker. The gate reads the Ready condition, the serving gate
and the runner label off the pod itself and calls no reader of the
engine. The gate does not read an Instance that is short of a pod or has
a pod not Ready. At 4,752 walks it holds
445,461 Ready rows and leaves 1,643 unread. 3 walks are listed in
`ready-rows-out-of-rotation.tsv` with 9 findings of one kind. Each
stages a runner's restart with `pod.containerRestart` and
`pod.servingOff`. Those events take the pod out of the serving gate and
leave its Ready condition True until `pod.waiting` reports the back-off,
and the row reads Ready meanwhile. A kubelet turns such a pod not Ready
with the restart. A walk that stages the kubelet's report beside the
restart, with `pod.containersNotReady`, is not listed: the gate leaves
that row unread on that tick. The last field of each listed line reads
`none`.

`TestNoWalkKeepsAnOldVersionOnceTheRollSaysDone` makes reading H in its
two kinds, the row and the pod. A roll says done when the status names
one revision as current and as update. The lane's driver publishes no
current revision. The gate decides it after every pass with the rule the
replica controller publishes it by, `status.CurrentRevisionFor`, and
starts each walk as a controller that has published nothing. On every
tick the roll says done, every row that records a running revision is on
the revision the pass rolls toward, and so is every standing pod. A row
whose attempt onto that revision ended without serving is left out: the
row is Failed, or its update stopped retrying. No row of the corpus is
left out. At 4,752 walks the roll says done on
19,246 ticks of 4,576 walks and stays open on 57,672 ticks. On the ticks
it says done the gate reads 95,330 rows and 141,079 pods. No walk is
listed.

`TestNoWalkChargesALostInstanceTwice` makes reading Y, a loss charged
once. A loss takes an Instance when one of the walk's own events takes a
pod of it: a delete from outside, an eviction, a node that refuses the
pod, a lost node, a container restart, a pod that waits on the kubelet or
runs and never reports Ready, and an update that runs into its deadline.
While a taken Instance is down, with no operation on its row and no pod
made after the loss, its side may not hold on gate Budget with room. A
hold has room when the Instances it charges, plus one, fit the budget its
reason names.

The gate counts what the engine charges. The engine charges the rows
with an operation. It also charges an Instance its hold names as not
serving, such as one whose pod restarted and has been Ready again for
less than a minute. The gate charges such an Instance too, and only
where the pods bear the hold out: the Instance does not serve whole, or
a pod of it turned Ready less than that window ago. One example in
numbers: the budget is 1, Instance 3 is lost and idle, and the hold
names Instance 1, whose pod came back Ready 20 seconds ago under a 60
second window. A count of the rows with an operation alone finds 0
charged and would fail the tick. The gate counts 1 and passes. Once the
same pod has been Ready for two minutes the gate counts 0 and fails,
because the hold then spends the budget on an Instance that serves. No
tick of the corpus tells the two counts apart.

The gate fails the picture only when it lasts. A tick is one pass of the
controller, and a side that holds on a gate gets its next pass within
seconds. So the gate fails the third tick in a row. It also fails a
second tick that stands 15 seconds or more after the first on the walk's
clock. Two rules keep the count strict. A pod that stood at the loss
rebuilds nothing, so a gang's remaining worker and a pod the kubelet
restarts in place do not excuse the Instance. And the gate reads every
Budget hold of the tick. It stands aside while a lost pod keeps its name
on a lost node and waits for the force delete. The gate reads the replay
itself, so a walk whose replay stopped or whose trace left its golden
still shows what the gate found.

At 5,016 walks a loss takes 3,260 Instances on 2,875 walks. The gate
reads 35,399 ticks. A taken Instance is down on 14,878 of them, tick by
tick, with a rebuild open on 11,817 and a wait for a lost node on 285. It
stands idle on 2,665, beside a Budget hold on 241: 158 holds are full and
83 have room. 5 walks are listed in
`lost-instances-left-idle-under-a-budget-hold.tsv` with one finding each
of one kind. Each pushes a version whose runner exits after Ready. The
kubelet restarts the runner in place, the engine opens no repair on those
ticks, and its hold reads Budget and names the crashed Instance alone.
Decided cells rule that hold: `instance/Ready/pod.containerRestart` and
`instance/Ready/spec.revision` in `machines/instance/cells-noop.yaml`.
A pod the kubelet restarts in place rebuilds nothing, so the gate counts
no rebuild under way and names the walks. The last field of each listed
line reads `none`.

Each of the three declares a walk as held only where it put its
question. For reading F that is a walk with a labelled pod. For reading
G it is a walk with a Ready row held. For a kind of reading H it is a
walk with a row, or a pod, read on a tick the roll says done. At 4,752
walks:

| reading | walks held | named, not held | nothing to read |
|---|---|---|---|
| `F label-template-mismatch` | 4,748 | 0 | 4 |
| `G ready-not-serving` | 4,614 | 3 | 135 |
| `H superseded-instance` | 4,576 | 0 | 176 |
| `H superseded-pod` | 4,576 | 0 | 176 |

Reading Y is declared the same way: a walk is held where a loss takes an
Instance on it. At 5,016 walks that is 2,870 walks held, 5 named and not
held, and 2,141 with no loss.

The rules of each gate are at the top of
`pods_under_their_label_test.go`, `ready_rows_in_rotation_test.go` and
`old_version_after_the_roll_test.go`. Each has a controls file beside
it: a recorded roll with one tick in its middle shown broken, which the
gate must refuse by that tick's number, and staged ticks for each rule.
The tests declare the readings `F label-template-mismatch`, `G
ready-not-serving`, `H superseded-instance` and `H superseded-pod` in
the lane's held readings, with the listed walks named and not held.

`TestNoWalkOpensAClosedRunAgain` makes reading R, a rollout run that
closed stays closed, on a service the gate stands in. A rollout run is
the record a service keeps of one push: open while the push is under
way, closed with an outcome once it ended. This lane runs the replica
controller and no service, so no walk has a run of its own. The gate
stands in a service with one Component in one rolling group. After
every pass it publishes the replica the way the replica controller
does, and runs the production run layer (`rolloutrun.Reconcile`) on it.
The run and its record are what that code wrote.

The publication follows the controller's own rules. The revision to
roll to is the one the pass rolled toward. The current revision is
decided by `status.CurrentRevisionFor`, as for reading H. The Instances
are the rows, and the ones on the roll's revision are the rows
`status.RowOnRevision` accepts. The gate counts both itself, by its own
copy of the controller's two rules. It does not read the counters the
pass published, so a change of the controller's counting does not reach
this gate. The partition is a canary step's, else the spec's own.

So the gate holds the replica controller. Once the replica has shown the
run layer what closes a run, it shows it nothing that opens one again,
until the walk asks something else of it. The walk asks something else
with another count, another revision to roll to (`spec.revision`,
`spec.rollbackTarget`) or another partition of its own. A pause, a
manager crash, a repair, a restart of a runner and a move of an Instance
ask nothing else, so none of them may open a run. The record of a closed
run stays as written. The rules are the service lane's, held by the same
watch (`rolloutspec.ClosedRunWatch`), and the gate reads the ticks after
the close as that lane does.

At 5,030 walks the gate reads 4,082 closes on 5,236 ticks of 3,307
walks, and 541 readings end because the walk asks something else. 2,012
of the walks read have one tick after the close, 1,085 have two and 210
have three or more. On 1,723 walks the gate reads no tick after any
close. Of the 237 walks that end before a tick can check their final
close, 192 checked no earlier close and 45 checked an earlier one. 112 walks are
listed in `runs-open-again-after-they-closed.tsv` with 113 findings of
two kinds. 110 walks move an Instance after the run closed. The move
builds the replacement as a second row, which runs no revision until it
is Ready. The replica then counts one Instance more than it counts on
the roll's revision, and the run layer opens a run toward the revision
it closed on. The run closes when the move ends. Two walks scale up
after a forced delete: the run closes while the new Instance has no row
yet, and opens for it one pass later. A decided cell of the rollout lock
covers the picture of the two scale-up walks, and their lines name it.

A walk holds the reading when the gate reads a tick against its last
Completed close and finds nothing. Of the walks that end before that tick,
39 have a listed finding and keep their `named-not-held` line. The others
get `no-tick-read`, even if they checked an earlier close. One more tick
with nothing new asked gives the gate its reading.

| reading | walks held | named, not held | no tick read | nothing to read |
|---|---|---|---|---|
| `R closed-run-stays-closed` | 3,189 | 112 | 198 | 1,531 |

The rules of the publication are at the top of
`closed_run_stays_closed_test.go`, with a controls file beside it. The
controls are a recorded walk with one row shown off the roll's revision
on one tick, which the gate must refuse by that tick's number, the same
walk with the record's close time moved, a walk that ends on the tick of
its close, which gets the line that holds nothing, a walk on which no
run closes, which gets no line, and staged ticks for the publication. The test declares the reading
`R closed-run-stays-closed` in the lane's held readings, with the listed walks named and
not held.

An `arrows:` entry is a claim about the trace, and `TestArrowCitationsWalked`
checks it against the golden. A row's state is read the way the table reads
it: `types.StateOf` for every state the engine drives, and the declared
phase and operation for a planned state, which the table names more
precisely than the engine does (a Failed row keeping the operation it
parked, a Creating row with no operation). An arrow into `Failed` is walked
by a write into any Failed shape, because the table lets only a planned
state name a planned state as its destination. An arrow into `Delete/Drain`
is also walked by the write that leaves the row with no operation beyond
the desired set, since the reap that finishes it is a later pass's write.
An arrow back into its own state writes no row and is held to the row
having been in that state. The failure names the moves the trace did take,
with the arrows each one walks, so the scenario's `arrows:` list can be
corrected to them.

These are the Go half of the behavior lock. The python half runs
ahead of them under the same `make rollout-behavior-lock` target:
`check_history.py` and `check_coverage.py` resolve the grid's provenance
and coverage both ways, and `check_test_layout.py` enforces one test file
per production file across `pkg/controller/v1beta1/workload/...` and
confines row writes to the packages that write rows. All three live in
`hack/rolloutspec/`, and its README states their rules.

A fifth gate, `TestCoverageFloorHolds` in `tests/rolloutspec`, holds each
table to a ratchet: every machine has a `machines/<name>.coverage-floor.yaml`
recording how many of its authored rows cite no check (`uncovered`: every
row with an outcome other than n/a and an empty `coverage`) and how many
are not `decided` (`undecided`: status current or review), with the
date the numbers were last lowered. A count at or under its number passes;
a count above it fails and lists the rows behind the number, so a row added
without coverage or a decision has to be covered or decided in the same
change. The numbers only go down: lower them when rows gain coverage or are
decided, and refresh `set_on`.

The trace floor, `TestTraceFloorHolds` in this package, holds the instance
table to what the goldens show rather than to what the rows cite. It
reads every scenario's replay with the observer and row reader
`TestArrowCitationsWalked` trusts and counts a row as proven only when some
tick of some golden shows the row's state receiving the row's event in the
row's window and then the row's outcome. The gate's answers are read off
the trace: a `gate consult` line that names a gate is that gate's deny, one
that names none is an allow, and a `hold` line is a deny under its gate;
each gate name counts once per tick. The count is held to
`machines/instance.trace-floor.yaml`, which states the reading in words,
pins the rows that rest on the three reading rules the table has not
settled (a self arrow, a boundary tick in which the event itself fires an
arrow to the same destination, and what `after` means), and only goes up.
`-update-trace-counts` on that test rewrites the counts in that file from
the run and leaves the comments as written. It writes the provisional
counts as measured, `proven` and `set_on` when the run proves more rows,
and `not_applicable_reached` when the goldens reach fewer n/a cells. It
fails and writes nothing when the run proves fewer rows than recorded,
proves fewer without a provisional rule, or reaches more n/a cells. It
also refuses while git lists a tracked scenario or golden as missing from
the working tree.
The log classifies every row: trace-proven, unit-cited (a Go test names it
and no trace shows it), cited-only (only a name under the row's `replay`,
`cluster` or `kind` coverage key is attached) or n/a. The four tables the
InferenceService pass drives stay on the citation floor: the engine has
no production state reader for them, so nothing can read their rows off a
trace the way it reads an Instance row.

## Lanes: which arrows this directory is responsible for

A transition of the instance table carries a `lane`. The default,
`workload`, means its guard reads only what `workload.Reconcile`
receives, so a scenario here can drive it, and `TestArrowCoverage`
reports every such arrow that no scenario drives. `lane: adapter` marks
an edge decided on
something only the InferenceReplica adapter produces — the owner
teardown deadline, the `spec.resetInstances` mailbox — which no driver
that runs the engine alone can honestly reach. The published pod counters
are not such an input: the driver runs the adapter's status publication
after every pass and hands the next pass the `PodCount`, `ServingPodCount`
and `AvailablePodCount` it wrote (design note 9). The adapter-lane arrows
are covered by Go tests in `pkg/controller/v1beta1/inferencereplica` that
name them in an `// Arrows:` comment, gated by `rolloutspec-check`; a
scenario here that claims one fails `TestArrowCoverage`. The **Unlocked
paths** entries below explain, per arrow, which adapter input is missing.

A scenario counts as coverage for the cells it drives: the cell names the
scenario in `coverage.replay`, `rolloutspec-check` resolves that name to a
file here, and `TestCellCitationsResolve` resolves the scenario's `cells:`
ids back to the grid.

## Golden provenance

A golden is the trace the engine at this commit writes for its scenario.
The driver replays the scenario against `workload.Reconcile`, and the
golden holds every line of that run. So the goldens describe the engine
they are committed beside, and no other.

Record the goldens again from a run of the engine:

```sh
go test ./tests/rolloutspec/replay/ -run '^TestReplayMatchesGolden$' -update
```

The run rewrites `golden/<name>.trace` for every scenario it replays. A
golden may change only under the rule in **Changing a golden** below: the
same commit changes the table cell the behavior belongs to, or sets
`intentional:` in the scenario.

A change to the driver may change how a run is rendered, or what the
driver puts in front of the engine. It never changes what the engine does
with it. A change to the engine moves the goldens of the scenarios that
walk the changed route, and only those. `failed-runtime-ready-adopt`
walks one such route: a Failed row adopts pods already on the target and
does not surge again. Another route runs through many scenarios. When an
operation runs past its deadline or a pod is stuck, the engine reads the
fresh row through the row seam before it writes. The trace renders that
read as a `row=N write no-op precondition=no-change` line ahead of those
writes, in every scenario that reaches one.

## Changing a golden

A golden diff is either the point of the change or a regression, and the
review cannot tell which from the diff alone. A commit that rewrites a
golden must also either change the table cell the behavior belongs to, or
set `intentional:` in the scenario naming the decision. An unexplained
golden rewrite is a defect.

## Scenario format

```yaml
scenario: T-surgedrain-promote     # file name; checked against transitions.yaml when it starts with T-
arrows: [T-ready-surge, T-surge-target-ready, T-surgedrain-promote]
cells:
  - instance/Update/SurgeDrain/pod.deleted[source]/boundary@T-surgedrain-promote
intentional: >-               # why this scenario's golden reads the way it does
  the source is deleted only once the per-revision routed Service has
  dropped its endpoint
initial:
  spec:    {replicas: 1, strategy: SurgeThenDrain, image: registry.example.com/runtime:v1, instanceReadyTimeout: 30m}
  config:  {requeueOperation: 5s, requeueGate: 3s}
  rows:    [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods:    [{index: 0, ready: true, serving: true, routed: true}]
timeline:
  - tick: 1
    note: what this tick is about; the note is carried into the trace
    events:
      - pod.deleted[source]: {pod: {index: 0, ordinal: 0}}
      - clock.advance: 5s
```

A tick's `note` is a plain string and is compared as a trace line, so it
is a claim about the tick rather than a comment. `routed: true` seeds the
pod's endpoint in both the Services that publish it (see **Endpoints**
below).

`initial.spec` is the driver's mutable owner spec: every tick rebuilds the
plan and the target ControllerRevision from it through the production
`workload.BuildPlan` and `revision.EnsureControllerRevision`, so a
`spec.revision` event is an image rewrite and the new hash follows from
the engine's own hashing.

Set `initial.runtime.schedulerName` to check which scheduler each pod
requests. For example, eight single-pod engines can use
`runtime: {schedulerName: example-scheduler}` under `initial`. If a version 1
runner breaks during a 20-second canary pause, the walk checks its replacement
on the pass that creates it, before it has a node. Every pass checks the
seeded pods and all other pods of the service until deletion begins. A mismatch
reports the tick, the pod and both scheduler names.

`initial.spec.schedulerName` sets the component's own scheduler and takes
precedence when OME builds the template. Omit the runtime field to leave the
scheduler check off.

A revision field in `initial` — a row's `runningRevision` or
`targetRevision`, an operation's `targetRevision`, a retry block's
`revision`, `initial.currentRevision` — names a revision the way
`spec.rollbackTarget` does: `current` is the revision the initial spec
renders, and an image reference is the revision that image's template
mints. A pod's `previousImage` renders the pod from that template, so a
seeded pod and a seeded row can agree on a revision the spec has already
moved past. A pod's `labelImage` labels the pod with that image's revision
while it runs the template it is rendered from: the pod a manager that
stopped between two writes left running one revision under another's
label.

## Operations in flight at the start

A row may be seeded mid-operation, which is what a controller restarted
mid-rollout finds in the owner status:

```yaml
initial:
  currentRevision: registry.example.com/runtime:v1
  rows:
    - index: 0
      phase: Updating
      runningRevision: registry.example.com/runtime:v1
      targetRevision: current
      readySince: 0s
      operation: {type: Update, step: Surge, strategy: SurgeThenDrain}
  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, phase: Pending}
```

`operation` carries what the engine's own stamps write: `type`, `step`,
`targetRevision` (an Update defaults it to the row's), `strategy`,
`surgeIndex` (a gang surge's replacement, or the other half of a migration
pair), `requestUUID` (a Migrate pin), `reason`, `waiting`, `retryCount`,
and `startedAt`, `lastProgressAt` and `deadline` as offsets from the
scenario start. A deadline left out is `startedAt` plus the spec's
`instanceReadyTimeout`, as the stamps derive it; a Failed row's operation
carries no deadline and no placement wait, since the engine clears both
when it keeps the operation, and a seed that sets either on a Failed row
fails the run. The operation id is minted in the shape the engine mints
it, so the row reads in a trace exactly as one the engine opened. The seed is checked against the engine's
own owner table: a phase and operation that `types.StateOf` resolves to no
state of the machine fails the run before the first tick, because no pass
would drive it.

A Migrate pin resumes from its `status.migrations` record, so it needs one
in `initial.migrations` (`{uuid, instance, surgeIndex, fromNode, reason,
phase, startedAt, allocatedAt}`; a record with a surge index reads
`SurgePending` and allocated at its start, one without reads `Accepted`).
A seeded gang's PodGroups are announced by the first pass, as for any
gang whose members already stand, and a pod seeded `terminating: true` is
held behind the driver's finalizer the way `pod.terminating` leaves it.

The driver seeds the shape and nothing else: the pods a seeded step
implies are the scenario's to declare, and a row whose pods contradict it
is answered by the engine in the trace, not by the loader. The
`*-resumed-from-status` scenarios start one family each mid-operation —
surge, in-place, recreate, gang surge, migrate, restart and scale-down
delete — and run it to settle; `surge-resumed-without-strategy-pin` seeds
the shape of a surge row persisted without a pinned strategy while the
desired strategy has moved on. Most other scenarios start from an
empty cluster and walk, which puts the create path in every golden.

## Pod age

Every pod the driver admits — created by the engine or seeded by
`initial.pods` — is stamped with the driver clock's reading as its
`creationTimestamp`, because the apiserver stamps one and the fake client
does not. The stuck-pod escalation measures a wedged pod's dwell from that
stamp and treats a pod without one as never stuck, so a scenario that wants
the fast escalation has to age the pod: either advance the clock before the
waiting reason lands (`T-create-stuck`) or use `timer.stuckPodGrace`
afterwards (`T-create-stuckgrace`). A ControllerRevision the engine mints
gets its creation time the same way: the engine reads the target
revision's creation time to place a failure record before or after the
revision being rolled, and a revision without one would hold every fresh
set behind the record of a set an older revision lost.

## Terminating pods, and the one whose kubelet is gone

The driver holds every deleted pod as a Terminating object, and records the
instant the delete landed on the **injected** clock: the fake client stamps
a deletion timestamp off the wall clock, which no deadline the engine
measures can be compared against. The recorded instant is the request time
plus the grace the pod is owed, as the apiserver computes it; a scenario that
names no `terminationGracePeriodSeconds` is therefore overdue from the
instant of the request.

`initial.spec.terminationGracePeriodSeconds` gives the pod template a grace.
A pod deleted with no grace named then shows that grace, and a deletion time
that far ahead: the instant its kubelet would send SIGKILL. A delete that
names a grace shows the named one. `config.gangRestartGrace` is
`lifecycle.gangRestartGracePeriod`, the grace a rebuild gives the old pods of
a multi-pod Instance; unset, each old pod keeps its own. The walks named
`gang-*-leader-gone-*` use both: a gang of a leader and three workers with a
grace of 480 s is taken down, the leader's pod is gone 5 s later, and
`TestAGangTakenDownWaitsForItsWorkers` reads how long the engine then waits
for the workers.

`spec.leaderGoneGracePeriod` is the replica's `lifecycle.leaderGoneGracePeriod`,
the grace left to the workers of a multi-pod Instance that are still Terminating
once its leader pod has gone. The driver answers one more delete of a
Terminating pod as the apiserver does. A delete that names a shorter grace
moves the pod's deletion time to the first request plus the new grace, and the
pod shows the new grace. When that time has passed already, the deletion time
is the instant of the request and the pod shows a grace of 1 s. The delete's
trace line then ends in
`deletionTime=<before>→<after>`. A delete that names no grace, or one no
shorter, changes nothing. No kubelet runs here, so the walk's own
`pod.deleted` still says when a worker stops: the walks named
`gang-*-on-the-leader-gone-grace` have it stop 30 s after the pass that
shortened its grace, as a kubelet counts a shortened grace from the instant
it learns of it.

The walk `gang-recreate-push-leader-gone-after-60s-workers-get-about-2s` has the
leader go 60 s after the delete, later than the 30 s. The driver then shows a
grace of 1 s on each worker, and the walk has the workers stop 2 s later. The
walks named `gang-move-leader-gone-*` move a gang to another node while a second
move waits, with one move allowed at a time and with the chart's three.
`TestAGangMoveReadsAShortenedWorkerOnItsKubeletsCount` reads that
the second move starts once the first has completed, with no warning on
either.

Ordinarily the object is held by the driver's finalizer, which is the
scenario's own hand releasing it (`pod.deleted`). `pod.stuckTerminating` is
the other way a pod stays: the kubelet behind it is gone, so the pod carries
its deletion timestamp with **no** finalizer on it and nothing will ever
remove it. That distinction is the whole of the force-delete predicate — a
Terminating pod that still carries a finalizer classifies as
`foreign-finalizers` and is only ever reported, never force-deleted.

Such a pod leaves the fake apiserver on exactly two events: the scenario's
own `pod.deleted`, or a delete with `gracePeriodSeconds: 0`, which is the
escalation's. A graceful delete on it changes nothing, as it changes nothing
on a real cluster where the object is already on its way out. A grace-zero
delete removes any pod at once, Terminating or not: the apiserver does not
wait for a kubelet on it, and the driver's finalizer, which stands in for
that kubelet, does not survive it.

The escalation's other half is node-death evidence. The fake cluster holds
no Node until a scenario names one, so a pod the scenario has scheduled
(`pod.scheduled`) classifies as `node-gone`; `pod.nodeLost` writes the
other two forms (see **Nodes**). The engine's own Node reading, which
removes a pod bound to a missing Node ahead of every pass
whatever the policy says, is answered from the scenario instead: a node is
present until the scenario deletes it (see **Nodes**).

## Nodes

`pod.nodeLost[<form>]` is the node under a bound pod dying, in the three
forms the force-delete evidence tells apart. `NodeGone` deletes the Node
object, if the cluster holds one, and records the node as missing for the
engine's Node reading (`types.NodePresence`): from the next pass the pods
bound to it are read as gone by both pod views and by the publication,
removed with grace zero ahead of the verbs (`PodForceDeleted`), and
rebuilt by the paths that answer a missing pod. Because the cluster holds
no Node a scenario did not name, that reading treats every other node as
present, so a pod scheduled onto a never-named node is `node-gone` for the
force-delete policy and present for the engine's own reading until a
`NodeGone` names its node; a node written again (`UnreachableTaint`,
`NodeNotReady`) is present again. `UnreachableTaint` writes the Node with
the `node.kubernetes.io/unreachable` taint stamped `TimeAdded` now and
`NodeReady` Unknown; `NodeNotReady` writes it with `NodeReady` False
transitioned now. Those are the instants the evidence ages from, so
`timer.forceDelete[nodeUnreachable]` resolves the earliest of them plus
`config.forceDelete.nodeUnreachableThreshold` over the nodes the pods are
bound to. The last two forms set the pod's existing `Ready` condition to
False. The node controller keeps its reason and the last container statuses.
An unbound pod has no node to lose and fails the run.

`node.recovered: {node: worker-a}` stages the kubelet's Ready report and
the node controller's removal of the unreachable and not-ready taints.
The node name still works if the original pod is already terminating.
The kubelet sets the heartbeat and transition times to the walk's clock.
If Ready is already True and an outage taint remains, only the taint clears.
The event needs an existing Node showing the outage. A cordon and other
taints survive. Stage each pod's readiness or completed deletion and its
endpoint membership when those changes reach the API.

`node.uncordoned: {node: worker-a}` reopens a cordoned node for placement.
Its taints and kubelet status stay as observed.

## Scheduling gates

`pod.schedulingGated` is a queue admission holding a pod: the pod carries
a scheduling gate, stays Pending and reports `PodScheduled=False` with
the scheduler's `SchedulingGated` reason, which is the object the
engine's admission predicate reads. `pod.admitted` takes every gate and
that report off and leaves the pod to the scheduler, whose verdict is a
separate observation (`pod.scheduled` or `pod.unschedulable`). A real
cluster stamps the gate on admission; the driver writes it onto the
created pod after the fact. A bound pod cannot be gated and an ungated pod
cannot be admitted; either fails the run.

## Room: what a walk declares, and what a test counts again

The driver holds no cluster and no room. A pod is bound when a scenario
says `pod.scheduled` and refused when it says `pod.unschedulable`. The
driver checks neither word: a pod that was refused can be staged Ready,
and the run passes.

Take two gangs of a leader and one worker on a cluster with room for
three gangs, which is six pods. Version 2 is pushed. The first new gang
is placed. The old gang leaves, and a competing gang of two pods takes
the room it freed. The second new gang finds no node until the
competitor is removed. A walk stages that by hand, and a word staged by
hand can be wrong.

So a walk whose story is "there is no room for the new pod" declares its
room in `room/<walk>.yaml`, and `TestDeclaredRoomIsRecountedFromThePods`
counts the room again from the pods on every tick.

```yaml
scenario: two-gangs-surge-first-gang-placed-second-finds-no-room
room:
  places: 6            # optional number
  gang: whole          # optional word
  others:
    - who: a competing gang of 2 pods
      takes: 2         # a number of places, or the word all
      from: 6          # the tick it arrives on; 0 when it stands as the walk starts
      until: 11        # the tick it leaves on; left out, it stays to the end
```

- `places` is how many pods the lane can hold at once. One place holds
  one pod. The service's pods and the others' shares count together. For
  a service of gangs it is the most gangs that may stand at once, times the pods of
  one gang. Name it only when the count is what leaves the new pod no
  room. Leave the key out when a taint or closed nodes hold the pod and
  some node keeps spare room, even when fillers stand on the others.
- `gang: whole` says that the scheduler places a gang whole or not at
  all. Left out, pods are placed one by one.
- `others` lists everything that takes room and is not the service. `who`
  names it in words. `takes` is a number of places, or `all`: no place
  is free while it stands, whatever the service gives up meanwhile. A
  taint on every node takes `all`. `from` and `until` are the ticks it
  arrives and leaves on.

A declaration needs `places`, or an other that takes `all`, or both.
Unknown keys fail the test, and so does a file that names no walk of the
lane.

Declare what holds the pod, not a number that gives the same answer on
one walk. Take a walk that taints every node and fills every node but
the one a preempted pod leaves. The taint is what holds the new pod, so
the walk declares the taint and no number. A count of four places would
leave the pod no room on that walk too. A driver that read it would seat
the pod in any place a second pod frees, and a cluster would not.

Inside one tick the order is fixed. The others that leave go first. Then
the pods that the tick places take their places. Then the others that
arrive come. So a pod may take freed room on the tick an other leaves,
and a pod placed on the tick an other arrives was placed before it.

The count reads each tick after its events and its pass. A pod holds a
place from the tick it carries a node until it is gone. A pod being
deleted still holds its place, and a pod in a terminal phase holds none.
The lane lets a walk leave a placing unsaid. A pod with no word of the
scheduler that reports Running or Ready is therefore taken as placed on
that tick, and it needs a free place like any other.

The test fails a walk for each of these, and prints the class in front:

- `placed-with-no-room`: a pod is staged placed on a tick with no free
  place.
- `ready-with-no-room`: a pod with no word of the scheduler reports
  Running or Ready on a tick with no free place.
- `runs-after-no-node`: a pod whose last word is "no node" reports
  Running or Ready, keeps its serving gate or stands in the endpoints.
- `serves-with-no-place`: a pod with no place and no word keeps a
  serving gate or stands in the endpoints.
- `no-room-and-no-word`: a pod has no place and no room on a second
  tick, and the walk stages no `pod.unschedulable` on it. A walk can
  stage the word no earlier than the tick after the pass that created
  the pod, and a cluster's scheduler answers within a second. So one
  tick is all a pod gets, whatever time the walk's clock puts before
  the next. A scheduler answers the pods of one gang one after another,
  and a walk may give each answer its own tick. So a tick on which
  another pod of the same Instance first hears "no node" is not
  charged to a pod still to hear.
- `waits-beside-a-free-place`: a pod stands without a place on a third
  tick while a place is free. A scheduling gate on the pod is a reason,
  and such a pod is not charged.
- `others-take-room-that-is-not-free`: an other arrives and its share is
  not free.
- `gang-placed-in-part`: under `gang: whole`, some members take places
  while the rest of the gang has no room.
- `room-holds-nothing`: no pod ever waits for room and a declared number
  of places is never used up, so the declaration is too wide to hold
  anything.

The ticks of `no-room-and-no-word` and of `waits-beside-a-free-place`
are counted over the pod's whole life. Room that opens or closes between
two such ticks clears nothing.

The test logs what it counted on each declared walk. Its controls are in
`room_controls_test.go`. One declared walk is
broken in five ways: a pod reports Ready with no room, a pod is staged
placed with no room, the room comes back a tick later than the walk uses
it, a refused gang reports Ready with no placing at all, and a waiting
gang is never told "no node". The driver runs all five without a
complaint, and the count must name the tick, the class and the pod of
each. Staged ticks hold each rule apart from any recording.

The test replays each declared walk by itself and reads no golden, so it
runs on a walk before the walk is recorded:

```sh
go test ./tests/rolloutspec/replay/ -count=1 -run '^TestDeclaredRoomIsRecountedFromThePods$' -v
```

The form holds what a driver would need to answer "placed" or "no node"
by itself: the places, the others with their ticks, and how a gang is
placed. Four things are left to that driver. The form does not say which
pod is seated first when several wait and fewer places come free: the
test accepts any order, and a driver needs a rule. A declaration with no
`places` sets no limit, so every waiting pod has room unless an other
takes `all`. The form names no node, and a driver must name one for each
pod it places. The form cannot say that an other takes a place a pod
holds: a walk about a preemption stages that loss by hand.

## Readiness regression

`pod.containersNotReady` is a running pod's readiness regressing: the
kubelet drops `ContainersReady`, folds that into `Ready`, and reports the
containers not ready while they keep running. It is an observation about
a pod that was ContainersReady, so a pod that never was fails the run.

`pod.runningNotReady` is a pod that runs but has not become Ready within
the stuck-pod grace: phase Running, every container Running and not
ready, `ContainersReady` and `Ready` both False under the kubelet's
`ContainersNotReady` reason and its message naming the containers, while
the serving gate stays whatever the controller last wrote. The grace is
part of the event, so it needs `config.stuckPodGrace` and a `slack`, and
it moves the clock onto the end of the pod's readiness grace, read as the
engine reads it (`evidence.WaitingEpisodeStart` plus the grace), plus the
slack. A pod that served transitions out of readiness now; one that never
reported ContainersReady has held it since its creation, so its grace has
run already and the clock stays. A pod merely unready, still inside the
grace, is `pod.containersNotReady`.

## Kubelet admission rejection

`pod.admissionRejected[<reason>]` is the node refusing a scheduled pod:
the pod goes Failed with the refusal as its pod-level `status.reason`,
`message:` as the kubelet's message, and no container ever runs.
`UnexpectedAdmissionError` is the reason itself; `OutOfResource` stands
for the kubelet's `OutOf<resource>` family and names the resource through
`resource:`, so `resource: nvidia.com/gpu` reads as `OutOfnvidia.com/gpu`,
the spelling the engine's predicate recognizes. Only a bound pod can be
refused by its node, so an unscheduled one fails the run.

Use `pod.refusalStatus[<reason>]` when a client patches a bound pod's
status directly. The event writes the phase (`Failed`), reason and message.
The container report and readiness conditions keep their last values. A
kubelet sending its own terminal status clears readiness. Use
`NodeAffinity`, `UnexpectedAdmissionError`, `OutOfResource` with `resource:`,
or `Evicted`. An optional `uid:` checks the pod's UID before the write.

For a pair of 12 prefill pods and 8 decode pods, this Instance walk drives
the prefill side. Pod 11 still serves version 1 when the refusal arrives.
The kubelet reports its container stopped on the next tick.

```yaml
- tick: 3
  events:
    - pod.refusalStatus[NodeAffinity]:
        pod: {index: 11}
        uid: pod-uid-12
        message: "Pod was rejected: the kubelet refused to admit the pod (NodeAffinity); written by the scenario"
- tick: 4
  events:
    - pod.phaseTerminal[Failed]: {pod: {index: 11}}
```

Put both events in one tick if the kubelet stops the container before OME
reads the refusal. A refusal written after the stop also keeps the recorded
exit. Stage the stop while the original UID still holds the name.

For an in-place push, a node can refuse a new-version pod before it reports
Ready. Stage the refusal after OME changes that pod's revision under the
same UID. With 12 Instances and a 10% unavailability budget, OME can patch
pods 0 and 1 on tick 4. Evicting pod 1 on tick 5 exercises that first batch.
A refusal during the inputs of tick 4 precedes the controller's patch.

## A pod reappearing under a new UID

`pod.uidRotated` is a pod of the same name reappearing under a new UID:
the object the engine observed is gone and an identical one — same
labels and template, fresh, unscheduled, Pending — stands where it was.
The watch would see a delete and an add, so the expectations balance,
and a delete the engine pinned to the old UID matches nothing.

## Eviction

`pod.evicted` is the kubelet evicting a bound pod under node pressure:
the pod goes Failed with the `Evicted` reason and `message:` as the
kubelet's message, its containers killed. An eviction through the
Eviction API is a graceful delete and is staged as `pod.terminating`
instead; only a node evicts under pressure, so an unbound pod fails the
run.

## The runner container

When OME patches an existing pod's runner image, stage `pod.imageRestarted`
on that pod. For example, a runtime edit can update 24 prefill pods in
eight batches of three. These are the reports for the first pod in a batch.
Stage the other two pods' reports at the same times.

```yaml
- tick: 6
  events:
    - pod.imageRestarted: {pod: {index: 0}}
- tick: 7
  events:
    - clock.advance: 15s
    - pod.containersReady[source]: {pod: {index: 0}, runningFor: 15s, observeReadinessGates: true}
- tick: 8
  events:
    - pod.ready[source]: {pod: {index: 0}}
```

OME chooses the pods, closes their serving gates and patches their images
after their endpoints drain. The restart needs that patch on the same UID.
It records the old process's exit, starts the runner at the event's time
and clears readiness. The reported image comes from the patched runner spec.
An optional `image` supplies the name the kubelet reports. Later readiness
reports keep that name. An optional `uid` checks the identity the author saw.
The probe report checks the elapsed 15 seconds against the runner's start.
After OME opens the serving gate, report PodReady and return the endpoint
to rotation. The walk `prefill-image-restarts-in-batches-of-three` shows
all eight batches.

With `initial.spec.ports`, the service controller publishes a routed Service
for each observed revision. A surge waits for the new pod to join that Service
before OME takes the old pod out of rotation.

`initial.spec.containerName` names the single container the template
renders; it defaults to `main`. The restart trigger reads
restart evidence off the runner container alone and identifies it by the
name production renders it under, so a scenario driving
`pod.containerRestart` has to render that name
(`T-ready-restart-crash`). `pod.containerRestart` bumps the container's
restart count, files the previous run's termination on `lastState` and
starts the current run at the clock's reading — the kubelet's in-place
restart, where the pod keeps its UID and stays Running and the only
evidence is on the container status. The last exit keeps the previous
run's start and the time it ended. A runner that resumes from a wait
keeps the exit already on record.
`pod.containersReady` accepts `runningFor` when a startup probe first
passes. For example, `runningFor: 15s` dates the run 15 seconds before
the observation. The start must fall within the pod's lifetime and agree
with any start the walk already reported.

`pod.image: {pod: {index: 3, runner: leader}, image: example.com/runner:broken}`
changes the image of one live pod. Its revision label and the desired template
keep their values. The last kubelet status still describes the previous run.
For a runner that starts and crashes, stage `pod.containerRestart` for each
restart, then `pod.waiting[CrashLoopBackOff]`. Stage `endpoint.rotationOut[source]`
when the pod leaves rotation. With no restart or last exit on record,
`pod.waiting[ImagePullBackOff]` alone turns a running pod Pending. That
does not reproduce a failed image pull on a pod that was already running.

To restore the image, write its original value with the original pod's `uid`.
Use `pod-uid-<n>`, counting from 1 in creation order. The trace displays
these UIDs as `uid#N`. The driver refuses a write whose UID names a replaced
pod. It also refuses a pod being deleted or in phase Failed or Succeeded.
Revision checks still compare OME's last image on the written pod and
every other field they normally read.

`pod.waiting[<reason>]` puts the container into a kubelet waiting reason and
turns both Ready conditions False. The pod's phase follows the container's
own record. With a restart on record (a restart count above zero, or a last
exit) the pod stays Running, as a kubelet reports a runner between two
runs. With none the pod is Pending, as a kubelet reports a runner that has
not started yet. Supply `reason: Error` to record the running process
exiting on this tick, or omit it to keep the last observed exit.
`reason: StartError` records a failed start directly. For example,
when the image lacks the requested executable, the runtime reports exit
128 and a start time of Unix zero. A later failed start on the same pod
increments its restart count. An ordinary exit defaults to code 1.
A runner that traps TERM during its startup wait exits 0.
Give `pod.waiting` both `reason: Completed` and `exitCode: 0` for this exit.
On `pod.containerRestart`, put the reason in `message`. To observe the next
run during startup, stage `pod.containersNotReady` on the same tick.
`exitMessage` carries the runtime's
diagnostic and `message` carries the kubelet's waiting message. An exit
needs a declared container. An ordinary process exit also needs a running
process.

`initial.spec.env` renders the container's environment. It is part of the
pod template and therefore of the revision, and unlike the image it is not
a diff the in-place strategies may converge on, which is what makes an
`InPlaceOnly` rejection reachable.

## Apiserver refusals

`api.quotaDenied`, `api.invalid`, `api.notFound`, `api.alreadyExists`,
`api.throttled[TooManyRequests|ServiceUnavailable]` and
`api.namespaceTerminating` arm an apiserver refusal for the engine's next
matching write (`verb`, `resource`, `count`); a write the scenario itself
stages never consumes one. The verb defaults to the write the refusal is
the natural answer to — `create` for a quota, validation, already-exists,
shed or terminating-namespace refusal, `delete` for not found. A shed
refusal carries the `retryAfter:` the scenario names, if any, which is
what the engine's pacing reads. The two answers that state a fact about
the cluster make it true as they are given: behind a not-found answer the
pod the write addressed leaves the apiserver, and behind an already-exists
answer the pod the engine rendered lands as the earlier writer's object,
observed like any create, so the next read finds exactly what the answer
said.

A quota that stands for the whole run is `initial.quota: {pods: N}`: a
namespace ResourceQuota on the pod count, enforced the way admission
enforces one. Every pod standing in the cluster counts against it, a
terminating one included and an ended one not; a create past it is refused
in the apiserver's words; and the engine reads it where it reads a real one,
with the pods charged written into its status before each read (`quota pods
used=4 hard=7` in the trace). The pods a scenario seeds or stages are the
driver's own hand and are never refused.

`api.conflict` is the one refusal with a retry behind it. On the owner
status — its default resource, the one the row store stands in for — it
answers the `write:`-th status write of the next pass with a 409, `count`
attempts in a row, and the store does what the adapter's
`RetryOnConflict` does: every refused attempt is traced as
`status conflict write=N attempt=A/B`, the batch is re-applied against a
fresh snapshot, and the budget exhausted hands the conflict to the engine
with nothing committed. A conflict armed for a write the pass never
reaches fails the run. On any other resource it is an ordinary refusal of
the engine's next matching write, `update` by default.

`api.admissionUnavailable` is the apiserver failing closed on a write an
admission webhook must see because it cannot call the webhook: every
matching write of the engine (`verb` and `resource`, `create` of `pods`
by default) is answered with the InternalError a real apiserver returns,
`failed calling webhook` and the webhook's name in its text, which is
what the engine's classifier reads. With no `count:` the outage stands
until `api.admissionRestored` clears it; with one it refuses that many
writes and clears itself. Deletes and status writes pass, as they do on a
cluster whose pod webhook intercepts creates alone. `api.admissionRestored`
with no outage standing fails the run.

## Spec events

`initial.spec` is the driver's mutable owner spec and a spec event is a
field write on it; every tick rebuilds the plan and the target revision
from what it says.

- `replica.scale: {to: 3}` writes the replica's `/scale` subresource.
  The stored replica gets the requested count and its generation advances
  if the count changed. The write leaves status and pods as the last pass
  published them. The next pass plans at the new count. Zero is a valid
  request. The lane runs without a placement policy that permits zero, so
  the planner keeps one Instance. The table's `spec.replicasUp` and
  `spec.replicasDown` events use the same write.
- `spec.revision` edits the pod template: `image:` rewrites the container
  image (the in-place-eligible diff), `env:` rewrites its environment (a
  diff the in-place strategies refuse), `requests:` rewrites its resource
  requests (such a diff too), `annotations:` rewrites the pod
  template's annotations with ones the hasher reads as intent (a diff an
  in-place step patches without replacing a container). `readinessProbe:`
  sets the single runner's probe or a gang leader's probe. For 2 prefill
  gangs of 1 leader and 3 workers, this push gives each replacement leader
  the failing probe and leaves the workers' probes alone.

  ```yaml
  - spec.revision:
      annotations: {release: v2}
      readinessProbe: {exec: {command: ["false"]}, periodSeconds: 2, failureThreshold: 2}
  ```

  The replica receives both fields in one generation. Omit the probe to keep
  it, or use `readinessProbe: null` to clear it. Set
  `initial.spec.workerReadinessProbe` to the workers' effective probe. Stage the service's rollout
  group on the service lane. A revision edit needs at least one template field.
  `renderedFrom: runtime` says the template
  moved because the runtime the replica names (`spec.runtimeRef`) was
  edited: the replica renders the new template with no write of its own
  spec, so the owner's generation stands (the fake owner starts at 0 and a
  spec write moves it to 1). Without it the edit is a write of the spec
  and the generation moves.
  For example, eight engines can start on one image. Set
  `spec.revision: {annotations: {example.com/rev: v2}}` to roll one engine
  onto version 2. This map replaces the template annotations, so include
  every key the new template keeps. While the canary holds seven engines
  on version 1, OME rebuilds a crashed one without the version 2 key.
  For a strategy change during the push, keep the runner image unchanged.
  Give a running pod a readiness probe if the walk makes that probe fail.
  Assign each new pod a node and report healthy containers. Once OME opens
  its serving gate, report the pod Ready and then add its endpoint.
- `spec.pairingProtocol: {protocol: pair-v2}` stages the service's admitted
  edit when it reaches this replica. Choose the side with
  `initial.spec.component` (the default is `engine`) and seed the
  old token with `initial.spec.pairingProtocol`. Use `protocol: null` to clear it.
  Both revisions can run the same image. Each pod carries its revision's
  token until OME replaces it or patches it in place. Returning to an
  earlier template reuses its revision. An optional
  `annotations: {engine: {stage: next}}` patches this component's runner
  templates in the same write. A null value removes an annotation.
  A router receives its own annotations and keeps its protocol empty.
  A service edit naming an encoder can keep or clear the existing protocol.
  This lane reads annotations for the selected component. An unchanged
  local projection keeps its resource version. The service lane submits
  the service write even when its token and annotations stay the same.
  Use that lane for service membership, admission and pairing decisions,
  or to observe the parent generation and template hash on a replica.
- `spec.annotationOnly` rewrites the pod template's `labels:` and
  `annotations:` (`initial.spec.podLabels` / `podAnnotations` seed them)
  with an edit the revision hasher derives rather than reads as intent —
  a queue label, a placement marker — so the target revision stands. The
  hasher is the judge: an edit that moves the hash is a template change
  and fails the load, because the table spells that edit `spec.revision`.
- `spec.teardown[deleted]` begins owner deletion. From that pass on the
  planned index set reads as empty, so every Instance is a scale-down
  extra and nothing else runs. The `ownerRotated` variant — an owner
  replaced under a new UID — is not modelled and fails the run rather than
  quietly reading as an ordinary deletion.
- `spec.migrateRequest` records an operator migration request on the owner
  (`{instance, fromNode, reason, uuid}`; an unnamed request is numbered).
  That record is the only thing the migrate pass reads, so recording it is
  the whole of consuming the request annotation. It needs
  `config.migrationAudit`, without which the engine holds every request.
- `spec.rollbackTarget[set]` rolls back to a stored revision. Pass its
  ControllerRevision name in `image:`, or its image if exactly one stored
  revision uses it. An unknown or ambiguous reference fails the walk.
  Replacement pods use the stored protocol and template annotations and
  keep the queue from the current spec. The replica keeps reporting the
  revision of its current spec. `[clear]` resumes rolling toward it.
- `spec.partition` rewrites `rollingUpdate.partition` to `to:`, the user's
  own hold that keeps the Instances below it on their revision
  (`initial.spec.partition` seeds it). With `canary: true` it rewrites the
  partition a canary step projects on the Component instead
  (`initial.spec.canaryPartition` seeds it), which the engine reads ahead
  of the user's. The partition is outside the revision payload, so the
  edit retargets nothing; what it changes is which rows the next update
  pass may select and, under a step, that an Instance which has run no
  revision is built on the step's stable side.
- `spec.strategy` rewrites `lifecycle.updateStrategy`: `strategy:` is the
  new type, `maxSurge:` and `maxUnavailable:` the new rollingUpdate
  budgets, spelled as the owner spec spells them (a count or a percent),
  and an edit names any of the three. Neither is part of the revision
  payload, so the edit retargets nothing. An attempt already open keeps
  the type it opened under; a budget is read by every pass that selects
  a start, so the attempts open at the edit finish as they are and the
  next starts fill the new budget beside them, which is what a budget
  edit landed against a roll in flight shows.
- `spec.gangWidth[grow|shrink]` rewrites `to:` as the per-Instance worker
  count. The width is outside the revision payload, so the expected pod
  set moves at an unchanged target hash.
- `spec.policyTuning[<knob>]` rewrites one lifecycle knob to `value:`,
  spelled as the owner spec spells it: `restartPolicy`, `migrationPolicy`
  (the migration mode), `instanceReadyTimeout` (a duration),
  `minReadySeconds` (a count of seconds) and `markNotReady` (a boolean).
  No knob feeds the revision payload, so the edit retargets nothing; what
  it changes is the next decision that reads the knob, which is what a
  scenario lands against a roll in flight.

A runtime edit reaches an Instance one of two ways, and the table spells
both `spec.revision`: a replica the service projects gets the merged
template as a write of its spec, the same event as a push of the service
(the service lane under `tests/rolloutspec/isvcreplay` stages the runtime
side: the watch, `autoSync`, the recorded revision and a refused edit); a
replica that names a runtime itself renders from it, which
`renderedFrom: runtime` stages. A runtime edit the admission webhook
refuses reaches no replica at all: the pass that follows it is
`ctrl.resync`.

`initial.spec.workers` makes the Component multi-pod: one `leader` Runner
and a `worker` Runner of that size, which is the unit a gang is scheduled
in. Most multi-pod scenarios also set `topologyKey` and `schedulerName`,
which keeps the two advisory gang Warnings out of their traces so each
scenario records only what it is about. `gang-advisory-warnings` is the
one that declares neither, and it is where those two Warnings are locked.

## Config events

`config.changed[<knob>]` rewrites one operator-configuration knob between
two passes, which is what the adapter's short-lived ConfigMap cache turns
an operator edit into: the very next pass reads the new value. The
argument is the knob's whole new value — `{config: {stuckPodGrace: 1m}}`
— so a group left empty clears the knob, and a field outside the named
knob fails the load, because the variant says which knob changed. The
knobs are `updateRetry`, `stuckPodGrace`, `forceDelete`,
`teardownDeadline`, `scaleDownInterval` (`scaleDownRequeueInterval`),
`autoMigrateBudget`, `audit` (`migrationAudit`) and `requeue` (both
cadences). `gangScheduleTimeout` and `retryBlockHistoryLimit` are refused
by name: the driver carries neither the PodGroup schedule clamp nor the
adapter's RetryBlock history prune, so there is nothing for the edit to
change.

## Controller events

`ctrl.crash` is the manager process restarting. The cluster and the
owner status are durable and stay as they are; what the restarted engine
loses is the expectations cache, the one thing it keeps in memory between
passes. The driver drops it, so the next pass reads every pending create
and delete as satisfied and re-derives each row's step from status and
the pods alone. A scenario places it between a pass that issued a write
and the observation that would confirm it (`surge-abandon-resumed`).

`ctrl.crash: {leaseWait: 60s}` is the same restart with the time it
costs: the new manager holds the leader Lease only once the stopped one's
lease has run out, so its first pass runs that much later. The driver
moves the clock by `leaseWait` inside the event, and the pass of that
tick is the new manager's first; every deadline the engine keeps in
status (an operation deadline, a retry wait, an availability window)
runs through the wait, as it does in a cluster. The value is the
operator's leader-election lease duration, which the scenario names;
without it the new manager holds the Lease at once and the clock does
not move. Events staged before `ctrl.crash` in the same tick happen
before the old manager stops, events after it are what the new manager's
first list finds. The `manager-restart-<strategy>-<moment>` scenarios
restart the manager at
each moment of a three-Instance roll: idle, settling (the new pod exists
and is not Ready), rotating (the old pod is leaving the serving gate),
draining (the old pod is deleted and still Terminating), the last
Instance, a held attempt and a partition. Each golden shows the new
manager creating, deleting and patching nothing a second time.

The `six-instances-in-place-two-at-a-time-the-manager-restarted-*`
scenarios run the restart at a budget of two. Six Instances roll in place
two at a time, and the manager restarts right after the two serving gates
went off, between the transition record and the patch, once both pods are
patched, at the first new pod, twice in a row, with a pod read one tick
behind, and with the new manager's first start refused by the apiserver.
`TestRestartInPlaceBudgetProbe` records beside each golden, in
`golden/<scenario>.gates`, who holds the budget's two slots after every
pass and the budget's answer to one more start. After every restart with
two slots held the third start is denied; in the refused-start walk one
slot stays free and no serving gate is off without an open roll in
status.

The `manager-restart-*` scenarios that follow put the restart under a
fault, a repair, a move, a pause and a scale-down, and each names what
the new manager's first pass reads back and where that reading lives.
Under a crash loop: inside the start grace (`-crash-loop-inside-the-grace`,
the grace is the pod's age, so the Lease wait uses it up and the first
pass opens the repair), with the repair's delete issued
(`-crash-loop-repair-open`, no second delete), and with the repair
stopped and waiting for its retry (`-crash-loop-repair-waits-for-its-retry`,
the due time is the row's failure time plus the schedule's wait, so two
minutes are still left after the restart and nothing starts early). Under
an image that cannot be pulled, at the first create and at a push
(`-create-cannot-pull-then-fixed`, `-push-cannot-pull-held-then-fixed`):
the hold is a retry record, the new manager starts no attempt and counts
no second failure, and the corrected image rolls. Under a pod with no
node (`-scale-up-instance-cannot-be-placed`): the placement wait's start
is on the row, the restart in the fourteenth minute changes nothing, and
the end the grace writes is the cluster's, charged to no retry record, so
the next pass rebuilds the pod and a fresh wait begins. Under a move:
requested while the Instance is still created
(`-move-requested-while-the-instance-is-created`, the record waits and is
admitted at the promote), in flight (`-move-in-flight`, no second
replacement), and stopped with its deadline running out during the Lease
wait (`-held-move-deadline-elapses-during-the-lease-wait`, the first pass
closes the move and restores the source). Under a pause of the Component
and its repairs with a retry coming due
(`-under-a-pause-while-a-repair-waits-for-its-retry`, nothing starts until
the unpause, which starts the repair at once). During a scale-down wave
(`-scale-down-wave-between-the-drain-and-the-delete`, the pod already on
its way out is not deleted again) and with a surge replacement Ready but
not yet routed (`-surge-replacement-ready-not-yet-routed`, the drain step
waits for the endpoints and writes no gate again).

What the restart does not model: the work queue's timers (every tick is a
pass, so a pass the stopped manager had scheduled and the new one does
not is invisible), and the window between a write the stopped manager
issued and the apiserver accepting it (the fake apiserver is synchronous,
so a write is either on the cluster or never made).

`ctrl.staleRead` is the informer lagging one event behind the apiserver
for one pass. The engine holds two readers — the cached client and the
live reader (`Deps.Client` and `Deps.APIReader`) — and the driver hands
it exactly that pair: during a stale pass every read through the cached
client is served from a copy of the cluster taken at the end of the
previous tick, every write through it goes to the apiserver, and the live
reader stays current. The adapter's own cached read, the deadline park
step, lags with it. The snapshot copies every kind
the fake cluster holds, so whatever the engine chooses to read through
its cache is stale; what it reads live is not. In this engine that line
falls almost entirely between pods and everything else: the update pass,
the create pass's existing-pod list, the hold pass, the escalation pass,
the force-delete sweep and the planning screens read pods from the cache,
while EndpointSlices, ControllerRevisions, PodGroups, Nodes and the audit
ledger are only ever read live, and every destructive read of pods goes
live too. A scenario names the event on the tick whose pass should lag
(`surge-stale-cache-replacement-ready`); the driver copies the cluster at
the end of every tick only for a scenario that names it.

## Gangs

Two gangs with one leader and one worker each give the lane four pods to
inspect. Reading K checks each live pod's required hostname affinity on
every tick. One worker that excludes a hostname makes the walk fail K.
Reading J checks the parent service's shared audit ConfigMap on every tick. One
`AutoRecover` entry counts even after OME releases the node for reuse.
A missing ConfigMap has empty history. A failed read or malformed history
leaves the walk without a clean J reading. A walk reads K and J for the
one component it replays, at the times, replica count, gang width and
rollout budget it stages.

`initial.spec.gangScheduling` advertises the scheduler-plugins PodGroup CRD
as installed. The driver then runs the same PodGroup pass the adapter runs
ahead of the dispatcher: one observation of the owner's groups, a group
announced for every multi-pod Instance in the plan before any of its
members is created, the classification of each group recorded into
`input.Gangs`, and the inline surge prerequisite the gang-surge op reaches
back through. PodGroup creates and deletes appear in the trace by name, so
a golden shows the announce-before-pods ordering; the group's spec does
not.

`gang.podGroup[<state>]` writes what a group says onto the object itself,
so the classification the engine reads is the one it derives:
`Terminating` (deleted behind a finalizer), `Deleted`, `OwnershipConflict`
(the controller reference rewritten to another owner) and `PhaseFailed`.
The `Unschedulable` and `ScheduleTimeout` variants have no writer: whether
a gang can be PLACED never reaches the engine through the PodGroup — it
arrives on the member pods' `PodScheduled=False/Unschedulable`
conditions, which `pod.unschedulable` already writes.

A gang scenario also sets `schedulerName`, for the same reason it sets
`topologyKey`: a gang announced for pods that name no gang-aware scheduler
draws a once-per-process Warning, and a one-shot cannot be in a golden.

## Timer events

A deterministic driver can only express a timer as a clock move, so every
`timer.*` event resolves the deadline it is named for out of the state the
engine itself carries and moves the clock onto it, plus the `slack` the
scenario names. The slack is required: how far past a deadline an
observation lands is a property of the walk, not a default the driver may
invent. A deadline already behind the clock records `already-elapsed` and
moves nothing.

| event | deadline it resolves |
|---|---|
| `timer.operationDeadline` | the earliest in-flight `Operation.Deadline` |
| `timer.minReady` | the earliest instant a Ready pod of the Component becomes Available: its `Ready` condition's transition plus the plan's `minReadySeconds`, read through `podreadiness.IsPodAvailable`, over the pods not yet Available and not being deleted |
| `timer.expectationsTTL` | the earliest instant the engine's expectation cache stops waiting for a pod create or delete it issued but never saw land; the cache keeps its time-to-live to itself, so the driver asks its own `Satisfied` reader which Instances it still waits on and at which pass instant plus the time-to-live it stops |
| `timer.stuckPodGrace` | the earliest `pod.creationTimestamp + config.stuckPodGrace` over the pods holding a terminal waiting reason |
| `timer.retryAt` | the earliest `retryBlocks[].nextRetryAt` |
| `timer.repairRetry` | the earliest `lastFailure.time` plus the `config.updateRetry` delay for the next attempt, over the Restarts parked at Failed |
| `timer.migrationDeadline` | the earliest `Deadline` over the non-terminal migration records |
| `timer.forceDelete[overdueSlack]` | the earliest `pod.deletionTimestamp + config.forceDelete.overdueSlack` over the Terminating pods |
| `timer.forceDelete[nodeUnreachable]` | the earliest unreachable-taint `TimeAdded` or `NodeReady` transition plus `config.forceDelete.nodeUnreachableThreshold` over the nodes the pods are bound to |
| `timer.teardownDeadline` | the owner's deletion instant (`spec.teardown`) plus `config.teardownDeadline` |

Because the deadline is read rather than written, a scenario states no
duration that config already fixes: `T-create-stuckgrace` sets
`config.stuckPodGrace` once, `T-failed-retry` never restates the backoff its
`config.updateRetry` policy computed, and the migrate scenarios never restate
the `instanceReadyTimeout` the migration record's deadline was minted from. An event fired with nothing to
resolve — no in-flight deadline, no wedged pod, no due block — fails the
run rather than silently doing nothing.

## The teardown deadline

The owner's teardown deadline is decided in the IR adapter's teardown
pass, ahead of the dispatch into `workload.Reconcile`, and the driver
stands in for exactly that check, in the adapter's order: when a deleted
owner (`spec.teardown`) has held its finalizer past
`config.teardownDeadline`, the tick lists the Component's pods through
the adapter's own live-list function, records the adapter's
`TeardownDeadlineExceeded` Warning with their count, then lifts the
finalizer. The release is the owner object leaving the apiserver with
everything it carried, and the trace shows what went: `row=N remove …`
for every row, rendered in the state it left from, `retryblock … remove`
for every retry block, and `owner deleted rows=N` closing the delete. No
pass runs. The tick still reaches the observer, with the removals as its
commits and no row left, so the arrows gate and the trace floor read each
row's move into Empty off the trace. Every later tick records `owner
gone; nothing reconciles` and reaches the observer with no row and no
commit, which is the late observation the boundary and after cells
describe. The surviving pods stay where they are: the fake apiserver runs
no background GC. An unconfigured deadline holds strictly, so
`timer.teardownDeadline` fails the run rather than inventing one, and the
owner's deletion instant is the clock's reading when `spec.teardown`
first applies (a later `spec.teardown` is the deletion observed again and
moves nothing), so a deadline that elapsed before the controller ever
observed the deletion is staged by naming both in one tick. The arrows that fire
on the deadline stay adapter-lane: a scenario here cites their cells, and
the Go tests in the adapter package keep the arrows.

## Trace format

```
tick=3 note the pod template changes, so the rollout surges a replacement
tick=3 apply spec.revision image=registry.example.com/runtime:v2 generation=1 now=t+0s
tick=3 gate consult strategy=SurgeThenDrain surge=0 unavail=0 verdict=allow
tick=3 row=0 write incarnation=1 phase=Updating runningRevision=svc-a-engine-882059bb targetRevision=svc-a-engine-6f8b1e6c readySince=t+0s op=op#2{type=Update step=Surge target=svc-a-engine-6f8b1e6c strategy=SurgeThenDrain started=t+0s lastProgressAt=t+0s deadline=t+30m0s} precondition=ok
tick=3 event Normal RecreateUpdateStarted OMENative component=engine instance=0 surge to revision svc-a-engine-6f8b1e6c (newOrdinal=1)
tick=3 pod create name=svc-a-engine-0-default-1 revision=6f8b1e6c incarnation=1 ordinal=1
tick=3 hold cleared
tick=3 pass result=after:5s
```

Three rules hold the format together:

1. **A write prints the whole row, never a diff.** Every committed write
   renders the row's full projected state after the write, in one fixed
   field order, so the first write and the twentieth read the same and a
   line can be understood without folding the ones above it into it. An
   absent value prints as `nil`. The order is `incarnation`, `phase`,
   `runningRevision`, `targetRevision`, `activeOrdinal`, the pod counters,
   `readySince`, `op{...}`, `conditions`, `lastFailure`; the first three,
   `readySince` and `op` are always present, the rest appear when the row
   carries them. A mutation that did not commit has no state to report,
   so its line carries the attempt and the verdict alone
   (`row=0 write no-op precondition=no-change`).
2. **A tick's `note:` is a trace line.** The scenario writes the note, the
   driver copies it into the trace at that tick as `tick=N note <text>`,
   and it is compared like any other golden line — so a walk that stops
   reading as its notes describe fails.
3. **Identities print as the engine sees them.** ControllerRevision names
   and revision hashes are printed verbatim. Only what nothing in the
   scenario names is normalized: operation ids to `op#N` and object UIDs
   to `uid#N`, both in first-appearance order, because the engine and the
   apiserver mint them at random and a golden cannot carry a value that
   differs between runs. Instants render as `t+<duration>` from the
   scenario start, including timestamps embedded in event messages. Pod
   names are already deterministic and are printed verbatim. Anything
   else that varies between runs is a determinism defect, reported rather
   than normalized away.

Line kinds: `note`, `apply` (a scenario event staged), `row` (one buffered
status mutation with its precondition verdict), `retryblock`,
`status conflict` (a status write the apiserver refused with a 409, by
its ordinal in the pass and the retry attempt), `event` (a Kubernetes
event), `pod` / `podgroup` (create / patch / delete, including a
rejected or failed one), the callback lines (`gate consult`, `hold`,
`warn`, `condition`, `migration`), and `pass result=` closing every tick.

A `pod create` line carries `image=` only when the created pod does not
run the image the spec currently renders: a pod rebuilt from a stored
revision after the template moved. The revision label says which revision
the engine stamped; the image says which template it rendered, and the
two must name the same revision.

A row write after the `pass result=` line of a tick is the adapter's
deadline park/rearm step, which runs after the dispatcher on every
reconcile (and, when paused, once before it as well).

## Endpoints: which Service a pod is published in

The engine reads two endpoint views, and the driver writes both.

The **per-revision routed Service** (`<owner>-<component>-rev-<hash>`) is
what the drain gate, the in-rotation gate and the source-rotation report
read: a pod is resolved to it by its revision-hash label, and a gang
worker has none because workers serve no customer traffic. The
**Component headless Service** is what the status aggregate counts
available pods from. A pod in rotation holds an endpoint in both, and a
rotation write sweeps it out of every Service that does not publish it
— an in-place roll rewrites the revision label, which moves the pod to a
different routed Service.

The Service-list reader derives each version's list from the pods of the
walk's own component, the value of `initial.spec.component` the replay
builds the walk's pods from. One example: the walk
`pairing-two-grouped-decoder-protocol-change` rolls 2 decoder pods over
12 ticks. The runner declares its serving port. Each replacement gets a
node before it reports Ready. On tick 4 the new pod enters its version's
Service. On tick 5 the old pod leaves its Service. The second pair does
the same on ticks 9 and 10.

This is why a drain is a real gate in a replay: a source is deleted only
once the scenario has taken it out of the routed Service, and a source
dropped from that Service while its surge replacement is still coming up
produces the `SourceUnrouted` hold (`source-unrouted-midsurge`). A drain
the per-Component budget withholds is reported the way the adapter
reports it: the driver hands the engine the drain-hold sink, so the
`hold` line names the Instance the roll waits on
(`held-crash-policy-flip-fix-after-rebuild`). A walk that omits runner
ports stages only the revision's EndpointSlices. Until its first slice
appears, the engine sees no traffic path for that revision. With a
declared port, the Service exists while it waits for its first endpoint.

## The gate answers

The replay runs one Component, so the other side of a prefill/decode pair
is not here to be read. Its state arrives as the gates' answers.
`gate.deny[Pairing]` names a pod the other side still pairs with
and the reason the gate would give (`message:`), and from then on every
drain question that names the pod is held under the Pairing gate;
`gate.allow` names the pod again once the other side can pair without it.
`gate.deny[Ratio]`, `gate.deny[Sequential]`, `gate.deny[Budget]` and
`gate.deny[Held]` supply the group's answer when a rollout asks to start
an Instance. Give the reason in `message` and omit `pod`. Use `Held`
when a peer has exhausted its retries. If three prefills still serve the
old revision, a fourth waits as an empty slot named in the hold.
`gate.allow` with no pod releases the stop, and the fourth prefill can
start. A batch or budget wait allows the scale-up to proceed.
A start the engine exempts from the consult, a
rebuild of an Instance the serving count already leaves out, never meets
the staged hold, and the golden shows no consult for it
(`ready-gang-short-of-member-surges-while-the-gate-holds-every-start`).
The driver wires the drain gate only once a scenario has staged a verdict,
so a scenario that stages none runs with no gate. Each consult
is a `gate consult drain pods=[...] verdict=...` line, so a golden shows
which pods the engine asked about before taking them out of rotation, and
which it took out without asking. The plan gate's and the retry record's
answers are the engine's own and cannot be staged; with no start-time
answer staged the update gate admits every fresh start unless the
scenario supplies a group budget or a tick's ordered answers.

### Admission after each start

With 6 prefill pods, a component can allow 3 extra pods while a 25% group
budget allows 2. Set `initial.config.groupMaxSurge: "25%"`. After the
first start, 1 row shows a surge and the pass has already admitted 1.
Another start would count as 3, so it waits. The next pass sees the same
row and has admitted 0. It may start the second pod before the first is Ready.

For a decision that also depends on the other component, copy the service
gate's answers for that pass into the tick's `startConsults`. Give one
entry for each request, including repeated refusals. `sourceIndex` names
a row running the revision the request leaves. `surge` and `unavailable`
count starts in this pass. `updateRows` lists, in ascending order, the
rows with an Update operation for the target when the gate was asked.
Omitted counts and rows mean zero and an empty list.

For example, if 2 rebuild requests reach the gate and only the first passes,
the tick can record both answers.

```yaml
startConsults:
  - {sourceIndex: 0, strategy: RecreatePod, allow: true}
  - sourceIndex: 1
    strategy: RecreatePod
    unavailable: 1
    updateRows: [0]
    gate: Ratio
    reason: engine batch 6 waits for decoder batch 5 to serve (4 of 5 serving)
```

Copy the reason from the production gate for the service's counts and
budgets. An unexpected request, a missing request or different rows fail
the walk. An empty list expects zero requests on that tick.

## The group unavailability budget

`config.groupMaxUnavailable` (an integer or a percent, resolved against
the replica count) makes the update gate answer as a rollout group's
unavailability gate does: a drain-first start is denied while the
Instances the published counters do not count as serving (an Instance
counts as serving only when every desired pod does), plus the starts the
pass already opened, plus this one, exceed the budget, with the group
gate's own reason text. A surge start is never held by it. The consult is
traced with its verdict, so a golden shows which start the group budget
held and which one opened without being asked
(`ready-gang-short-of-member-rolls-under-group-budget`), and that a gang missing a worker can rebuild
while the healthy gangs keep serving under a budget of one
(`ready-gang-short-of-member-rebuilt-beside-an-open-recreate-with-no-gate-asked`).

## Design notes

Each note says what the replay does at a point where the engine or
determinism settles the choice, and why. They are the ones to review.

1. **`arrows:` is a list, separate from the scenario name.** A walk
   normally drives several arrows on the way to the one it is written for
   (the surge scenario drives three), and the arrow-coverage join needs
   all of them. A scenario name starting with `T-` is checked against
   `transitions.yaml`; a free name — a hold that drives no transition —
   is not, and cites cells instead.
2. **Revisions render as the names the engine sees, not as placeholders.**
   The driver mints real ControllerRevisions through the production
   hasher, so a golden carries the content hash the engine computed. A
   hashing change therefore rewrites every golden, which is the honest
   report: the names the engine passes around really did change.
3. **A row line is the whole row, and non-committing mutations are
   recorded too.** `row=0 write no-op precondition=no-change` is an
   attempted write the engine made that turned out to change nothing —
   engine behavior, and a line a refactor can move.
4. **A tick's `apply` line comes with the clock reading.** A walk is much
   easier to read when the observation and the instant it happened at are
   in the trace.
5. **Pod deletion is two observations, not one.** The driver stamps a
   finalizer on every pod, so the engine's delete leaves a Terminating
   object and the scenario's `pod.deleted` is what removes it. That is the
   real sequence, and it is what lets a scenario hold a pod in Terminating.
   `pod.stuckTerminating` is the second hold, the one with no finalizer
   behind it (see **Terminating pods** above).
6. **A walk can advance the clock, restore a Node or change one pod's image between Instance observations.**
   `clock.advance`, `node.recovered` and `pod.image` stage those changes.
   The table's `timer.operationDeadline` advances to the earliest open
   deadline plus the slack the walk specifies.
7. **The driver assigns pod UIDs.** The fake client assigns none and the
   engine refuses to delete a pod without an observed UID. They are numbered
   in creation order and normalized to `uid#N`.
8. **Expectations are confirmed by the driver, not by an informer.** A pod
   create is observed as soon as the object exists; a delete is observed
   when the object leaves the apiserver, whether the scenario's
   `pod.deleted` took it out or the force-delete sweep did.
9. **The deadline park/rearm step and the published pod counters are
   modelled, the rest of the aggregate pass is not.** The adapter parks
   every in-flight deadline before the dispatcher when paused, and parks or
   rearms admission-held deadlines after it on every reconcile; the driver
   does both. The adapter also runs its status publication after the pass,
   which counts the pod set the pass started from onto each row; the driver
   runs the same publisher (`workload.ComponentObservation.
   TakeInlineV1Publication`, fed the rows the pass left, the headless
   Service's rotation and the availability window from the plan's
   `minReadySeconds` and the clock after the pass) and hands the engine the
   `PodCount`, `ServingPodCount` and `AvailablePodCount` it wrote on every
   row of the next pass, without rendering them. A counter is therefore the
   number the adapter would persist, read one pass behind the pods, which
   is how the migration tail's availability gate sees it: the pass after
   the one that first counts the surge available is the one that passes
   it. The other counters it writes (`ReadyPodCount`, `ScheduledPodCount`,
   `Admitted`, `NodesOccupied`), the phase it projects and the conditions
   are outside the inputs to the next pass. The trace shows the stored phase.
   `ComponentObservation.TakeInlineV1Publication` sets the phase a cluster client sees.
   A walk reads that phase from `TickView.PublishedPhases`.
   For example, the source gang can publish `Ready` while it serves and keeps a failed replacement attempt.
10. **An event may carry only the arguments it declares.** The parser
    rejects anything else, so a mistyped argument fails the load instead
    of silently doing nothing, and `timer.operationDeadline` requires its
    slack rather than defaulting to one the driver invented.
11. **A row line carries no published counter.** The publication's
    counters are handed to a pass on the rows it reads and never stored:
    every row write starts from the stored row, so a trace line, which
    renders a write, shows one only when a stamp copies it into the row,
    and none does. `ReadyPodCount`, `ScheduledPodCount` and
    `NodesOccupied` are not handed to a pass at all, and the workload
    package's removable-field audit forbids reading them anywhere but
    the publication path.
12. **The teardown deadline is a driver stand-in, not the adapter's
    code.** The check is a few lines the adapter runs ahead of its
    dispatch — deletion instant plus deadline, the live pod list, a
    Warning, the finalizer lifted — and the driver mirrors them in that
    order rather than importing the adapter, which the workload tree
    never does. The pod list is the adapter's own function. The Warning's
    reason is pinned to the adapter's constant by a test; its message is
    the driver's own wording. The finalizer release is the store's purge,
    which records every row and retry block leaving where the apiserver
    would delete them with the object. The ledger close, the TPU slice
    release and the metrics series the adapter also drops are not
    modelled.

## What is not modelled yet

Walks can stage the following events:
`pod.scheduled`, `pod.containersReady`, `pod.containersNotReady`,
`pod.ready`, `pod.servingOn/Off`,
`pod.terminating`, `pod.stuckTerminating`, `pod.deleted`, `pod.uidRotated`,
`pod.phaseTerminal`, `pod.admissionRejected`, `pod.refusalStatus`, `pod.evicted`, `pod.nodeLost`,
`node.recovered`, `pod.waiting`,
`pod.unschedulable`, `pod.schedulingGated`, `pod.admitted`,
`pod.containerRestart`, `pod.runningNotReady`, `endpoint.rotationIn/Out`, `api.quotaDenied`,
`api.invalid`, `api.notFound`, `api.alreadyExists`, `api.throttled`,
`api.namespaceTerminating`, `api.conflict`, `api.admissionUnavailable`,
`api.admissionRestored`, `spec.revision`, `spec.pairingProtocol`,
`spec.annotationOnly`,
`spec.replicasUp/Down`,
`spec.pauseTrue/pauseFreeze/unpause`, `spec.strategy`, `spec.teardown`,
`spec.migrateRequest`, `spec.rollbackTarget`, `spec.gangWidth`, `spec.partition`,
`config.changed` (every knob but `gangScheduleTimeout` and
`retryBlockHistoryLimit`), `gang.podGroup`,
`timer.operationDeadline`, `timer.minReady`, `timer.expectationsTTL`,
`timer.stuckPodGrace`, `timer.retryAt`,
`timer.repairRetry`, `timer.migrationDeadline`, `timer.forceDelete`,
`timer.teardownDeadline`, `ctrl.crash`, `ctrl.staleRead`,
`gate.deny[Pairing]`, `gate.deny[Ratio]`, `gate.deny[Sequential]`,
`gate.deny[Budget]`, `gate.allow`,
and `clock.advance`. A scenario naming any other declared event fails to load
with that as the reason, so the gap is always visible rather than silent.

The driver holds no room. It never refuses to place a pod, and it does not
keep a refused pod from reporting Ready. A walk about scheduling room
declares its room beside the scenarios, and a test counts it again (see
**Room** above).


## Mutation check

The lock is only worth its runtime if a behavior change fails a golden.
The procedure:

1. Edit one predicate in the engine to the wrong constant answer.
2. `go test ./tests/rolloutspec/replay/ -count=1 -run TestReplayMatchesGolden -v`
   and record every scenario that fails.
3. `git checkout` the file. Nothing here is committed mutated.

Recorded result, over 118 scenarios:

| mutation | goldens failed |
|---|---|
| `isSurgeOwnedStatus` → `false` (`ops/update.go`) | 1: `surge-resumed-without-strategy-pin` |
| `isSurgeOwnedStatus` → `false` **and** `effectiveUpdateStrategy`'s pin dropped (`ops/update.go`) | 2: `strategy-edit-midsurge`, `surge-resumed-without-strategy-pin` |
| `supersedes` → `false` (`types/externalhold.go`) | 3: `hold-pause-then-quota`, `hold-pause-then-unrouted`, `hold-pause-then-unschedulable` |
| `supersedes` → `true` | 4: `hold-pause-then-quota`, `hold-pause-then-unrouted`, `hold-quota-then-pause`, `hold-unschedulable-then-pause` |
| the first-writer-wins guard in `MarkExternalHold` removed | the same 4 |
| `schedulerHoldWritable` → `true` (`unschedulable.go`) | none |
| that guard removed **and** `schedulerHoldWritable` → `true` | 6: `hold-gang-then-unschedulable`, `hold-nodeunknown-then-unschedulable`, `hold-pause-then-quota`, `hold-pause-then-unrouted`, `hold-quota-then-pause`, `hold-unschedulable-then-pause` |
| that guard removed **and** `gangHoldWritable` / `nodeUnknownHoldWritable` → `true` | 6: `hold-pause-then-quota`, `hold-pause-then-unrouted`, `hold-quota-then-pause`, `hold-unschedulable-then-gang`, `hold-unschedulable-then-nodeunknown`, `hold-unschedulable-then-pause` |
| `MarkExternalHold` never marking (the control) | 13: the 10 `hold-*` scenarios plus `quota-hold-parks-deadline`, `source-unrouted-midsurge`, `surge-force-clock` |

Three things to read off it.

**The surge guards are redundant for every row this build writes.**
Flipping `isSurgeOwnedStatus` alone moves no golden recorded from an
empty cluster, because `effectiveUpdateStrategy` already pins the
mechanism from `Operation.Strategy`, which every row this build writes
carries.
`isSurgeOwnedStatus` is load-bearing only for a surge row persisted
*without* a pinned strategy, a shape an older build wrote, which no walk
from an empty cluster produces. `surge-resumed-without-strategy-pin`
seeds exactly that row beside a desired strategy of RecreatePod, so the
guard is locked on its own: with `isSurgeOwnedStatus` alone flipped, that
scenario drains the source for a rebuild instead of finishing the surge.
With both disabled, `strategy-edit-midsurge` fails as well — it locks that
a strategy edit does not derail an attempt already in flight.

**Hold precedence is locked by the `hold-*` scenarios.** Each one puts a
second authority on a row that already carries a token, which is the only
situation the precedence rules decide, and records the token after every
authority arrives and after every one clears. Inverting `supersedes` in
either direction, or dropping the first-writer-wins guard, fails a
golden. The pairs and what wins:

| row already holds | authority that arrives | outcome | scenario |
|---|---|---|---|
| `Paused` | `SourceUnrouted` | takes the row (the one ordered pair) | `hold-pause-then-unrouted` |
| `SourceUnrouted` | `Paused` | refused; the surge keeps it | `hold-unrouted-then-pause` |
| `Paused` | `QuotaExceeded` | takes the row | `hold-pause-then-quota` |
| `QuotaExceeded` | `Paused` | refused; quota keeps it | `hold-quota-then-pause` |
| `Unschedulable` | `Paused` | refused; the scheduler keeps it | `hold-unschedulable-then-pause` |
| `Paused` | `Unschedulable` | takes the row | `hold-pause-then-unschedulable` |
| `PodGroupTerminating` | `Unschedulable` | refused; the gang keeps it | `hold-gang-then-unschedulable` |
| `Unschedulable` | `PodGroupTerminating` | refused; the scheduler keeps it | `hold-unschedulable-then-gang` |
| `NodeUnknown` | `Unschedulable` | refused; the recovery keeps it | `hold-nodeunknown-then-unschedulable` |
| `Unschedulable` | `NodeUnknown` | refused; the scheduler keeps it | `hold-unschedulable-then-nodeunknown` |

Every one of them also records the release order — the incumbent's
authority reports its wait over and the other takes the row, in the same
pass where the two writers are ordered that way and on the next pass
where they are not.

**The per-authority eligibility rules are redundant with the shared
guard, the same way the surge guards are.** `schedulerHoldWritable`,
`gangHoldWritable` and `nodeUnknownHoldWritable` each refuse an operation
parked on another token, which is what `MarkExternalHold`'s
first-writer-wins guard already decides; flipping one alone changes no
golden, and it takes the pair to move one. The two rules are not the same
rule — the writable ones also refuse a `Delete`, and each names the
operator pause as its one exception, without which `supersedes` could
never fire for them — but no row a scenario can build separates them.

A pause reaches that rule like any other incumbent, because the evidence
half of the end-of-pass bookkeeping runs on a paused Component while the
repair half stays suspended: the scheduler, the gang arm and the name
recovery go on recording and releasing their holds under a pause, and a
fact they report takes the row from it in the pass they report it.
`hold-pause-then-unschedulable` records the scheduler taking a paused row
and the unpause changing nothing on it; `hold-unschedulable-then-pause`
records the mirror, a placed pod releasing the scheduler's token while
the pause is still on.

One pair the engine cannot be made to contend on, recorded as such:

- **`Paused` and `NodeUnknown`.** The recovery writes its hold from the
  Create pass, and a `Create` is not an operation the pause holds
  (`pauseHeldOperation`), so the two are never on the same row. The one
  shape that could put them there — a repair continuation finishing its
  step under a frozen pause — is one the scenario format cannot stage.

## Unlocked paths

What the goldens do NOT record, so a reader knows the lock's edges. Each
is a real surface of `workload.Reconcile` that this driver either does not
reach or does not observe.

Callbacks and deps left unwired:

- `FinalizeInstanceResources` — per-Instance resource teardown.
- `Deps.RenderHook` — production wires it unconditionally to inject peer
  env vars. In-place eligibility diffs on env, so this is the most
  consequential omission on the list.
- `ScaleUpPodBatchSize` / `ScaleDownPodBatchSize` / `RepairBatchSize` —
  left nil, so every pass is unbounded and the batch-budget branches
  never run.
- `AuthoritativePods` — no preloaded observation, so every destructive
  consumer takes the per-pass List path.

Effects the driver does not record:

- The trace records the migration status callbacks. Reading J reads the
  separate audit ConfigMap directly from the replay's API client.
- PodGroup detail. A PodGroup create or delete is traced by name; its
  spec (minMember, topology key, schedule timeout) is not.
- A PodGroup's collection FINISHING. `gang.podGroup[Terminating]` holds
  the object behind the driver's finalizer and `[Deleted]` issues a
  delete, which on an object already Terminating changes nothing — there
  is no `pod.deleted` equivalent for a group. So a `PodGroupTerminating`
  hold can be recorded and refused but never released, and the gang arm
  taking over from a cleared pod token is recorded from the other side
  (`hold-unschedulable-then-gang`) instead.

- The teardown pass itself. The driver stands in for the adapter's
  deadline check and release (see **The teardown deadline**), but not for
  the rest of that pass: the authoritative pod snapshot it hands the
  engine, the orphan PodGroup sweep, the headless Service delete, the
  ledger close, the TPU slice release and the strict-hold
  `TeardownBlocked` Warning. The arrows that fire on the deadline stay
  adapter-lane: the traces walk them, and the Go tests in the adapter
  package keep them.
- Timestamps on aggregate conditions and on `LastFailure`, because the
  engine stamps both from the wall clock (see Follow-ups).

- The gang-member-loss rebuild of a row below Ready. Outside
  `Phase=Failed` the trigger reads the row's published `PodCount` before
  it compares live pods against the expectation. The driver hands that
  count to every pass, so the trigger is within reach, but no scenario
  drives it from a row below Ready, and the table marks the two Pending
  restart arrows adapter-lane. The same trigger from a Failed row skips
  that check and is driven (`failed-restart`).

- The operator reset mailbox. `spec.resetInstances` is decided in the IR
  adapter, outside `workload.Reconcile`, and has no applier, so the reset
  arrow out of Failed is out of the replay lane. Adapter lane.

Reads, which are never traced at all: EndpointSlices, Services,
ControllerRevisions, and Nodes.

A rejection injected by a scenario is delivered synchronously rather than
racing a concurrent writer, and a status conflict is answered by the
store's own copy of the adapter's retry rather than by a second writer
whose change the retry would read. A stale read is staged per pass and
lags by exactly one tick; a cache that lags by more, or that lags for some
kinds and not others, is not modelled.

## Follow-ups

- A clock seam for `podreadiness` (`readiness.go:160,245`) and
  `ops/restart.go:501`, both of which read `metav1.Now()` directly. Until
  they take the injected clock, the trace deliberately omits the values
  they stamp (the serving condition's transition time, `LastFailure.Time`).
- Modelling `Deps.RenderHook`, which production wires unconditionally and
  which injects peer env vars. In-place eligibility diffs on env, so a
  hook that changed env would change in-place behavior; the driver leaves
  it nil because a faithful stand-in needs the coordination package the
  workload layer deliberately does not import.
