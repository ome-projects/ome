package replay_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// recordedStepsShown reads the named walk for a step or a hold that waits,
// with each tick's view handed to the watch as shown returns it.
func recordedStepsShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) stepsRead {
	t.Helper()
	var watch *stepWatch
	recordedWalkShown(t, name, shown, func(scenario *replay.Scenario) replay.TickObserver {
		watch = newStepWatch(scenario)
		return watch.observe
	})
	return watch.read
}

// deadlinePassedOnOneTick shows the watch one tick with the deadline of one
// Instance's operation a minute behind the clock. Every other tick is shown
// as the replay made it.
func deadlinePassedOnOneTick(tick int, instance int32) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick != tick {
			return view
		}
		rows := append([]types.InstanceStatus(nil), view.Rows...)
		for i := range rows {
			if op := rows[i].Operation; op != nil && rows[i].Index == instance {
				late := *op
				late.Deadline = metav1.NewTime(view.Now.Add(-time.Minute))
				rows[i].Operation = &late
			}
		}
		view.Rows = rows
		return view
	}
}

// stepRefusedOnOneTickAlone holds a control of "every tick" on a recorded
// walk. The walk passes as recorded. With one tick shown broken, as broken
// says in words, the count says exactly the one sentence refused.
func stepRefusedOnOneTickAlone(t *testing.T, walk string, shown func(view replay.TickView) replay.TickView, broken, refused string) {
	t.Helper()
	if says := recordedStepsShown(t, walk, asRecorded).says(); len(says) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(says, "\n"))
	}
	says := recordedStepsShown(t, walk, shown).says()
	if len(says) != 1 || says[0] != refused {
		t.Fatalf("with %s, the count must say exactly\n%s\nand it says:\n%s", broken, refused, strings.Join(says, "\n"))
	}
}

// TestAStepPastItsDeadlineOnOneTickIsRefusedAtThatTick is the control of
// "every tick". The walk is a plain roll of three Instances, one at a
// time. Instance 1 gets its replacement on tick 6 and gives up its old pod
// on ticks 7 and 8, and its deadline stays half an hour ahead throughout.
// On tick 7 alone the watch is shown that deadline a minute behind the
// clock. It must refuse tick 7 by its number and nothing else: a count
// read off the last tick finds no fault with this walk.
func TestAStepPastItsDeadlineOnOneTickIsRefusedAtThatTick(t *testing.T) {
	const walk = "surge-three-instances-max-surge-and-max-unavailable-twenty-five-percent"
	stepRefusedOnOneTickAlone(t, walk, deadlinePassedOnOneTick(7, 1), "the deadline of Instance 1 shown as passed on tick 7 alone",
		"tick 7: "+stepPastDeadline+": Instance 1 Update/SurgeDrain passed its deadline 1m0s ago, "+
			"and the status shows no waiting token on the row and no rollout hold")
}

// rowAsTheTickBeforeLeftIt shows the watch one tick with the row of one
// Instance as the tick before left it, as if the pass of that tick had
// done nothing to the row. Every other tick is shown as the replay made it.
func rowAsTheTickBeforeLeftIt(tick int, instance int32) func(view replay.TickView) replay.TickView {
	var before *types.InstanceStatus
	return func(view replay.TickView) replay.TickView {
		rows := append([]types.InstanceStatus(nil), view.Rows...)
		for i := range rows {
			switch {
			case rows[i].Index != instance:
			case view.Tick == tick && before != nil:
				rows[i] = *before
			default:
				row := rows[i]
				before = &row
			}
		}
		view.Rows = rows
		return view
	}
}

// owedRetryWalk is the walk whose clock runs 45 seconds past the time the
// retry schedule owes a repair its next attempt.
const owedRetryWalk = "failed-repair-retry-owed-forty-five-seconds-before-the-pass-runs"

// TestAnOwedRetryNotStartedOnOneTickIsRefusedAtThatTick is the control of
// the owed retry on a recorded walk. A repair is kept at Failed at tick 3,
// and the retry schedule owes its next attempt five minutes later. The
// pass of tick 5 runs 45 seconds after that time and starts the attempt.
// On tick 5 alone the watch is shown the row as tick 4 left it: Failed,
// under the spent attempt. It must refuse tick 5 by its number and nothing
// else.
func TestAnOwedRetryNotStartedOnOneTickIsRefusedAtThatTick(t *testing.T) {
	stepRefusedOnOneTickAlone(t, owedRetryWalk, rowAsTheTickBeforeLeftIt(5, 0), "the row of Instance 0 shown on tick 5 as tick 4 left it",
		"tick 5: "+stepRetryNeverCame+`: Instance 0 Restart/Drain is kept at Failed on "CrashLoopBackOff", `+
			"the retry schedule owed attempt 1 45s ago, and the row still stands under the same attempt")
}

// The staged pictures below hand the watch ticks built by hand, so each
// rule is read apart from any recording. Every picture starts its clock at
// waitStart and names the gap between two ticks.
var waitStart = time.Unix(0, 0)

// waitUpdating is the phase of a row under an Update.
const waitUpdating = types.InstancePhaseUpdating

// waitPodStanding is a pod that stands and runs.
func waitPodStanding(uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: k8stypes.UID(uid)}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
}

// waitPodLeaving is a pod with its delete in flight.
func waitPodLeaving(uid string) *corev1.Pod {
	pod := waitPodStanding(uid)
	deleted := metav1.NewTime(waitStart)
	pod.DeletionTimestamp = &deleted
	return pod
}

// waitPodEnded is a pod that reached a terminal phase and still stands.
func waitPodEnded(uid string) *corev1.Pod {
	pod := waitPodStanding(uid)
	pod.Status.Phase = corev1.PodFailed
	return pod
}

// stagedWait is one tick built by hand for the step watch.
type stagedWait struct {
	// after is how far the clock moved since the tick before.
	after time.Duration
	// rows are the rows after the pass, and pods the pods by Instance.
	rows []types.InstanceStatus
	pods map[int32][]*corev1.Pod
	// holds are the rollout holds the pass recorded, and blocks the retry
	// records.
	holds  []types.RolloutHold
	blocks []types.RetryBlock
	// paused says the owner is paused, and teardown that it is being deleted.
	paused, teardown bool
	// events are what the walk stages before the pass.
	events []replay.TimelineEvent
}

// waitTick is a tick with one Instance: its row in the phase, under the
// operation, and its pods.
func waitTick(after time.Duration, phase types.InstancePhase, op *types.InstanceOperation, pods ...*corev1.Pod) stagedWait {
	return stagedWait{after: after, rows: []types.InstanceStatus{stagedRow(0, phase, stagedOld, op)}, pods: map[int32][]*corev1.Pod{0: pods}}
}

// under is the tick with a rollout hold of the gate, for the reason.
func (s stagedWait) under(gate types.RolloutHoldGate, reason string) stagedWait {
	s.holds = []types.RolloutHold{{Gate: gate, Reason: reason, Target: stagedRevision(stagedNew)}}
	return s
}

// saying is the tick with the waiting token on its first row's operation.
func (s stagedWait) saying(token string) stagedWait {
	rows := append([]types.InstanceStatus(nil), s.rows...)
	op := *rows[0].Operation
	op.Waiting = token
	rows[0].Operation = &op
	s.rows = rows
	return s
}

// inPhase is the tick with its first row in the phase.
func (s stagedWait) inPhase(phase types.InstancePhase) stagedWait {
	rows := append([]types.InstanceStatus(nil), s.rows...)
	rows[0].Phase = phase
	s.rows = rows
	return s
}

// beside is the tick with those pods under the index, in place of any it
// had there.
func (s stagedWait) beside(index int32, pods ...*corev1.Pod) stagedWait {
	all := map[int32][]*corev1.Pod{}
	for at, list := range s.pods {
		all[at] = list
	}
	all[index] = pods
	s.pods = all
	return s
}

// andRow is the tick with one more row.
func (s stagedWait) andRow(row types.InstanceStatus) stagedWait {
	s.rows = append(append([]types.InstanceStatus(nil), s.rows...), row)
	return s
}

// retrying is the tick with those retry records.
func (s stagedWait) retrying(blocks ...types.RetryBlock) stagedWait {
	s.blocks = blocks
	return s
}

// staging is the tick with those events staged before its pass.
func (s stagedWait) staging(events []replay.TimelineEvent) stagedWait {
	s.events = events
	return s
}

// The ticks the pictures are built from. Each has one Instance moving from
// stagedOld to stagedNew under an Update at its Surge step.

// waitBare has a deadline an hour ahead and no pod.
func waitBare(after time.Duration) stagedWait {
	return waitTick(after, waitUpdating, stagedUpdate(time.Hour, ""))
}

// waitBounded has a deadline an hour ahead and one standing pod.
func waitBounded(after time.Duration) stagedWait {
	return waitTick(after, waitUpdating, stagedUpdate(time.Hour, ""), waitPodStanding("a"))
}

// waitOpen has no deadline and one standing pod.
func waitOpen(after time.Duration) stagedWait {
	return waitTick(after, waitUpdating, stagedUpdate(0, ""), waitPodStanding("a"))
}

// waitDraining has no deadline and one pod on its way out.
func waitDraining(after time.Duration) stagedWait {
	return waitTick(after, waitUpdating, stagedUpdate(0, ""), waitPodLeaving("a"))
}

// waitJoined has no deadline, one pod on its way out and one that stands.
func waitJoined(after time.Duration) stagedWait {
	return waitTick(after, waitUpdating, stagedUpdate(0, ""), waitPodLeaving("a"), waitPodStanding("b"))
}

// waitDue has a deadline ten minutes from the start and one standing pod.
func waitDue(after time.Duration) stagedWait {
	return waitTick(after, waitUpdating, stagedUpdate(10*time.Minute, ""), waitPodStanding("a"))
}

// waitReplacing builds its replacement under index 1, where those pods
// stand, and has a deadline an hour ahead.
func waitReplacing(pods ...*corev1.Pod) func(after time.Duration) stagedWait {
	return func(after time.Duration) stagedWait {
		op, spare := stagedUpdate(time.Hour, ""), int32(1)
		op.SurgeIndex = &spare
		return stagedWait{after: after, rows: []types.InstanceStatus{stagedRow(0, waitUpdating, stagedOld, op)}, pods: map[int32][]*corev1.Pod{1: pods}}
	}
}

// waitRestarting is a repair in flight: a Restart with no deadline and one
// pod on its way out.
func waitRestarting(after time.Duration) stagedWait {
	op := &types.InstanceOperation{ID: "op-1", Type: types.InstanceOperationRestart, Step: "Drain", StartedAt: metav1.NewTime(waitStart)}
	return waitTick(after, types.InstancePhaseRestarting, op, waitPodLeaving("a"))
}

// waitRepair is a repair kept at Failed after that many retries: a Restart
// whose failure, for the reason, is recorded at the start, and one
// standing pod.
func waitRepair(retries int32, reason string) func(after time.Duration) stagedWait {
	return func(after time.Duration) stagedWait {
		op := &types.InstanceOperation{
			ID: "op-1", Type: types.InstanceOperationRestart, Step: "Drain", RetryCount: retries, StartedAt: metav1.NewTime(waitStart),
		}
		row := stagedRow(0, types.InstancePhaseFailed, stagedOld, op)
		row.LastFailure = &types.InstanceTermination{Reason: reason, Time: metav1.NewTime(waitStart)}
		return stagedWait{after: after, rows: []types.InstanceStatus{row}, pods: map[int32][]*corev1.Pod{0: {waitPodStanding("a")}}}
	}
}

// waitSettled is one Ready Instance under no operation, with its pod.
func waitSettled(after time.Duration) stagedWait {
	return waitTick(after, types.InstancePhaseReady, nil, waitPodStanding("a"))
}

// waitOver is one tick per gap, each built the same way.
func waitOver(tick func(after time.Duration) stagedWait, gaps ...time.Duration) []stagedWait {
	out := make([]stagedWait, 0, len(gaps))
	for _, gap := range gaps {
		out = append(out, tick(gap))
	}
	return out
}

// waitAll is the ticks with each one changed the same way.
func waitAll(ticks []stagedWait, change func(stagedWait) stagedWait) []stagedWait {
	out := make([]stagedWait, 0, len(ticks))
	for _, tick := range ticks {
		out = append(out, change(tick))
	}
	return out
}

// The changes the pictures make to a tick.
func waitHeld(s stagedWait) stagedWait {
	return s.under(types.RolloutHoldGateHeld, "the version is held")
}
func waitSpent(s stagedWait) stagedWait {
	return s.under(types.RolloutHoldGateBudget, "the budget is spent")
}
func waitNamesThree(s stagedWait) stagedWait {
	return s.under(types.RolloutHoldGateHeld, "waits on Instance 3")
}
func waitForRetry(s stagedWait) stagedWait {
	return s.under(types.RolloutHoldGateRetryBlock, "waits for the retry").retrying(waitRetryDue(10 * time.Minute))
}
func waitPaused(s stagedWait) stagedWait   { s.paused = true; return s }
func waitTeardown(s stagedWait) stagedWait { s.teardown = true; return s }
func waitToken(s stagedWait) stagedWait    { return s.saying("Unschedulable") }

// waitRetryDue is a retry record of the new version between two attempts,
// its next attempt that far from the start.
func waitRetryDue(in time.Duration) types.RetryBlock {
	next := metav1.NewTime(waitStart.Add(in))
	return types.RetryBlock{TargetRevision: stagedRevision(stagedNew), State: types.RetryBlockBackoff, NextRetryAt: &next}
}

// waitRetry is a retry schedule of three attempts that waits one minute,
// then two, and never more than ten.
var waitRetry = &replay.RetrySpec{MaxAttempts: 3, InitialDelay: "1m", MaxDelay: "10m", Multiplier: 2}

// What the watch says of the staged step, kind by kind.
const (
	waitSaysNoPods     = "Instance 0 Update/Surge has had no pod standing and none leaving for %s, and its row names no wait"
	waitSaysNoDeadline = "Instance 0 Update/Surge has had no deadline for two ticks in a row, and the status shows no waiting token on the row and no rollout hold"
	waitSaysPast       = "Instance 0 Update/Surge passed its deadline 1m0s ago, and the status shows no waiting token on the row and no rollout hold"
	waitSaysOwed       = "Instance 0 Restart/Drain is kept at Failed on \"CrashLoopBackOff\", the retry schedule owed attempt %s 31s ago, " +
		"and the row still stands under the same attempt"
	waitSaysNoProgress = "Instance 0 %s has been open for %s with no pod of the Instance changing, against a window of %s, and its deadline is not ahead"
	waitSaysGone       = "the Held hold has named Instance 3, which has no row and no pod, for 15s: "
	waitSaysNoWayOut   = "the %s hold names no deadline ahead, and no pod, no row and no hold of the Component has changed for %s, against a window of 3m0s: %s"
)

// waitFilled fills the %s of a sentence in order.
func waitFilled(sentence string, parts ...string) string {
	for _, part := range parts {
		sentence = strings.Replace(sentence, "%s", part, 1)
	}
	return sentence
}

// stagedWaitPicture is one rule of the reading as a picture: the knobs,
// the ticks and what the watch must say, word for word. A picture that
// says something is a control.
type stagedWaitPicture struct {
	name string
	// kind is the kind of the reading the picture is about.
	kind string
	// timeout is the scenario's instanceReadyTimeout, and retry its retry
	// schedule.
	timeout string
	retry   *replay.RetrySpec
	ticks   []stagedWait
	refused []stepFinding
}

// stagedWaits are the rules of the reading, one picture each.
var stagedWaits = slices.Concat(stagedWaitsForPods, stagedWaitsForDeadlines, stagedWaitsForRetries, stagedWaitsForProgress, stagedWaitsForHolds)

// stagedWaitsForPods are the pictures of a row that holds an operation with
// no pod behind it.
var stagedWaitsForPods = []stagedWaitPicture{
	{
		name: "a row that holds an operation with no pod behind it for a minute is refused", kind: stepWithoutPods, timeout: stagedWindow,
		ticks:   waitOver(waitBare, 0, 61*time.Second),
		refused: []stepFinding{{2, stepWithoutPods, waitFilled(waitSaysNoPods, "1m1s")}},
	},
	{
		name: "the same row inside the minute is not read", kind: stepWithoutPods, timeout: stagedWindow,
		ticks: waitOver(waitBare, 0, 59*time.Second),
	},
	{
		name: "only the tick that ends the minute is refused, and by its number", kind: stepWithoutPods, timeout: stagedWindow,
		ticks:   waitOver(waitBare, 0, 30*time.Second, 30*time.Second, 30*time.Second),
		refused: []stepFinding{{3, stepWithoutPods, waitFilled(waitSaysNoPods, "1m0s")}},
	},
	{
		name: "a waiting token on the row names the wait for its pods", kind: stepWithoutPods, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitBare, 0, 61*time.Second), waitToken),
	},
	{
		name: "a pod on its way out stands behind the row", kind: stepWithoutPods, timeout: stagedWindow,
		ticks: waitOver(func(after time.Duration) stagedWait { return waitBare(after).beside(0, waitPodLeaving("a")) }, 0, 61*time.Second),
	},
	{
		name: "a pod that has ended stands behind nothing", kind: stepWithoutPods, timeout: stagedWindow,
		ticks:   waitOver(func(after time.Duration) stagedWait { return waitBare(after).beside(0, waitPodEnded("a")) }, 0, 61*time.Second),
		refused: []stepFinding{{2, stepWithoutPods, waitFilled(waitSaysNoPods, "1m1s")}},
	},
	{
		name: "the pods of the replacement stand behind the row", kind: stepWithoutPods, timeout: stagedWindow,
		ticks: waitOver(waitReplacing(waitPodStanding("r")), 0, 61*time.Second),
	},
	{
		name: "a replacement with no pod leaves the row with none", kind: stepWithoutPods, timeout: stagedWindow,
		ticks:   waitOver(waitReplacing(), 0, 61*time.Second),
		refused: []stepFinding{{2, stepWithoutPods, waitFilled(waitSaysNoPods, "1m1s")}},
	},
	{
		name: "a walk in teardown is not read", kind: stepWithoutPods, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitBare, 0, 61*time.Second), waitTeardown),
	},
}

// stagedWaitsForDeadlines are the pictures of a step with no deadline, and
// of a step past its deadline.
var stagedWaitsForDeadlines = []stagedWaitPicture{
	{
		name: "a step with no deadline and no reason is refused on its second tick in a row", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks:   waitOver(waitOpen, 0, time.Minute),
		refused: []stepFinding{{2, stepWithoutDeadline, waitSaysNoDeadline}},
	},
	{
		name: "the second such tick is the one refused, and by its number, whatever the last tick shows", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks:   []stagedWait{waitBounded(0), waitOpen(time.Minute), waitOpen(time.Minute), waitOpen(time.Minute).saying("QuotaExceeded")},
		refused: []stepFinding{{3, stepWithoutDeadline, waitSaysNoDeadline}},
	},
	{
		name: "one tick with no deadline is the pass that stops the clock, and the next pass writes the reason", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks: []stagedWait{waitOpen(0), waitOpen(time.Minute).saying("QuotaExceeded")},
	},
	{
		name: "a rollout hold names the wait of a step with no deadline", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitOpen, 0, time.Minute), waitHeld),
	},
	{
		name: "a Failed row names its wait by its phase", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitOpen, 0, time.Minute), func(s stagedWait) stagedWait { return s.inPhase(types.InstancePhaseFailed) }),
	},
	{
		name: "a pod of the Instance on its way out names the wait", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks: waitOver(waitDraining, 0, time.Minute),
	},
	{
		name: "a Component that runs no readiness clock is not asked for a deadline", kind: stepWithoutDeadline,
		ticks: waitOver(waitOpen, 0, time.Minute),
	},
	{
		name: "an Instance whose pods stood on a node the walk stopped is asked for its pods only", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks: []stagedWait{waitOpen(0).staging(stagedEventsUnder("pod.nodeLost", 0, 0)), waitOpen(time.Minute)},
	},
	{
		name: "while the owner is paused nothing is read", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitOpen, 0, time.Minute, time.Minute), waitPaused),
	},
	{
		name: "the two ticks in a row start once the pause is over", kind: stepWithoutDeadline, timeout: stagedWindow,
		ticks:   []stagedWait{waitPaused(waitOpen(0)), waitOpen(time.Minute), waitOpen(time.Minute)},
		refused: []stepFinding{{3, stepWithoutDeadline, waitSaysNoDeadline}},
	},
	{
		name: "a step past its deadline with no reason is refused at that tick, and by its number", kind: stepPastDeadline, timeout: "1h",
		ticks:   []stagedWait{waitDue(0), waitDue(9 * time.Minute), waitDue(2 * time.Minute), waitDue(time.Minute).saying("Unschedulable")},
		refused: []stepFinding{{3, stepPastDeadline, waitSaysPast}},
	},
	{
		name: "five seconds past the deadline nothing is owed yet", kind: stepPastDeadline, timeout: "1h",
		ticks: waitOver(waitDue, 0, 10*time.Minute+5*time.Second),
	},
	{
		name: "a waiting token names the wait of a step past its deadline", kind: stepPastDeadline, timeout: "1h",
		ticks: []stagedWait{waitDue(0), waitDue(11 * time.Minute).saying("Unschedulable")},
	},
	{
		name: "a rollout hold names the wait of a step past its deadline", kind: stepPastDeadline, timeout: "1h",
		ticks: []stagedWait{waitDue(0), waitHeld(waitDue(11 * time.Minute))},
	},
}

// stagedWaitsForRetries are the pictures of a repair kept at Failed and the
// retry its schedule owes.
var stagedWaitsForRetries = []stagedWaitPicture{
	{
		name: "a repair kept at Failed is refused thirty seconds past the retry it is owed", kind: stepRetryNeverCame, timeout: stagedWindow, retry: waitRetry,
		ticks:   waitOver(waitRepair(0, "CrashLoopBackOff"), 0, 90*time.Second, time.Second),
		refused: []stepFinding{{3, stepRetryNeverCame, waitFilled(waitSaysOwed, "1")}},
	},
	{
		name: "the second retry is owed after the schedule's longer wait", kind: stepRetryNeverCame, timeout: stagedWindow, retry: waitRetry,
		ticks:   waitOver(waitRepair(1, "CrashLoopBackOff"), 0, 150*time.Second, time.Second),
		refused: []stepFinding{{3, stepRetryNeverCame, waitFilled(waitSaysOwed, "2")}},
	},
	{
		name: "a failure the kubelet retries by itself owes nothing", kind: stepRetryNeverCame, timeout: stagedWindow, retry: waitRetry,
		ticks: waitOver(waitRepair(0, "ImagePullBackOff"), 0, 5*time.Minute),
	},
	{
		name: "a retry record that reads Held for the row's version owes nothing", kind: stepRetryNeverCame, timeout: stagedWindow, retry: waitRetry,
		ticks: waitAll(waitOver(waitRepair(0, "CrashLoopBackOff"), 0, 5*time.Minute), func(s stagedWait) stagedWait {
			return s.retrying(types.RetryBlock{TargetRevision: stagedRevision(stagedOld), State: types.RetryBlockHeld})
		}),
	},
	{
		name: "a budget already spent owes nothing", kind: stepRetryNeverCame, timeout: stagedWindow, retry: waitRetry,
		ticks: waitOver(waitRepair(3, "CrashLoopBackOff"), 0, 5*time.Minute),
	},
	{
		name: "a schedule with no first wait owes nothing", kind: stepRetryNeverCame, timeout: stagedWindow, retry: &replay.RetrySpec{MaxAttempts: 3},
		ticks: waitOver(waitRepair(0, "CrashLoopBackOff"), 0, 5*time.Minute),
	},
	{
		name: "a Component with no retry schedule owes nothing", kind: stepRetryNeverCame, timeout: stagedWindow,
		ticks: waitOver(waitRepair(0, "CrashLoopBackOff"), 0, 5*time.Minute),
	},
}

// stagedWaitsForProgress are the pictures of an attempt that outlives the
// readiness window with no pod changing.
var stagedWaitsForProgress = []stagedWaitPicture{
	{
		name: "an attempt that outlives the window with no pod changing is refused at that tick", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks:   waitOver(waitDraining, 0, 10*time.Minute, time.Second),
		refused: []stepFinding{{3, stepWithoutProgress, waitFilled(waitSaysNoProgress, "Update/Surge", "10m1s", "10m0s")}},
	},
	{
		name: "a pod that changes inside the window starts the clock again", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks: []stagedWait{waitDraining(0), waitJoined(9 * time.Minute), waitJoined(9 * time.Minute)},
	},
	{
		name: "a deadline still ahead bounds the attempt past the window", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks: waitOver(waitBounded, 0, 11*time.Minute),
	},
	{
		name: "a step past both its deadline and the window is refused for each", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks: waitOver(waitDue, 0, 11*time.Minute),
		refused: []stepFinding{
			{2, stepPastDeadline, waitSaysPast},
			{2, stepWithoutProgress, waitFilled(waitSaysNoProgress, "Update/Surge", "11m0s", "10m0s")},
		},
	},
	{
		name: "under a rollout hold the roll's own attempt is not asked for progress", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitDraining, 0, 11*time.Minute), waitHeld),
	},
	{
		name: "under a rollout hold a repair the hold does not name is still asked", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks:   waitAll(waitOver(waitRestarting, 0, 11*time.Minute), waitHeld),
		refused: []stepFinding{{2, stepWithoutProgress, waitFilled(waitSaysNoProgress, "Restart/Drain", "11m0s", "10m0s")}},
	},
	{
		name: "a repair the hold names is not asked", kind: stepWithoutProgress, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitRestarting, 0, 11*time.Minute), func(s stagedWait) stagedWait {
			return s.under(types.RolloutHoldGateHeld, "waits on Instance 0")
		}),
	},
	{
		name: "a Component that names no window gets nine minutes", kind: stepWithoutProgress,
		ticks:   waitOver(waitDraining, 0, 9*time.Minute, time.Second),
		refused: []stepFinding{{3, stepWithoutProgress, waitFilled(waitSaysNoProgress, "Update/Surge", "9m1s", "9m0s")}},
	},
}

// stagedWaitsForHolds are the pictures of a rollout hold: the Instances it
// names, and its way out.
var stagedWaitsForHolds = []stagedWaitPicture{
	{
		name: "a hold that names an Instance with no row and no pod for fifteen seconds is refused", kind: holdNamesGone, timeout: stagedWindow,
		ticks:   waitAll(waitOver(waitSettled, 0, 15*time.Second), waitNamesThree),
		refused: []stepFinding{{2, holdNamesGone, waitSaysGone + "waits on Instance 3"}},
	},
	{
		name: "inside fifteen seconds the hold owes nothing", kind: holdNamesGone, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 14*time.Second), waitNamesThree),
	},
	{
		name: "an Instance with a pod and no row is still there", kind: holdNamesGone, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 15*time.Second), func(s stagedWait) stagedWait {
			return waitNamesThree(s.beside(3, waitPodStanding("c")))
		}),
	},
	{
		name: "a hold that names several Instances is asked for each", kind: holdNamesGone, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 15*time.Second), func(s stagedWait) stagedWait {
			return s.under(types.RolloutHoldGateHeld, "waits on Instances 0, 3")
		}),
		refused: []stepFinding{{2, holdNamesGone, waitSaysGone + "waits on Instances 0, 3"}},
	},
	{
		name: "a hold on gate Budget with nothing moving past three minutes is refused once, at that tick", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks:   waitAll(waitOver(waitSettled, 0, 3*time.Minute, time.Second, time.Minute), waitSpent),
		refused: []stepFinding{{3, holdWithoutWayOut, waitFilled(waitSaysNoWayOut, "Budget", "3m1s", "the budget is spent")}},
	},
	{
		name: "a waiting token on a row is the hold's way out", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 4*time.Minute), func(s stagedWait) stagedWait {
			waiting := stagedRow(1, waitUpdating, stagedOld, stagedUpdate(time.Hour, "Unschedulable"))
			return waitSpent(s.andRow(waiting).beside(1, waitPodStanding("b")))
		}),
	},
	{
		name: "a retry record whose next attempt is ahead bounds a hold on gate RetryBlock", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 4*time.Minute), waitForRetry),
	},
	{
		name: "the same hold past that attempt, with nothing moving, is refused", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks:   waitAll(waitOver(waitSettled, 0, 11*time.Minute), waitForRetry),
		refused: []stepFinding{{2, holdWithoutWayOut, waitFilled(waitSaysNoWayOut, "RetryBlock", "11m0s", "waits for the retry")}},
	},
	{
		name: "a pod that changes inside the three minutes is the Component moving", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks: []stagedWait{
			waitSpent(waitSettled(0)),
			waitSpent(waitSettled(2*time.Minute).beside(1, waitPodStanding("b"))),
			waitSpent(waitSettled(2*time.Minute).beside(1, waitPodStanding("b"))),
		},
	},
	{
		name: "a hold on gate Pairing waits on another Component and is not read here", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 11*time.Minute), func(s stagedWait) stagedWait {
			return s.under(types.RolloutHoldGatePairing, "the other side still pairs with the pod")
		}),
	},
	{
		name: "a hold on gate Held is the operator's to end and is not read", kind: holdWithoutWayOut, timeout: stagedWindow,
		ticks: waitAll(waitOver(waitSettled, 0, 11*time.Minute), waitHeld),
	},
}

// readStagedWaits runs the watch over a picture's ticks.
func readStagedWaits(picture stagedWaitPicture) stepsRead {
	scenario := &replay.Scenario{}
	scenario.Initial.Spec.InstanceReadyTimeout = picture.timeout
	scenario.Initial.Config.UpdateRetry = picture.retry
	for i, tick := range picture.ticks {
		scenario.Timeline = append(scenario.Timeline, replay.Tick{Tick: i + 1, Events: tick.events})
	}
	watch := newStepWatch(scenario)
	now := waitStart
	for i, tick := range picture.ticks {
		now = now.Add(tick.after)
		watch.observe(replay.TickView{
			Tick: i + 1, Now: now, Rows: tick.rows, Pods: tick.pods, Holds: tick.holds, RetryBlocks: tick.blocks,
			Spec: replay.TickSpec{Paused: tick.paused, Teardown: tick.teardown},
		})
	}
	return watch.read
}

// stepRefusesStaged hands the watch the first staged picture that breaks
// the rule of the kind, and returns what the watch finds of that kind.
func stepRefusesStaged(t *testing.T, kind string) []string {
	t.Helper()
	for _, picture := range stagedWaits {
		if picture.kind != kind || len(picture.refused) == 0 {
			continue
		}
		var out []string
		for _, finding := range readStagedWaits(picture).refused {
			if finding.kind == kind {
				out = append(out, finding.String())
			}
		}
		return out
	}
	t.Errorf("no staged picture breaks the rule of %s", kind)
	return nil
}

// TestStepsThatWaitOnStagedPictures holds the watch to its rules on ticks
// built by hand. A picture that names a refusal is a control: the watch
// must refuse it, in those words and at that tick. Every kind of the
// reading has a picture that breaks its rule.
func TestStepsThatWaitOnStagedPictures(t *testing.T) {
	breaks := map[string]bool{}
	for _, picture := range stagedWaits {
		breaks[picture.kind] = breaks[picture.kind] || len(picture.refused) > 0
		t.Run(picture.name, func(t *testing.T) {
			want := make([]string, 0, len(picture.refused))
			for _, finding := range picture.refused {
				want = append(want, finding.String())
			}
			if says := readStagedWaits(picture).says(); !slices.Equal(says, want) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(want, "\n"), strings.Join(says, "\n"))
			}
		})
	}
	for _, kind := range stepKinds {
		if !breaks[kind] {
			t.Errorf("no staged picture breaks the rule of %s", kind)
		}
	}
}
