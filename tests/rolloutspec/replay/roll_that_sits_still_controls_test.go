package replay_test

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// recordedStillShown reads the named walk for a roll that sits still, with
// each tick's view handed to the watch as shown returns it.
func recordedStillShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) stillRead {
	t.Helper()
	var watch *stillRollWatch
	recordedWalkShown(t, name, shown, func(scenario *replay.Scenario) replay.TickObserver {
		watch = newStillRollWatch(scenario)
		return watch.observe
	})
	return watch.read
}

// noHoldAndNoFailureOnOneTick shows the watch one tick with the pass's
// rollout holds taken out and every Failed row without the record of its
// failure. Every other tick is shown as the replay made it.
func noHoldAndNoFailureOnOneTick(tick int) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick != tick {
			return view
		}
		view.Holds = nil
		rows := append([]types.InstanceStatus(nil), view.Rows...)
		for i := range rows {
			if rows[i].Phase != types.InstancePhaseFailed {
				continue
			}
			rows[i].LastFailure = nil
			if op := rows[i].Operation; op != nil {
				kept := *op
				kept.Reason = ""
				rows[i].Operation = &kept
			}
		}
		view.Rows = rows
		return view
	}
}

// stillOnOneTick is the control of "every tick". In the walk the retry
// schedule stops a push after three crashes. From tick 19 nothing moves,
// and by tick 24 that is longer than the window of 30 minutes. On each of
// ticks 24, 25 and 26 the status shows the hold and the Failed row's
// reason, so the walk passes. On tick 25 alone the watch is shown the same
// tick with the hold and that reason taken out.
var stillOnOneTick = struct {
	walk    string
	tick    int
	refused string
}{
	walk: "held-crash-load-move", tick: 25,
	refused: "tick 25: the roll has not moved for 34m5s, since tick 19, against a window of 30m0s, and the status shows no hold, " +
		"no waiting token, no Failed row with a reason, no deadline ahead and no pause: ",
}

// stillRefusesOneTick hands the count that walk with the one tick shown
// without its reasons, and returns what the count finds.
func stillRefusesOneTick(t *testing.T) []string {
	t.Helper()
	return recordedStillShown(t, stillOnOneTick.walk, noHoldAndNoFailureOnOneTick(stillOnOneTick.tick)).says()
}

// TestARollStillOnOneTickWithNoReasonIsRefusedAtThatTick holds the count
// to that one tick. It must refuse tick 25 by its number and nothing else:
// a count read off the last tick finds no fault with this walk.
func TestARollStillOnOneTickWithNoReasonIsRefusedAtThatTick(t *testing.T) {
	control := stillOnOneTick
	recorded := recordedStillShown(t, control.walk, asRecorded)
	if says := recorded.says(); len(says) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(says, "\n"))
	}
	if recorded.past < 3 {
		t.Fatalf("the walk leaves its roll still past the window on %d tick(s), and the control needs the three ticks 24 to 26", recorded.past)
	}
	says := stillRefusesOneTick(t)
	if len(says) != 1 || !strings.HasPrefix(says[0], control.refused) {
		t.Fatalf("with the hold and the failure's reason taken out on tick %d alone, the count must say exactly one thing, starting\n%s\nand it says:\n%s",
			control.tick, control.refused, strings.Join(says, "\n"))
	}
}

// The staged pictures below hand the watch ticks built by hand, so each
// rule is read apart from any recording. Every picture has one Instance
// moving from stagedOld to stagedNew under a window of ten minutes.
const stagedWindow = "10m"

// stagedStill is one tick built by hand for the still-roll watch.
type stagedStill struct {
	// after is how far the clock moved since the tick before.
	after time.Duration
	// rows are the rows after the pass. An empty list is one row that
	// holds an Update with no deadline.
	rows []types.InstanceStatus
	// ready says the replacement pod reports Ready.
	ready bool
	// gate is the rollout hold the pass recorded; empty is none.
	gate types.RolloutHoldGate
	// paused says the owner is paused, and retrying that a retry record
	// stands.
	paused, retrying bool
	// partition and step are the strategy's partition and a canary step's.
	partition, step *int32
}

func stagedUpdate(deadline time.Duration, waiting string) *types.InstanceOperation {
	op := &types.InstanceOperation{ID: "op-1", Type: types.InstanceOperationUpdate, Step: "Surge", Waiting: waiting}
	if deadline > 0 {
		op.Deadline = metav1.NewTime(time.Unix(0, 0).Add(deadline))
	}
	return op
}

func stagedRow(index int32, phase types.InstancePhase, revision string, op *types.InstanceOperation) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Phase: phase, RunningRevision: stagedRevision(revision), Operation: op}
}

func (s stagedStill) view(tick int, now time.Time) replay.TickView {
	rows := s.rows
	if len(rows) == 0 {
		rows = []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(0, ""))}
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: k8stypes.UID("replacement"), Labels: map[string]string{query.LabelRevisionHash: stagedNew}}}
	if s.ready {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	view := replay.TickView{
		Tick: tick, Now: now, Rows: rows, RollTarget: stagedRevision(stagedNew),
		Pods: map[int32][]*corev1.Pod{0: {pod}},
		Spec: replay.TickSpec{Paused: s.paused, Partition: s.partition, StepPartition: s.step},
	}
	if s.gate != "" {
		view.Holds = []types.RolloutHold{{Gate: s.gate, Target: stagedRevision(stagedNew)}}
	}
	if s.retrying {
		view.RetryBlocks = []types.RetryBlock{{TargetRevision: stagedRevision(stagedNew), State: types.RetryBlockBackoff}}
	}
	return view
}

// readStagedStill runs the watch over staged ticks. The scenario names a
// readiness window of ten minutes and, with maxDelay set, a retry schedule
// whose longest wait is that.
func readStagedStill(maxDelay string, ticks []stagedStill) stillRead {
	scenario := &replay.Scenario{}
	scenario.Initial.Spec.InstanceReadyTimeout = stagedWindow
	if maxDelay != "" {
		scenario.Initial.Config.UpdateRetry = &replay.RetrySpec{MaxAttempts: 3, MaxDelay: maxDelay}
	}
	for i := range ticks {
		scenario.Timeline = append(scenario.Timeline, replay.Tick{Tick: i + 1})
	}
	watch := newStillRollWatch(scenario)
	now := time.Unix(0, 0)
	for i, tick := range ticks {
		now = now.Add(tick.after)
		watch.observe(tick.view(i+1, now))
	}
	return watch.read
}

func stagedCount(n int32) *int32 { return &n }

// stagedStillPictures are the rules of the count, one picture each. A
// picture that names a refusal is a control: the watch must refuse it, and
// at that tick. Each picture's first tick sets the clock and its second
// stands eleven minutes later, past the window of ten, unless it says
// otherwise.
var stagedStillPictures = []struct {
	name     string
	maxDelay string
	ticks    []stagedStill
	refused  string
}{
	{
		name:    "a step with no deadline and nothing beside it is refused once the window has passed",
		ticks:   []stagedStill{{}, {after: 11 * time.Minute}},
		refused: "tick 2: the roll has not moved for 11m0s, since tick 1, against a window of 10m0s",
	},
	{
		name:  "the same step inside the window is not read",
		ticks: []stagedStill{{}, {after: 9 * time.Minute}},
	},
	{
		name:    "only the tick past the window is refused, and by its own number",
		ticks:   []stagedStill{{}, {after: 9 * time.Minute}, {after: 2 * time.Minute}, {after: time.Minute, gate: types.RolloutHoldGateBudget}},
		refused: "tick 3: the roll has not moved for 11m0s, since tick 1, against a window of 10m0s",
	},
	{
		name:  "a rollout hold says why",
		ticks: []stagedStill{{}, {after: 11 * time.Minute, gate: types.RolloutHoldGateBudget}},
	},
	{
		name:  "a pause says why",
		ticks: []stagedStill{{}, {after: 11 * time.Minute, paused: true}},
	},
	{
		name: "a waiting token says why",
		ticks: []stagedStill{
			{rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(0, "Unschedulable"))}},
			{after: 11 * time.Minute, rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(0, "Unschedulable"))}},
		},
	},
	{
		name: "a deadline still ahead says why",
		ticks: []stagedStill{
			{rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(time.Hour, ""))}},
			{after: 11 * time.Minute, rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(time.Hour, ""))}},
		},
	},
	{
		name: "a deadline that has passed says nothing",
		ticks: []stagedStill{
			{rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(10*time.Minute, ""))}},
			{after: 11 * time.Minute, rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseUpdating, stagedOld, stagedUpdate(10*time.Minute, ""))}},
		},
		refused: "tick 2: the roll has not moved for 11m0s",
	},
	{
		name: "a Failed row with the reason of its failure says why",
		ticks: []stagedStill{
			{rows: []types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: stagedRevision(stagedOld), LastFailure: &types.InstanceTermination{Reason: "CrashLoopBackOff"}}}},
			{after: 11 * time.Minute, rows: []types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: stagedRevision(stagedOld), LastFailure: &types.InstanceTermination{Reason: "CrashLoopBackOff"}}}},
		},
	},
	{
		name: "a Failed row with no reason says nothing",
		ticks: []stagedStill{
			{rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseFailed, stagedOld, nil)}},
			{after: 11 * time.Minute, rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseFailed, stagedOld, nil)}},
		},
		refused: "tick 2: the roll has not moved for 11m0s",
	},
	{
		name:  "a pod that turns Ready is the roll moving, so the clock starts again",
		ticks: []stagedStill{{}, {after: 9 * time.Minute, ready: true}, {after: 9 * time.Minute, ready: true}},
	},
	{
		name: "a row the partition holds on the old revision leaves no roll open",
		ticks: []stagedStill{
			{partition: stagedCount(1), rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseReady, stagedOld, nil)}},
			{after: 11 * time.Minute, partition: stagedCount(1), rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseReady, stagedOld, nil)}},
		},
	},
	{
		name: "one more row on the old revision than the partition holds is a roll open",
		ticks: []stagedStill{
			{partition: stagedCount(1), rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseReady, stagedOld, nil), stagedRow(1, types.InstancePhaseReady, stagedOld, nil)}},
			{after: 11 * time.Minute, partition: stagedCount(1), rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseReady, stagedOld, nil), stagedRow(1, types.InstancePhaseReady, stagedOld, nil)}},
		},
		refused: "tick 2: the roll has not moved for 11m0s",
	},
	{
		name: "a canary step's partition goes before the strategy's own",
		ticks: []stagedStill{
			{partition: stagedCount(1), step: stagedCount(0), rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseReady, stagedOld, nil)}},
			{after: 11 * time.Minute, partition: stagedCount(1), step: stagedCount(0), rows: []types.InstanceStatus{stagedRow(0, types.InstancePhaseReady, stagedOld, nil)}},
		},
		refused: "tick 2: the roll has not moved for 11m0s",
	},
	{
		name:     "while a retry record stands the retry schedule's longest wait is the window",
		maxDelay: "30m",
		ticks:    []stagedStill{{retrying: true}, {after: 11 * time.Minute, retrying: true}},
	},
	{
		name:     "with no retry record the retry schedule's longest wait is not read",
		maxDelay: "30m",
		ticks:    []stagedStill{{}, {after: 11 * time.Minute}},
		refused:  "tick 2: the roll has not moved for 11m0s, since tick 1, against a window of 10m0s",
	},
}

// TestTheStillRollOnStagedPictures holds the watch to its rules on ticks
// built by hand.
func TestTheStillRollOnStagedPictures(t *testing.T) {
	for _, picture := range stagedStillPictures {
		t.Run(picture.name, func(t *testing.T) {
			says := readStagedStill(picture.maxDelay, picture.ticks).says()
			switch {
			case picture.refused == "" && len(says) > 0:
				t.Errorf("the watch refuses a picture that keeps the rule:\n%s", strings.Join(says, "\n"))
			case picture.refused != "" && (len(says) != 1 || !strings.HasPrefix(says[0], picture.refused)):
				t.Errorf("the watch must refuse the picture once, starting %q; it says:\n%s", picture.refused, strings.Join(says, "\n"))
			}
		})
	}
}

// TestTheStillWindowFollowsTheScenarioTickByTick reads the window off a
// scenario whose timeline edits the readiness knobs and the retry schedule.
func TestTheStillWindowFollowsTheScenarioTickByTick(t *testing.T) {
	tune := func(knob, value string) []replay.TimelineEvent {
		return []replay.TimelineEvent{{ID: "spec.policyTuning", Variant: knob, Args: replay.EventArgs{Value: value}}}
	}
	retry := func(spec *replay.RetrySpec) []replay.TimelineEvent {
		return []replay.TimelineEvent{{ID: "config.changed", Variant: "updateRetry", Args: replay.EventArgs{Config: &replay.ConfigState{UpdateRetry: spec}}}}
	}
	scenario := &replay.Scenario{Timeline: []replay.Tick{
		{Tick: 1},
		{Tick: 2, Events: tune("instanceReadyTimeout", "5m")},
		{Tick: 3, Events: tune("minReadySeconds", "30")},
		{Tick: 4, Events: retry(&replay.RetrySpec{MaxAttempts: 3, MaxDelay: "1h"})},
		{Tick: 5, Events: retry(nil)},
	}}
	scenario.Initial.Spec.InstanceReadyTimeout = "30m"
	got := stillWindows(scenario)
	want := []stillWindow{
		{readiness: 30 * time.Minute},
		{readiness: 5 * time.Minute},
		{readiness: 5*time.Minute + 30*time.Second},
		{readiness: 5*time.Minute + 30*time.Second, retry: time.Hour},
		{readiness: 5*time.Minute + 30*time.Second},
	}
	if len(got) != len(want) {
		t.Fatalf("windows %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("tick %d: window %+v, want %+v", i+1, got[i], want[i])
		}
	}
}
