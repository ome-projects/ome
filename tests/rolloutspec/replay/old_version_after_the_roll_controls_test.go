package replay_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// doneShown reads the named walk for an old version left once the roll
// says done, with each tick's view handed to the watch as shown returns
// it.
func doneShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) []string {
	t.Helper()
	watch := &doneWatch{}
	recordedWalkShown(t, name, shown, func(*replay.Scenario) replay.TickObserver { return watch.observe })
	return watch.read.says()
}

// revisionOfNoRoll is a revision no roll of a walk goes to.
const revisionOfNoRoll = "svc-a-engine-00000000"

// oneRowOnAnotherRevision is the control of "every tick". The walk scales
// two Instances up to four with no change of version, so the roll says
// done on every tick. On one tick in the middle the watch is shown the row
// of Instance 0 as recording a revision no roll goes to, while its pod
// carries the roll's.
var oneRowOnAnotherRevision = struct {
	oneTickControl
	instance int32
}{
	oneTickControl: oneTickControl{
		walk: "two-instances-scaled-up-to-four", tick: 3,
		refused: "tick 3: the roll says done on 882059bb, and the Ready row of Instance 0 records the revision 00000000",
	},
	instance: 0,
}

// oneRowShownOnAnotherRevision is a tick's view with that row recording
// the revision no roll goes to.
func oneRowShownOnAnotherRevision(view replay.TickView) replay.TickView {
	rows := append([]types.InstanceStatus(nil), view.Rows...)
	for i := range rows {
		if rows[i].Index == oneRowOnAnotherRevision.instance {
			rows[i].RunningRevision = revisionOfNoRoll
		}
	}
	view.Rows = rows
	return view
}

// doneRefusesOneTick hands the count that walk with the one row shown on
// the other revision on the one tick, and returns what the count finds.
func doneRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := oneRowOnAnotherRevision
	return doneShown(t, control.walk, onTick(control.tick, oneRowShownOnAnotherRevision))
}

// TestAnOldVersionUnderADoneRollOnOneTickIsRefusedAtThatTick holds the
// count to that one tick. It must refuse the tick by its number and
// nothing else: a count read off the last tick finds no fault with the
// walk.
func TestAnOldVersionUnderADoneRollOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneRowOnAnotherRevision
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return doneShown(t, control.walk, shown)
	}, oneRowShownOnAnotherRevision)
}

// The staged pictures below hand the watch ticks built by hand, two
// Instances each, so each rule is read apart from any recording.

// The revisions of the staged rolls: the one the roll goes to, the one it
// leaves, and one that is neither. A pod carries the last part of the name
// as its revision label.
const (
	rollGoesTo  = "svc-a-engine-bbbbbbbb"
	rollLeaves  = "svc-a-engine-aaaaaaaa"
	rollNeither = "svc-a-engine-cccccccc"
)

// labelOf is the revision label a pod of the named revision carries.
func labelOf(revision string) string { return query.RevisionFromName(revision).Hash() }

// podOf is a named pod that stands and carries the label of the revision.
func podOf(name, revision string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{query.LabelRevisionHash: labelOf(revision)}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

// rowOn is a Ready row of the Instance that records the revision.
func rowOn(index int32, revision string) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Phase: types.InstancePhaseReady, RunningRevision: revision}
}

// doneTick is one staged tick of a roll toward rollGoesTo: the rows, the
// pods of each Instance and the retry record.
type doneTick struct {
	rows   []types.InstanceStatus
	pods   map[int32][]*corev1.Pod
	blocks []types.RetryBlock
}

// bothOn is the tick on which both Instances have their row and their pod
// on the revision the roll goes to.
func bothOn() doneTick {
	return doneTick{
		rows: []types.InstanceStatus{rowOn(0, rollGoesTo), rowOn(1, rollGoesTo)},
		pods: map[int32][]*corev1.Pod{0: {podOf("p0", rollGoesTo)}, 1: {podOf("p1", rollGoesTo)}},
	}
}

// withRow is the tick with the row of Instance 1 replaced.
func (d doneTick) withRow(row types.InstanceStatus) doneTick {
	d.rows = []types.InstanceStatus{d.rows[0], row}
	return d
}

// withPods is the tick with the pods of Instance 1 replaced.
func (d doneTick) withPods(pods ...*corev1.Pod) doneTick {
	d.pods = map[int32][]*corev1.Pod{0: d.pods[0], 1: pods}
	return d
}

// donePicture is one rule of the count as a picture: the ticks, what the
// watch must refuse, word for word, on how many ticks the roll says done
// and how many rows are left out because their attempt ended without
// serving.
type donePicture struct {
	name          string
	ticks         []doneTick
	refused       []string
	done, lagging int
}

// doneSays is the sentence of a refused row or pod under the staged roll.
func doneSays(tick int, what string) string {
	return fmt.Sprintf("tick %d: the roll says done on %s, and %s", tick, labelOf(rollGoesTo), what)
}

// doneRules are the rules of the count, one picture each.
func doneRules() []donePicture {
	failedToward := func(target string) types.InstanceStatus {
		return types.InstanceStatus{Index: 1, Phase: types.InstancePhaseFailed, RunningRevision: rollLeaves, TargetRevision: target}
	}
	oldRow := doneSays(2, "the Ready row of Instance 1 records the revision "+labelOf(rollLeaves))
	return []donePicture{
		{name: "a roll whose every row is Ready on its revision says done, and nothing is left", ticks: []doneTick{bothOn(), bothOn()}, done: 2},
		{
			name:  "a row that still runs the old revision keeps the roll open, and nothing is read",
			ticks: []doneTick{bothOn().withRow(rowOn(1, rollLeaves)).withPods(podOf("p1", rollLeaves))},
		},
		{
			name: "a pod of the old revision on the tick the rows first earn the word is refused", done: 1,
			ticks:   []doneTick{bothOn().withPods(podOf("p1-old", rollLeaves), podOf("p1", rollGoesTo))},
			refused: []string{doneSays(1, "pod p1-old of Instance 1 carries the revision label "+labelOf(rollLeaves))},
		},
		{
			name: "a pod of the old revision whose delete is in flight is not read", done: 1,
			ticks: []doneTick{bothOn().withPods(servingDeleteInFlight(podOf("p1-old", rollLeaves)), podOf("p1", rollGoesTo))},
		},
		{
			name: "a pod of the old revision that comes after the word is refused on its tick", done: 2,
			ticks:   []doneTick{bothOn(), bothOn().withPods(podOf("p1-old", rollLeaves), podOf("p1", rollGoesTo))},
			refused: []string{doneSays(2, "pod p1-old of Instance 1 carries the revision label "+labelOf(rollLeaves))},
		},
		{
			name: "a Ready row that records the old revision over a pod of the new one is refused", done: 2,
			ticks: []doneTick{bothOn(), bothOn().withRow(rowOn(1, rollLeaves))}, refused: []string{oldRow},
		},
		{
			name: "a Failed row whose attempt onto the roll's revision ended is left out", done: 2, lagging: 1,
			ticks: []doneTick{bothOn(), bothOn().withRow(failedToward(rollGoesTo))},
		},
		{
			name: "a Failed row whose attempt aimed at another revision is refused", done: 2,
			ticks:   []doneTick{bothOn(), bothOn().withRow(failedToward(rollNeither))},
			refused: []string{doneSays(2, "the Failed row of Instance 1 records the revision "+labelOf(rollLeaves))},
		},
		{
			name:  "a retry record on the roll's revision keeps the roll open",
			ticks: []doneTick{{rows: bothOn().rows, pods: bothOn().pods, blocks: []types.RetryBlock{{TargetRevision: rollGoesTo}}}},
		},
		{
			name: "only the tick in the middle is refused, and by its number", done: 3,
			ticks: []doneTick{bothOn(), bothOn().withRow(rowOn(1, rollLeaves)), bothOn()}, refused: []string{oldRow},
		},
	}
}

// TestTheDoneRollOnStagedPictures holds the watch to its rules on ticks
// built by hand. A picture that names a refusal is a control: the watch
// must refuse it, in those words and at that tick.
func TestTheDoneRollOnStagedPictures(t *testing.T) {
	for _, picture := range doneRules() {
		t.Run(picture.name, func(t *testing.T) {
			watch := &doneWatch{}
			for i, tick := range picture.ticks {
				watch.observe(replay.TickView{Tick: i + 1, Rows: tick.rows, Pods: tick.pods, RetryBlocks: tick.blocks, RollTarget: rollGoesTo})
			}
			if says := watch.read.says(); !slices.Equal(says, picture.refused) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(picture.refused, "\n"), strings.Join(says, "\n"))
			}
			if watch.read.done != picture.done || watch.read.lagging != picture.lagging {
				t.Errorf("the roll says done on %d tick(s) with %d row(s) left out, and the picture has %d and %d",
					watch.read.done, watch.read.lagging, picture.done, picture.lagging)
			}
		})
	}
}

// TestARowIsLeftOutOnlyWhenItsAttemptEndedWithoutServing holds the rule that
// leaves a row out of the reading. The count leaves a row out when its
// attempt aimed at the roll's revision and ended without serving: the row
// is Failed, or its update stopped retrying, which the status shows as the
// step "Parked". Every other row is read: an update that still runs, an
// attempt that aimed at another revision, a row that holds another
// operation, and a row that reads Ready over an update it still holds.
func TestARowIsLeftOutOnlyWhenItsAttemptEndedWithoutServing(t *testing.T) {
	updating := func(step, target string) types.InstanceStatus {
		return types.InstanceStatus{
			Index: 1, Phase: types.InstancePhaseUpdating, RunningRevision: rollLeaves, TargetRevision: target,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: step, TargetRevision: target},
		}
	}
	failed := types.InstanceStatus{Index: 1, Phase: types.InstancePhaseFailed, RunningRevision: rollLeaves, TargetRevision: rollGoesTo}
	failedElsewhere := failed
	failedElsewhere.TargetRevision = rollNeither
	restarting := failed
	restarting.Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart, TargetRevision: rollGoesTo}
	namedByTheOperation := updating(types.UpdateStepParked, rollGoesTo)
	namedByTheOperation.TargetRevision = ""
	readyOverAnUpdate := updating(types.UpdateStepSurge, rollGoesTo)
	readyOverAnUpdate.Phase = types.InstancePhaseReady
	rows := []struct {
		name    string
		row     types.InstanceStatus
		leftOut bool
	}{
		{"a Failed row whose attempt aimed at the roll's revision", failed, true},
		{"a Failed row whose attempt aimed at another revision", failedElsewhere, false},
		{"an update toward the roll's revision that stopped retrying", updating(types.UpdateStepParked, rollGoesTo), true},
		{"such an update whose operation alone names the revision", namedByTheOperation, true},
		{"an update toward another revision that stopped retrying", updating(types.UpdateStepParked, rollNeither), false},
		{"an update toward the roll's revision that still surges", updating(types.UpdateStepSurge, rollGoesTo), false},
		{"an update toward the roll's revision that still drains", updating(types.UpdateStepDrain, rollGoesTo), false},
		{"a Ready row that still holds an update toward the roll's revision", readyOverAnUpdate, false},
		{"a Failed row that holds a restart", restarting, false},
		{"a Ready row with no operation", rowOn(1, rollLeaves), false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if leftOut := attemptEndedToward(&row.row, query.RevisionFromName(rollGoesTo)); leftOut != row.leftOut {
				t.Errorf("the count leaves the row out: %t, and the rule says: %t", leftOut, row.leftOut)
			}
		})
	}
}
