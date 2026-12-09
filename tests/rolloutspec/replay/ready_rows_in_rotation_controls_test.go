package replay_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// rotationShown reads the named walk for a Ready row out of rotation, with
// each tick's view handed to the watch as shown returns it.
func rotationShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) []string {
	t.Helper()
	watch := &rotationWatch{}
	recordedWalkShown(t, name, shown, func(*replay.Scenario) replay.TickObserver { return watch.observe })
	return watch.read.says()
}

// oneReadyRowWithItsGateOff is the control of "every tick". The walk is a
// plain roll of three Instances, one at a time. On tick 7 Instance 1 is in
// the middle of its move, and Instance 0 reads Ready on version 2 as it
// has since tick 5, with its one pod Ready and serving. On tick 7 alone
// the watch is shown that pod with its serving gate off.
var oneReadyRowWithItsGateOff = struct {
	oneTickControl
	pod string
}{
	oneTickControl: oneTickControl{
		walk: "surge-three-instances-max-surge-and-max-unavailable-twenty-five-percent", tick: 7,
		refused: "tick 7: the row of Instance 0 reads Ready with all 1 pod(s) Ready, and no pod of it has the serving gate True",
	},
	pod: "svc-a-engine-0-default-1",
}

// oneGateShownOff is a tick's view with the serving gate of that pod off.
func oneGateShownOff(view replay.TickView) replay.TickView {
	return withPodChanged(view, oneReadyRowWithItsGateOff.pod, func(pod *corev1.Pod) { servingGateOff(pod) })
}

// rotationRefusesOneTick hands the count that walk with the one gate shown
// off on the one tick, and returns what the count finds.
func rotationRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := oneReadyRowWithItsGateOff
	return rotationShown(t, control.walk, onTick(control.tick, oneGateShownOff))
}

// TestAReadyRowOutOfRotationOnOneTickIsRefusedAtThatTick holds the count
// to that one tick. It must refuse tick 7 by its number and nothing else.
func TestAReadyRowOutOfRotationOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneReadyRowWithItsGateOff
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return rotationShown(t, control.walk, shown)
	}, oneGateShownOff)
}

// The staged pictures below hand the watch ticks built by hand, one
// Instance each, so each rule is read apart from any recording.

// podThatStands is a named pod of the runner that stands, reports Ready
// and keeps the serving gate.
func podThatStands(name, runner string) *corev1.Pod {
	pod := servingPodOf(name, runner)
	pod.Name = name
	return pod
}

// podNotReady is the pod with its Ready condition False.
func podNotReady(pod *corev1.Pod) *corev1.Pod {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	return pod
}

// rotationPicture is one rule of the count as a picture: the phase of the
// row of Instance 0, the pods one Instance runs, its pods tick by tick,
// what the watch must refuse, word for word, and how many rows it must
// hold and leave unread.
type rotationPicture struct {
	name          string
	phase         types.InstancePhase
	perInstance   int32
	ticks         [][]*corev1.Pod
	refused       []string
	held, excused int
}

// rotationSays is the sentence of a refused row of Instance 0.
func rotationSays(tick, pods int, why string) string {
	return fmt.Sprintf("tick %d: the row of Instance 0 reads Ready with all %d pod(s) Ready, and %s", tick, pods, why)
}

// rotationRules are the rules of the count, one picture each. A gang is a
// leader, which a Service can list, and a worker, which none lists.
func rotationRules() []rotationPicture {
	const noGate = "no pod of it has the serving gate True"
	ready, worker := types.InstancePhaseReady, string(types.RunnerWorker)
	one := func() []*corev1.Pod { return []*corev1.Pod{podThatStands("p0", replay.DefaultRunner)} }
	gateOff := []*corev1.Pod{servingGateOff(podThatStands("p0", replay.DefaultRunner))}
	gang := func(leader *corev1.Pod) []*corev1.Pod { return []*corev1.Pod{leader, podThatStands("w0", worker)} }
	return []rotationPicture{
		{name: "a Ready row over a pod that is Ready and keeps the gate is held", phase: ready, perInstance: 1, ticks: [][]*corev1.Pod{one(), one()}, held: 2},
		{
			name: "a Ready row over a Ready pod whose gate is off is refused", phase: ready, perInstance: 1, ticks: [][]*corev1.Pod{gateOff}, held: 1,
			refused: []string{rotationSays(1, 1, noGate)},
		},
		{
			name: "a Ready row over a pod that is not Ready is not read", phase: ready, perInstance: 1, excused: 1,
			ticks: [][]*corev1.Pod{{podNotReady(servingGateOff(podThatStands("p0", replay.DefaultRunner)))}},
		},
		{name: "a Ready row short of a pod is not read", phase: ready, perInstance: 2, ticks: [][]*corev1.Pod{gateOff}, excused: 1},
		{
			name: "a pod whose delete is in flight is no pod of the Instance", phase: ready, perInstance: 1, excused: 1,
			ticks: [][]*corev1.Pod{{servingDeleteInFlight(podThatStands("p0", replay.DefaultRunner))}},
		},
		{
			name: "a replacement that serves beside a source whose delete is in flight is held", phase: ready, perInstance: 1, held: 1,
			ticks: [][]*corev1.Pod{{servingDeleteInFlight(podThatStands("p0", replay.DefaultRunner)), podThatStands("p1", replay.DefaultRunner)}},
		},
		{name: "a row that does not read Ready is not read", phase: types.InstancePhaseUpdating, perInstance: 1, ticks: [][]*corev1.Pod{gateOff}},
		{name: "a gang whose leader keeps the gate is held", phase: ready, perInstance: 2, held: 1, ticks: [][]*corev1.Pod{gang(podThatStands("l0", replay.RunnerLeader))}},
		{
			name: "a gang whose worker alone keeps the gate is refused", phase: ready, perInstance: 2, held: 1,
			ticks:   [][]*corev1.Pod{gang(servingGateOff(podThatStands("l0", replay.RunnerLeader)))},
			refused: []string{rotationSays(1, 2, "only w0 keeps the serving gate, which no Service lists")},
		},
		{
			name: "only the tick in the middle is refused, and by its number", phase: ready, perInstance: 1, held: 3,
			ticks:   [][]*corev1.Pod{one(), gateOff, one()},
			refused: []string{rotationSays(2, 1, noGate)},
		},
	}
}

// TestReadyRowsInRotationOnStagedPictures holds the watch to its rules on
// ticks built by hand. A picture that names a refusal is a control: the
// watch must refuse it, in those words and at that tick.
func TestReadyRowsInRotationOnStagedPictures(t *testing.T) {
	for _, picture := range rotationRules() {
		t.Run(picture.name, func(t *testing.T) {
			watch := &rotationWatch{}
			for i, pods := range picture.ticks {
				watch.observe(replay.TickView{
					Tick: i + 1,
					Rows: []types.InstanceStatus{{Index: 0, Phase: picture.phase}},
					Pods: map[int32][]*corev1.Pod{0: pods},
					Spec: replay.TickSpec{PodsPerInstance: picture.perInstance},
				})
			}
			if says := watch.read.says(); !slices.Equal(says, picture.refused) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(picture.refused, "\n"), strings.Join(says, "\n"))
			}
			if watch.read.held != picture.held || watch.read.excused != picture.excused {
				t.Errorf("the watch holds %d row(s) and leaves %d unread, and the picture has %d and %d",
					watch.read.held, watch.read.excused, picture.held, picture.excused)
			}
		})
	}
}
