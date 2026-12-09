package replay_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// servingCountShown reads the named walk for a serving count off its pods,
// with each tick's view handed to the watch as shown returns it.
func servingCountShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) servingCountRead {
	t.Helper()
	var watch *servingCountWatch
	recordedWalkShown(t, name, shown, func(scenario *replay.Scenario) replay.TickObserver {
		watch = newServingCountWatch(scenario)
		return watch.observe
	})
	return watch.read
}

// oneMoreServingOnOneTick shows the watch one tick with the serving count
// of one Instance's row one higher than the pass published it. Every other
// tick is shown as the replay made it.
func oneMoreServingOnOneTick(tick int, instance int32) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick != tick {
			return view
		}
		rows := append([]types.InstanceStatus(nil), view.Rows...)
		for i := range rows {
			if rows[i].Index == instance {
				rows[i].ServingPodCount++
			}
		}
		view.Rows = rows
		return view
	}
}

// oneCountTooHigh is the control of "every tick". The walk is a plain roll
// of three Instances, one at a time. On tick 7 Instance 1 is in the middle
// of its move, and Instance 0 stands as it has since tick 5: one pod, which
// serves. On tick 7 alone the watch is shown the row of Instance 0 with a
// serving count of 2.
var oneCountTooHigh = struct {
	walk     string
	tick     int
	instance int32
	refused  string
}{
	walk: "surge-three-instances-max-surge-and-max-unavailable-twenty-five-percent", tick: 7, instance: 0,
	refused: "tick 7: the Ready row of Instance 0 publishes servingPodCount=2 while 1 pod(s) are standing, Ready and gated, " +
		"and nothing touched its pods on this tick",
}

// servingCountRefusesOneTick hands the count that walk with the one row
// shown one too high on the one tick, and returns what the count finds.
func servingCountRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := oneCountTooHigh
	return servingCountShown(t, control.walk, oneMoreServingOnOneTick(control.tick, control.instance)).says()
}

// TestAServingCountOffItsPodsOnOneTickIsRefusedAtThatTick holds the count
// to that one tick. It must refuse tick 7 by its number and nothing else:
// a count read off the last tick finds no fault with this walk.
func TestAServingCountOffItsPodsOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneCountTooHigh
	if says := servingCountShown(t, control.walk, asRecorded).says(); len(says) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(says, "\n"))
	}
	says := servingCountRefusesOneTick(t)
	if len(says) != 1 || says[0] != control.refused {
		t.Fatalf("with the serving count of Instance %d one too high on tick %d alone, the count must say exactly\n%s\nand it says:\n%s",
			control.instance, control.tick, control.refused, strings.Join(says, "\n"))
	}
}

// The staged pictures below hand the watch ticks built by hand, one
// Instance each, so each rule is read apart from any recording.

// servingPodOf is a pod of the runner that stands, reports Ready and
// carries the serving gate.
func servingPodOf(uid, runner string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: k8stypes.UID(uid), Labels: map[string]string{query.LabelRunner: runner}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
		}},
	}
}

// servingGateOff is the pod with its serving gate off.
func servingGateOff(pod *corev1.Pod) *corev1.Pod {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == podreadiness.ConditionType {
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	return pod
}

// servingDeleteInFlight is the pod with its delete in flight.
func servingDeleteInFlight(pod *corev1.Pod) *corev1.Pod {
	deleted := metav1.NewTime(waitStart)
	pod.DeletionTimestamp = &deleted
	return pod
}

// stagedServing is one tick built by hand for the serving-count watch: the
// count the row of Instance 0 publishes, its pods, and the events the walk
// stages before the pass.
type stagedServing struct {
	claimed int32
	pods    []*corev1.Pod
	events  []replay.TimelineEvent
}

// servingTicks is one tick per published count, all over the same pods.
func servingTicks(pods []*corev1.Pod, claimed ...int32) []stagedServing {
	out := make([]stagedServing, 0, len(claimed))
	for _, count := range claimed {
		out = append(out, stagedServing{claimed: count, pods: pods})
	}
	return out
}

// readStagedServing runs the watch over staged ticks.
func readStagedServing(ticks []stagedServing) servingCountRead {
	scenario := &replay.Scenario{}
	for i, tick := range ticks {
		scenario.Timeline = append(scenario.Timeline, replay.Tick{Tick: i + 1, Events: tick.events})
	}
	watch := newServingCountWatch(scenario)
	for i, tick := range ticks {
		watch.observe(replay.TickView{
			Tick: i + 1,
			Rows: []types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady, ServingPodCount: tick.claimed}},
			Pods: map[int32][]*corev1.Pod{0: tick.pods},
		})
	}
	return watch.read
}

// servingRule is one rule of the count as a picture: the ticks, what
// the watch must refuse, word for word, how many rows it must hold to
// their pods and how many it must leave to the next pass.
type servingRule struct {
	name           string
	ticks          []stagedServing
	refused        []string
	held, trailing int
}

// servingSays is the sentence of a refused row of Instance 0.
func servingSays(tick int, off string) string {
	return fmt.Sprintf("tick %d: the Ready row of Instance 0 publishes servingPodCount=%s, and nothing touched its pods on this tick", tick, off)
}

// servingRules are the rules of the count, one picture each. The first
// tick of a walk has no tick before it, so the count holds a row from the
// second tick on. A gang is one pod a Service can publish and two workers,
// each under the runner name the engine reads a worker by.
func servingRules() []servingRule {
	worker := string(types.RunnerWorker)
	one := []*corev1.Pod{servingPodOf("a", replay.DefaultRunner)}
	two := []*corev1.Pod{servingPodOf("a", replay.DefaultRunner), servingPodOf("b", replay.DefaultRunner)}
	gateOff := []*corev1.Pod{servingGateOff(servingPodOf("a", replay.DefaultRunner))}
	leaving := []*corev1.Pod{servingDeleteInFlight(servingPodOf("a", replay.DefaultRunner))}
	gang := []*corev1.Pod{servingPodOf("a", replay.DefaultRunner), servingPodOf("w1", worker), servingPodOf("w2", worker)}
	workers := gang[1:]
	named := stagedEventsUnder("pod.containersNotReady", 0, 0)
	return []servingRule{
		{name: "a count of one beside one serving pod is held", ticks: servingTicks(one, 1, 1), held: 1},
		{
			name: "zero beside a serving pod is refused", ticks: servingTicks(one, 0, 0), held: 1, trailing: 1,
			refused: []string{servingSays(2, "0 while 1 pod(s) a Service can publish serve")},
		},
		{
			name: "a count beside a pod whose serving gate is off is refused", ticks: servingTicks(gateOff, 1, 1), held: 1, trailing: 1,
			refused: []string{servingSays(2, "1 while no pod a Service can publish serves and 0 other(s) keep the gate")},
		},
		{
			name: "a count beside a pod whose delete is in flight is refused", ticks: servingTicks(leaving, 1, 1), held: 1, trailing: 1,
			refused: []string{servingSays(2, "1 while no pod a Service can publish serves and 0 other(s) keep the gate")},
		},
		{
			name: "a count above the pods that serve is refused", ticks: servingTicks(one, 2, 2), held: 1, trailing: 1,
			refused: []string{servingSays(2, "2 while 1 pod(s) are standing, Ready and gated")},
		},
		{
			name: "a count below the pods a Service can publish is refused", ticks: servingTicks(two, 1, 1), held: 1, trailing: 1,
			refused: []string{servingSays(2, "1 while 2 pod(s) a Service can publish serve")},
		},
		{name: "a gang whose every member serves may count them all", ticks: servingTicks(gang, 3, 3), held: 1},
		{name: "the same gang may count the one pod a Service can publish", ticks: servingTicks(gang, 1, 1), held: 1},
		{
			name: "the same gang may not count more than its members", ticks: servingTicks(gang, 4, 4), held: 1, trailing: 1,
			refused: []string{servingSays(2, "4 while 3 pod(s) are standing, Ready and gated")},
		},
		{
			name: "workers alone serve nothing, whatever gate they keep", ticks: servingTicks(workers, 2, 2), held: 1, trailing: 1,
			refused: []string{servingSays(2, "2 while no pod a Service can publish serves and 2 other(s) keep the gate")},
		},
		{name: "workers alone beside a count of zero are held", ticks: servingTicks(workers, 0, 0), held: 1},
		{
			name:  "the tick an event names a pod of the Instance is left to the next pass, which is held",
			ticks: []stagedServing{{claimed: 1, pods: one}, {claimed: 0, pods: one, events: named}, {claimed: 0, pods: one}}, held: 1, trailing: 1,
			refused: []string{servingSays(3, "0 while 1 pod(s) a Service can publish serve")},
		},
		{
			name:  "the tick the pods change is left to the next pass, which is held",
			ticks: []stagedServing{{claimed: 1, pods: one}, {claimed: 1, pods: two}, {claimed: 1, pods: two}}, held: 1, trailing: 1,
			refused: []string{servingSays(3, "1 while 2 pod(s) a Service can publish serve")},
		},
		{
			name: "only the tick in the middle is refused, and by its number", ticks: servingTicks(one, 1, 1, 2, 1), held: 3,
			refused: []string{servingSays(3, "2 while 1 pod(s) are standing, Ready and gated")},
		},
	}
}

// TestTheServingCountOnStagedPictures holds the watch to its rules on
// ticks built by hand. A picture that names a refusal is a control: the
// watch must refuse it, in those words and at that tick.
func TestTheServingCountOnStagedPictures(t *testing.T) {
	for _, picture := range servingRules() {
		t.Run(picture.name, func(t *testing.T) {
			read := readStagedServing(picture.ticks)
			if says := read.says(); !slices.Equal(says, picture.refused) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(picture.refused, "\n"), strings.Join(says, "\n"))
			}
			if read.held != picture.held || read.trailing != picture.trailing {
				t.Errorf("the watch holds %d row(s) to their pods and leaves %d to the next pass, and the picture has %d and %d",
					read.held, read.trailing, picture.held, picture.trailing)
			}
		})
	}
}

func TestTerminalPodsWithReadyReports(t *testing.T) {
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		t.Run(string(phase), func(t *testing.T) {
			pod := servingPodOf("a", replay.DefaultRunner)
			pod.Status.Phase = phase
			pods := []*corev1.Pod{pod}
			for _, tc := range []struct {
				count    int32
				findings int
			}{{0, 0}, {1, 1}} {
				read := readStagedServing(servingTicks(pods, tc.count, tc.count))
				if read.held != 1 || len(read.refused) != tc.findings {
					t.Errorf("row reports %d serving pods: checked %d rows and found %v", tc.count, read.held, read.says())
				}
			}
			var rotation rotationWatch
			rotation.observe(replay.TickView{
				Tick: 1, Rows: []types.InstanceStatus{{Index: 0, Phase: types.InstancePhaseReady}},
				Pods: map[int32][]*corev1.Pod{0: pods}, Spec: replay.TickSpec{PodsPerInstance: 1},
			})
			if rotation.read.held != 1 || len(rotation.read.refused) != 1 {
				t.Errorf("a Ready row with one terminal pod passed the rotation check: %+v", rotation.read)
			}
			if _, ready := readyWindowReadySince(pod); ready {
				t.Error("a terminal pod started the availability clock")
			}
		})
	}
}
