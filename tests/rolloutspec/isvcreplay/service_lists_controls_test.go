package isvcreplay_test

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// serviceListControlWalk is the roll the controls break. On several of its
// ticks the Services of two versions of a side each list a pod, and the
// test finds nothing on it.
const serviceListControlWalk = "fifteen-fifteen-surge-and-recreate-one-at-a-time-tolerance-five-engine-first-slow-prefill-protocol-change"

// TestServiceListControls proves that the test of the Service lists
// refuses what it must. The walk as it stands shows nothing. A serving pod
// that loses its version label on one tick in the middle of the roll is
// found on that tick. So is a pod the service controller counts as serving
// while its serving gate carries no condition, which the Service of its
// version does not list.
func TestServiceListControls(t *testing.T) {
	loadScenarios(t)
	recorded := rolloutspec.ReadListRecord(".").Of(serviceListControlWalk)
	if len(recorded) != 1 || recorded[0].Counted != rolloutspec.CountedEveryTick {
		t.Errorf("%s has %d line(s) of %s, want one %s line: pick a roll the test finds nothing on", rolloutspec.ServiceListWalksFileName, len(recorded), serviceListControlWalk, rolloutspec.CountedEveryTick)
	}
	for _, problem := range brokenServiceLists(t, -1, nil) {
		t.Errorf("the walk as it stands: %s", problem)
	}
	tick, problems := serviceListRefusesALostLabel(t)
	for _, complaint := range rolloutspec.ListControlComplaints(problems, tick, rolloutspec.ListServingNotListed+"[no-version-label]") {
		t.Errorf("a serving pod without its version label: %s", complaint)
	}
	t.Logf("a serving pod without its version label on tick %d: %v", tick, problems)
	tick, problems = serviceListRefusesACountWithoutTheGate(t)
	for _, complaint := range rolloutspec.ListControlComplaints(problems, tick, rolloutspec.ListOwnCountDiffers) {
		t.Errorf("a pod counted with no condition on its serving gate: %s", complaint)
	}
	t.Logf("a pod counted with no condition on its serving gate on tick %d: %v", tick, problems)
}

// brokenServiceLists replays the control walk with the Service lists
// alone, changes one pod on one tick and returns what the test says of the
// walk. A tick the walk does not have changes nothing.
func brokenServiceLists(t *testing.T, tick int, change func(*corev1.Pod)) []string {
	t.Helper()
	watch := newServiceListWatch(scenarioNamed(t, serviceListControlWalk))
	observeWalk(t, serviceListControlWalk, func(view replay.TickView) {
		if view.Tick == tick {
			view.Pods = rolloutspec.WithChangedPod(view.Pods, rolloutspec.FirstServingPod(view.Pods), change)
		}
		watch.observe(view)
	})
	return watch.Hold(serviceListControlWalk, rolloutspec.ReadListRecord(".").Of(serviceListControlWalk))
}

// middleOfTheControlRoll is the middle one of the ticks on which two
// Services of one side each list a pod.
func middleOfTheControlRoll(t *testing.T) int {
	t.Helper()
	watch := newServiceListWatch(scenarioNamed(t, serviceListControlWalk))
	observeWalk(t, serviceListControlWalk, watch.observe)
	tick, rolls := watch.MiddleOfTheRoll()
	if !rolls {
		t.Fatalf("on no tick of %s do two Services each list a pod: pick a walk that rolls", serviceListControlWalk)
	}
	return tick
}

// serviceListRefusesALostLabel breaks one tick in the middle of the roll:
// on that tick alone the first serving pod carries no version label. It
// returns the tick and what the test says of the walk.
func serviceListRefusesALostLabel(t *testing.T) (int, []string) {
	t.Helper()
	tick := middleOfTheControlRoll(t)
	return tick, brokenServiceLists(t, tick, func(pod *corev1.Pod) { delete(pod.Labels, query.LabelRevisionHash) })
}

// serviceListRefusesACountWithoutTheGate takes the serving gate's
// condition off the first serving pod on one tick and leaves the pod
// Ready. The service controller still counts the pod, and no kubelet
// would report it Ready, so the Service of its version does not list it.
func serviceListRefusesACountWithoutTheGate(t *testing.T) (int, []string) {
	t.Helper()
	tick := middleOfTheControlRoll(t)
	return tick, brokenServiceLists(t, tick, func(pod *corev1.Pod) {
		pod.Status.Conditions = slices.DeleteFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
			return condition.Type == podreadiness.ConditionType
		})
	})
}
