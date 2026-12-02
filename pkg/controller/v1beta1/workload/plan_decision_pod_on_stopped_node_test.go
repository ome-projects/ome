package workload_test

import (
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Three Instances roll one at a time. The hold carries the moved pod's own reason and message.
func TestPlan_Update_NamesThePodOfAMovedInstanceOnAStoppedNode(t *testing.T) {
	target := updateTarget()
	in := minimalInput(t)
	forbidMutations(t, &in)
	in.StuckPodGrace = time.Minute
	in.DesiredSpec.Replicas = 3
	readySince := metav1.NewTime(time.Now().Add(-time.Hour))
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 0, RunningRevision: target.Name, ReadySince: &readySince},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1, RunningRevision: crashLoopRepairRevision},
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  3,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategyRecreatePod,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
		},
	}
	for idx := int32(0); idx < 3; idx++ {
		plan.Instances = append(plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	// The stopped kubelet's last report stands on the pod: its containers
	// ready and the serving gate on. Ready alone is False.
	stopped := podOnRevision(servingEnginePod(0), target.Name)
	for i := range stopped.Status.Conditions {
		if cond := &stopped.Status.Conditions[i]; cond.Type == corev1.PodReady {
			cond.Reason, cond.Message = "HeartbeatMissed", "The node missed its last report"
			cond.Status, cond.LastTransitionTime = corev1.ConditionFalse, metav1.NewTime(time.Now().Add(-10*time.Minute))
		}
	}
	running := in.DesiredSpec.PodSpec.DeepCopy()
	running.Containers[0].Image = "test:v0"
	d := planTargetOrFail(t, in, plan, target, planSnapshotWithRevisions(in,
		map[int32][]*corev1.Pod{0: {stopped}, 1: {servingEnginePod(1)}, 2: {servingEnginePod(2)}}, map[string]*corev1.PodSpec{crashLoopRepairRevision: running}))
	ua := findAction(d, workload.ActionUpdate)
	if ua == nil {
		t.Fatalf("want an update action; actions = %v", actionKinds(d))
	}
	if got, want := ua.Update.RolledNotServing, []int32{0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("RolledNotServing = %v, want %v: Ready is False on the moved Instance's pod", got, want)
	}
	if got, want := ua.Update.RolledPodReports, []string{"Pod " + stopped.Name + " reports Ready=False (HeartbeatMissed) The node missed its last report"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("RolledPodReports = %v, want %v", got, want)
	}
}
