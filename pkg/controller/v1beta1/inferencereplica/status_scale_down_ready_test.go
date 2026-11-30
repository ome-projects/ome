package inferencereplica

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
)

func TestScaleDownKeepsTheReadyConditionFalseBelowTheServingMinimum(t *testing.T) {
	t.Run("evicted pod lost its ready condition", func(t *testing.T) {
		checkScaleDownServingMinimum(t, false)
	})
	t.Run("evicted pod kept its ready condition", func(t *testing.T) {
		checkScaleDownServingMinimum(t, true)
	})
}

func checkScaleDownServingMinimum(t *testing.T, evictedReady bool) {
	t.Helper()
	ir := baselineIR("example-engine", "team-a", 1)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(0))},
	}}
	const revision = "rev-a"
	ir.Status.CurrentRevision = revision
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revision},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revision},
	}
	runner := string(v1beta1.RunnerNameDefault)
	extra := podForIR(ir, 1, runner, 0, true, false)
	evicted := podForIR(ir, 1, runner, 1, evictedReady, false)
	evicted.Status.Phase = corev1.PodFailed
	pods := []*corev1.Pod{podForIR(ir, 0, runner, 0, true, false), extra, evicted}
	r, _ := newReconciler(t)
	publication := statusPublication{
		plan:   testfixture.PlanWithDesiredPods(map[int32]int32{0: 1}),
		pods:   workload.NewCachedSelectorPodObservation(pods, nil),
		target: &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: revision}},
	}
	_, counts, err := r.publish(ir, publication)
	if err != nil {
		t.Fatal(err)
	}
	if counts.ReadyReplicas != 2 || counts.UpdatedReadyReplicas != 2 || counts.ServingReplicas != 0 {
		t.Fatalf("got %d Ready, %d Ready on target and %d serving, want 2, 2 and 0", counts.ReadyReplicas, counts.UpdatedReadyReplicas, counts.ServingReplicas)
	}
	condition := apimeta.FindStatusCondition(ir.Status.Conditions, InferenceReplicaConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonReplicaCountMismatch {
		t.Fatalf("the service requires one serving instance, got Ready condition %+v", condition)
	}
	pods[0] = podForIR(ir, 0, runner, 0, true, true)
	publication.pods = workload.NewCachedSelectorPodObservation(pods, nil)
	if _, _, err := r.publish(ir, publication); err != nil {
		t.Fatal(err)
	}
	condition = apimeta.FindStatusCondition(ir.Status.Conditions, InferenceReplicaConditionReady)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != ReasonMinimumAvailable {
		t.Fatalf("one instance now serves the minimum, got Ready condition %+v", condition)
	}
}
