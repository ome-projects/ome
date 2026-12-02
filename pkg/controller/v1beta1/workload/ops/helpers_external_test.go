package ops_test

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// These helpers prepare instances and pods for repairs under different rollout conditions.

// isvcReadyAtIncarnation builds an ISVC whose InstanceStatus for engine
// index 0 is Phase=Ready at the given Incarnation — the steady-state from
// which a restart trigger fires.
func isvcReadyAtIncarnation(name, ns string, incarnation int64) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	isvc := minimalISVC(name, ns, 1)
	ir := instanceIR(isvc, workload.ComponentEngine,
		v1beta1.OMENativeInstanceStatus{Index: 0, Incarnation: incarnation, Phase: v1beta1.OMENativeInstanceReady},
	)
	return isvc, ir
}

// podAtIncarnation extends podForInstance to stamp a specific incarnation
// label. Restart pods at the bumped incarnation are distinguished from old
// pods by this label.
func podAtIncarnation(isvc *v1beta1.InferenceService, instanceIdx int32, incarnation int64, ready, serving bool) *corev1.Pod {
	pod := podForInstance(isvc, instanceIdx, ready, serving)
	pod.UID = k8stypes.UID(fmt.Sprintf("%s-%d-%d", isvc.Name, instanceIdx, incarnation))
	pod.Labels[query.LabelInstanceIncarnation] = fmt.Sprintf("%d", incarnation)
	return pod
}

// buildPlanSinglePodEngineForRestart is the per-Restart-test plan builder.
// Same shape as buildPlanSinglePodEngine in create_test.go but reads the
// incarnation from the existing InstanceStatus so subsequent passes drive
// the post-bump value rather than re-stamping 1, and carries the restart
// policy the pod-churn triggers answer to.
func buildPlanSinglePodEngineForRestart(c client.Client, isvc *v1beta1.InferenceService) workload.ComponentPlan {
	plan := buildPlanSinglePodEngine(1)
	plan.RestartPolicy = workload.RestartPolicyRecreateInstance
	for _, s := range instanceStatusesOnIR(c, isvc, workload.ComponentEngine) {
		if s.Index == 0 && s.Incarnation > 0 {
			plan.Instances[0].Incarnation = s.Incarnation
			break
		}
	}
	return plan
}

// makeNewPodReady is the fake kubelet a pass loop needs: on the named pod,
// if it exists and carries the given incarnation label, it synthesizes
// ContainersReady=True once the runtime is up and folds the controller's
// serving gate into PodReady=True once that gate is satisfied — the order
// kubelet writes them in, and the order the promote bar reads them in.
func makeNewPodReady(t *testing.T, c client.Client, ns, name string, incarnation int64) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, pod); err != nil {
		return
	}
	if got := pod.Labels[query.LabelInstanceIncarnation]; got != fmt.Sprintf("%d", incarnation) {
		return
	}
	changed := false
	if !podreadiness.IsContainersReady(pod) {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               corev1.ContainersReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
		})
		changed = true
	}
	if podreadiness.IsServing(pod) && !podreadiness.IsPodReady(pod) {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               corev1.PodReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
		})
		changed = true
	}
	if !changed {
		return
	}
	if err := c.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("synthesize kubelet readiness: %v", err)
	}
}

// Gang-member loss below Phase=Ready.
//
// Under RecreateInstance only Restart bumps the Incarnation, and only the
// bump drains the survivors. A gang that loses a member before it reaches
// Ready therefore needs an owner: if restart detection returned on the
// phase alone, Create's backfill would re-materialize the missing pod at
// the unchanged Incarnation, leaving the survivors holding a topology
// domain the replacement cannot enter. These cases pin the boundary
// between that loss and an Instance that is merely slow to form.

// gangLossRevision is the revision the wedged Instance is both running
// and converging toward — the shape that leaves the update pass nothing
// to adopt.
const gangLossRevision = "engine-c4e45f68"

// gangLossInput builds the ReconcileInput the detector reads: one
// InstanceStatus for index 0 plus any retry blocks.
func gangLossInput(s workload.InstanceStatus, blocks ...workload.RetryBlock) workload.ReconcileInput {
	return workload.ReconcileInput{
		ObservedState: workload.WorkloadObservedState{
			InstanceStatuses: []workload.InstanceStatus{s},
			RetryBlocks:      blocks,
			UpdateRevision:   gangLossRevision,
		},
	}
}

// planGateHolding is a plan gate that admits no start: no run records the
// plan, or the plan does not resolve.
func planGateHolding() (bool, workload.RolloutHoldGate, string) {
	return false, workload.RolloutHoldGate(v1beta1.RolloutHoldGatePlan), "the plan gate admits no start: no run records the plan"
}
