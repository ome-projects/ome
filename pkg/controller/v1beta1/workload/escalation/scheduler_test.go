package escalation

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A placement wait belongs to the build the scheduler refused.

func TestDomainWaitBelongsToTheRefusedBuild(t *testing.T) {
	row := types.InstanceStatus{Incarnation: 2, TargetRevision: "example-engine-v2",
		Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{query.AnnotationRebuildDomainGrace: "1m"},
		Labels:      map[string]string{query.LabelInstanceIncarnation: "2", query.LabelRevisionHash: "v2"},
	}}
	grace := rebuiltPodGrace(row, pod)
	if grace != time.Minute || schedulerHoldGrace(types.ReconcileInput{}, "", nil, grace) != time.Minute {
		t.Fatal("an existing pod must keep its bound if the configuration is cleared")
	}
	if got := schedulerHoldGrace(types.ReconcileInput{UnschedulableGrace: time.Second}, "", nil, grace); got != time.Second {
		t.Fatalf("placement wait = %s, want the shorter general grace", got)
	}
	now := metav1.Now()
	if got := schedulerHoldGrace(types.ReconcileInput{}, "", []*corev1.Pod{{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}}}, grace); got != grace {
		t.Fatal("a terminating peer cannot make the recorded placement wait unbounded")
	}
	peers := []*corev1.Pod{{}, pod}
	if got := blamedForHold(&row, peers, 2, InstanceEvidence{Unschedulable: pod}); len(got) != 1 || got[0] != pod {
		t.Fatal("a scheduled peer's container failure cannot explain this placement refusal")
	}
	row.Incarnation++
	if rebuiltPodGrace(row, pod) != 0 {
		t.Fatal("a retry inherited the wait from the previous build")
	}
	row.Incarnation--
	row.TargetRevision = "example-engine-v3"
	if rebuiltPodGrace(row, pod) != 0 {
		t.Fatal("a different target inherited the earlier pod's wait")
	}
}
