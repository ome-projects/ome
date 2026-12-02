package inferencereplica

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// queueObjects are a LocalQueue named queue in ns whose ClusterQueue lists
// slice-check when listed is set.
func queueObjects(queue string, listed bool) []client.Object {
	cq := &kueue.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: queue + "-cq"}}
	if listed {
		cq.Spec.AdmissionChecksStrategy = &kueue.AdmissionChecksStrategy{AdmissionChecks: []kueue.AdmissionCheckStrategyRule{{Name: "slice-check"}}}
	}
	return []client.Object{cq, &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: queue, Namespace: "ns"},
		Spec:       kueue.LocalQueueSpec{ClusterQueue: kueue.ClusterQueueReference(cq.Name)},
	}}
}

// queuedReplica is the fixture's replica, whose pods carry queue's label
// when queue is not empty.
func queuedReplica(queue string) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-engine", Namespace: "ns", UID: "uid-llama-engine"},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: v1beta1.EngineComponent,
			Runners:   []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}},
		},
	}
	if queue != "" {
		ir.Spec.Runners[0].Template.Labels = map[string]string{constants.KueueQueueLabelKey: queue}
	}
	return ir
}

func (f answerFixture) queue(t *testing.T, ir *v1beta1.InferenceReplica, pods ...*corev1.Pod) *sliceQueue {
	t.Helper()
	p, err := sliceprovision.New(f.pass.reconciler.TPUSliceProvisioning, f.c, f.c, f.c, sliceprovision.Owner{Kind: irKind, Namespace: ir.Namespace, Name: ir.Name, UID: ir.UID})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	q, err := f.pass.reconciler.newSliceQueue(context.Background(), ir, p, pods)
	if err != nil {
		t.Fatalf("newSliceQueue: %v", err)
	}
	return q
}

func TestSliceQueueGoverns(t *testing.T) {
	single := workloadtypes.InstancePlan{Index: 0, Runners: []workloadtypes.RunnerPlan{{Name: workloadtypes.RunnerDefault, Size: 1}}}
	gang := workloadtypes.InstancePlan{Index: 1, Incarnation: 2, Runners: []workloadtypes.RunnerPlan{{Name: workloadtypes.RunnerLeader, Size: 1}, {Name: workloadtypes.RunnerWorker, Size: 1}}}
	input := workloadtypes.ReconcileInput{Key: workloadtypes.Key{Namespace: "ns", OwnerName: "llama", Component: workloadtypes.ComponentEngine}}
	admitted := &kueue.Workload{ObjectMeta: metav1.ObjectMeta{Name: query.KueuePodGroupName("llama", workloadtypes.ComponentEngine, 1, 2), Namespace: "ns"}}
	admitted.Status.Conditions = []metav1.Condition{{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.Now()}}
	// Kueue keeps Admitted True while it evicts a group and stops its pods,
	// and while a finished or deleted group lingers.
	withCondition := func(t string) *kueue.Workload {
		wl := admitted.DeepCopy()
		wl.Status.Conditions = append(wl.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.Now()})
		return wl
	}
	deleting := admitted.DeepCopy()
	deleting.Finalizers = []string{"example.com/hold"}
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	objs := append(queueObjects("listed", true), queueObjects("unlisted", false)...)
	for _, tc := range []struct {
		name      string
		queue     string
		inst      workloadtypes.InstancePlan
		podGroups bool
		group     *kueue.Workload
		want      bool
	}{
		{name: "a single pod on a listing queue", queue: "listed", inst: single, want: true},
		{name: "no queue label", inst: single},
		{name: "a queue whose ClusterQueue lists no OME check", queue: "unlisted", inst: single},
		{name: "a gang without Kueue pod groups", queue: "listed", inst: gang},
		{name: "a gang in a Kueue pod group", queue: "listed", inst: gang, podGroups: true, want: true},
		{name: "a gang whose pod group is admitted", queue: "listed", inst: gang, podGroups: true, group: admitted},
		{name: "a gang whose admitted pod group is evicted", queue: "listed", inst: gang, podGroups: true, group: withCondition(kueue.WorkloadEvicted), want: true},
		{name: "a gang whose admitted pod group finished", queue: "listed", inst: gang, podGroups: true, group: withCondition(kueue.WorkloadFinished), want: true},
		{name: "a gang whose admitted pod group is being deleted", queue: "listed", inst: gang, podGroups: true, group: deleting, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			all := append([]client.Object{}, objs...)
			if tc.group != nil {
				all = append(all, tc.group.DeepCopy())
			}
			f := newAnswerFixture(t, nil, all...)
			q := f.queue(t, queuedReplica(tc.queue))
			got, err := q.Governs(context.Background(), input, workloadtypes.ComponentPlan{Component: workloadtypes.ComponentEngine, KueuePodGroups: tc.podGroups}, tc.inst)
			if err != nil {
				t.Fatalf("Governs: %v", err)
			}
			if got != tc.want {
				t.Fatalf("Governs = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSliceQueueSlot(t *testing.T) {
	ir := queuedReplica("listed")
	f := newAnswerFixture(t, nil)
	p, err := sliceprovision.New(f.pass.reconciler.TPUSliceProvisioning, f.c, f.c, f.c, sliceprovision.Owner{Kind: irKind, Namespace: ir.Namespace, Name: ir.Name, UID: ir.UID})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	slot := func(i int32) sliceprovision.Slot { return sliceprovision.Slot{Instance: i} }
	after := func(name string, i int32, gated bool) *corev1.Pod {
		pod := gatedPod(name, p.Name(slot(i)), gated)
		pod.Annotations = map[string]string{sliceprovision.AnnotationAfterQuota: "true"}
		return pod
	}
	reservedAt := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	reserved, waiting, admitted, sliceFirst := after("reserved", 0, true), after("waiting", 1, true), after("admitted", 2, false), gatedPod("slice-first", p.Name(slot(3)), true)
	untried, evicted := after("untried", 4, true), after("evicted", 5, true)
	wlReserved := checkWorkload("wl-reserved", true, kueue.CheckStatePending, reserved)
	wlReserved.Status.Conditions[0].LastTransitionTime = metav1.NewTime(reservedAt)
	wlUntried := checkWorkload("wl-untried", false, kueue.CheckStatePending, untried)
	wlUntried.Status.Conditions = nil
	wlEvicted := checkWorkload("wl-evicted", true, kueue.CheckStatePending, evicted)
	wlEvicted.Status.Conditions = append(wlEvicted.Status.Conditions, metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.Now()})
	f = newAnswerFixture(t, nil, reserved, waiting, admitted, sliceFirst, untried, evicted, wlReserved, checkWorkload("wl-waiting", false, kueue.CheckStatePending, waiting), wlUntried, wlEvicted)
	q, err := f.pass.reconciler.newSliceQueue(context.Background(), ir, p, []*corev1.Pod{reserved, waiting, admitted, sliceFirst, untried, evicted})
	if err != nil {
		t.Fatalf("newSliceQueue: %v", err)
	}
	for i, want := range []sliceprovision.SlotQueue{
		{AfterQuota: true, Reserved: true, ReservedSince: reservedAt},
		{AfterQuota: true, Declined: true},
		{AfterQuota: true, Reserved: true},
		{},
		{AfterQuota: true},
		{AfterQuota: true, Declined: true},
	} {
		got := q.Slot(slot(int32(i)))
		if !got.ReservedSince.Equal(want.ReservedSince) {
			t.Errorf("slot %d reserved since %v, want %v", i, got.ReservedSince, want.ReservedSince)
		}
		got.ReservedSince, want.ReservedSince = time.Time{}, time.Time{}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("slot %d mismatch (-want +got):\n%s", i, diff)
		}
	}
}
