package ops

import (
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// rolledPodPicture describes a member of the target set or a pod left over from another revision.
type rolledPodPicture struct {
	name                         string
	worker                       bool
	ready, containersReady, gate corev1.ConditionStatus
	deleting                     bool
	revision                     string
}

func (p rolledPodPicture) pod(target string, at time.Time) *corev1.Pod {
	revision := target
	if p.revision != "" {
		revision = p.revision
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: p.name, Labels: map[string]string{
			query.LabelRevisionHash: query.RevisionHashFromControllerRevisionName(revision),
		}},
		Spec: corev1.PodSpec{ReadinessGates: []corev1.PodReadinessGate{{ConditionType: query.ServingConditionType}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: p.ready, LastTransitionTime: metav1.NewTime(at)},
			{Type: corev1.ContainersReady, Status: p.containersReady, LastTransitionTime: metav1.NewTime(at)},
			{Type: query.ServingConditionType, Status: p.gate, LastTransitionTime: metav1.NewTime(at)},
		}},
	}
	if p.worker {
		pod.Labels[query.LabelRunner] = workload.RunnerWorker
	}
	if p.deleting {
		pod.DeletionTimestamp = &metav1.Time{Time: at}
	}
	return pod
}

// Each member of a moved set needs both Ready and the serving gate before the set can serve.
func TestRolledInstanceNotServing_TheBarAMovedSetIsReadAt(t *testing.T) {
	const target = "svc-decoder-rev-b"
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	serving := rolledPodPicture{name: "leader", ready: yes, containersReady: yes, gate: yes}
	for _, tc := range []struct {
		name       string
		pods       []rolledPodPicture
		notServing bool
	}{
		{name: "a pod Ready with the gate serves", pods: []rolledPodPicture{serving}},
		{name: "a pod whose containers are not ready does not serve", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: no, gate: yes}}, notServing: true},
		{name: "a pod the engine holds out of rotation does not serve", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: no}}, notServing: true},
		{name: "a pod still Ready whose gate the engine turned off does not serve", pods: []rolledPodPicture{{name: "leader", ready: yes, containersReady: yes, gate: no}}, notServing: true},
		{name: "a pod whose Ready the node took away does not serve", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes}}, notServing: true},
		{name: "a gang with every member Ready serves", pods: []rolledPodPicture{serving, {name: "worker", worker: true, ready: yes, containersReady: yes, gate: yes}}},
		{name: "a gang whose worker's gate the engine turned off does not serve", pods: []rolledPodPicture{serving, {name: "worker", worker: true, ready: yes, containersReady: yes, gate: no}}, notServing: true},
		{name: "a gang whose worker's Ready the node took away does not serve", pods: []rolledPodPicture{serving, {name: "worker", worker: true, ready: no, containersReady: yes, gate: yes}}, notServing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readySince := metav1.NewTime(now.Add(-time.Hour))
			row := &workload.InstanceStatus{Index: 0, Phase: workload.InstancePhaseReady, RunningRevision: target, ReadySince: &readySince}
			pods := make([]*corev1.Pod, 0, len(tc.pods))
			for _, p := range tc.pods {
				pods = append(pods, p.pod(target, now.Add(-time.Minute)))
			}
			got, _, why := RolledInstanceNotServing(row, target, now.Add(-2*time.Hour), pods, int32(len(pods)), 60, now)
			if got != tc.notServing {
				t.Fatalf("not serving = %t (%q), want %t", got, why, tc.notServing)
			}
		})
	}
}

// The hold names only the target pods whose containers and gates still report ready.
func TestRolledPodsNotReadyAlone_NamesThePodsOnlyReadyKeepsOut(t *testing.T) {
	const target, other = "svc-decoder-rev-b", "svc-decoder-rev-a"
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	serving := rolledPodPicture{name: "leader", ready: yes, containersReady: yes, gate: yes}
	onAStoppedNode := rolledPodPicture{name: "worker", worker: true, ready: no, containersReady: yes, gate: yes}
	for _, tc := range []struct {
		name string
		pods []rolledPodPicture
		want []string
	}{
		{name: "every pod Ready", pods: []rolledPodPicture{serving}},
		{name: "a pod on a stopped node", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes}}, want: []string{"Pod leader reports Ready=False"}},
		{name: "a gang's worker on a stopped node", pods: []rolledPodPicture{serving, onAStoppedNode}, want: []string{"Pod worker reports Ready=False"}},
		{name: "both pods of a gang on stopped nodes", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes}, onAStoppedNode}, want: []string{"Pod leader reports Ready=False", "Pod worker reports Ready=False"}},
		{name: "a pod being deleted on a stopped node", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: yes, deleting: true}}, want: []string{"Pod leader reports Ready=False"}},
		{name: "a pod that fails its probe", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: no, gate: yes}}},
		{name: "a pod the engine holds out of rotation", pods: []rolledPodPicture{{name: "leader", ready: no, containersReady: yes, gate: no}}},
		{name: "a pod of another revision on a stopped node", pods: []rolledPodPicture{serving, {name: "old", ready: no, containersReady: yes, gate: yes, revision: other}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pods := []*corev1.Pod{nil}
			for _, p := range tc.pods {
				pods = append(pods, p.pod(target, at))
			}
			if got := RolledPodsNotReadyAlone(target, pods); !slices.Equal(got, tc.want) {
				t.Fatalf("named %v, want %v", got, tc.want)
			}
		})
	}
}

// A surge can continue with a stopped member only when every other required pod can serve.
func TestRolledInstanceHoldsSlot_SurgeBesideAStoppedNode(t *testing.T) {
	const target = "svc-decoder-rev-b"
	now := time.Now()
	yes, no := corev1.ConditionTrue, corev1.ConditionFalse
	stopped := rolledPodPicture{name: "worker", ready: no, containersReady: yes, gate: yes}.pod(target, now)
	serving := rolledPodPicture{name: "leader", ready: yes, containersReady: yes, gate: yes}.pod(target, now)
	deleting := stopped.DeepCopy()
	deleting.DeletionTimestamp = &metav1.Time{Time: now}
	failed := serving.DeepCopy()
	failed.Status.Phase = corev1.PodFailed
	other := stopped.DeepCopy()
	other.Labels[query.LabelRevisionHash] = query.RevisionHashFromControllerRevisionName("svc-decoder-rev-a")
	gated := stopped.DeepCopy()
	gated.Spec.ReadinessGates = append(gated.Spec.ReadinessGates, corev1.PodReadinessGate{ConditionType: "example.com/approved"})
	for _, tc := range []struct {
		name  string
		pods  []*corev1.Pod
		holds bool
	}{
		{"one stopped worker", []*corev1.Pod{serving, stopped}, false},
		{"one stopped worker waiting for deletion", []*corev1.Pod{serving, deleting}, false},
		{"the leader is missing", []*corev1.Pod{stopped}, true},
		{"one pod cannot account for two members", []*corev1.Pod{stopped, stopped}, true},
		{"the leader has failed but still reports Ready", []*corev1.Pod{failed, stopped}, true},
		{"only the old worker lost Ready", []*corev1.Pod{serving, other}, true},
		{"another gate keeps the worker out", []*corev1.Pod{serving, gated}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: target}
			got, _, why := RolledInstanceHoldsSlot(row, target, time.Time{}, tc.pods, 2, 0, now, true)
			if got != tc.holds {
				t.Fatalf("surge slot held = %t (%s), want %t", got, why, tc.holds)
			}
		})
	}
}

func TestRolledInstanceOnANodeWithUnknownPodPhase(t *testing.T) {
	const target = "svc-decoder-rev-b"
	now := time.Now()
	pod := rolledPodPicture{name: "worker", ready: corev1.ConditionFalse, containersReady: corev1.ConditionTrue, gate: corev1.ConditionTrue}.pod(target, now)
	pod.Status.Phase = corev1.PodUnknown
	pods := []*corev1.Pod{pod}
	row := &workload.InstanceStatus{Phase: workload.InstancePhaseReady, RunningRevision: target}

	if held, _, _ := RolledInstanceHoldsSlot(row, target, time.Time{}, pods, 1, 0, now, false); !held {
		t.Error("a drain-first update must wait while the worker lacks Ready")
	}
	if held, _, _ := RolledInstanceHoldsSlot(row, target, time.Time{}, pods, 1, 0, now, true); held {
		t.Error("the surge must be able to start a replacement beside the stopped worker")
	}
	if got := RolledPodsNotReadyAlone(target, pods); !slices.Equal(got, []string{"Pod worker reports Ready=False"}) {
		t.Errorf("pod report = %v, want the worker's Ready condition", got)
	}
}
