package gang

import (
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func placedPair(t *testing.T) *gangWrite {
	t.Helper()
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "example", UID: "owner-a"}}
	input := &workload.ReconcileInput{OwnerObject: owner, Key: workload.Key{OwnerName: owner.Name}}
	shared := &gangPassShared{input: input, plan: workload.ComponentPlan{Component: workload.ComponentEngine, TopologyKey: "rack"}}
	inst := &workload.InstancePlan{Runners: []workload.RunnerPlan{{Name: workload.RunnerLeader, Size: 1}, {Name: workload.RunnerWorker, Size: 1}}}
	w := &gangWrite{gangPassShared: shared, inst: inst}
	var nodes []client.Object
	for i, runner := range inst.Runners {
		node := "node-" + strconv.Itoa(i)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            query.PodName(owner.Name, shared.plan.Component, 0, runner.Name, 0),
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(owner, corev1.SchemeGroupVersion.WithKind("ConfigMap"))},
				Labels: map[string]string{query.LabelRunner: runner.Name, query.LabelInstanceIncarnation: "1", query.LabelRevisionHash: "v1",
					query.LabelInstanceIdx: "0", query.LabelManagedBy: query.ManagedByOMENative,
					constants.InferenceServicePodLabelKey: owner.Name, constants.OMEComponentLabel: string(shared.plan.Component)},
				Annotations: map[string]string{query.AnnotationGangPlacementKey: "rack"},
			},
			Spec:   corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Env: []corev1.EnvVar{{Name: query.InstancePodCountEnv, Value: "2"}}}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		w.pods = append(w.pods, pod)
		nodes = append(nodes, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node, Labels: map[string]string{"rack": "west"}}})
	}
	w.deps.Client = fakeclient.New(t, fakeclient.WithObjects(nodes...))
	return w
}

func TestOnlyACompleteRunningGangRecordsItsDomain(t *testing.T) {
	cases := map[string]func(w *gangWrite){
		"missing worker":     func(w *gangWrite) { w.pods = w.pods[:1] },
		"unbound worker":     func(w *gangWrite) { w.pods[1].Spec.NodeName = "" },
		"pending worker":     func(w *gangWrite) { w.pods[1].Status.Phase = corev1.PodPending },
		"failed worker":      func(w *gangWrite) { w.pods[1].Status.Phase = corev1.PodFailed },
		"terminating worker": func(w *gangWrite) { now := metav1.Now(); w.pods[1].DeletionTimestamp = &now },
		"another owner":      func(w *gangWrite) { w.pods[1].OwnerReferences[0].UID = "owner-b" },
		"different build":    func(w *gangWrite) { w.pods[1].Labels[query.LabelInstanceIncarnation] = "2" },
		"different revision": func(w *gangWrite) { w.pods[1].Labels[query.LabelRevisionHash] = "v2" },
		"wrong runner slot":  func(w *gangWrite) { w.pods[1].Labels[query.LabelRunner] = workload.RunnerLeader },
		"two survivors of a gang of four": func(w *gangWrite) {
			for _, pod := range w.pods {
				pod.Spec.Containers[0].Env[0].Value = "4"
			}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			w := placedPair(t)
			change(w)
			if domain, err := w.runningDomain(t.Context(), ""); err != nil || domain != "" {
				t.Fatalf("recorded domain %q, error %v", domain, err)
			}
		})
	}
}

func TestRunningGangNodesMustAgreeOnTheLabel(t *testing.T) {
	for _, labels := range []map[string]string{{"rack": "west"}, {"rack": "east"}, {}} {
		w := placedPair(t)
		node := &corev1.Node{}
		if err := w.deps.Client.Get(t.Context(), client.ObjectKey{Name: "node-1"}, node); err != nil {
			t.Fatal(err)
		}
		node.Labels = labels
		if err := w.deps.Client.Update(t.Context(), node); err != nil {
			t.Fatal(err)
		}
		domain, err := w.runningDomain(t.Context(), "rack=west members=2 build=1")
		if err != nil || (domain != "") != (labels["rack"] == "west") {
			t.Errorf("worker labels %v: record %q, error %v", labels, domain, err)
		}
	}
}

func TestIncompleteNodeObservationKeepsTheLastPlacement(t *testing.T) {
	w := placedPair(t)
	w.pods[1].Spec.NodeName = "node-missing"
	stored := "rack=west members=2 build=1"
	if got, err := w.runningDomain(t.Context(), stored); err != nil || got != stored {
		t.Fatalf("a node missing from the cache erased the PodGroup placement: got %q, error %v", got, err)
	}
}
