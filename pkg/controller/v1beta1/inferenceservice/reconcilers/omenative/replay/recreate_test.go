package replay

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const firstEnginePod = "svc-a-engine-0-default-0"
const nextEnginePod = "svc-a-engine-1-default-0"
const revertEngine = "spec.revision[revert]: {component: engine, image: registry.example.com/runtime:v1}"
const deletingEngine = "member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}"
const engineReady = "member.readyOnTarget: {component: engine, index: 0}"
const finishEngine = "member.oldPodsGone: {component: engine, index: 0}"

func recreateViews(t *testing.T, walk string) []TickView {
	t.Helper()
	var views []TickView
	if _, err := runWalk(t, walk, func(view TickView) { views = append(views, view) }); err != nil {
		t.Fatal(err)
	}
	return views
}

func requirePodSet(t *testing.T, view TickView, name string, setNumber int64) *corev1.Pod {
	t.Helper()
	pod := enginePods(view)[name]
	if pod == nil {
		t.Fatalf("tick %d has no pod named %s", view.Tick, name)
	}
	if got, ok := query.InstanceIncarnationFromLabels(pod); !ok || got != setNumber {
		t.Fatalf("tick %d pod %s carries set number %d, want %d", view.Tick, name, got, setNumber)
	}
	return pod
}

func TestRecreateReusesANameAndRevisionWithANewUID(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{recreateStart}, []string{revertEngine}, nil, []string{oldEngineGone, newEnginePod})
	views := recreateViews(t, walk)
	old := requirePodSet(t, views[4], firstEnginePod, 1)
	newPod := requirePodSet(t, views[5], firstEnginePod, 3)
	row := engineRow(t, views[5], 0)
	if old.UID == newPod.UID || old.Labels[query.LabelRevisionHash] != newPod.Labels[query.LabelRevisionHash] {
		t.Errorf("rebuilding on the original revision gave pod UIDs %s and %s, labels %v and %v", old.UID, newPod.UID, old.Labels, newPod.Labels)
	}
	if row.Incarnation != 3 || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.PodCount != 1 || row.ServingPodCount != 0 {
		t.Errorf("the third pod set should be starting at the original name: %+v", row)
	}
}

func TestRecreateWaitsForTheDeletingPod(t *testing.T) {
	t.Run("image edit", func(t *testing.T) { checkRecreateWaitsForDeletion(t, recreateWalk) })
	t.Run("annotation edit", func(t *testing.T) { checkRecreateWaitsForDeletion(t, recreateAnnotationWalk()) })
}

func recreateAnnotationWalk() string {
	return strings.Replace(recreateWalk, "spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}",
		"spec.templateAnnotations: {annotations: {engine: {release: two}}}", 1)
}

func TestRecreateKeepsTheOldPodUntilItsBatchLandsOnTheRestoredTemplate(t *testing.T) {
	edit := "pod.image: {component: engine, index: 0, image: example.com/runner:other}"
	revert := "spec.templateAnnotations: {annotations: {engine: {release: null}}}"
	base := strings.Replace(recreateAnnotationWalk(), "  service:\n", "  service:\n    containerName: ome-container\n", 1)
	walk := withRecreateTicks(base, nil, []string{edit, recreateStart},
		[]string{"ir.straggling: {component: engine, trailing: 1}"}, []string{revert}, nil,
		[]string{"ir.converged: {component: engine}"})
	views := recreateViews(t, walk)
	old := requirePodSet(t, views[3], firstEnginePod, 1)
	trailing := requirePodSet(t, views[4], old.Name, 1)
	row := engineRow(t, views[4], 0)
	if old.UID != trailing.UID || trailing.Spec.Containers[0].Image != "example.com/runner:other" ||
		row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.Incarnation != 2 {
		t.Fatalf("while the other Instance finishes, pod %s requests %s and its row reads %+v", trailing.UID, trailing.Spec.Containers[0].Image, row)
	}
	done := views[len(views)-1]
	fresh := requirePodSet(t, done, old.Name, 3)
	if fresh.UID == old.UID || fresh.Labels[query.LabelRevisionHash] != old.Labels[query.LabelRevisionHash] ||
		fresh.Spec.Containers[0].Image != done.Replicas[v1beta1.EngineComponent].Spec.Runners[0].Template.Spec.Containers[0].Image {
		t.Errorf("rebuilding the original revision gave pod %s, image %s and labels %v", fresh.UID, fresh.Spec.Containers[0].Image, fresh.Labels)
	}
}

func checkRecreateWaitsForDeletion(t *testing.T, base string) {
	t.Helper()
	base = strings.Replace(base, "timeline:", "  replicas:\n    engine: {nodeName: node-a}\ntimeline:", 1)
	grace := withRecreateTicks(base, nil, []string{recreateStart}, []string{deletingEngine}, nil)
	_, err := runWalk(t, grace+"      - "+newEnginePod+"\n", nil)
	if err == nil || !strings.Contains(err.Error(), "old pod") {
		t.Fatalf("creating a replacement during the grace period returned %v", err)
	}
	walk := withRecreateTicks(base, nil, []string{recreateStart}, []string{deletingEngine}, nil,
		[]string{oldEngineGone}, []string{newEnginePod}, []string{engineReady, finishEngine})
	views := recreateViews(t, walk)
	started := engineRow(t, views[3], 0)
	old := requirePodSet(t, views[3], firstEnginePod, 1)
	deadline := metav1.NewTime(views[4].Now.Add(30 * time.Second))
	for _, view := range views[4:6] {
		pod := requirePodSet(t, view, old.Name, 1)
		if pod.UID != old.UID || !pod.DeletionTimestamp.Equal(&deadline) || !podreadiness.IsContainersReady(pod) || isReady(pod) || podreadiness.IsServing(pod) ||
			pod.Annotations["release"] != old.Annotations["release"] || pod.Labels[query.LabelRevisionHash] != old.Labels[query.LabelRevisionHash] {
			t.Fatalf("tick %d: the old pod should keep running outside service until %s: %+v", view.Tick, deadline, pod)
		}
		checkRecreateDuringGrace(t, view, started)
	}
	if row := engineRow(t, views[6], 0); row.PodCount != 0 || !equality.Semantic.DeepEqual(row.Operation, started.Operation) {
		t.Fatalf("removing the old pod should leave its drain open: %+v", row)
	}
	fresh := requirePodSet(t, views[7], old.Name, 2)
	template := views[7].Replicas[v1beta1.EngineComponent].Spec.Runners[0].Template
	if fresh.Annotations["release"] != template.Annotations["release"] || fresh.Spec.Containers[0].Image != template.Spec.Containers[0].Image {
		t.Error("the replacement should start on the projected template")
	}
	if fresh.UID == old.UID || fresh.DeletionTimestamp != nil || isReady(fresh) || engineRow(t, views[8], 0).Operation != nil {
		t.Error("the replacement must start with a new UID and finish its drain once it serves")
	}
}

func checkRecreateDuringGrace(t *testing.T, view TickView, started v1beta1.OMENativeInstanceStatus) {
	t.Helper()
	row := engineRow(t, view, 0)
	status := view.Replicas[v1beta1.EngineComponent].Status
	if status.ReadyReplicas != 2 || status.AvailableReplicas != 1 || status.ServingReplicas != 1 ||
		row.PodCount != 1 || row.AvailablePodCount != 0 || row.ServingPodCount != 0 {
		t.Errorf("tick %d: got %d Ready, %d available, %d serving replicas, row %+v", view.Tick, status.ReadyReplicas, status.AvailableReplicas, status.ServingReplicas, row)
	}
	if row.Phase != v1beta1.OMENativeInstanceUpdating || row.Incarnation != 2 || row.RunningRevision != started.RunningRevision ||
		row.TargetRevision != started.TargetRevision || !equality.Semantic.DeepEqual(started.Operation, row.Operation) {
		t.Errorf("tick %d: the same drain must stay open while the pod terminates: %+v", view.Tick, row)
	}
}

func TestRecreateRollsATemplateAnnotationInBatches(t *testing.T) {
	walk := withRecreateTicks(recreateAnnotationWalk(), nil, []string{"ir.straggling: {component: engine, trailing: 1}"},
		[]string{recreateStart}, []string{"ir.converged: {component: engine}"})
	views := recreateViews(t, walk)
	old := requirePodSet(t, views[2], firstEnginePod, 1)
	peer := requirePodSet(t, views[3], nextEnginePod, 2)
	if requirePodSet(t, views[3], old.Name, 1).UID != old.UID || peer.UID == requirePodSet(t, views[2], peer.Name, 1).UID {
		t.Fatal("only Instance 1 should have a replacement after the first batch")
	}
	row := engineRow(t, views[4], 0)
	if row.Operation == nil || row.Operation.Step != types.UpdateStepDrain || row.RunningRevision == row.TargetRevision ||
		requirePodSet(t, views[4], old.Name, 1).UID != old.UID {
		t.Fatalf("Instance 0 must drain on its original pod before the second batch lands: %+v", row)
	}
	done := views[5]
	fresh := requirePodSet(t, done, old.Name, 2)
	if fresh.UID == old.UID || requirePodSet(t, done, peer.Name, 2).UID != peer.UID {
		t.Error("the second batch should replace only Instance 0")
	}
	for _, pod := range []*corev1.Pod{peer, fresh} {
		if pod.Spec.Containers[0].Image != old.Spec.Containers[0].Image || pod.Annotations["release"] != "two" ||
			pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(row.TargetRevision) {
			t.Errorf("pod %s should run the same image on the annotated revision", pod.Name)
		}
	}
	if engineRow(t, done, 0).Operation != nil || done.Replicas[v1beta1.EngineComponent].Status.CurrentRevision != row.TargetRevision {
		t.Error("settling the last batch should close its drain and promote the annotated revision")
	}
}

func requireRecreatePlan(t *testing.T, before TickView, component v1beta1.ComponentType) {
	t.Helper()
	allowed, _, reason := coordination.EvaluateReplicaPlanGate(before.Service, before.Replicas[component])
	if !allowed {
		t.Fatalf("after tick %d, OME refused the %s rebuild: %s", before.Tick, component, reason)
	}
}
