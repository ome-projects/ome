package replay

import (
	"context"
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

const deletingEngine = "member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}"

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

// A rebuild follows its replica's timeout through readiness, failure and retry.

func TestRecreateUsesTheReplicasReadyTimeout(t *testing.T) {
	ctx := context.Background()
	s, err := Parse([]byte(recreateWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	m := d.members[v1beta1.EngineComponent]
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		t.Fatal(err)
	}
	timeout := 37 * time.Second
	ir.Spec.Lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: timeout}
	row := m.row(0)
	if err := d.startRecreate(ctx, ir, m, row, m.target, podDrainDelays{}); err != nil {
		t.Fatal(err)
	}
	deadline := metav1.NewTime(d.clock.Now().Add(timeout))
	if !row.recreate.Deadline.Equal(&deadline) {
		t.Errorf("the replica allows %s to become Ready: got deadline %s, want %s", timeout, row.recreate.Deadline, deadline)
	}
}

func TestRecreateWaitReasonBelongsToThePodThatWaits(t *testing.T) {
	waiting := "member.surgePodCreated: {component: engine, index: 0, waiting: ImagePullBackOff}"
	walk := withRecreateTicks(recreateWalk, []string{oldEngineGone, waiting}, []string{revertEngine}, nil)
	views := recreateViews(t, walk)
	first, next := engineRow(t, views[2], 0), engineRow(t, views[4], 0)
	if first.Operation == nil || first.Operation.Waiting != "ImagePullBackOff" {
		t.Fatalf("the first replacement should report its image pull failure: %+v", first.Operation)
	}
	if next.Incarnation != first.Incarnation+1 || next.Operation == nil || next.Operation.Waiting != "" {
		t.Errorf("the next rebuild should start without a wait reason: %+v", next.Operation)
	}
}

func TestRecreateClosesWhenTheRebuiltRowServes(t *testing.T) {
	start := "member.recreateStarted: {component: engine, index: 1}"
	for _, tc := range []struct {
		name   string
		finish []string
	}{
		{"converged", []string{"ir.converged: {component: engine}"}},
		{"straggling", []string{"ir.straggling: {component: engine, trailing: 1}"}},
		{"capacity reached", []string{"capacity.reached: {component: engine}"}},
		{"old pods gone", []string{oldEngineGone, newEnginePod, engineReady, finishEngine}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.ReplaceAll(withRecreateTicks(recreateWalk, []string{start}, tc.finish), "index: 0", "index: 1")
			done := lastTick(t, walk)
			row := engineRow(t, done, 1)
			requirePodSet(t, done, nextEnginePod, 2)
			if row.Incarnation != 2 || row.Operation != nil || row.Phase != v1beta1.OMENativeInstanceReady ||
				row.RunningRevision != done.Replicas[v1beta1.EngineComponent].Status.UpdateRevision {
				t.Fatalf("the rebuilt row should be Ready on the target revision: %+v", row)
			}
			_, err := runWalk(t, walk+"  - tick: 5\n    events:\n      - "+start+"\n", nil)
			if err == nil || !strings.Contains(err.Error(), "already runs") {
				t.Errorf("starting the completed rebuild again returned %v", err)
			}
		})
	}
}

func TestRecreateFailureAllowsANewAttempt(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{recreateStart, oldEngineGone},
		[]string{"member.failed: {component: engine, index: 0, reason: DeadlineExceeded}"}, []string{recreateStart})
	views := recreateViews(t, walk)
	failed, next := engineRow(t, views[3], 0), engineRow(t, views[4], 0)
	if failed.Phase != v1beta1.OMENativeInstanceFailed || failed.Operation != nil ||
		next.Incarnation != 3 || next.Operation == nil || next.Operation.Step != types.UpdateStepDrain {
		t.Errorf("the failed second set must leave room for a third: failed %+v, next %+v", failed, next)
	}
}

func TestSurgeAfterRecreateKeepsThePodSetNumber(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{oldEngineGone, newEnginePod, engineReady, finishEngine},
		[]string{"spec.strategy: {component: engine, strategy: SurgeThenDrain}"},
		[]string{"spec.revision[new]: {component: engine, image: registry.example.com/runtime:v3}"}, []string{newEnginePod})
	view := lastTick(t, walk)
	requirePodSet(t, view, firstEnginePod, 2)
	requirePodSet(t, view, "svc-a-engine-0-default-1", 2)
	row := engineRow(t, view, 0)
	if row.Incarnation != 2 || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge || row.PodCount != 2 {
		t.Errorf("the surge should add a pod beside the rebuilt pod in set 2: %+v", row)
	}
}

func TestRecreateWithAFailedSurgeReplacement(t *testing.T) {
	failed := []string{
		"member.failed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}",
		"member.failed: {component: engine, index: 2, reason: DeadlineExceeded, unrecorded: true}",
		"spec.strategy: {component: engine, strategy: RecreatePod}",
	}
	start := []string{recreateStart, oldEngineGone}
	giveUp := "member.surgeFailed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}"
	t.Run("replacement leaves before the source starts", func(t *testing.T) {
		view := lastTick(t, withRecreateTicks(failedGangSurgeWalk, failed, start, []string{giveUp}))
		row := engineRow(t, view, 0)
		if row.Phase != v1beta1.OMENativeInstanceUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
			row.Incarnation != 2 || row.PodCount != 0 || len(recreateRows(t, view.Replicas[v1beta1.EngineComponent])) != 2 {
			t.Errorf("removing the failed extra row must leave the source draining with zero pods: %+v", row)
		}
	})
	t.Run("source serves before the replacement leaves", func(t *testing.T) {
		views := recreateViews(t, withRecreateTicks(failedGangSurgeWalk, failed, start, []string{newEnginePod, engineReady, finishEngine}, []string{giveUp}))
		view := views[4]
		source, extra := engineRow(t, view, 0), engineRow(t, view, 2)
		if source.Phase != v1beta1.OMENativeInstanceReady || source.ServingPodCount != 1 || source.Operation != nil ||
			extra.Phase != v1beta1.OMENativeInstanceFailed || extra.ServingPodCount != 0 {
			t.Errorf("the rebuilt source should serve while the failed extra row stays separate: source %+v, extra %+v", source, extra)
		}
		if done := engineRow(t, views[5], 0); !source.ReadySince.Equal(done.ReadySince) ||
			len(recreateRows(t, views[5].Replicas[v1beta1.EngineComponent])) != 2 {
			t.Error("removing the failed extra row should keep the source's Ready time")
		}
	})
}
