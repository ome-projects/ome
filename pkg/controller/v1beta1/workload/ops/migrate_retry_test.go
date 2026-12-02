package ops

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestMoveRetryWaitsForAnotherNodeWithTheRequiredHostname(t *testing.T) {
	f := newSinglePodMigFixture(t)
	f.finalizeInstanceResources = func(context.Context, int32) (bool, error) { return true, nil }
	const request = "move"
	clock := armWedgeFixture(t, f, request, 0, "node-a")
	f.desiredPodSpec = legacyTargetSpecImage("example.com/runtime:v2")
	f.target = legacyEnsureTargetCR(t, f.c, f.isvc, f.desiredPodSpec)
	old := driveToSurgePods(t, f, request, 1)[0]
	old.Status.Phase = corev1.PodRunning
	old.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: old.Spec.Containers[0].Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	old.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(clock.Now()),
	}}
	if err := f.c.Status().Update(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	clock.Step(f.stuckPodGrace)
	f.desiredPodSpec = legacyTargetSpecImage("example.com/runtime:v3")
	f.desiredPodSpec.NodeSelector = map[string]string{corev1.LabelHostname: "compute-host"}
	f.target = legacyEnsureTargetCR(t, f.c, f.isvc, f.desiredPodSpec)
	for _, name := range []string{"node-a", "node-b"} {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: f.desiredPodSpec.NodeSelector}}
		if err := f.c.Create(t.Context(), node); err != nil {
			t.Fatal(err)
		}
		f.pass(t, request)
		row := findInstanceStatusOnIRForFixture(t, f, 1)
		got := row.Operation.TargetRevision == f.target.Name
		if got != (name == "node-b") {
			t.Fatalf("after adding %s the move chose version 3 = %t", name, got)
		}
	}
}

func TestMoveRetryChecksEveryPodBeforeDeletingTheDestination(t *testing.T) {
	const corrected = "engine-00000003"
	for _, tc := range []struct {
		name     string
		change   func(*corev1.Pod)
		wantPods int
	}{
		{name: "all pods belong to the failed destination"},
		{name: "one pod belongs to another owner", wantPods: 3, change: func(pod *corev1.Pod) {
			pod.OwnerReferences[0].UID = "another-owner"
		}},
		{name: "one pod runs the corrected version", wantPods: 3, change: func(pod *corev1.Pod) {
			pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(corrected).Hash()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGangMigFixture(t)
			const request = "move"
			f.records = []workload.MigrationRecord{mkMigRecord(request, 0, "node-a")}
			pods := driveToSurgePods(t, f, request, 1)
			if len(pods) != 3 {
				t.Fatalf("the destination has %d pods, want one leader and two workers", len(pods))
			}
			if tc.change != nil {
				pod := pods[len(pods)-1]
				tc.change(pod)
				if err := f.c.Update(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
			}
			input := f.input(t)
			move := migrationPass{
				deps: f.deps(), input: input, record: f.record(t, request), requestUUID: request,
				source: input.ObservedState.Instance(0), surgeIdx: 1, surgePods: pods,
			}
			move.deps.Expectations = workload.NewExpectations()
			if err := move.finishDestinationRetry(t.Context(), corrected); err != nil {
				t.Fatal(err)
			}
			remaining := migPodsForInstance(t, f, 1)
			if len(remaining) != tc.wantPods {
				t.Fatalf("the retry left %d destination pods, want %d", len(remaining), tc.wantPods)
			}
			for _, pod := range remaining {
				if pod.DeletionTimestamp != nil {
					t.Errorf("the retry requested deletion of %s", pod.Name)
				}
			}
		})
	}
}

func TestMoveKeepsADestinationWhosePodChangedAfterTheRead(t *testing.T) {
	f := newSinglePodMigFixture(t)
	const request = "move"
	f.records = []workload.MigrationRecord{mkMigRecord(request, 0, "node-a")}
	selected := driveToSurgePods(t, f, request, 1)
	input := f.input(t)
	move := migrationPass{
		deps: f.deps(), input: input, record: f.record(t, request), requestUUID: request,
		source: input.ObservedState.Instance(0), surgeIdx: 1, surgePods: selected,
	}
	move.deps.Expectations = workload.NewExpectations()
	live := selected[0].DeepCopy()
	live.Status.Conditions = append(live.Status.Conditions, corev1.PodCondition{
		Type: query.ServingConditionType, Status: corev1.ConditionTrue,
	})
	if err := f.c.Status().Update(t.Context(), live); err != nil {
		t.Fatal(err)
	}
	if err := move.finishDestinationRetry(t.Context(), "engine-00000003"); err != nil {
		t.Fatal(err)
	}
	pods := migPodsForInstance(t, f, 1)
	if len(pods) != 1 || pods[0].UID != live.UID || pods[0].DeletionTimestamp != nil {
		t.Fatal("the retry removed a pod that received permission to serve after the live read")
	}
}
