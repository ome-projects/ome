package isvcreplay_test

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const settlingRuntimeWalk = "fifteen-prefill-and-fifteen-decode-edit-the-runtime-while-settling"

func TestRuntimeImageEditWhilePrefillAndDecodeAreSettling(t *testing.T) {
	s := scenarioNamed(t, settlingRuntimeWalk).scenario
	var initial, last replay.TickView
	writes := 0
	_, err := replay.Run(t.Context(), s, replay.Options{
		ObserveRuntimeEdit: func(before, after map[v1beta1.ComponentType]corev1.Container) {
			writes++
			if err := unchangedRouterRunner(before, after); err != nil {
				t.Fatal(err)
			}
			if !v1beta1.RolloutRunActive(last.Service) {
				t.Fatal("the annotation rollout must be open when the operator edits the runtime")
			}
			for _, side := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				checkSettlingSide(t, initial, last, side)
			}
		},
		Observer: func(v replay.TickView) {
			if initial.Service == nil {
				initial = v
			}
			if len(v.Pods[v1beta1.RouterComponent]) != 0 || v.Replicas[v1beta1.RouterComponent] != nil {
				t.Fatalf("tick %d: the service created a router", v.Tick)
			}
			for _, side := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				pods := v.Pods[side]
				if n := servingRuntimeInstances(initial.Pods[side], pods); len(pods) != 15 || n < 13 || n > 15 {
					t.Fatalf("tick %d: %s has %d pods with %d serving, want 15 pods with 13 to 15 serving", v.Tick, side, len(pods), n)
				}
			}
			last = v
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if writes != 1 || last.Service.Status.Rollout == nil || last.Service.Status.Rollout.ActiveRun != nil ||
		last.Service.Status.Rollout.LastRun == nil || last.Service.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("got %d runtime writes and final rollout %+v, want one write and a completed rollout", writes, last.Service.Status.Rollout)
	}
	for _, side := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		checkEditedSide(t, initial, last, side)
	}
}

// Each serving instance needs its original, routed pod on a known version.
func servingRuntimeInstances(initial, pods []*corev1.Pod) int {
	original := make(map[int32]types.UID, len(initial))
	for _, p := range initial {
		if index, ok := query.InstanceIdxFromLabels(p); ok {
			original[index] = p.UID
		}
	}
	serving := make(map[int32]bool, len(initial))
	for _, p := range pods {
		index, ok := query.InstanceIdxFromLabels(p)
		if !ok || p.UID == "" || original[index] != p.UID || p.Labels[query.LabelRevisionHash] == "" {
			continue
		}
		if p.DeletionTimestamp == nil && query.RoutedRunner(p) && podreadiness.ReadyAndServing(p) {
			serving[index] = true
		}
	}
	return len(serving)
}

func checkSettlingSide(t *testing.T, initial, beforeEdit replay.TickView, side v1beta1.ComponentType) {
	t.Helper()
	original := initial.Replicas[side].Status.CurrentRevision
	rep := beforeEdit.Replicas[side]
	if original == "" || rep.Status.CurrentRevision != original || rep.Status.UpdateRevision == "" || rep.Status.UpdateRevision == original {
		t.Fatalf("%s has no annotation rollout in progress before the runtime edit", side)
	}
	for _, p := range beforeEdit.Pods[side] {
		if !query.RevisionFromPod(p).Same(query.RevisionFromName(original)) || !podreadiness.ReadyAndServing(p) {
			t.Fatalf("pod %s moved before the runtime edit", p.Name)
		}
	}
}

func checkEditedSide(t *testing.T, initial, last replay.TickView, side v1beta1.ComponentType) {
	t.Helper()
	rep := last.Replicas[side]
	target := rep.Status.UpdateRevision
	if target == initial.Replicas[side].Status.CurrentRevision || rep.Status.CurrentRevision != target {
		t.Fatalf("%s did not settle on its new revision, got current %q and target %q", side, rep.Status.CurrentRevision, target)
	}
	for i, p := range last.Pods[side] {
		old := initial.Pods[side][i]
		if old.Name != p.Name || old.UID == "" || old.UID != p.UID || !query.RevisionFromPod(p).Same(query.RevisionFromName(target)) {
			t.Fatalf("%s did not take revision %s on its original pod", p.Name, target)
		}
		if !podreadiness.ReadyAndServing(p) || len(p.Status.ContainerStatuses) != 1 {
			t.Fatalf("pod %s must serve with one runner", p.Name)
		}
		runner := p.Status.ContainerStatuses[0]
		if p.Spec.Containers[0].Image != "example.com/runner:v2" || runner.Image != p.Spec.Containers[0].Image ||
			runner.RestartCount != 1 || runner.State.Running == nil || !runner.Ready {
			t.Fatalf("pod %s did not restart once and serve the edited image", p.Name)
		}
	}
}

func TestIncludingTheRouterFailsTheUnchangedRouterReading(t *testing.T) {
	tc := scenarioNamed(t, settlingRuntimeWalk)
	s := *tc.scenario
	s.Timeline = slices.Clone(s.Timeline[:5])
	edit := &s.Timeline[3]
	edit.Events = slices.Clone(edit.Events)
	edit.Events[0].Args.Components = append(slices.Clone(edit.Events[0].Args.Components), v1beta1.RouterComponent)
	var finding error
	_, err := replay.Run(t.Context(), &s, replay.Options{ObserveRuntimeEdit: func(before, after map[v1beta1.ComponentType]corev1.Container) {
		finding = unchangedRouterRunner(before, after)
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("router runner changed from %s to %s", s.Initial.Service.Runtime.Image, edit.Events[0].Args.Image)
	if finding == nil || finding.Error() != want {
		t.Fatalf("editing the router must fail its reading even with zero pods, got %v, want %q", finding, want)
	}
	t.Log(finding)
}

func unchangedRouterRunner(before, after map[v1beta1.ComponentType]corev1.Container) error {
	first, hadRouter := before[v1beta1.RouterComponent]
	last, hasRouter := after[v1beta1.RouterComponent]
	if !hadRouter || !hasRouter {
		return fmt.Errorf("the runtime must contain a router runner throughout the edit")
	}
	old, err := first.Marshal()
	if err != nil {
		return err
	}
	current, err := last.Marshal()
	if err != nil {
		return err
	}
	if !bytes.Equal(old, current) {
		return fmt.Errorf("router runner changed from %s to %s", first.Image, last.Image)
	}
	return nil
}

func TestSelectedRuntimeEditKeepsAServingRouter(t *testing.T) {
	tc := scenarioNamed(t, settlingRuntimeWalk)
	s := *tc.scenario
	s.Initial.Service.Components = maps.Clone(s.Initial.Service.Components)
	s.Initial.Service.Components[string(v1beta1.RouterComponent)] = replay.ComponentState{Replicas: 1}
	var revision string
	var original *corev1.Pod
	_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(v replay.TickView) {
		router := v.Replicas[v1beta1.RouterComponent]
		pods := v.Pods[v1beta1.RouterComponent]
		if router == nil || len(pods) != 1 || !podreadiness.ReadyAndServing(pods[0]) {
			t.Fatalf("tick %d: expected one serving router", v.Tick)
		}
		pod := pods[0]
		if v.Tick == 1 {
			revision, original = router.Status.CurrentRevision, pod
		}
		if original.UID == "" || original.UID != pod.UID || !equality.Semantic.DeepEqual(original.Spec, pod.Spec) ||
			!equality.Semantic.DeepEqual(original.Status.ContainerStatuses, pod.Status.ContainerStatuses) {
			t.Fatalf("tick %d: the router pod changed", v.Tick)
		}
		if revision != router.Status.CurrentRevision || revision != router.Status.UpdateRevision ||
			!query.RevisionFromPod(pod).Same(query.RevisionFromName(revision)) {
			t.Fatalf("tick %d: the router revision changed", v.Tick)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeServingMinimumCountsDistinctInstances(t *testing.T) {
	scenario := *scenarioNamed(t, settlingRuntimeWalk).scenario
	scenario.Timeline = scenario.Timeline[:1]
	_, err := replay.Run(t.Context(), &scenario, replay.Options{Observer: func(v replay.TickView) {
		pods := v.Pods[v1beta1.EngineComponent]
		original := pods[:13]
		for _, change := range []func(*corev1.Pod){
			func(p *corev1.Pod) { p.Labels[query.LabelInstanceIdx] = pods[0].Labels[query.LabelInstanceIdx] },
			func(p *corev1.Pod) { p.UID = pods[0].UID },
			func(p *corev1.Pod) { delete(p.Labels, query.LabelRevisionHash) },
			func(p *corev1.Pod) { p.Labels[query.LabelRunner] = string(v1beta1.RunnerNameWorker) },
		} {
			observed := slices.Clone(original)
			last := len(observed) - 1
			observed[last] = observed[last].DeepCopy()
			change(observed[last])
			if got := servingRuntimeInstances(original, observed); got != 12 {
				t.Errorf("got %d serving instances, want 12", got)
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
}
