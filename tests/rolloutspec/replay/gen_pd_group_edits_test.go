package replay_test

import (
	"context"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A kubelet can report a replacement Ready once OME lets the pod serve.
// The old pod can disappear once OME has requested its deletion.
func TestGenPDGroupEditsPodChangesFollowOME(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollEndScenariosGenPDGroupEdits, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			created := map[int32]string{}
			observe := func(view replay.TickView) {
				genPDGroupEditsCheckCreates(t, view, created)
				if view.Tick == len(tc.scenario.Timeline) {
					genPDGroupEditsCheckTarget(t, view, created)
					spec := tc.scenario.Initial.Spec
					if spec.Strategy == string(types.UpdateStrategyRecreatePod) {
						genPDGroupEditsCheckTemplates(t, view, spec.Image)
					}
					return
				}
				for _, e := range tc.scenario.Timeline[view.Tick].Events {
					if e.ID == "pod.ready" || e.ID == "pod.deleted" {
						genPDGroupEditsCheckPod(t, view, e)
					}
				}
			}
			if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func genPDGroupEditsCheckCreates(t *testing.T, view replay.TickView, created map[int32]string) {
	t.Helper()
	for _, write := range view.PodWrites {
		if write.Verb != "create" {
			continue
		}
		index, ok := query.InstanceIdxFromLabels(write.Pod)
		if !ok || index < 0 || index >= view.Spec.Replicas {
			t.Fatalf("tick %d created pod %s outside the component's Instance indices", view.Tick, write.Pod.Name)
		}
		if first, seen := created[index]; seen {
			t.Fatalf("tick %d created a second pod %s for Instance %d after %s", view.Tick, write.Pod.Name, index, first)
		}
		created[index] = write.Pod.Name
	}
}

func genPDGroupEditsCheckTarget(t *testing.T, view replay.TickView, created map[int32]string) {
	t.Helper()
	if len(created) != int(view.Spec.Replicas) {
		t.Fatalf("OME created replacements for %d of %d Instances", len(created), view.Spec.Replicas)
	}
	for _, row := range view.Rows {
		if row.RunningRevision != view.RollTarget {
			t.Fatalf("Instance %d finished on %s, want %s", row.Index, row.RunningRevision, view.RollTarget)
		}
	}
	t.Logf("OME created %d replacements for %d distinct Instances in %d ticks", len(created), view.Spec.Replicas, view.Tick)
}

func genPDGroupEditsCheckPod(t *testing.T, view replay.TickView, event replay.TimelineEvent) {
	t.Helper()
	want := event.Args.Pod
	for _, pod := range view.Pods[want.Index] {
		ordinal, numbered := query.PodOrdinalFromLabels(pod)
		if !numbered || ordinal != want.Ordinal {
			continue
		}
		if event.ID == "pod.ready" && !podreadiness.IsServing(pod) {
			t.Fatalf("tick %d reports pod %s Ready before OME opens its serving gate", view.Tick+1, pod.Name)
		}
		if event.ID == "pod.deleted" && pod.DeletionTimestamp.IsZero() {
			t.Fatalf("tick %d removes pod %s before OME deletes it", view.Tick+1, pod.Name)
		}
		return
	}
	t.Fatalf("tick %d stages %s for a missing pod of Instance %d at ordinal %d", view.Tick+1, event.ID, want.Index, want.Ordinal)
}

func genPDGroupEditsCheckTemplates(t *testing.T, view replay.TickView, image string) {
	t.Helper()
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Annotations["perm.test/rev"] != "v2" || len(pod.Spec.Containers) == 0 || pod.Spec.Containers[0].Image != image {
				t.Errorf("pod %s must carry the new annotation and its original image", pod.Name)
			}
		}
	}
}
