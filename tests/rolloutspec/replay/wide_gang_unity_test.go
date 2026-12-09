package replay_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// wideGangUnityWalks are the walks read for a gang's unity; a family's
// rows file appends its scenarios from init.
var wideGangUnityWalks []string

// TestWideGangsStayWhole replays each walk and reads the pods after every
// pass. A gang never holds live pods of two versions, and never more live
// pods than its width. What a row publishes while its gang is short of a
// member is the reading of TestShortGangRowNeverCountsEveryPodServing.
func TestWideGangsStayWhole(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, name := range wideGangUnityWalks {
		scenario, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s not found", name)
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var problems []string
			var before map[types.UID]gangPodReadiness
			ticks := 0
			annotations := gangAnnotationKeys(scenario)
			observe := func(view replay.TickView) {
				ticks++
				problems = append(problems, gangUnityProblems(view, annotations...)...)
				if completeGangBudgetWalks[name] {
					before = checkGangReadiness(t, before, view)
				}
			}
			trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
			}
			if ticks == 0 {
				t.Fatalf("no pass was observed")
			}
			for _, problem := range problems {
				t.Error(problem)
			}
		})
	}
}

type gangPodReadiness struct {
	gate, ready, routed bool
}

// The kubelet and the endpoints controller can publish readiness once
// the serving gate for this pod's UID has opened.
func checkGangReadiness(t *testing.T, before map[types.UID]gangPodReadiness, view replay.TickView) map[types.UID]gangPodReadiness {
	t.Helper()
	after := make(map[types.UID]gangPodReadiness)
	for _, pods := range view.Pods {
		for _, pod := range pods {
			now := gangPodReadiness{podreadiness.IsServing(pod), podreadiness.IsPodReady(pod), view.Routed[pod.Name] != ""}
			prev := before[pod.UID]
			if before != nil && !prev.gate && ((now.ready && !prev.ready) || (now.routed && !prev.routed)) {
				t.Errorf("tick %d: pod %s reports Ready or enters rotation before its serving gate opens", view.Tick, pod.Name)
			}
			after[pod.UID] = now
		}
	}
	return after
}

// gangUnityProblems names every gang of the view that holds live pods of
// two versions or more live pods than its width.
func gangUnityProblems(view replay.TickView, annotations ...string) []string {
	var problems []string
	for _, index := range gangIndexes(view) {
		versions, live := gangPods(view.Pods[index], annotations)
		if len(versions) > 1 {
			problems = append(problems, fmt.Sprintf("tick %d: gang %d holds live pods of %d versions", view.Tick, index, len(versions)))
		}
		if live > view.Spec.PodsPerInstance {
			problems = append(problems, fmt.Sprintf("tick %d: gang %d holds %d live pods, more than its width of %d", view.Tick, index, live, view.Spec.PodsPerInstance))
		}
	}
	return problems
}

// gangIndexes lists the Instance indexes that hold a pod, in order.
func gangIndexes(view replay.TickView) []int32 {
	indexes := make([]int32, 0, len(view.Pods))
	for index := range view.Pods {
		indexes = append(indexes, index)
	}
	sort.Slice(indexes, func(a, b int) bool { return indexes[a] < indexes[b] })
	return indexes
}

// A template annotation can give two pods different revisions even when their images match.
func gangPods(pods []*corev1.Pod, annotations []string) (map[gangPodVersion]bool, int32) {
	versions := map[gangPodVersion]bool{}
	var live int32
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		live++
		version := gangPodVersion{revision: pod.Labels[query.LabelRevisionHash], annotations: gangAnnotationValues(pod, annotations)}
		if len(pod.Spec.Containers) > 0 {
			version.image = pod.Spec.Containers[0].Image
		}
		versions[version] = true
	}
	return versions, live
}

type gangPodVersion struct {
	revision    string
	image       string
	annotations string
}

func gangAnnotationKeys(s *replay.Scenario) []string {
	keys := map[string]bool{}
	for _, tick := range s.Timeline {
		for _, event := range tick.Events {
			if event.ID == "spec.revision" {
				for key := range event.Args.Annotations {
					keys[key] = true
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(keys))
}

// The same key order and quoted values distinguish absent, empty and changed annotations.
func gangAnnotationValues(pod *corev1.Pod, keys []string) string {
	var signature strings.Builder
	for _, key := range keys {
		value, present := pod.Annotations[key]
		fmt.Fprintf(&signature, "%t %q ", present, value)
	}
	return signature.String()
}

// TestASplitGangFailsTheUnityReading is the control of the reading above:
// hand-built views of a gang with pods of two versions and of a gang wider
// than its width, which the reader names, and of a whole gang beside a pod
// that is being deleted, which it lets pass.
func TestASplitGangFailsTheUnityReading(t *testing.T) {
	var view replay.TickView
	view.Tick = 3
	view.Spec.PodsPerInstance = 2
	view.Pods = map[int32][]*corev1.Pod{0: {unityPod("v1"), unityPod("v2"), unityPod("v2")}}
	if got := gangUnityProblems(view); len(got) != 2 {
		t.Errorf("a gang of two versions and three pods at a width of two reads %d problems, want 2: %v", len(got), got)
	}
	view.Pods = map[int32][]*corev1.Pod{0: {unityPod("v1"), unityPod("v1")}}
	if got := gangUnityProblems(view); len(got) != 0 {
		t.Errorf("a whole gang on one version reads %v, want no problem", got)
	}
	mixed := unityPod("v1")
	mixed.Labels = map[string]string{query.LabelRevisionHash: "second"}
	first := unityPod("v1")
	first.Labels = map[string]string{query.LabelRevisionHash: "first"}
	view.Pods = map[int32][]*corev1.Pod{0: {first, mixed}}
	if got := gangUnityProblems(view); len(got) != 1 {
		t.Errorf("two revisions of the same image gave %v, want one problem", got)
	}
	leaving := unityPod("v2")
	leaving.DeletionTimestamp = &metav1.Time{}
	view.Pods = map[int32][]*corev1.Pod{0: {unityPod("v1"), unityPod("v1"), leaving}}
	if got := gangUnityProblems(view); len(got) != 0 {
		t.Errorf("a whole gang beside a pod that is being deleted reads %v, want no problem", got)
	}
}

func TestGangMembersWithOneImageCanHaveDifferentRevisions(t *testing.T) {
	leader, worker := unityPod("runtime"), unityPod("runtime")
	leader.Labels = map[string]string{query.LabelRevisionHash: "v2"}
	worker.Labels = map[string]string{query.LabelRevisionHash: "v1"}
	var view replay.TickView
	view.Spec.PodsPerInstance = 2
	view.Pods = map[int32][]*corev1.Pod{0: {leader, worker}}
	if got := gangUnityProblems(view); len(got) != 1 {
		t.Fatalf("one worker runs a different revision: got %v", got)
	}
	leader.Labels = worker.Labels
	leader.Annotations = map[string]string{"example.com/version": "v2"}
	if got := gangUnityProblems(view, "example.com/version"); len(got) != 1 {
		t.Fatalf("only the leader received the operator's annotation: got %v", got)
	}
}

// unityPod is a live pod running the image.
func unityPod(image string) *corev1.Pod {
	return &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Image: image}}}}
}
