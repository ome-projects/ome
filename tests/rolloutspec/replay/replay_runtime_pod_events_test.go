package replay_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRuntimeWalksWaitForPodDeletionAndBinding(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollEndScenariosGenRuntimeEditsBatch2, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			trace, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: func(view replay.TickView) {
				checkRuntimePullsHaveNodes(t, view)
			}})
			if err != nil {
				t.Fatal(err)
			}
			checkRuntimePodDeletions(t, trace)
		})
	}
}

func TestRuntimeGangImageEditsKeepWholeGangsReady(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, bound := range rollBudgetScenariosGenRuntimeEditsBatch2Gangs {
		if !strings.HasSuffix(bound.name, "-held-then-image-edit") {
			continue
		}
		t.Run(bound.name, func(t *testing.T) {
			sc := byName[bound.name]
			var target string
			var originals map[int32][]*corev1.Pod
			trace, err := replay.Run(t.Context(), sc, replay.Options{Observer: func(view replay.TickView) {
				if view.Tick == 1 {
					originals = view.Pods
				}
				if view.RollTarget != "" {
					target = revisionHash(view.RollTarget)
				}
				var ready int32
				for _, pods := range view.Pods {
					if runtimeGangReady(view, pods) {
						ready++
					}
				}
				if ready < bound.minimum {
					t.Errorf("tick %d: %d complete gangs serve, below the minimum of %d", view.Tick, ready, bound.minimum)
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			checkCorrectedGangBuilds(t, trace, target, sc.Initial.Spec.Replicas)
			checkCorrectedPodCreates(t, trace, target, originals)
		})
	}
}

func checkCorrectedGangBuilds(t *testing.T, trace, target string, count int32) {
	t.Helper()
	tries := countRetryTries(trace)
	for index := range count {
		key := retryTryKey{slot: int(index), revision: target}
		if tries.operations[key] != 1 || tries.podSets[key] != 1 {
			t.Errorf("Instance %d opened %d updates and built %d pod sets on the corrected revision %s",
				index, tries.operations[key], tries.podSets[key], target)
		}
	}
}

// Each original gang member needs one replacement on the fixed revision, including after its row becomes Ready.
func checkCorrectedPodCreates(t *testing.T, trace, target string, originals map[int32][]*corev1.Pod) {
	t.Helper()
	want := map[string]int{}
	for _, pods := range originals {
		for _, pod := range pods {
			want[pod.Name] = 1
		}
	}
	got := map[string]int{}
	for line := range strings.SplitSeq(trace, "\n") {
		if m := retryTryPodCreate.FindStringSubmatch(line); m != nil && m[3] == target {
			got[m[1]]++
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("pod creations on the corrected revision %s: got %v, want %v", target, got, want)
	}
}

func runtimeGangReady(view replay.TickView, pods []*corev1.Pod) bool {
	if len(pods) == 0 || int32(len(pods)) != view.Spec.PodsPerInstance {
		return false
	}
	leaders := 0
	hash := pods[0].Labels[query.LabelRevisionHash]
	for _, pod := range pods {
		if hash == "" || pod.Labels[query.LabelRevisionHash] != hash ||
			!podreadiness.ReadyAndServing(pod) || pod.DeletionTimestamp != nil {
			return false
		}
		switch pod.Labels[query.LabelRunner] {
		case workloadtypes.RunnerLeader:
			if view.Routed[pod.Name] == "" {
				return false
			}
			leaders++
		case workloadtypes.RunnerWorker:
		default:
			return false
		}
	}
	return leaders == 1
}

func checkRuntimePullsHaveNodes(t *testing.T, view replay.TickView) {
	t.Helper()
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Spec.NodeName != "" {
				continue
			}
			for _, cs := range pod.Status.ContainerStatuses {
				if cs.State.Waiting != nil && cs.State.Waiting.Reason == "ImagePullBackOff" {
					t.Errorf("tick %d: %s reports an image pull before a node has the pod", view.Tick, pod.Name)
				}
			}
		}
	}
}

// These walks stage image changes and container failures. A pod leaves
// the cluster only after OME asks to delete it.
func checkRuntimePodDeletions(t *testing.T, trace string) {
	t.Helper()
	requested := map[string]bool{}
	for line := range strings.SplitSeq(trace, "\n") {
		m := retryTryPodGone.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if strings.Contains(line, " pod delete name=") {
			requested[m[1]] = true
			continue
		}
		if !requested[m[1]] {
			t.Errorf("pod %s left before OME asked to delete it: %s", m[1], line)
		}
		delete(requested, m[1])
	}
}

func TestRuntimeImageEditReachesEachOriginalPodOnce(t *testing.T) {
	const walk = "gen-runtime-edits-four-engines-in-place-push-then-image-edit-at-rotating-first-new-pod"
	for _, tc := range loadScenarios(t) {
		if tc.name == walk {
			t.Run(walk, func(t *testing.T) { checkRuntimeImageEdits(t, tc.scenario) })
			return
		}
	}
	t.Fatalf("missing walk %s", walk)
}

func checkRuntimeImageEdits(t *testing.T, sc *replay.Scenario) {
	t.Helper()
	w := runtimeImageWatch{original: map[int32]k8stypes.UID{}, changes: map[int32]int{}, last: map[int32]string{}}
	_, err := replay.Run(t.Context(), sc, replay.Options{Observer: func(view replay.TickView) {
		for _, event := range sc.Timeline[view.Tick-1].Events {
			if event.ID == "spec.revision" && event.Args.RenderedFrom == "runtime" {
				if w.moved != 1 || w.target != "" || event.Args.Image == "" {
					t.Fatalf("tick %d: runtime image edit with %d pods on the preceding push", view.Tick, w.moved)
				}
				w.target = event.Args.Image
			}
		}
		w.observe(t, view)
	}})
	if err != nil {
		t.Fatal(err)
	}
	if w.target == "" || len(w.original) != int(sc.Initial.Spec.Replicas) {
		t.Fatal("the walk needs a runtime image edit and an original pod for every Instance")
	}
	for index := range w.original {
		if w.changes[index] != 1 || w.last[index] != w.target {
			t.Errorf("Instance %d reached image %s %d times and ended on %s", index, w.target, w.changes[index], w.last[index])
		}
	}
}

type runtimeImageWatch struct {
	original             map[int32]k8stypes.UID
	changes              map[int32]int
	last                 map[int32]string
	originalHash, target string
	moved                int
}

func (w *runtimeImageWatch) observe(t *testing.T, view replay.TickView) {
	t.Helper()
	w.moved = 0
	for index, pods := range view.Pods {
		if len(pods) != 1 || len(pods[0].Spec.Containers) != 1 {
			t.Fatalf("tick %d: expected one pod with one runner for Instance %d", view.Tick, index)
		}
		p := pods[0]
		hash := p.Labels[query.LabelRevisionHash]
		if view.Tick == 1 {
			w.original[index] = p.UID
			w.originalHash = hash
		}
		if p.UID == "" || p.UID != w.original[index] {
			t.Fatalf("tick %d: Instance %d replaced its original pod", view.Tick, index)
		}
		if hash != w.originalHash {
			w.moved++
		}
		image := p.Spec.Containers[0].Image
		if image == w.target && w.last[index] != image {
			w.changes[index]++
		}
		w.last[index] = image
	}
}

func TestRuntimeEnvironmentEditRebuildsAfterAllPodsHaveThePush(t *testing.T) {
	const name = "gen-runtime-edits-four-engines-env-after-the-last-pod-is-patched"
	for _, tc := range loadScenarios(t) {
		if tc.name == name {
			t.Run(name, func(t *testing.T) { checkRuntimeEnvironmentEdit(t, tc.scenario) })
			return
		}
	}
	t.Fatalf("missing walk %s", name)
}

func checkRuntimeEnvironmentEdit(t *testing.T, sc *replay.Scenario) {
	t.Helper()
	var previous replay.TickView
	var annotations, env map[string]string
	original := map[int32]k8stypes.UID{}
	_, err := replay.Run(t.Context(), sc, replay.Options{Observer: func(view replay.TickView) {
		for _, e := range sc.Timeline[view.Tick-1].Events {
			if e.ID == "spec.revision" && e.Args.RenderedFrom == "" && len(e.Args.Annotations) > 0 {
				annotations = e.Args.Annotations
			}
			if e.ID == "spec.revision" && len(e.Args.Env) > 0 {
				if env != nil || e.Args.RenderedFrom != "runtime" {
					t.Fatal("expected one edit of the runtime environment")
				}
				env = e.Args.Env
				recordRuntimePodsBeforeEnv(t, previous, original, sc.Initial.Spec.Replicas, annotations)
			}
		}
		previous = view
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(env) == 0 || len(original) != int(sc.Initial.Spec.Replicas) {
		t.Fatal("the runtime environment must change after every original pod carries the preceding push")
	}
	for index, uid := range original {
		pods := previous.Pods[index]
		if len(pods) != 1 || pods[0].UID == "" || pods[0].UID == uid || !podreadiness.ReadyAndServing(pods[0]) || len(pods[0].Spec.Containers) != 1 {
			t.Fatalf("Instance %d has no Ready replacement", index)
		}
		runner := pods[0].Spec.Containers[0]
		for key, value := range env {
			found := slices.ContainsFunc(runner.Env, func(v corev1.EnvVar) bool { return v.Name == key && v.Value == value })
			if !found {
				t.Errorf("Instance %d did not receive %s=%s", index, key, value)
			}
		}
	}
}

func recordRuntimePodsBeforeEnv(t *testing.T, v replay.TickView, original map[int32]k8stypes.UID, replicas int32, annotations map[string]string) {
	t.Helper()
	if len(annotations) == 0 {
		t.Fatal("the environment edit needs an earlier template annotation change")
	}
	hash := revisionHash(v.RollTarget)
	for index := range replicas {
		pods := v.Pods[index]
		if len(pods) != 1 || pods[0].UID == "" || hash == "" || pods[0].Labels[query.LabelRevisionHash] != hash {
			t.Fatalf("tick %d: Instance %d has not received the preceding push", v.Tick, index)
		}
		for key, want := range annotations {
			if got, ok := pods[0].Annotations[key]; !ok || got != want {
				t.Fatalf("tick %d: Instance %d lacks the requested annotation %s=%s", v.Tick, index, key, want)
			}
		}
		original[index] = pods[0].UID
	}
	var updating int
	for _, row := range v.Rows {
		if row.Operation != nil {
			updating++
		}
	}
	if updating != 1 {
		t.Fatalf("tick %d: %d Instances are still updating after all pods received the push", v.Tick, updating)
	}
}
