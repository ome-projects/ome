package replay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func excludedNodes(pod *corev1.Pod) []string {
	affinity := pod.Spec.Affinity
	if affinity == nil || affinity.NodeAffinity == nil || affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return nil
	}
	names := sets.New[string]()
	for _, term := range affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, field := range term.MatchFields {
			if field.Key == metav1.ObjectNameField && field.Operator == corev1.NodeSelectorOpNotIn {
				names.Insert(field.Values...)
			}
		}
		for _, expr := range term.MatchExpressions {
			if expr.Key == corev1.LabelHostname && expr.Operator == corev1.NodeSelectorOpNotIn {
				names.Insert(expr.Values...)
			}
		}
	}
	return sets.List(names)
}

func (r *recoveryReading) observeAffinity(v replay.TickView) {
	if v.Pods == nil {
		r.missing = fmt.Sprintf("tick %d has no pod list", v.Tick)
		return
	}
	for _, index := range slices.Sorted(maps.Keys(v.Pods)) {
		for _, pod := range v.Pods[index] {
			if pod.DeletionTimestamp != nil {
				continue
			}
			r.read++
			if names := excludedNodes(pod); len(names) > 0 && r.finding == "" {
				r.finding = fmt.Sprintf("tick %d: pod %s excludes node %s", v.Tick, pod.Name, strings.Join(names, ", "))
			}
		}
	}
}

func init() {
	declareRecoveryReading(heldReading{
		Reading: "K node-exclusion", By: "recoveryReading.observeAffinity",
		Counts:  "Reads the required node affinity of every live pod on every tick. A required NotIn selector on the hostname label or node name shows which nodes a leader or worker avoids.",
		Refuses: excludedWorkerControl,
	}, func(r *observedReplay) recoveryReading { return r.affinity })
}

func excludedWorkerControl(t *testing.T) []string {
	t.Helper()
	var read recoveryReading
	observeWalk(t, recoveryGangWalk, func(v replay.TickView) {
		if v.Tick == 1 {
			check := recoveryReading{}
			check.observeAffinity(v)
			if check.read != 4 || !check.held() {
				t.Fatalf("2 leaders and 2 workers should allow every hostname: %+v", check)
			}
			v = withPodChanged(v, "svc-a-engine-1-worker-0", func(p *corev1.Pod) {
				p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{}, {MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"node-b"}}}},
				}}}}
			})
		}
		read.observeAffinity(v)
	})
	if read.finding == "" {
		return nil
	}
	t.Log(read.finding)
	return []string{read.finding}
}

func TestRequiredNodeNameOnOneWorker(t *testing.T) {
	term := corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{{
		Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"node-c"},
	}}}
	required := &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{term}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker"}, Spec: corev1.PodSpec{
		Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: required}},
	}}
	var read recoveryReading
	read.observeAffinity(replay.TickView{Tick: 2, Pods: map[int32][]*corev1.Pod{0: {pod}}})
	if read.read != 1 || !strings.Contains(read.finding, "node-c") {
		t.Fatalf("the worker excludes node-c by name: %+v", read)
	}
}

func TestRequiredAffinityOnOneWorker(t *testing.T) {
	want := "tick 1: pod svc-a-engine-1-worker-0 excludes node node-b"
	if got := excludedWorkerControl(t); !slices.Equal(got, []string{want}) {
		t.Errorf("one excluded worker among four pods: %v, want %s", got, want)
	}
	term := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
		Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"node-b"},
	}}}
	nodeAffinity := &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{Weight: 1, Preference: term}}}
	pod := &corev1.Pod{Spec: corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: nodeAffinity}}}
	view := replay.TickView{Tick: 1, Pods: map[int32][]*corev1.Pod{0: {pod}}}
	var read recoveryReading
	read.observeAffinity(view)
	if !read.held() || read.read != 1 {
		t.Fatalf("a preferred hostname term on a live pod: %+v", read)
	}
	nodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{term}}
	pod.DeletionTimestamp = &metav1.Time{}
	read = recoveryReading{}
	read.observeAffinity(view)
	if read.held() || read.read != 0 || read.finding != "" {
		t.Fatalf("the only pod is deleting: %+v", read)
	}
}
