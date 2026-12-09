package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	randv2 "math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

type listSelectorReader struct {
	client.Reader
	selectors []string
}

func (r *listSelectorReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	listOptions := (&client.ListOptions{}).ApplyOptions(opts)
	if listOptions.LabelSelector != nil {
		r.selectors = append(r.selectors, listOptions.LabelSelector.String())
	}
	return r.Reader.List(ctx, list, opts...)
}

func TestLiveListPodsForInstance_FiltersByIndex(t *testing.T) {
	pod0 := newDiscoverPod("p-0", 0, 1, false)
	pod1 := newDiscoverPod("p-1", 1, 1, false)
	reader := &listSelectorReader{Reader: newDiscoverTestClient(t, pod0, pod1)}

	got, err := LiveListPodsForInstance(context.Background(), reader, "ns", "isvc", workload.ComponentEngine, 0)
	if err != nil {
		t.Fatalf("LiveListPodsForInstance: %v", err)
	}
	if len(got) != 1 || got[0].Name != "p-0" {
		t.Errorf("expected only p-0; got %v", podNames(got))
	}
	wantSelector := labels.SelectorFromSet(labels.Set{
		constants.InferenceServicePodLabelKey: "isvc",
		constants.OMEComponentLabel:           string(workload.ComponentEngine),
		LabelManagedBy:                        ManagedByOMENative,
		LabelInstanceIdx:                      "0",
	}).String()
	if len(reader.selectors) != 1 || reader.selectors[0] != wantSelector {
		t.Errorf("List selectors = %v, want [%s]", reader.selectors, wantSelector)
	}
}

// TestLiveListPodsForComponent_AllIndicesAndUnlabeled pins the teardown
// completion read: every component pod counts regardless of its
// instance-index label — including a pod whose index label is missing
// entirely (the statusless-orphan shape) — while pods of another
// component stay invisible.
func TestLiveListPodsForComponent_AllIndicesAndUnlabeled(t *testing.T) {
	pod0 := newDiscoverPod("p-0", 0, 1, false)
	pod1 := newDiscoverPod("p-1", 1, 1, false)
	orphan := newDiscoverPod("p-orphan", 9, 1, false)
	delete(orphan.Labels, LabelInstanceIdx)
	foreign := newDiscoverPod("p-foreign", 0, 1, false)
	foreign.Labels[constants.OMEComponentLabel] = string(workload.ComponentDecoder)
	c := newDiscoverTestClient(t, pod0, pod1, orphan, foreign)

	got, err := LiveListPodsForComponent(context.Background(), c, "ns", "isvc", workload.ComponentEngine)
	if err != nil {
		t.Fatalf("LiveListPodsForComponent: %v", err)
	}
	want := map[string]bool{"p-0": true, "p-1": true, "p-orphan": true}
	if len(got) != len(want) {
		t.Fatalf("expected %d pods, got %v", len(want), podNames(got))
	}
	for _, p := range got {
		if !want[p.Name] {
			t.Errorf("unexpected pod %s in component list", p.Name)
		}
	}
}

func TestLiveOldPodsClearedForRecreate_NoPods(t *testing.T) {
	c := newDiscoverTestClient(t)
	clear, err := LiveOldPodsClearedForRecreate(context.Background(), c, "ns", "isvc", workload.ComponentEngine, 0, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !clear {
		t.Errorf("expected clear=true with no pods, got false")
	}
}

func TestLiveOldPodsClearedForRecreate_OnlyNewIncarnation(t *testing.T) {
	// Phase B reconcile after the controller previously created the
	// new-incarnation pods but crashed before Ready. Old pods are
	// long gone, new pods exist. Should be clear.
	c := newDiscoverTestClient(t,
		newDiscoverPod("p-new-0", 0, 2, false),
		newDiscoverPod("p-new-1", 0, 2, false),
	)
	clear, err := LiveOldPodsClearedForRecreate(context.Background(), c, "ns", "isvc", workload.ComponentEngine, 0, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !clear {
		t.Errorf("expected clear=true when only new-incarnation pods present, got false")
	}
}

func TestLiveOldPodsClearedForRecreate_OldStillRunning(t *testing.T) {
	// Phase B reconcile fired but Phase A deletes haven't propagated
	// — old pod still present, no DeletionTimestamp. Must NOT proceed.
	c := newDiscoverTestClient(t,
		newDiscoverPod("p-old", 0, 1, false),
	)
	clear, err := LiveOldPodsClearedForRecreate(context.Background(), c, "ns", "isvc", workload.ComponentEngine, 0, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clear {
		t.Errorf("expected clear=false when old pod still running, got true")
	}
}

func TestLiveOldPodsClearedForRecreate_OldTerminatingTolerated(t *testing.T) {
	// Old pod has DeletionTimestamp (foreground propagation in
	// flight) — Phase B can proceed because the stable name will
	// land on a different pod once GC completes.
	c := newDiscoverTestClient(t,
		newDiscoverPod("p-old", 0, 1, true),
	)
	clear, err := LiveOldPodsClearedForRecreate(context.Background(), c, "ns", "isvc", workload.ComponentEngine, 0, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !clear {
		t.Errorf("expected clear=true for terminating old pod, got false")
	}
}

func TestLiveOldPodsClearedForRecreate_MissingLabelDoesNotBlockPhaseB(t *testing.T) {
	// Unknown (label-missing) pods are not OLD —
	// LiveOldPodsClearedForRecreate only gates on OLD. In production an
	// orphan short-circuits Restart via FoundOrphan before this helper
	// runs; this test pins the helper's narrower contract: "old pods,
	// are they all terminating?".
	pod := newDiscoverPod("p-orphan", 0, 0, false)
	delete(pod.Labels, LabelInstanceIncarnation)
	c := newDiscoverTestClient(t, pod)

	clear, err := LiveOldPodsClearedForRecreate(context.Background(), c, "ns", "isvc", workload.ComponentEngine, 0, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !clear {
		t.Errorf("expected clear=true: unknown bucket pods don't count as old, so the old set is empty")
	}
}

func TestAllTerminating(t *testing.T) {
	if !AllTerminating(nil) {
		t.Errorf("nil slice should be trivially terminating")
	}
	if !AllTerminating([]*corev1.Pod{}) {
		t.Errorf("empty slice should be trivially terminating")
	}
	terminating := newDiscoverPod("t", 0, 1, true)
	if !AllTerminating([]*corev1.Pod{terminating}) {
		t.Errorf("pod with DeletionTimestamp should be terminating")
	}
	running := newDiscoverPod("r", 0, 1, false)
	if AllTerminating([]*corev1.Pod{terminating, running}) {
		t.Errorf("mixed slice should NOT be all-terminating")
	}
}

// TestListOMENativePodsByName_IndexAndFallbackAgree pins the core
// invariant of the field-index optimization: the MatchingFields fast path
// (index registered) and the label-selector fallback (no index) return
// the identical set, and the index excludes other (isvc, component)
// tuples. Without the index the existing tests above already cover the
// fallback; this adds the indexed path and the cross-tuple exclusion.
func TestListOMENativePodsByName_IndexAndFallbackAgree(t *testing.T) {
	objs := []client.Object{
		newDiscoverPodFor("eng-0", "isvc", workload.ComponentEngine),
		newDiscoverPodFor("eng-1", "isvc", workload.ComponentEngine),
		// Different component — must be excluded.
		newDiscoverPodFor("dec-0", "isvc", workload.ComponentDecoder),
		// Different isvc — must be excluded.
		newDiscoverPodFor("other-eng-0", "other", workload.ComponentEngine),
	}

	indexed := newIndexedDiscoverTestClient(t, objs...)
	fallback := newDiscoverTestClient(t, objs...)

	// useIndex=true on both: the indexed client takes the MatchingFields
	// fast path; the index-less client falls back to the label selector.
	// Both must return the identical set.
	gotIndexed, err := ListOMENativePodsByName(context.Background(), indexed, "ns", "isvc", workload.ComponentEngine, true)
	if err != nil {
		t.Fatalf("indexed list: %v", err)
	}
	gotFallback, err := ListOMENativePodsByName(context.Background(), fallback, "ns", "isvc", workload.ComponentEngine, true)
	if err != nil {
		t.Fatalf("fallback list: %v", err)
	}

	want := map[string]bool{"eng-0": true, "eng-1": true}
	assertPodSet(t, "indexed", gotIndexed, want)
	assertPodSet(t, "fallback", gotFallback, want)
}

// TestListOMENativePodsByName_LiveReaderSkipsProbe pins the live-reader
// contract: with useIndex=false (the live-reader / index-less path), the
// helper goes STRAIGHT to the label selector — exactly ONE PodList List,
// and ZERO MatchingFields probes. A MatchingFields probe against the live
// API reader always fails and forces a second fallback List. Asserting one
// List + zero probes proves the live path never attempts the doomed probe
// while the returned set is still correct.
func TestListOMENativePodsByName_LiveReaderSkipsProbe(t *testing.T) {
	objs := []client.Object{
		newDiscoverPodFor("eng-0", "isvc", workload.ComponentEngine),
		newDiscoverPodFor("eng-1", "isvc", workload.ComponentEngine),
		newDiscoverPodFor("dec-0", "isvc", workload.ComponentDecoder),
	}
	// Index-less client (the real APIReader has no Pod field index either).
	live := newDiscoverTestClient(t, objs...)
	counter := &probeCountingReader{Reader: live}

	got, err := ListOMENativePodsByName(context.Background(), counter, "ns", "isvc", workload.ComponentEngine, false)
	if err != nil {
		t.Fatalf("live list: %v", err)
	}
	assertPodSet(t, "live", got, map[string]bool{"eng-0": true, "eng-1": true})

	if counter.matchingFieldsHits != 0 {
		t.Errorf("live reader path must NOT issue a MatchingFields probe, got %d", counter.matchingFieldsHits)
	}
	if counter.podListCalls != 1 {
		t.Errorf("live reader path must issue exactly 1 PodList List, got %d", counter.podListCalls)
	}
}

// TestListOMENativePodsByName_CachedReaderUsesIndex is the companion to the
// live-path test: with useIndex=true against an index-backed client, the
// helper takes the MatchingFields fast path in a SINGLE List (the index
// resolves, no fallback). Together the two tests prove cached callers keep
// the index fast path while live callers skip the probe.
func TestListOMENativePodsByName_CachedReaderUsesIndex(t *testing.T) {
	objs := []client.Object{
		newDiscoverPodFor("eng-0", "isvc", workload.ComponentEngine),
		newDiscoverPodFor("eng-1", "isvc", workload.ComponentEngine),
		newDiscoverPodFor("dec-0", "isvc", workload.ComponentDecoder),
	}
	indexed := newIndexedDiscoverTestClient(t, objs...)
	counter := &probeCountingReader{Reader: indexed}

	got, err := ListOMENativePodsByName(context.Background(), counter, "ns", "isvc", workload.ComponentEngine, true)
	if err != nil {
		t.Fatalf("cached list: %v", err)
	}
	assertPodSet(t, "cached", got, map[string]bool{"eng-0": true, "eng-1": true})

	if counter.matchingFieldsHits != 1 {
		t.Errorf("cached reader path must take the MatchingFields fast path exactly once, got %d", counter.matchingFieldsHits)
	}
	if counter.podListCalls != 1 {
		t.Errorf("cached reader path must resolve via the index in 1 List (no fallback), got %d", counter.podListCalls)
	}
}

var promoteNow = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// promotePod builds a live pod carrying the requested conditions; a zero
// readyAt leaves the PodReady condition off entirely.
func promotePod(name string, containersReady bool, readyAt time.Time) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if containersReady {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.ContainersReady, Status: corev1.ConditionTrue,
		})
	}
	if !readyAt.IsZero() {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(readyAt),
		})
	}
	return pod
}

// containersUpThenReadyPod is promotePod with the ContainersReady condition
// dated containersAt, so the two readiness clocks differ.
func containersUpThenReadyPod(name string, containersAt, readyAt time.Time) *corev1.Pod {
	pod := promotePod(name, true, readyAt)
	pod.Status.Conditions[0].LastTransitionTime = metav1.NewTime(containersAt)
	return pod
}

// TestPodSetPromotable covers the one bar every Ready stamp shares:
// ContainersReady alone is below it, PodReady past the minReadySeconds
// window clears it, and a set still inside the window reports the
// remainder so the caller wakes on it instead of polling.
//
// Cells: instance/Create/CreatePods/pod.containersReady[source]/before, instance/Create/CreatePods/pod.ready[source]/before
// conditionedPod builds a pod in phase carrying the given conditions True,
// with its one container running.
func conditionedPod(name string, phase corev1.PodPhase, conds ...corev1.PodConditionType) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}}
	pod.Status.Phase = phase
	for _, c := range conds {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: c, Status: corev1.ConditionTrue})
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
	return pod
}

// admittedPod is ContainersReady with the serving gate written: the bar
// PodSetFullyServing reads, before the kubelet has folded Ready.
func admittedPod(name string, phase corev1.PodPhase) *corev1.Pod {
	return conditionedPod(name, phase, corev1.ContainersReady, ServingConditionType)
}

// rotationPod is admittedPod with Ready folded: in its Service's endpoints.
func rotationPod(name string, phase corev1.PodPhase) *corev1.Pod {
	return conditionedPod(name, phase, corev1.ContainersReady, ServingConditionType, corev1.PodReady)
}

// deletingPod marks the pod as draining with its conditions cleared.
func deletingPod(pod *corev1.Pod) *corev1.Pod {
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	pod.Finalizers = []string{"example.com/termination"}
	pod.Status.Conditions = nil
	return pod
}

// TestPodSetFullyServing_TerminalPodDisqualifies: the admitted-set reading
// never treats a terminal pod as health, whatever stale conditions it
// carries and whether or not a serving sibling would cover the count; a
// deleting pod is excluded rather than disqualifying.
func TestPodSetFullyServing_TerminalPodDisqualifies(t *testing.T) {
	serving := admittedPod("serving", corev1.PodRunning)
	cases := []struct {
		name    string
		pods    []*corev1.Pod
		desired int32
		want    bool
	}{
		{"healthy set", []*corev1.Pod{serving}, 1, true},
		{"failed pod with stale healthy conditions", []*corev1.Pod{admittedPod("dead", corev1.PodFailed)}, 1, false},
		{"succeeded pod with stale healthy conditions", []*corev1.Pod{admittedPod("done", corev1.PodSucceeded)}, 1, false},
		{"serving sibling does not cover a failed member", []*corev1.Pod{serving, admittedPod("dead", corev1.PodFailed)}, 1, false},
		{"deleting pod is still excluded, not disqualifying", []*corev1.Pod{serving, deletingPod(admittedPod("draining", corev1.PodRunning))}, 1, true},
		{"nothing expected proves nothing", []*corev1.Pod{serving}, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PodSetFullyServing(tc.pods, tc.desired); got != tc.want {
				t.Fatalf("PodSetFullyServing = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPodSetReadyAndServing_RequiresReadyAndTheGate: the rotation reading
// counts a pod only when PodReady and the serving gate agree. A pod whose
// gate is written but whose Ready never followed is in no Service's
// endpoints, so it neither counts nor is covered by a sibling that is;
// terminal and deleting pods read as they do for the admitted set.
func TestPodSetReadyAndServing_RequiresReadyAndTheGate(t *testing.T) {
	inRotation := rotationPod("ready", corev1.PodRunning)
	gateOnly := admittedPod("gate-written", corev1.PodRunning)
	readyNoGate := conditionedPod("ready-no-gate", corev1.PodRunning, corev1.ContainersReady, corev1.PodReady)
	cases := []struct {
		name    string
		pods    []*corev1.Pod
		desired int32
		want    bool
	}{
		{"ready and serving", []*corev1.Pod{inRotation}, 1, true},
		{"gate written but Ready never followed", []*corev1.Pod{gateOnly}, 1, false},
		{"Ready without the gate", []*corev1.Pod{readyNoGate}, 1, false},
		{"serving sibling does not cover a member whose Ready never followed", []*corev1.Pod{inRotation, gateOnly}, 2, false},
		{"a member short of rotation disqualifies even above the count", []*corev1.Pod{inRotation, gateOnly}, 1, false},
		{"deleting pod is excluded, not disqualifying", []*corev1.Pod{inRotation, deletingPod(rotationPod("draining", corev1.PodRunning))}, 1, true},
		{"terminal pod with stale conditions disqualifies", []*corev1.Pod{inRotation, rotationPod("dead", corev1.PodFailed)}, 1, false},
		{"nothing expected proves nothing", []*corev1.Pod{inRotation}, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PodSetReadyAndServing(tc.pods, tc.desired); got != tc.want {
				t.Fatalf("PodSetReadyAndServing = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPodSetPromotable(t *testing.T) {
	cases := []struct {
		name            string
		pods            []*corev1.Pod
		minReadySeconds int32
		extra           []func(*corev1.Pod) bool
		want            bool
		wantWait        time.Duration
	}{
		{
			// Nothing running proves nothing: an Instance whose pods are all
			// gone must never be stamped Ready by a vacuously clear bar.
			name: "empty set is never promotable",
			want: false,
		},
		{
			name:            "empty set is never promotable under a window either",
			pods:            []*corev1.Pod{},
			minReadySeconds: 20,
			want:            false,
		},
		{
			name: "ContainersReady without PodReady is below the bar",
			pods: []*corev1.Pod{promotePod("a", true, time.Time{})},
			want: false,
		},
		{
			name: "PodReady with no window clears the bar",
			pods: []*corev1.Pod{promotePod("a", true, promoteNow.Add(-time.Second))},
			want: true,
		},
		{
			name:            "inside the window reports the remainder",
			pods:            []*corev1.Pod{promotePod("a", true, promoteNow.Add(-5*time.Second))},
			minReadySeconds: 20,
			want:            false,
			wantWait:        15 * time.Second,
		},
		{
			name: "the remainder is the last pod to clear the window",
			pods: []*corev1.Pod{
				promotePod("a", true, promoteNow.Add(-15*time.Second)),
				promotePod("b", true, promoteNow.Add(-5*time.Second)),
			},
			minReadySeconds: 20,
			want:            false,
			wantWait:        15 * time.Second,
		},
		{
			name:            "elapsed window clears the bar at the exact boundary",
			pods:            []*corev1.Pod{promotePod("a", true, promoteNow.Add(-20*time.Second))},
			minReadySeconds: 20,
			want:            true,
		},
		{
			// Containers up for an hour, PodReady for two seconds: the window
			// runs from the Ready condition's transition, not from ContainersReady.
			name:            "the window runs from PodReady, not from ContainersReady",
			pods:            []*corev1.Pod{containersUpThenReadyPod("a", promoteNow.Add(-time.Hour), promoteNow.Add(-2*time.Second))},
			minReadySeconds: 20,
			want:            false,
			wantWait:        18 * time.Second,
		},
		{
			// A gang's window runs from the member that turned Ready last,
			// whatever its containers' age.
			name: "a gang's window runs from its last member's PodReady",
			pods: []*corev1.Pod{
				containersUpThenReadyPod("leader", promoteNow.Add(-time.Hour), promoteNow.Add(-25*time.Second)),
				containersUpThenReadyPod("worker", promoteNow.Add(-time.Hour), promoteNow.Add(-5*time.Second)),
			},
			minReadySeconds: 20,
			want:            false,
			wantWait:        15 * time.Second,
		},
		{
			name: "one pod short of PodReady holds the whole set with no remainder",
			pods: []*corev1.Pod{
				promotePod("a", true, promoteNow.Add(-time.Second)),
				promotePod("b", true, time.Time{}),
			},
			minReadySeconds: 20,
			want:            false,
		},
		{
			name: "a terminal pod is never promotable",
			pods: []*corev1.Pod{func() *corev1.Pod {
				p := promotePod("a", true, promoteNow.Add(-time.Second))
				p.Status.Phase = corev1.PodSucceeded
				return p
			}()},
			want: false,
		},
		{
			name:  "an unsatisfied extra predicate holds a PodReady set",
			pods:  []*corev1.Pod{promotePod("a", true, promoteNow.Add(-time.Second))},
			extra: []func(*corev1.Pod) bool{func(*corev1.Pod) bool { return false }},
			want:  false,
		},
		{
			name:  "a satisfied extra predicate leaves the bar to readiness",
			pods:  []*corev1.Pod{promotePod("a", true, promoteNow.Add(-time.Second))},
			extra: []func(*corev1.Pod) bool{func(*corev1.Pod) bool { return true }},
			want:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, wait := PodSetPromotable(tc.pods, tc.minReadySeconds, promoteNow, tc.extra...)
			if got != tc.want {
				t.Fatalf("promotable: got %t, want %t", got, tc.want)
			}
			if wait != tc.wantWait {
				t.Fatalf("wait: got %s, want %s", wait, tc.wantWait)
			}
		})
	}
}

// podInPhase builds a pod in the given phase. ready stamps a
// ContainersReady=True condition — on a terminal pod that models a stale
// condition the kubelet never cleared.
func podInPhase(name string, phase corev1.PodPhase, ready bool) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod"}}
	pod.Status.Phase = phase
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{{
			Type: corev1.ContainersReady, Status: corev1.ConditionTrue,
		}}
	}
	return pod
}

func TestIsTerminalPod(t *testing.T) {
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{"nil", nil, false},
		{"unset phase", podInPhase("p", "", false), false},
		{"pending", podInPhase("p", corev1.PodPending, false), false},
		{"running", podInPhase("p", corev1.PodRunning, true), false},
		{"unknown", podInPhase("p", corev1.PodUnknown, false), false},
		{"failed", podInPhase("p", corev1.PodFailed, false), true},
		{"succeeded", podInPhase("p", corev1.PodSucceeded, false), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsTerminalPod(tc.pod); got != tc.want {
				t.Fatalf("IsTerminalPod = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestExcludeTerminalPods(t *testing.T) {
	live := podInPhase("live", corev1.PodRunning, true)
	pending := podInPhase("pending", corev1.PodPending, false)
	got := ExcludeTerminalPods([]*corev1.Pod{
		podInPhase("failed", corev1.PodFailed, false),
		live,
		nil,
		podInPhase("succeeded", corev1.PodSucceeded, false),
		pending,
	})
	if len(got) != 2 || got[0] != live || got[1] != pending {
		t.Fatalf("ExcludeTerminalPods kept %d pods, want exactly [live pending]", len(got))
	}
	if out := ExcludeTerminalPods(nil); out == nil || len(out) != 0 {
		t.Fatalf("ExcludeTerminalPods(nil) = %v, want an empty non-nil slice", out)
	}
}

// A terminal pod is never runtime-ready, even when it still carries a
// ContainersReady=True condition from before it died.
func TestAllPodsRuntimeReady_TerminalPodNeverReady(t *testing.T) {
	ready := podInPhase("ready", corev1.PodRunning, true)
	cases := []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{"empty", nil, false},
		{"all ready", []*corev1.Pod{ready, podInPhase("ready-2", corev1.PodRunning, true)}, true},
		{"one not ready", []*corev1.Pod{ready, podInPhase("booting", corev1.PodRunning, false)}, false},
		{"failed with stale ready condition", []*corev1.Pod{ready, podInPhase("dead", corev1.PodFailed, true)}, false},
		{"succeeded with stale ready condition", []*corev1.Pod{podInPhase("done", corev1.PodSucceeded, true)}, false},
		{"only terminal", []*corev1.Pod{podInPhase("dead", corev1.PodFailed, false)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := AllPodsRuntimeReady(tc.pods); got != tc.want {
				t.Fatalf("AllPodsRuntimeReady = %v, want %v", got, tc.want)
			}
		})
	}
}

// A pod with a deletion timestamp is gone for every promote and hand-over
// decision whatever its readiness says: the kubelet keeps a terminating
// container answering its probe through the grace period while the pod is
// already out of its Service. Both shared readings leave such a pod out of
// the set they judge, so a set short because of it waits, and no later
// instant is known to promote it.
func TestPromoteBars_DeletingPodIsGone(t *testing.T) {
	deleting := func(name string) *corev1.Pod {
		pod := promotePod(name, true, promoteNow.Add(-time.Minute))
		at := metav1.NewTime(promoteNow)
		pod.DeletionTimestamp = &at
		return pod
	}
	cases := []struct {
		name string
		pods []*corev1.Pod
	}{
		{"the only pod is being deleted", []*corev1.Pod{deleting("a")}},
		{"one member of the set is being deleted", []*corev1.Pod{
			promotePod("live", true, promoteNow.Add(-time.Minute)),
			deleting("b"),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if AllPodsRuntimeReady(tc.pods) {
				t.Errorf("AllPodsRuntimeReady = true; a pod being deleted must not count as runtime-ready")
			}
			for _, window := range []int32{0, 20} {
				promotable, wait := PodSetPromotable(tc.pods, window, promoteNow)
				if promotable || wait != 0 {
					t.Errorf("PodSetPromotable(window=%ds) = (%t, %s), want (false, 0)", window, promotable, wait)
				}
			}
		})
	}
}

// The fully-serving reading skips a pod that is on its way out: one with a
// deletion timestamp, and one the surge drain itself holds out of rotation
// ahead of deleting it. Neither disqualifies a set whose replacement
// serves, neither covers a desired slot, and a hold by any other writer
// is not the surge's drain.
func TestPodSetFullyServing_SkipsAPodTheSurgeDrained(t *testing.T) {
	gated := func(name string, status corev1.ConditionStatus, writers ...podreadiness.Message) *corev1.Pod {
		message := ""
		if len(writers) > 0 {
			raw, err := json.Marshal(writers)
			if err != nil {
				t.Fatal(err)
			}
			message = string(raw)
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{
					{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
					{Type: podreadiness.ConditionType, Status: status, Message: message},
				},
			},
		}
	}
	surgeDrain := podreadiness.Message{UserAgent: podreadiness.WriterUpdateSurgeDrain, Key: "update-surge-drain-0-1"}
	deleteDrain := podreadiness.Message{UserAgent: podreadiness.WriterDeleteDrain, Key: "0"}
	serving := func(name string) *corev1.Pod { return gated(name, corev1.ConditionTrue) }
	deleting := func(pod *corev1.Pod) *corev1.Pod {
		ts := metav1.NewTime(time.Now())
		pod.DeletionTimestamp = &ts
		pod.Finalizers = []string{"ome.io/test"}
		return pod
	}
	terminal := func(pod *corev1.Pod) *corev1.Pod {
		pod.Status.Phase = corev1.PodFailed
		return pod
	}

	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{name: "surge-drained source beside a serving replacement", pods: []*corev1.Pod{gated("source", corev1.ConditionFalse, surgeDrain), serving("replacement")}, want: true},
		{name: "deleting source beside a serving replacement", pods: []*corev1.Pod{deleting(serving("source")), serving("replacement")}, want: true},
		{name: "surge-drained source alone covers nothing", pods: []*corev1.Pod{gated("source", corev1.ConditionFalse, surgeDrain)}, want: false},
		{name: "surge-drained source beside a terminal replacement", pods: []*corev1.Pod{gated("source", corev1.ConditionFalse, surgeDrain), terminal(serving("replacement"))}, want: false},
		{name: "surge-drained source beside a replacement not yet in rotation", pods: []*corev1.Pod{gated("source", corev1.ConditionFalse, surgeDrain), gated("replacement", corev1.ConditionFalse)}, want: false},
		{name: "source another writer holds beside a serving replacement", pods: []*corev1.Pod{gated("source", corev1.ConditionFalse, deleteDrain), serving("replacement")}, want: false},
		{name: "source held by the surge drain and another writer", pods: []*corev1.Pod{gated("source", corev1.ConditionFalse, deleteDrain, surgeDrain), serving("replacement")}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := PodSetFullyServing(tc.pods, 1); got != tc.want {
				t.Fatalf("PodSetFullyServing = %v, want %v", got, tc.want)
			}
		})
	}
}

// Grouping pods by instance preserves their order within each group.

// indexedPod is a pod whose Instance index label carries the raw value
// given; "" leaves the label off.
func indexedPod(name, index string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{}}}
	if index != "" {
		pod.Labels[LabelInstanceIdx] = index
	}
	return pod
}

// bucketNames is the names of a bucket's pods, in bucket order.
func bucketNames(bucket []*corev1.Pod) []string {
	names := make([]string, 0, len(bucket))
	for _, pod := range bucket {
		names = append(names, pod.Name)
	}
	return names
}

// indexLists are the two kinds of list the bucketing reads: one whose
// indexes lie close together, as a Component's do, and one with an index
// far from the rest.
var indexLists = map[string]struct {
	far string
}{
	"indexes close together":     {far: "3"},
	"an index far from the rest": {far: "2147483647"},
}

// TestBucketPodsByInstanceIdx_KeepsEachInstancesPodsInListOrder: every pod
// with a well-formed index label lands in its Instance's bucket in the
// order the list gives, whatever order the Instances come in; a pod with
// no label, one whose label is not an int32 and a nil entry are left out,
// and an Instance with no pod has no bucket.
func TestBucketPodsByInstanceIdx_KeepsEachInstancesPodsInListOrder(t *testing.T) {
	for name, list := range indexLists {
		t.Run(name, func(t *testing.T) {
			pods := []*corev1.Pod{
				indexedPod("a", "2"), indexedPod("b", "0"), indexedPod("c", "2"), nil,
				indexedPod("d", "x"), indexedPod("e", ""), indexedPod("f", "0"), indexedPod("g", "-1"),
				indexedPod("h", list.far), indexedPod("i", "2147483648"), indexedPod("j", "2"),
			}
			got := BucketPodsByInstanceIdx(pods)
			want := map[string][]string{"2": {"a", "c", "j"}, "0": {"b", "f"}, "-1": {"g"}, list.far: {"h"}}
			if len(got) != len(want) {
				t.Errorf("%d buckets, want %d", len(got), len(want))
			}
			for index, names := range want {
				idx, _ := InstanceIdxFromLabels(indexedPod("", index))
				if diff := cmp.Diff(names, bucketNames(got[idx])); diff != "" {
					t.Errorf("bucket %d (-want +got):\n%s", idx, diff)
				}
			}
		})
	}
}

// TestBucketPodsByInstanceIdx_ABucketGrownByACallerLeavesTheOthersWhole: a
// caller that appends to one Instance's bucket changes no other bucket and
// no entry of the list it bucketed, whichever bucket it grows.
func TestBucketPodsByInstanceIdx_ABucketGrownByACallerLeavesTheOthersWhole(t *testing.T) {
	for name, list := range indexLists {
		t.Run(name, func(t *testing.T) {
			indexes := []string{"0", "1", list.far}
			var pods []*corev1.Pod
			for round := 0; round < 2; round++ {
				for _, index := range indexes {
					pods = append(pods, indexedPod(fmt.Sprintf("pod-%s-%d", index, round), index))
				}
			}
			listed := bucketNames(pods)
			for _, grown := range indexes {
				got := BucketPodsByInstanceIdx(pods)
				grownIdx, _ := InstanceIdxFromLabels(indexedPod("", grown))
				got[grownIdx] = append(got[grownIdx], indexedPod("extra", grown))
				for _, index := range indexes {
					if index == grown {
						continue
					}
					idx, _ := InstanceIdxFromLabels(indexedPod("", index))
					want := []string{fmt.Sprintf("pod-%s-0", index), fmt.Sprintf("pod-%s-1", index)}
					if diff := cmp.Diff(want, bucketNames(got[idx])); diff != "" {
						t.Errorf("bucket %s grown: bucket %s (-want +got):\n%s", grown, index, diff)
					}
				}
				if diff := cmp.Diff(listed, bucketNames(pods)); diff != "" {
					t.Errorf("bucket %s grown: the list (-want +got):\n%s", grown, diff)
				}
			}
		})
	}
}

// podsOneAtATime is the grouping as a reader would write it, one append
// per pod: the reference the bucketing is held to.
func podsOneAtATime(pods []*corev1.Pod) map[int32][]*corev1.Pod {
	by := map[int32][]*corev1.Pod{}
	for _, pod := range pods {
		if idx, ok := InstanceIdxFromLabels(pod); ok {
			by[idx] = append(by[idx], pod)
		}
	}
	return by
}

// TestBucketPodsByInstanceIdx_AgreesWithTheOneAtATimeGroupingOnRandomLists:
// over 300,000 random lists of up to 48 entries drawn from pods of eleven
// index labels (well-formed, absent, not an int32, the int32 limits) and
// nil entries, close together or with one far from the rest, the buckets
// equal the grouping made one append at a time, bucket for bucket and pod
// for pod.
func TestBucketPodsByInstanceIdx_AgreesWithTheOneAtATimeGroupingOnRandomLists(t *testing.T) {
	pool := []*corev1.Pod{nil}
	for i, index := range []string{"0", "1", "2", "3", "7", "-1", "2147483647", "2147483648", "x", "", ""} {
		pool = append(pool, indexedPod(fmt.Sprintf("pod-%d", i), index))
	}
	const cases = 300000
	rng := rand.New(rand.NewSource(17))
	var buckets, bucketed int
	for n := 0; n < cases; n++ {
		list := make([]*corev1.Pod, rng.Intn(49))
		for i := range list {
			list[i] = pool[rng.Intn(len(pool))]
		}
		want := podsOneAtATime(list)
		got := BucketPodsByInstanceIdx(list)
		if len(got) != len(want) {
			t.Fatalf("case %d: %d buckets, want %d", n, len(got), len(want))
		}
		for idx, wantBucket := range want {
			gotBucket := got[idx]
			if len(gotBucket) != len(wantBucket) {
				t.Fatalf("case %d: bucket %d has %d pods, want %d", n, idx, len(gotBucket), len(wantBucket))
			}
			for i := range wantBucket {
				if gotBucket[i] != wantBucket[i] {
					t.Fatalf("case %d: bucket %d position %d holds %v, want %v", n, idx, i, gotBucket[i], wantBucket[i])
				}
			}
			buckets++
			bucketed += len(wantBucket)
		}
	}
	t.Logf("%d lists agreed over %d buckets and %d bucketed pods", cases, buckets, bucketed)
}

// Cached pod reads share the objects held by the cache.

// TestListCachedOMENativePodsByName_AsksTheCacheForItsOwnPods holds the
// cached list to the request the manager's cache answers without a copy:
// the namespace, the Component's index value, and the deep copy switched
// off. The plain list over the same reader leaves the switch unset.
func TestListCachedOMENativePodsByName_AsksTheCacheForItsOwnPods(t *testing.T) {
	lists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	reader := fakeclient.New(t, lists,
		fakeclient.WithIndex(&corev1.Pod{}, OMENativePodIndexField, OMENativePodIndexExtractor),
		fakeclient.WithObjects(
			newDiscoverPodFor("eng-0", "isvc", workload.ComponentEngine),
			newDiscoverPodFor("dec-0", "isvc", workload.ComponentDecoder)))
	got, err := ListCachedOMENativePodsByName(context.Background(), reader, "ns", "isvc", workload.ComponentEngine)
	if err != nil {
		t.Fatalf("ListCachedOMENativePodsByName: %v", err)
	}
	assertPodSet(t, "cached", got, map[string]bool{"eng-0": true})
	if _, err := ListOMENativePodsByName(context.Background(), reader, "ns", "isvc", workload.ComponentEngine, true); err != nil {
		t.Fatalf("ListOMENativePodsByName: %v", err)
	}
	options := fakeclient.OptionsOf[client.ListOptions](lists)
	if len(options) != 2 {
		t.Fatalf("recorded %d pod lists, want 2", len(options))
	}
	cached, plain := options[0], options[1]
	if cached.Namespace != "ns" {
		t.Errorf("the cached list asked namespace %q, want ns", cached.Namespace)
	}
	want := OMENativePodIndexValue("isvc", workload.ComponentEngine)
	if value, ok := cached.FieldSelector.RequiresExactMatch(OMENativePodIndexField); !ok || value != want {
		t.Errorf("the cached list asked the field selector %v, want %s=%s", cached.FieldSelector, OMENativePodIndexField, want)
	}
	if cached.UnsafeDisableDeepCopy == nil || !*cached.UnsafeDisableDeepCopy {
		t.Errorf("the cached list asked for copies; want the cache's own pods (UnsafeDisableDeepCopy)")
	}
	if plain.UnsafeDisableDeepCopy != nil {
		t.Errorf("the plain list set the deep-copy switch to %v; want it unset", *plain.UnsafeDisableDeepCopy)
	}
}

// TestListCachedOMENativePodsByName_HandsOutTheHeldPods holds the list over
// a cache stand-in to no copy at all: the pods handed back carry the held
// pods' own labels. The stand-in has no index, so the list takes the label
// path, which asks for the cache's own pods as the index path does.
func TestListCachedOMENativePodsByName_HandsOutTheHeldPods(t *testing.T) {
	held := newDiscoverPodFor("eng-0", "isvc", workload.ComponentEngine)
	reader := fakeclient.ReadFromMemory(held)
	got, err := ListCachedOMENativePodsByName(context.Background(), reader, "ns", "isvc", workload.ComponentEngine)
	if err != nil {
		t.Fatalf("ListCachedOMENativePodsByName: %v", err)
	}
	if reader.Copies != 0 {
		t.Errorf("the cache copied %d pods for the list, want none", reader.Copies)
	}
	if len(got) != 1 || reflect.ValueOf(got[0].Labels).Pointer() != reflect.ValueOf(held.Labels).Pointer() {
		t.Errorf("the list handed back a copy of %s; want the held pod's own labels", held.Name)
	}
}

func TestSharedPodListBorrowsOnlyOnTheCachedRead(t *testing.T) {
	for _, tc := range []struct {
		name     string
		useIndex bool
		copies   int
	}{
		{"cache without the index", true, 0},
		{"live reader", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held := newDiscoverPodFor("eng-0", "isvc", workload.ComponentEngine)
			reader := fakeclient.ReadFromMemory(held)
			list := workload.NewCachedPodList(fakeclient.New(t))
			got, err := list.Pods(t.Context(), func(ctx context.Context) ([]*corev1.Pod, error) {
				return ListOMENativePodsByName(ctx, reader, "ns", "isvc", workload.ComponentEngine, tc.useIndex)
			})
			if err != nil {
				t.Fatal(err)
			}
			assertPodSet(t, tc.name, got, map[string]bool{held.Name: true})
			if reader.Copies != tc.copies {
				t.Errorf("reader copied %d pods, want %d", reader.Copies, tc.copies)
			}
		})
	}
}

// The live pod count excludes pods that have finished.

func phasePod(name string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.PodStatus{Phase: phase}}
}

// TestLivePodCount_OnEveryPicture holds the count of pods outside a
// terminal phase: Running and Pending pods count, Failed and Succeeded
// pods and nil entries do not.
func TestLivePodCount_OnEveryPicture(t *testing.T) {
	pictures := []struct {
		name string
		pods []*corev1.Pod
		want int
	}{
		{name: "no pod", want: 0},
		{name: "an empty list", pods: []*corev1.Pod{}, want: 0},
		{name: "a Running pod", pods: []*corev1.Pod{phasePod("a", corev1.PodRunning)}, want: 1},
		{name: "a Pending pod", pods: []*corev1.Pod{phasePod("a", corev1.PodPending)}, want: 1},
		{name: "a pod with no phase", pods: []*corev1.Pod{phasePod("a", "")}, want: 1},
		{name: "a Failed pod", pods: []*corev1.Pod{phasePod("a", corev1.PodFailed)}, want: 0},
		{name: "a Succeeded pod", pods: []*corev1.Pod{phasePod("a", corev1.PodSucceeded)}, want: 0},
		{name: "a nil entry", pods: []*corev1.Pod{nil}, want: 0},
		{name: "two live pods around a terminal one and a nil entry", pods: []*corev1.Pod{phasePod("a", corev1.PodRunning), phasePod("b", corev1.PodFailed), nil, phasePod("c", corev1.PodPending)}, want: 2},
	}
	for _, pic := range pictures {
		t.Run(pic.name, func(t *testing.T) {
			if got := LivePodCount(pic.pods); got != pic.want {
				t.Errorf("LivePodCount = %d, want %d", got, pic.want)
			}
			if got := len(ExcludeTerminalPods(pic.pods)); got != pic.want {
				t.Errorf("len(ExcludeTerminalPods) = %d, want %d", got, pic.want)
			}
		})
	}
}

// TestLivePodCount_AgreesWithTheListOnRandomLists holds the count to the
// length of the list ExcludeTerminalPods keeps, over random lists of pods
// in every phase with nil entries among them.
func TestLivePodCount_AgreesWithTheListOnRandomLists(t *testing.T) {
	rng := randv2.New(randv2.NewPCG(30, 1107))
	phases := []corev1.PodPhase{corev1.PodRunning, corev1.PodPending, corev1.PodFailed, corev1.PodSucceeded, corev1.PodUnknown, ""}
	draws, live := 100000, 0
	for i := 0; i < draws; i++ {
		var pods []*corev1.Pod
		for n := rng.IntN(10); n > 0; n-- {
			if rng.IntN(8) == 0 {
				pods = append(pods, nil)
				continue
			}
			pods = append(pods, phasePod("p", phases[rng.IntN(len(phases))]))
		}
		got, want := LivePodCount(pods), len(ExcludeTerminalPods(pods))
		if got != want {
			t.Fatalf("draw %d: LivePodCount = %d, len(ExcludeTerminalPods) = %d", i, got, want)
		}
		live += got
	}
	t.Logf("%d draws, %d live pods counted", draws, live)
}

// Succeeded and failed pods have reached a terminal phase.

// The presence rule and the serving predicate name the same phases. A pod
// that IsTerminalPod reads as absent never reads as serving, whatever
// conditions it still carries, and under every other phase a pod with
// Ready and the serving gate True serves.
func TestIsTerminalPod_NamesThePhasesThatServeNothing(t *testing.T) {
	for _, phase := range []corev1.PodPhase{"", corev1.PodPending, corev1.PodRunning, corev1.PodUnknown, corev1.PodFailed, corev1.PodSucceeded} {
		pod := &corev1.Pod{Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
			},
		}}
		terminal := IsTerminalPod(pod)
		if want := phase == corev1.PodFailed || phase == corev1.PodSucceeded; terminal != want {
			t.Errorf("phase %q: IsTerminalPod = %t, want %t", phase, terminal, want)
		}
		if serves := podreadiness.ReadyAndServing(pod); serves == terminal {
			t.Errorf("phase %q: ReadyAndServing = %t beside IsTerminalPod = %t, want exactly one of them true", phase, serves, terminal)
		}
	}
}
