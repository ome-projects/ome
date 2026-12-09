package util

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// invPod builds one OMENative pod of a Component and Instance index. serving
// makes it Ready with the serving gate True, the state in which a routable
// pod carries traffic. Without a runner label the pod is routable.
func invPod(name string, comp v1beta1.ComponentType, idx int32, hash, protocol string, serving bool) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		constants.OMEComponentLabel: string(comp),
		query.LabelInstanceIdx:      strconv.Itoa(int(idx)),
		query.LabelRevisionHash:     hash,
	}}}
	if protocol != "" {
		pod.Labels[query.LabelPairingProtocol] = protocol
	}
	if serving {
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
		}
	}
	return pod
}

// invOpts are the sampler options with every default filled, the shape the
// sampler evaluates with.
func invOpts() InvariantSamplerOptions { return withInvariantDefaults(InvariantSamplerOptions{}) }

// asRunner stamps the runner label a gang pod carries: leader or worker.
func asRunner(pod *corev1.Pod, runner string) *corev1.Pod {
	pod.Labels[query.LabelRunner] = runner
	return pod
}

func invObservation(budgets map[v1beta1.ComponentType]ComponentBudget, pods ...*corev1.Pod) *targetObservation {
	return &targetObservation{
		target:  InvariantTarget{Namespace: "ns", Name: "svc"},
		isvc:    &v1beta1.InferenceService{},
		pods:    pods,
		rows:    map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{},
		budgets: budgets,
	}
}

func findingsOf(t *testing.T, got []finding, invariant string) []finding {
	t.Helper()
	var out []finding
	for _, f := range got {
		if f.invariant == invariant {
			out = append(out, f)
		}
	}
	return out
}

func expectOneFinding(t *testing.T, got []finding, invariant, subject, detailPart string) {
	t.Helper()
	fs := findingsOf(t, got, invariant)
	if len(fs) != 1 {
		t.Fatalf("want one %s finding, got %+v", invariant, fs)
	}
	if fs[0].subject != subject || !strings.Contains(fs[0].detail, detailPart) {
		t.Fatalf("want %s finding on %q mentioning %q, got %+v", invariant, subject, detailPart, fs[0])
	}
}

func expectNoFinding(t *testing.T, got []finding, invariant string) {
	t.Helper()
	if fs := findingsOf(t, got, invariant); len(fs) != 0 {
		t.Fatalf("want no %s finding, got %+v", invariant, fs)
	}
}

func TestInvariantPairableCapacity(t *testing.T) {
	engineOnly := map[v1beta1.ComponentType]ComponentBudget{v1beta1.EngineComponent: {Desired: 2, MaxUnavailable: 0}}

	t.Run("floor holds while every desired pod serves", func(t *testing.T) {
		obs := invObservation(engineOnly,
			invPod("e0", v1beta1.EngineComponent, 0, "h1", "", true),
			invPod("e1", v1beta1.EngineComponent, 1, "h1", "", true))
		armed := map[string]int32{}
		expectNoFinding(t, evaluateTarget(obs, armed, invOpts()), InvariantPairableCapacity)
		if armed["ns/svc/engine"] != 2 {
			t.Fatalf("a fully serving Component must arm its floor, got %v", armed)
		}
	})

	t.Run("floor broken once armed", func(t *testing.T) {
		obs := invObservation(engineOnly,
			invPod("e0", v1beta1.EngineComponent, 0, "h1", "", true),
			invPod("e1", v1beta1.EngineComponent, 1, "h1", "", false))
		armed := map[string]int32{"ns/svc/engine": 2}
		expectOneFinding(t, evaluateTarget(obs, armed, invOpts()), InvariantPairableCapacity, "engine", "1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 0)")
	})

	t.Run("a Component still starting is not read as a drop", func(t *testing.T) {
		obs := invObservation(engineOnly, invPod("e0", v1beta1.EngineComponent, 0, "h1", "", true))
		expectNoFinding(t, evaluateTarget(obs, map[string]int32{}, invOpts()), InvariantPairableCapacity)
	})

	t.Run("no cap means no floor", func(t *testing.T) {
		uncapped := map[v1beta1.ComponentType]ComponentBudget{v1beta1.EngineComponent: {Desired: 2, MaxUnavailable: escalation.BudgetNoLimit}}
		obs := invObservation(uncapped)
		expectNoFinding(t, evaluateTarget(obs, map[string]int32{"ns/svc/engine": 2}, invOpts()), InvariantPairableCapacity)
	})

	leader := string(v1beta1.RunnerNameLeader)
	worker := string(v1beta1.RunnerNameWorker)

	t.Run("a gang counts once, by its leader", func(t *testing.T) {
		obs := invObservation(engineOnly,
			asRunner(invPod("e0-leader", v1beta1.EngineComponent, 0, "h1", "", false), leader),
			asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "h1", "", true), worker),
			asRunner(invPod("e0-worker-2", v1beta1.EngineComponent, 0, "h1", "", true), worker),
			asRunner(invPod("e1-leader", v1beta1.EngineComponent, 1, "h1", "", true), leader),
			asRunner(invPod("e1-worker-1", v1beta1.EngineComponent, 1, "h1", "", true), worker),
			asRunner(invPod("e1-worker-2", v1beta1.EngineComponent, 1, "h1", "", true), worker))
		got := evaluateTarget(obs, map[string]int32{"ns/svc/engine": 2}, invOpts())
		expectOneFinding(t, got, InvariantPairableCapacity, "engine", "1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 1)")
	})

	t.Run("a gang whose leader serves counts while a worker is down", func(t *testing.T) {
		obs := invObservation(engineOnly,
			asRunner(invPod("e0-leader", v1beta1.EngineComponent, 0, "h1", "", true), leader),
			asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "h1", "", false), worker),
			asRunner(invPod("e1-leader", v1beta1.EngineComponent, 1, "h1", "", true), leader),
			asRunner(invPod("e1-worker-1", v1beta1.EngineComponent, 1, "h1", "", true), worker))
		expectNoFinding(t, evaluateTarget(obs, map[string]int32{"ns/svc/engine": 2}, invOpts()), InvariantPairableCapacity)
	})

	t.Run("serving workers alone neither arm the floor nor hold it", func(t *testing.T) {
		obs := invObservation(engineOnly,
			asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "h1", "", true), worker),
			asRunner(invPod("e1-worker-1", v1beta1.EngineComponent, 1, "h1", "", true), worker))
		armed := map[string]int32{}
		expectNoFinding(t, evaluateTarget(obs, armed, invOpts()), InvariantPairableCapacity)
		if armed["ns/svc/engine"] != 0 {
			t.Fatalf("workers must not arm the floor, got %v", armed)
		}
		expectOneFinding(t, evaluateTarget(obs, map[string]int32{"ns/svc/engine": 2}, invOpts()), InvariantPairableCapacity, "engine",
			"0 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: none)")
	})

	t.Run("two serving pods of one index are one Instance", func(t *testing.T) {
		obs := invObservation(engineOnly,
			invPod("e0-0", v1beta1.EngineComponent, 0, "h1", "", true),
			invPod("e0-1", v1beta1.EngineComponent, 0, "h2", "", true),
			invPod("e1-0", v1beta1.EngineComponent, 1, "h1", "", false))
		expectOneFinding(t, evaluateTarget(obs, map[string]int32{"ns/svc/engine": 2}, invOpts()), InvariantPairableCapacity, "engine",
			"1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 0)")
	})

	pair := map[v1beta1.ComponentType]ComponentBudget{
		v1beta1.EngineComponent:  {Desired: 2, MaxUnavailable: 0},
		v1beta1.DecoderComponent: {Desired: 2, MaxUnavailable: 0},
	}
	armedPair := func() map[string]int32 { return map[string]int32{"ns/svc/engine": 2, "ns/svc/decoder": 2} }

	t.Run("protocol transition counts only pairable Instances", func(t *testing.T) {
		obs := invObservation(pair,
			invPod("e0", v1beta1.EngineComponent, 0, "h1", "v1", true),
			invPod("e1", v1beta1.EngineComponent, 1, "h2", "v2", true),
			invPod("d0", v1beta1.DecoderComponent, 0, "h3", "v1", true),
			invPod("d1", v1beta1.DecoderComponent, 1, "h3", "v1", true))
		obs.isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("v2")}
		got := evaluateTarget(obs, armedPair(), invOpts())
		// e1 on v2 has no decoder to pair with; both decoders pair with e0.
		expectOneFinding(t, got, InvariantPairableCapacity, "engine",
			`1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 0,1; pairing transition to "v2" in flight)`)
	})

	t.Run("protocol transition reads the gang's leader", func(t *testing.T) {
		obs := invObservation(pair,
			asRunner(invPod("e0-leader", v1beta1.EngineComponent, 0, "h1", "v1", true), leader),
			asRunner(invPod("e0-worker", v1beta1.EngineComponent, 0, "h1", "v1", true), worker),
			asRunner(invPod("e1-leader", v1beta1.EngineComponent, 1, "h2", "v2", false), leader),
			asRunner(invPod("e1-worker", v1beta1.EngineComponent, 1, "h2", "v2", true), worker),
			invPod("d0", v1beta1.DecoderComponent, 0, "h3", "v1", true),
			invPod("d1", v1beta1.DecoderComponent, 1, "h4", "v2", true))
		obs.isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("v2")}
		got := evaluateTarget(obs, armedPair(), invOpts())
		// Engine 1's leader is down: engine 1 does not serve, and d1 on v2
		// has no engine to pair with however Ready e1's worker is.
		fs := findingsOf(t, got, InvariantPairableCapacity)
		if len(fs) != 2 || fs[0].subject != "decoder" || fs[1].subject != "engine" {
			t.Fatalf("want a decoder and an engine finding, got %+v", fs)
		}
		if want := `1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 0,1; pairing transition to "v2" in flight)`; fs[0].detail != want {
			t.Fatalf("decoder detail: want %q, got %q", want, fs[0].detail)
		}
		if want := `1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 0; pairing transition to "v2" in flight)`; fs[1].detail != want {
			t.Fatalf("engine detail: want %q, got %q", want, fs[1].detail)
		}
	})

	t.Run("Ready workers on the old protocol do not keep a protocol change in flight", func(t *testing.T) {
		obs := invObservation(pair,
			asRunner(invPod("e0-worker", v1beta1.EngineComponent, 0, "h1", "v1", true), worker),
			asRunner(invPod("e1-leader", v1beta1.EngineComponent, 1, "h2", "v2", true), leader),
			asRunner(invPod("e1-worker", v1beta1.EngineComponent, 1, "h2", "v2", true), worker),
			invPod("d0", v1beta1.DecoderComponent, 0, "h4", "v2", true),
			invPod("d1", v1beta1.DecoderComponent, 1, "h4", "v2", true))
		obs.isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("v2")}
		got := evaluateTarget(obs, armedPair(), invOpts())
		// Engine 0's leader is gone, so engine 0 does not serve, and every
		// pod that takes traffic is on v2: the engine is one Instance short
		// with no transition in flight, whatever protocol its worker shows.
		expectOneFinding(t, got, InvariantPairableCapacity, "engine", "1 pairable serving Instances, floor 2 (desired 2, maxUnavailable 0; serving Instances: 1)")
	})

	t.Run("protocol transition with a pair on each protocol holds", func(t *testing.T) {
		obs := invObservation(pair,
			invPod("e0", v1beta1.EngineComponent, 0, "h1", "v1", true),
			invPod("e1", v1beta1.EngineComponent, 1, "h2", "v2", true),
			invPod("d0", v1beta1.DecoderComponent, 0, "h3", "v1", true),
			invPod("d1", v1beta1.DecoderComponent, 1, "h4", "v2", true))
		obs.isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("v2")}
		expectNoFinding(t, evaluateTarget(obs, armedPair(), invOpts()), InvariantPairableCapacity)
	})

	t.Run("empty protocol pairs with anything", func(t *testing.T) {
		obs := invObservation(pair,
			invPod("e0", v1beta1.EngineComponent, 0, "h1", "v1", true),
			invPod("e1", v1beta1.EngineComponent, 1, "h2", "v2", true),
			invPod("d0", v1beta1.DecoderComponent, 0, "h3", "", true),
			invPod("d1", v1beta1.DecoderComponent, 1, "h3", "", true))
		obs.isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("v2")}
		expectNoFinding(t, evaluateTarget(obs, armedPair(), invOpts()), InvariantPairableCapacity)
	})
}

func TestInvariantBudgetPlusOne(t *testing.T) {
	engine := v1beta1.EngineComponent
	// Four engines under maxUnavailable 1: the floor is three serving Instances.
	budgets := map[v1beta1.ComponentType]ComponentBudget{engine: {Desired: 4, MaxUnavailable: 1}}
	readyAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	promoted := func(index int32) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadySince: &metav1.Time{Time: readyAt}}
	}
	serving := func(names ...string) []*corev1.Pod {
		var out []*corev1.Pod
		for i, name := range names {
			out = append(out, invPod(name, engine, int32(i+1), "h2", "", true))
		}
		return out
	}
	cases := []struct {
		name string
		// e0 is instance 0's pod; the others serve on their own indexes.
		e0     *corev1.Pod
		others []*corev1.Pod
		row    v1beta1.OMENativeInstanceStatus
		// wantReading is the name the one finding is recorded under: the
		// budget-plus-one reading, or I1 itself.
		wantReading string
		wantDetail  string
	}{
		{
			name:        "one short while a promoted pod restarted after Ready",
			e0:          withLastTermination(invPod("e0", engine, 0, "h2", "", false), readyAt.Add(10*time.Second)),
			others:      serving("e1", "e2"),
			row:         promoted(0),
			wantReading: ReadingBudgetPlusOne,
			wantDetail:  "2 pairable serving Instances, floor 3 (desired 4, maxUnavailable 1; serving Instances: 1,2); instance 0 was promoted and has not proven itself since",
		},
		{
			name:   "one short while the row remembers a crash after Ready",
			e0:     invPod("e0", engine, 0, "h2", "", false),
			others: serving("e1", "e2"),
			row: func() v1beta1.OMENativeInstanceStatus {
				row := promoted(0)
				row.LastFailure = &v1beta1.InstanceTermination{PodName: "e0", Reason: "Error", Time: metav1.NewTime(readyAt.Add(10 * time.Second))}
				return row
			}(),
			wantReading: ReadingBudgetPlusOne,
			wantDetail:  "instance 0 was promoted and has not proven itself since",
		},
		{
			name:        "one short with no promoted set unproven",
			e0:          invPod("e0", engine, 0, "h2", "", false),
			others:      serving("e1", "e2"),
			row:         promoted(0),
			wantReading: InvariantPairableCapacity,
			wantDetail:  "2 pairable serving Instances, floor 3 (desired 4, maxUnavailable 1; serving Instances: 1,2)",
		},
		{
			name:        "a restart before Ready is boot, not a crash",
			e0:          withLastTermination(invPod("e0", engine, 0, "h2", "", false), readyAt.Add(-10*time.Second)),
			others:      serving("e1", "e2"),
			row:         promoted(0),
			wantReading: InvariantPairableCapacity,
			wantDetail:  "2 pairable serving Instances, floor 3",
		},
		{
			name:        "a pod created after Ready is a new pod, not a restart",
			e0:          createdAfterReady(invPod("e0", engine, 0, "h2", "", false), readyAt.Add(time.Minute)),
			others:      serving("e1", "e2"),
			row:         promoted(0),
			wantReading: InvariantPairableCapacity,
			wantDetail:  "2 pairable serving Instances, floor 3",
		},
		{
			name:        "two short is the plain finding even with an unproven set",
			e0:          withLastTermination(invPod("e0", engine, 0, "h2", "", false), readyAt.Add(10*time.Second)),
			others:      serving("e1"),
			row:         promoted(0),
			wantReading: InvariantPairableCapacity,
			wantDetail:  "1 pairable serving Instances, floor 3",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := invObservation(budgets, append([]*corev1.Pod{tc.e0}, tc.others...)...)
			obs.rows = map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{engine: {tc.row}}
			got := evaluateTarget(obs, map[string]int32{"ns/svc/engine": 4}, invOpts())
			expectOneFinding(t, got, tc.wantReading, "engine", tc.wantDetail)
			// The shortfall is recorded under one name, never both.
			other := ReadingBudgetPlusOne
			if tc.wantReading == ReadingBudgetPlusOne {
				other = InvariantPairableCapacity
			}
			expectNoFinding(t, got, other)
		})
	}
}

func TestInvariantTrafficBacked(t *testing.T) {
	target := func(revision string, percent int32) v1beta1.ComponentTrafficTarget {
		return v1beta1.ComponentTrafficTarget{RevisionName: "svc-engine-" + revision, Percent: percent}
	}
	leader := string(v1beta1.RunnerNameLeader)
	worker := string(v1beta1.RunnerNameWorker)
	cases := []struct {
		name    string
		pods    []*corev1.Pod
		targets []v1beta1.ComponentTrafficTarget
		// wantSubject is the one expected finding's subject; empty wants none.
		wantSubject, wantDetail string
	}{
		{
			name:    "a serving pod on the revision backs the target",
			pods:    []*corev1.Pod{invPod("e0", v1beta1.EngineComponent, 0, "abc", "", true)},
			targets: []v1beta1.ComponentTrafficTarget{target("abc", 100)},
		},
		{
			name:    "a zero-percent target asks for nothing",
			pods:    []*corev1.Pod{invPod("e0", v1beta1.EngineComponent, 0, "abc", "", true)},
			targets: []v1beta1.ComponentTrafficTarget{target("abc", 100), target("old", 0)},
		},
		{
			name: "a Component with no serving pod at all is not the traffic check's",
			pods: []*corev1.Pod{
				invPod("e0", v1beta1.EngineComponent, 0, "abc", "", false),
				invPod("e1", v1beta1.EngineComponent, 1, "def", "", false)},
			targets: []v1beta1.ComponentTrafficTarget{target("abc", 100)},
		},
		{
			name: "the revision has pods and none serves while another revision does",
			pods: []*corev1.Pod{
				invPod("e0", v1beta1.EngineComponent, 0, "def", "", true),
				invPod("e1", v1beta1.EngineComponent, 1, "abc", "", false)},
			targets:     []v1beta1.ComponentTrafficTarget{target("abc", 100)},
			wantSubject: "engine svc-engine-abc (no pod serves)",
			wantDetail:  "1 pods carry revision hash abc and none serves (revision pods: e1; serving pods: e0)",
		},
		{
			name:        "the revision has no pod left and another revision serves",
			pods:        []*corev1.Pod{invPod("e0", v1beta1.EngineComponent, 0, "def", "", true)},
			targets:     []v1beta1.ComponentTrafficTarget{target("abc", 100)},
			wantSubject: "engine svc-engine-abc (a pod of another revision serves)",
			wantDetail:  "no pod carries revision hash abc, the serving pods are on other revisions (serving pods: e0)",
		},
		{
			// Two gang revisions with half the traffic each. The old
			// revision's leader is gone and its two workers are Ready; the
			// new revision's leader serves beside its worker. A gang serves
			// only through its leader, so the old revision backs nothing.
			name: "a revision whose leader is gone is unbacked however Ready its workers are, one whose leader serves is backed",
			pods: []*corev1.Pod{
				asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "abc", "", true), worker),
				asRunner(invPod("e0-worker-2", v1beta1.EngineComponent, 0, "abc", "", true), worker),
				asRunner(invPod("e1-leader", v1beta1.EngineComponent, 1, "def", "", true), leader),
				asRunner(invPod("e1-worker-1", v1beta1.EngineComponent, 1, "def", "", true), worker)},
			targets:     []v1beta1.ComponentTrafficTarget{target("abc", 50), target("def", 50)},
			wantSubject: "engine svc-engine-abc (no pod serves)",
			wantDetail:  "50% of traffic, 2 pods carry revision hash abc and none serves; 2 of them Ready, all of them workers, and a worker never takes traffic (revision pods: e0-worker-1,e0-worker-2; serving pods: e1-leader)",
		},
		{
			name: "a revision whose leader is not Ready is unbacked while its worker is",
			pods: []*corev1.Pod{
				asRunner(invPod("e0-leader", v1beta1.EngineComponent, 0, "abc", "", false), leader),
				asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "abc", "", true), worker),
				asRunner(invPod("e1-leader", v1beta1.EngineComponent, 1, "def", "", true), leader)},
			targets:     []v1beta1.ComponentTrafficTarget{target("abc", 50), target("def", 50)},
			wantSubject: "engine svc-engine-abc (no pod serves)",
			wantDetail:  "50% of traffic, 2 pods carry revision hash abc and none serves; 1 of them Ready, all of them workers, and a worker never takes traffic (revision pods: e0-leader,e0-worker-1; serving pods: e1-leader)",
		},
		{
			name: "a revision whose leader serves is backed while its worker is down",
			pods: []*corev1.Pod{
				asRunner(invPod("e0-leader", v1beta1.EngineComponent, 0, "abc", "", true), leader),
				asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "abc", "", false), worker)},
			targets: []v1beta1.ComponentTrafficTarget{target("abc", 100)},
		},
		{
			name: "a Component whose only Ready pods are workers is not the traffic check's",
			pods: []*corev1.Pod{
				asRunner(invPod("e0-worker-1", v1beta1.EngineComponent, 0, "abc", "", true), worker),
				asRunner(invPod("e1-worker-1", v1beta1.EngineComponent, 1, "def", "", true), worker)},
			targets: []v1beta1.ComponentTrafficTarget{target("abc", 100)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := invObservation(nil, tc.pods...)
			obs.isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Traffic: tc.targets},
			}
			got := evaluateTarget(obs, map[string]int32{}, invOpts())
			if tc.wantSubject == "" {
				expectNoFinding(t, got, InvariantTrafficBacked)
				return
			}
			expectOneFinding(t, got, InvariantTrafficBacked, tc.wantSubject, tc.wantDetail)
		})
	}
}

// withIncarnation stamps the incarnation label a recreate bumps, so a pod
// can be placed in or out of a row's current set.
func withIncarnation(pod *corev1.Pod, incarnation int64) *corev1.Pod {
	pod.Labels[query.LabelInstanceIncarnation] = strconv.FormatInt(incarnation, 10)
	return pod
}

// withRestarts gives the pod's main container a restart count.
func withRestarts(pod *corev1.Pod, restarts int32) *corev1.Pod {
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: constants.MainContainerName, RestartCount: restarts})
	return pod
}

// withLastTermination records that the pod's main container last exited at
// finishedAt, the trace a restart leaves on the pod.
// createdAfterReady is a pod created at createdAt whose runner has run once
// since, the shape of a pod rebuilt after the set it replaced was lost while
// the row still carries the ReadySince of that set.
func createdAfterReady(pod *corev1.Pod, createdAt time.Time) *corev1.Pod {
	pod.CreationTimestamp = metav1.NewTime(createdAt)
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name:  constants.MainContainerName,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(createdAt.Add(5 * time.Second))}},
	})
	return pod
}

func withLastTermination(pod *corev1.Pod, finishedAt time.Time) *corev1.Pod {
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name:                 constants.MainContainerName,
		RestartCount:         1,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(finishedAt)}},
	})
	return pod
}

func TestInvariantStatusTruth(t *testing.T) {
	engine := v1beta1.EngineComponent
	worker := string(v1beta1.RunnerNameWorker)
	failure := func(podName string) *v1beta1.InstanceTermination {
		return &v1beta1.InstanceTermination{PodName: podName, Reason: "ImagePullBackOff"}
	}
	cases := []struct {
		name string
		// setSize is how many pods one Instance owns; zero reads as one.
		setSize int32
		pods    []*corev1.Pod
		rows    []v1beta1.OMENativeInstanceStatus
		// wantSubject is the one expected finding's subject; empty wants none.
		wantSubject, wantDetail string
	}{
		{
			name: "rows match the pods",
			pods: []*corev1.Pod{
				invPod("e0", engine, 0, "h1", "", true),
				invPod("e1", engine, 1, "h1", "", false)},
			rows: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1},
				{Index: 1, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 1}},
		},
		{
			name:        "a Ready row whose pod crashed after it served",
			pods:        []*corev1.Pod{withRestarts(invPod("e0", engine, 0, "h1", "", false), 3)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ServingPodCount: 0}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Ready but 0 of 1 pods of its set serve (servingPodCount 0; restarts: e0=3; pods: e0)",
		},
		{
			name:    "a Ready gang row with one pod of its set down",
			setSize: 2,
			pods: []*corev1.Pod{
				invPod("e0-leader", engine, 0, "h1", "", true),
				invPod("e0-worker", engine, 0, "h1", "", false)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 1}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Ready but 1 of 2 pods of its set serve (servingPodCount 1; restarts: e0-leader=0,e0-worker=0; pods: e0-leader,e0-worker)",
		},
		{
			name:    "a Ready gang row whose workers serve while the leader is gone",
			setSize: 3,
			pods: []*corev1.Pod{
				asRunner(invPod("e0-worker-1", engine, 0, "h1", "", true), worker),
				asRunner(invPod("e0-worker-2", engine, 0, "h1", "", true), worker)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 2}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Ready but 2 of 3 pods of its set serve and its routable pod is not among them (servingPodCount 2; restarts: e0-worker-1=0,e0-worker-2=0; pods: e0-worker-1,e0-worker-2)",
		},
		{
			// With no runner sizes published the set is read as one pod,
			// and that one pod must still be the routable one.
			name: "a Ready gang row never serves through a worker alone, whatever size the set is read at",
			pods: []*corev1.Pod{
				asRunner(invPod("e0-worker-1", engine, 0, "h1", "", true), worker)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ServingPodCount: 1}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Ready but 1 of 1 pods of its set serve and its routable pod is not among them (servingPodCount 1; restarts: e0-worker-1=0; pods: e0-worker-1)",
		},
		{
			name: "a Failed gang row whose only Ready pod is a worker is not a serving set",
			pods: []*corev1.Pod{
				asRunner(invPod("e0-worker-1", engine, 0, "h1", "", true), worker)},
			rows: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 1}},
		},
		{
			name:    "a Ready gang row whose old set is still going away",
			setSize: 2,
			pods: []*corev1.Pod{
				withIncarnation(invPod("e0-leader", engine, 0, "h1", "", true), 2),
				withIncarnation(invPod("e0-worker", engine, 0, "h1", "", true), 2),
				withIncarnation(invPod("e0-worker-old", engine, 0, "h1", "", false), 1)},
			rows: []v1beta1.OMENativeInstanceStatus{{Index: 0, Incarnation: 2, Phase: v1beta1.OMENativeInstanceReady, PodCount: 3}},
		},
		{
			name:    "a Ready single-pod row during its surge",
			setSize: 1,
			pods: []*corev1.Pod{
				invPod("e0-0", engine, 0, "h1", "", false),
				invPod("e0-1", engine, 0, "h2", "", true)},
			rows: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2}},
		},
		{
			name:        "a Failed row whose only pod serves",
			pods:        []*corev1.Pod{invPod("e0", engine, 0, "h1", "", true)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 1}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Failed but every pod of its set serves (1 of 1, pods: e0; no failure record; no operation on the row)",
		},
		{
			name: "a Failed row whose replacement died beside the serving source while the attempt is torn down",
			pods: []*corev1.Pod{
				invPod("e0-0", engine, 0, "h1", "", true),
				invPod("e0-1", engine, 0, "h2", "", false)},
			rows: []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 2, LastFailure: failure("e0-1"),
				RunningRevision: "svc-engine-h1", TargetRevision: "svc-engine-h2",
				Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "Drain"},
			}},
		},
		{
			// A row with no operation left has settled. While its source
			// serves it publishes Ready and keeps the failed attempt on
			// record, so a Failed phase on such a row is a finding.
			name: "a Failed row that settled beside its serving source after the replacement died",
			pods: []*corev1.Pod{
				invPod("e0-0", engine, 0, "h1", "", true),
				invPod("e0-1", engine, 0, "h2", "", false)},
			rows: []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 2, LastFailure: failure("e0-1"),
				RunningRevision: "svc-engine-h1", TargetRevision: "svc-engine-h2",
			}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Failed but every pod of its set serves (1 of 1, pods: e0-0,e0-1; failure record names pod e0-1 (ImagePullBackOff); no operation on the row)",
		},
		{
			name: "a Ready row that keeps a failed replacement on record while its source serves",
			pods: []*corev1.Pod{
				invPod("e0-0", engine, 0, "h1", "", true),
				invPod("e0-1", engine, 0, "h2", "", false)},
			rows: []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, LastFailure: failure("e0-1"),
				RunningRevision: "svc-engine-h1", TargetRevision: "svc-engine-h2",
			}},
		},
		{
			name:        "a Failed row whose failure names the pod that serves",
			pods:        []*corev1.Pod{invPod("e0", engine, 0, "h1", "", true)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 1, LastFailure: failure("e0")}},
			wantSubject: "engine instance 0",
			wantDetail:  "failure record names pod e0 (ImagePullBackOff)",
		},
		{
			name:    "a Failed gang row that remembers a crash of the set now serving",
			setSize: 2,
			pods: []*corev1.Pod{
				withRestarts(invPod("e0-leader", engine, 0, "h1", "", true), 2),
				invPod("e0-worker", engine, 0, "h1", "", true)},
			rows: []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 2,
				ReadySince:  &metav1.Time{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
				LastFailure: &v1beta1.InstanceTermination{PodName: "e0-leader", Reason: "Error", Time: metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC))},
			}},
			wantSubject: "engine instance 0 (Failed after promotion while the set restarts)",
			wantDetail:  "failure record names pod e0-leader (Error) at 2026-01-01T00:00:30Z, after the row entered Ready at 2026-01-01T00:00:00Z (restarts: e0-leader=2,e0-worker=0; pods: e0-leader,e0-worker)",
		},
		{
			name: "a Failed row whose failure predates its Ready is the plain finding",
			pods: []*corev1.Pod{invPod("e0", engine, 0, "h1", "", true)},
			rows: []v1beta1.OMENativeInstanceStatus{{
				Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 1,
				ReadySince:  &metav1.Time{Time: time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)},
				LastFailure: &v1beta1.InstanceTermination{PodName: "e0", Reason: "Error", Time: metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 30, 0, time.UTC))},
			}},
			wantSubject: "engine instance 0",
			wantDetail:  "row is Failed but every pod of its set serves (1 of 1, pods: e0; failure record names pod e0 (Error); no operation on the row)",
		},
		{
			name:    "a Failed gang row with only part of its set serving",
			setSize: 2,
			pods: []*corev1.Pod{
				invPod("e0-leader", engine, 0, "h1", "", false),
				invPod("e0-worker", engine, 0, "h1", "", true)},
			rows: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, PodCount: 2}},
		},
		{
			name: "podCount off the listed pods",
			pods: []*corev1.Pod{
				invPod("e0", engine, 0, "h1", "", true),
				invPod("e0-surge", engine, 0, "h2", "", false)},
			rows:        []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1}},
			wantSubject: "engine instance 0 podCount",
			wantDetail:  "the API lists 2 pods",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := invObservation(nil, tc.pods...)
			obs.rows = map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{engine: tc.rows}
			obs.setSizes = map[v1beta1.ComponentType]int32{engine: tc.setSize}
			got := evaluateTarget(obs, map[string]int32{}, invOpts())
			if tc.wantSubject == "" {
				expectNoFinding(t, got, InvariantStatusTruth)
				return
			}
			expectOneFinding(t, got, InvariantStatusTruth, tc.wantSubject, tc.wantDetail)
		})
	}
}

func TestInstanceSetSize(t *testing.T) {
	ir := &v1beta1.InferenceReplica{}
	if got := instanceSetSize(ir); got != 1 {
		t.Fatalf("an InferenceReplica without runners is single-pod, got %d", got)
	}
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1},
		{Name: v1beta1.RunnerNameWorker, Size: 3},
	}
	if got := instanceSetSize(ir); got != 4 {
		t.Fatalf("a gang owns every runner's pods, got %d", got)
	}
}

func TestInvariantSustainDebounce(t *testing.T) {
	s := NewInvariantSampler(nil, InvariantTarget{Namespace: "ns", Name: "svc"}, InvariantSamplerOptions{Sustain: 5 * time.Second})
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := finding{invariant: InvariantPairableCapacity, target: "ns/svc", subject: "engine", detail: "1 pairable serving pods, floor 2"}
	at := func(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

	s.foldLocked(at(0), []finding{f})
	s.foldLocked(at(2), []finding{f})
	if got := s.Violations(); len(got) != 0 {
		t.Fatalf("a span shorter than the window must not count, got %+v", got)
	}
	s.foldLocked(at(5), []finding{f})
	got := s.Violations()
	if len(got) != 1 || !got[0].FirstSeen.Equal(at(0)) || !got[0].LastSeen.Equal(at(5)) || got[0].Count != 1 {
		t.Fatalf("a span reaching the window must count once with its first and last sample, got %+v", got)
	}
	s.foldLocked(at(6), []finding{f})
	if got := s.Violations(); got[0].Count != 2 || !got[0].LastSeen.Equal(at(6)) {
		t.Fatalf("every later sample extends the violation, got %+v", got)
	}

	// A clear sample closes the span; a later blip shorter than the window
	// adds nothing, and a second key that keeps clearing never counts.
	s.foldLocked(at(7), nil)
	blip := finding{invariant: InvariantTrafficBacked, target: "ns/svc", subject: "engine svc-engine-abc", detail: "unbacked"}
	s.foldLocked(at(8), []finding{f, blip})
	s.foldLocked(at(9), []finding{f})
	s.foldLocked(at(10), []finding{f, blip})
	s.foldLocked(at(12), []finding{f})
	got = s.Violations()
	if len(got) != 1 || got[0].Count != 2 || !got[0].LastSeen.Equal(at(6)) {
		t.Fatalf("re-opened and blipping spans below the window must not count, got %+v", got)
	}
	if stopped := s.Stop(); len(stopped) != 1 {
		t.Fatalf("Stop returns the recorded violations without a running loop, got %+v", stopped)
	}
	if text := formatInvariantViolations(got); !strings.Contains(text, "I1 ns/svc engine") || !strings.Contains(text, "2 samples") {
		t.Fatalf("report line must name the invariant, target, subject and count, got %q", text)
	}
}

func TestInvariantFirstAndLastDetail(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	key := finding{invariant: InvariantTrafficBacked, target: "ns/svc", subject: "engine svc-engine-abc (a pod of another revision serves)"}
	cases := []struct {
		name string
		// details is the finding's detail on each of six consecutive samples.
		details        [6]string
		wantFirst      string
		wantLast       string
		wantLineToHold []string
	}{
		{
			name:           "a window that changes shape keeps both ends",
			details:        [6]string{"serving pods: none", "serving pods: none", "serving pods: none", "serving pods: e1", "serving pods: e1", "serving pods: e1"},
			wantFirst:      "serving pods: none",
			wantLast:       "serving pods: e1",
			wantLineToHold: []string{"first sample: serving pods: none; last sample: serving pods: e1"},
		},
		{
			name:           "a window that does not change says so once",
			details:        [6]string{"serving pods: e1", "serving pods: e1", "serving pods: e1", "serving pods: e1", "serving pods: e1", "serving pods: e1"},
			wantFirst:      "serving pods: e1",
			wantLast:       "serving pods: e1",
			wantLineToHold: []string{"1 samples: serving pods: e1 (same at first and last sample)"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewInvariantSampler(nil, InvariantTarget{Namespace: "ns", Name: "svc"}, InvariantSamplerOptions{Sustain: 5 * time.Second})
			for sec, detail := range tc.details {
				f := key
				f.detail = detail
				s.foldLocked(t0.Add(time.Duration(sec)*time.Second), []finding{f})
			}
			// Samples 0 to 4 build the span; sample 5 reaches the window and
			// is recorded with the first sample's detail beside its own.
			got := s.Violations()
			if len(got) != 1 || got[0].FirstDetail != tc.wantFirst || got[0].Detail != tc.wantLast {
				t.Fatalf("want first %q and last %q, got %+v", tc.wantFirst, tc.wantLast, got)
			}
			text := formatInvariantViolations(got)
			for _, part := range tc.wantLineToHold {
				if !strings.Contains(text, part) {
					t.Fatalf("report line must hold %q, got %q", part, text)
				}
			}
		})
	}
}

func TestInvariantPodCountTolerance(t *testing.T) {
	obs := invObservation(nil,
		invPod("e0", v1beta1.EngineComponent, 0, "h1", "", true),
		invPod("e0-surge", v1beta1.EngineComponent, 0, "h2", "", false))
	obs.rows = map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.EngineComponent: {
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1},
	}}
	fs := findingsOf(t, evaluateTarget(obs, map[string]int32{}, invOpts()), InvariantStatusTruth)
	if len(fs) != 1 || fs[0].window != InvariantPodCountTolerance {
		t.Fatalf("the podCount finding must carry the tolerance as its window, got %+v", fs)
	}
	podCount := fs[0]

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		// pattern is one sample per second from t0: x failing, . clear.
		pattern string
		want    int
	}{
		{name: "a span inside the tolerance never counts", pattern: strings.Repeat("x", 15), want: 0},
		{name: "a span reaching the tolerance counts", pattern: strings.Repeat("x", 16), want: 1},
		{name: "a clear sample restarts the clock", pattern: "xxxxxxxxxx." + strings.Repeat("x", 15), want: 0},
		{name: "the restarted clock reaches the tolerance on its own", pattern: "xxxxxxxxxx." + strings.Repeat("x", 16), want: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewInvariantSampler(nil, InvariantTarget{Namespace: "ns", Name: "svc"}, InvariantSamplerOptions{Sustain: 5 * time.Second})
			for sec, state := range tc.pattern {
				var fs []finding
				if state == 'x' {
					fs = []finding{podCount}
				}
				s.foldLocked(t0.Add(time.Duration(sec)*time.Second), fs)
			}
			if got := s.Violations(); len(got) != tc.want {
				t.Fatalf("want %d violations, got %+v", tc.want, got)
			}
		})
	}
}

func TestDeriveComponentBudgets(t *testing.T) {
	ir := func(replicas int32, maxUnavailable *intstr.IntOrString) *v1beta1.InferenceReplica {
		out := &v1beta1.InferenceReplica{}
		out.Spec.Replicas = ptr.To(replicas)
		if maxUnavailable != nil {
			out.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: maxUnavailable},
			}}
		}
		return out
	}
	isvc := &v1beta1.InferenceService{}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(1))},
	}}}
	got := DeriveComponentBudgets(isvc, map[v1beta1.ComponentType]*v1beta1.InferenceReplica{
		// 50% of 4 is 2 for the Component; the group's 1 is stricter.
		v1beta1.EngineComponent: ir(4, ptr.To(intstr.FromString("50%"))),
		// No Component cap; the group's 1 applies.
		v1beta1.DecoderComponent: ir(2, nil),
		// Outside the group and uncapped: no floor.
		v1beta1.RouterComponent: ir(1, nil),
	})
	want := map[v1beta1.ComponentType]ComponentBudget{
		v1beta1.EngineComponent:  {Desired: 4, MaxUnavailable: 1},
		v1beta1.DecoderComponent: {Desired: 2, MaxUnavailable: 1},
		v1beta1.RouterComponent:  {Desired: 1, MaxUnavailable: escalation.BudgetNoLimit},
	}
	for c, w := range want {
		if got[c] != w {
			t.Fatalf("%s: want %+v, got %+v", c, w, got[c])
		}
	}
	// A percent rounds up on its own: 25% of 2 is 1, not 0.
	alone := DeriveComponentBudgets(&v1beta1.InferenceService{}, map[v1beta1.ComponentType]*v1beta1.InferenceReplica{
		v1beta1.EngineComponent: ir(2, ptr.To(intstr.FromString("25%"))),
	})
	if alone[v1beta1.EngineComponent] != (ComponentBudget{Desired: 2, MaxUnavailable: 1}) {
		t.Fatalf("25%% of 2 must round up to 1, got %+v", alone[v1beta1.EngineComponent])
	}
}

func TestServingInstances(t *testing.T) {
	engine := v1beta1.EngineComponent
	leader := string(v1beta1.RunnerNameLeader)
	worker := string(v1beta1.RunnerNameWorker)
	got := servingInstances([]*corev1.Pod{
		// Instance 0: a gang whose leader serves beside a worker that does not.
		asRunner(invPod("e0-leader", engine, 0, "h1", "", true), leader),
		asRunner(invPod("e0-worker", engine, 0, "h1", "", false), worker),
		// Instance 1: a gang whose workers serve while the leader is down.
		asRunner(invPod("e1-leader", engine, 1, "h1", "", false), leader),
		asRunner(invPod("e1-worker", engine, 1, "h1", "", true), worker),
		// Instance 2: a single-pod Instance mid-surge, both pods in rotation.
		invPod("e2-0", engine, 2, "h1", "", true),
		invPod("e2-1", engine, 2, "h2", "", true),
		// Instance 3: a single pod that is Ready but held out of rotation.
		invPod("e3", engine, 3, "h1", "", false),
	})
	if len(got) != 2 || len(got[0]) != 1 || got[0][0].Name != "e0-leader" || len(got[2]) != 2 {
		t.Fatalf("want Instances 0 (its leader) and 2 (both pods), got %v", instanceIndexes(got))
	}
	if instanceIndexes(got) != "0,2" {
		t.Fatalf("want the serving indexes listed in order, got %q", instanceIndexes(got))
	}
	if instanceIndexes(map[int32][]*corev1.Pod{}) != "none" {
		t.Fatalf("an empty map must read as none")
	}
}

func TestInvariantReadyRowTolerance(t *testing.T) {
	readyRowDown := func(opts InvariantSamplerOptions) finding {
		t.Helper()
		obs := invObservation(nil, withRestarts(invPod("e0", v1beta1.EngineComponent, 0, "h1", "", false), 1))
		obs.rows = map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.EngineComponent: {
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1},
		}}
		fs := findingsOf(t, evaluateTarget(obs, map[string]int32{}, opts), InvariantStatusTruth)
		if len(fs) != 1 || !strings.HasPrefix(fs[0].detail, "row is Ready but") {
			t.Fatalf("want one Ready-row finding, got %+v", fs)
		}
		return fs[0]
	}
	if f := readyRowDown(invOpts()); f.window != InvariantReadyRowTolerance {
		t.Fatalf("the Ready-row finding must carry the default tolerance as its window, got %v", f.window)
	}
	custom := withInvariantDefaults(InvariantSamplerOptions{ReadyRowTolerance: 20 * time.Second})
	if f := readyRowDown(custom); f.window != 20*time.Second {
		t.Fatalf("the Ready-row finding must carry the configured tolerance as its window, got %v", f.window)
	}

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		opts InvariantSamplerOptions
		// pattern is one sample per second from t0: x failing, . clear.
		pattern string
		want    int
	}{
		{name: "a lag inside the default tolerance never counts", opts: invOpts(), pattern: strings.Repeat("x", 10), want: 0},
		{name: "a row still wrong at the default tolerance counts", opts: invOpts(), pattern: strings.Repeat("x", 11), want: 1},
		{name: "a clear sample restarts the clock", opts: invOpts(), pattern: "xxxxxxxx." + strings.Repeat("x", 10), want: 0},
		{name: "a configured tolerance replaces the default", opts: custom, pattern: strings.Repeat("x", 20), want: 0},
		{name: "a row still wrong at the configured tolerance counts", opts: custom, pattern: strings.Repeat("x", 21), want: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := readyRowDown(tc.opts)
			s := NewInvariantSamplerFromSource(nil, nil, tc.opts)
			for sec, state := range tc.pattern {
				var fs []finding
				if state == 'x' {
					fs = []finding{f}
				}
				s.foldLocked(t0.Add(time.Duration(sec)*time.Second), fs)
			}
			if got := s.Violations(); len(got) != tc.want {
				t.Fatalf("want %d violations, got %+v", tc.want, got)
			}
		})
	}
}

func TestInvariantOptionDefaults(t *testing.T) {
	got := withInvariantDefaults(InvariantSamplerOptions{})
	want := InvariantSamplerOptions{
		Interval: InvariantSampleInterval, Sustain: InvariantSustainWindow,
		PodCountTolerance: InvariantPodCountTolerance, ReadyRowTolerance: InvariantReadyRowTolerance,
		HoldWindow: InvariantHoldWindow,
	}
	if got != want {
		t.Fatalf("zero options must take every default, got %+v", got)
	}
	set := InvariantSamplerOptions{Interval: 2 * time.Second, Sustain: 3 * time.Second, PodCountTolerance: 4 * time.Second, ReadyRowTolerance: 5 * time.Second, HoldWindow: 6 * time.Second, Enforce: true}
	if got := withInvariantDefaults(set); got != set {
		t.Fatalf("set options must be kept, got %+v", got)
	}
	s := NewInvariantSampler(nil, InvariantTarget{Namespace: "ns", Name: "svc"}, InvariantSamplerOptions{PodCountTolerance: 4 * time.Second})
	if s.opts.PodCountTolerance != 4*time.Second || s.opts.ReadyRowTolerance != InvariantReadyRowTolerance {
		t.Fatalf("the sampler must keep a set tolerance and default the other, got %+v", s.opts)
	}
}

func TestRoutableServingPod(t *testing.T) {
	engine := v1beta1.EngineComponent
	leader := string(v1beta1.RunnerNameLeader)
	worker := string(v1beta1.RunnerNameWorker)
	terminating := asRunner(invPod("e0-leader", engine, 0, "h1", "", true), leader)
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{name: "a single pod in rotation", pod: invPod("e0", engine, 0, "h1", "", true), want: true},
		{name: "a single pod held out of rotation", pod: invPod("e0", engine, 0, "h1", "", false), want: false},
		{name: "a gang leader in rotation", pod: asRunner(invPod("e0-leader", engine, 0, "h1", "", true), leader), want: true},
		{name: "a gang leader being deleted", pod: terminating, want: false},
		{name: "a gang worker in rotation", pod: asRunner(invPod("e0-worker", engine, 0, "h1", "", true), worker), want: false},
		{name: "no pod", pod: nil, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := routableServingPod(tc.pod); got != tc.want {
				t.Fatalf("want %v, got %v", tc.want, got)
			}
		})
	}
}

// holdReplica is an InferenceReplica of one Component as the hold reading
// sees it: its rollout hold, its retry records and its pause flag.
func holdReplica(hold *v1beta1.RolloutHold, blocks []v1beta1.RetryBlock, paused bool) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{}
	ir.Spec.Paused = paused
	ir.Status.RolloutHold = hold
	ir.Status.RetryBlocks = blocks
	return ir
}

// pairingDrainHold is the hold the pair floor writes on a Component whose
// replacement is up while the peer's new cohort does not serve yet.
func pairingDrainHold(comp, peer v1beta1.ComponentType, since time.Time) *v1beta1.RolloutHold {
	return &v1beta1.RolloutHold{
		Gate: v1beta1.RolloutHoldGatePairing, Target: "svc-" + string(comp) + "-h2", Since: metav1.NewTime(since),
		Reason: fmt.Sprintf("pairing protocol transition to %q: the replacement %s cannot pair because no serving %s runs cohort %q yet; holding the drain of the serving %s of cohort pair-v2 until one does",
			"pair-v3", comp, peer, "pair-v3", comp),
	}
}

// holdObservation is an observation with pods, rows and replicas for the
// hold reading; budgets are left empty so the other invariants stay quiet.
func holdObservation(replicas map[v1beta1.ComponentType]*v1beta1.InferenceReplica, rows map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus, pods ...*corev1.Pod) *targetObservation {
	obs := invObservation(nil, pods...)
	obs.replicas = replicas
	if rows != nil {
		obs.rows = rows
	}
	return obs
}

// sampleHolds reads the hold findings of one observation per second from t0,
// through the same memory, and returns them by second.
func sampleHolds(t0 time.Time, seconds int, opts InvariantSamplerOptions, at func(sec int) *targetObservation) map[int][]finding {
	motion := map[string]*componentMotion{}
	out := map[int][]finding{}
	for sec := 0; sec <= seconds; sec++ {
		out[sec] = holdFindings(at(sec), motion, t0.Add(time.Duration(sec)*time.Second), opts)
	}
	return out
}

func subjectsOf(fs []finding) []string {
	var out []string
	for _, f := range fs {
		if f.invariant == InvariantBoundedWaits {
			out = append(out, f.subject)
		}
	}
	sort.Strings(out)
	return out
}

func TestInvariantBoundedWaits(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	opts := withInvariantDefaults(InvariantSamplerOptions{HoldWindow: 30 * time.Second})
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	settled := func() []*corev1.Pod {
		return []*corev1.Pod{
			invPod("e0", engine, 0, "h1", "pair-v2", true), invPod("e0-new", engine, 0, "h2", "pair-v3", true),
			invPod("d0", decoder, 0, "h1", "pair-v2", true), invPod("d0-new", decoder, 0, "h2", "pair-v3", true),
		}
	}
	bothHold := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{
		engine:  holdReplica(pairingDrainHold(engine, decoder, t0.Add(-100*time.Second)), nil, false),
		decoder: holdReplica(pairingDrainHold(decoder, engine, t0.Add(-100*time.Second)), nil, false),
	}

	t.Run("two holds that wait on each other over settled pods are a deadlock, and a stall past the window names each hold", func(t *testing.T) {
		got := sampleHolds(t0, 31, opts, func(int) *targetObservation { return holdObservation(bothHold, nil, settled()...) })
		if fs := findingsOf(t, got[0], InvariantBoundedWaits); len(fs) != 0 {
			t.Fatalf("the first sample is movement of everything, want no finding, got %+v", fs)
		}
		deadlock := "decoder and engine hold each other"
		if s := subjectsOf(got[1]); len(s) != 1 || s[0] != deadlock {
			t.Fatalf("want the deadlock alone one second in, got %v", s)
		}
		d := findingsOf(t, got[1], InvariantBoundedWaits)[0]
		for _, part := range []string{"decoder holds Pairing waiting on engine and engine holds Pairing waiting on decoder", "every pod of both is settled and neither moved for 1s", "decoder: pairing protocol transition"} {
			if !strings.Contains(d.detail, part) {
				t.Fatalf("deadlock detail must say %q, got %q", part, d.detail)
			}
		}
		if s := subjectsOf(got[29]); len(s) != 1 {
			t.Fatalf("inside the hold window only the deadlock reads, got %v", s)
		}
		want := []string{deadlock, "decoder hold Pairing", "engine hold Pairing"}
		if s := subjectsOf(got[30]); strings.Join(s, ",") != strings.Join(want, ",") {
			t.Fatalf("at the hold window each hold reads on its own, want %v got %v", want, s)
		}
		for _, f := range findingsOf(t, got[30], InvariantBoundedWaits) {
			if f.subject == deadlock {
				continue
			}
			for _, part := range []string{"has held Pairing for 2m10s", "it names no deadline", "and its own pods", "nothing of that moved for 30s", "window 30s"} {
				if !strings.Contains(f.detail, part) {
					t.Fatalf("hold detail must say %q, got %q", part, f.detail)
				}
			}
		}
	})

	t.Run("a pod of either party still starting or leaving is not a deadlock", func(t *testing.T) {
		starting := settled()
		starting[3] = invPod("d0-new", decoder, 0, "h2", "pair-v3", false)
		got := sampleHolds(t0, 30, opts, func(int) *targetObservation { return holdObservation(bothHold, nil, starting...) })
		if s := subjectsOf(got[10]); len(s) != 0 {
			t.Fatalf("a replacement still starting is a way out, want nothing, got %v", s)
		}
		if s := subjectsOf(got[30]); strings.Join(s, ",") != "decoder hold Pairing,engine hold Pairing" {
			t.Fatalf("a starting pod that never changes is a stall at the window, got %v", s)
		}
	})

	t.Run("a hold whose deadline is ahead is not read until it passes", func(t *testing.T) {
		block := []v1beta1.RetryBlock{{TargetRevision: "svc-engine-h2", State: v1beta1.RetryBlockBackoff, NextRetryAt: ptr.To(metav1.NewTime(t0.Add(10 * time.Minute)))}}
		retry := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateRetryBlock, Target: "svc-engine-h2", Since: metav1.NewTime(t0.Add(-time.Minute)), Reason: "update to svc-engine-h2 in backoff after 1 failed attempt(s): crash"}
		replicas := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(retry, block, false)}
		got := sampleHolds(t0, 601, opts, func(int) *targetObservation {
			return holdObservation(replicas, nil, invPod("e0", engine, 0, "h1", "", true))
		})
		for _, sec := range []int{31, 300, 599} {
			if s := subjectsOf(got[sec]); len(s) != 0 {
				t.Fatalf("a retry hold ahead of its next attempt has a way out, want nothing at %ds, got %v", sec, s)
			}
		}
		fs := findingsOf(t, got[601], InvariantBoundedWaits)
		if len(fs) != 1 || fs[0].subject != "engine hold RetryBlock" || !strings.Contains(fs[0].detail, "its deadline passed 1s ago") || !strings.Contains(fs[0].detail, "its own in-flight Instances") {
			t.Fatalf("a retry hold past its next attempt with nothing moving reads, got %+v", fs)
		}

		soak := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateSequential, Since: metav1.NewTime(t0.Add(-10 * time.Second)), Reason: "Sequential.Soak: engine waiting out the 2m0s soak after decoder"}
		replicas = map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(soak, nil, false), decoder: holdReplica(nil, nil, false)}
		got = sampleHolds(t0, 111, opts, func(int) *targetObservation {
			return holdObservation(replicas, nil, invPod("e0", engine, 0, "h1", "", true))
		})
		if s := subjectsOf(got[109]); len(s) != 0 {
			t.Fatalf("a soak hold before its soak ran out has a way out, got %v", s)
		}
		if fs := findingsOf(t, got[111], InvariantBoundedWaits); len(fs) != 1 || !strings.Contains(fs[0].detail, "the soak it names") {
			t.Fatalf("a soak hold past its soak with nothing moving reads, got %+v", fs)
		}
	})

	t.Run("a hold whose party keeps moving is not read, and the holder's own stillness does not count against it", func(t *testing.T) {
		turn := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateSequential, Since: metav1.NewTime(t0.Add(-100 * time.Second)), Reason: "Sequential waiting on decoder"}
		replicas := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(turn, nil, false), decoder: holdReplica(nil, nil, false)}
		moving := func(sec int) *targetObservation {
			return holdObservation(replicas, nil, invPod("e0", engine, 0, "h1", "", true), invPod("d0", decoder, 0, "h1", "", (sec/10)%2 == 0))
		}
		got := sampleHolds(t0, 120, opts, moving)
		for sec := 0; sec <= 120; sec++ {
			if s := subjectsOf(got[sec]); len(s) != 0 {
				t.Fatalf("a decoder pod that changes every 10s inside a 30s window is movement, got %v at %ds", s, sec)
			}
		}
		still := func(int) *targetObservation {
			return holdObservation(replicas, nil, invPod("e0", engine, 0, "h1", "", true), invPod("d0", decoder, 0, "h1", "", true))
		}
		got = sampleHolds(t0, 30, opts, still)
		fs := findingsOf(t, got[30], InvariantBoundedWaits)
		if len(fs) != 1 || fs[0].subject != "engine hold Sequential" || !strings.Contains(fs[0].detail, "it waits on decoder, whose turn it is") {
			t.Fatalf("the same hold over a still decoder reads at the window, got %+v", fs)
		}
		if s := subjectsOf(got[29]); len(s) != 0 {
			t.Fatalf("not before the window, got %v", s)
		}
	})

	t.Run("a hold that lifts within the window is not read, and one that comes back starts its clock again", func(t *testing.T) {
		held := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(pairingDrainHold(engine, decoder, t0.Add(-100*time.Second)), nil, false), decoder: holdReplica(nil, nil, false)}
		free := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(nil, nil, false), decoder: holdReplica(nil, nil, false)}
		got := sampleHolds(t0, 120, opts, func(sec int) *targetObservation {
			replicas := free
			if sec <= 20 || sec >= 61 {
				replicas = held
			}
			return holdObservation(replicas, nil, settled()...)
		})
		for sec := 0; sec <= 90; sec++ {
			if s := subjectsOf(got[sec]); len(s) != 0 {
				t.Fatalf("a hold seen for 20s, gone for 40s and back for 30s has not stood for the window, got %v at %ds", s, sec)
			}
		}
		if s := subjectsOf(got[91]); strings.Join(s, ",") != "engine hold Pairing" {
			t.Fatalf("the hold that came back reads once it has stood for the window again, got %v", s)
		}
	})

	t.Run("holds the reading leaves alone", func(t *testing.T) {
		turn := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateSequential, Since: metav1.NewTime(t0.Add(-100 * time.Second)), Reason: "Sequential waiting on decoder"}
		heldGate := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateHeld, Since: metav1.NewTime(t0.Add(-100 * time.Second)), Reason: "update to svc-engine-h2 held after 3 failed attempt(s): crash"}
		waitingRow := map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{decoder: {{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, Operation: &v1beta1.InstanceOperation{ID: "u1", Type: "Update", Step: "Create", Waiting: "QuotaExceeded"}}}}
		paused := &v1beta1.InferenceService{}
		paused.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{engine: {RolloutPhase: v1beta1.RolloutPhasePaused}}
		cases := []struct {
			name     string
			replicas map[v1beta1.ComponentType]*v1beta1.InferenceReplica
			rows     map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus
			isvc     *v1beta1.InferenceService
		}{
			{name: "a Held hold waits for a new revision, not for an event", replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(heldGate, nil, false)}},
			{name: "a paused InferenceReplica owes nothing", replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(turn, nil, true), decoder: holdReplica(nil, nil, false)}},
			{name: "a paused party cannot be asked to move", replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(turn, nil, false), decoder: holdReplica(nil, nil, true)}},
			{name: "a rollout phase held at a gate is the operator's wait", replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(turn, nil, false), decoder: holdReplica(nil, nil, false)}, isvc: paused},
			{name: "a party row waiting on an external authority", replicas: map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(turn, nil, false), decoder: holdReplica(nil, nil, false)}, rows: waitingRow},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := sampleHolds(t0, 100, opts, func(int) *targetObservation {
					obs := holdObservation(tc.replicas, tc.rows, invPod("e0", engine, 0, "h1", "", true), invPod("d0", decoder, 0, "h1", "", true))
					if tc.isvc != nil {
						obs.isvc = tc.isvc
					}
					return obs
				})
				if s := subjectsOf(got[100]); len(s) != 0 {
					t.Fatalf("want nothing, got %v", s)
				}
			})
		}
	})

	t.Run("the window comes from the options", func(t *testing.T) {
		replicas := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{engine: holdReplica(pairingDrainHold(engine, decoder, t0), nil, false), decoder: holdReplica(nil, nil, false)}
		at := func(int) *targetObservation { return holdObservation(replicas, nil, settled()...) }
		wide := sampleHolds(t0, 60, withInvariantDefaults(InvariantSamplerOptions{HoldWindow: 60 * time.Second}), at)
		if s := subjectsOf(wide[59]); len(s) != 0 {
			t.Fatalf("a 60s window must not read at 59s, got %v", s)
		}
		if s := subjectsOf(wide[60]); strings.Join(s, ",") != "engine hold Pairing" {
			t.Fatalf("a 60s window reads at 60s, got %v", s)
		}
		if w := withInvariantDefaults(InvariantSamplerOptions{}).HoldWindow; w != LongTimeout {
			t.Fatalf("the default window is the longest wait a spec gives one step, got %v", w)
		}
	})
}

// The next member of a chain held while the finished one is not Ready waits
// on that member's readiness: the party is the finished member, and the hold
// names no deadline of its own.
func TestHoldPartyWaitsOnTheMemberNotReady(t *testing.T) {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	hold := &v1beta1.RolloutHold{
		Gate:   v1beta1.RolloutHoldGateSequential,
		Since:  metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Reason: "Sequential.Soak: engine held while decoder is not Ready; it starts once decoder is Ready and the 5m0s soak after decoder has elapsed",
	}
	words, party := holdParty(engine, hold, []v1beta1.ComponentType{engine, decoder})
	if words != "decoder, whose readiness it waits on" || len(party) != 1 || party[0] != decoder {
		t.Fatalf("the hold waits on the decoder's readiness; got %q %v", words, party)
	}
	if _, ok := holdDeadline(hold, nil); ok {
		t.Fatalf("a hold on a member's readiness names no deadline")
	}
}

func TestHoldFingerprints(t *testing.T) {
	engine := v1beta1.EngineComponent
	base := func() *corev1.Pod { return invPod("e0", engine, 0, "h1", "", true) }
	same := podSetFingerprint([]*corev1.Pod{base()})
	gated := base()
	gated.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}, {Type: podreadiness.ConditionType, Status: corev1.ConditionFalse}}
	if podSetFingerprint([]*corev1.Pod{withRestarts(base(), 3)}) != same || podSetFingerprint([]*corev1.Pod{gated}) != same {
		t.Fatalf("container restarts and the serving gate are not pod changes")
	}
	deleting := base()
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	notReady := invPod("e0", engine, 0, "h1", "", false)
	if podSetFingerprint([]*corev1.Pod{deleting}) == same || podSetFingerprint([]*corev1.Pod{notReady}) == same || podSetFingerprint([]*corev1.Pod{invPod("e0", engine, 0, "h2", "", true)}) == same {
		t.Fatalf("a deletion, a readiness change and a revision change are pod changes")
	}
	rows := func(step string) []v1beta1.OMENativeInstanceStatus {
		return []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, Operation: &v1beta1.InstanceOperation{ID: "u1", Type: "Update", Step: step}}}
	}
	if rowsFingerprint(rows("Create")) == rowsFingerprint(rows("WaitReady")) {
		t.Fatalf("an operation step is a row change")
	}
	counted := rows("Create")
	counted[0].PodCount = 2
	if rowsFingerprint(counted) != rowsFingerprint(rows("Create")) {
		t.Fatalf("the pod counters follow the pods and are not row changes")
	}
	since := metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGatePairing, Target: "t", Since: since, Reason: "one"}
	b := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGatePairing, Target: "t", Since: since, Reason: "two"}
	c := &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget, Target: "t", Since: since, Reason: "one"}
	if holdIdentity(a) != holdIdentity(b) || holdIdentity(a) == holdIdentity(c) || holdIdentity(nil) != "" {
		t.Fatalf("a hold is the same hold while its gate, target and since stand")
	}
}
