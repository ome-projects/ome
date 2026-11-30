package canary

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestCapacityGateExpired_RunsFromTheLaterOfTheWaitsStartAndTheLastProgress(t *testing.T) {
	start := time.Unix(1000, 0)
	timeout := 90 * time.Second
	waiting := &v1beta1.CanaryStatus{CapacityWaitSince: &metav1.Time{Time: start}}
	progress := func(offset time.Duration) *v1beta1.CanaryStatus {
		cs := waiting.DeepCopy()
		cs.CapacityProgress = &v1beta1.CanaryCapacityProgress{LastReadyTime: metav1.NewTime(start.Add(offset))}
		return cs
	}
	for _, tc := range []struct {
		name    string
		cs      *v1beta1.CanaryStatus
		timeout time.Duration
		elapsed time.Duration
		expired bool
	}{
		{"before the first start", waiting, timeout, timeout - time.Second, false},
		{"blocked first start reaches the deadline", waiting, timeout, timeout, true},
		{"just before the renewed deadline", progress(time.Minute), timeout, 149 * time.Second, false},
		{"at the renewed deadline", progress(time.Minute), timeout, 150 * time.Second, true},
		{"after the renewed deadline", progress(time.Minute), timeout, 151 * time.Second, true},
		{"a fresh wait after a pause", progress(-time.Minute), timeout, timeout, true},
		{"no wait recorded", &v1beta1.CanaryStatus{}, timeout, time.Hour, false},
		{"no timeout configured", waiting, 0, time.Hour, false},
		{"nil status", nil, timeout, time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := capacityGateExpired(tc.cs, tc.timeout, start.Add(tc.elapsed)); got != tc.expired {
				t.Fatalf("expired at %s = %t, want %t", tc.elapsed, got, tc.expired)
			}
		})
	}
}

func TestCapacityProgressCountsEachServingInstanceOnce(t *testing.T) {
	base := time.Unix(1000, 0)
	at := func(s int) *metav1.Time { return &metav1.Time{Time: base.Add(time.Duration(s) * time.Second)} }
	row := func(index int32, revision string, serving, available int32, since *metav1.Time) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{
			Index: index, RunningRevision: revision, PodCount: 2, ServingPodCount: serving,
			AvailablePodCount: available, ReadySince: since,
		}
	}
	observed := observedCanaryRevisions{
		fromIR: true, targetHash: "target", runners: gateRunners(2), minReadySeconds: 1,
		rows: []v1beta1.OMENativeInstanceStatus{
			row(7, "svc-engine-stable", 2, 2, at(21)),
			row(6, "svc-engine-target", 1, 1, at(22)),
			row(5, "svc-engine-target", 2, 1, at(23)),
			row(4, "svc-engine-target", 2, 2, nil),
			row(2, "svc-engine-target", 2, 2, &metav1.Time{}),
			row(3, "svc-engine-target", 2, 2, at(20)),
		},
	}
	cs := &v1beta1.CanaryStatus{CapacityWaitSince: at(0)}
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	if p := cs.CapacityProgress; p == nil || !p.LastReadyTime.Equal(at(20)) || !slices.Equal(p.ServedInstances[v1beta1.EngineComponent], []v1beta1.CanaryInstanceRange{{First: 3, Last: 3}}) {
		t.Fatalf("only engine 3 served its target with both pods available: %+v", p)
	}
	wire, err := json.Marshal(cs)
	if err != nil {
		t.Fatal(err)
	}
	cs = &v1beta1.CanaryStatus{}
	if err := json.Unmarshal(wire, cs); err != nil {
		t.Fatal(err)
	}
	observed.rows = nil
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	observed.rows = []v1beta1.OMENativeInstanceStatus{row(3, "svc-engine-target", 2, 2, at(80))}
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	if start := cs.CapacityTimeoutStart(); !start.Equal(at(20)) {
		t.Fatalf("rebuilding engine 3 moved its first service from %s to %v", at(20), start)
	}
	observed.rows = []v1beta1.OMENativeInstanceStatus{row(2, "svc-engine-target", 2, 2, at(70))}
	observed.recordServingInstances(cs, v1beta1.EngineComponent)
	if p := cs.CapacityProgress; !p.LastReadyTime.Equal(at(70)) || !slices.Equal(p.ServedInstances[v1beta1.EngineComponent], []v1beta1.CanaryInstanceRange{{First: 2, Last: 3}}) {
		t.Fatalf("engine 2 first served while engine 3 was absent: %+v", p)
	}
	observed.rows = []v1beta1.OMENativeInstanceStatus{row(3, "svc-decoder-target", 2, 2, at(85))}
	observed.recordServingInstances(cs, v1beta1.DecoderComponent)
	if start := cs.CapacityTimeoutStart(); !start.Equal(at(85)) {
		t.Fatalf("decoder 3 first served at %s, got %v", at(85), start)
	}
}

func TestCapacityProgressJoinsRangesWhenTheMissingInstanceServes(t *testing.T) {
	var seen []v1beta1.CanaryInstanceRange
	for _, index := range []int32{0, 5, 4, 1, 2, 3} {
		var added bool
		if seen, added = includeServingIndex(seen, index); !added {
			t.Fatalf("index %d first served but was already in %v", index, seen)
		}
	}
	want := []v1beta1.CanaryInstanceRange{{First: 0, Last: 5}}
	if seen, added := includeServingIndex(seen, 3); added || !slices.Equal(seen, want) {
		t.Fatalf("rebuilding index 3 gave %v, want %v", seen, want)
	}
}

func TestCapacityProgressUsesEachComponentsCanaryRevision(t *testing.T) {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	run := &v1beta1.RolloutRun{TargetRevisions: []v1beta1.RolloutRunTarget{
		{Component: engine, StableRevision: "engine-old", Revision: "engine-new"},
		{Component: decoder, StableRevision: "decoder-old", Revision: "decoder-old"},
	}}
	isvc := &v1beta1.InferenceService{}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: run}
	cs := &v1beta1.CanaryStatus{StableRevisionHash: "engine-old", CanaryRevisionHash: "engine-new"}
	for _, tc := range []struct {
		name      string
		component v1beta1.ComponentType
		target    string
		want      bool
	}{
		{"new engine", engine, "engine-new", true},
		{"stale engine revision", engine, "engine-old", false},
		{"unaccepted engine revision", engine, "engine-next", false},
		{"unchanged decoder", decoder, "decoder-old", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := observedCanaryRevisions{targetHash: tc.target}
			if got := r.tracksCapacityTarget(isvc, cs, tc.component, engine); got != tc.want {
				t.Fatalf("counting %s at %s = %t, want %t", tc.component, tc.target, got, tc.want)
			}
		})
	}
	run.TargetRevisions[1].StableRevision = ""
	r := observedCanaryRevisions{currentHash: "decoder-old", targetHash: "decoder-old"}
	if r.tracksCapacityTarget(isvc, cs, decoder, engine) {
		t.Fatal("the replica still serves the same decoder version when the run omits its stable version")
	}
	run.TargetRevisions = nil
	r = observedCanaryRevisions{currentHash: "engine-new", targetHash: "engine-new"}
	if !r.tracksCapacityTarget(isvc, cs, engine, engine) {
		t.Fatal("the canary record identifies the new engine version when the run omits its targets")
	}
	r.currentHash, r.targetHash = "decoder-old", "decoder-old"
	if r.tracksCapacityTarget(isvc, cs, decoder, engine) {
		t.Fatal("the decoder still serves its stable version")
	}
	r.targetHash = "decoder-new"
	if !r.tracksCapacityTarget(isvc, cs, decoder, engine) {
		t.Fatal("the replica identifies the decoder's new version")
	}
}

func TestCanaryCapacityDeadline_RecreatingPodsBeforeAnyInstanceServesStillTimesOut(t *testing.T) {
	w := newDeadlineWorld(t, deadlineConfigFor(deadlineShapes[0], deadlineGangs[0], v1beta1.UpdateStrategyRecreatePod, "four-timed", deadlineCaseTimeout, deadlineTimings[0]), canaryScheme(t))
	st := w.initial()
	for i := range st.members {
		w.takeCapacity(st, i)
	}
	w.settle(st)
	opened := st.now
	for _, elapsed := range []time.Duration{30 * time.Second, 60 * time.Second, deadlineCaseTimeout - time.Second, deadlineCaseTimeout} {
		st.now = opened.Add(elapsed)
		created := 0
		for _, member := range st.members {
			for i := range member.rows {
				r := &member.rows[i]
				if r.inFlight() {
					r.createdAt = st.now
					created++
				}
			}
		}
		if created == 0 {
			t.Fatal("the blocked rollout needs at least one replacement pod")
		}
		w.settle(st)
		reason := w.stopReason(st)
		if elapsed < deadlineCaseTimeout && reason != "" {
			t.Fatalf("blocked first start stopped at %s with %s", elapsed, reason)
		}
		if elapsed == deadlineCaseTimeout && reason != v1beta1.CanaryFailureCapacityTimeout {
			t.Fatalf("repeated creation kept the first step open at %s: %s", elapsed, w.describe(st))
		}
	}
}
