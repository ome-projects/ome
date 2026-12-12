package isvcreplay_test

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const lastDecoderWalk = "pairing-six-prefill-two-decode-surge-beside-rebuild-none-out-of-pairing-protocol-changed-and-taken-back-a-pass-later-in-one-group"

func TestVersionRatioTimesTheFirstCompletedDecoderStart(t *testing.T) {
	const walk = "pairing-six-prefill-two-decode-surge-beside-rebuild-none-out-of-pairing-protocol-changed-and-taken-back-a-pass-later-slow-decode-in-one-group"
	for _, delay := range []time.Duration{0, time.Minute} {
		w := newTwoSidesWatch(scenarioNamed(t, walk).scenario)
		pushed, missing, completed := false, false, false
		var findings []string
		observeWalk(t, walk, func(v replay.TickView) {
			protocol := v.Service.Spec.RolloutPairingProtocol()
			pushed = pushed || protocol == "pair-v2"
			if pushed && protocol == "pair-v1" {
				n := servingOriginal(w, v, v1beta1.DecoderComponent)
				missing = missing || n == 1
				completed = completed || (missing && n == 2)
			}
			if completed {
				v.Now = v.Now.Add(delay)
			}
			for _, f := range w.observe(v) {
				if f.reading == readingVersionRatio {
					findings = append(findings, f.detail)
				}
			}
		})
		late := strings.Contains(strings.Join(findings, "\n"), "for decode to return")
		if !completed || (delay == 0 && len(findings) != 0) || (delay > 0 && !late) {
			t.Fatalf("the decoder returned: %v, extra delay: %s, findings: %v", completed, delay, findings)
		}
	}
}

func TestVersionRatioRequiresEveryDecoderRunner(t *testing.T) {
	dec := v1beta1.DecoderComponent
	for _, missing := range []string{"", "leader", "worker"} {
		w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
		late := false
		observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
			if v.Tick >= 14 {
				v = returningDecoderGang(v, missing)
			} else {
				v = returningDecoderGang(v, "")
			}
			if v.Tick > 14 {
				v.Now = v.Now.Add(w.startWindow(dec) + clusterSample)
			}
			for _, f := range w.observe(v) {
				if f.reading == readingVersionRatio && strings.Contains(f.detail, "for decode to return") {
					late = true
				}
			}
		})
		if late != (missing != "") {
			t.Errorf("missing runner %q: the rollback reported a late decoder = %v", missing, late)
		}
	}
}

func returningDecoderGang(v replay.TickView, missing string) replay.TickView {
	dec := v1beta1.DecoderComponent
	v.Replicas = maps.Clone(v.Replicas)
	v.Replicas[dec] = v.Replicas[dec].DeepCopy()
	v.Replicas[dec].Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 1}}
	v.Pods = maps.Clone(v.Pods)
	var pods []*corev1.Pod
	for _, original := range v.Pods[dec] {
		leader, worker := original.DeepCopy(), original.DeepCopy()
		leader.Labels[query.LabelRunner] = string(v1beta1.RunnerNameLeader)
		worker.Labels[query.LabelRunner] = string(v1beta1.RunnerNameWorker)
		leader.Labels[query.LabelPodOrdinal] = "0"
		worker.Labels[query.LabelPodOrdinal] = "0"
		worker.Name += "-worker"
		worker.UID += "-worker"
		if index, _ := query.InstanceIdxFromLabels(original); index == 0 {
			switch missing {
			case "leader":
				leader.Labels[query.LabelRunner] = worker.Labels[query.LabelRunner]
			case "worker":
				worker.Labels[query.LabelRunner] = leader.Labels[query.LabelRunner]
			}
		}
		pods = append(pods, leader, worker)
	}
	v.Pods[dec] = pods
	return v
}

type rollbackDelay struct {
	name        string
	waitFor     v1beta1.ComponentType
	unavailable int32
	want        string
	gone        bool
}

func TestVersionRatioTimesEachPartOfTheRollback(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, tc := range []rollbackDelay{
		{name: "prefill stalls", waitFor: eng, want: "for prefill to return"},
		{name: "the restored decoder arrives late", waitFor: dec, want: "for decode to return"},
		{name: "the last decoder is already rebuilding when the targets return", waitFor: dec, gone: true, want: "for decode to return"},
		{name: "only five prefills need to return", unavailable: 1, want: "Only 5 prefill"},
	} {
		t.Run(tc.name, tc.check)
	}
}

func (tc rollbackDelay) check(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
	w.matrix.unavailable[eng] = tc.unavailable
	pushed, back, shared := false, false, false
	var details []string
	observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
		proto := v.Service.Spec.RolloutPairingProtocol()
		pushed = pushed || proto == "pair-v2"
		if tc.gone && pushed && proto == "pair-v1" {
			v.Pods = maps.Clone(v.Pods)
			for _, c := range pairingSides {
				v.Pods[c] = slices.DeleteFunc(slices.Clone(v.Pods[c]), func(pod *corev1.Pod) bool {
					return pod.Labels[query.LabelPairingProtocol] == "pair-v2"
				})
			}
		}
		bothDecoders := servingOriginal(w, v, dec) == 2
		if back && tc.waitFor == eng || shared && tc.waitFor == dec && bothDecoders {
			v.Now = v.Now.Add(2 * time.Minute)
		}
		if shared && tc.unavailable > 0 {
			v.Now = v.Now.Add(w.startWindow(dec) - clusterSample)
		}
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio {
				details = append(details, f.detail)
			}
		}
		back = pushed && proto == "pair-v1" && w.old[dec][targetOf(v, dec)]
		shared = shared || (back && servingOriginal(w, v, eng) == 6 && !bothDecoders)
	})
	action := "Check the " + sideWords[tc.waitFor] + " pods"
	if tc.unavailable > 0 {
		action = "Check how many prefill instances"
	}
	if !slices.ContainsFunc(details, func(detail string) bool {
		return strings.Contains(detail, tc.want) && strings.Contains(detail, action)
	}) {
		t.Fatalf("want %q, got %v", tc.want, details)
	}
}

func servingOriginal(w *twoSidesWatch, v replay.TickView, c v1beta1.ComponentType) int32 {
	p := twoSidesPicture{old: w.old, pods: map[v1beta1.ComponentType]map[int32]*instancePods{c: sidePods(v.Pods[c], map[string]bool{}, nil)}}
	return p.inRotation(c, versionOld)
}

func TestVersionRatioTimesTheDecoderAfterARetryHoldEnds(t *testing.T) {
	w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
	checked := false
	observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
		if checked {
			return
		}
		w.observe(v)
		if v.Tick != 12 {
			return
		}
		checked = true
		dec := v1beta1.DecoderComponent
		held := v
		held.Replicas = maps.Clone(v.Replicas)
		held.Replicas[dec] = v.Replicas[dec].DeepCopy()
		held.Replicas[dec].Status.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateRetryBlock}
		held.Now = v.Now.Add(clusterSample)
		w.observe(held)
		v.Now = held.Now.Add(2 * time.Minute)
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio {
				t.Fatalf("the decoder was held until this tick: %s", f.detail)
			}
		}
		v.Now = v.Now.Add(w.startWindow(dec) + clusterSample)
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio && strings.Contains(f.detail, "for decode to return") {
				return
			}
		}
		t.Error("the decoder exceeded its start window after OME released the retry")
	})
	if !checked {
		t.Fatal("the walk did not reach the last decoder")
	}
}

func TestVersionRatioStartsTheClockWhenTheProtocolIsTakenBack(t *testing.T) {
	w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
	checked := false
	observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
		if checked {
			return
		}
		w.observe(v)
		eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
		if !w.open || servingOriginal(w, v, dec) == 2 || !w.pushed(v, eng) || !w.pushed(v, dec) {
			return
		}
		checked = true
		window := max(w.startWindow(eng), w.startWindow(dec))
		v.Service = v.Service.DeepCopy()
		original := "pair-v1"
		v.Service.Spec.Rollout.PairingProtocol = &original
		v.Now = v.Now.Add(window - clusterSample)
		w.observe(v)
		v.Now = v.Now.Add(window - clusterSample)
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio {
				t.Fatalf("the replica still targets the push one sample before the rollback deadline: %s", f.detail)
			}
		}
		v.Now = v.Now.Add(clusterSample)
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio && strings.Contains(f.detail, "the old version") {
				return
			}
		}
		t.Error("the original ratio was still exceeded one full start window after the rollback")
	})
	if !checked {
		t.Fatal("the push did not leave one decoder serving")
	}
}

func TestVersionRatioTimesTheDecoderFromTheLastRequiredPrefill(t *testing.T) {
	w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
	dec := v1beta1.DecoderComponent
	var pushed string
	checked := false
	observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
		if v.Tick == 6 {
			pushed = v.Replicas[dec].Status.UpdateRevision
		}
		if v.Tick >= 7 && v.Tick < 12 {
			v.Replicas = maps.Clone(v.Replicas)
			v.Replicas[dec] = v.Replicas[dec].DeepCopy()
			v.Replicas[dec].Status.UpdateRevision = pushed
		}
		if v.Tick >= 9 {
			v.Now = v.Now.Add(10 * time.Second)
		}
		if v.Tick >= 12 {
			v.Now = v.Now.Add(10 * time.Second)
		}
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio {
				t.Errorf("tick %d: %s", v.Tick, f.detail)
			}
		}
		if v.Tick == 12 {
			checked = pushed != "" && w.old[dec][targetOf(v, dec)] &&
				servingOriginal(w, v, v1beta1.EngineComponent) == 6 && servingOriginal(w, v, dec) == 1
		}
	})
	if !checked {
		t.Fatal("the last prefill and the decoder's rollback target did not arrive on the same tick")
	}
}

func TestVersionRatioRequiresTheOriginalProtocolOnTheReturn(t *testing.T) {
	w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
	pushed, checked := false, false
	observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
		protocol := v.Service.Spec.RolloutPairingProtocol()
		pushed = pushed || protocol == "pair-v2"
		if !pushed || protocol != "pair-v1" {
			w.observe(v)
			return
		}
		third := "pair-v3"
		v.Service = v.Service.DeepCopy()
		v.Service.Spec.Rollout.PairingProtocol = &third
		w.observe(v)
		if !w.open || !w.old[v1beta1.DecoderComponent][targetOf(v, v1beta1.DecoderComponent)] {
			return
		}
		for _, reading := range w.readings {
			if r, ok := reading.(*versionRatio); ok {
				checked = true
				if r.rollback.windows != nil || r.rollback.protocol != "" {
					t.Fatal("the third protocol received time reserved for a return to the original protocol")
				}
			}
		}
	})
	if !checked {
		t.Fatal("the walk did not restore the replica targets while the push was open")
	}
}

func TestVersionRatioReportsALatePrefillWhenTheDecoderConfirmsTheRollback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		confirmAt  int
		delayAt    int
		extraDelay time.Duration
		wantTicks  []int
	}{
		{"prefill returns at its deadline", 10, 9, 35 * time.Second, nil},
		{"decoder confirms as the late prefill returns", 9, 8, 50 * time.Second, []int{9}},
		{"decoder confirms on the next tick", 10, 9, 50 * time.Second, []int{10}},
		{"decoder confirms after both sides serve", 15, 9, 50 * time.Second, []int{15}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := latePrefillTicks(t, tc.confirmAt, tc.delayAt, tc.extraDelay, nil)
			if !slices.Equal(got, tc.wantTicks) {
				t.Errorf("reported the late prefill on ticks %v, want %v", got, tc.wantTicks)
			}
		})
	}
}

func TestVersionRatioKeepsALatePrefillOnlyForTheSameRollback(t *testing.T) {
	for _, tc := range []struct {
		name, edit string
		held       bool
		want       []int
	}{
		{"same request during a retry", "", true, []int{12}},
		{"protocol changes without a retry", "protocol", false, nil},
		{"protocol changes during a retry", "protocol", true, nil},
		{"target revision changes during a retry", "revision", true, nil},
		{"decoder count changes during a retry", "count", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := latePrefillTicks(t, 12, 9, 50*time.Second, func(v *replay.TickView) {
				if v.Tick != 10 {
					return
				}
				dec := v.Replicas[v1beta1.DecoderComponent]
				if tc.held {
					dec.Status.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateRetryBlock}
				}
				switch tc.edit {
				case "protocol":
					pushed := "pair-v2"
					v.Service.Spec.Rollout.PairingProtocol = &pushed
				case "revision":
					dec.Status.UpdateRevision = "decoder-third"
				case "count":
					*dec.Spec.Replicas = 3
				}
			})
			if !slices.Equal(got, tc.want) {
				t.Errorf("reported the late prefill on ticks %v, want %v", got, tc.want)
			}
		})
	}
}

func latePrefillTicks(t *testing.T, confirmAt, delayAt int, extraDelay time.Duration, whileUnconfirmed func(*replay.TickView)) []int {
	t.Helper()
	w := newTwoSidesWatch(scenarioNamed(t, lastDecoderWalk).scenario)
	dec := v1beta1.DecoderComponent
	var pushed string
	var ticks []int
	observeWalk(t, lastDecoderWalk, func(v replay.TickView) {
		if v.Tick == 6 {
			pushed = v.Replicas[dec].Status.UpdateRevision
		}
		if v.Tick >= 7 && v.Tick < confirmAt {
			v.Replicas = maps.Clone(v.Replicas)
			v.Replicas[dec] = v.Replicas[dec].DeepCopy()
			v.Replicas[dec].Status.UpdateRevision = pushed
			if whileUnconfirmed != nil {
				v.Service = v.Service.DeepCopy()
				whileUnconfirmed(&v)
			}
		}
		if v.Tick >= delayAt {
			v.Now = v.Now.Add(extraDelay)
		}
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio && strings.Contains(f.detail, "for prefill to return") {
				ticks = append(ticks, v.Tick)
				if f.picture != "5:1 of 6:2" || !strings.Contains(f.detail, "waited 1m0s") || !strings.Contains(f.detail, "45s start window") {
					t.Errorf("tick %d, %s: %s", v.Tick, f.picture, f.detail)
				}
			}
		}
	})
	return ticks
}

func TestVersionRatioTimesTheDecoderWithTheDelayInTheWalk(t *testing.T) {
	const walk = "pairing-six-prefill-two-decode-surge-beside-rebuild-none-out-of-pairing-protocol-changed-and-taken-back-a-pass-later-slow-decode-in-one-group"
	scenario := *scenarioNamed(t, walk).scenario
	scenario.Timeline = slices.Clone(scenario.Timeline)
	setDecoderClock(&scenario, 16, "65s")
	w := newTwoSidesWatch(&scenario)
	var late bool
	_, err := replay.Run(t.Context(), &scenario, replay.Options{Observer: func(v replay.TickView) {
		for _, f := range w.observe(v) {
			if f.reading == readingVersionRatio && strings.Contains(f.detail, "for decode to return") {
				late = true
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !late {
		t.Fatal("the decoder took 100 seconds to start and the rollback accepted its return")
	}
}

func TestRollbackUsesTheDeclaredDecoderWindow(t *testing.T) {
	t.Setenv("OME_TEST_STARTUP_DELAY_S", "15")
	for _, tc := range []struct {
		name, schedule, firstStart, declared string
		wantLate                             bool
	}{
		{"a fast push and a late return", "1", "5s", "", true},
		{"a slow push and the same late return", "1", "90s", "", true},
		{"the fixture allows more time to schedule", "2", "5s", "", false},
		{"the decoder declares a longer start", "1", "5s", "40", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OME_TEST_TIMEOUT_MULT", tc.schedule)
			scenario := *scenarioNamed(t, lastDecoderWalk).scenario
			scenario.Timeline = slices.Clone(scenario.Timeline)
			if tc.declared != "" {
				scenario.Initial.Service.Components = maps.Clone(scenario.Initial.Service.Components)
				side := string(v1beta1.DecoderComponent)
				decoder := scenario.Initial.Service.Components[side]
				decoder.Env = append(slices.Clone(decoder.Env), corev1.EnvVar{Name: startDelayEnv, Value: tc.declared})
				scenario.Initial.Service.Components[side] = decoder
			}
			setDecoderClock(&scenario, 6, tc.firstStart)
			setDecoderClock(&scenario, 14, "55s")
			findings := decoderReturnFindings(t, &scenario)
			if (len(findings) > 0) != tc.wantLate {
				t.Errorf("the decoder returned after 60 seconds: want late %t, got %v", tc.wantLate, findings)
			}
		})
	}
}

func decoderReturnFindings(t *testing.T, s *replay.Scenario) []string {
	t.Helper()
	watch := newTwoSidesWatch(s)
	var freeAt, returnedAt time.Time
	var findings []string
	_, err := replay.Run(t.Context(), s, replay.Options{Observer: func(v replay.TickView) {
		for _, f := range watch.observe(v) {
			if f.reading == readingVersionRatio && strings.Contains(f.detail, "for decode to return") {
				findings = append(findings, f.detail)
			}
		}
		if v.Tick == 12 && servingOriginal(watch, v, v1beta1.DecoderComponent) == 1 {
			freeAt = v.Now
		}
		if v.Tick == 14 && servingOriginal(watch, v, v1beta1.DecoderComponent) == 2 {
			returnedAt = v.Now
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := returnedAt.Sub(freeAt); elapsed != time.Minute {
		t.Fatalf("the last decoder took %s to return, want one minute", elapsed)
	}
	return findings
}

func setDecoderClock(s *replay.Scenario, tick int, duration string) {
	for i, step := range s.Timeline {
		if step.Tick != tick {
			continue
		}
		events := slices.Clone(step.Events)
		for j, event := range events {
			if event.ID == replay.ClockAdvance {
				events[j].Args.Duration = duration
			}
		}
		s.Timeline[i].Events = events
	}
}
