package replay_test

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// crashInsideTheWindowScenario is the crash-after-Ready push under a
// minReadySeconds window: four Instances with none allowed out of
// rotation, a surge whose replacement passes readiness and dies 20 seconds
// later, twice.
const crashInsideTheWindowScenario = "surge-minready-window-source-serves-while-the-replacement-crashes"

// rotationReading is what one tick shows an operator: the pods serving in
// a routed rotation, and whether the source pod of Instance 0 is one of
// them.
type rotationReading struct {
	tick          int
	serving       int
	sourceServing bool
}

// TestSurgeWindowKeepsTheSourceServingWhileTheReplacementCrashes replays the
// crash-after-Ready push and holds every tick to the serving minimum the
// operator asked for: four pods serving in a routed rotation, the source
// pod of Instance 0 among them, through both crashes and the retry. The
// window is the knob that holds it: the same timeline with the window
// removed retires the source on readiness alone, and the crash 20 seconds
// later leaves three pods serving until the restart policy rebuilds the
// Instance. The test reads that variant too and holds it to the shortfall,
// so the knob's part stays visible.
func TestSurgeWindowKeepsTheSourceServingWhileTheReplacementCrashes(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == crashInsideTheWindowScenario {
			c := candidate
			tc = &c
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", crashInsideTheWindowScenario)
	}
	for _, finding := range surgeWindowFindings(replayRotation(t, tc.scenario)) {
		t.Error(finding)
	}

	short := 0
	for _, r := range replayRotation(t, withoutTheWindow(tc.scenario)) {
		if r.serving < surgeWindowServingMinimum {
			short++
			t.Logf("without the window, tick %d: %d of %d pods serve; the source was retired on the replacement's readiness and the replacement then crashed", r.tick, r.serving, surgeWindowServingMinimum)
		}
	}
	if short == 0 {
		t.Fatalf("the timeline with no window must fall below the serving minimum after the promoted replacement crashes; it does not drive that picture")
	}
}

// surgeWindowServingMinimum is the serving minimum the operator asked for
// in the crash-after-Ready push: all four pods.
const surgeWindowServingMinimum = 4

// surgeWindowFindings reads every tick of the walk under the window
// against the serving minimum and the source pod's place in rotation. It
// returns the sentences the test fails with.
func surgeWindowFindings(readings []rotationReading) []string {
	var findings []string
	for _, r := range readings {
		if r.serving < surgeWindowServingMinimum {
			findings = append(findings, fmt.Sprintf("tick %d: %d pods serve in a routed rotation under the 40 s window; the serving minimum is %d", r.tick, r.serving, surgeWindowServingMinimum))
		}
		if !r.sourceServing {
			findings = append(findings, fmt.Sprintf("tick %d: the source pod of Instance 0 left rotation under the 40 s window; the replacement had not held Ready for the window", r.tick))
		}
	}
	return findings
}

// withoutTheWindow is the same timeline with minReadySeconds removed: the
// source is retired on the replacement's readiness alone, and the crash
// that follows leaves three pods serving.
func withoutTheWindow(scenario *replay.Scenario) *replay.Scenario {
	noWindow := *scenario
	noWindow.Initial.Spec.MinReadySeconds = 0
	return &noWindow
}

func init() {
	servingMinimumHeld("TestSurgeWindowKeepsTheSourceServingWhileTheReplacementCrashes", "surgeWindowFindings",
		"counts the pods Ready, serving and in a routed rotation on every tick, against the four the operator asked for.",
		func() []string { return []string{crashInsideTheWindowScenario} },
		func(t *testing.T) []string {
			for _, tc := range loadScenarios(t) {
				if tc.name == crashInsideTheWindowScenario {
					return surgeWindowFindings(replayRotation(t, withoutTheWindow(tc.scenario)))
				}
			}
			return nil
		})
}

// replayRotation runs a scenario with the observer on and reads, after
// every pass, the pods serving in a routed rotation.
func replayRotation(t *testing.T, scenario *replay.Scenario) []rotationReading {
	t.Helper()
	var out []rotationReading
	observe := func(view replay.TickView) {
		r := rotationReading{tick: view.Tick}
		for index, pods := range view.Pods {
			for _, pod := range pods {
				if !servesRouted(view, pod) {
					continue
				}
				r.serving++
				if ordinal, ok := query.PodOrdinalFromLabels(pod); ok && index == 0 && ordinal == 0 {
					r.sourceServing = true
				}
			}
		}
		out = append(out, r)
	}
	if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run %s with the observer on: %v\npartial trace:\n%s", scenario.Scenario, err, trace)
	}
	return out
}

// servesRouted reports a pod that carries traffic: Ready and serving by
// the engine's own reading, and published as an available endpoint of a
// routed Service.
func servesRouted(view replay.TickView, pod *corev1.Pod) bool {
	return podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != ""
}
