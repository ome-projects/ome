package isvcreplay_test

import (
	"context"
	"os"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

// oneMemberRatioScenario is one maintainRatio group in which one member's
// template changes while the others keep theirs: the member that changes
// and the group's tolerance in percent.
type oneMemberRatioScenario struct {
	name      string
	changed   v1beta1.ComponentType
	tolerance float64
}

// oneMemberRatioScenarios are the one-member changes under maintainRatio,
// at 6 prefill beside 2 decode, at 4 beside 4 and at the reference surge
// shape of 12 beside 8, with the routers inside the group or absent.
var oneMemberRatioScenarios = []oneMemberRatioScenario{
	{"prefill-decode-ratio-engine-only-change-router-in-the-group", v1beta1.EngineComponent, 20},
	{"prefill-decode-ratio-decoder-only-change", v1beta1.DecoderComponent, 20},
	{"prefill-decode-surge-twelve-eight-decoder-only-change", v1beta1.DecoderComponent, 20},
	{"prefill-decode-ratio-router-in-the-group-changed-alone", v1beta1.RouterComponent, 20},
	{"prefill-decode-four-four-ratio-engine-only-change", v1beta1.EngineComponent, 20},
	{"prefill-decode-four-four-ratio-engine-only-change-router-in-the-group", v1beta1.EngineComponent, 20},
	{"prefill-decode-four-four-ratio-decoder-only-change", v1beta1.DecoderComponent, 20},
}

// TestOneMemberChangeKeepsTheServingRatio replays each scenario with the
// observer on, holds the trace to its golden, and holds every tick to what
// the operator of a maintainRatio group expects when one member changes
// alone: the prefill and decode sides serve their counts throughout, so
// the serving ratio never leaves the group's tolerance of the declared
// ratio, and no member that keeps its template ever runs a pod more or
// serves a pod fewer than its count.
func TestOneMemberChangeKeepsTheServingRatio(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, sc := range oneMemberRatioScenarios {
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			ticks := 0
			observe := func(view replay.TickView) {
				ticks++
				checkServingRatioTick(t, view, sc)
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", sc.name)
			}
			if ticks == 0 {
				t.Fatalf("%s: no tick was observed", sc.name)
			}
		})
	}
}

// checkServingRatioTick reads one tick: the live and serving pods of every
// member, the kept members held to their counts, and the two sides'
// serving counts held inside the tolerance band around the declared ratio,
// the way the engine's serving band reads a pair (the larger side over the
// smaller, within tolerance of the declared counts' own ratio).
func checkServingRatioTick(t *testing.T, view replay.TickView, sc oneMemberRatioScenario) {
	t.Helper()
	desired := map[v1beta1.ComponentType]int32{}
	serving := map[v1beta1.ComponentType]int32{}
	for c, ir := range view.Replicas {
		if ir == nil || ir.Spec.Replicas == nil {
			continue
		}
		desired[c] = *ir.Spec.Replicas
		var live int32
		for _, pod := range view.Pods[c] {
			if pod.DeletionTimestamp == nil {
				live++
			}
			if podreadiness.ReadyAndServing(pod) {
				serving[c]++
			}
		}
		if c == sc.changed {
			continue
		}
		if live != desired[c] || serving[c] != desired[c] {
			t.Errorf("tick %d: the %s keeps its template and must keep its %d pods serving; it runs %d and serves %d", view.Tick, c, desired[c], live, serving[c])
		}
	}
	prefill, decode := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if desired[prefill] == 0 || desired[decode] == 0 {
		return
	}
	large, small := prefill, decode
	if desired[large] < desired[small] {
		large, small = small, large
	}
	if serving[small] == 0 {
		t.Errorf("tick %d: no %s pod serves; the ratio is undefined", view.Tick, small)
		return
	}
	declared := float64(desired[large]) / float64(desired[small])
	ratio := float64(max(serving[prefill], serving[decode])) / float64(min(serving[prefill], serving[decode]))
	band := sc.tolerance / 100
	if ratio < declared*(1-band) || ratio > declared*(1+band) {
		t.Errorf("tick %d: %d prefill serve beside %d decode, a ratio of %.2f outside the tolerance of %.0f percent around %d:%d",
			view.Tick, serving[prefill], serving[decode], ratio, sc.tolerance, desired[prefill], desired[decode])
	}
}
