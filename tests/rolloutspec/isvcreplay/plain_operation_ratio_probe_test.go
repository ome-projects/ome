package isvcreplay_test

import (
	"context"
	"math"
	"os"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

// plainRatioBandWalk is one plain-operation walk of a group that keeps the
// ratio: the members the group pairs and the tolerance it declares, in
// percent.
type plainRatioBandWalk struct {
	name      string
	members   []v1beta1.ComponentType
	tolerance int32
}

// prefillDecodePair is the pair every ratio group here keeps.
var prefillDecodePair = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}

// plainRatioBandWalks are the ratio-group walks whose goldens keep the
// serving band on every tick.
var plainRatioBandWalks = []plainRatioBandWalk{
	{"prefill-decode-keep-ratio-eight-eight-recreate-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-eight-eight-surge-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-eight-eight-surge-two-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-eight-two-recreate-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-eight-two-surge-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-one-one-surge", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-prefill-rebuilds-three-while-decode-surges-one", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-prefill-rebuilds-two-while-decode-surges-one", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-prefill-surges-half-while-decode-surges-one", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-surge-partition-holds-two-prefill", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-three-three-surge-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-tolerance-five-surge-one-at-a-time", prefillDecodePair, 5},
	{"prefill-decode-keep-ratio-tolerance-ten-surge-one-at-a-time", prefillDecodePair, 10},
	{"prefill-decode-keep-ratio-two-two-recreate-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-two-two-surge-one-at-a-time", prefillDecodePair, 25},
	{"prefill-decode-keep-ratio-two-two-tolerance-ten-surge-one-at-a-time", prefillDecodePair, 10},
	{"prefill-decode-router-keep-ratio-three-components-surge-one-at-a-time", []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}, 25},
}

// ratioEdgeAllowance is the one grace the band gives at its inclusive
// edge: float noise on a whole count against a whole percent.
const ratioEdgeAllowance = 1e-9

// TestPlainOperationWalksKeepTheServingBand replays each ratio-group walk
// with the observer on, holds the trace to its golden, and holds every
// tick to the band the ratio gate consults, read off what the pods serve:
// for every pair of the group's members, the larger serving count over the
// smaller stays within the pair's starting ratio times one plus or minus
// the tolerance, bounds included, and neither member serves nothing.
func TestPlainOperationWalksKeepTheServingBand(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range plainRatioBandWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			var original map[v1beta1.ComponentType]int32
			observe := func(view replay.TickView) {
				serving := servingCountsOf(view, walk.members)
				if original == nil {
					original = serving
					return
				}
				checkServingBand(t, view.Tick, walk, original, serving)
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
				t.Fatalf("the probe changed the trace of %s", walk.name)
			}
		})
	}
}

// servingCountsOf counts, per member, the pods Ready and serving.
func servingCountsOf(view replay.TickView, members []v1beta1.ComponentType) map[v1beta1.ComponentType]int32 {
	out := map[v1beta1.ComponentType]int32{}
	for _, c := range members {
		for _, pod := range view.Pods[c] {
			if podreadiness.ReadyAndServing(pod) {
				out[c]++
			}
		}
	}
	return out
}

// checkServingBand holds one tick's serving counts to the band: for every
// pair of members, ordered so the first had the larger starting count, the
// larger serving count over the smaller against the starting ratio times
// one plus or minus the tolerance.
func checkServingBand(t *testing.T, tick int, walk plainRatioBandWalk, original, serving map[v1beta1.ComponentType]int32) {
	t.Helper()
	band := float64(walk.tolerance) / 100
	for i, a := range walk.members {
		for _, b := range walk.members[i+1:] {
			pa, pb := serving[a], serving[b]
			if min(pa, pb) == 0 {
				t.Errorf("tick %d: %s and %s serve %d and %d; a member of the pair serves nothing", tick, a, b, serving[a], serving[b])
				continue
			}
			pair := readServingPair(pa, pb, original[a], original[b])
			if pair.ratio < pair.target*(1-band)-ratioEdgeAllowance || pair.ratio > pair.target*(1+band)+ratioEdgeAllowance {
				t.Errorf("tick %d: %s and %s serve %d and %d, a ratio of %.3f against a start of %.3f and a tolerance of %d percent",
					tick, a, b, serving[a], serving[b], pair.ratio, pair.target, walk.tolerance)
			}
		}
	}
}

type servingPairReading struct{ target, ratio, deviation float64 }

// The gate compares the larger count over the smaller for both pairs.
// The cluster records 999 percent deviation when one side serves nothing.
func readServingPair(a, b, desiredA, desiredB int32) servingPairReading {
	target := float64(max(desiredA, desiredB)) / float64(min(desiredA, desiredB))
	if min(a, b) == 0 {
		return servingPairReading{target: target, deviation: 9.99}
	}
	actual := float64(max(a, b)) / float64(min(a, b))
	return servingPairReading{target: target, ratio: actual, deviation: math.Abs(actual/target - 1)}
}
