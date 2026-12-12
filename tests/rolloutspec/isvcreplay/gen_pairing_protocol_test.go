package isvcreplay_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

type genPairingLimits struct {
	Startup     metav1.Duration
	Hold        metav1.Duration
	Stable      metav1.Duration
	StatusGrace metav1.Duration
	RollBase    metav1.Duration
	RollPerPod  metav1.Duration
}

func genPairingLimitsFromFixture(t *testing.T) genPairingLimits {
	t.Helper()
	data, err := os.ReadFile("testdata/gen-pairing-times.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var limits genPairingLimits
	if err := yaml.UnmarshalStrict(data, &limits); err != nil {
		t.Fatal(err)
	}
	for _, span := range []time.Duration{limits.Startup.Duration, limits.Hold.Duration, limits.Stable.Duration,
		limits.StatusGrace.Duration, limits.RollBase.Duration, limits.RollPerPod.Duration} {
		if span <= 0 {
			t.Fatal("the pairing times must all be positive")
		}
	}
	return limits
}

// The gate must admit the named Instance before its replacement appears.
func TestGenPairingStartsAndPartners(t *testing.T) {
	for _, row := range pairingMatrixWalks {
		if !genPairingChangeWalk(row.scenario) {
			continue
		}
		t.Run(row.scenario, func(t *testing.T) {
			sc := scenarioNamed(t, row.scenario).scenario
			shape := row.shape()
			var previous pairingMatrixTick
			observeWalk(t, row.scenario, func(v replay.TickView) {
				for _, e := range sc.Timeline[v.Tick-1].Events {
					c := v1beta1.ComponentType(e.Args.Component)
					if e.ID == "member.surgePodCreated" && !containsIndex(previous.admitted[c], *e.Args.Index) {
						t.Errorf("tick %d starts %s %d without permission at tick %d", v.Tick, c, *e.Args.Index, previous.tick)
					}
				}
				previous, _ = readPairingMatrixTick(t, v, shape)
				if err := genPairingServingPair(v); err != nil {
					t.Error(err)
				}
			})
		})
	}
}

func genPairingChangeWalk(name string) bool {
	shape, _, changes := strings.Cut(name, "-change-")
	switch shape {
	case "gen-pairing-one-surge-surge-0", "gen-pairing-one-surge-surge-1",
		"gen-pairing-two-surge-surge-0", "gen-pairing-two-surge-surge-1":
		return changes
	}
	return false
}

func genPairingServingPair(v replay.TickView) error {
	for _, e := range v.Pods[v1beta1.EngineComponent] {
		for _, d := range v.Pods[v1beta1.DecoderComponent] {
			engine, decoder := e.Labels[query.LabelPairingProtocol], d.Labels[query.LabelPairingProtocol]
			if pairChangeInRotation(e) && pairChangeInRotation(d) && engine != "" && engine == decoder {
				return nil
			}
		}
	}
	return fmt.Errorf("tick %d has no serving prefill and decode pair", v.Tick)
}

// One pod per side with one unavailable gives a budget minimum of zero.
// When both sides surge, the old pair can still serve until a new pair serves.
var genPairingSinglePairs = []string{
	"gen-pairing-one-surge-surge-1-change-together",
	"gen-pairing-one-surge-surge-1-change-prefill",
	"gen-pairing-one-surge-surge-1-change-decode",
}

func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestGenPairingStartsAndPartners", By: "genPairingServingPair",
		Counts:  "checks for a serving prefill and decode pod with compatible protocols while both sides surge.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string { return genPairingSinglePairs },
		Refuses: func(t *testing.T) []string {
			var findings []string
			observeWalk(t, genPairingSinglePairs[0], func(v replay.TickView) {
				if err := genPairingServingPair(withoutPods(v, v1beta1.DecoderComponent)); err != nil {
					findings = append(findings, err.Error())
				}
			})
			return findings
		},
	})
}
