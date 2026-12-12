package replay_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// shortGang names one scenario in which a gang loses a member, and the
// index of the gang that loses it.
type shortGang struct {
	name  string
	index int32
}

// shortGangScenarios are the scenarios read on every tick for what a row
// publishes while its gang is short of a member. Each family appends its
// rows from a file of its own.
var shortGangScenarios []shortGang

// shortGangSample is one gang on one tick: how many of its pods are live,
// Ready and serving, and how many serving pods its row publishes.
type shortGangSample struct {
	tick      int
	index     int32
	whole     int32
	published int32
}

// shortGangReading follows the gangs of one run from tick to tick. A gang
// is short when fewer pods than its width are live, Ready and serving. The
// row of a gang that was short on the tick before and is short still must
// publish fewer serving pods than the width. The first short tick is left
// out: a row's counts are taken over the pods its pass started from, so
// they trail a change the pass itself made by one pass.
type shortGangReading struct {
	// shortFor counts, per index, the ticks in a row the gang has stood
	// short, the last tick read included.
	shortFor map[int32]int
	// held counts, per index, the ticks whose row was held to the rule.
	held   map[int32]int
	misses []string
}

// tick reads one tick's samples. A gang with no row on a tick has no
// sample, and its count of short ticks starts again.
func (r *shortGangReading) tick(width int32, samples []shortGangSample) {
	next := map[int32]int{}
	for _, s := range samples {
		if s.whole >= width {
			continue
		}
		next[s.index] = r.shortFor[s.index] + 1
		if next[s.index] < 2 {
			continue
		}
		if r.held == nil {
			r.held = map[int32]int{}
		}
		r.held[s.index]++
		if s.published >= width {
			r.misses = append(r.misses, fmt.Sprintf(
				"tick %d: gang %d has %d of %d pods Ready and serving for %d ticks in a row, and its row publishes %d serving pod(s)",
				s.tick, s.index, s.whole, width, next[s.index], s.published))
		}
	}
	r.shortFor = next
}

// shortGangSamplesOf reads one tick: for every row, the pods at its index
// that are live, Ready and serving, beside the serving pods the row
// publishes.
func shortGangSamplesOf(view replay.TickView) []shortGangSample {
	samples := make([]shortGangSample, 0, len(view.Rows))
	for _, row := range view.Rows {
		var whole int32
		for _, pod := range view.Pods[row.Index] {
			if pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod) {
				whole++
			}
		}
		samples = append(samples, shortGangSample{tick: view.Tick, index: row.Index, whole: whole, published: row.ServingPodCount})
	}
	return samples
}

// TestShortGangRowNeverCountsEveryPodServing replays each scenario and
// reads every row on every tick. No row counts every pod of its gang as
// serving once the gang has stood short of a member for a whole tick, and
// the gang the scenario names is read that way on at least one tick.
func TestShortGangRowNeverCountsEveryPodServing(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range shortGangScenarios {
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var reading shortGangReading
			var width int32
			observe := func(view replay.TickView) {
				width = view.Spec.PodsPerInstance
				reading.tick(width, shortGangSamplesOf(view))
			}
			if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
			}
			if width < 2 {
				t.Fatalf("the scenario runs %d pod(s) per Instance; the reading is about gangs", width)
			}
			for _, miss := range reading.misses {
				t.Error(miss)
			}
			if reading.held[tc.index] == 0 {
				t.Fatalf("no tick shows gang %d short of a member for two ticks in a row, so the walk holds no reading", tc.index)
			}
			t.Logf("gang %d is held to the rule on %d tick(s); gangs held by index: %v", tc.index, reading.held[tc.index], reading.held)
		})
	}
}

// TestAShortGangCountedWholeFailsTheReading holds the reading to three
// pictures of one gang of two, each a list of ticks naming the pods that
// serve and the serving pods the row publishes.
func TestAShortGangCountedWholeFailsTheReading(t *testing.T) {
	cases := []struct {
		name   string
		ticks  [][2]int32
		misses int
		held   int
	}{
		{"the row follows the loss one pass later", [][2]int32{{2, 2}, {1, 2}, {1, 1}, {1, 1}, {2, 2}}, 0, 2},
		{"the row keeps counting both pods", [][2]int32{{2, 2}, {1, 2}, {1, 2}, {1, 2}}, 2, 2},
		{"the gang is whole again within one tick", [][2]int32{{2, 2}, {1, 2}, {2, 2}, {1, 2}, {2, 2}}, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var reading shortGangReading
			for i, tick := range tc.ticks {
				reading.tick(2, []shortGangSample{{tick: i + 1, index: 0, whole: tick[0], published: tick[1]}})
			}
			if len(reading.misses) != tc.misses || reading.held[0] != tc.held {
				t.Errorf("%d miss(es) over %d tick(s) held, want %d over %d: %v", len(reading.misses), reading.held[0], tc.misses, tc.held, reading.misses)
			}
		})
	}
}

// When one worker disappears as a new version arrives, its gang needs rebuilding.
// The group can drain another gang only if a second slot is free.
func TestGroupBudgetAllowsRoomForTheMissingWorker(t *testing.T) {
	const name = "ready-gang-short-of-member-rebuilt-beside-an-open-recreate-with-no-gate-asked"
	for _, tc := range loadScenarios(t) {
		if tc.name != name {
			continue
		}
		t.Run("one slot", func(t *testing.T) {
			checkMissingWorkerBudget(t, tc.scenario, 2, []int32{2})
		})
		t.Run("two slots", func(t *testing.T) {
			first := *tc.scenario
			first.Initial.Config.GroupMaxUnavailable = "2"
			first.Timeline = first.Timeline[:2]
			checkMissingWorkerBudget(t, &first, 1, []int32{0, 2})
		})
		return
	}
	t.Fatalf("scenario %s is missing", name)
}

func checkMissingWorkerBudget(t *testing.T, sc *replay.Scenario, minimum int, wantStarts []int32) {
	t.Helper()
	sawLoss := false
	observe := func(v replay.TickView) {
		serving := 0
		for _, gang := range shortGangSamplesOf(v) {
			published := false
			for _, pod := range v.Pods[gang.index] {
				if v.Routed[pod.Name] != "" && podreadiness.ReadyAndServing(pod) {
					published = true
				}
			}
			if published && gang.whole == v.Spec.PodsPerInstance {
				serving++
			}
		}
		if serving < minimum {
			t.Errorf("tick %d has %d complete gangs serving, want at least %d", v.Tick, serving, minimum)
		}
		if v.Tick == 2 {
			sawLoss = true
			var started []int32
			for _, row := range v.Rows {
				if row.Operation != nil {
					started = append(started, row.Index)
				}
			}
			slices.Sort(started)
			if !slices.Equal(started, wantStarts) {
				t.Errorf("gangs rebuilding after losing the worker: got %v, want %v", started, wantStarts)
			}
		}
	}
	if _, err := replay.Run(t.Context(), sc, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	if !sawLoss {
		t.Fatal("the replay ended before the gang lost its worker")
	}
}
