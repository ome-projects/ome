package isvcreplay_test

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// twelveEightSides is a 12:8 pair under a 20 percent budget, both sides
// pushed, as the readings see it: the counts, the steps of 3 and 2 and the
// pairable minimums of 9 and 6.
func twelveEightSides() map[v1beta1.ComponentType]sideReading {
	side := func(c v1beta1.ComponentType, desired, step, minimum int32) sideReading {
		return sideReading{
			component: c, desired: desired, pushed: true, step: step, pairableMinimum: minimum,
			serving:          map[string]int32{"old": desired, "new": 0},
			protocols:        map[string]map[string]bool{"old": {"": true}, "new": {}},
			servingProtocols: map[string]bool{"": true},
		}
	}
	return map[v1beta1.ComponentType]sideReading{
		v1beta1.EngineComponent:  side(v1beta1.EngineComponent, 12, 3, 9),
		v1beta1.DecoderComponent: side(v1beta1.DecoderComponent, 8, 2, 6),
	}
}

// classesOf lists the finding classes in order.
func classesOf(findings []replay.Finding) string {
	var out []string
	for _, f := range findings {
		out = append(out, f.Class)
	}
	return strings.Join(out, " ")
}

// TestRatioReadingsTripOnDrift drives each reading over a picture the engine
// must never produce and holds it to a finding, and over the picture it
// allows and holds it to none: N on a prefill side nine of twelve finished
// beside two of eight decode; P on a new version of nine prefill beside two
// decode started and on an old version of three decode beside no prefill
// once a batch has landed; T on new decode pods serving a protocol no
// prefill speaks once the decode side starts another batch, and on old
// prefill pods left with no partner on their protocol once their side
// lands another batch.
func TestRatioReadingsTripOnDrift(t *testing.T) {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	t.Run("N lead past the tolerance plus one step", func(t *testing.T) {
		w := newRatioWatch(&replay.Scenario{})
		sides := twelveEightSides()
		a, b := sides[eng], sides[dec]
		a.finished, a.started, b.finished, b.started = 9, 9, 2, 2
		sides[eng], sides[dec] = a, b
		if got := w.lockstepFindings(sides, 20); len(got) != 0 {
			t.Fatalf("a lead is read on its first tick: %s", classesOf(got))
		}
		got := w.lockstepFindings(sides, 20)
		if classesOf(got) != "N/lead-past-tolerance[engine,finished] N/lead-past-tolerance[engine,started]" {
			t.Fatalf("a lead of 50 points against 45 allowed must be read on both pictures, got %q", classesOf(got))
		}
		a.finished, a.started = 6, 6
		sides[eng] = a
		if got := w.lockstepFindings(sides, 20); len(got) != 0 {
			t.Fatalf("a lead of 25 points is within the bound: %s", classesOf(got))
		}
	})
	t.Run("P new version past its allowance", func(t *testing.T) {
		w := newRatioWatch(&replay.Scenario{})
		sides := twelveEightSides()
		a, b := sides[eng], sides[dec]
		a.started, b.started = 9, 2
		sides[eng], sides[dec] = a, b
		w.versionRatio(1, sides, ptr.To(int32(20)))
		if got := w.versionRatio(2, sides, ptr.To(int32(20))); classesOf(got) != "P/version-off-the-line[new,engine]" {
			t.Fatalf("nine prefill beside two decode is six past the 3:2 line against an allowance of three, got %q", classesOf(got))
		}
		a.started = 6
		sides[eng] = a
		w.newOverTicks = 0
		w.versionRatio(3, sides, ptr.To(int32(20)))
		if got := w.versionRatio(4, sides, ptr.To(int32(20))); len(got) != 0 {
			t.Fatalf("six prefill beside two decode is three past the line, within the allowance: %s", classesOf(got))
		}
	})
	t.Run("P old version past the line once a batch lands", func(t *testing.T) {
		w := newRatioWatch(&replay.Scenario{})
		sides := twelveEightSides()
		a, b := sides[eng], sides[dec]
		a.serving["old"], b.serving["old"] = 0, 3
		a.started, a.finished, b.started, b.finished = 12, 12, 8, 5
		sides[eng], sides[dec] = a, b
		if got := w.versionRatio(1, sides, ptr.To(int32(20))); len(got) != 0 {
			t.Fatalf("the old version may stand past the line while the batch in flight lands: %s", classesOf(got))
		}
		w.landings++
		if got := w.versionRatio(2, sides, ptr.To(int32(20))); classesOf(got) != "P/version-off-the-line[old,decoder]" {
			t.Fatalf("three old decode beside no old prefill, three past the line against two allowed, with a batch landed since: got %q", classesOf(got))
		}
	})
	t.Run("T new side without a partner starts another batch", func(t *testing.T) {
		w := newRatioWatch(&replay.Scenario{})
		sides := twelveEightSides()
		b := sides[dec]
		b.started, b.serving["new"] = 2, 2
		b.protocols["new"] = map[string]bool{"pair-v2": true}
		b.servingProtocols = map[string]bool{"pair-v1": true, "pair-v2": true}
		a := sides[eng]
		a.protocols["old"] = map[string]bool{"pair-v1": true}
		a.servingProtocols = map[string]bool{"pair-v1": true}
		sides[eng], sides[dec] = a, b
		if got := w.partners(1, sides); len(got) != 0 {
			t.Fatalf("a side may stand without a partner while its own batch is in flight: %s", classesOf(got))
		}
		b.started = 4
		sides[dec] = b
		if got := w.partners(2, sides); classesOf(got) != "T/side-without-partner[new,decoder]" {
			t.Fatalf("two new decode serving pair-v2 with no pair-v2 prefill, and the decode side started batch 2: got %q", classesOf(got))
		}
	})
	t.Run("T old side without a partner lands another batch", func(t *testing.T) {
		w := newRatioWatch(&replay.Scenario{})
		sides := twelveEightSides()
		a, b := sides[eng], sides[dec]
		a.serving["old"], a.started, a.finished = 3, 9, 9
		a.protocols["old"] = map[string]bool{"pair-v1": true}
		a.servingProtocols = map[string]bool{"pair-v1": true, "pair-v2": true}
		b.serving["old"], b.serving["new"], b.started, b.finished = 0, 8, 8, 8
		b.protocols["old"], b.protocols["new"] = map[string]bool{}, map[string]bool{"pair-v2": true}
		b.servingProtocols = map[string]bool{"pair-v2": true}
		sides[eng], sides[dec] = a, b
		if got := w.partners(1, sides); len(got) != 0 {
			t.Fatalf("the old prefill may stand without a pair-v1 decode while their last batch is in flight: %s", classesOf(got))
		}
		a.started, a.finished = 12, 12
		sides[eng] = a
		if got := w.partners(2, sides); classesOf(got) != "T/side-without-partner[old,engine]" {
			t.Fatalf("three old prefill on pair-v1 with no pair-v1 decode, and the prefill side landed batch 4: got %q", classesOf(got))
		}
	})
	t.Run("a protocol-free revision pairs with anything", func(t *testing.T) {
		w := newRatioWatch(&replay.Scenario{})
		sides := twelveEightSides()
		a, b := sides[eng], sides[dec]
		a.serving["old"], a.started, a.finished = 3, 12, 12
		b.serving["old"], b.serving["new"], b.started, b.finished = 0, 8, 8, 8
		b.protocols["old"], b.protocols["new"] = map[string]bool{}, map[string]bool{"pair-v2": true}
		b.servingProtocols = map[string]bool{"pair-v2": true}
		sides[eng], sides[dec] = a, b
		w.partners(1, sides)
		if got := w.partners(2, sides); len(got) != 0 {
			t.Fatalf("old prefill with no protocol pair with the pair-v2 decode: %s", classesOf(got))
		}
	})
}
