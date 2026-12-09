package isvcreplay_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// The limit and the requirement to see a hold come from the case the walk stages.
type publishedHoldBound struct {
	walk        string
	limit       time.Duration
	requireHold bool
}

func publishedHoldBoundOf(tc loaded, defaultLimit time.Duration) (publishedHoldBound, bool) {
	if check := tc.scenario.PairingHold; check != nil {
		return publishedHoldBound{walk: tc.name, limit: check.Limit.Duration, requireHold: check.Required}, true
	}
	if walkStagesProtocolChange(tc.scenario) {
		return publishedHoldBound{walk: tc.name, limit: defaultLimit}, true
	}
	return publishedHoldBound{}, false
}

// walkStagesProtocolChange reports a walk whose timeline edits the pairing
// protocol, in the service-wide spelling or beside a revision edit.
func walkStagesProtocolChange(sc *replay.Scenario) bool {
	for _, tick := range sc.Timeline {
		for _, e := range tick.Events {
			if e.ID == replay.PairingProtocolEdit {
				return true
			}
			if e.ID == "spec.revision" && (e.Args.Protocol != "" || e.Args.ClearProtocol) {
				return true
			}
		}
	}
	return false
}

// A sample can update one replica while the other side keeps its previous gate.
type holdObservation struct {
	tick      int
	now       time.Time
	held      map[v1beta1.ComponentType]bool
	seen      bool
	converged bool
}

func observePublishedHolds(t *testing.T, name string) []holdObservation {
	t.Helper()
	tc := scenarioNamed(t, name)
	limits := genPairingLimitsFromFixture(t)
	watch := holdPublicationWatch{limits: limits, latest: make(map[v1beta1.ComponentType]replay.PairingPublication)}
	opts := replay.Options{ObservePairing: watch.publication, Observer: watch.sample}
	if trace, err := replay.Run(context.Background(), tc.scenario, opts); err != nil {
		t.Fatalf("run %s for the hold reader: %v\npartial trace:\n%s", name, err, trace)
	}
	return watch.result()
}

func serviceReportsPairingHold(view replay.TickView, c v1beta1.ComponentType) bool {
	lifecycle := view.Service.Status.Components[c].Lifecycle
	return lifecycle != nil && lifecycle.RolloutHold != nil && lifecycle.RolloutHold.Gate == v1beta1.RolloutHoldGatePairing
}

// A span runs from the first observation of a hold until the first observation of its release.
type holdSpan struct {
	component v1beta1.ComponentType
	firstTick int
	lastTick  int
	first     time.Time
	cleared   time.Time
	open      bool
}

func (s holdSpan) length(end time.Time) time.Duration {
	if s.open {
		return end.Sub(s.first)
	}
	return s.cleared.Sub(s.first)
}

// publishedHoldSpans folds tick observations into spans, one side at a
// time: a span opens on the first tick that reports the hold and closes
// on the first tick that does not.
func publishedHoldSpans(observations []holdObservation) []holdSpan {
	var spans []holdSpan
	open := map[v1beta1.ComponentType]int{}
	for _, ob := range observations {
		for _, c := range pairingSides {
			at, isOpen := open[c]
			held, sampled := ob.held[c]
			if !sampled {
				continue
			}
			if !held {
				if isOpen {
					spans[at].cleared, spans[at].open = ob.now, false
					delete(open, c)
				}
				continue
			}
			if isOpen {
				spans[at].lastTick = ob.tick
				continue
			}
			open[c] = len(spans)
			spans = append(spans, holdSpan{component: c, firstTick: ob.tick, lastTick: ob.tick, first: ob.now, open: true})
		}
	}
	return spans
}

// A hold must clear within the case's limit and leave status once the replacement pods have settled.
func publishedHoldFindings(spans []holdSpan, bound publishedHoldBound, last holdObservation) []string {
	var findings []string
	for _, s := range spans {
		if length := s.length(last.now); length > bound.limit {
			still := ""
			if s.open {
				still = " and was still reported on the final tick"
			}
			findings = append(findings, fmt.Sprintf("%s hold from tick %d lasted %ds, over the limit of %ds%s",
				s.component, s.firstTick, int(length.Round(time.Second).Seconds()), int(bound.limit.Round(time.Second).Seconds()), still))
		} else if s.open && last.converged {
			findings = append(findings, fmt.Sprintf("%s still reports a Pairing hold on the final tick", s.component))
		}
	}
	if !last.seen && bound.requireHold {
		findings = append(findings, "no Pairing hold was ever published, but the case requires one")
	}
	return findings
}

// Each case bounds the wait from its first protocol change through its final observation.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of the walks that have a bound, dealt out by position among them. The
// corpus is read in name order, so the n parts together replay every such
// walk once.
func TestPublishedHoldsClearWithinTheirLimit(t *testing.T) {
	defaultLimit := genPairingLimitsFromFixture(t).Hold.Duration
	shard, bounded := scenarioShard(t), 0
	for _, tc := range loadScenarios(t) {
		bound, ok := publishedHoldBoundOf(tc, defaultLimit)
		if !ok {
			continue
		}
		bounded++
		if !shard.Owns(bounded - 1) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			observations := observePublishedHolds(t, tc.name)
			if len(observations) == 0 {
				t.Fatalf("walk %s ran no ticks", tc.name)
			}
			spans := publishedHoldSpans(observations)
			end := observations[len(observations)-1]
			for _, finding := range publishedHoldFindings(spans, bound, end) {
				t.Errorf("%s: %s", tc.name, finding)
			}
		})
	}
}

func TestPublishedHoldBoundCountsBoundWalks(t *testing.T) {
	limit := genPairingLimitsFromFixture(t).Hold.Duration
	// A component template can carry the protocol in the same edit as its image.
	for _, event := range []replay.TimelineEvent{
		{ID: replay.PairingProtocolEdit, Args: replay.EventArgs{Protocol: "pair-v2"}},
		{ID: "spec.revision", Args: replay.EventArgs{Protocol: "pair-v2"}},
		{ID: "spec.revision", Args: replay.EventArgs{ClearProtocol: true}},
		{ID: "spec.revision"},
	} {
		tc := loaded{scenario: &replay.Scenario{Timeline: []replay.Tick{{Events: []replay.TimelineEvent{event}}}}}
		bound, ok := publishedHoldBoundOf(tc, limit)
		want := event.ID == replay.PairingProtocolEdit || event.Args.Protocol != "" || event.Args.ClearProtocol
		if ok != want || (ok && (bound.limit != limit || bound.requireHold)) {
			t.Errorf("%+v selected %+v, %t", event, bound, ok)
		}
	}
	for _, control := range []struct {
		name     string
		required bool
		limit    time.Duration
	}{
		{"published-hold-clears-and-returns", true, limit},
		{"published-hold-outlasts-240s-limit", true, 360 * time.Second},
		{"published-hold-none-without-a-consult", false, limit},
	} {
		tc := scenarioNamed(t, control.name)
		bound, ok := publishedHoldBoundOf(tc, limit)
		if tc.scenario.PairingHold == nil || !ok || bound.limit != control.limit || bound.requireHold != control.required {
			t.Errorf("%s needs its case's published hold settings", control.name)
		}
	}
}

// Each control changes the case's limit or its requirement to see a published hold.
func TestPublishedHoldBoundControls(t *testing.T) {
	observations := observePublishedHolds(t, "published-hold-outlasts-240s-limit")
	spans := publishedHoldSpans(observations)
	end := observations[len(observations)-1]
	if len(spans) != 1 {
		t.Fatalf("the 275 second walk shows %d spans, want 1", len(spans))
	}
	if got := spans[0].length(end.now); got != 275*time.Second || spans[0].component != v1beta1.DecoderComponent {
		t.Fatalf("the decoder should wait 275 seconds, got %s for %s", spans[0].component, got)
	}
	at240 := publishedHoldBound{walk: "published-hold-outlasts-240s-limit", limit: 240 * time.Second}
	if findings := publishedHoldFindings(spans, at240, end); len(findings) == 0 {
		t.Fatal("the 275 second hold passes at 240 seconds, want a finding")
	} else {
		t.Logf("at 240 seconds: %s", findings[0])
	}

	returned := publishedHoldSpans(observePublishedHolds(t, "published-hold-clears-and-returns"))
	if len(returned) != 2 {
		t.Fatalf("the cleared and returned hold shows %d spans, want 2", len(returned))
	}

	absent := observePublishedHolds(t, "published-hold-none-without-a-consult")
	none := publishedHoldSpans(absent)
	end = absent[len(absent)-1]
	if len(none) != 0 {
		t.Fatalf("the walk without a consult shows %d spans, want 0", len(none))
	}
	plain := publishedHoldBound{limit: 240 * time.Second}
	if findings := publishedHoldFindings(none, plain, end); len(findings) != 0 {
		t.Fatalf("the walk without a hold fails where none is required: %v", findings)
	}
	required := publishedHoldBound{limit: 240 * time.Second, requireHold: true}
	if findings := publishedHoldFindings(none, required, end); len(findings) == 0 {
		t.Fatal("the walk without a hold passes where one is required, want a finding")
	}
}

// TestPublishedHoldSpansUnit holds the span edges without a replay: a
// stretch at exactly the limit passes, a longer one fails, a hold that
// clears and returns counts twice, and another gate closes the span.
func TestPublishedHoldSpansUnit(t *testing.T) {
	start := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	at := func(second int, engine, decoder bool) holdObservation {
		return holdObservation{tick: second, now: start.Add(time.Duration(second) * time.Second),
			held: map[v1beta1.ComponentType]bool{v1beta1.EngineComponent: engine, v1beta1.DecoderComponent: decoder}}
	}
	end := holdObservation{now: start.Add(600 * time.Second), converged: true}
	bound := publishedHoldBound{limit: 240 * time.Second}

	exact := publishedHoldSpans([]holdObservation{at(0, true, false), at(240, false, false)})
	if findings := publishedHoldFindings(exact, bound, end); len(findings) != 0 {
		t.Errorf("a stretch of exactly the limit fails: %v", findings)
	}
	over := publishedHoldSpans([]holdObservation{at(0, true, false), at(241, false, false)})
	if findings := publishedHoldFindings(over, bound, end); len(findings) == 0 {
		t.Error("a stretch a second over the limit passes")
	}
	twice := publishedHoldSpans([]holdObservation{at(0, false, true), at(10, false, false), at(20, false, true), at(30, false, false)})
	if len(twice) != 2 {
		t.Fatalf("a cleared and returned hold shows %d spans, want 2", len(twice))
	}
	if findings := publishedHoldFindings(twice, bound, end); len(findings) != 0 {
		t.Errorf("two short stretches fail: %v", findings)
	}
	lingering := publishedHoldSpans([]holdObservation{at(0, false, false), at(590, true, false)})
	if findings := publishedHoldFindings(lingering, bound, end); len(findings) == 0 {
		t.Error("a hold still reported on the final tick passes")
	}
	if slices.ContainsFunc(lingering, func(s holdSpan) bool { return !s.open }) {
		t.Error("the final tick's hold reads closed")
	}
}
