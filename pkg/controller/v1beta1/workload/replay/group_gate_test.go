package replay

import (
	"context"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The lowest indexes still run the old image. All pods serve before the pass.
func groupStartScenario(count, old int32, strategy, surge, unavailable string) *Scenario {
	const first = "registry.example.com/runtime:v1"
	const second = "registry.example.com/runtime:v2"
	sc := &Scenario{Initial: Initial{CurrentRevision: first, Spec: SpecState{
		Replicas: count, Image: second, Strategy: strategy, MaxSurge: surge, MaxUnavailable: unavailable, InstanceReadyTimeout: "30m",
	}}, Timeline: []Tick{{Tick: 1}, {Tick: 2}}}
	for i := range count {
		rev := "current"
		pod := PodSpec{Index: i, Ready: true, Serving: true, Routed: true}
		if i < old {
			rev, pod.PreviousImage = first, first
		}
		sc.Initial.Rows = append(sc.Initial.Rows, RowSpec{Index: i, Phase: "Ready", RunningRevision: rev, ReadySince: "0s"})
		sc.Initial.Pods = append(sc.Initial.Pods, pod)
	}
	return sc
}

func prefillSurgeScenario() *Scenario {
	sc := groupStartScenario(6, 6, "SurgeThenDrain", "3", "0")
	sc.Initial.Config.GroupMaxSurge = "25%"
	return sc
}

func prefillRebuildScenario() *Scenario {
	sc := groupStartScenario(12, 4, "RecreatePod", "0", "10%")
	sc.Initial.Config.GroupMaxUnavailable = "25%"
	sc.Initial.Spec.Paused = true
	sc.Timeline[1].Events = []TimelineEvent{{ID: "spec.unpause"}}
	requests := []StartConsult{{Strategy: "RecreatePod", Allow: true}}
	for i := int32(1); i < 4; i++ {
		requests = append(requests, StartConsult{
			SourceIndex: i, Strategy: "RecreatePod", Unavailable: 1, UpdateRows: []int32{0},
			Gate: "Ratio", Reason: "engine batch 6 waits for decoder batch 5 to serve (4 of 5 serving)",
		})
	}
	sc.Timeline[1].StartConsults = requests
	return sc
}

func TestGroupGateReadsEachStartedRow(t *testing.T) {
	for _, tc := range []struct {
		name string
		sc   *Scenario
		open []int
		hold string
	}{
		{"six prefill surge", prefillSurgeScenario(), []int{2, 2}, "gate=Budget reason=surge budget 2 exhausted (current 0, in-flight 2, would become 3)"},
		{"twelve prefill rebuild", prefillRebuildScenario(), []int{0, 1}, "gate=Ratio reason=engine batch 6 waits for decoder batch 5 to serve (4 of 5 serving)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace, err := Run(context.Background(), tc.sc, Options{Observer: func(v TickView) {
				var open int
				for _, row := range v.Rows {
					if row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate {
						open++
					}
				}
				if want := tc.open[v.Tick-1]; open != want {
					t.Errorf("pass %d opened %d prefill updates, want %d", v.Tick, open, want)
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(trace, tc.hold) {
				t.Errorf("no group refusal %q", tc.hold)
			}
			for _, line := range strings.Split(trace, "\n") {
				if strings.Contains(line, "gate consult strategy=") {
					t.Log(line)
				}
			}
		})
	}
}

func TestGroupBudgetPrecedesSequentialAdmission(t *testing.T) {
	sc := prefillRebuildScenario()
	sc.Initial.Config.GroupMaxUnavailable = "1"
	sc.Timeline[1].StartConsults[1].Gate = "Sequential"
	_, err := Run(context.Background(), sc, Options{})
	if err == nil || !strings.Contains(err.Error(), "before the sequential check") {
		t.Fatalf("the group budget must refuse the second request first, got %v", err)
	}
}

func TestGroupBudgetLimitsFailedSurges(t *testing.T) {
	sc := groupStartScenario(2, 2, "SurgeThenDrain", "2", "0")
	sc.Initial.Config.GroupMaxSurge = "1"
	for i := range sc.Initial.Rows {
		sc.Initial.Rows[i].Phase = "Failed"
		sc.Initial.Pods[i].Ready = false
		sc.Initial.Pods[i].Serving = false
		sc.Initial.Pods[i].Routed = false
	}
	_, err := Run(t.Context(), sc, Options{Observer: func(view TickView) {
		var opened int
		for _, row := range view.Rows {
			if row.Operation != nil && row.Operation.Step == types.UpdateStepSurge {
				opened++
			}
		}
		if opened != 1 {
			t.Errorf("pass %d opened %d replacements, want 1", view.Tick, opened)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGroupBudgetChecksTheRefusalCounts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
	}{
		{"wrong limit", "unavailable budget 2 exhausted (current 0, in-flight 1, would become 2)"},
		{"wrong source of the occupied slot", "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)"},
		{"wrong count from the replica", "unavailable budget 1 exhausted (current 1, in-flight 1, would become 2)"},
		{"wrong count started in this pass", "unavailable budget 1 exhausted (current 0, in-flight 0, would become 2)"},
		{"wrong projected count", "unavailable budget 1 exhausted (current 0, in-flight 1, would become 3)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := prefillRebuildScenario()
			sc.Initial.Config.GroupMaxUnavailable = "1"
			sc.Timeline[1].StartConsults[1].Gate = "Budget"
			sc.Timeline[1].StartConsults[1].Reason = tc.reason
			_, err := Run(t.Context(), sc, Options{})
			if err == nil || !strings.Contains(err.Error(), "the group budget reports") {
				t.Fatalf("expected the recorded refusal to disagree with the group's count, got %v", err)
			}
		})
	}
}

func TestGroupGateRejectsUnexpectedRequests(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		edit          func(*Tick)
	}{
		{"extra request", "unexpected start request", func(tick *Tick) { tick.StartConsults = tick.StartConsults[:1] }},
		{"missing request", "1 unasked start requests", func(tick *Tick) { tick.StartConsults = append(tick.StartConsults, tick.StartConsults[3]) }},
		{"unpublished row", "expected update rows [] before the request, got [0]", func(tick *Tick) { tick.StartConsults[1].UpdateRows = nil }},
		{"wrong unavailable count", "got RecreatePod with 0 surges and 1 unavailable", func(tick *Tick) { tick.StartConsults[1].Unavailable = 0 }},
		{"wrong surge count", "expected RecreatePod with 1 surges", func(tick *Tick) { tick.StartConsults[0].Surge = 1 }},
		{"budget with room", "the group budget allows", func(tick *Tick) { tick.StartConsults[1].Gate = "Budget" }},
		{"wrong cohort", "source row 5 does not run", func(tick *Tick) { tick.StartConsults[0].SourceIndex = 5 }},
		{"inconsistent answer", "declares a refusal", func(tick *Tick) { tick.StartConsults[1].Allow = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := prefillRebuildScenario()
			tc.edit(&sc.Timeline[1])
			_, err := Run(context.Background(), sc, Options{})
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("expected %q, got %v", tc.message, err)
			}
		})
	}
}

// startedUpdates lists the instances with an open update, optionally just those adding a pod.
func startedUpdates(rows []types.InstanceStatus, surgeOnly bool) []int32 {
	var started []int32
	for _, row := range rows {
		if row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
			continue
		}
		if surgeOnly && row.Operation.Step != types.UpdateStepSurge {
			continue
		}
		started = append(started, row.Index)
	}
	return started
}

func TestGroupBudgetCountsThePassOwnStartsOnce(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sc       func() *Scenario
		surge    bool
		wantTick int
		hold     string
	}{
		{"recreate counts each start once", func() *Scenario {
			// The first tick publishes the serving counters the
			// unavailability budget reads; the roll starts on tick 2.
			// The Component's own budget is roomier than the group's,
			// so the group's gate is the layer that refuses.
			sc := groupStartScenario(4, 4, "RecreatePod", "0", "4")
			sc.Initial.Config.GroupMaxUnavailable = "2"
			return sc
		}, false, 2, "unavailable budget 2 exhausted (current 0, in-flight 2, would become 3)"},
		{"surge counts each start once", func() *Scenario {
			sc := groupStartScenario(4, 4, "SurgeThenDrain", "4", "0")
			sc.Initial.Config.GroupMaxSurge = "2"
			sc.Timeline = sc.Timeline[:1]
			return sc
		}, true, 1, "surge budget 2 exhausted (current 0, in-flight 2, would become 3)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace, err := Run(context.Background(), tc.sc(), Options{Observer: func(view TickView) {
				if view.Tick != tc.wantTick {
					return
				}
				if started := startedUpdates(view.Rows, tc.surge); !slices.Equal(started, []int32{0, 1}) {
					t.Errorf("the group has two slots and admitted prefill updates %v, want [0 1]", started)
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(trace, tc.hold) {
				t.Errorf("the third request must see no row of its own and two starts in this pass, want %q", tc.hold)
			}
		})
	}
}

func TestGroupBudgetReadsTheRebuildItJustStarted(t *testing.T) {
	sc := prefillRebuildScenario()
	sc.Initial.Config.GroupMaxUnavailable = "2"
	// The Component's own budget is roomier than the group's, so the
	// group's gate is the layer that refuses the third start.
	sc.Initial.Spec.MaxUnavailable = "4"
	sc.Timeline[1].StartConsults = nil
	trace, err := Run(context.Background(), sc, Options{Observer: func(view TickView) {
		if view.Tick != 2 {
			return
		}
		var started []int32
		for _, row := range view.Rows {
			if row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate {
				started = append(started, row.Index)
			}
		}
		if !slices.Equal(started, []int32{0, 1}) {
			t.Errorf("the group has two slots and admitted prefill updates %v, want [0 1]", started)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trace, "unavailable budget 2 exhausted (current 0, in-flight 2, would become 3)") {
		t.Errorf("the third request must see no row of its own and two starts in this pass")
	}
}
