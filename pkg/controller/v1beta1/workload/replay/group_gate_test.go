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

func TestGroupGateReportsEveryExtraRequest(test *testing.T) {
	scenario := prefillRebuildScenario()
	scenario.Timeline[1].StartConsults = scenario.Timeline[1].StartConsults[:1]
	trace, replayError := Run(test.Context(), scenario, Options{})
	if replayError == nil {
		test.Fatal("the replay accepted three extra requests")
	}
	const refusal = " gate= reason=unexpected start request for RecreatePod with 0 surges and 1 unavailable"
	var matching int
	for _, line := range strings.Split(trace, "\n") {
		if strings.Contains(line, "gate consult strategy=") && strings.HasSuffix(line, refusal) {
			matching++
		}
	}
	if matching != 3 {
		test.Fatalf("got %d refusals with the original gate and reason, want 3:\n%s", matching, trace)
	}
}

func TestGroupGateRejectsUnexpectedRequests(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		edit          func(*Tick)
	}{
		{"extra request", "replay: tick 2 start consult: unexpected start request for RecreatePod with 0 surges and 1 unavailable", func(tick *Tick) { tick.StartConsults = tick.StartConsults[:1] }},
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

// A startConsultCase is one recorded answer and the question asked of it.
type startConsultCase struct {
	want               StartConsult
	rows               []types.InstanceStatus
	target, from       string
	strategy           types.UpdateStrategyType
	surge, unavailable int32
	budget             startTimeHold
}

type startConsultRow struct {
	name    string
	edit    func(*startConsultCase)
	matches bool
	reason  string
}

func startConsultUpdate(target string) *types.InstanceOperation {
	return &types.InstanceOperation{Type: types.InstanceOperationUpdate, TargetRevision: target}
}

func allowStartConsult(example *startConsultCase) {
	example.want.Allow, example.want.Gate, example.want.Reason = true, "", ""
}

func refuseStartConsult(example *startConsultCase, name, reason string) {
	example.want.Gate, example.want.Reason = name, reason
}

// The base case has update rows 1 and 2 out of order in the row list, a
// restart to the target, an update to another revision and a row with no
// operation. Only rows 1 and 2 count, in rising order.
func startConsultBaseCase() startConsultCase {
	return startConsultCase{
		want: StartConsult{SourceIndex: 0, Strategy: "RecreatePod", Surge: 1, Unavailable: 2,
			UpdateRows: []int32{1, 2}, Gate: "Ratio", Reason: "ratio waits"},
		rows: []types.InstanceStatus{
			{Index: 2, RunningRevision: "rev-a", Operation: startConsultUpdate("rev-b")},
			{Index: 0, RunningRevision: "rev-a"},
			{Index: 1, RunningRevision: "rev-b", Operation: startConsultUpdate("rev-b")},
			{Index: 3, RunningRevision: "rev-a", Operation: &types.InstanceOperation{Type: types.InstanceOperationRestart, TargetRevision: "rev-b"}},
			{Index: 4, RunningRevision: "rev-a", Operation: startConsultUpdate("rev-c")},
			{Index: 5, RunningRevision: "rev-a"},
		},
		target: "rev-b", from: "rev-a", strategy: types.UpdateStrategyRecreatePod,
		surge: 1, unavailable: 2,
		budget: startTimeHold{gate: types.RolloutHoldGateBudget, reason: "budget refuses; details"},
	}
}

func startConsultRequestRows() []startConsultRow {
	return []startConsultRow{
		{"recorded surge count is below the request", func(example *startConsultCase) {
			example.want.Strategy, example.strategy = "SurgeThenDrain", types.UpdateStrategySurgeThenDrain
			example.want.Surge = 0
			example.want.Unavailable, example.unavailable = 0, 0
		}, false, "expected SurgeThenDrain with 0 surges and 0 unavailable, got SurgeThenDrain with 1 surges and 0 unavailable"},
		{"ratio refusal ignores a budget refusal", nil, true, "ratio waits"},
		{"wrong strategy", func(example *startConsultCase) { example.want.Strategy = "SurgeThenDrain" }, false, "expected SurgeThenDrain with 1 surges and 2 unavailable, got RecreatePod with 1 surges and 2 unavailable"},
		{"wrong surge count", func(example *startConsultCase) { example.want.Surge = 3 }, false, "expected RecreatePod with 3 surges and 2 unavailable, got RecreatePod with 1 surges and 2 unavailable"},
		{"wrong unavailable count", func(example *startConsultCase) { example.want.Unavailable = 4 }, false, "expected RecreatePod with 1 surges and 4 unavailable, got RecreatePod with 1 surges and 2 unavailable"},
		{"empty strategy on both sides", func(example *startConsultCase) { example.want.Strategy, example.strategy = "", "" }, true, "ratio waits"},
		{"negative counters on both sides", func(example *startConsultCase) {
			example.want.Surge, example.surge, example.want.Unavailable, example.unavailable = -1, -1, -2, -2
		}, true, "ratio waits"},
		{"strategy is checked before the source row", func(example *startConsultCase) {
			example.want.Strategy, example.want.SourceIndex = "SurgeThenDrain", 99
		}, false, "expected SurgeThenDrain with 1 surges and 2 unavailable, got RecreatePod with 1 surges and 2 unavailable"},
		{"source row is absent", func(example *startConsultCase) { example.want.SourceIndex = 99 }, false, `source row 99 does not run the requested revision "rev-a"`},
		{"source row runs another revision", func(example *startConsultCase) { example.want.SourceIndex = 1 }, false, `source row 1 does not run the requested revision "rev-a"`},
		{"source revision is empty", func(example *startConsultCase) { example.from = "" }, false, `source row 0 does not run the requested revision ""`},
		{"first row with the source index wins", func(example *startConsultCase) {
			example.rows = append(example.rows, types.InstanceStatus{Index: 0, RunningRevision: "rev-b"})
		}, true, "ratio waits"},
		{"source row is checked before update rows", func(example *startConsultCase) { example.want.SourceIndex, example.want.UpdateRows = 99, nil }, false, `source row 99 does not run the requested revision "rev-a"`},
		{"update rows are missing one row", func(example *startConsultCase) { example.want.UpdateRows = []int32{1} }, false, "expected update rows [1] before the request, got [1 2]"},
		{"recorded update rows must rise", func(example *startConsultCase) { example.want.UpdateRows = []int32{2, 1} }, false, "expected update rows [2 1] before the request, got [1 2]"},
		{"no recorded update rows", func(example *startConsultCase) { example.want.UpdateRows = nil }, false, "expected update rows [] before the request, got [1 2]"},
		{"empty update rows match no updates", func(example *startConsultCase) { example.rows, example.want.UpdateRows = example.rows[1:2], []int32{} }, true, "ratio waits"},
		{"each row with an update counts", func(example *startConsultCase) {
			example.rows = append(example.rows, types.InstanceStatus{Index: 1, Operation: startConsultUpdate("rev-b")})
			example.want.UpdateRows = []int32{1, 1, 2}
		}, true, "ratio waits"},
		{"other operation kinds do not count", func(example *startConsultCase) {
			for offset, kind := range []types.InstanceOperationType{types.InstanceOperationCreate, types.InstanceOperationMigrate, types.InstanceOperationDelete} {
				example.rows = append(example.rows, types.InstanceStatus{Index: int32(6 + offset), Operation: &types.InstanceOperation{Type: kind, TargetRevision: "rev-b"}})
			}
		}, true, "ratio waits"},
		{"an empty target revision still matches", func(example *startConsultCase) {
			example.target = ""
			example.rows = append(example.rows, types.InstanceStatus{Index: 6, Operation: startConsultUpdate("")})
			example.want.UpdateRows = []int32{6}
		}, true, "ratio waits"},
		{"update rows are checked before the answer", func(example *startConsultCase) { example.want.UpdateRows, example.want.Allow = nil, true }, false, "expected update rows [] before the request, got [1 2]"},
		{"admission with an empty budget reason", func(example *startConsultCase) { allowStartConsult(example); example.budget.reason = "" }, true, ""},
		{"admission with no budget gate", func(example *startConsultCase) { allowStartConsult(example); example.budget = startTimeHold{} }, true, ""},
		{"admission with another gate and no reason", func(example *startConsultCase) {
			allowStartConsult(example)
			example.budget = startTimeHold{gate: types.RolloutHoldGateRatio}
		}, true, ""},
		{"admission with a gate only", func(example *startConsultCase) { allowStartConsult(example); example.want.Gate = "Budget" }, false, `an admitted request also declares a refusal under "Budget" with reason ""`},
		{"admission with a reason only", func(example *startConsultCase) { allowStartConsult(example); example.want.Reason = "waits" }, false, `an admitted request also declares a refusal under "" with reason "waits"`},
		{"admission with a refusal beats the budget", func(example *startConsultCase) { example.want.Allow = true }, false, `an admitted request also declares a refusal under "Ratio" with reason "ratio waits"`},
		{"admission while the budget refuses", func(example *startConsultCase) { allowStartConsult(example) }, false, "the request expects admission while Budget refuses it: budget refuses; details"},
		{"admission while an unnamed gate refuses", func(example *startConsultCase) {
			allowStartConsult(example)
			example.budget = startTimeHold{reason: "no"}
		}, false, "the request expects admission while  refuses it: no"},
		{"admission while another gate refuses", func(example *startConsultCase) {
			allowStartConsult(example)
			example.budget = startTimeHold{gate: types.RolloutHoldGateRetryBlock, reason: "later"}
		}, false, "the request expects admission while RetryBlock refuses it: later"},
	}
}

func startConsultRefusalRows() []startConsultRow {
	rows := startConsultGateRefusalRows()
	rows = append(rows, startConsultBudgetRefusalRows()...)
	return append(rows, startConsultUnknownGateRows()...)
}

func startConsultGateRefusalRows() []startConsultRow {
	return []startConsultRow{
		{"pairing refusal ignores a budget refusal", func(example *startConsultCase) { refuseStartConsult(example, "Pairing", "pair waits") }, true, "pair waits"},
		{"held refusal ignores a budget refusal", func(example *startConsultCase) { refuseStartConsult(example, "Held", "held waits") }, true, "held waits"},
		{"ratio refusal needs a reason", func(example *startConsultCase) { refuseStartConsult(example, "Ratio", "") }, false, `a refused request needs a group gate and its reason, got "Ratio" and ""`},
		{"pairing refusal needs a reason", func(example *startConsultCase) { refuseStartConsult(example, "Pairing", "") }, false, `a refused request needs a group gate and its reason, got "Pairing" and ""`},
		{"held refusal needs a reason", func(example *startConsultCase) { refuseStartConsult(example, "Held", "") }, false, `a refused request needs a group gate and its reason, got "Held" and ""`},
		{"sequential refusal after the budget allows", func(example *startConsultCase) {
			refuseStartConsult(example, "Sequential", "one at a time")
			example.budget.reason = ""
		}, true, "one at a time"},
		{"budget refusal beats a sequential refusal", func(example *startConsultCase) { refuseStartConsult(example, "Sequential", "one at a time") }, false, "the group budget refuses the request before the sequential check: budget refuses; details"},
		{"sequential refusal ignores another gate", func(example *startConsultCase) {
			refuseStartConsult(example, "Sequential", "one at a time")
			example.budget.gate = types.RolloutHoldGateRatio
		}, true, "one at a time"},
		{"sequential refusal ignores an unnamed gate", func(example *startConsultCase) {
			refuseStartConsult(example, "Sequential", "one at a time")
			example.budget.gate = ""
		}, true, "one at a time"},
		{"sequential refusal needs a reason", func(example *startConsultCase) {
			refuseStartConsult(example, "Sequential", "")
			example.budget.reason = ""
		}, false, `a refused request needs a group gate and its reason, got "Sequential" and ""`},
		{"budget refusal beats a missing sequential reason", func(example *startConsultCase) { refuseStartConsult(example, "Sequential", "") }, false, "the group budget refuses the request before the sequential check: budget refuses; details"},
	}
}

func startConsultBudgetRefusalRows() []startConsultRow {
	return []startConsultRow{
		{"budget refusal with the same reason", func(example *startConsultCase) { refuseStartConsult(example, "Budget", "budget refuses; details") }, true, "budget refuses; details"},
		{"budget counts match before the semicolon", func(example *startConsultCase) { refuseStartConsult(example, "Budget", "budget refuses; other words") }, true, "budget refuses; other words"},
		{"budget counts match a reason with no details", func(example *startConsultCase) { refuseStartConsult(example, "Budget", "budget refuses") }, true, "budget refuses"},
		{"recorded details need no budget details", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "budget refuses; words")
			example.budget.reason = "budget refuses"
		}, true, "budget refuses; words"},
		{"budget counts stop at the first semicolon", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts; c; d")
			example.budget.reason = "counts; a; b"
		}, true, "counts; c; d"},
		{"budget counts differ before the semicolon", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts 3; b")
			example.budget.reason = "counts 2; a"
		}, false, `the group budget reports "counts 2", but the ordered answer says "counts 3"`},
		{"budget counts differ with no semicolon", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts 3")
			example.budget.reason = "counts 2"
		}, false, `the group budget reports "counts 2", but the ordered answer says "counts 3"`},
		{"a space before the semicolon counts", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts;b")
			example.budget.reason = "counts ;a"
		}, false, `the group budget reports "counts ", but the ordered answer says "counts"`},
		{"budget allows a recorded budget refusal", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts")
			example.budget.reason = ""
		}, false, "the group budget allows the request, but the ordered answer names Budget"},
		{"empty budget reason beats the semicolon cut", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", ";words")
			example.budget.reason = ""
		}, false, "the group budget allows the request, but the ordered answer names Budget"},
		{"only details after the semicolon match", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", ";words")
			example.budget.reason = ";other"
		}, true, ";words"},
		{"a lone semicolon is a reason", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", ";")
			example.budget.reason = ";"
		}, true, ";"},
		{"budget refusal needs a reason", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "")
			example.budget.gate = types.RolloutHoldGateRatio
		}, false, `a refused request needs a group gate and its reason, got "Budget" and ""`},
		{"empty counts still need a budget reason", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "")
			example.budget.reason = ";words"
		}, false, `a refused request needs a group gate and its reason, got "Budget" and ""`},
		{"missing budget reason differs from counts", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "")
			example.budget.reason = "counts"
		}, false, `the group budget reports "counts", but the ordered answer says ""`},
		{"budget refusal ignores another gate", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts")
			example.budget.gate = types.RolloutHoldGateRatio
		}, true, "counts"},
		{"budget refusal ignores an unnamed gate", func(example *startConsultCase) {
			refuseStartConsult(example, "Budget", "counts")
			example.budget = startTimeHold{}
		}, true, "counts"},
	}
}

func startConsultUnknownGateRows() []startConsultRow {
	return []startConsultRow{
		{"retry block is not a group gate", func(example *startConsultCase) { refuseStartConsult(example, "RetryBlock", "later") }, false, `a refused request needs a group gate and its reason, got "RetryBlock" and "later"`},
		{"retry block without a reason", func(example *startConsultCase) {
			refuseStartConsult(example, "RetryBlock", "")
			example.budget.reason = ""
		}, false, `a refused request needs a group gate and its reason, got "RetryBlock" and ""`},
		{"refusal with no gate", func(example *startConsultCase) { refuseStartConsult(example, "", "waits") }, false, `a refused request needs a group gate and its reason, got "" and "waits"`},
		{"refusal with no gate and no reason", func(example *startConsultCase) { refuseStartConsult(example, "", "") }, false, `a refused request needs a group gate and its reason, got "" and ""`},
		{"refusal with an unknown gate", func(example *startConsultCase) { refuseStartConsult(example, "Other", "waits") }, false, `a refused request needs a group gate and its reason, got "Other" and "waits"`},
		{"gate names match in full for budget", func(example *startConsultCase) {
			refuseStartConsult(example, "budget", "counts")
			example.budget.reason = ""
		}, false, `a refused request needs a group gate and its reason, got "budget" and "counts"`},
		{"gate names match in full for sequential", func(example *startConsultCase) { refuseStartConsult(example, "sequential", "waits") }, false, `a refused request needs a group gate and its reason, got "sequential" and "waits"`},
	}
}

func TestOrderedStartConsultsCheckEachQuestion(test *testing.T) {
	rows := append(startConsultRequestRows(), startConsultRefusalRows()...)
	for _, row := range rows {
		test.Run(row.name, func(test *testing.T) {
			example := startConsultBaseCase()
			if row.edit != nil {
				row.edit(&example)
			}
			list := orderedStartConsults{remaining: []StartConsult{example.want}}
			got := list.answer(example.rows, example.target, example.from, example.strategy, example.surge, example.unavailable, example.budget)
			wantGate, wantRemaining := types.RolloutHoldGate(""), 1
			if row.matches {
				wantGate, wantRemaining = types.RolloutHoldGate(example.want.Gate), 0
			}
			if got.gate != wantGate || got.reason != row.reason || len(list.remaining) != wantRemaining {
				test.Fatalf("answer is gate %q reason %q with %d left, want gate %q reason %q with %d left",
					got.gate, got.reason, len(list.remaining), wantGate, row.reason, wantRemaining)
			}
			finishError := list.finish(7)
			if row.matches && finishError != nil {
				test.Fatalf("finish after the only answer: %v", finishError)
			}
			if !row.matches && (finishError == nil || finishError.Error() != "replay: tick 7 start consult: "+row.reason) {
				test.Fatalf("finish error is %v, want the answer error at tick 7", finishError)
			}
		})
	}
}

// The list answers in order, keeps its first error, and fails the tick
// when a recorded request was never asked or an extra one arrives.
func TestOrderedStartConsultsKeepOrderAndFirstError(test *testing.T) {
	rows := []types.InstanceStatus{{Index: 0, RunningRevision: "rev-a"}}
	ask := func(list *orderedStartConsults, surge int32) startTimeHold {
		return list.answer(rows, "rev-b", "rev-a", types.UpdateStrategyRecreatePod, surge, 0, startTimeHold{})
	}
	list := orderedStartConsults{remaining: []StartConsult{
		{Strategy: "RecreatePod", Allow: true},
		{Strategy: "RecreatePod", Surge: 1, Gate: "Held", Reason: "held waits"},
	}}
	if got := ask(&list, 0); got != (startTimeHold{}) || len(list.remaining) != 1 {
		test.Fatalf("first answer is %+v with %d left, want admission with 1 left", got, len(list.remaining))
	}
	if got := ask(&list, 1); got.gate != types.RolloutHoldGateHeld || got.reason != "held waits" || len(list.remaining) != 0 {
		test.Fatalf("second answer is %+v with %d left, want the held refusal with none left", got, len(list.remaining))
	}
	if finishError := list.finish(3); finishError != nil {
		test.Fatalf("finish after both answers: %v", finishError)
	}
	extra := ask(&list, 2)
	wantExtra := "unexpected start request for RecreatePod with 2 surges and 0 unavailable"
	if extra.gate != "" || extra.reason != wantExtra {
		test.Fatalf("extra request answer is %+v, want reason %q", extra, wantExtra)
	}
	if again := ask(&list, 9); again.reason != wantExtra {
		test.Fatalf("a later request gives %q, want the first error %q", again.reason, wantExtra)
	}
	if finishError := list.finish(3); finishError == nil || finishError.Error() != "replay: tick 3 start consult: "+wantExtra {
		test.Fatalf("finish after an extra request is %v, want the first error", finishError)
	}

	failed := orderedStartConsults{remaining: []StartConsult{{Strategy: "RecreatePod", Surge: 1, Allow: true}}}
	first := ask(&failed, 0)
	if len(failed.remaining) != 1 || first.reason == "" {
		test.Fatalf("a failed check gives %+v with %d left, want an error with 1 left", first, len(failed.remaining))
	}
	if again := ask(&failed, 1); again.reason != first.reason || len(failed.remaining) != 1 {
		test.Fatalf("a matching request after a failure gives %+v with %d left, want the first error with 1 left", again, len(failed.remaining))
	}
	if finishError := failed.finish(4); finishError == nil || finishError.Error() != "replay: tick 4 start consult: "+first.reason {
		test.Fatalf("finish after a failure is %v, want the check error and not the unasked count", finishError)
	}

	unasked := orderedStartConsults{remaining: []StartConsult{{}, {}}}
	if finishError := unasked.finish(5); finishError == nil || finishError.Error() != "replay: tick 5 has 2 unasked start requests" {
		test.Fatalf("finish with two unasked requests is %v", finishError)
	}
	if finishError := (orderedStartConsults{}).finish(5); finishError != nil {
		test.Fatalf("finish with no requests: %v", finishError)
	}
}
