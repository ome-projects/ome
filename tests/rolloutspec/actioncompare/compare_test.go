package actioncompare

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/tests/rolloutspec/actionrecord"
)

func TestOneSidedChanges(t *testing.T) {
	fault := actionrecord.Action{Kind: "fault", Request: "evict", Object: "Pod", Component: "decoder",
		Target: "decoder-0", UID: "old-pod", Rule: "first live pod", Trigger: "a new pod exists",
		Values: map[string]any{"grace": 5}}
	restore := actionrecord.Action{Kind: "restore", Request: "release", Object: "Pod", Target: "decoder-0", Trigger: "replacement serves", Restores: "fault"}
	pair := []actionrecord.Action{fault, restore}
	if diff := Compare(pair, slices.Clone(pair)); len(diff) != 0 {
		t.Fatal(diff)
	}
	for _, tc := range []struct {
		label  string
		change func(*actionrecord.Action)
	}{
		{"object", func(a *actionrecord.Action) { a.Object = "Node" }},
		{"target", func(a *actionrecord.Action) { a.Target = "decoder-7" }},
		{"UID", func(a *actionrecord.Action) { a.UID = "replacement" }},
		{"selection rule", func(a *actionrecord.Action) { a.Rule = "last live pod" }},
		{"trigger", func(a *actionrecord.Action) { a.Trigger = "first tick" }},
		{"grace", func(a *actionrecord.Action) { a.Values = map[string]any{"grace": nil} }},
		{"component", func(a *actionrecord.Action) { a.Component = "engine" }},
	} {
		t.Run(tc.label, func(t *testing.T) {
			got := slices.Clone(pair)
			tc.change(&got[0])
			if diff := Compare(pair, got); len(diff) != 1 || !strings.Contains(diff[0], tc.label) {
				t.Fatal(diff)
			}
		})
	}
	for _, got := range [][]actionrecord.Action{{restore}, {fault}, {fault, restore, restore}, {fault, fault, restore}, {restore, fault}} {
		if diff := Compare(pair, got); len(diff) == 0 {
			t.Fatalf("accepted %v", got)
		}
	}
}

func TestLastInstanceNamesAreOneWait(t *testing.T) {
	recorded := actionrecord.Action{Kind: "edit", Request: "write spec", Object: "InferenceService",
		Target: "one", Trigger: "one instance is left across the pushed components"}
	replayed := recorded
	replayed.Trigger = "one instance is left"
	replayed.Tick = 79
	if diff := CompareAtMoment("last", []actionrecord.Action{recorded}, []actionrecord.Action{replayed}); len(diff) != 0 {
		t.Fatal(diff)
	}
	for _, during := range []string{"", "rotating", "batch:2"} {
		if diff := CompareAtMoment(during, []actionrecord.Action{recorded}, []actionrecord.Action{replayed}); len(diff) != 1 {
			t.Fatalf("the last wait earned agreement for during=%q", during)
		}
	}
	for _, trigger := range []string{
		"an old pod leaves", "a new pod exists", "one instance is left on engine",
		"one instance is left on prefill", "one pod is left",
	} {
		other := replayed
		other.Trigger = trigger
		if diff := CompareAtMoment("last", []actionrecord.Action{recorded}, []actionrecord.Action{other}); len(diff) != 1 {
			t.Fatalf("accepted %q for the last moment: %v", trigger, diff)
		}
	}
	reversed := recorded
	reversed.Trigger = replayed.Trigger
	if diff := CompareAtMoment("last", []actionrecord.Action{reversed}, []actionrecord.Action{recorded}); len(diff) != 1 {
		t.Fatalf("accepted the pair in reverse: %v", diff)
	}
}

func TestBatchNamesAreOneWait(t *testing.T) {
	recorded := actionrecord.Action{Kind: "edit", Request: "write spec", Object: "InferenceService",
		Target: "one", Trigger: "batch 2 has landed (prefill 4, decode 2)"}
	replayed := recorded
	replayed.Trigger = "the batch has served (prefill 4, decode 2)"
	replayed.Tick = 42
	for _, during := range []string{"batch:2", "batch:02"} {
		if diff := CompareAtMoment(during, []actionrecord.Action{recorded}, []actionrecord.Action{replayed}); len(diff) != 0 {
			t.Fatal(diff)
		}
	}
	for _, during := range []string{"", "last", "rotating", "batch:3"} {
		if diff := CompareAtMoment(during, []actionrecord.Action{recorded}, []actionrecord.Action{replayed}); len(diff) != 1 {
			t.Fatalf("batch 2 earned agreement for during=%q", during)
		}
	}
	for _, trigger := range []string{
		"the batch has served (prefill 2, decode 1)",
		"the batch has served (prefill 5, decode 2)",
		"the batch has served (prefill 4, decode 3)",
		"batch 1 has landed (prefill 2, decode 1)",
		"new pods serve (prefill 4, decode 2)",
		"a new pod exists",
		"the batch has served",
	} {
		other := replayed
		other.Trigger = trigger
		if diff := CompareAtMoment("batch:2", []actionrecord.Action{recorded}, []actionrecord.Action{other}); len(diff) != 1 {
			t.Fatalf("accepted %q for the batch moment: %v", trigger, diff)
		}
	}
	for _, trigger := range []string{
		"a new pod exists",
		"batch 0 has landed (prefill 4, decode 2)",
		"batch 3 has landed (prefill 4, decode 2)",
		"batch 2 has landed (prefill 2, decode 1)",
	} {
		other := recorded
		other.Trigger = trigger
		if diff := CompareAtMoment("batch:2", []actionrecord.Action{other}, []actionrecord.Action{replayed}); len(diff) != 1 {
			t.Fatalf("accepted the batch name for recorded wait %q: %v", trigger, diff)
		}
	}
	reversed := recorded
	reversed.Trigger = replayed.Trigger
	if diff := CompareAtMoment("batch:2", []actionrecord.Action{reversed}, []actionrecord.Action{recorded}); len(diff) != 1 {
		t.Fatalf("accepted the pair in reverse: %v", diff)
	}
}

func TestJSONUsesExactNumericValues(t *testing.T) {
	if !sameJSON(`{"seconds":[1e3,15.0]}`, `{"seconds":[1000,15]}`) || sameJSON("9007199254740992", "9007199254740993") || sameJSON(`"15"`, "15") || sameJSON("null", "(absent)") {
		t.Fatal("the JSON field comparison lost a numeric value or type")
	}
}

func TestWritesRemainDistinctWithinOneObservation(t *testing.T) {
	a := actionrecord.Action{Kind: "edit", Request: "patch", Object: "Pod", Target: "one", UID: "first", Trigger: "ready", Method: "merge", Values: map[string]any{"image": "old"}}
	b := a
	b.Values = map[string]any{"image": "new"}
	good := []actionrecord.Action{a, b}
	if diff := Compare(good, []actionrecord.Action{b, a}); len(diff) != 2 {
		t.Fatal(diff)
	}
	duplicate := []actionrecord.Action{a, a}
	if diff := Compare(good, duplicate); len(diff) != 1 {
		t.Fatal(diff)
	}
	for _, fields := range []map[string]any{nil, {"image": nil}, {"image": []string{}}} {
		other := b
		other.Values = fields
		if diff := Compare(good, []actionrecord.Action{a, other}); len(diff) != 1 {
			t.Fatal(diff)
		}
	}
	noop := a
	noop.Payload = map[string]any{"other": []string{}}
	if diff := Compare([]actionrecord.Action{a}, []actionrecord.Action{noop}); len(diff) != 1 {
		t.Fatal(diff)
	}
}

func TestSplitPushKeepsEachLaterResize(t *testing.T) {
	push := actionrecord.Action{Kind: "edit", Request: "write spec", Object: "InferenceService", Target: "one",
		Component: "decoder,engine", Trigger: "pods serve", Values: map[string]any{"version": 2}}
	resize := push
	resize.Trigger = "an old pod leaves"
	resize.Values = map[string]any{"replicas": 7}
	engine, decoder := push, push
	engine.Component, decoder.Component = "engine", "decoder"
	replayed := []actionrecord.Action{engine, decoder, resize}
	want := []actionrecord.Action{push, resize}
	before := Compare(want, replayed)
	replayed[2].Values = map[string]any{"replicas": 6}
	after := Compare(want, replayed)
	if slices.Equal(before, after) || !strings.Contains(strings.Join(after, " "), `"replicas":6`) {
		t.Fatalf("the third request asked for six replicas: %v", after)
	}
}

func TestRequestComparisonKeepsTheBodyIndependentOfPodCounts(t *testing.T) {
	action := actionrecord.Action{Kind: "edit", Request: "patch", Object: "InferenceService", Target: "one", Trigger: "ready"}
	action.Observed = map[string]any{"engine": map[string]any{"serving": 12}}
	replayed := action
	replayed.Observed = map[string]any{"engine": map[string]any{"serving": 11}}
	compare := func() []string { return Compare([]actionrecord.Action{action}, []actionrecord.Action{replayed}) }
	if diff := compare(); len(diff) != 0 {
		t.Fatal(diff)
	}
	replayed.Payload = map[string]any{"replicas": 11}
	if diff := compare(); len(diff) != 1 || !strings.Contains(diff[0], "patch body") {
		t.Fatalf("the replay sent a different body: %v", diff)
	}
}
