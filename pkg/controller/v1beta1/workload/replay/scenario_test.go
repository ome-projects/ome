package replay

import (
	"strconv"
	"strings"
	"testing"
)

// The scenario file is the replay suite's whole input, so a malformed one
// must fail at parse with the author's mistake named rather than at replay
// with a trace that silently omitted an event.

func TestParseRejectsAnUnknownField(t *testing.T) {
	_, err := Parse([]byte("scenario: x\nnosuchfield: 1\n"), Vocabulary{})
	if err == nil {
		t.Fatal("an unknown YAML key must fail the parse")
	}
}

func TestParseAcceptsTheMinimalScenario(t *testing.T) {
	s, err := Parse([]byte(minimalScenario), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if s.Scenario != "minimal" {
		t.Fatalf("scenario name: got %q want %q", s.Scenario, "minimal")
	}
	if len(s.Timeline) != 1 {
		t.Fatalf("timeline: got %d entries want 1", len(s.Timeline))
	}
}

func TestSplitEventKeySeparatesTheVariant(t *testing.T) {
	for _, tc := range []struct {
		key         string
		id, variant string
		wantErr     bool
	}{
		{key: "pod.ready", id: "pod.ready"},
		{key: "pod.deleted[source]", id: "pod.deleted", variant: "source"},
		{key: "pod.deleted[source", wantErr: true},
	} {
		id, variant, err := splitEventKey(tc.key)
		if tc.wantErr {
			if err == nil {
				t.Errorf("%q: want an error", tc.key)
			}
			continue
		}
		if err != nil || id != tc.id || variant != tc.variant {
			t.Errorf("%q: got (%q, %q, %v) want (%q, %q, nil)", tc.key, id, variant, err, tc.id, tc.variant)
		}
	}
}

func TestParseRejectsAnUnknownRestartPolicy(t *testing.T) {
	initial := func(policy string) string {
		return `scenario: policy-word
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
    restartPolicy: ` + policy + `
timeline:
  - tick: 1
`
	}
	edit := func(policy string) string {
		return minimalScenario + "    events:\n      - spec.policyTuning[restartPolicy]: {value: " + policy + "}\n"
	}
	for _, word := range []string{"RecreateInstance", "none"} {
		checkRestartPolicyError(t, initial(word), "policy-word: initial.spec.restartPolicy", word)
		checkRestartPolicyError(t, edit(word), "minimal tick 1: spec.policyTuning[restartPolicy]", word)
	}
	for _, word := range []string{"None", "RecreateInstanceOnPodRestart"} {
		if _, err := Parse([]byte(initial(word)), Vocabulary{}); err != nil {
			t.Errorf("initial restartPolicy %q must parse: %v", word, err)
		}
		if _, err := Parse([]byte(edit(word)), Vocabulary{}); err != nil {
			t.Errorf("policy edit to %q must parse: %v", word, err)
		}
	}
}

func checkRestartPolicyError(t *testing.T, data, field, word string) {
	t.Helper()
	_, err := Parse([]byte(data), Vocabulary{})
	if err == nil {
		t.Fatalf("loaded %s with unknown policy %q", field, word)
	}
	for _, want := range []string{field, strconv.Quote(word), "None", "RecreateInstanceOnPodRestart"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("expected %q in the error, got %v", want, err)
		}
	}
}

func TestParseDurationNamesTheFieldItRejected(t *testing.T) {
	if d, err := ParseDuration("grace", ""); err != nil || d != 0 {
		t.Fatalf("an empty duration is zero: got (%v, %v)", d, err)
	}
	_, err := ParseDuration("grace", "soon")
	if err == nil || !strings.Contains(err.Error(), "grace") {
		t.Fatalf("error must name the field: got %v", err)
	}
}

func TestPodRefRunnerNameDefaults(t *testing.T) {
	if got := (PodRef{}).RunnerName(); got != DefaultRunner {
		t.Errorf("unset runner: got %q want %q", got, DefaultRunner)
	}
	if got := (PodRef{Runner: "worker"}).RunnerName(); got != "worker" {
		t.Errorf("named runner: got %q want %q", got, "worker")
	}
}

func TestParseRequiresAValueForRestartPolicyEdits(t *testing.T) {
	for _, body := range []string{"RecreateInstance", `{value: ""}`, "{}"} {
		data := minimalScenario + "  - tick: 2\n    events:\n      - spec.policyTuning[restartPolicy]: " + body + "\n"
		_, err := Parse([]byte(data), Vocabulary{})
		if err == nil {
			t.Errorf("loaded a restart policy edit without a value field set: %s", body)
			continue
		}
		for _, want := range []string{"minimal tick 2", "spec.policyTuning[restartPolicy]", "value", "None", "RecreateInstanceOnPodRestart"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("edit %s: expected %q in the error, got %v", body, want, err)
			}
		}
	}
}
