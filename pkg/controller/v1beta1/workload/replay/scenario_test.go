package replay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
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

func TestParsePreservesTheQuantitySuffixError(t *testing.T) {
	input := `scenario: requests
cells: [cell]
initial:
  spec:
    requests: {cpu: 1KiKi}
timeline:
  - tick: 1
`
	_, err := Parse([]byte(input), Vocabulary{})
	require.ErrorIs(t, err, resource.ErrSuffix)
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

// An event can belong to the driver even when the scenario table omits it.
var scenarioEventRules = []struct{ name, input, message string }{
	{"restart needs its pod before its variant", "pod.imageRestarted[other]: {}", "replay: event pod.imageRestarted[other] needs a pod reference"},
	{"restart disallows a variant before checking the pod index", "pod.imageRestarted[other]: {pod: {index: -1}}", "replay: pod.imageRestarted takes no variant"},
	{"restart rejects a negative index", "pod.imageRestarted: {pod: {index: -1}}", "replay: pod.imageRestarted needs a nonnegative pod index and ordinal"},
	{"restart rejects a negative ordinal", "pod.imageRestarted: {pod: {ordinal: -1}}", "replay: pod.imageRestarted needs a nonnegative pod index and ordinal"},
	{"restart rejects image whitespace", "pod.imageRestarted: {pod: {}, image: ' app'}", "replay: pod.imageRestarted: the reported image has leading or trailing whitespace"},
	{"restart can omit the image", "pod.imageRestarted: {pod: {index: 0, ordinal: 0}}", ""},
	{"restart can name its image", "pod.imageRestarted: {pod: {}, image: app}", ""},
	{"placement disallows a variant", "gang.place[other]: {instance: 0, nodes: [a, b]}", atTickWithoutPrefix + "gang.place needs an instance and one node for each member"},
	{"placement needs an instance", "gang.place: {nodes: [a, b]}", atTickWithoutPrefix + "gang.place needs an instance and one node for each member"},
	{"placement rejects a negative instance", "gang.place: {instance: -1, nodes: [a, b]}", atTickWithoutPrefix + "gang.place needs an instance and one node for each member"},
	{"placement needs two nodes", "gang.place: {instance: 0, nodes: [a]}", atTickWithoutPrefix + "gang.place needs an instance and one node for each member"},
	{"placement accepts two nodes for instance zero", "gang.place: {instance: 0, nodes: [a, b]}", ""},
	{"refusal needs its pod before its reason", "pod.refusalStatus[other]: {}", atTickWithoutPrefix + "replay: event pod.refusalStatus[other] needs a pod reference"},
	{"refusal requires a known reason", "pod.refusalStatus[other]: {pod: {}}", atTickWithoutPrefix + "replay: pod.refusalStatus has no refusal reason \"other\""},
	{"resource refusal names the resource", "pod.refusalStatus[OutOfResource]: {pod: {}}", atTickWithoutPrefix + "replay: pod.refusalStatus[OutOfResource] needs the resource the node ran out of"},
	{"eviction cannot name a resource", "pod.refusalStatus[Evicted]: {pod: {}, resource: cpu}", atTickWithoutPrefix + "replay: pod.refusalStatus[Evicted] names no resource"},
	{"refusal accepts NodeAffinity", "pod.refusalStatus[NodeAffinity]: {pod: {}}", ""},
	{"refusal accepts Evicted", "pod.refusalStatus[Evicted]: {pod: {}}", ""},
	{"refusal accepts UnexpectedAdmissionError", "pod.refusalStatus[UnexpectedAdmissionError]: {pod: {}}", ""},
	{"refusal accepts the exhausted resource", "pod.refusalStatus[OutOfResource]: {pod: {}, resource: cpu}", ""},
	{"protocol rejects a variant before checking the patch", "spec.pairingProtocol[other]: {}", "replay: spec.pairingProtocol takes no variant"},
	{"protocol needs the field even beside annotations", "spec.pairingProtocol: {annotations: {}}", "replay: spec.pairingProtocol needs a protocol token or an explicit null to clear the field"},
	{"protocol rejects the empty string", "spec.pairingProtocol: {protocol: ''}", "replay: use an explicit null to clear the pairing protocol"},
	{"protocol must fit a label", "spec.pairingProtocol: {protocol: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa}", "replay: the protocol must fit a Kubernetes label value: must be no more than 63 bytes"},
	{"protocol accepts null", "spec.pairingProtocol: {protocol: null}", ""},
	{"protocol accepts a label", "spec.pairingProtocol: {protocol: version-2}", ""},
	{"node.recovered checks its variant before its node", "node.recovered[other]: {}", atTick + "node.recovered takes no variant"},
	{"node.recovered needs a node", "node.recovered: {}", atTick + "node.recovered needs the name of the node"},
	{"node.recovered accepts a named node", "node.recovered: {node: worker-a}", ""},
	{"node.uncordoned checks its variant before its node", "node.uncordoned[other]: {}", atTick + "node.uncordoned takes no variant"},
	{"node.uncordoned needs a node", "node.uncordoned: {}", atTick + "node.uncordoned needs the name of the node"},
	{"node.uncordoned accepts a named node", "node.uncordoned: {node: worker-a}", ""},
	{"scale checks the variant before the count", "replica.scale[other]: {}", atTick + "replica.scale takes no variant"},
	{"scale needs a count", "replica.scale: {}", atTick + "replica.scale takes only a nonnegative replica count in to"},
	{"scale rejects a negative count", "replica.scale: {to: -1}", atTick + "replica.scale takes only a nonnegative replica count in to"},
	{"scale accepts zero", "replica.scale: {to: 0}", ""},
	{"scale accepts a positive count", "replica.scale: {to: 3}", ""},
	{"image needs its pod before its variant", "pod.image[other]: {}", atTickWithoutPrefix + "replay: event pod.image[other] needs a pod reference"},
	{"image checks the variant before its value", "pod.image[other]: {pod: {}}", atTickWithoutPrefix + "pod.image takes no variant"},
	{"image needs a value", "pod.image: {pod: {}}", atTickWithoutPrefix + "pod.image needs a nonempty runner image"},
	{"image rejects trailing whitespace", "pod.image: {pod: {}, image: 'app '}", atTickWithoutPrefix + "pod.image: the runner image has leading or trailing whitespace"},
	{"image accepts a named image", "pod.image: {pod: {}, image: app}", ""},
	{"clock checks the variant before the duration", "clock.advance[other]: {}", atTick + "clock.advance takes no variant"},
	{"clock needs a duration", "clock.advance: {}", atTick + "clock.advance needs a duration"},
	{"clock accepts a nonempty duration field", "clock.advance: soon", ""},
	{"clock accepts a duration string", "clock.advance: 2s", ""},
	{"restart policy needs a value", "spec.policyTuning[restartPolicy]: {}", atTick + "spec.policyTuning[restartPolicy] needs a value field set to one of [None RecreateInstanceOnPodRestart]"},
	{"restart policy checks the spelling", "spec.policyTuning[restartPolicy]: {value: other}", atTick + "spec.policyTuning[restartPolicy]: policy \"other\" is not one of [None RecreateInstanceOnPodRestart]"},
	{"restart policy accepts None", "spec.policyTuning[restartPolicy]: {value: None}", ""},
	{"restart policy accepts recreation", "spec.policyTuning[restartPolicy]: {value: RecreateInstanceOnPodRestart}", ""},
	{"another policy variant can omit value", "spec.policyTuning[deadline]: {}", ""},
	{"a declared event can omit a listed variant", "pod.ready: {}", ""},
	{"a declared event accepts a listed variant", "pod.ready[target]: {}", ""},
	{"an empty variant list accepts the bare event", "pod.scheduled: {}", ""},
	{"an empty variant list rejects a variant", "pod.scheduled[other]: {}", atTick + "event pod.scheduled has no variant \"other\" (declared: )"},
	{"the table checks the event before its variant", "absent[other]: {}", atTick + "event \"absent\" is not declared in the table"},
	{"the table lists variants in declared order", "pod.ready[other]: {}", atTick + "event pod.ready has no variant \"other\" (declared: source, target)"},
	{"the table checks the variant before the driver", "unhandled[other]: {}", atTick + "event unhandled has no variant \"other\" (declared: listed)"},
	{"a declared event needs a driver", "unhandled[listed]: {}", atTick + "event unhandled is declared but the driver does not apply it"},
}

const (
	atTick              = "replay: minimal tick 2: "
	atTickWithoutPrefix = "minimal tick 2: "
)

// TestScenarioEventRules checks the first refusal for each event at its own tick.
func TestScenarioEventRules(t *testing.T) {
	vocabulary := Vocabulary{Events: map[string][]string{
		"pod.ready": {"source", "target"}, "pod.scheduled": {},
		"spec.policyTuning": {"restartPolicy", "deadline"}, "unhandled": {"listed"},
	}}
	for _, rule := range scenarioEventRules {
		t.Run(rule.name, func(t *testing.T) {
			input := minimalScenario + "  - tick: 2\n    events:\n      - " + rule.input + "\n"
			_, err := Parse([]byte(input), vocabulary)
			checkScenarioError(t, err, rule.message)
		})
	}
}

// checkScenarioError compares the full message a scenario author receives.
func checkScenarioError(t *testing.T, err error, message string) {
	t.Helper()
	if message == "" {
		require.NoError(t, err)
		return
	}
	require.EqualError(t, err, message)
}

var listedScenarioVocabulary = Vocabulary{
	Arrows: map[string]struct{}{"listed": {}, "T-known": {}},
	Cells:  map[string]struct{}{"cell": {}},
	Events: map[string][]string{},
}

// Each row supplies the fields it changes in a named scenario with one arrow and one tick.
var scenarioValidationRules = []struct {
	name, fields string
	vocabulary   Vocabulary
	message      string
}{
	{"name comes before citations", `{"scenario":"","arrows":null,"timeline":null}`, listedScenarioVocabulary, "replay: scenario has no name"},
	{"citations come before the timeline", `{"arrows":[],"timeline":[]}`, listedScenarioVocabulary, "replay: example: cites neither an arrow nor a cell"},
	{"timeline comes before initial settings", `{"timeline":[],"initial":{"spec":{"restartPolicy":"other"}}}`, listedScenarioVocabulary, "replay: example: empty timeline"},
	{"requests come before the restart policy", `{"initial":{"spec":{"requests":{"memory":"1KiKi","cpu":"1KiKi"},"restartPolicy":"other"}}}`, listedScenarioVocabulary, "replay: example: initial.spec.requests: the request for cpu is \"1KiKi\", which is no quantity: unable to parse quantity's suffix"},
	{"restart policy comes before arrow names", `{"initial":{"spec":{"restartPolicy":"other"}},"arrows":["absent"]}`, listedScenarioVocabulary, "replay: example: initial.spec.restartPolicy: policy \"other\" is not one of [None RecreateInstanceOnPodRestart]"},
	{"quantities and a restart policy can be set", `{"initial":{"spec":{"requests":{"cpu":"250m"},"restartPolicy":"None"}}}`, listedScenarioVocabulary, ""},
	{"arrows are checked in list order before the scenario name", `{"scenario":"T-absent","arrows":["listed","second","third"],"cells":["absent"]}`, listedScenarioVocabulary, "replay: T-absent: arrow \"second\" is not in the table"},
	{"an arrow name comes before cells", `{"scenario":"T-absent","cells":["absent"]}`, listedScenarioVocabulary, "replay: T-absent: scenario name reads as an arrow but is not in the table"},
	{"a known arrow can name a scenario", `{"scenario":"T-known","cells":["cell"]}`, listedScenarioVocabulary, ""},
	{"cells are checked in list order before tick numbers", `{"cells":["cell","second","third"],"timeline":[{"tick":3}]}`, listedScenarioVocabulary, "replay: example: cell \"second\" is not in the grid"},
	{"cells can be the only citations", `{"arrows":null,"cells":["cell"]}`, listedScenarioVocabulary, ""},
	{"an empty arrow is still a citation to check", `{"arrows":[""]}`, listedScenarioVocabulary, "replay: example: arrow \"\" is not in the table"},
	{"an empty cell is still a citation to check", `{"cells":[""]}`, listedScenarioVocabulary, "replay: example: cell \"\" is not in the grid"},
	{"tick numbers start at one", `{"timeline":[{"tick":0,"events":[{"absent":null}]}]}`, listedScenarioVocabulary, "replay: example: timeline entry 1 declares tick 0; ticks are consecutive from 1"},
	{"a later tick cannot skip a number", `{"timeline":[{"tick":1},{"tick":3}]}`, listedScenarioVocabulary, "replay: example: timeline entry 2 declares tick 3; ticks are consecutive from 1"},
	{"events are checked in order before the next tick", `{"timeline":[{"tick":1},{"tick":2,"events":[{"clock.advance":"1s"},{"absent":null},{"other":null}]},{"tick":4}]}`, listedScenarioVocabulary, "replay: example tick 2: event \"absent\" is not declared in the table"},
	{"several consecutive ticks can have events", `{"timeline":[{"tick":1,"events":[{"clock.advance":"1s"}]},{"tick":2,"events":[{"clock.advance":"2s"}]}]}`, listedScenarioVocabulary, ""},
	{"nil tables skip the names but still allow driver events", `{"scenario":"T-unlisted","arrows":["absent"],"cells":["absent"],"timeline":[{"tick":1,"events":[{"pod.ready[other]":{}}]}]}`, Vocabulary{}, ""},
	{"without an event table the driver still needs to apply the event", `{"timeline":[{"tick":1,"events":[{"absent":null}]}]}`, Vocabulary{}, "replay: example tick 1: event absent is declared but the driver does not apply it"},
	{"an empty arrow table rejects any listed arrow", `{}`, Vocabulary{Arrows: map[string]struct{}{}}, "replay: example: arrow \"listed\" is not in the table"},
	{"an empty arrow table checks a scenario named for an arrow", `{"scenario":"T-absent","arrows":null,"cells":["cell"]}`, Vocabulary{Arrows: map[string]struct{}{}, Cells: listedScenarioVocabulary.Cells}, "replay: T-absent: scenario name reads as an arrow but is not in the table"},
	{"a nil arrow table still checks the cell table", `{"scenario":"T-unlisted","cells":["absent"]}`, Vocabulary{Cells: map[string]struct{}{}}, "replay: T-unlisted: cell \"absent\" is not in the grid"},
	{"a nil cell table still checks arrow names", `{"scenario":"T-absent","arrows":["listed"],"cells":["absent"]}`, Vocabulary{Arrows: listedScenarioVocabulary.Arrows}, "replay: T-absent: scenario name reads as an arrow but is not in the table"},
	{"a nil cell table accepts an unlisted cell", `{"cells":["absent"]}`, Vocabulary{Arrows: listedScenarioVocabulary.Arrows}, ""},
	{"restart value comes before an undeclared event", `{"timeline":[{"tick":1,"events":[{"spec.policyTuning[restartPolicy]":{"value":"other"}}]}]}`, listedScenarioVocabulary, "replay: example tick 1: spec.policyTuning[restartPolicy]: policy \"other\" is not one of [None RecreateInstanceOnPodRestart]"},
	{"an accepted restart value still needs a declared event", `{"timeline":[{"tick":1,"events":[{"spec.policyTuning[restartPolicy]":{"value":"None"}}]}]}`, listedScenarioVocabulary, "replay: example tick 1: event \"spec.policyTuning\" is not declared in the table"},
}

// TestScenarioValidationOrder checks which part of a scenario reports the first error.
func TestScenarioValidationOrder(t *testing.T) {
	for _, rule := range scenarioValidationRules {
		t.Run(rule.name, func(t *testing.T) {
			scenario := Scenario{Scenario: "example", Arrows: []string{"listed"}, Timeline: []Tick{{Tick: 1}}}
			require.NoError(t, json.Unmarshal([]byte(rule.fields), &scenario))
			checkScenarioError(t, scenario.validate(rule.vocabulary), rule.message)
		})
	}
}

type eventDecodingRule struct {
	name, input string
	want        TimelineEvent
	message     string
}

var eventDecodingRules = []eventDecodingRule{
	{"a list cannot name an event", `[]`, TimelineEvent{}, "event: expected a one-key mapping: json: cannot unmarshal array into Go value of type map[string]json.RawMessage"},
	{"malformed JSON cannot name an event", `{`, TimelineEvent{}, "event: expected a one-key mapping: unexpected end of JSON input"},
	{"null has no key", `null`, TimelineEvent{}, "event: expected exactly one key, got 0"},
	{"an empty object has no key", `{}`, TimelineEvent{}, "event: expected exactly one key, got 0"},
	{"two keys fail before either key is read", `{"broken[":{},"other":{}}`, TimelineEvent{}, "event: expected exactly one key, got 2"},
	{"a variant must end with a closing bracket", `{"pod.ready[source":1}`, TimelineEvent{}, "event \"pod.ready[source\": unterminated variant"},
	{"a null body records only the key", `{"pod.ready[source]":null}`, TimelineEvent{ID: "pod.ready", Variant: "source"}, ""},
	{"a repeated key takes the last body", `{"clock.advance":"2s","clock.advance":"3s"}`, TimelineEvent{ID: "clock.advance", Args: EventArgs{Duration: "3s"}}, ""},
	{"a string sets duration on any event", `{"pod.ready[]":"2s"}`, TimelineEvent{ID: "pod.ready", Args: EventArgs{Duration: "2s"}}, ""},
	{"an empty argument object is valid for an unknown event", `{"absent":{}}`, TimelineEvent{ID: "absent"}, ""},
	{"a scalar number is not an argument object", `{"clock.advance":2}`, TimelineEvent{ID: "clock.advance"}, "event clock.advance: json: cannot unmarshal number into Go value of type map[string]json.RawMessage"},
	{"argument names are checked before their values", `{"pod.ready[source]":{"pod":3,"image":"app"}}`, TimelineEvent{ID: "pod.ready", Variant: "source"}, "event pod.ready[source]: argument \"image\" is not one of pod"},
	{"an unknown event lists no argument names", `{"absent":{"other":true}}`, TimelineEvent{ID: "absent"}, "event absent: argument \"other\" is not one of "},
	{"a refusal keeps the spelling of an empty variant", `{"pod.ready[]":{"other":true}}`, TimelineEvent{ID: "pod.ready"}, "event pod.ready[]: argument \"other\" is not one of pod"},
	{"allowed argument names keep their order", `{"pod.image":{"other":null}}`, TimelineEvent{ID: "pod.image"}, "event pod.image: argument \"other\" is not one of pod, image, uid"},
	{"a count with the wrong type leaves a zero in the count field", `{"replica.scale":{"to":"two"}}`, TimelineEvent{ID: "replica.scale", Args: EventArgs{To: ptr.To(int32(0))}}, "event replica.scale: json: cannot unmarshal string into Go struct field EventArgs.to of type int32"},
	{"a pod argument carries its coordinates", `{"pod.ready[target]":{"pod":{"index":7,"runner":"worker","ordinal":1}}}`, TimelineEvent{ID: "pod.ready", Variant: "target", Args: EventArgs{Pod: &PodRef{Index: 7, Runner: "worker", Ordinal: 1}}}, ""},
	{"an unrecognized pod field leaves the index at zero", `{"pod.ready":{"pod":{"row":5}}}`, TimelineEvent{ID: "pod.ready", Args: EventArgs{Pod: &PodRef{}}}, ""},
	{"a duration can be an object field", `{"clock.advance":{"duration":"3s"}}`, TimelineEvent{ID: "clock.advance", Args: EventArgs{Duration: "3s"}}, ""},
	{"a null probe asks to clear it", `{"spec.revision":{"readinessProbe":null}}`, TimelineEvent{ID: "spec.revision", Args: EventArgs{clearReadinessProbe: true}}, ""},
	{"a supplied probe carries its settings", `{"spec.revision":{"readinessProbe":{"periodSeconds":3}}}`, TimelineEvent{ID: "spec.revision", Args: EventArgs{ReadinessProbe: &corev1.Probe{PeriodSeconds: 3}}}, ""},
	{"an absent protocol leaves the patch unset", `{"spec.pairingProtocol":{"annotations":3}}`, TimelineEvent{ID: "spec.pairingProtocol"}, ""},
	{"an explicit null creates a protocol patch", `{"spec.pairingProtocol":{"protocol":null}}`, TimelineEvent{ID: "spec.pairingProtocol", Args: EventArgs{Pairing: &PairingProtocolPatch{}}}, ""},
	{"a protocol patch carries both the token and annotations", `{"spec.pairingProtocol":{"protocol":"p2","annotations":{"decoder":{"key":null}}}}`, TimelineEvent{ID: "spec.pairingProtocol", Args: EventArgs{Pairing: &PairingProtocolPatch{Protocol: ptr.To("p2"), Annotations: map[string]map[string]*string{"decoder": {"key": nil}}}}}, ""},
	{"a protocol field must decode as a string", `{"spec.pairingProtocol":{"protocol":2}}`, TimelineEvent{ID: "spec.pairingProtocol", Args: EventArgs{Pairing: &PairingProtocolPatch{Protocol: ptr.To("")}}}, "event spec.pairingProtocol: json: cannot unmarshal number into Go struct field PairingProtocolPatch.protocol of type string"},
}

var reusedEventDecodingRules = []eventDecodingRule{
	{"a bad key preserves the receiver", `{"bad[":{}}`, TimelineEvent{ID: "before", Variant: "earlier", Args: EventArgs{Duration: "2s", clearReadinessProbe: true}}, "event \"bad[\": unterminated variant"},
	{"an unknown argument records the key and keeps the arguments", `{"pod.ready[source]":{"other":1}}`, TimelineEvent{ID: "pod.ready", Variant: "source", Args: EventArgs{Duration: "2s", clearReadinessProbe: true}}, "event pod.ready[source]: argument \"other\" is not one of pod"},
	{"null preserves existing arguments", `{"pod.ready":null}`, TimelineEvent{ID: "pod.ready", Args: EventArgs{Duration: "2s", clearReadinessProbe: true}}, ""},
	{"a scalar overwrites only the duration", `{"clock.advance":"3s"}`, TimelineEvent{ID: "clock.advance", Args: EventArgs{Duration: "3s", clearReadinessProbe: true}}, ""},
	{"a pairing edit preserves unrelated arguments", `{"spec.pairingProtocol":{"protocol":null}}`, TimelineEvent{ID: "spec.pairingProtocol", Args: EventArgs{Duration: "2s", clearReadinessProbe: true, Pairing: &PairingProtocolPatch{}}}, ""},
	{"a successful object clears an omitted probe flag", `{"pod.ready":{"pod":{"index":2}}}`, TimelineEvent{ID: "pod.ready", Args: EventArgs{Duration: "2s", Pod: &PodRef{Index: 2}}}, ""},
	{"a type error keeps partial arguments and the probe flag", `{"spec.revision":{"image":"app","readinessProbe":3}}`, TimelineEvent{ID: "spec.revision", Args: EventArgs{Duration: "2s", clearReadinessProbe: true, Image: "app", ReadinessProbe: &corev1.Probe{}}}, "event spec.revision: json: cannot unmarshal number into Go struct field EventArgs.readinessProbe of type v1.Probe"},
}

// TestTimelineEventDecoding checks the decoded fields, including writes made before a refusal.
func TestTimelineEventDecoding(t *testing.T) {
	check := func(rule eventDecodingRule, event TimelineEvent) {
		t.Run(rule.name, func(t *testing.T) {
			checkScenarioError(t, event.UnmarshalJSON([]byte(rule.input)), rule.message)
			require.Equal(t, rule.want, event)
		})
	}
	for _, rule := range eventDecodingRules {
		check(rule, TimelineEvent{})
	}
	for _, rule := range reusedEventDecodingRules {
		check(rule, TimelineEvent{ID: "before", Variant: "earlier", Args: EventArgs{Duration: "2s", clearReadinessProbe: true}})
	}
}

func TestTimelineEventKeepsProtocolWhenTheNextObjectOmitsIt(t *testing.T) {
	var event TimelineEvent
	require.NoError(t, json.Unmarshal([]byte(`{"spec.pairingProtocol":{"protocol":"v2"}}`), &event))
	require.NoError(t, json.Unmarshal([]byte(`{"spec.pairingProtocol":{}}`), &event))
	require.Equal(t, &PairingProtocolPatch{Protocol: ptr.To("v2")}, event.Args.Pairing)
}

// TestParseInstanceScenarioFiles records the parser's answer for every Instance scenario.
func TestParseInstanceScenarioFiles(t *testing.T) {
	paths, err := filepath.Glob("../../../../../tests/rolloutspec/replay/scenarios/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		_, err = Parse(data, Vocabulary{})
		if err != nil {
			t.Errorf("%s\t%s", filepath.Base(path), err)
			continue
		}
		t.Logf("%s\taccepted", filepath.Base(path))
	}
}

func TestTimelineEventReturnsJSONTypeErrors(t *testing.T) {
	for _, test := range []struct{ name, input string }{
		{"event", `[]`},
		{"arguments", `{"clock.advance":2}`},
		{"value", `{"replica.scale":{"to":"two"}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			var event TimelineEvent
			err := json.Unmarshal([]byte(test.input), &event)
			var typeError *json.UnmarshalTypeError
			require.ErrorAs(t, err, &typeError)
		})
	}
}
