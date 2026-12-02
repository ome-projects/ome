package replay

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// A bare event key, a one-key mapping and a duration scalar are the three
// spellings a timeline event takes.
func TestParseAcceptsTheThreeEventForms(t *testing.T) {
	s, err := Parse([]byte(scenarioHead+`  - tick: 1
    events:
      - ctrl.resync
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - clock.advance: 1m
`), testVocabulary())
	if err != nil {
		t.Fatal(err)
	}
	events := s.Timeline[0].Events
	if len(events) != 3 || events[0].Key() != "ctrl.resync" || events[1].Key() != "spec.revision[new]" || events[1].Args.Image == "" || events[2].Args.Duration != "1m" {
		t.Fatalf("events = %+v", events)
	}
}

// The parser refuses what the vocabulary does not declare, what the engines
// produce on their own, and what the driver cannot stage.
func TestParseRefusesWhatCannotBeStaged(t *testing.T) {
	cases := map[string]string{
		"undeclared event":       "      - pod.exploded\n",
		"undeclared variant":     "      - spec.revision[sideways]: {component: engine, image: x/y:z}\n",
		"produced event":         "      - canary.parked\n",
		"unapplied event":        "      - pod.replacementReady\n",
		"unknown argument":       "      - spec.revision[new]: {component: engine, image: x/y:z, pod: 1}\n",
		"clock without value":    "      - clock.advance\n",
		"restart with a slack":   "      - ctrl.crash: {slack: 1s}\n",
		"restart with a variant": "      - ctrl.crash[hard]\n",
	}
	for name, event := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(scenarioHead+"  - tick: 1\n    events:\n"+event), testVocabulary())
			if err == nil {
				t.Fatalf("parsed %q", event)
			}
		})
	}
	_, err := Parse([]byte(strings.Replace(scenarioHead, "\"run/example-cell\"", "\"run/no.such\"", 1)+"  - tick: 1\n"), testVocabulary())
	if err == nil || !strings.Contains(err.Error(), "not in the vocabulary") {
		t.Fatalf("unknown cell: %v", err)
	}
	_, err = Parse([]byte(scenarioHead+"  - tick: 2\n"), testVocabulary())
	if err == nil || !strings.Contains(err.Error(), "consecutive") {
		t.Fatalf("tick numbering: %v", err)
	}
}

// Every stageable event declares the arguments it reads, and every
// declared argument set belongs to a stageable event or the clock.
func TestEventArgKeysMatchAppliers(t *testing.T) {
	for id := range eventArgKeys {
		if id == ClockAdvance {
			continue
		}
		if _, ok := eventAppliers[id]; !ok {
			t.Errorf("%s declares arguments but has no applier", id)
		}
	}
	for id := range eventAppliers {
		if _, produced := producedEvents[id]; produced {
			t.Errorf("%s is both staged and produced", id)
		}
	}
}

// The replica receives the update strategy that its component declares.

// engineReplicaOf runs the plain walk with the engine's component line
// replaced and returns the engine's replica as the last tick sees it.
func engineReplicaOf(t *testing.T, component string) *v1beta1.InferenceReplica {
	t.Helper()
	walk := strings.Replace(plainWalk, "engine: {replicas: 2, image: registry.example.com/runtime:v1}", component, 1)
	if walk == plainWalk {
		t.Fatalf("the plain walk has no engine line to replace")
	}
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var last TickView
	trace, err := Run(context.Background(), s, Options{Observer: func(view TickView) { last = view }})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	ir := last.Replicas[v1beta1.EngineComponent]
	if ir == nil {
		t.Fatalf("the last tick carries no engine replica")
	}
	return ir
}

// A component that declares an update strategy projects it on its replica
// as declared: the type and both budgets, maxSurge and maxUnavailable. The
// component's partition joins the same rollingUpdate block.
func TestADeclaredUpdateStrategyReachesTheReplica(t *testing.T) {
	ir := engineReplicaOf(t, `engine: {replicas: 2, image: registry.example.com/runtime:v1, partition: 1, updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: "34%", maxUnavailable: 0}}}`)
	if ir.Spec.Lifecycle == nil || ir.Spec.Lifecycle.UpdateStrategy == nil || ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate == nil {
		t.Fatalf("the replica carries no strategy: %+v", ir.Spec.Lifecycle)
	}
	strategy := ir.Spec.Lifecycle.UpdateStrategy
	rolling := strategy.RollingUpdate
	surge, unavailable := intstr.FromString("34%"), intstr.FromInt32(0)
	switch {
	case strategy.Type != v1beta1.UpdateStrategyType("SurgeThenDrain"):
		t.Errorf("type = %q, want SurgeThenDrain", strategy.Type)
	case rolling.MaxSurge == nil || *rolling.MaxSurge != surge:
		t.Errorf("maxSurge = %v, want 34%%", rolling.MaxSurge)
	case rolling.MaxUnavailable == nil || *rolling.MaxUnavailable != unavailable:
		t.Errorf("maxUnavailable = %v, want 0", rolling.MaxUnavailable)
	case rolling.Partition == nil || *rolling.Partition != 1:
		t.Errorf("partition = %v, want 1", rolling.Partition)
	}
}

// A component that declares no update strategy and no partition projects
// no strategy on its replica, so a test's own copy decides what the
// gates read.
func TestAComponentThatDeclaresNoStrategyProjectsNone(t *testing.T) {
	ir := engineReplicaOf(t, "engine: {replicas: 2, image: registry.example.com/runtime:v1, partition: 0}")
	if ir.Spec.Lifecycle == nil || ir.Spec.Lifecycle.UpdateStrategy == nil || ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate == nil {
		t.Fatalf("a partition alone projects its rollingUpdate block, and the replica carries %+v", ir.Spec.Lifecycle)
	}
	if strategy := ir.Spec.Lifecycle.UpdateStrategy; strategy.Type != "" || strategy.RollingUpdate.MaxSurge != nil || strategy.RollingUpdate.MaxUnavailable != nil {
		t.Errorf("a partition alone projects no type and no budget, and the replica carries %+v", strategy)
	}
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var last TickView
	if trace, err := Run(context.Background(), s, Options{Observer: func(view TickView) { last = view }}); err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	if lc := last.Replicas[v1beta1.EngineComponent].Spec.Lifecycle; lc != nil && lc.UpdateStrategy != nil {
		t.Errorf("the plain walk declares nothing, and its replica carries %+v", lc.UpdateStrategy)
	}
}

// The parser refuses a partition under updateStrategy: the component's
// partition field carries it, and spec.partition edits that field.
func TestParseRefusesAPartitionUnderUpdateStrategy(t *testing.T) {
	walk := strings.Replace(plainWalk, "engine: {replicas: 2, image: registry.example.com/runtime:v1}",
		"engine: {replicas: 2, image: registry.example.com/runtime:v1, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: 1, partition: 1}}}", 1)
	_, err := Parse([]byte(walk), Vocabulary{})
	if err == nil || !strings.Contains(err.Error(), "names a partition under updateStrategy") {
		t.Fatalf("a partition under updateStrategy parsed: %v", err)
	}
}
