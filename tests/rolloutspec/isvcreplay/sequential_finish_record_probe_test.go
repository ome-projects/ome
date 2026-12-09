package isvcreplay_test

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// A replica can ask between a peer's status write and the service controller's pass.
// These answers use the same replicas with the service status before and after that pass.
type finishRecordAnswers struct {
	before, after sequentialGateExpectation
}

// The gate record covers every tick. These expectations also check the rule
// on the ticks when the decoder starts waiting or can first proceed.
var finishRecordExpectations = map[string]map[int]map[v1beta1.ComponentType]finishRecordAnswers{
	// At tick 16 the last engine serves version 2 and the group records its finish.
	// The decoder's ten-minute wait ends at tick 19.
	"sequential-next-member-waits-for-the-recorded-finish": {
		15: {v1beta1.DecoderComponent: {
			before: sequentialGateExpectation{reason: "Sequential waiting on engine"},
			after:  sequentialGateExpectation{reason: "Sequential waiting on engine"},
		}},
		16: {v1beta1.DecoderComponent: {
			before: sequentialGateExpectation{reason: "Sequential.Soak: decoder waits for the group to record that engine finished; it starts once engine is Ready and the 10m0s soak after engine has elapsed"},
			after:  sequentialGateExpectation{reason: "Sequential.Soak: decoder waiting out the 10m0s soak after engine"},
		}},
		17: {v1beta1.DecoderComponent: {
			before: sequentialGateExpectation{reason: "Sequential.Soak: decoder waiting out the 10m0s soak after engine"},
			after:  sequentialGateExpectation{reason: "Sequential.Soak: decoder waiting out the 10m0s soak after engine"},
		}},
		19: {v1beta1.DecoderComponent: {
			before: sequentialGateExpectation{allowed: true},
			after:  sequentialGateExpectation{allowed: true},
		}},
	},
}

// Ask for each member's first start on both sides of the service status write.
// At the finish, that write starts the decoder's wait.
func TestSequentialGateBeforeTheFinishIsRecordedProbe(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	names := make([]string, 0, len(finishRecordExpectations))
	for name := range finishRecordExpectations {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			answers := replayWithTheFinishRecordProbe(t, tc)
			assertFinishRecordAnswers(t, finishRecordExpectations[name], answers)
		})
	}
}

// replayWithTheFinishRecordProbe runs one scenario with the probe on, holds
// the trace to its golden and the gate record to golden/<scenario>.gates,
// and returns the gate's answers by tick and member.
func replayWithTheFinishRecordProbe(t *testing.T, tc loaded) map[int]map[v1beta1.ComponentType]finishRecordAnswers {
	t.Helper()
	var out strings.Builder
	answers := map[int]map[v1beta1.ComponentType]finishRecordAnswers{}
	var previous *v1beta1.InferenceService
	observe := func(view replay.TickView) {
		answers[view.Tick] = describeFinishRecordTick(t, &out, view, previous)
		previous = view.Service.DeepCopy()
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", tc.name)
	}
	assertGateRecord(t, tc.name, filepath.Join("golden", tc.name+".gates"), out.String())
	return answers
}

// assertFinishRecordAnswers holds the gate's answers on the ticks the table
// names to the chain's rule, before the pass and after it.
func assertFinishRecordAnswers(t *testing.T, want, got map[int]map[v1beta1.ComponentType]finishRecordAnswers) {
	t.Helper()
	for tick, members := range want {
		for c, wantAnswers := range members {
			gotAnswers, ok := got[tick][c]
			if !ok {
				t.Errorf("tick %d: %s was not asked", tick, c)
				continue
			}
			if gotAnswers.before != wantAnswers.before {
				t.Errorf("tick %d: %s before the pass: the gate answered allowed=%v reason=%q, want allowed=%v reason=%q", tick, c, gotAnswers.before.allowed, gotAnswers.before.reason, wantAnswers.before.allowed, wantAnswers.before.reason)
			}
			if gotAnswers.after != wantAnswers.after {
				t.Errorf("tick %d: %s after the pass: the gate answered allowed=%v reason=%q, want allowed=%v reason=%q", tick, c, gotAnswers.after.allowed, gotAnswers.after.reason, wantAnswers.after.allowed, wantAnswers.after.reason)
			}
		}
	}
}

// On the first tick there is no earlier service status to use for the gate.
func describeFinishRecordTick(t *testing.T, b *strings.Builder, view replay.TickView, previous *v1beta1.InferenceService) map[v1beta1.ComponentType]finishRecordAnswers {
	t.Helper()
	describeSequentialMembers(b, view)
	out := map[v1beta1.ComponentType]finishRecordAnswers{}
	if previous != nil {
		for c, answer := range askSequentialGates(t, b, view, previous, "gate-before-the-pass") {
			out[c] = finishRecordAnswers{before: answer}
		}
	}
	for c, answer := range askSequentialGates(t, b, view, view.Service, "gate") {
		entry := out[c]
		entry.after = answer
		out[c] = entry
	}
	return out
}
