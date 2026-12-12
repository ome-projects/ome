package isvcreplay_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

func TestGenReferenceShapeStartsAdmitted(t *testing.T) {
	const name = "gen-reference-shape-twenty-four-engines-recreate-push"
	t.Run(name, func(t *testing.T) {
		tc := scenarioNamed(t, name)
		sc := tc.scenario
		const engine = v1beta1.EngineComponent
		walk := oneComponentStartGateWalk{name: name, component: engine, strategy: workloadtypes.UpdateStrategyRecreatePod}
		order := map[int32]string{}
		var record strings.Builder
		trace, err := replay.Run(t.Context(), sc, replay.Options{
			CheckRecreateStarts: true,
			UpdatePreview:       &replay.UpdatePreviewOptions{Component: engine},
			Observer: func(view replay.TickView) {
				text, _ := describeOneComponentStartTick(t, view, walk)
				record.WriteString(text)
				checkEngineRebuilds(t, sc.Timeline[view.Tick-1], order)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(tc.golden)
		if err != nil {
			t.Fatal(err)
		}
		if trace != string(want) {
			t.Fatalf("the admission check changed the trace of %s", name)
		}
		for i := range sc.Initial.Service.Components["engine"].Replicas {
			if order[i] != "member.surgePodCreated" {
				t.Errorf("Instance %d did not receive a replacement after its admitted drain", i)
			}
		}
		for _, gap := range rolloutspec.ServiceStartGaps(sc, rolloutspec.ComponentName(engine), string(walk.strategy), []byte(record.String())) {
			t.Error(gap)
		}
		holdGateRecord(t, filepath.Join("golden", name+".gates"), name, record.String())
	})
}

// OME admits the drain before the old pod disappears and its replacement starts.
func checkEngineRebuilds(t *testing.T, step replay.Tick, order map[int32]string) {
	t.Helper()
	for _, event := range step.Events {
		if event.Args.Component != "engine" || event.Args.Index == nil {
			continue
		}
		index := *event.Args.Index
		var previous string
		switch event.Key() {
		case replay.RecreateStarted:
			previous = ""
		case "member.capacityLost[oldRevision]":
			previous = replay.RecreateStarted
			if !event.Args.Gone {
				t.Fatalf("tick %d still has the old pod of Instance %d", step.Tick, index)
			}
		case "member.surgePodCreated":
			previous = "member.capacityLost[oldRevision]"
		default:
			continue
		}
		if order[index] != previous {
			t.Fatalf("tick %d stages %s on Instance %d after %q, expected %q", step.Tick, event.Key(), index, order[index], previous)
		}
		order[index] = event.Key()
	}
}
