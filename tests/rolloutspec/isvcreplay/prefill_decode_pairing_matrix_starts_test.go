package isvcreplay_test

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func startGateViews(t *testing.T, file string) []replay.TickView {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", file))
	if err != nil {
		t.Fatal(err)
	}
	vocab, err := vocabulary()
	if err != nil {
		t.Fatal(err)
	}
	sc, err := replay.Parse(data, vocab)
	if err != nil {
		t.Fatal(err)
	}
	var views []replay.TickView
	_, err = replay.Run(context.Background(), sc, replay.Options{Observer: func(view replay.TickView) {
		views = append(views, batchOrderCopyView(view))
	}})
	if err != nil {
		t.Fatal(err)
	}
	return views
}

func TestPairingMatrixReadsEachStartedRow(t *testing.T) {
	surge := pairingMatrixWalk{engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{3, 1}}.shape()
	rebuild := pairingMatrixWalk{engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{2, 1}, unavailable: [2]int32{2, 1}}.shape()
	for _, tc := range []struct {
		name, file string
		shape      mixedShape
		tick       int
		admitted   []int32
		hold       string
	}{
		{"two prefills start", "gen-pairing-surge-starts.yaml", surge, 3, []int32{0, 1}, "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving)"},
		{"no third prefill starts while two run", "gen-pairing-surge-starts.yaml", surge, 4, nil, "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving)"},
		{"one group slot stays full", "gen-pairing-surge-one-slot.yaml", surge, 4, nil, "batch 2 waits for"},
		{"the fifth decode must serve", "prefill-waits-for-fifth-decode.yaml", rebuild, 4, []int32{0}, "engine batch 6 waits for decoder batch 5 to serve (4 of 5 serving)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := startGateViews(t, tc.file)
			view, after := views[tc.tick-1], views[tc.tick]
			var record strings.Builder
			c := v1beta1.EngineComponent
			answers, starts := askPairingMatrixStarts(t, &record, view, tc.shape, mixedReader(t, view, tc.shape))
			for _, side := range pairingSides {
				checkUnadmittedStarts(t, view, after, side, starts[side], nil)
			}
			admitted := starts[c]
			answers = slices.DeleteFunc(answers, func(a gateAnswer) bool { return a.component != c })
			checkPublishedStartAnswers(t, view, after, tc.shape, c, answers)
			if !slices.Equal(admitted, tc.admitted) || !strings.Contains(record.String(), tc.hold) {
				t.Fatalf("tick %d admitted prefill %v, want %v and hold %q\n%s", tc.tick, admitted, tc.admitted, tc.hold, &record)
			}
			if tc.shape.surges(c) && tc.tick > 3 {
				requireStartingPod(t, view, c, 0)
			}
			if !tc.shape.surges(c) {
				pods := instancesServingRevision(after.Pods[c], view.Replicas[c].Status.UpdateRevision)
				if _, exists := pods[0]; exists {
					t.Fatal("the first rebuild pass must leave the replacement for a pass that observes the old pod gone")
				}
			}
			t.Log(record.String())
		})
	}
}

// The next tick shows which starts the walk staged. Each request sees the
// operations admitted so far and the pod counts from the start of the pass.
func checkPublishedStartAnswers(t *testing.T, before, after replay.TickView, shape mixedShape, c v1beta1.ComponentType, answers []gateAnswer) []instance.StartConsult {
	t.Helper()
	ir := before.Replicas[c].DeepCopy()
	open, candidates := freshStartCandidates(before, c, ir)
	target := revisionNamed(before, ir.Namespace, ir.Status.UpdateRevision)
	view := before
	view.Replicas = maps.Clone(before.Replicas)
	view.Replicas[c] = ir
	var started []int32
	requests := []instance.StartConsult{}
	for _, cand := range candidates {
		taken := int32(len(started))
		if open+taken >= shape.steps[c] {
			break
		}
		request := instance.StartConsult{SourceIndex: cand.index, Strategy: string(shape.strategies[c]), UpdateRows: targetUpdateRows(t, view.Replicas[c])}
		if shape.surges(c) {
			request.Surge = taken
		} else {
			request.Unavailable = taken
		}
		charged := workloadtypes.InFlightStarts{Surge: request.Surge, Unavailable: request.Unavailable, Instances: started}
		allow, gate, reason := coordination.EvaluateUpdateGateForPass(context.Background(), mixedReader(t, view, shape), view.Service, c,
			cand.running, target, nil, shape.defaults, shape.strategies[c], charged, nil)
		want := gateAnswer{component: c, inFlight: taken, allowed: allow, gate: gate, reason: reason}
		if n := len(requests); n >= len(answers) || answers[n] != want {
			t.Fatalf("tick %d %s %d: production returned %+v after starts %v, matrix returned %+v", before.Tick, c, cand.index, want, started, answers)
		}
		request.Allow, request.Gate, request.Reason = allow, string(gate), reason
		requests = append(requests, request)
		if !allow {
			continue
		}
		started = append(started, cand.index)
		copyPublishedStart(t, cand, after, c, ir.Status.UpdateRevision)
	}
	if len(requests) != len(answers) {
		t.Fatalf("tick %d %s made %d requests, matrix returned %d answers", before.Tick, c, len(requests), len(answers))
	}
	return requests
}

func checkUnadmittedStarts(t *testing.T, before, after replay.TickView, c v1beta1.ComponentType, started, want []int32) {
	t.Helper()
	ir := before.Replicas[c]
	target := ir.Status.UpdateRevision
	seen := map[int32]bool{}
	for _, row := range publishedStartRows(t, ir) {
		seen[row.Index] = batchOrderRowStarted(row, target)
	}
	var extra []int32
	for _, row := range publishedStartRows(t, after.Replicas[c]) {
		if !seen[row.Index] && batchOrderRowStarted(row, target) && !slices.Contains(started, row.Index) {
			extra = append(extra, row.Index)
		}
	}
	if !slices.Equal(extra, want) {
		t.Fatalf("tick %d started %s %v without admission at tick %d, want %v", after.Tick, c, extra, before.Tick, want)
	}
}

// A start writes the operation before the next request. Pod counts still
// describe the last publication, even if the following tick shows a new pod.
func copyPublishedStart(t *testing.T, cand freshStart, after replay.TickView, c v1beta1.ComponentType, target string) {
	t.Helper()
	for _, row := range publishedStartRows(t, after.Replicas[c]) {
		if row.Index != cand.index || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationUpdate || row.Operation.TargetRevision != target {
			continue
		}
		cand.row.Phase, cand.row.Incarnation = row.Phase, row.Incarnation
		cand.row.RunningRevision, cand.row.TargetRevision = row.RunningRevision, row.TargetRevision
		cand.row.Operation = row.Operation.DeepCopy()
		return
	}
	t.Fatalf("tick %d did not publish the admitted %s update at index %d", after.Tick, c, cand.index)
}

func requireStartingPod(t *testing.T, view replay.TickView, c v1beta1.ComponentType, index int32) {
	t.Helper()
	hash := query.RevisionHashFromControllerRevisionName(view.Replicas[c].Status.UpdateRevision)
	count := 0
	for _, pod := range view.Pods[c] {
		i, ok := query.InstanceIdxFromLabels(pod)
		if !ok || i != index || pod.DeletionTimestamp != nil || pod.Labels[query.LabelRevisionHash] != hash {
			continue
		}
		if podreadiness.IsPodReady(pod) {
			t.Fatalf("tick %d: replacement %s is already Ready", view.Tick, pod.Name)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("tick %d: %s %d has %d replacement pods, want one", view.Tick, c, index, count)
	}
}

func publishedStartRows(t *testing.T, ir *v1beta1.InferenceReplica) []v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func targetUpdateRows(t *testing.T, ir *v1beta1.InferenceReplica) []int32 {
	t.Helper()
	var indexes []int32
	for _, row := range publishedStartRows(t, ir) {
		if op := row.Operation; op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.TargetRevision == ir.Status.UpdateRevision {
			indexes = append(indexes, row.Index)
		}
	}
	slices.Sort(indexes)
	return indexes
}

func TestPairingMatrixWritesTheSelectedUpdate(t *testing.T) {
	views := startGateViews(t, "prefill-waits-for-fifth-decode.yaml")
	c := v1beta1.EngineComponent
	for _, tc := range []struct {
		strategy workloadtypes.UpdateStrategyType
		step     string
	}{
		{pairingMatrixSurge, workloadtypes.UpdateStepSurge},
		{pairingMatrixRebuild, workloadtypes.UpdateStepDrain},
		{pairingMatrixPatch, workloadtypes.UpdateStepInPlace},
	} {
		t.Run(string(tc.strategy), func(t *testing.T) {
			view := batchOrderCopyView(views[3])
			ir := view.Replicas[c]
			_, candidates := freshStartCandidates(view, c, ir)
			first := candidates[0]
			first.publishStart(t, view, tc.strategy, ir)
			op := first.row.Operation
			if op == nil || op.Type != v1beta1.InstanceOperationUpdate || op.Step != tc.step || op.TargetRevision != ir.Status.UpdateRevision {
				t.Fatalf("the next request needs step %s on revision %s, got %+v", tc.step, ir.Status.UpdateRevision, op)
			}
		})
	}
}

func TestPairingMatrixCountsTheOpenRebuildAgainstTheBudget(t *testing.T) {
	views := startGateViews(t, "prefill-waits-for-fifth-decode.yaml")
	shape := pairingMatrixWalk{engine: pairingMatrixRebuild, decoder: pairingMatrixRebuild, steps: [2]int32{2, 1}, unavailable: [2]int32{2, 1}}.shape()
	c := v1beta1.EngineComponent
	for _, source := range []string{"workload write", "published operation"} {
		t.Run(source, func(t *testing.T) {
			view := batchOrderCopyView(views[3])
			ir := view.Replicas[c]
			_, candidates := freshStartCandidates(view, c, ir)
			first := candidates[0]
			if source == "workload write" {
				first.publishStart(t, view, shape.strategies[c], ir)
			} else {
				copyPublishedStart(t, first, views[4], c, ir.Status.UpdateRevision)
			}
			gate := coordination.ResolveGateContextWithDefaults(context.Background(), mixedReader(t, view, shape), view.Service, c, shape.defaults)
			limit := intstr.FromInt32(2)
			gate.Group.Pacing.MaxUnavailable = &limit
			allowed, reason := gate.CheckUnavailability(1)
			if allowed || !strings.Contains(reason, "current 1, in-flight 1, would become 3") {
				t.Fatalf("the second request must wait for one of two slots, got allowed=%t reason=%q", allowed, reason)
			}
		})
	}
}

func TestPairingMatrixRefusesAnEarlyStart(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		members      []v1beta1.ComponentType
		gate         v1beta1.RolloutHoldGate
	}{
		{
			name: "decoder still starting", members: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			gate: v1beta1.RolloutHoldGateRatio, reason: "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving)",
		},
		{
			name: "engine group with two slots", members: []v1beta1.ComponentType{v1beta1.EngineComponent},
			gate: v1beta1.RolloutHoldGateBudget, reason: "surge budget 2 exhausted (current 0, in-flight 2, would become 3)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := operationScenario(t, "gen-pairing-surge-starts")
			sc.Initial.Service.Groups[0].Components = tc.members
			// The walk starts prefills 0 and 1 on tick 4. Try starting prefill 2 beside them.
			next := &sc.Timeline[3]
			next.Events = append(next.Events, replay.TimelineEvent{
				ID: "member.surgePodCreated", Args: replay.EventArgs{Component: string(v1beta1.EngineComponent), Index: ptr.To(int32(2))},
			})
			views := operationViews(t, sc)
			checkRefusedPrefill(t, views[2], views[3], []int32{0, 1}, 2, tc.gate, tc.reason)
		})
	}
	t.Run("one prefill already started", func(t *testing.T) {
		views := startGateViews(t, "gen-pairing-surge-one-slot.yaml")
		requireStartingPod(t, views[4], v1beta1.EngineComponent, 0)
		checkRefusedPrefill(t, views[4], views[5], nil, 1, v1beta1.RolloutHoldGateRatio, "batch 2 waits for")
	})
}

func checkRefusedPrefill(t *testing.T, before, proposed replay.TickView, admitted []int32, index int32, gate v1beta1.RolloutHoldGate, reason string) {
	t.Helper()
	c := v1beta1.EngineComponent
	target := before.Replicas[c].Status.UpdateRevision
	if _, found := instancesServingRevision(before.Pods[c], target)[index]; found {
		t.Fatalf("prefill %d already has a replacement before the request", index)
	}
	requireStartingPod(t, proposed, c, index)
	shape := pairingMatrixWalk{engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{3, 1}}.shape()
	answers, starts := pairingMatrixStartPass(t, &strings.Builder{}, before, shape, mixedReader(t, before, shape), c)
	requests := checkPublishedStartAnswers(t, before, proposed, shape, c, answers)
	if !slices.Equal(starts, admitted) {
		t.Fatalf("tick %d admitted prefills %v, want %v", before.Tick, starts, admitted)
	}
	checkUnadmittedStarts(t, before, proposed, c, starts, []int32{index})
	for _, request := range requests {
		if request.SourceIndex == index && !request.Allow && request.Gate == string(gate) && strings.Contains(request.Reason, reason) {
			t.Logf("tick %d refused prefill %d under %s (%s)", before.Tick, index, gate, request.Reason)
			return
		}
	}
	t.Fatalf("tick %d must refuse prefill %d under %s with %q, got %+v", before.Tick, index, gate, reason, requests)
}

func TestInstanceUsesTheGroupsAnswers(t *testing.T) {
	const file = "gen-pairing-surge-starts.yaml"
	views := startGateViews(t, file)
	shape := pairingMatrixWalk{engine: pairingMatrixSurge, decoder: pairingMatrixSurge, steps: [2]int32{3, 1}}.shape()
	for _, c := range pairingSides {
		t.Run(string(c), func(t *testing.T) {
			count := *views[2].Replicas[c].Spec.Replicas
			sc := &instance.Scenario{Initial: instance.Initial{Spec: instance.SpecState{
				Replicas: count, Strategy: string(shape.strategies[c]), MaxSurge: strconv.Itoa(int(shape.steps[c])), MaxUnavailable: "0",
				Image: "registry.example.com/runtime:v1", PairingProtocol: ptr.To("pair-v1"),
			}, Config: instance.ConfigState{GroupMaxSurge: "25%"}}, Timeline: []instance.Tick{{Tick: 1}}}
			for index := range count {
				sc.Initial.Rows = append(sc.Initial.Rows, instance.RowSpec{Index: index, Phase: "Ready", RunningRevision: "current", ReadySince: "0s"})
				sc.Initial.Pods = append(sc.Initial.Pods, instance.PodSpec{Index: index, Ready: true, Serving: true, Routed: true})
			}
			for i := 2; i < len(views)-1; i++ {
				before, after := views[i], views[i+1]
				answers, starts := pairingMatrixStartPass(t, &strings.Builder{}, before, shape, mixedReader(t, before, shape), c)
				checkUnadmittedStarts(t, before, after, c, starts, nil)
				requests := checkPublishedStartAnswers(t, before, after, shape, c, answers)
				sc.Timeline = append(sc.Timeline, instance.Tick{Tick: i, StartConsults: requests})
			}
			sc.Timeline[1].Events = []instance.TimelineEvent{{ID: instance.PairingProtocolEdit, Args: instance.EventArgs{Pairing: &instance.PairingProtocolPatch{}}}}
			_, err := instance.Run(context.Background(), sc, instance.Options{Component: workloadtypes.ComponentType(c), Observer: func(v instance.TickView) {
				want := targetUpdateRows(t, views[v.Tick+1].Replicas[c])
				var got []int32
				for _, row := range v.Rows {
					if row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate {
						got = append(got, row.Index)
					}
				}
				if !slices.Equal(got, want) {
					t.Errorf("pass %d opened %s updates %v, production admitted %v", v.Tick, c, got, want)
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRebuildRequiresItsOwnGateDecision(t *testing.T) {
	const name = "gen-pairing-two-six-recreate-recreate-1-clear-15-15"
	tc := scenarioNamed(t, name)
	row := slices.IndexFunc(pairingMatrixWalks, func(w pairingMatrixWalk) bool { return w.scenario == name })
	if row < 0 {
		t.Fatal("the walk needs a row with the gate settings")
	}
	ticks, _ := recordPairingMatrixWalk(t, tc, pairingMatrixWalks[row].shape())
	isPrefillStart := func(e replay.TimelineEvent) bool {
		return e.ID == replay.RecreateStarted && v1beta1.ComponentType(e.Args.Component) == v1beta1.EngineComponent
	}
	i := slices.IndexFunc(tc.scenario.Timeline, func(step replay.Tick) bool {
		return slices.ContainsFunc(step.Events, isPrefillStart)
	})
	if i < 2 {
		t.Fatal("the walk needs two observations before its first rebuild")
	}
	step := tc.scenario.Timeline[i]
	event := slices.IndexFunc(step.Events, isPrefillStart)
	step.Events = step.Events[event : event+1]
	early := step
	early.Tick--
	if err := matrixRebuildStartError(early, ticks[i-2]); err == nil {
		t.Fatal("a rebuild started one tick before its gate admitted it")
	}
	if err := matrixRebuildStartError(step, ticks[i-1]); err != nil {
		t.Fatal(err)
	}
}

func TestRebuiltPodComesFromTheOpenUpdate(t *testing.T) {
	member := memberInstance{v1beta1.DecoderComponent, 1}
	target := matrixPodBuild{hash: "new", podSet: 2}
	previous := pairingMatrixTick{
		rebuilds: map[memberInstance]matrixPodBuild{member: target},
		sources:  map[memberInstance]map[string]bool{member: {"source": true}},
	}
	for _, tc := range []struct {
		name, pod string
		build     matrixPodBuild
		want      bool
	}{
		{"same source and target", "source", target, true},
		{"extra pod", "another", target, false},
		{"different revision", "source", matrixPodBuild{hash: "old", podSet: 2}, false},
		{"different pod set", "source", matrixPodBuild{hash: "new", podSet: 1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := pairingMatrixTick{podBuild: map[string]matrixPodBuild{tc.pod: tc.build}}
			if got := previous.expectsRebuiltPod(next, member, tc.pod); got != tc.want {
				t.Fatalf("the open update accounts for pod %s: got %t, want %t", tc.pod, got, tc.want)
			}
		})
	}
}
