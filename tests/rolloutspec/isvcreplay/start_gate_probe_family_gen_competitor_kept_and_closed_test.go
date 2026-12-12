package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A gang can leave service after a replica pass admits its update on the requested revision.
func TestKeptCompetitorStartGateProbe(t *testing.T) {
	for _, row := range serviceBudgetsGenCompetitorKeptAndClosed {
		t.Run(row.name, func(t *testing.T) {
			parallelRow(t)
			tc := scenarioNamed(t, row.name)
			checkKeptService(t, tc)
		})
	}
}

type keptServiceWatch struct {
	previous map[int32]bool
	record   strings.Builder
	width    int32
	blocked  int32
	began    time.Time
	starts   int
}

func checkKeptService(t *testing.T, tc loaded) {
	t.Helper()
	engine := tc.scenario.Initial.Service.Components["engine"]
	w := keptServiceWatch{width: 1 + engine.Workers, blocked: -1}
	switch {
	case strings.Contains(tc.name, "-first-held-"):
		w.blocked = 0
	case strings.Contains(tc.name, "-second-held-"):
		w.blocked = 1
	}
	observe := func(v replay.TickView) {
		w.observeStarts(t, tc.scenario.Timeline[v.Tick-1].Events, v)
		w.previous = recordKeptServiceStarts(t, &w.record, v, engine.UpdateStrategy.Type)
		if !w.began.IsZero() {
			w.checkWait(t, v)
		}
		if v.Tick == len(tc.scenario.Timeline) {
			w.checkEnd(t, v)
		}
	}
	trace, err := replay.Run(t.Context(), tc.scenario, replay.Options{ObserveReplicaUpdates: true, Observer: observe})
	if err != nil {
		t.Fatal(err)
	}
	golden, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatal(err)
	}
	if trace != string(golden) {
		t.Fatal("observing the replica changed the recorded trace")
	}
	assertGateRecord(t, tc.name, filepath.Join("golden", tc.name+".gates"), w.record.String())
}

func (w *keptServiceWatch) observeStarts(t *testing.T, events []replay.TimelineEvent, v replay.TickView) {
	t.Helper()
	for _, event := range events {
		if event.ID != "member.capacityLost" && event.ID != "member.surgePodCreated" {
			continue
		}
		if event.Args.Index == nil || event.Args.Component != string(v1beta1.EngineComponent) {
			t.Fatalf("tick %d: %s must name an engine gang", v.Tick, event.Key())
		}
		if !w.previous[*event.Args.Index] {
			t.Fatalf("tick %d: the replica did not admit %s for gang %d on tick %d", v.Tick, event.Key(), *event.Args.Index, v.Tick-1)
		}
		if event.ID == "member.surgePodCreated" {
			index := *event.Args.Index
			delete(w.previous, index)
			w.starts++
			if index == w.blocked && event.Args.Waiting == "Unschedulable" {
				w.began = v.Now
			}
		}
	}
}

func (w *keptServiceWatch) checkEnd(t *testing.T, v replay.TickView) {
	t.Helper()
	want := 2
	if w.blocked >= 0 {
		want = int(w.blocked) + 1
		if w.began.IsZero() || v.Now.Sub(w.began) < 110*time.Second {
			t.Errorf("tick %d: the wait must last 110 seconds, began %v, ended %v", v.Tick, w.began, v.Now)
		}
	}
	if w.starts != want {
		t.Errorf("tick %d: %d replacement starts, want %d", v.Tick, w.starts, want)
	}
}

// A rebuild starts on a Ready gang when the replica opens its drain on the published target.
func recordKeptServiceStarts(t *testing.T, out *strings.Builder, view replay.TickView, strategy v1beta1.UpdateStrategyType) map[int32]bool {
	t.Helper()
	ir := view.Replicas[v1beta1.EngineComponent]
	opens := map[int32]bool{}
	for _, next := range view.NextReplicaRows[v1beta1.EngineComponent] {
		op := next.Operation
		if op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.Step == workloadtypes.UpdateStepDrain && op.TargetRevision == ir.Status.UpdateRevision {
			opens[next.Index] = true
		}
	}
	kind := "recreate-start"
	if strategy == v1beta1.UpdateStrategyInPlaceIfPossible {
		kind = "surge-start"
	}
	fmt.Fprintf(out, "tick=%d now=t+%s\n", view.Tick, view.Now.Sub(replay.DefaultOptions().Start))
	fmt.Fprintf(out, "tick=%d engine pods %s\n", view.Tick, podsByVersion(view.Pods[v1beta1.EngineComponent]))
	fmt.Fprintf(out, "tick=%d engine replica current=%s update=%s replicas=%d ready=%d serving=%d updated=%d\n", view.Tick,
		query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision),
		ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.UpdatedReplicas)
	fmt.Fprintf(out, "tick=%d group %s\n", view.Tick, groupSummary(view.Service))
	target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
	reads := probeReader(t, view, keptCompetitorGateShape)
	for _, row := range publishedStartRows(t, ir) {
		askKeptCompetitorStarts(out, reads, view, target, row.Index, row.RunningRevision, kind)
		opens[row.Index] = opens[row.Index] && row.Phase == v1beta1.OMENativeInstanceReady && row.Operation == nil && row.RunningRevision != ir.Status.UpdateRevision
		decision := "deny"
		if opens[row.Index] {
			decision = "allow"
		}
		fmt.Fprintf(out, "tick=%d gate engine %s instance=%d pods-already-out=0 %s reason=%q\n", view.Tick, kind, row.Index, decision, "")
	}
	return opens
}

func (w *keptServiceWatch) checkWait(t *testing.T, v replay.TickView) {
	t.Helper()
	ir := v.Replicas[v1beta1.EngineComponent]
	if ir.Status.ReadyReplicas != 1 || ir.Status.UpdatedReplicas != w.blocked || ir.Status.CurrentRevision == ir.Status.UpdateRevision {
		t.Errorf("tick %d: %d ready, %d updated, current %q, target %q", v.Tick, ir.Status.ReadyReplicas, ir.Status.UpdatedReplicas, ir.Status.CurrentRevision, ir.Status.UpdateRevision)
	}
	byIndex := query.BucketPodsByInstanceIdx(v.Pods[v1beta1.EngineComponent])
	for _, row := range publishedStartRows(t, ir) {
		if int32(len(byIndex[row.Index])) != w.width {
			t.Errorf("tick %d: gang %d has %d pods, want %d", v.Tick, row.Index, len(byIndex[row.Index]), w.width)
		}
		revision := ir.Status.UpdateRevision
		if row.Index != w.blocked && w.blocked == 0 {
			revision = ir.Status.CurrentRevision
		}
		for _, pod := range byIndex[row.Index] {
			checkKeptPodPlacement(t, v.Tick, pod, row.Index == w.blocked)
			if pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(revision) || podreadiness.ReadyAndServing(pod) != (row.Index != w.blocked) {
				t.Errorf("tick %d: pod %s has the wrong version or serving state for gang %d", v.Tick, pod.Name, row.Index)
			}
		}
		if row.Index == w.blocked && (row.Operation == nil || row.Operation.Waiting != "Unschedulable") {
			t.Errorf("tick %d: engine %d must still report Unschedulable, got %+v", v.Tick, w.blocked, row.Operation)
		}
	}
}

var keptCompetitorGateShape = probeShape{
	strategy: workloadtypes.UpdateStrategyRecreatePod,
	budgets:  map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1},
	declared: true,
	start:    "recreate-start",
	already:  "pods-already-out",
}

func askKeptCompetitorStarts(b *strings.Builder, reads client.Reader, view replay.TickView, target *appsv1.ControllerRevision, index int32, running, start string) {
	for inFlight := int32(0); inFlight <= keptCompetitorGateShape.budgets[v1beta1.EngineComponent]; inFlight++ {
		rec := record.NewFakeRecorder(8)
		allowed, gate, reason := coordination.EvaluateUpdateGate(context.Background(), reads, view.Service, v1beta1.EngineComponent,
			running, target, rec, keptCompetitorGateShape.defaults, workloadtypes.UpdateStrategyRecreatePod, 0, inFlight)
		event := ""
		select {
		case event = <-rec.Events:
		default:
		}
		outcome := "allow"
		if !allowed {
			outcome = "deny gate=" + string(gate)
		}
		line := fmt.Sprintf("tick=%d group-gate engine %s instance=%d pods-already-out=%d %s reason=%q", view.Tick, start, index, inFlight, outcome, reason)
		if event != "" {
			line += fmt.Sprintf(" event=%q", event)
		}
		fmt.Fprintln(b, line)
	}
}

func checkKeptPodPlacement(t *testing.T, tick int, pod *corev1.Pod, waiting bool) {
	t.Helper()
	_, _, refused := workloadtypes.PodUnschedulable(pod)
	if (pod.Spec.NodeName == "") != waiting || refused != waiting {
		t.Errorf("tick %d: pod %s has node %q, scheduler refusal %t, expected wait %t", tick, pod.Name, pod.Spec.NodeName, refused, waiting)
	}
}
