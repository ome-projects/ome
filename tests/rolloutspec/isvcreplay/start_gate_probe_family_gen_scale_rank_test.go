package isvcreplay_test

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestGenScaleRankStartGateProbe(t *testing.T) {
	for _, walk := range []struct {
		name     string
		attempts int32
	}{
		{"gen-scale-rank-three-engines-no-group-recreate-imagepull-first-attempt-failed-readiness-lost-scaled-down-to-two", 1},
		{"gen-scale-rank-three-engines-no-group-recreate-imagepull-held-readiness-lost-scaled-down-to-two", 3},
	} {
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			checkGenScaleRankStarts(t, scenarioNamed(t, walk.name), walk.attempts)
		})
	}
}

type genScaleRankGateWatch struct {
	record           strings.Builder
	admitted         map[int32]bool
	deletes          map[k8stypes.UID]*corev1.Pod
	previousPod      *corev1.Pod
	previousSize     int32
	starts, failures int32
	failedPods       map[k8stypes.UID]bool
}

func checkGenScaleRankStarts(t *testing.T, tc loaded, attempts int32) {
	t.Helper()
	w := genScaleRankGateWatch{deletes: map[k8stypes.UID]*corev1.Pod{}, failedPods: map[k8stypes.UID]bool{}}
	observe := func(v replay.TickView) {
		w.checkTick(t, tc.scenario.Timeline[v.Tick-1].Events, v)
		if v.Tick == len(tc.scenario.Timeline) {
			w.checkSurvivingRows(t, v, attempts)
		}
	}
	trace, err := replay.Run(t.Context(), tc.scenario, replay.Options{ObserveReplicaPodDeletes: true, Observer: observe})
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

func (w *genScaleRankGateWatch) checkTick(t *testing.T, events []replay.TimelineEvent, v replay.TickView) {
	t.Helper()
	ir := v.Replicas[v1beta1.EngineComponent]
	rows := publishedStartRows(t, ir)
	if len(rows) < 3 && w.previousSize != 2 {
		t.Fatalf("tick %d: the replica removed an engine before it received the request for two", v.Tick)
	}
	byIndex := query.BucketPodsByInstanceIdx(v.Pods[v1beta1.EngineComponent])
	for _, e := range events {
		switch e.ID {
		case "member.recreateStarted":
			if e.Args.Index == nil || *e.Args.Index != 0 || !w.admitted[0] || w.starts != w.failures {
				t.Fatalf("tick %d: engine 0 needs an admitted rebuild after its preceding attempt ends", v.Tick)
			}
			w.starts++
			delete(w.admitted, 0)
		case "member.surgePodCreated":
			if e.Args.Index == nil || *e.Args.Index != 0 || w.starts != w.failures+1 {
				t.Fatalf("tick %d: a replacement pod needs an admitted rebuild of engine 0", v.Tick)
			}
		case "member.capacityLost":
			if e.Args.Gone && (e.Args.Index == nil || *e.Args.Index != 0 || w.previousPod == nil || w.deletes[w.previousPod.UID] == nil) {
				t.Fatalf("tick %d: a pod disappeared before the replica requested its deletion", v.Tick)
			}
		case "member.failed":
			w.checkFailedPod(t, v.Tick, ir, byIndex[0])
		}
	}
	w.admitted = recordGenScaleRankGate(&w.record, v, rows)
	maps.Copy(w.deletes, v.NextReplicaPodDeletes)
	w.previousPod = nil
	if len(byIndex[0]) == 1 {
		w.previousPod = byIndex[0][0]
	}
	if ir.Spec.Replicas == nil {
		t.Fatal("the engine replica has no requested count")
	}
	w.previousSize = *ir.Spec.Replicas
}

func (w *genScaleRankGateWatch) checkFailedPod(t *testing.T, tick int, ir *v1beta1.InferenceReplica, pods []*corev1.Pod) {
	t.Helper()
	if w.starts != w.failures+1 || len(pods) != 1 {
		t.Fatalf("tick %d: the failure needs one new build of engine 0 and its pod", tick)
	}
	p := pods[0]
	if p.UID == "" || w.failedPods[p.UID] || !query.RevisionFromName(ir.Status.UpdateRevision).Same(query.RevisionFromPod(p)) {
		t.Fatalf("tick %d: each failure must name a different pod on the requested revision", tick)
	}
	if len(p.Status.ContainerStatuses) != 1 {
		t.Fatalf("tick %d: the replacement needs one container", tick)
	}
	wait := p.Status.ContainerStatuses[0].State.Waiting
	if wait == nil || wait.Reason != "ImagePullBackOff" {
		t.Fatalf("tick %d: the replacement must be waiting for its image", tick)
	}
	w.failedPods[p.UID] = true
	w.failures++
	checkScaleRankRetry(t, ir, w.failures)
}

func checkScaleRankRetry(t *testing.T, ir *v1beta1.InferenceReplica, attempts int32) {
	t.Helper()
	state := v1beta1.RetryBlockBackoff
	if attempts == 3 {
		state = v1beta1.RetryBlockHeld
	}
	for _, b := range ir.Status.RetryBlocks {
		if b.TargetRevision == ir.Status.UpdateRevision && b.AttemptsStarted == attempts && b.State == state {
			return
		}
	}
	t.Fatalf("the requested revision needs %d failed attempts in %s, got %+v", attempts, state, ir.Status.RetryBlocks)
}

func (w *genScaleRankGateWatch) checkSurvivingRows(t *testing.T, v replay.TickView, attempts int32) {
	t.Helper()
	ir := v.Replicas[v1beta1.EngineComponent]
	rows := publishedStartRows(t, ir)
	if w.starts != attempts || w.failures != attempts || len(rows) != 2 || len(v.Pods[v1beta1.EngineComponent]) != 2 {
		t.Fatalf("tick %d: got %d starts, %d failures and %d rows for %d requested attempts and two survivors", v.Tick, w.starts, w.failures, len(rows), attempts)
	}
	serving := map[int32]int32{1: 1, 2: 0}
	for _, row := range rows {
		want, ok := serving[row.Index]
		if !ok || row.ServingPodCount != want || row.PodCount != 1 || row.RunningRevision != ir.Status.CurrentRevision {
			t.Fatalf("tick %d: unexpected surviving engine row %+v", v.Tick, row)
		}
		delete(serving, row.Index)
	}
	if ir.Status.CurrentRevision == ir.Status.UpdateRevision {
		t.Fatal("the failed image is reported as serving")
	}
	checkScaleRankRetry(t, ir, attempts)
}

// A new rebuild needs a drain decision for a Ready engine or a failed engine whose retry is due.
func recordGenScaleRankGate(out *strings.Builder, v replay.TickView, rows []v1beta1.OMENativeInstanceStatus) map[int32]bool {
	target := v.Replicas[v1beta1.EngineComponent].Status.UpdateRevision
	opens := map[int32]bool{}
	for _, next := range v.NextReplicaRows[v1beta1.EngineComponent] {
		op := next.Operation
		opens[next.Index] = op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.Step == workloadtypes.UpdateStepDrain && op.TargetRevision == target
	}
	for _, row := range rows {
		canStart := row.Phase == v1beta1.OMENativeInstanceReady || row.Phase == v1beta1.OMENativeInstanceFailed
		opens[row.Index] = canStart && row.Operation == nil && row.RunningRevision != target && opens[row.Index]
		decision := "deny"
		if opens[row.Index] {
			decision = "allow"
		}
		fmt.Fprintf(out, "tick=%d gate engine recreate-start instance=%d pods-already-out=0 %s reason=%q\n", v.Tick, row.Index, decision, "")
	}
	return opens
}
