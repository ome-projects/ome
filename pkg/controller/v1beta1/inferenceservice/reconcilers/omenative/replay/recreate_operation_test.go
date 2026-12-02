package replay

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRecreateUsesTheReplicasReadyTimeout(t *testing.T) {
	ctx := context.Background()
	s, err := Parse([]byte(recreateWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range s.Timeline {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	m := d.members[v1beta1.EngineComponent]
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		t.Fatal(err)
	}
	timeout := 37 * time.Second
	ir.Spec.Lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: timeout}
	row := m.row(0)
	if err := d.startRecreate(ctx, ir, m, row, m.target, podDrainDelays{}); err != nil {
		t.Fatal(err)
	}
	deadline := metav1.NewTime(d.clock.Now().Add(timeout))
	if !row.recreate.Deadline.Equal(&deadline) {
		t.Errorf("the replica allows %s to become Ready: got deadline %s, want %s", timeout, row.recreate.Deadline, deadline)
	}
}

func TestRecreateWaitReasonBelongsToThePodThatWaits(t *testing.T) {
	waiting := "member.surgePodCreated: {component: engine, index: 0, waiting: ImagePullBackOff}"
	walk := withRecreateTicks(recreateWalk, []string{oldEngineGone, waiting}, []string{revertEngine}, nil)
	views := recreateViews(t, walk)
	first, next := engineRow(t, views[2], 0), engineRow(t, views[4], 0)
	if first.Operation == nil || first.Operation.Waiting != "ImagePullBackOff" {
		t.Fatalf("the first replacement should report its image pull failure: %+v", first.Operation)
	}
	if next.Incarnation != first.Incarnation+1 || next.Operation == nil || next.Operation.Waiting != "" {
		t.Errorf("the next rebuild should start without a wait reason: %+v", next.Operation)
	}
}

func TestRecreateClosesWhenTheRebuiltRowServes(t *testing.T) {
	start := "member.recreateStarted: {component: engine, index: 1}"
	for _, tc := range []struct {
		name   string
		finish []string
	}{
		{"converged", []string{"ir.converged: {component: engine}"}},
		{"straggling", []string{"ir.straggling: {component: engine, trailing: 1}"}},
		{"capacity reached", []string{"capacity.reached: {component: engine}"}},
		{"old pods gone", []string{oldEngineGone, newEnginePod, engineReady, finishEngine}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.ReplaceAll(withRecreateTicks(recreateWalk, []string{start}, tc.finish), "index: 0", "index: 1")
			done := lastTick(t, walk)
			row := engineRow(t, done, 1)
			requirePodSet(t, done, nextEnginePod, 2)
			if row.Incarnation != 2 || row.Operation != nil || row.Phase != v1beta1.OMENativeInstanceReady ||
				row.RunningRevision != done.Replicas[v1beta1.EngineComponent].Status.UpdateRevision {
				t.Fatalf("the rebuilt row should be Ready on the target revision: %+v", row)
			}
			_, err := runWalk(t, walk+"  - tick: 5\n    events:\n      - "+start+"\n", nil)
			if err == nil || !strings.Contains(err.Error(), "already runs") {
				t.Errorf("starting the completed rebuild again returned %v", err)
			}
		})
	}
}

func TestRecreateFailureAllowsANewAttempt(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{recreateStart, oldEngineGone},
		[]string{"member.failed: {component: engine, index: 0, reason: DeadlineExceeded}"}, []string{recreateStart})
	views := recreateViews(t, walk)
	failed, next := engineRow(t, views[3], 0), engineRow(t, views[4], 0)
	if failed.Phase != v1beta1.OMENativeInstanceFailed || failed.Operation != nil ||
		next.Incarnation != 3 || next.Operation == nil || next.Operation.Step != types.UpdateStepDrain {
		t.Errorf("the failed second set must leave room for a third: failed %+v, next %+v", failed, next)
	}
}

func TestSurgeAfterRecreateKeepsThePodSetNumber(t *testing.T) {
	walk := withRecreateTicks(recreateWalk, []string{oldEngineGone, newEnginePod, engineReady, finishEngine},
		[]string{"spec.strategy: {component: engine, strategy: SurgeThenDrain}"},
		[]string{"spec.revision[new]: {component: engine, image: registry.example.com/runtime:v3}"}, []string{newEnginePod})
	view := lastTick(t, walk)
	requirePodSet(t, view, firstEnginePod, 2)
	requirePodSet(t, view, "svc-a-engine-0-default-1", 2)
	row := engineRow(t, view, 0)
	if row.Incarnation != 2 || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge || row.PodCount != 2 {
		t.Errorf("the surge should add a pod beside the rebuilt pod in set 2: %+v", row)
	}
}

func TestRecreateWithAFailedSurgeReplacement(t *testing.T) {
	failed := []string{
		"member.failed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}",
		"member.failed: {component: engine, index: 2, reason: DeadlineExceeded, unrecorded: true}",
		"spec.strategy: {component: engine, strategy: RecreatePod}",
	}
	start := []string{recreateStart, oldEngineGone}
	giveUp := "member.surgeFailed: {component: engine, index: 0, reason: DeadlineExceeded, unrecorded: true}"
	t.Run("replacement leaves before the source starts", func(t *testing.T) {
		view := lastTick(t, withRecreateTicks(failedGangSurgeWalk, failed, start, []string{giveUp}))
		row := engineRow(t, view, 0)
		if row.Phase != v1beta1.OMENativeInstanceUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain ||
			row.Incarnation != 2 || row.PodCount != 0 || len(recreateRows(t, view.Replicas[v1beta1.EngineComponent])) != 2 {
			t.Errorf("removing the failed extra row must leave the source draining with zero pods: %+v", row)
		}
	})
	t.Run("source serves before the replacement leaves", func(t *testing.T) {
		views := recreateViews(t, withRecreateTicks(failedGangSurgeWalk, failed, start, []string{newEnginePod, engineReady, finishEngine}, []string{giveUp}))
		view := views[4]
		source, extra := engineRow(t, view, 0), engineRow(t, view, 2)
		if source.Phase != v1beta1.OMENativeInstanceReady || source.ServingPodCount != 1 || source.Operation != nil ||
			extra.Phase != v1beta1.OMENativeInstanceFailed || extra.ServingPodCount != 0 {
			t.Errorf("the rebuilt source should serve while the failed extra row stays separate: source %+v, extra %+v", source, extra)
		}
		if done := engineRow(t, views[5], 0); !source.ReadySince.Equal(done.ReadySince) ||
			len(recreateRows(t, views[5].Replicas[v1beta1.EngineComponent])) != 2 {
			t.Error("removing the failed extra row should keep the source's Ready time")
		}
	})
}
