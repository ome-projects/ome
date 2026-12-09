package replay_test

import (
	"os"
	"testing"

	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestInPlaceCorrectionKeepsTheServingPods(t *testing.T) {
	var first, last replay.TickView
	labels := newLabelWatch()
	deleting := map[string]bool{}
	observeWalk(t, "in-place-correction-after-two-extra-pods-fail-readiness", func(view replay.TickView) {
		if view.Tick == 1 {
			first = view
		}
		last = view
		labels.observe(view)
		for _, pods := range view.Pods {
			for _, pod := range pods {
				if pod.DeletionTimestamp != nil {
					deleting[pod.Name] = true
				}
			}
		}
	})
	if findings := labels.read.says(); len(findings) > 0 {
		t.Error(findings[0])
	}
	if len(deleting) != 2 {
		t.Fatalf("OME requested deletion of %d pods, want both failed extras", len(deleting))
	}
	if len(last.Rows) != int(last.Spec.Replicas) || len(last.Holds) != 0 {
		t.Fatalf("the rollout ended with %d of %d Instances and %d holds", len(last.Rows), last.Spec.Replicas, len(last.Holds))
	}
	for _, row := range last.Rows {
		if row.Phase != types.InstancePhaseReady || row.Operation != nil || row.RunningRevision != last.RollTarget {
			t.Fatalf("Instance %d has phase %s and revision %s, want a finished update to %s", row.Index, row.Phase, row.RunningRevision, last.RollTarget)
		}
		pods, original := last.Pods[row.Index], first.Pods[row.Index]
		if len(original) != 1 || len(pods) != 1 || pods[0].UID != original[0].UID {
			t.Fatalf("Instance %d has %d pods, want only its original serving pod", row.Index, len(pods))
		}
		pod := pods[0]
		if !query.RevisionFromPod(pod).Same(query.RevisionFromName(last.RollTarget)) || !podreadiness.ReadyAndServing(pod) || last.Routed[pod.Name] == "" {
			t.Fatalf("Instance %d has no original pod serving the corrected revision", row.Index)
		}
	}
	t.Logf("OME removed %d failed extra pods and finished with %d original pods serving the corrected revision", len(deleting), len(last.Rows))
}

func correctionAfterAdmissionOutage(t *testing.T) *replay.Scenario {
	t.Helper()
	data, err := os.ReadFile("scenarios/in-place-correction-after-two-extra-pods-fail-readiness.yaml")
	if err != nil {
		t.Fatal(err)
	}
	walk, err := replay.Parse(data, replay.Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	walk.Timeline = walk.Timeline[:6]
	correction := &walk.Timeline[5]
	correction.Events = append(correction.Events, replay.TimelineEvent{
		ID: "api.admissionUnavailable", Args: replay.EventArgs{Verb: "delete", Resource: "pods"},
	})
	walk.Timeline = append(walk.Timeline, replay.Tick{
		Tick: 7, Events: []replay.TimelineEvent{{ID: "api.admissionRestored"}},
	})
	return walk
}

func TestInPlaceCorrectionWaitsForDeleteAdmission(t *testing.T) {
	walk := correctionAfterAdmissionOutage(t)
	var refused, recovered replay.TickView
	trace, err := replay.Run(t.Context(), walk, replay.Options{Observer: func(view replay.TickView) {
		switch view.Tick {
		case 6:
			refused = view
		case 7:
			recovered = view
		}
	}})
	if err != nil {
		t.Fatalf("run the correction while admission is unavailable: %v\n%s", err, trace)
	}
	waiting := map[int32]bool{}
	for _, row := range refused.Rows {
		if types.OperationWaitingOn(row.Operation, types.RejectionReasonAdmissionUnavailable) && row.Operation.Deadline.IsZero() {
			waiting[row.Index] = true
		}
	}
	var resumed, terminating int
	for _, row := range recovered.Rows {
		if types.OperationWaitingOn(row.Operation, types.RejectionReasonAdmissionUnavailable) {
			t.Errorf("Instance %d still waits for the webhook that accepted the delete", row.Index)
		}
		if waiting[row.Index] && row.Operation != nil && row.Operation.Deadline.After(recovered.Now) {
			resumed++
		}
	}
	for _, pods := range recovered.Pods {
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil {
				terminating++
			}
		}
	}
	t.Logf("%d deadlines paused, %d resumed and %d pods started terminating", len(waiting), resumed, terminating)
	if len(waiting) != 2 || resumed != 2 || terminating != 2 {
		t.Fatalf("both updates must resume and both extra pods must start terminating after admission recovers\n%s", trace)
	}
}

func correctionAfterDeleteStatusConflict(t *testing.T, onRetry ...replay.TimelineEvent) (replay.TickView, replay.TickView, string) {
	t.Helper()
	walk := correctionAfterAdmissionOutage(t)
	// Kubernetes accepts the first delete before the controller can save the end of its admission wait.
	recovery := &walk.Timeline[6]
	recovery.Events = append(recovery.Events, replay.TimelineEvent{
		ID: "api.conflict", Args: replay.EventArgs{Write: 5, Count: retry.DefaultRetry.Steps},
	})
	walk.Timeline = append(walk.Timeline, replay.Tick{
		Tick: 8, Events: append([]replay.TimelineEvent{{ID: "clock.advance", Args: replay.EventArgs{Duration: "1s"}}}, onRetry...),
	})
	var refused, retried replay.TickView
	trace, err := replay.Run(t.Context(), walk, replay.Options{Observer: func(view replay.TickView) {
		switch view.Tick {
		case 7:
			refused = view
		case 8:
			retried = view
		}
	}})
	if err != nil {
		t.Fatalf("run the correction across a refused status update: %v\n%s", err, trace)
	}
	op := refused.Rows[0].Operation
	if !types.OperationWaitingOn(op, types.RejectionReasonAdmissionUnavailable) || !op.Deadline.IsZero() {
		t.Fatalf("the refused status write must leave instance 0 waiting on admission\n%s", trace)
	}
	return refused, retried, trace
}

func TestInPlaceCorrectionRestoresDeadlineAfterDeleteStatusConflict(t *testing.T) {
	refused, retried, trace := correctionAfterDeleteStatusConflict(t)
	for _, view := range []replay.TickView{refused, retried} {
		terminating := 0
		for _, pod := range view.Pods[0] {
			if pod.DeletionTimestamp != nil {
				terminating++
			}
		}
		if terminating != 1 {
			t.Fatalf("pass %d has %d terminating pods for instance 0, want one accepted deletion\n%s", view.Tick, terminating, trace)
		}
		operation := view.Rows[0].Operation
		if operation == nil {
			t.Fatalf("instance 0 must still be updating while its extra pod terminates\n%s", trace)
		}
		t.Logf("pass %d, instance 0 has one terminating pod, admission wait=%t, deadline set=%t",
			view.Tick, types.OperationWaitingOn(operation, types.RejectionReasonAdmissionUnavailable), !operation.Deadline.IsZero())
	}
	op := retried.Rows[0].Operation
	if op == nil || types.OperationWaitingOn(op, types.RejectionReasonAdmissionUnavailable) || !op.Deadline.After(retried.Now) {
		t.Fatalf("the next pass left the deadline paused after Kubernetes accepted the delete\n%s", trace)
	}
}

func TestInPlaceCorrectionRestoresDeadlineWhileOriginalDrains(t *testing.T) {
	refused, retried, trace := correctionAfterDeleteStatusConflict(t,
		replay.TimelineEvent{ID: "pod.deleted", Variant: "source", Args: replay.EventArgs{Pod: &replay.PodRef{Index: 0, Ordinal: 1}}},
		replay.TimelineEvent{ID: "api.admissionUnavailable", Args: replay.EventArgs{Verb: "delete", Resource: "pods"}},
	)
	remaining := retried.Pods[0]
	if len(remaining) != 1 || retried.Routed[remaining[0].Name] == "" || podreadiness.IsServing(remaining[0]) {
		t.Fatalf("the original pod must still have a Service endpoint after OME marks it out of rotation\n%s", trace)
	}
	var original, deleted bool
	for _, pod := range refused.Pods[0] {
		if pod.UID == remaining[0].UID {
			original = pod.DeletionTimestamp == nil
		} else {
			deleted = pod.DeletionTimestamp != nil
		}
	}
	if len(refused.Pods[0]) != 2 || !original || !deleted {
		t.Fatalf("Kubernetes must accept the extra pod's deletion and keep the original\n%s", trace)
	}
	op := retried.Rows[0].Operation
	if op == nil || types.OperationWaitingOn(op, types.RejectionReasonAdmissionUnavailable) || !op.Deadline.After(retried.Now) {
		t.Fatalf("the original pod must have a deadline while its endpoint drains\n%s", trace)
	}
	peer := retried.Rows[1].Operation
	if !types.OperationWaitingOn(peer, types.RejectionReasonAdmissionUnavailable) || !peer.Deadline.IsZero() {
		t.Fatalf("the second delete still needs admission and must keep its deadline paused\n%s", trace)
	}
}
