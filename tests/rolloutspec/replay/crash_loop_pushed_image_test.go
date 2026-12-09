package replay_test

import (
	"context"
	"slices"
	"testing"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/runner"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The kubelet can report a failure of the pushed image only after OME put that image on its pod.
func TestCrashingRunnerUsesTheImageOMEPatched(t *testing.T) {
	const before = "four-instances-in-place-pushed-crash-at-start-then-fixed-"
	walks := map[string]bool{before + "policy-none": false, before + "recreate-on-restart": false}
	for _, tc := range loadScenarios(t) {
		if _, wanted := walks[tc.name]; wanted {
			walks[tc.name] = true
			t.Run(tc.name, func(t *testing.T) { checkCrashedRunner(t, tc.scenario) })
		}
	}
	for name, found := range walks {
		if !found {
			t.Errorf("missing walk %s", name)
		}
	}
}

func checkCrashedRunner(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var first, previous replay.TickView
	var broken string
	var held bool
	observe := func(view replay.TickView) {
		if view.Tick == 1 {
			first = view
		}
		for _, event := range scenario.Timeline[view.Tick-1].Events {
			switch event.ID {
			case "pod.waiting":
				if event.Variant != constants.StateReasonCrashLoopBackOff {
					continue
				}
				broken = previous.RollTarget
				checkPodBeforeCrash(t, view.Tick, previous, first, event.Args.Pod.Index)
				checkFailedStart(t, view, event.Args.Pod.Index)
			case "endpoint.rotationIn", "endpoint.rotationOut":
				checkRotationAfterGate(t, view.Tick, previous, event)
			case "pod.deleted", "pod.scheduled":
				checkReplacementOrder(t, view.Tick, previous, event)
			}
		}
		if broken != "" {
			retryHeld := checkPushedRetry(t, previous, view, broken)
			held = held || (retryHeld && explainsHold(previous.Holds, broken))
		}
		previous = view
	}
	if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	if !held || broken == previous.RollTarget {
		t.Errorf("want a hold on the failing revision followed by a fixed revision, got held=%t failed=%s final=%s", held, broken, previous.RollTarget)
	}
	final := previous.Revisions[query.RevisionFromName(previous.RollTarget).Hash()]
	if image := final.Images[scenario.Initial.Spec.ContainerName]; image != scenario.Initial.Spec.Image {
		t.Errorf("final runner image %q, want the original runtime image %q", image, scenario.Initial.Spec.Image)
	}
	for _, row := range previous.Rows {
		if row.RunningRevision != previous.RollTarget {
			t.Errorf("Instance %d runs %s after the fix, want %s", row.Index, row.RunningRevision, previous.RollTarget)
		}
	}
}

func explainsHold(holds []types.RolloutHold, revision string) bool {
	return slices.ContainsFunc(holds, func(hold types.RolloutHold) bool {
		return hold.Gate == types.RolloutHoldGateHeld && hold.Target == revision && hold.Reason != ""
	})
}

func checkFailedStart(t *testing.T, view replay.TickView, index int32) {
	t.Helper()
	for _, pod := range view.Pods[index] {
		for _, cs := range pod.Status.ContainerStatuses {
			last := cs.LastTerminationState.Terminated
			if cs.State.Waiting != nil && cs.State.Waiting.Reason == constants.StateReasonCrashLoopBackOff && last != nil && last.Reason == runner.StartError {
				return
			}
		}
	}
	t.Errorf("tick %d has no runner in backoff from a failed start on Instance %d", view.Tick, index)
}

func checkRotationAfterGate(t *testing.T, tick int, previous replay.TickView, event replay.TimelineEvent) {
	t.Helper()
	index := event.Args.Pod.Index
	pods := previous.Pods[index]
	if len(pods) != 1 || podreadiness.IsServing(pods[0]) != (event.ID == "endpoint.rotationIn") {
		t.Errorf("tick %d stages %s for Instance %d before OME set its serving gate", tick, event.ID, index)
	}
}

// A second attempt needs the retry time OME published. A fixed template must never create the rejected pod again.
func checkPushedRetry(t *testing.T, previous, view replay.TickView, broken string) bool {
	t.Helper()
	for _, write := range view.PodWrites {
		if write.Verb == "create" && query.RevisionFromPod(write.Pod).Same(query.RevisionFromName(broken)) && view.RollTarget != broken {
			t.Errorf("tick %d creates %s on the failed revision after the fix", view.Tick, write.Pod.Name)
		}
	}
	for _, block := range previous.RetryBlocks {
		if block.TargetRevision != broken {
			continue
		}
		for _, commit := range view.Commits {
			if startsTryOn(commit, broken) && (block.State == types.RetryBlockHeld || block.NextRetryAt == nil || view.Now.Before(block.NextRetryAt.Time)) {
				t.Errorf("tick %d starts another attempt on %s before its retry is due", view.Tick, broken)
			}
		}
		return block.State == types.RetryBlockHeld
	}
	return false
}

func startsTryOn(commit replay.RowCommit, revision string) bool {
	if commit.Outcome != replay.PreconditionOK || commit.After == nil || commit.After.Operation == nil || commit.After.Operation.TargetRevision != revision {
		return false
	}
	return commit.Before == nil || commit.Before.Operation == nil || commit.Before.Operation.ID != commit.After.Operation.ID
}

func checkPodBeforeCrash(t *testing.T, tick int, previous, first replay.TickView, index int32) {
	t.Helper()
	pods := previous.Pods[index]
	if len(pods) != 1 {
		t.Errorf("tick %d reports a crash on Instance %d after OME left it with %d pods", tick, index, len(pods))
		return
	}
	pod := pods[0]
	if len(first.Pods[index]) != 1 || len(first.Pods[index][0].Spec.Containers) != 1 {
		t.Fatalf("Instance %d must start with one pod running one container", index)
	}
	original := first.Pods[index][0]
	want := query.RevisionFromName(previous.RollTarget)
	if len(pod.Spec.Containers) != 1 {
		t.Fatalf("tick %d has %d containers on %s", tick, len(pod.Spec.Containers), pod.Name)
	}
	runner := pod.Spec.Containers[0]
	if pod.UID != original.UID {
		t.Errorf("tick %d reports the pushed image on pod %s with UID %s, want the original UID %s", tick, pod.Name, pod.UID, original.UID)
	}
	if pod.Spec.NodeName == "" || !query.RevisionFromPod(pod).Same(want) || runner.Image == original.Spec.Containers[0].Image ||
		runner.Image != previous.Revisions[want.Hash()].Images[runner.Name] {
		t.Errorf("tick %d reports the pushed runner failed on %s. Before the report, node=%q image=%q pod revision=%s, requested=%s",
			tick, pod.Name, pod.Spec.NodeName, runner.Image, query.RevisionFromPod(pod).Hash(), want.Hash())
	}
}

func checkReplacementOrder(t *testing.T, tick int, previous replay.TickView, event replay.TimelineEvent) {
	t.Helper()
	index := event.Args.Pod.Index
	pods := previous.Pods[index]
	if event.ID == "pod.deleted" {
		for _, pod := range pods {
			if pod.DeletionTimestamp == nil {
				t.Errorf("tick %d removes pod %s before OME requested its deletion", tick, pod.Name)
			}
		}
		return
	}
	for _, write := range previous.PodWrites {
		if write.Verb == "create" && len(pods) == 1 && write.Pod.UID == pods[0].UID && query.RevisionFromPod(write.Pod).Same(query.RevisionFromName(previous.RollTarget)) {
			return
		}
	}
	t.Errorf("tick %d schedules Instance %d before OME created its pod on the fixed revision", tick, index)
}
