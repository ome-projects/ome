package replay_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestATermDuringTheStartupWaitLeavesNoFailedExit(t *testing.T) {
	const walk = "three-instances-runner-term-in-startup-wait-exits-clean-policy-none"
	var uid k8stypes.UID
	var restarted time.Time
	var sawWait, recovered bool
	observeWalk(t, walk, func(view replay.TickView) {
		checkStartupFailureWrites(t, view)
		pods := view.Pods[2]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: expected one runner on Instance 2", view.Tick)
		}
		pod := pods[0]
		if view.Tick == 1 {
			uid = pod.UID
		}
		if uid == "" || pod.UID != uid || pod.Spec.NodeName == "" {
			t.Fatalf("tick %d: Instance 2 needs the same scheduled pod", view.Tick)
		}
		cs := pod.Status.ContainerStatuses[0]
		switch view.Tick {
		case 2:
			restarted = view.Now
			if cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(restarted) {
				t.Fatalf("tick %d: the second run has not started", view.Tick)
			}
			checkStartupExit(t, view, pod)
		case 3:
			checkStartupExit(t, view, pod)
			last := cs.LastTerminationState.Terminated
			if cs.State.Waiting == nil || cs.State.Waiting.Reason != constants.StateReasonCrashLoopBackOff ||
				!last.StartedAt.Time.Equal(restarted) || view.Now.Sub(restarted) != 5*time.Second {
				t.Fatalf("tick %d: expected backoff after five seconds of the second run, got %+v", view.Tick, cs)
			}
			for _, row := range view.Rows {
				if row.Index == 2 && row.LastFailure != nil {
					f := row.LastFailure
					sawWait = f.PodName == pod.Name && f.ContainerName == cs.Name && f.ExitCode == nil &&
						f.Reason == cs.State.Waiting.Reason && f.Time.Time.Equal(view.Now)
				}
			}
		case 4:
			last := cs.LastTerminationState.Terminated
			recovered = cs.Ready && cs.RestartCount == 2 && podServes(pod) && view.Routed[pod.Name] != "" &&
				last != nil && last.ExitCode == 0 && last.StartedAt.Time.Equal(restarted) && len(view.RetryBlocks) == 0
		}
	})
	if !sawWait {
		t.Fatal("Instance 2 did not record its runner's backoff on the pass that observed its clean exit")
	}
	if !recovered {
		t.Fatal("Instance 2 did not return to service with the same clean exit before the retry grace expired")
	}
}

func checkStartupFailureWrites(t *testing.T, view replay.TickView) {
	t.Helper()
	for _, write := range view.Commits {
		if write.After == nil || write.After.LastFailure == nil {
			continue
		}
		failure := write.After.LastFailure
		if write.Index != 2 || failure.ExitCode != nil || failure.Reason != constants.StateReasonCrashLoopBackOff {
			t.Fatalf("tick %d: Instance %d recorded an unexpected failure: %s", view.Tick, write.Index, failure.ShortString())
		}
	}
}

func checkStartupExit(t *testing.T, view replay.TickView, pod *corev1.Pod) {
	t.Helper()
	cs := pod.Status.ContainerStatuses[0]
	last := cs.LastTerminationState.Terminated
	if cs.Name != constants.MainContainerName || cs.Ready || cs.RestartCount != 1 ||
		last == nil || last.Reason != "Completed" || last.ExitCode != 0 || !last.FinishedAt.Time.Equal(view.Now) {
		t.Fatalf("tick %d: expected a clean exit of the runner on %s, got %+v", view.Tick, pod.Name, cs)
	}
	if podServes(pod) || view.Routed[pod.Name] != "" {
		t.Fatalf("tick %d: %s receives traffic during startup or backoff", view.Tick, pod.Name)
	}
}
