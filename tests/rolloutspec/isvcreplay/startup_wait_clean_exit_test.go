package isvcreplay_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestATermDuringTheStartupWaitNamesACleanExit(t *testing.T) {
	const walk = "eight-engines-canary-pod-term-in-startup-wait-exits-clean"
	scenario := scenarioNamed(t, walk)
	var uid k8stypes.UID
	var restarted time.Time
	var warning string
	var rolledBack bool
	trace, err := replay.Run(t.Context(), scenario.scenario, replay.Options{Observer: func(view replay.TickView) {
		status := view.Service.Status.Rollout
		rolledBack = status != nil && status.ActiveRun == nil && status.LastRun != nil &&
			status.LastRun.Outcome == v1beta1.RolloutRunRolledBack
		pod := scheduledCanaryRunner(t, view)
		if view.Tick < 6 || view.Tick > 11 {
			return
		}
		if pod == nil || len(pod.Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: Instance 7 needs one runner", view.Tick)
		}
		cs := pod.Status.ContainerStatuses[0]
		if view.Tick == 6 {
			uid = pod.UID
		}
		if uid == "" || pod.UID != uid {
			t.Fatalf("tick %d: expected both runs on the same pod", view.Tick)
		}
		switch view.Tick {
		case 6, 7, 8:
			checkFirstCanaryRun(t, view, pod)
		case 10:
			restarted = view.Now
			checkCanaryExit(t, view, cs)
			if cs.State.Running == nil || !cs.State.Running.StartedAt.Time.Equal(restarted) {
				t.Fatalf("tick %d: expected a new run after the first exit", view.Tick)
			}
		case 11:
			checkCanaryExit(t, view, cs)
			warning = canaryBackoffWarning(t, view, pod, restarted)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if warning == "" || !strings.Contains(trace, warning) || !rolledBack {
		t.Fatalf("expected the clean exit warning and a closed rollback, got:\n%s", trace)
	}
}

func checkFirstCanaryRun(t *testing.T, view replay.TickView, pod *corev1.Pod) {
	t.Helper()
	cs := pod.Status.ContainerStatuses[0]
	if cs.RestartCount != 0 || cs.State.Running == nil {
		t.Fatalf("tick %d: expected the first running process, got %+v", view.Tick, cs)
	}
	probe := view.Tick >= 7
	if cs.Ready != probe || podConditionTrue(pod, corev1.ContainersReady) != probe {
		t.Fatalf("tick %d: expected the container probe to report ready=%t", view.Tick, probe)
	}
	if probe && view.Now.Sub(cs.State.Running.StartedAt.Time) != 15*time.Second {
		t.Fatalf("tick %d: expected fifteen seconds of startup", view.Tick)
	}
	serving := view.Tick == 8
	if podConditionTrue(pod, corev1.PodReady) != serving || podConditionTrue(pod, query.ServingConditionType) != serving {
		t.Fatalf("tick %d: expected pod readiness and its serving gate to report %t", view.Tick, serving)
	}
}

func canaryBackoffWarning(t *testing.T, view replay.TickView, pod *corev1.Pod, restarted time.Time) string {
	t.Helper()
	cs := pod.Status.ContainerStatuses[0]
	if cs.State.Waiting == nil || cs.State.Waiting.Reason != constants.StateReasonCrashLoopBackOff ||
		!cs.LastTerminationState.Terminated.StartedAt.Time.Equal(restarted) || view.Now.Sub(restarted) != 10*time.Second {
		t.Fatalf("tick %d: expected backoff ten seconds into startup, got %+v", view.Tick, cs)
	}
	return fmt.Sprintf("\ntick=%d event Warning CanaryPodCrashed engine canary pod %s keeps dying after it was serving (container %s %s (exit 0))",
		view.Tick, pod.Name, cs.Name, cs.State.Waiting.Reason)
}

func scheduledCanaryRunner(t *testing.T, view replay.TickView) *corev1.Pod {
	t.Helper()
	var canary *corev1.Pod
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		if pod.Status.Phase == corev1.PodRunning && pod.Spec.NodeName == "" {
			t.Fatalf("tick %d: pod %s reports Running before scheduling", view.Tick, pod.Name)
		}
		if index, ok := query.InstanceIdxFromLabels(pod); ok && index == 7 {
			canary = pod
		}
	}
	return canary
}

func checkCanaryExit(t *testing.T, view replay.TickView, cs corev1.ContainerStatus) {
	t.Helper()
	last := cs.LastTerminationState.Terminated
	if cs.Name != constants.MainContainerName || cs.Ready || cs.RestartCount != 1 ||
		last == nil || last.Reason != "Completed" || last.ExitCode != 0 || !last.FinishedAt.Time.Equal(view.Now) {
		t.Fatalf("tick %d: expected a clean exit on the unready canary, got %+v", view.Tick, cs)
	}
}
