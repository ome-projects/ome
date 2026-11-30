package runner

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRecordExitDistinguishesAFailedStartFromARun(t *testing.T) {
	first := time.Unix(100, 0)
	var cs corev1.ContainerStatus
	RecordExit(&cs, StartError, "missing executable", first)
	last := cs.LastTerminationState.Terminated
	if last == nil || last.Reason != StartError || last.ExitCode != 128 || last.StartedAt.Unix() != 0 ||
		!last.FinishedAt.Time.Equal(first) || last.Message != "missing executable" || cs.RestartCount != 0 {
		t.Fatalf("unexpected first failed start: %+v, restart count %d", last, cs.RestartCount)
	}

	second := first.Add(time.Second)
	RecordExit(&cs, StartError, "missing executable", second)
	if cs.RestartCount != 1 || !cs.LastTerminationState.Terminated.FinishedAt.Time.Equal(second) {
		t.Fatalf("unexpected second failed start: %+v", cs)
	}

	start := second.Add(10 * time.Second)
	finish := start.Add(20 * time.Second)
	cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(start)}}
	RecordExit(&cs, "", "runner exited", finish)
	last = cs.LastTerminationState.Terminated
	if last == nil || last.Reason != "Error" || last.ExitCode != 1 || !last.StartedAt.Time.Equal(start) ||
		!last.FinishedAt.Time.Equal(finish) || last.Message != "runner exited" || cs.RestartCount != 1 {
		t.Errorf("unexpected process exit: %+v, restart count %d", last, cs.RestartCount)
	}
}

func TestRecordExitWithCodeKeepsTheCodeTheProcessReturned(t *testing.T) {
	start := time.Unix(200, 0)
	finish := start.Add(20 * time.Second)
	var cs corev1.ContainerStatus
	cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(start)}}
	RecordExitWithCode(&cs, "Completed", "", 0, finish)
	last := cs.LastTerminationState.Terminated
	if last == nil || last.Reason != "Completed" || last.ExitCode != 0 || !last.StartedAt.Time.Equal(start) ||
		!last.FinishedAt.Time.Equal(finish) {
		t.Fatalf("a clean exit should keep reason Completed and code 0, got %+v", last)
	}
	RecordExitWithCode(&cs, "OOMKilled", "out of memory", 137, finish.Add(time.Second))
	last = cs.LastTerminationState.Terminated
	if last == nil || last.Reason != "OOMKilled" || last.ExitCode != 137 {
		t.Fatalf("a signaled exit should keep its code, got %+v", last)
	}
}

func TestResolveExitCodeDefaultsAndRefusesContradictions(t *testing.T) {
	if code, err := ResolveExitCode("Completed", nil); err != nil || code != DefaultExitCode {
		t.Errorf("no stated code should record the default, got %d, %v", code, err)
	}
	zero := int32(0)
	if code, err := ResolveExitCode("Completed", &zero); err != nil || code != 0 {
		t.Errorf("a stated 0 should record 0, got %d, %v", code, err)
	}
	last := int32(255)
	if code, err := ResolveExitCode("Error", &last); err != nil || code != last {
		t.Errorf("the highest process exit code should record %d, got %d, %v", last, code, err)
	}
	for _, stated := range []int32{-1, 256} {
		if code, err := ResolveExitCode("Error", &stated); err == nil {
			t.Errorf("code %d should be refused, recorded %d", stated, code)
		}
	}
	one := int32(1)
	if _, err := ResolveExitCode(StartError, &one); err == nil {
		t.Error("a failed start should take no stated code")
	}
	if code, err := ResolveExitCode(StartError, nil); err != nil || code != DefaultExitCode {
		t.Errorf("an unstated failed start should resolve the default, got %d, %v", code, err)
	}
}
