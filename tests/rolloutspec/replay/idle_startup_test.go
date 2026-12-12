package replay_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func observeIdlePodStarts(t *testing.T, walk *replay.Scenario, report func(*corev1.Pod, time.Time, time.Time)) {
	t.Helper()
	bound := map[types.UID]time.Time{}
	ready := map[types.UID]bool{}
	observed := 0
	read := func(pod *corev1.Pod, now time.Time) {
		require.NotEmpty(t, pod.UID, pod.Name)
		if ready[pod.UID] {
			return
		}
		if pod.Spec.NodeName != "" && bound[pod.UID].IsZero() {
			bound[pod.UID] = now
		}
		if podreadiness.IsContainersReady(pod) {
			at := bound[pod.UID]
			require.False(t, at.IsZero(), "pod %s must be placed before readiness", pod.Name)
			report(pod, at, now)
			ready[pod.UID] = true
			observed++
		}
	}
	observe := func(view replay.TickView) {
		for _, pods := range view.Pods {
			for _, pod := range pods {
				if view.Tick == 1 && len(walk.Initial.Pods) > 0 && podreadiness.IsContainersReady(pod) {
					ready[pod.UID] = true
				}
				read(pod, view.Now)
			}
		}
	}
	_, err := replay.Run(context.Background(), walk, replay.Options{
		Observer: observe,
		PodEventObservers: map[string]func(*corev1.Pod, time.Time){
			"pod.scheduled": read, "pod.containersReady": read, "pod.ready": read,
		},
	})
	require.NoError(t, err)
	want := 0
	for _, step := range walk.Timeline {
		for _, event := range step.Events {
			if event.ID == "pod.scheduled" {
				want++
			}
		}
	}
	require.Positive(t, observed, "each walk starts a replacement")
	require.Equal(t, want, observed, "each placement must produce a ready pod with its own UID")
}

func TestIdleStartupReadsTheTimeOfTheReadinessReport(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("scenarios", "fault-node-loss-four-refused-admission-idle-rp-none-listed.yaml"))
	require.NoError(t, err)
	walk, err := replay.Parse(data, vocabularyOf(t))
	require.NoError(t, err)
	placement, pause := &walk.Timeline[3], &walk.Timeline[4]
	require.Equal(t, "pod.scheduled", placement.Events[1].ID)
	require.Len(t, pause.Events, 1)
	require.Equal(t, replay.ClockAdvance, pause.Events[0].ID)
	// Five seconds pass between the scheduler's report and OME's observation.
	placement.Events = append(placement.Events, pause.Events[0])
	pause.Events = nil
	step := &walk.Timeline[5]
	require.Len(t, step.Events, 2)
	require.Equal(t, replay.ClockAdvance, step.Events[0].ID)
	require.Equal(t, "pod.containersReady", step.Events[1].ID)
	// The kubelet reports at ten seconds. OME reads the pod five seconds later.
	step.Events[0].Args.Duration = "5s"
	step.Events[1].Args.RunningFor = "10s"
	step.Events = append(step.Events, step.Events[0])
	observeIdlePodStarts(t, walk, func(pod *corev1.Pod, bound, reported time.Time) {
		require.Equal(t, 10*time.Second, reported.Sub(bound))
		require.NotEmpty(t, pod.Status.ContainerStatuses)
		for _, status := range pod.Status.ContainerStatuses {
			require.NotNil(t, status.State.Running)
			require.Equal(t, 10*time.Second, reported.Sub(status.State.Running.StartedAt.Time))
		}
	})
}
