package replay_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestIdleRefusalsPreserveTheContainerReport(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if strings.HasPrefix(tc.name, "fault-node-loss-") && strings.Contains(tc.name, "-refused-") {
			t.Run(tc.name, func(t *testing.T) {
				checkIdleRefusalReport(t, tc.scenario)
			})
		}
	}
}

// The scenario changes the phase, reason and message. The kubelet's
// running container report still belongs to this pod until its next update.
func checkIdleRefusalReport(t *testing.T, walk *replay.Scenario) {
	t.Helper()
	var original *corev1.Pod
	var reason string
	for _, step := range walk.Timeline {
		for offset, event := range step.Events {
			switch event.ID {
			case "pod.refusalStatus", "pod.admissionRejected":
				pod, err := replay.PodBeforeEvent(context.Background(), walk, step.Tick, offset, replay.Options{})
				require.NoError(t, err)
				require.NotEmpty(t, pod.UID)
				original = pod
				reason = event.Variant
				if event.Variant == "OutOfResource" {
					reason = "OutOf" + event.Args.Resource
				}
			case "pod.phaseTerminal", "endpoint.rotationOut":
				require.NotNil(t, original, "the cluster must first refuse a running pod")
				pod, err := replay.PodBeforeEvent(context.Background(), walk, step.Tick, offset, replay.Options{})
				require.NoError(t, err)
				require.Equal(t, original.UID, pod.UID, "the refusal belongs to the same pod")
				require.Equal(t, corev1.PodFailed, pod.Status.Phase)
				require.Equal(t, reason, pod.Status.Reason)
				require.True(t, podreadiness.IsPodReady(pod), "the kubelet last reported Ready")
				require.True(t, podreadiness.IsContainersReady(pod))
				require.NotEmpty(t, pod.Status.ContainerStatuses)
				require.Equal(t, original.Status.ContainerStatuses, pod.Status.ContainerStatuses)
				for _, container := range pod.Status.ContainerStatuses {
					require.NotNil(t, container.State.Running, "container %s", container.Name)
				}
				require.Equal(t, "Pod was rejected: the kubelet refused to admit the pod ("+pod.Status.Reason+"); written by the scenario", pod.Status.Message)
				return
			}
		}
	}
	t.Fatal("the walk needs a container or endpoint observation after the refusal")
}
