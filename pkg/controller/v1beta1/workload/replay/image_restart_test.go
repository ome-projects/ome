package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const imageRestartScenario = `scenario: one-prefill-restarts
arrows: [T-ready-inplace]
initial:
  spec: {replicas: 1, image: example.com/runner:v1, strategy: InPlaceIfPossible, maxUnavailable: "1", maxSurge: "0"}
  rows:
    - {index: 0, phase: Ready, runningRevision: current}
  pods:
    - {index: 0, ready: true, serving: true, node: node-a, routed: true}
timeline:
  - tick: 1
    events:
      - spec.revision: {image: example.com/runner:v2}
  - tick: 2
  - tick: 3
    events:
      - endpoint.rotationOut[source]: {pod: {index: 0}}
  - tick: 4
  - tick: 5
    events:
      - clock.advance: 3s
      - pod.imageRestarted: {pod: {index: 0}}
`

func TestImageRestartPreservesThePodAndItsOtherContainer(t *testing.T) {
	s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	pod, d, err := readPodBeforeEvent(ctx, s, 5, 1, Options{})
	require.NoError(t, err)
	require.NoError(t, d.patchPod(ctx, pod.Name, func(p *corev1.Pod) {
		sidecar := corev1.Container{Name: "metrics", Image: "example.com/metrics:v1"}
		p.Spec.Containers = append([]corev1.Container{sidecar}, p.Spec.Containers...)
		status := corev1.ContainerStatus{Name: sidecar.Name, Image: sidecar.Image, Ready: true}
		p.Status.ContainerStatuses = append([]corev1.ContainerStatus{status}, p.Status.ContainerStatuses...)
	}))
	before, err := d.getPod(ctx, pod.Name)
	require.NoError(t, err)
	ev := s.Timeline[4].Events[1]
	ev.Args.UID = string(before.UID)
	require.NoError(t, d.apply(ctx, ev))
	after, err := d.getPod(ctx, pod.Name)
	require.NoError(t, err)
	require.Equal(t, before.UID, after.UID)
	require.Equal(t, before.Spec, after.Spec)
	require.Equal(t, before.Annotations, after.Annotations)
	require.Equal(t, before.Labels, after.Labels)
	require.Equal(t, before.Status.ContainerStatuses[0], after.Status.ContainerStatuses[0])
	require.Equal(t, findCondition(before, query.ServingConditionType), findCondition(after, query.ServingConditionType))
	old, cs := before.Status.ContainerStatuses[1], after.Status.ContainerStatuses[1]
	require.Equal(t, before.Spec.Containers[1].Image, cs.Image)
	require.Equal(t, old.RestartCount+1, cs.RestartCount)
	require.False(t, cs.Ready)
	require.Equal(t, old.State.Running.StartedAt, cs.LastTerminationState.Terminated.StartedAt)
	require.Equal(t, cs.State.Running.StartedAt, cs.LastTerminationState.Terminated.FinishedAt)
	require.True(t, cs.State.Running.StartedAt.Time.Equal(d.clock.Now()))
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		cond := findCondition(after, kind)
		require.Equal(t, corev1.ConditionFalse, cond.Status)
		require.Equal(t, containersNotReadyReason, cond.Reason)
		require.Equal(t, "containers with unready status: ["+cs.Name+"]", cond.Message)
		require.True(t, cond.LastTransitionTime.Time.Equal(d.clock.Now()))
	}
	require.ErrorContains(t, d.apply(ctx, ev), "patch the image")
}

func TestImageRestartReadinessWaitsForTheServingGate(t *testing.T) {
	s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	before, d, err := readPodBeforeEvent(ctx, s, 5, 1, Options{})
	require.NoError(t, err)
	ev := s.Timeline[4].Events[1]
	require.NoError(t, d.apply(ctx, ev))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ev.Args}))
	pod, err := d.getPod(ctx, before.Name)
	require.NoError(t, err)
	require.Equal(t, corev1.ConditionFalse, findCondition(pod, query.ServingConditionType).Status)
	require.Equal(t, corev1.ConditionTrue, findCondition(pod, corev1.ContainersReady).Status)
	ready := findCondition(pod, corev1.PodReady)
	require.Equal(t, corev1.ConditionFalse, ready.Status)
	require.Equal(t, "ReadinessGatesNotReady", ready.Reason)
	require.NoError(t, d.runTick(ctx, Tick{Tick: 6}))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ev.Args}))
	pod, err = d.getPod(ctx, before.Name)
	require.NoError(t, err)
	require.Equal(t, corev1.ConditionTrue, findCondition(pod, corev1.PodReady).Status)
	require.Empty(t, findCondition(pod, corev1.PodReady).Reason)
}

func TestImageRestartRequiresThePatchOnTheSameLivePod(t *testing.T) {
	for _, tc := range []struct {
		name, extra, want string
	}{
		{"before the patch", "", "patch the image"},
		{"wrong uid", "", "has UID"},
		{"replacement", "pod.uidRotated", "patch the image"},
		{"another image write", "pod.image", "patch the image"},
		{"terminating", "pod.terminating", "live, bound"},
		{"runner waiting", "pod.waiting", "running container"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
			require.NoError(t, err)
			ctx := t.Context()
			d, err := newDriver(ctx, s, Options{})
			require.NoError(t, err)
			ev := s.Timeline[4].Events[1]
			last := 4
			if tc.name == "before the patch" {
				last = 3
			}
			for _, tick := range s.Timeline[:last] {
				require.NoError(t, d.runTick(ctx, tick))
			}
			if tc.extra != "" {
				change := TimelineEvent{ID: tc.extra, Args: ev.Args}
				if tc.extra == "pod.image" {
					change.Args.Image = "example.com/runner:v3"
				}
				if tc.extra == "pod.waiting" {
					change.Variant = "ImagePullBackOff"
					change.Args.Reason = "Error"
				}
				require.NoError(t, d.apply(ctx, change))
				if tc.extra == "pod.uidRotated" {
					require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.scheduled", Args: ev.Args}))
					require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ev.Args}))
				}
			}
			if tc.name == "wrong uid" {
				ev.Args.UID = "another-pod"
			}
			name := d.podName(*ev.Args.Pod)
			before, err := d.getPod(ctx, name)
			require.NoError(t, err)
			require.ErrorContains(t, d.apply(ctx, ev), tc.want)
			after, err := d.getPod(ctx, name)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestParseImageRestart(t *testing.T) {
	const event = "pod.imageRestarted: {pod: {index: 0}}"
	for _, tc := range []struct{ event, want string }{
		{event, ""},
		{"pod.imageRestarted: {}", "needs a pod reference"},
		{"pod.imageRestarted[source]: {pod: {index: 0}}", "takes no variant"},
		{"pod.imageRestarted: {pod: {index: -1}}", "nonnegative"},
		{"pod.imageRestarted: {pod: {index: 0}, image: ' app'}", "whitespace"},
	} {
		_, err := Parse([]byte(strings.Replace(imageRestartScenario, event, tc.event, 1)), Vocabulary{Events: map[string][]string{
			"spec.revision": {}, "endpoint.rotationOut": {"source"},
		}})
		if tc.want == "" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, tc.want)
		}
	}
}

func TestImageRestartUsesTheRunnerAgeWithASidecar(t *testing.T) {
	s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	before, d, err := readPodBeforeEvent(ctx, s, 5, 1, Options{})
	require.NoError(t, err)
	sidecar := before.Status.ContainerStatuses[0]
	sidecar.Name, sidecar.Image = "metrics", "example.com/metrics:v1"
	require.NoError(t, d.patchPod(ctx, before.Name, func(p *corev1.Pod) {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: sidecar.Name, Image: sidecar.Image})
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, sidecar)
	}))
	restart := s.Timeline[4].Events[1]
	require.NoError(t, d.apply(ctx, restart))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: ClockAdvance, Args: EventArgs{Duration: "15s"}}))
	probe := TimelineEvent{ID: "pod.containersReady", Args: restart.Args}
	probe.Args.RunningFor = "18s"
	require.Error(t, d.apply(ctx, probe))
	probe.Args.RunningFor = "15s"
	require.NoError(t, d.apply(ctx, probe))
	after, err := d.getPod(ctx, before.Name)
	require.NoError(t, err)
	require.Equal(t, sidecar, after.Status.ContainerStatuses[1])
}
