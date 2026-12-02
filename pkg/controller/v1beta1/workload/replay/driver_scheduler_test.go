package replay

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const schedulerWalk = `
scenario: replace-a-runner-during-the-first-canary-pause
arrows: [T-ready-surge]
initial:
  runtime: {schedulerName: example-scheduler}
  spec:
    replicas: 8
    image: registry.example.com/runtime:v1
    strategy: SurgeThenDrain
    maxSurge: "1"
    maxUnavailable: "0"
    canaryPartition: 7
    restartPolicy: RecreateInstanceOnPodRestart
    instanceReadyTimeout: 30m
  config: {stuckPodGrace: 1m}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 2m
      - spec.revision: {image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - clock.advance: 5s
      - pod.scheduled: {pod: {index: 7, ordinal: 1}, message: node-b}
      - pod.containersReady[target]: {pod: {index: 7, ordinal: 1}}
  - tick: 4
    events:
      - clock.advance: 5s
      - pod.ready[target]: {pod: {index: 7, ordinal: 1}}
      - endpoint.rotationIn[target]: {pod: {index: 7, ordinal: 1}}
  - tick: 5
    events:
      - clock.advance: 5s
      - endpoint.rotationOut[source]: {pod: {index: 7}}
  - tick: 6
    events:
      - clock.advance: 5s
      - pod.deleted[source]: {pod: {index: 7}}
  - tick: 7
    events:
      - clock.advance: 5s
      - pod.image: {pod: {index: 0}, image: registry.example.com/runtime:exits}
      - pod.containersNotReady[source]: {pod: {index: 0}}
      - endpoint.rotationOut[source]: {pod: {index: 0}}
      - pod.containerRestart: {pod: {index: 0}, message: Error}
      - pod.containerRestart: {pod: {index: 0}, message: Error}
      - pod.waiting[CrashLoopBackOff]: {pod: {index: 0}}
  - tick: 8
    events:
      - clock.advance: 5s
      - pod.deleted[source]: {pod: {index: 0}}
`

func schedulerScenario(t *testing.T) *Scenario {
	t.Helper()
	s, err := Parse([]byte(schedulerWalk), Vocabulary{})
	require.NoError(t, err)
	for i := range s.Initial.Spec.Replicas {
		s.Initial.Rows = append(s.Initial.Rows, RowSpec{Index: i, Phase: "Ready", RunningRevision: "current", ReadySince: "0s"})
		s.Initial.Pods = append(s.Initial.Pods, PodSpec{Index: i, Node: "node-a", Ready: true, Serving: true, Routed: true})
	}
	return s
}

func TestRuntimeSchedulerOnCanaryReplacement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace bool
	}{
		{name: "runtime scheduler"},
		{name: "wrong scheduler on the replacement", replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := schedulerScenario(t)
			d, err := newDriver(t.Context(), s, Options{})
			require.NoError(t, err)
			require.Equal(t, "example-scheduler", d.owner.Spec.Runners[0].Template.Spec.SchedulerName)
			pods := &corev1.PodList{}
			require.NoError(t, d.cli.List(t.Context(), pods))
			require.Len(t, pods.Items, 8)
			for _, pod := range pods.Items {
				require.Equal(t, "example-scheduler", pod.Spec.SchedulerName, pod.Name)
			}
			name := d.podName(PodRef{Index: 0})
			seed, err := d.getPod(t.Context(), name)
			require.NoError(t, err)
			for _, tick := range s.Timeline[:7] {
				require.NoError(t, d.runTick(t.Context(), tick))
			}
			if tc.replace {
				changeSchedulerOnCreate(d, name)
			}
			err = d.runTick(t.Context(), s.Timeline[7])
			pod, readErr := d.getPod(t.Context(), name)
			require.NoError(t, readErr)
			require.NotEqual(t, seed.UID, pod.UID)
			require.Equal(t, s.Initial.Spec.Image, pod.Spec.Containers[0].Image)
			require.Empty(t, pod.Spec.NodeName)
			if tc.replace {
				want := fmt.Sprintf("replay: tick 8: pod %s requests scheduler %q, runtime names %q", name, corev1.DefaultSchedulerName, "example-scheduler")
				require.EqualError(t, err, want)
				t.Log(err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "example-scheduler", pod.Spec.SchedulerName)
		})
	}
}

func changeSchedulerOnCreate(d *driver, name string) {
	d.cli = interceptor.NewClient(d.cli.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Name == name {
				pod.Spec.SchedulerName = corev1.DefaultSchedulerName
			}
			return c.Create(ctx, obj, opts...)
		},
	})
}

func TestRuntimeSchedulerChecksPodsAfterOwnerDeletion(t *testing.T) {
	for _, checkTick := range []int{1, 2} {
		t.Run(fmt.Sprintf("tick-%d", checkTick), func(t *testing.T) {
			s := schedulerScenario(t)
			s.Initial.Config.TeardownDeadline = "1m"
			d, err := newDriver(t.Context(), s, Options{})
			require.NoError(t, err)
			release := Tick{Tick: 1, Events: []TimelineEvent{
				{ID: "spec.teardown", Variant: "deleted"},
				{ID: "timer.teardownDeadline", Args: EventArgs{Slack: "1s"}},
			}}
			check := release
			if checkTick == 2 {
				require.NoError(t, d.runTick(t.Context(), release))
				check = Tick{Tick: 2}
			}
			rev, err := d.ensureRevision(t.Context(), s.Initial.Spec.Image)
			require.NoError(t, err)
			other, err := d.renderPod(PodSpec{Index: 0, Ordinal: 1}, rev)
			require.NoError(t, err)
			other.Spec.SchedulerName = "other-scheduler"
			require.NoError(t, d.cli.Create(t.Context(), other))
			err = d.runTick(t.Context(), check)
			require.True(t, d.ownerGone)
			require.ErrorContains(t, err, fmt.Sprintf("tick %d: pod %s requests scheduler", checkTick, other.Name))
		})
	}
}

func TestRuntimeSchedulerChecksTheComponentOverride(t *testing.T) {
	s := schedulerScenario(t)
	s.Initial.Spec.SchedulerName = "component-scheduler"
	_, err := Run(t.Context(), s, Options{})
	require.ErrorContains(t, err, "tick 1: pod")
	require.ErrorContains(t, err, `requests scheduler "component-scheduler", runtime names "example-scheduler"`)
	s.Initial.Runtime.SchedulerName = ""
	_, err = Run(t.Context(), s, Options{})
	require.NoError(t, err)
}

func TestRuntimeSchedulerReadsBothStoredRunners(t *testing.T) {
	t.Run("render from a runtime", checkRuntimeReferenceScheduler)
	s := schedulerScenario(t)
	s.Initial.Spec.Replicas = 1
	s.Initial.Spec.Workers = 1
	s.Initial.Spec.GangScheduling = true
	s.Initial.Spec.TopologyKey = corev1.LabelHostname
	s.Initial.Spec.CanaryPartition = nil
	s.Initial.Rows = nil
	s.Initial.Pods = nil
	for _, seeded := range []bool{false, true} {
		t.Run(fmt.Sprintf("seeded=%t", seeded), func(t *testing.T) {
			ctx := t.Context()
			d, err := newDriver(ctx, s, Options{})
			require.NoError(t, err)
			require.Len(t, d.owner.Spec.Runners, 2)
			for _, r := range d.owner.Spec.Runners {
				require.Equal(t, s.Initial.Runtime.SchedulerName, r.Template.Spec.SchedulerName, r.Name)
			}
			require.NoError(t, d.writeOwnerSpec(ctx, func(spec *v1beta1.InferenceReplicaSpec) {
				for i := range spec.Runners {
					if spec.Runners[i].Name == v1beta1.RunnerNameWorker {
						spec.Runners[i].Template.Spec.SchedulerName = "worker-scheduler"
					}
				}
			}))
			if seeded {
				require.NoError(t, d.seedPods(ctx, []PodSpec{{Runner: RunnerLeader}, {Runner: RunnerWorker}}))
			} else {
				err := d.runTick(ctx, s.Timeline[0])
				require.ErrorContains(t, err, `requests scheduler "worker-scheduler"`)
			}
			for role, want := range map[string]string{RunnerLeader: s.Initial.Runtime.SchedulerName, RunnerWorker: "worker-scheduler"} {
				pod, err := d.getPod(ctx, d.podName(PodRef{Runner: role}))
				require.NoError(t, err)
				require.Equal(t, want, pod.Spec.SchedulerName, pod.Name)
			}
		})
	}
}

func checkRuntimeReferenceScheduler(t *testing.T) {
	s := schedulerScenario(t)
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	require.NoError(t, err)
	require.NoError(t, d.runTick(ctx, s.Timeline[0]))
	require.NoError(t, d.writeOwnerSpec(ctx, func(spec *v1beta1.InferenceReplicaSpec) {
		spec.Runners[0].Template.Spec.SchedulerName = "stored-scheduler"
	}))
	before := d.owner.Generation
	edit := s.Timeline[1]
	edit.Events[1].Args.RenderedFrom = "runtime"
	require.NoError(t, d.runTick(ctx, edit))
	require.Equal(t, before, d.owner.Generation)
	require.Equal(t, "stored-scheduler", d.owner.Spec.Runners[0].Template.Spec.SchedulerName)
	pod, err := d.getPod(ctx, d.podName(PodRef{Index: 7, Ordinal: 1}))
	require.NoError(t, err)
	require.Equal(t, s.Initial.Runtime.SchedulerName, pod.Spec.SchedulerName)
}
