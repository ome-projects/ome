package replay

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const threeEngineImageEdit = `scenario: three-engines-change-image
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 3, image: example.com/runner:v1, minReadySeconds: 30, updateStrategy: {type: InPlaceIfPossible, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}}
  replicas:
    engine: {nodeName: node-a, headlessEndpoints: true}
  config: {requeue: 1s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 30s
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
  - tick: 3
`

const firstImagePatch = threeEngineImageEdit + `  - tick: 4
    events: [{member.inPlaceImageRoll: {component: engine}}]
  - tick: 5
  - tick: 6
`

func TestImageRollKeepsThePatchedPod(t *testing.T) {
	var views []TickView
	_, err := runWalk(t, firstImagePatch, func(v TickView) { views = append(views, v) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	last := views[len(views)-1]
	require.EqualValues(t, 30, last.Replicas[engine].Spec.MinReadySeconds)
	var patched int
	for i, pod := range last.Pods[engine] {
		original := views[0].Pods[engine][i]
		require.Equal(t, original.UID, pod.UID, "pod %s changed UID on its image patch", pod.Name)
		require.Equal(t, original.Status.ContainerStatuses, pod.Status.ContainerStatuses)
		want := original.Spec.DeepCopy()
		if pod.Spec.Containers[0].Image == "example.com/runner:v2" {
			want.Containers[0].Image = pod.Spec.Containers[0].Image
			require.Equal(t, original.Generation+1, pod.Generation)
			require.Equal(t, query.RevisionHashFromControllerRevisionName(last.Replicas[engine].Status.UpdateRevision), pod.Labels[query.LabelRevisionHash])
			patched++
		}
		require.Equal(t, *want, pod.Spec)
	}
	require.Equal(t, 1, patched)
}

func TestImageRollPublishesTheVersionAfterProjection(t *testing.T) {
	var views []TickView
	_, err := runWalk(t, firstImagePatch, func(v TickView) { views = append(views, v) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	before, edit := views[0].Replicas[engine], views[1].Replicas[engine]
	require.Equal(t, before.Generation+1, edit.Generation)
	require.Equal(t, before.Generation, edit.Status.ObservedGeneration)
	require.Equal(t, before.Status.UpdateRevision, edit.Status.UpdateRevision)
	require.EqualValues(t, 3, edit.Status.UpdatedReplicas)
	projected := views[2].Replicas[engine]
	require.Equal(t, edit.Generation, projected.Status.ObservedGeneration)
	require.NotEqual(t, edit.Status.UpdateRevision, projected.Status.UpdateRevision)
	require.Zero(t, projected.Status.UpdatedReplicas)
}

func TestImageRestartNeedsThePatchedUID(t *testing.T) {
	const restart = "pod.imageRestarted: {component: engine, index: 0, ordinal: 0}"
	for _, tc := range []struct{ name, reports, reason string }{
		{"another pod", strings.Replace(restart, "index: 0", "index: 1", 1), "patch the image"},
		{"a different UID", strings.Replace(restart, "ordinal: 0", "ordinal: 0, uid: another-pod", 1), "expected another-pod"},
		{"two reports for one patch", restart + "\n      - " + restart, "patch the image"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := firstImagePatch + "  - tick: 7\n    events:\n      - " + tc.reports + "\n"
			_, err := runWalk(t, walk, nil)
			require.ErrorContains(t, err, tc.reason)
		})
	}
}

func TestImageRestartPublishesTheKubeletsImage(t *testing.T) {
	walk := firstImagePatch + `  - tick: 7
    events:
      - clock.advance: 2s
      - pod.imageRestarted: {component: engine, index: 0, ordinal: 0, image: example.com/runner:v1}
`
	var views []TickView
	_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
	require.NoError(t, err)
	before := views[5].Pods[v1beta1.EngineComponent][0]
	after := views[6].Pods[v1beta1.EngineComponent][0]
	old, restarted := before.Status.ContainerStatuses[0], after.Status.ContainerStatuses[0]
	require.Equal(t, before.UID, after.UID)
	require.Equal(t, before.Spec, after.Spec)
	require.Equal(t, before.Labels, after.Labels)
	require.Equal(t, old.Image, restarted.Image)
	require.Equal(t, old.RestartCount+1, restarted.RestartCount)
	require.Equal(t, old.State.Running.StartedAt, restarted.LastTerminationState.Terminated.StartedAt)
	require.True(t, restarted.LastTerminationState.Terminated.FinishedAt.Time.Equal(views[6].Now))
	require.True(t, restarted.State.Running.StartedAt.Time.Equal(views[6].Now))
	require.Equal(t, corev1.PodRunning, after.Status.Phase)
	require.False(t, podreadiness.IsPodReady(after))
	require.False(t, podreadiness.IsContainersReady(after))
}

func TestImageRollTimesTheServingGateOnItsPass(t *testing.T) {
	walk := firstImagePatch + `  - tick: 7
    events: [{clock.advance: 1s}, {pod.imageRestarted: {component: engine, index: 0, ordinal: 0}}]
  - tick: 8
    events: [{clock.advance: 1s}, {pod.containersReady: {component: engine, index: 0, ordinal: 0}}]
  - tick: 9
    events: [{clock.advance: 2s}, {pod.ready: {component: engine, index: 0, ordinal: 0}}]
`
	var views []TickView
	_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
	require.NoError(t, err)
	engine := v1beta1.EngineComponent
	for _, tick := range []int{4, 7} {
		pod := views[tick-1].Pods[engine][0]
		require.False(t, podreadiness.IsServing(pod))
		checkProbeTime(t, pod, query.ServingConditionType, views[3].Now)
	}
	for _, tick := range []int{8, 9} {
		pod := views[tick-1].Pods[engine][0]
		require.True(t, podreadiness.IsServing(pod))
		checkProbeTime(t, pod, query.ServingConditionType, views[7].Now)
	}
}

func TestRuntimeImageRollUsesTheProjectedImage(t *testing.T) {
	for _, tc := range []struct {
		name, service string
		args          []string
	}{
		{"runtime image", "    runtime: {image: example.com/runner:v1, autoSync: true}\n", nil},
		{"runtime image and arguments", "    runtime: {image: example.com/runner:v1, args: [serve], autoSync: true}\n    containerName: ome-container\n", []string{"serve"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.NewReplacer(
				"    components:", tc.service+"    components:",
				"image: example.com/runner:v1, minReadySeconds:", "minReadySeconds:",
				"spec.revision[new]:", "replica.targetBumped[runtime]:",
			).Replace(firstImagePatch)
			var views []TickView
			_, err := runWalk(t, walk, func(v TickView) { views = append(views, v) })
			require.NoError(t, err)
			first, last := views[0], views[len(views)-1]
			require.Equal(t, first.Service.Generation, last.Service.Generation)
			engine := v1beta1.EngineComponent
			runner := last.Replicas[engine].Spec.Runners[0].Template.Spec.Containers[0]
			require.Equal(t, tc.args, runner.Args)
			require.Equal(t, "example.com/runner:v2", runner.Image)
			pod := last.Pods[engine][0]
			require.Equal(t, first.Pods[engine][0].UID, pod.UID)
			require.Equal(t, runner.Image, pod.Spec.Containers[0].Image)
			require.Equal(t, "example.com/runner:v1", pod.Status.ContainerStatuses[0].Image)
		})
	}
}

func TestImageRollDrainsAfterTheKubeletSeesTheGate(t *testing.T) {
	visitDrainTicks(t, firstImagePatch, func(ctx context.Context, d *driver, tick int) {
		if tick < 4 {
			return
		}
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}
		require.NoError(t, d.cluster.cli.Get(ctx, key, pod))
		require.False(t, podreadiness.IsServing(pod))
		require.Equal(t, tick == 4, podreadiness.IsPodReady(pod), "tick %d", tick)
		require.Equal(t, podreadiness.IsPodReady(pod), probePodRouted(t, ctx, d, pod), "tick %d", tick)
	})
}

func TestImageRollWaitsWhileTheKubeletKeepsReportingReady(t *testing.T) {
	visitDrainTicks(t, firstImagePatch, func(ctx context.Context, d *driver, tick int) {
		if tick == 4 {
			d.members[v1beta1.EngineComponent].pods[0].kubeletStopped = true
		}
		if tick != 6 {
			return
		}
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}
		require.NoError(t, d.cluster.cli.Get(ctx, key, pod))
		require.True(t, podreadiness.IsPodReady(pod))
		require.True(t, probePodRouted(t, ctx, d, pod))
		require.Equal(t, "example.com/runner:v1", pod.Spec.Containers[0].Image)
	})
}

func TestImageRollRestartsWhileTheServingGateStaysOpen(t *testing.T) {
	base := strings.Replace(firstImagePatch, "type: InPlaceIfPossible,",
		"type: InPlaceIfPossible, inPlaceUpdateStrategy: {markNotReadyDuringLifecycle: false},", 1)
	walk := base + `  - tick: 7
    events: [{clock.advance: 1s}, {pod.imageRestarted: {component: engine, index: 0, ordinal: 0}}]
  - tick: 8
    events: [{pod.containersReady: {component: engine, index: 0, ordinal: 0}}]
  - tick: 9
    events: [{pod.ready: {component: engine, index: 0, ordinal: 0}}]
`
	_, err := runWalk(t, walk, func(v TickView) {
		if v.Tick >= 7 {
			pod := v.Pods[v1beta1.EngineComponent][0]
			require.True(t, podreadiness.IsServing(pod))
			require.Equal(t, v.Tick >= 8, podreadiness.IsContainersReady(pod))
			require.Equal(t, v.Tick == 9, podreadiness.IsPodReady(pod))
		}
	})
	require.NoError(t, err)
	betweenPasses := base + `  - tick: 7
    events:
      - pod.imageRestarted: {component: engine, index: 0, ordinal: 0}
      - clock.advance: 1s
      - pod.containersReady: {component: engine, index: 0, ordinal: 0}
`
	_, err = runWalk(t, betweenPasses, func(v TickView) {
		if v.Tick == 7 {
			pod := v.Pods[v1beta1.EngineComponent][0]
			require.True(t, podreadiness.IsContainersReady(pod))
			require.False(t, podreadiness.IsPodReady(pod))
		}
	})
	require.NoError(t, err)
}
