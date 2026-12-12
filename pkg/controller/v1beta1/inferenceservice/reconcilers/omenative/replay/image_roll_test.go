package replay

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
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

type imageRollInput struct {
	event   TimelineEvent
	member  *member
	replica *v1beta1.InferenceReplica
}

// The replica can start an in-place image change once its own template carries the new image.
func TestImageRollRequiresAProjectedImageChange(t *testing.T) {
	const strategy = "replay: member.inPlaceImageRoll needs single-pod Instances with an in-place update strategy"
	const projection = "replay: member.inPlaceImageRoll needs a projected image change on engine"
	for _, test := range []struct {
		name      string
		change    func(*imageRollInput)
		wantError string
	}{
		{"component missing", func(in *imageRollInput) { in.event.Args.Component = "" }, "replay: event member.inPlaceImageRoll needs a component"},
		{"component undeclared", func(in *imageRollInput) { in.event.Args.Component = "decoder" }, `replay: component "decoder" is not declared by the service`},
		{"replica read before worker count", func(in *imageRollInput) {
			in.replica.Name = "other"
			in.member.workers = 1
		}, `replay: read replica svc-a-engine: inferencereplicas.ome.io "svc-a-engine" not found`},
		{"instance has a worker", func(in *imageRollInput) { in.member.workers = 1 }, strategy},
		{"worker count must equal zero", func(in *imageRollInput) { in.member.workers = -1 }, strategy},
		{"lifecycle missing", func(in *imageRollInput) { in.replica.Spec.Lifecycle = nil }, strategy},
		{"strategy missing", func(in *imageRollInput) { in.replica.Spec.Lifecycle.UpdateStrategy = nil }, strategy},
		{"strategy type missing", func(in *imageRollInput) { in.replica.Spec.Lifecycle.UpdateStrategy.Type = "" }, strategy},
		{"surge strategy", func(in *imageRollInput) {
			in.replica.Spec.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategySurgeThenDrain
		}, strategy},
		{"strategy checked before target", func(in *imageRollInput) {
			in.replica.Spec.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreatePod
			in.member.target = nil
		}, strategy},
		{"target missing", func(in *imageRollInput) { in.member.target = nil }, projection},
		{"replica still has the current image", func(in *imageRollInput) {
			in.replica.Spec.Runners[0].Template.Spec.Containers[0].Image = in.member.current.image
		}, projection},
		{"replica has different arguments for the target image", func(in *imageRollInput) {
			in.replica.Spec.Runners[0].Template.Spec.Containers[0].Args = []string{"serve"}
		}, projection},
		{"current version missing", func(in *imageRollInput) { in.member.current = nil }, projection},
		{"another revision uses the same image", func(in *imageRollInput) {
			in.member.current = &memberVersion{image: in.member.target.image, args: []string{"serve"}}
		}, projection},
		{"refusal keeps an active roll", func(in *imageRollInput) { in.member.imageRoll, in.member.current = true, nil }, projection},
		{"in place if possible", nil, ""},
		{"in place only", func(in *imageRollInput) {
			in.replica.Spec.Lifecycle.UpdateStrategy.Type = v1beta1.UpdateStrategyInPlaceOnly
		}, ""},
		{"repeat an active roll", func(in *imageRollInput) { in.member.imageRoll = true }, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, threeEngineImageEdit)
			m := d.members[v1beta1.EngineComponent]
			replica, err := d.replica(t.Context(), m.component)
			require.NoError(t, err)
			in := imageRollInput{TimelineEvent{ID: inPlaceImageRoll, Args: EventArgs{Component: "engine"}}, m, replica}
			if test.change != nil {
				test.change(&in)
			}
			d.cluster.cli = fake.NewClientBuilder().WithScheme(d.cluster.scheme).WithObjects(replica).Build()
			wantStarted := m.imageRoll
			wantDetail := ""
			if test.wantError == "" {
				wantStarted = true
				wantDetail = "component=engine image=example.com/runner:v2"
			}
			checkEventResult(t, d, in.event, wantDetail, test.wantError)
			require.Equal(t, wantStarted, m.imageRoll)
		})
	}
}

type imageRestartInput struct {
	event  TimelineEvent
	member *member
	state  *podState
	pod    *corev1.Pod
}

type imageRestartResult struct {
	image             string
	podReadyAt        time.Time
	containersReadyAt time.Time
	resetProbe        bool
}

// The kubelet reports a restart only for the selected pod after the replica patches its image.
func TestImageRestartRequiresALivePatchedPod(t *testing.T) {
	const patchNeeded = "replay: pod.imageRestarted needs the replica to patch the image on pod " + firstEnginePod + " first"
	const runningNeeded = "replay: pod.imageRestarted needs a running container on a live, bound pod"
	const patchedImage = "example.com/runner:v2"
	past := DefaultOptions().Start
	now := past.Add(time.Minute)
	for _, test := range []struct {
		name      string
		change    func(*imageRestartInput)
		wantError string
		restart   *imageRestartResult
	}{
		{"component missing", func(in *imageRestartInput) { in.event.Args.Component = "" }, "replay: event pod.imageRestarted needs a component", nil},
		{"component undeclared", func(in *imageRestartInput) { in.event.Args.Component = "decoder" }, `replay: component "decoder" is not declared by the service`, nil},
		{"workers share ordinals", func(in *imageRestartInput) { in.member.workers = 1 }, "replay: pod.imageRestarted: selecting a pod by ordinal requires a single-pod Instance because gang runners share ordinals", nil},
		{"index missing", func(in *imageRestartInput) { in.event.Args.Index = nil }, "replay: pod.imageRestarted needs an Instance index to select a pod by ordinal", nil},
		{"ordinal absent", func(in *imageRestartInput) { in.event.Args.Ordinal = ptr.To(int32(2)) }, "replay: pod.imageRestarted: Instance 0 of engine has no pod at ordinal 2", nil},
		{"pod read before identity", func(in *imageRestartInput) {
			in.pod.Name = "other"
			in.event.Args.UID = "other-uid"
		}, `pods "` + firstEnginePod + `" not found`, nil},
		{"reported identity before patch", func(in *imageRestartInput) {
			in.event.Args.UID = "other-uid"
			in.state.imagePatchUID = ""
		}, "replay: " + firstEnginePod + " has UID " + firstEnginePod + "-uid, expected other-uid", nil},
		{"patch identity missing", func(in *imageRestartInput) { in.state.imagePatchUID = "" }, patchNeeded, nil},
		{"two empty identities do not identify a patch", func(in *imageRestartInput) { in.state.imagePatchUID, in.pod.UID = "", "" }, patchNeeded, nil},
		{"different pod under the same name", func(in *imageRestartInput) { in.pod.UID = "replacement-uid" }, patchNeeded, nil},
		{"transition annotation missing", func(in *imageRestartInput) { in.pod.Annotations = nil }, patchNeeded, nil},
		{"transition annotation empty", func(in *imageRestartInput) {
			in.pod.Annotations[constants.InferenceServiceInPlaceImageTransitionAnnotationKey] = ""
		}, patchNeeded, nil},
		{"only the second container has the target image", func(in *imageRestartInput) {
			in.pod.Spec.Containers = append([]corev1.Container{{Image: "another-image"}}, in.pod.Spec.Containers...)
		}, patchNeeded, nil},
		{"patch checked before node assignment", func(in *imageRestartInput) {
			in.pod.Spec.Containers[0].Image = "another-image"
			in.pod.Spec.NodeName = ""
		}, patchNeeded, nil},
		{"kubelet stopped", func(in *imageRestartInput) { in.state.kubeletStopped = true }, runningNeeded, nil},
		{"pod terminating", func(in *imageRestartInput) { in.state.terminating = true }, runningNeeded, nil},
		{"node missing", func(in *imageRestartInput) { in.pod.Spec.NodeName = "" }, runningNeeded, nil},
		{"container waiting", func(in *imageRestartInput) {
			in.state.runner.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		}, runningNeeded, nil},
		{"ready pod restarts on its patched image", nil, "", &imageRestartResult{patchedImage, now, now, true}},
		{"pod restarts after the service requests another image", func(in *imageRestartInput) {
			in.member.target = &memberVersion{image: "example.com/runner:v3"}
		}, "", &imageRestartResult{patchedImage, now, now, true}},
		{"matching identity reports its own image without a probe", func(in *imageRestartInput) {
			in.event.Args.UID, in.event.Args.Image = string(in.pod.UID), "reported-image"
			in.state.probe, in.state.ready = nil, false
		}, "", &imageRestartResult{"reported-image", past, now, false}},
		{"already unready probe and container keep their times", func(in *imageRestartInput) {
			in.state.probe.ready.Status, in.state.runner.Ready = corev1.ConditionFalse, false
		}, "", &imageRestartResult{patchedImage, now, past, false}},
		{"unknown probe and missing readiness times", func(in *imageRestartInput) {
			in.state.probe.ready.Status = corev1.ConditionUnknown
			in.state.ready, in.state.runner.Ready = false, false
			in.state.readyAt, in.state.containersReadyAt = time.Time{}, time.Time{}
		}, "", &imageRestartResult{patchedImage, now, now, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, firstImagePatch)
			in := imageRestartAfterPatch(t, d, past)
			if test.change != nil {
				test.change(&in)
			}
			d.cluster.cli = fake.NewClientBuilder().WithScheme(d.cluster.scheme).WithObjects(in.pod).Build()
			d.clock.SetTime(now)
			checkImageRestart(t, d, in, test.restart, test.wantError)
		})
	}
}

// A pod can have earlier restarts and probe results when the replica changes its image.
func imageRestartAfterPatch(t *testing.T, d *driver, past time.Time) imageRestartInput {
	t.Helper()
	m := d.members[v1beta1.EngineComponent]
	pod := &corev1.Pod{}
	require.NoError(t, d.cluster.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}, pod))
	state := m.podAt(0, 0)
	state.runner.RestartCount = 3
	state.runner.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{Reason: "Completed", ExitCode: 1}
	state.ready, state.runner.Ready, state.probeReady = true, true, true
	state.readyAt, state.containersReadyAt = past, past
	state.probe.ready = corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue, Reason: "ProbeReport", LastTransitionTime: metav1.NewTime(past)}
	event := TimelineEvent{ID: imageRestarted, Args: EventArgs{Component: "engine", Index: ptr.To(int32(0)), Ordinal: ptr.To(int32(0))}}
	return imageRestartInput{event, m, state, pod}
}

// A refusal preserves the pod. A restart replaces its running and readiness reports while keeping its other fields.
func checkImageRestart(t *testing.T, d *driver, in imageRestartInput, restart *imageRestartResult, wantError string) {
	t.Helper()
	want := *in.state
	want.runner = *in.state.runner.DeepCopy()
	if in.state.probe != nil {
		probe := *in.state.probe
		want.probe = &probe
	}
	wantDetail := ""
	if restart != nil {
		at := metav1.NewTime(d.clock.Now())
		want.runner.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			StartedAt: want.runner.State.Running.StartedAt, FinishedAt: at,
		}}
		want.runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at}}
		want.runner.RestartCount, want.runner.Image, want.imagePatchUID = 4, restart.image, ""
		want.ready, want.runner.Ready, want.probeReady = false, false, false
		want.readyAt, want.containersReadyAt = restart.podReadyAt, restart.containersReadyAt
		if restart.resetProbe {
			want.probe.ready = corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: at}
		}
		wantDetail = "pod=" + firstEnginePod + " image=" + restart.image + " restarts=4"
	}
	checkEventResult(t, d, in.event, wantDetail, wantError)
	require.Equal(t, want, *in.state)
}
