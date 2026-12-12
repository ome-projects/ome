package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const (
	imageWindowWalk = "three-engines-wait-after-each-image-restart"
	editedImage     = "example.com/runner:v2"
)

func imageRollViews(t *testing.T) []replay.TickView {
	t.Helper()
	var views []replay.TickView
	observeWalk(t, imageWindowWalk, func(v replay.TickView) { views = append(views, v) })
	return views
}

type imageRollReading struct {
	original []*corev1.Pod
	previous int
	writes   int
}

func checkImageRoll(views []replay.TickView) error {
	engine := v1beta1.EngineComponent
	reading := imageRollReading{original: views[0].Pods[engine], previous: -1}
	if len(reading.original) != 3 || views[0].Replicas[engine].Spec.MinReadySeconds != 30 {
		return fmt.Errorf("expected three engines with a 30-second readiness window")
	}
	seen := make(map[types.UID]bool)
	for i, pod := range reading.original {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || index != int32(i) || seen[pod.UID] {
			return fmt.Errorf("expected a distinct pod and Instance at index %d", i)
		}
		seen[pod.UID] = true
	}
	prior := reading.original
	for _, v := range views {
		pods := v.Pods[engine]
		if len(pods) != len(prior) {
			return fmt.Errorf("tick %d has %d pods, want three", v.Tick, len(pods))
		}
		if err := reading.readTick(v, prior, pods); err != nil {
			return fmt.Errorf("tick %d: %w", v.Tick, err)
		}
		prior = pods
	}
	updated := 0
	for i, pod := range prior {
		if runsEditedImage(pod, reading.original[i]) {
			updated++
		}
	}
	if updated != 3 || reading.writes != 3 {
		return fmt.Errorf("%d of three pods report the edited image after %d patches", updated, reading.writes)
	}
	last := views[len(views)-1].Replicas[engine].Status
	if last.CurrentRevision != last.UpdateRevision || last.UpdatedReplicas != 3 || last.ReadyReplicas != 3 {
		return fmt.Errorf("the replica has %d updated and %d ready on its final revision", last.UpdatedReplicas, last.ReadyReplicas)
	}
	return nil
}

func (r *imageRollReading) readTick(v replay.TickView, prior, pods []*corev1.Pod) error {
	down := 0
	for i, pod := range pods {
		original := r.original[i]
		if len(pod.Spec.Containers) != 1 || len(pod.Status.ContainerStatuses) != 1 {
			return fmt.Errorf("pod %s needs one engine runner and its status", pod.Name)
		}
		if pod.Name != original.Name || pod.UID == "" || pod.UID != original.UID {
			return fmt.Errorf("pod %s changed identity from UID %s to %s", pod.Name, original.UID, pod.UID)
		}
		if pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(pod) {
			down++
		}
		if pod.Spec.Containers[0].Image != prior[i].Spec.Containers[0].Image {
			if err := r.readPatch(v, pods, i); err != nil {
				return err
			}
		}
		if err := readRestartAndReady(v.Now, prior[i], pod); err != nil {
			return err
		}
	}
	if down > 1 {
		return fmt.Errorf("%d engines are down, budget allows one", down)
	}
	return nil
}

func (r *imageRollReading) readPatch(v replay.TickView, pods []*corev1.Pod, i int) error {
	if r.previous >= 0 {
		prior := pods[r.previous]
		available, remaining := podreadiness.IsPodAvailable(prior, 30, v.Now)
		if !available || !runsEditedImage(prior, r.original[r.previous]) {
			return fmt.Errorf("next patch before %s served the edited image for 30s (%s remaining)", prior.Name, remaining)
		}
	}
	pod := pods[i]
	hash := query.RevisionHashFromControllerRevisionName(v.Replicas[v1beta1.EngineComponent].Status.UpdateRevision)
	if pod.Spec.Containers[0].Image != editedImage || pod.Labels[query.LabelRevisionHash] != hash ||
		pod.Status.ContainerStatuses[0].Image != r.original[i].Status.ContainerStatuses[0].Image {
		return fmt.Errorf("%s must carry the new template while its runner still reports the old image", pod.Name)
	}
	r.writes++
	r.previous = i
	return nil
}

func runsEditedImage(pod, original *corev1.Pod) bool {
	runner := pod.Status.ContainerStatuses[0]
	old := original.Status.ContainerStatuses[0]
	return runner.Name == pod.Spec.Containers[0].Name && runner.Image == editedImage &&
		runner.RestartCount == old.RestartCount+1 && runner.State.Running != nil && old.State.Running != nil &&
		runner.State.Running.StartedAt.After(old.State.Running.StartedAt.Time) && podreadiness.ReadyAndServing(pod)
}

func readRestartAndReady(now time.Time, prev, pod *corev1.Pod) error {
	was, runner := prev.Status.ContainerStatuses[0], pod.Status.ContainerStatuses[0]
	if was.RestartCount != runner.RestartCount {
		if runner.RestartCount != was.RestartCount+1 || runner.State.Running == nil || !runner.State.Running.StartedAt.Time.Equal(now) ||
			runner.Ready || podreadiness.IsPodReady(pod) || pod.Spec.Containers[0].Image != editedImage {
			return fmt.Errorf("pod %s must report one new start and lose Ready on its patched image", pod.Name)
		}
	}
	if !podreadiness.IsPodReady(prev) && podreadiness.IsPodReady(pod) {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && !cond.LastTransitionTime.Time.Equal(now) {
				return fmt.Errorf("%s regained Ready with transition at %s, observed at %s", pod.Name, cond.LastTransitionTime, now)
			}
		}
	}
	return nil
}

func TestImageRollEditsTheInheritedRunner(t *testing.T) {
	views := imageRollViews(t)
	first, edited := views[0].Service, views[1].Service
	require.NotNil(t, first.Spec.Runtime)
	require.Nil(t, first.Spec.Engine.Runner)
	require.Equal(t, first.Generation+1, edited.Generation)
	require.NotNil(t, edited.Spec.Engine.Runner)
	require.Equal(t, editedImage, edited.Spec.Engine.Runner.Image)
	require.Equal(t, "v2", edited.Spec.Engine.Annotations["perm.test/rev"])
}

func TestImageRollWaitsAfterEachRestart(t *testing.T) {
	views := imageRollViews(t)
	require.NoError(t, checkImageRoll(views))
	for i, boundary := range []int{14, 22, 30} {
		before, after := views[boundary-2], views[boundary-1]
		require.EqualValues(t, i, before.Replicas[v1beta1.EngineComponent].Status.UpdatedReplicas, "tick %d, after 29s Ready", before.Tick)
		require.EqualValues(t, i+1, after.Replicas[v1beta1.EngineComponent].Status.UpdatedReplicas, "tick %d, after 30s Ready", after.Tick)
	}
}

func TestImageRollDetectsAReplacedPod(t *testing.T) {
	s := copyImageRollWalk(t)
	s.Timeline = s.Timeline[:4]
	s.Timeline[3].Events = []replay.TimelineEvent{{ID: "ir.straggling", Args: replay.EventArgs{Component: "engine", Trailing: 2}}}
	var views []replay.TickView
	_, err := replay.Run(context.Background(), s, replay.Options{Observer: func(v replay.TickView) { views = append(views, v) }})
	require.NoError(t, err)
	require.ErrorContains(t, checkImageRoll(views), "changed identity")
}

func TestImageRollDetectsAPatchAfterOnly29Seconds(t *testing.T) {
	views := imageRollViews(t)
	v := views[9]
	pods := v.Pods[v1beta1.EngineComponent]
	available, remaining := podreadiness.IsPodAvailable(pods[0], 30, v.Now)
	require.False(t, available)
	require.Equal(t, time.Second, remaining)
	pods[1].Spec.Containers[0].Image = editedImage
	pods[1].Labels[query.LabelRevisionHash] = pods[0].Labels[query.LabelRevisionHash]
	require.ErrorContains(t, checkImageRoll(views), "30s (1s remaining)")
}

func TestImageRollExcludesARestartOnTheOldImage(t *testing.T) {
	s := copyImageRollWalk(t)
	step, j := runtimeEventOnTick(t, s, 26, "pod.imageRestarted", "engine")
	step.Events[j].Args.Image = s.Initial.Service.Runtime.Image
	var views []replay.TickView
	_, err := replay.Run(context.Background(), s, replay.Options{Observer: func(v replay.TickView) { views = append(views, v) }})
	require.NoError(t, err)
	// The replica accepts a higher restart count even when the runtime reports another tag.
	require.EqualValues(t, 3, views[len(views)-1].Replicas[v1beta1.EngineComponent].Status.UpdatedReplicas)
	require.ErrorContains(t, checkImageRoll(views), "2 of three pods report the edited image")
}

func copyImageRollWalk(t *testing.T) *replay.Scenario {
	t.Helper()
	data, err := os.ReadFile(scenarioNamed(t, imageWindowWalk).path)
	require.NoError(t, err)
	s, err := replay.Parse(data, replay.Vocabulary{})
	require.NoError(t, err)
	return s
}

func TestImageRollCountsAFailedEngineAsDown(t *testing.T) {
	views := imageRollViews(t)
	pods := views[6].Pods[v1beta1.EngineComponent]
	require.False(t, podreadiness.IsPodReady(pods[0]))
	pods[1].Status.Phase = corev1.PodFailed
	require.ErrorContains(t, checkImageRoll(views), "2 engines are down")
}
