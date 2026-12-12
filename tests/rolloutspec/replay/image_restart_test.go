package replay_test

import (
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const (
	prefillRestartWalk = "prefill-image-restarts-in-batches-of-three"
	prefillImage       = "example.com/runner:v2"
	prefillStartTime   = 15 * time.Second
	// prefillInstances is the walk's replica count.
	prefillInstances = 24
)

func prefillImageWalk(t *testing.T) *replay.Scenario {
	t.Helper()
	data, err := os.ReadFile("scenarios/" + prefillRestartWalk + ".yaml")
	require.NoError(t, err)
	s, err := replay.Parse(data, vocabularyOf(t))
	require.NoError(t, err)
	return s
}

func prefillImageViews(t *testing.T, s *replay.Scenario) []replay.TickView {
	t.Helper()
	var views []replay.TickView
	_, err := replay.Run(t.Context(), s, replay.Options{ReadServices: true, Observer: func(v replay.TickView) {
		views = append(views, v)
	}})
	require.NoError(t, err)
	require.NotEmpty(t, views)
	return views
}

func checkPrefillUIDs(views []replay.TickView) error {
	original := make(map[int32]k8stypes.UID)
	for _, v := range views {
		if len(v.Pods) != prefillInstances {
			return fmt.Errorf("tick %d has pods at %d indexes, want %d", v.Tick, len(v.Pods), prefillInstances)
		}
		seen := make(map[k8stypes.UID]bool)
		for i := range int32(prefillInstances) {
			pods := v.Pods[i]
			if len(pods) != 1 || pods[0].UID == "" || seen[pods[0].UID] {
				return fmt.Errorf("tick %d needs one distinct pod at index %d", v.Tick, i)
			}
			uid := pods[0].UID
			if first, ok := original[i]; ok && uid != first {
				return fmt.Errorf("tick %d: pod %s changed UID from %s to %s", v.Tick, pods[0].Name, first, uid)
			}
			seen[uid], original[i] = true, uid
		}
	}
	return nil
}

func prefillServing(v replay.TickView, pod *corev1.Pod) bool {
	if pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || !podreadiness.ReadyAndServing(pod) {
		return false
	}
	statuses := pod.Status.ContainerStatuses
	if len(statuses) != 1 || !statuses[0].Ready || statuses[0].State.Running == nil || !podreadiness.IsContainersReady(pod) {
		return false
	}
	service := query.RoutedServiceForPod(replay.DefaultOptions().OwnerName, types.ComponentEngine, pod)
	return v.Routed[pod.Name] == service && slices.ContainsFunc(v.Services, func(s corev1.Service) bool {
		return s.Name == service && s.Spec.ClusterIP != corev1.ClusterIPNone && len(s.Spec.Ports) > 0 &&
			len(s.Spec.Selector) > 0 && labels.SelectorFromSet(s.Spec.Selector).Matches(labels.Set(pod.Labels))
	})
}

func servesPrefillImage(v replay.TickView, pod *corev1.Pod) bool {
	cs := pod.Status.ContainerStatuses[0]
	return prefillServing(v, pod) && cs.Ready && cs.Image == prefillImage && cs.RestartCount == 1 &&
		cs.State.Running != nil && v.Now.Sub(cs.State.Running.StartedAt.Time) >= prefillStartTime
}

func checkPrefillBatches(views []replay.TickView) error {
	var previousBatch []int32
	started := make(map[int32]bool)
	for _, v := range views {
		var batch []int32
		for _, write := range v.Commits {
			if write.Outcome != replay.PreconditionOK || write.Before == nil || write.Before.Operation != nil ||
				write.After == nil || write.After.Operation == nil {
				continue
			}
			op := write.After.Operation
			if op.Type != types.InstanceOperationUpdate || op.Strategy != types.UpdateStrategyInPlaceIfPossible ||
				op.TargetRevision != v.RollTarget || started[write.Index] {
				return fmt.Errorf("tick %d: unexpected operation on prefill %d: %+v", v.Tick, write.Index, op)
			}
			started[write.Index] = true
			batch = append(batch, write.Index)
		}
		if len(batch) == 0 {
			continue
		}
		if len(batch) != 3 {
			return fmt.Errorf("tick %d: OME started updates on %v, want three", v.Tick, batch)
		}
		for _, index := range previousBatch {
			pod := v.Pods[index][0]
			if !servesPrefillImage(v, pod) {
				return fmt.Errorf("tick %d: batch %v started before prefill %d served the new image", v.Tick, batch, index)
			}
		}
		previousBatch = batch
	}
	if len(started) != prefillInstances {
		return fmt.Errorf("OME started updates on %d distinct prefills, want %d", len(started), prefillInstances)
	}
	return nil
}

func checkPrefillRunner(prev, pod *corev1.Pod, now time.Time) error {
	was, cs := prev.Status.ContainerStatuses[0], pod.Status.ContainerStatuses[0]
	if cs.State.Running == nil || cs.Name != pod.Spec.Containers[0].Name {
		return fmt.Errorf("pod %s lacks its running prefill container", pod.Name)
	}
	if cs.RestartCount != was.RestartCount {
		if prev.Spec.Containers[0].Image != prefillImage || was.Image == prefillImage ||
			cs.RestartCount != 1 || !cs.State.Running.StartedAt.Time.Equal(now) ||
			cs.Ready || podreadiness.IsContainersReady(pod) || podreadiness.IsPodReady(pod) {
			return fmt.Errorf("pod %s must lose readiness when its patched runner restarts", pod.Name)
		}
	}
	if cs.RestartCount == 0 {
		if cs.Image != was.Image {
			return fmt.Errorf("pod %s changed its reported image before restarting", pod.Name)
		}
		return nil
	}
	if cs.Image != prefillImage {
		return fmt.Errorf("restarted pod %s reports image %s, want %s", pod.Name, cs.Image, prefillImage)
	}
	becameReady := !was.Ready && cs.Ready || !podreadiness.IsPodReady(prev) && podreadiness.IsPodReady(pod)
	if age := now.Sub(cs.State.Running.StartedAt.Time); becameReady && age != prefillStartTime {
		return fmt.Errorf("pod %s reported Ready at runner age %s, want %s", pod.Name, age, prefillStartTime)
	}
	return nil
}

func TestPrefillImageRestartsInBatchesOfThree(t *testing.T) {
	s := prefillImageWalk(t)
	require.NotNil(t, s.Initial.Spec.ReadinessProbe)
	views := prefillImageViews(t, s)
	require.NoError(t, checkPrefillUIDs(views))
	prior := views[0]
	for _, v := range views {
		serving := 0
		for i, pods := range v.Pods {
			pod := pods[0]
			require.Len(t, pod.Spec.Containers, 1)
			probe := pod.Spec.Containers[0].ReadinessProbe
			require.NotNil(t, probe)
			require.Equal(t, s.Initial.Spec.ReadinessProbe.ProbeHandler, probe.ProbeHandler)
			require.Len(t, pod.Status.ContainerStatuses, 1)
			require.NoErrorf(t, checkPrefillRunner(prior.Pods[i][0], pod, v.Now), "tick %d", v.Tick)
			if prefillServing(v, pod) {
				serving++
			}
		}
		require.GreaterOrEqualf(t, serving, 21, "tick %d", v.Tick)
		prior = v
	}
	require.NoError(t, checkPrefillBatches(views))
	require.Len(t, prior.Rows, prefillInstances)
	for _, row := range prior.Rows {
		pod := prior.Pods[row.Index][0]
		require.True(t, prefillServing(prior, pod))
		require.Equal(t, prefillImage, pod.Spec.Containers[0].Image)
		require.Equal(t, prefillImage, pod.Status.ContainerStatuses[0].Image)
		require.EqualValues(t, 1, pod.Status.ContainerStatuses[0].RestartCount)
		require.Equal(t, query.RevisionHashFromControllerRevisionName(prior.RollTarget), pod.Labels[query.LabelRevisionHash])
		require.Equal(t, types.InstancePhaseReady, row.Phase)
		require.Equal(t, prior.RollTarget, row.RunningRevision)
		require.Nil(t, row.Operation)
	}
}

func TestPrefillServingNeedsItsRevisionService(t *testing.T) {
	s := prefillImageWalk(t)
	s.Timeline = s.Timeline[:1]
	view := prefillImageViews(t, s)[0]
	pod := view.Pods[0][0]
	require.True(t, prefillServing(view, pod))
	pod.Status.ContainerStatuses[0].Ready = false
	require.False(t, prefillServing(view, pod))
	pod.Status.ContainerStatuses[0].Ready = true
	service := view.Routed[pod.Name]
	view.Routed[pod.Name] = "another-service"
	require.False(t, prefillServing(view, pod))
	view.Routed[pod.Name] = service
	for i := range view.Services {
		if view.Services[i].Name == service {
			view.Services[i].Spec.Selector = map[string]string{query.LabelRevisionHash: "another-revision"}
		}
	}
	require.False(t, prefillServing(view, pod))
	s.Initial.Spec.Ports = nil
	view = prefillImageViews(t, s)[0]
	require.NotEmpty(t, view.Routed[pod.Name])
	require.False(t, prefillServing(view, view.Pods[0][0]))
}

func TestPrefillImageRestartOnTheOldImage(t *testing.T) {
	s := prefillImageWalk(t)
	s.Timeline[5].Events[1].Args.Image = s.Initial.Spec.Image
	views := prefillImageViews(t, s)
	pod := views[5].Pods[0][0]
	require.ErrorContains(t, checkPrefillRunner(views[4].Pods[0][0], pod, views[5].Now), "reports image "+s.Initial.Spec.Image)
	last := views[len(views)-1]
	require.Equal(t, last.RollTarget, last.Rows[0].RunningRevision)
	require.Equal(t, s.Initial.Spec.Image, last.Pods[0][0].Status.ContainerStatuses[0].Image)
	updated := 0
	for _, pods := range last.Pods {
		if servesPrefillImage(last, pods[0]) {
			updated++
		}
	}
	require.Equal(t, 23, updated)
	require.ErrorContains(t, checkPrefillBatches(views), "before prefill 0 served the new image")
}

func TestPrefillImageRestartBeforeFifteenSeconds(t *testing.T) {
	s := prefillImageWalk(t)
	s.Timeline[6].Events[0].Args.Duration = "14s"
	var last replay.TickView
	_, err := replay.Run(t.Context(), s, replay.Options{Observer: func(v replay.TickView) { last = v }})
	require.ErrorContains(t, err, "cannot start before its previous exit")
	require.Equal(t, 6, last.Tick)
	require.Nil(t, last.Rows[3].Operation)

	for i := range s.Timeline[6].Events[1:] {
		s.Timeline[6].Events[i+1].Args.RunningFor = "14s"
	}
	views := prefillImageViews(t, s)
	require.ErrorContains(t, checkPrefillRunner(views[5].Pods[0][0], views[6].Pods[0][0], views[6].Now), "runner age 14s")
	require.ErrorContains(t, checkPrefillBatches(views), "started before prefill")
}

func TestPrefillImageRestartDetectsAReplacedPod(t *testing.T) {
	s := prefillImageWalk(t)
	s.Timeline = s.Timeline[:6]
	s.Timeline[5].Events = []replay.TimelineEvent{{
		ID: "pod.uidRotated", Args: replay.EventArgs{Pod: &replay.PodRef{Index: 0}},
	}}
	require.ErrorContains(t, checkPrefillUIDs(prefillImageViews(t, s)), "changed UID")
}

func firstPrefillProbeAges(t *testing.T, s *replay.Scenario) map[k8stypes.UID]time.Duration {
	t.Helper()
	first := make(map[k8stypes.UID]time.Duration)
	observe := func(pod *corev1.Pod, now time.Time) {
		runner := pod.Status.ContainerStatuses[0]
		if runner.RestartCount == 0 || !runner.Ready {
			return
		}
		if _, seen := first[pod.UID]; !seen {
			require.NotNil(t, runner.State.Running)
			first[pod.UID] = now.Sub(runner.State.Running.StartedAt.Time)
		}
	}
	_, err := replay.Run(t.Context(), s, replay.Options{
		PodEventObservers: map[string]func(*corev1.Pod, time.Time){
			"pod.imageRestarted":   observe,
			"pod.containerRestart": observe,
			"pod.containersReady":  observe,
			"pod.ready":            observe,
		},
	})
	require.NoError(t, err)
	return first
}

func TestPrefillFirstProbeAfterEachImageRestart(t *testing.T) {
	ages := firstPrefillProbeAges(t, prefillImageWalk(t))
	require.Len(t, ages, prefillInstances)
	for uid, age := range ages {
		require.Equal(t, prefillStartTime, age, "pod %s", uid)
	}
}

func TestPrefillProbeThatRegressesBeforeThePass(t *testing.T) {
	s := prefillImageWalk(t)
	step := &s.Timeline[6]
	probe := step.Events[1]
	probe.Args.RunningFor = "0s"
	regress := replay.TimelineEvent{ID: "pod.containersNotReady", Args: replay.EventArgs{Pod: probe.Args.Pod}}
	step.Events = append([]replay.TimelineEvent{probe, regress}, step.Events...)
	ages := firstPrefillProbeAges(t, s)
	require.Len(t, ages, prefillInstances)
	var onTime, early int
	for _, age := range ages {
		switch age {
		case prefillStartTime:
			onTime++
		case 0:
			early++
		}
	}
	require.Equal(t, 1, early)
	require.Equal(t, 23, onTime)
}
