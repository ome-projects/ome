package replay

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

func TestStoppedKubeletChangesOnlyPodReady(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - pod.canaryRestarted[primary]: {component: engine, index: 1}
  - tick: 3
    events:
      - clock.advance: 20s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, kubeletStopped: true}
  - tick: 4
    events:
      - clock.advance: 10s
      - member.capacityLost[oldRevision]: {component: engine, index: 1, kubeletStopped: true}
  - tick: 5
    events:
      - clock.advance: 5s
      - ctrl.resync
  - tick: 6
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 1}
`
	ctx := t.Context()
	walk := strings.Replace(stablePodBackWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1)
	walk = strings.Replace(walk, "timeline:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+brokenEnginePod+": [node-a]}}\ntimeline:", 1)
	s, err := Parse([]byte(walk+ticks), Vocabulary{})
	require.NoError(t, err)
	var view TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { view = v }})
	require.NoError(t, err)

	var original, peer *corev1.Pod
	var changed metav1.Time
	for _, tick := range s.Timeline {
		require.NoError(t, d.runTick(ctx, tick))
		pods := enginePods(view)
		pod := pods[brokenEnginePod]
		require.NotNil(t, pod)
		if tick.Tick < 2 {
			continue
		}
		if tick.Tick == 2 {
			original, peer = pod.DeepCopy(), view.Pods[v1beta1.EngineComponent][0].DeepCopy()
			require.NotEmpty(t, original.UID)
			require.Equal(t, "node-a", original.Spec.NodeName)
			require.Equal(t, "node-b", peer.Spec.NodeName)
			require.Positive(t, original.Status.ContainerStatuses[0].RestartCount)
			require.NotNil(t, original.Status.ContainerStatuses[0].LastTerminationState.Terminated)
		}
		want := original.DeepCopy()
		up := tick.Tick == 2 || tick.Tick == 6
		if tick.Tick == 3 || tick.Tick == 6 {
			changed = metav1.NewTime(view.Now)
		}
		for i := range want.Status.Conditions {
			c := &want.Status.Conditions[i]
			if c.Type == corev1.PodReady && tick.Tick > 2 {
				c.LastTransitionTime = changed
				if !up {
					c.Status = corev1.ConditionFalse
				}
			}
		}
		require.Equal(t, want.UID, pod.UID)
		require.Equal(t, want.Spec, pod.Spec)
		require.Equal(t, want.Labels, pod.Labels)
		require.Truef(t, apiequality.Semantic.DeepEqual(want.Status, pod.Status), "tick %d: want %+v, got %+v", tick.Tick, want.Status, pod.Status)
		require.Equal(t, peer.UID, pods[peer.Name].UID)
		require.Equal(t, peer.Status, pods[peer.Name].Status)
		checkStoppedPodCounts(t, d, view, pod, up)
	}
}

func checkStoppedPodCounts(t *testing.T, d *driver, view TickView, pod *corev1.Pod, up bool) {
	t.Helper()
	wantServing := int32(0)
	if up {
		wantServing = 1
	}
	one := []*corev1.Pod{pod}
	require.Equal(t, int32(1), status.CountReadyPods(one))
	require.Equal(t, wantServing, status.CountServingPods(one))
	require.Equal(t, up, coordination.PodReadyAndServing(pod))
	row := engineRow(t, view, 1)
	require.Equal(t, v1beta1.OMENativeInstanceReady, row.Phase)
	require.Nil(t, row.Operation)
	require.Equal(t, int32(1), row.PodCount)
	require.Equal(t, wantServing, row.ServingPodCount)
	require.Equal(t, wantServing, row.AvailablePodCount)
	replica := view.Replicas[v1beta1.EngineComponent].Status
	require.Equal(t, int32(3), replica.ReadyReplicas)
	require.Equal(t, int32(3), replica.UpdatedReadyReplicas)
	require.Equal(t, 2+wantServing, replica.AvailableReplicas)
	require.Equal(t, 2+wantServing, replica.ServingReplicas)

	var lists discoveryv1.EndpointSliceList
	require.NoError(t, d.cluster.cli.List(t.Context(), &lists))
	var names []string
	for _, list := range lists.Items {
		if !routedEngineEndpoints(d, list) {
			continue
		}
		for _, ep := range list.Endpoints {
			if ep.TargetRef != nil && ep.Conditions.Ready != nil && *ep.Conditions.Ready {
				names = append(names, ep.TargetRef.Name)
			}
		}
	}
	require.Len(t, names, int(2+wantServing))
	if up {
		require.Contains(t, names, pod.Name)
	} else {
		require.NotContains(t, names, pod.Name)
	}
}

func TestStoppedKubeletPreservesFalseReports(t *testing.T) {
	const walk = `scenario: kubelet-stops-between-reports
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
  replicas:
    engine:
      nodeName: node-a
      pods:
        - {index: 0, ready: false, serving: true}
        - {index: 1, ready: true, serving: false}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 20s
      - member.capacityLost: {component: engine, kubeletStopped: true}
`
	var before []*corev1.Pod
	_, err := runWalk(t, walk, func(v TickView) {
		pods := v.Pods[v1beta1.EngineComponent]
		require.Len(t, pods, 2)
		if v.Tick == 1 {
			before = pods
			return
		}
		for i, pod := range pods {
			want := before[i].DeepCopy()
			for j := range want.Status.Conditions {
				c := &want.Status.Conditions[j]
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					c.Status, c.LastTransitionTime = corev1.ConditionFalse, metav1.NewTime(v.Now)
				}
			}
			require.Equal(t, want.UID, pod.UID)
			require.Truef(t, apiequality.Semantic.DeepEqual(want.Status, pod.Status), "pod %s: want %+v, got %+v", pod.Name, want.Status, pod.Status)
		}
	})
	require.NoError(t, err)
}

func TestStoppedKubeletOnOneGangPod(t *testing.T) {
	for _, tc := range []struct {
		runner  string
		ordinal int
		serving int32
	}{
		{"leader", 0, 0},
		{"worker", 1, 3},
	} {
		t.Run(tc.runner, func(t *testing.T) {
			name := fmt.Sprintf("svc-a-engine-1-%s-%d", tc.runner, tc.ordinal)
			seed := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+name+": [node-a]}}\n    decoder: {nodeName: node-b}\n  config:", 1)
			walk := seed + fmt.Sprintf(`  - tick: 2
    events:
      - clock.advance: 5s
      - member.capacityLost: {component: engine, index: 1, runner: %s, ordinal: %d, kubeletStopped: true}
  - tick: 3
    events: [{clock.advance: 5s}, {ctrl.resync: {}}]
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 1}}]
`, tc.runner, tc.ordinal)
			var original map[string]*corev1.Pod
			runGangTicks(t, walk, func(d *driver, tick int) {
				pods := gangWalkPods(t, d)
				checkGangEndpoints(t, d, pods)
				if tick == 1 {
					original = pods
					return
				}
				for other, peer := range original {
					if other != name {
						require.Equal(t, peer, pods[other])
					}
				}
				pod := pods[name]
				require.Equal(t, original[name].UID, pod.UID)
				require.Equal(t, original[name].Status.ContainerStatuses, pod.Status.ContainerStatuses)
				require.True(t, podreadiness.IsServing(pod))
				require.Equal(t, tick == 4, podreadiness.IsPodReady(pod))
				row, replica := engineGangRow(t, d, 1)
				require.Equal(t, int32(2), replica.ReadyReplicas)
				require.Equal(t, int32(2), replica.UpdatedReadyReplicas)
				require.Equal(t, v1beta1.OMENativeInstanceReady, row.Phase)
				if tick == 4 {
					checkGangRow(t, d, 4, 4, 4)
					return
				}
				require.Equal(t, int32(3), row.AvailablePodCount)
				require.Equal(t, tc.serving, row.ServingPodCount)
			})
		})
	}
}

func TestStoppedKubeletRequiresAPodThatStillExists(t *testing.T) {
	const push = "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n"
	for _, tc := range []struct{ name, prior, args, reason string }{
		{"gone", "", ", index: 1, gone: true", "leaves its pod in the API"},
		{"missing Instance", "", ", index: 7", "no row 7"},
		{"revision without pods", push, "", "no pod on that revision"},
		{"Instance without a target pod", push, ", index: 1", "has no pod on that revision"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := stablePodBackWalk + "  - tick: 2\n    events:\n" + tc.prior +
				"      - member.capacityLost: {component: engine, kubeletStopped: true" + tc.args + "}\n"
			_, err := runWalk(t, walk, nil)
			require.ErrorContains(t, err, tc.reason)
		})
	}
}

func TestIdleServiceReadsTheResetAnnotation(t *testing.T) {
	for _, tc := range []struct{ name, annotations, want string }{
		{"absent", "", "false"},
		{"present and empty", "    annotations: {" + constants.ResetInstancesAnnotationKey + ": \"\"}\n", "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.Replace(stablePodBackWalk, "  service:\n", "  service:\n"+tc.annotations, 1) +
				"  - tick: 2\n    readReset: true\n"
			trace, err := runWalk(t, walk, nil)
			require.NoError(t, err)
			require.Equal(t, 1, strings.Count(trace, "resetInstances present="))
			require.Contains(t, trace, "tick=2 resetInstances present="+tc.want)
		})
	}
}

func TestStoppedKubeletKeepsADeletingPodListed(t *testing.T) {
	const stop = "      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}\n"
	const remove = "      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30}\n"
	const both = "      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 30, kubeletStopped: true}\n"
	for _, tc := range []struct{ name, first, second string }{
		{"delete before outage", remove, stop},
		{"outage before delete", stop, remove},
		{"delete during outage", both, "      - ctrl.resync\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := strings.Replace(withPodOnSeparateNode(podDeletionWalk, "node-a", firstEnginePod), "replicas: 1", "replicas: 2", 1) +
				"  - tick: 2\n    events:\n      - clock.advance: 1s\n" + tc.first +
				"  - tick: 3\n    events:\n      - clock.advance: 5s\n" + tc.second +
				"  - tick: 4\n    events:\n      - clock.advance: 1m\n      - ir.converged: {component: engine}\n"
			s, err := Parse([]byte(walk), Vocabulary{})
			require.NoError(t, err)
			var v TickView
			d, err := newDriver(t.Context(), s, Options{Observer: func(view TickView) { v = view }})
			require.NoError(t, err)
			var original, stopped *corev1.Pod
			for _, tick := range s.Timeline {
				require.NoError(t, d.runTick(t.Context(), tick))
				pod := v.Pods[v1beta1.EngineComponent][0]
				switch v.Tick {
				case 1:
					original = pod
				case 2:
					if tc.first == remove {
						checkDeletingEndpoint(t, d, pod.Name, ptr.To(true))
					}
				case 3:
					stopped = pod
					checkDeletingStoppedPod(t, d, v, original, pod)
				case 4:
					require.True(t, v.Now.After(stopped.DeletionTimestamp.Time))
					require.Equal(t, stopped, pod)
					checkDeletingStoppedPod(t, d, v, original, pod)
				}
			}
		})
	}
}

func checkDeletingStoppedPod(t *testing.T, d *driver, v TickView, original, pod *corev1.Pod) {
	t.Helper()
	require.Equal(t, original.UID, pod.UID)
	require.Equal(t, original.Spec, pod.Spec)
	require.Equal(t, original.Labels, pod.Labels)
	require.NotNil(t, pod.DeletionTimestamp)
	require.Equal(t, int64(30), *pod.DeletionGracePeriodSeconds)
	require.Equal(t, original.Status.ContainerStatuses, pod.Status.ContainerStatuses)
	require.False(t, podreadiness.IsPodReady(pod))
	require.True(t, podreadiness.IsServing(pod))
	pods := []*corev1.Pod{pod}
	require.Equal(t, int32(1), status.CountReadyPods(pods))
	require.Zero(t, status.CountServingPods(pods))
	require.False(t, query.PodSetFullyServing(pods, 1))
	checkDeletingEndpoint(t, d, pod.Name, ptr.To(false))
	row := engineRow(t, v, 0)
	require.Equal(t, v1beta1.OMENativeInstanceRestarting, row.Phase)
	require.Equal(t, int32(1), row.PodCount)
	require.Zero(t, row.AvailablePodCount)
	require.Zero(t, row.ServingPodCount)
	replica := v.Replicas[v1beta1.EngineComponent].Status
	require.Equal(t, int32(2), replica.ReadyReplicas)
	require.Equal(t, int32(2), replica.UpdatedReadyReplicas)
	require.Equal(t, int32(1), replica.AvailableReplicas)
	require.Equal(t, int32(1), replica.ServingReplicas)
}

func TestStoppedKubeletWaitsForAnAnnotationRoll(t *testing.T) {
	for _, strategy := range []string{"InPlaceOnly", "RecreatePod"} {
		for _, forceDelete := range []bool{false, true} {
			end := "kubelet returns"
			if forceDelete {
				end = "force delete"
			}
			t.Run(strategy+"/"+end, func(t *testing.T) {
				checkStoppedAnnotationRoll(t, strategy, forceDelete)
			})
		}
	}
}

func TestRecreateWaitsForAStoppedKubelet(t *testing.T) {
	const stop = "member.capacityLost[oldRevision]: {component: engine, index: 0, kubeletStopped: true}"
	seed := strings.Replace(recreateWalk, "timeline:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+firstEnginePod+": [node-a]}}\ntimeline:", 1)
	walk := withRecreateTicks(seed, []string{recreateStart, stop},
		[]string{"pod.lastStableRolled[full]: {component: engine}"}, []string{"ir.converged: {component: engine}"},
		[]string{oldEngineGone, newEnginePod}, []string{engineReady, finishEngine})
	views := recreateViews(t, walk)
	old := requirePodSet(t, views[2], firstEnginePod, 1)
	started := engineRow(t, views[2], 0)
	require.NotNil(t, started.Operation)
	require.False(t, podreadiness.IsPodReady(old))
	require.True(t, old.Status.ContainerStatuses[0].Ready)
	for _, view := range views[3:5] {
		require.Equal(t, old, requirePodSet(t, view, old.Name, 1))
		row := engineRow(t, view, 0)
		require.Equal(t, started.Operation, row.Operation)
		require.Equal(t, started.RunningRevision, row.RunningRevision)
	}
	newPod := requirePodSet(t, views[5], old.Name, 2)
	require.NotEqual(t, old.UID, newPod.UID)
	require.False(t, podreadiness.IsPodReady(newPod))
	require.True(t, podreadiness.IsPodReady(requirePodSet(t, views[6], old.Name, 2)))
	require.Nil(t, engineRow(t, views[6], 0).Operation)
}

func checkStoppedAnnotationRoll(t *testing.T, strategy string, forceDelete bool) {
	t.Helper()
	const phases = `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
      - spec.templateAnnotations: {annotations: {engine: {release: two}}}
  - tick: 3
  - tick: 4
    events: [{ir.straggling: {component: engine, trailing: 1}}]
  - tick: 5
    events: [{ir.converged: {component: engine}}]
  - tick: 6
    events:
      - RECOVER
  - tick: 7
    events: [{ir.converged: {component: engine}}]
`
	recoverPod := "member.readyOnTarget: {component: engine, index: 0, image: ORIGINAL}"
	if forceDelete {
		recoverPod = "member.capacityLost: {component: engine, index: 0, image: ORIGINAL, gone: true}"
	}
	walk := strings.Replace(withPodOnSeparateNode(podDeletionWalk, "node-a", firstEnginePod), "replicas: 1", "replicas: 2, updateStrategy: {type: "+strategy+", rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}", 1)
	steps := strings.Replace(phases, "RECOVER", recoverPod, 1)
	if !forceDelete && strategy == "RecreatePod" {
		steps = strings.Replace(steps, "  - tick: 7\n    events: [{ir.converged:", "  - tick: 7\n    events: [{\"member.capacityLost[oldRevision]\": {component: engine, index: 0, gone: true}}, {ir.converged:", 1)
	}
	s, err := Parse([]byte(walk+steps), Vocabulary{})
	require.NoError(t, err)
	var views []TickView
	d, err := newDriver(t.Context(), s, Options{Observer: func(v TickView) { views = append(views, v) }})
	require.NoError(t, err)
	component := v1beta1.EngineComponent
	for _, tick := range s.Timeline {
		if tick.Tick == 6 {
			tick.Events[0].Args.Image = views[0].Replicas[component].Status.CurrentRevision
			if strategy == "InPlaceOnly" {
				tick.Events[0].Args.Image = views[4].Replicas[component].Status.UpdateRevision
			}
		}
		require.NoError(t, d.runTick(t.Context(), tick))
	}
	stopped := views[1].Pods[component][0]
	require.False(t, isReady(stopped))
	require.True(t, stopped.Status.ContainerStatuses[0].Ready)
	require.True(t, podreadiness.IsServing(stopped))
	for _, v := range views[2:5] {
		pod := enginePods(v)[firstEnginePod]
		require.Equal(t, stopped.UID, pod.UID)
		require.False(t, isReady(pod))
		require.Equal(t, stopped.Status.ContainerStatuses, pod.Status.ContainerStatuses)
		require.Empty(t, enginePods(v)[nextEnginePod].Annotations["release"])
	}
	if forceDelete {
		require.Len(t, views[5].Pods[component], 1)
	} else {
		recovered := views[5].Pods[component][0]
		require.Equal(t, stopped.UID, recovered.UID)
		require.Equal(t, views[4].Pods[component][0].Labels, recovered.Labels)
		require.True(t, isReady(recovered))
	}
	done := views[6]
	pod := done.Pods[component][0]
	require.Equal(t, !forceDelete && strategy == "InPlaceOnly", stopped.UID == pod.UID)
	require.Equal(t, "two", pod.Annotations["release"])
	require.True(t, isReady(pod))
	require.Equal(t, done.Replicas[component].Status.UpdateRevision, engineRow(t, done, 0).RunningRevision)
	require.Equal(t, int32(2), done.Replicas[component].Status.ServingReplicas)
}
