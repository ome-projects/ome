package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestUnassignedPodHasNoKubeletToStop(t *testing.T) {
	_, err := runWalk(t, stablePodBackWalk+`  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, kubeletStopped: true}}]
`, nil)
	require.ErrorContains(t, err, "assigned to a node")
}

func TestAGangPodNeedsANodeThatExists(t *testing.T) {
	_, err := runWalk(t, gangWalk+`  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1, kubeletStopped: true}}]
`, nil)
	require.ErrorContains(t, err, "read node svc-a-engine-1-worker-1")
}

func TestTheSchedulerCanBindAReplacementToAnotherNode(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "nodeName: node-a", "nodeName: node-b, podNodes: {"+firstEnginePod+": [node-a]}", 1)
	walk += `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{member.capacityLost: {component: engine, index: 0, gone: true}}]
  - tick: 4
    events: [{pod.stableBack: {component: engine, index: 0}}]
`
	views := recreateViews(t, walk)
	old, next := enginePods(views[1])[firstEnginePod], enginePods(views[3])[firstEnginePod]
	require.Equal(t, "node-a", old.Spec.NodeName)
	require.Equal(t, "node-b", next.Spec.NodeName)
	require.NotEqual(t, old.UID, next.UID)
	require.False(t, podreadiness.IsPodReady(old))
	require.True(t, podreadiness.IsPodReady(next))
	for _, pod := range []*corev1.Pod{old, next} {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodScheduled {
				require.Equal(t, corev1.ConditionTrue, cond.Status)
			}
		}
	}
}

func withPodOnSeparateNode(walk, peerNode, podName string) string {
	assignment := "nodeName: " + peerNode
	return strings.Replace(walk, assignment, assignment+", podNodes: {"+podName+": [node-c]}", 1)
}

func TestRebuiltPodNeedsANodeBeforeItReportsReady(t *testing.T) {
	seed := strings.Replace(recreateWalk, "timeline:", "  replicas:\n    engine: {nodeName: node-a}\ntimeline:", 1)
	created := "member.surgePodCreated: {component: engine, index: 0, unassigned: true}"
	bound := "pod.scheduled: {component: engine, index: 0, ordinal: 0, containerWaiting: ContainerCreating}"
	run := func(last ...[]string) string {
		ticks := [][]string{nil, {recreateStart}, {oldEngineGone}, {created}}
		return withRecreateTicks(seed, append(ticks, last...)...)
	}
	for _, event := range []string{engineReady, "member.readyOnTarget: {component: engine, index: 0, containersOnly: true}"} {
		_, err := runWalk(t, run([]string{event}), nil)
		require.ErrorContains(t, err, "needs a node before its kubelet can report status")
	}
	views := recreateViews(t, run([]string{bound}, []string{engineReady}))
	pod := requirePodSet(t, views[len(views)-1], firstEnginePod, 2)
	require.Equal(t, "node-a", pod.Spec.NodeName)
	require.True(t, podreadiness.ReadyAndServing(pod))
}
