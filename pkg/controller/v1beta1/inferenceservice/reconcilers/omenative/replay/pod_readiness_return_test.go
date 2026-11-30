package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestReturningKubeletReportsOnlyItsContainer(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 45}", "engine: {nodeName: node-a, pods: [{index: 0, ready: false}]}", 1)
	walk += `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{member.readyOnTarget: {component: engine, index: 0, containersOnly: true}}]
`
	views := recreateViews(t, walk)
	pod := enginePods(views[2])[firstEnginePod]
	require.True(t, podreadiness.IsContainersReady(pod))
	require.False(t, podreadiness.IsServing(pod))
	require.False(t, podreadiness.IsPodReady(pod))
	require.Zero(t, views[2].Replicas[v1beta1.EngineComponent].Status.ServingReplicas)
}

func TestReturningKubeletCompletesItsEarlierProbe(t *testing.T) {
	walk, _, _ := strings.Cut(withPodOnSeparateNode(pairingProbeWalk, "node-b", "svc-a-decoder-0-default-1"), "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 1s}, {"member.capacityLost[newRevision]": {component: decoder, index: 0, kubeletStopped: true}}]
  - tick: 10
    events: [{clock.advance: 2s}, {member.readyOnTarget: {component: decoder, index: 0, ordinal: 1}}]
`
	views := recreateViews(t, walk)
	for _, v := range views[8:] {
		for _, p := range v.Pods[v1beta1.DecoderComponent] {
			if p.Name != "svc-a-decoder-0-default-1" {
				continue
			}
			checkProbeConditions(t, p, v.Tick, true, true, v.Tick == 10)
			checkProbeTime(t, p, corev1.ContainersReady, views[6].Now)
			checkProbeTime(t, p, corev1.PodReady, v.Now)
		}
	}
}

func TestStoppedKubeletKeepsTheReportBeforeThePass(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 45}", "engine: {nodeName: node-a, pods: [{index: 0, ready: false}]}", 1)
	walk += `  - tick: 2
    events:
      - clock.advance: 1s
      - member.readyOnTarget: {component: engine, index: 0}
      - clock.advance: 2s
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
`
	views := recreateViews(t, walk)
	pod := enginePods(views[1])[firstEnginePod]
	require.True(t, podreadiness.IsContainersReady(pod))
	require.True(t, podreadiness.IsServing(pod))
	require.False(t, podreadiness.IsPodReady(pod))
	require.Equal(t, int32(1), views[1].Replicas[v1beta1.EngineComponent].Status.ReadyReplicas)
}

func TestAContainersReadyReportResumesTheSameKubelet(t *testing.T) {
	walk, _, _ := strings.Cut(withPodOnSeparateNode(pairingProbeWalk, "node-b", "svc-a-decoder-0-default-1"), "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 1s}, {"member.capacityLost[newRevision]": {component: decoder, index: 0, kubeletStopped: true}}]
  - tick: 10
    events: [{clock.advance: 2s}, {pod.containersReady: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 11
    events: [{clock.advance: 2s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
`
	v := recreateViews(t, walk)
	for _, view := range v[9:] {
		found := false
		for _, pod := range view.Pods[v1beta1.DecoderComponent] {
			if pod.Name != "svc-a-decoder-0-default-1" {
				continue
			}
			found = true
			checkProbeConditions(t, pod, view.Tick, true, true, view.Tick == 11)
			checkProbeTime(t, pod, corev1.ContainersReady, v[6].Now)
		}
		require.True(t, found)
	}
}

func TestAPodReadyReportCompletesTheReturningKubeletsProbe(t *testing.T) {
	walk, _, _ := strings.Cut(withPodOnSeparateNode(pairingProbeWalk, "node-b", "svc-a-decoder-0-default-1"), "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 1s}, {"member.capacityLost[newRevision]": {component: decoder, index: 0, kubeletStopped: true}}]
  - tick: 10
    events: [{clock.advance: 2s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
`
	v := recreateViews(t, walk)
	found := false
	for _, pod := range v[9].Pods[v1beta1.DecoderComponent] {
		if pod.Name != "svc-a-decoder-0-default-1" {
			continue
		}
		found = true
		checkProbeConditions(t, pod, 10, true, true, true)
		checkProbeTime(t, pod, corev1.PodReady, v[9].Now)
		checkProbeTime(t, pod, corev1.ContainersReady, v[6].Now)
	}
	require.True(t, found)
}
