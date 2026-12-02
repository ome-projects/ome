package replay

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestResizeBindsTheDeclaredNodeAtStartup(t *testing.T) {
	for _, tc := range []struct {
		name, nodes, want string
		replace           bool
	}{
		{"first pod", "[node-b, node-c]", "node-b", false},
		{"replacement before startup", "[node-b, node-c]", "node-c", true},
		{"replacement uses the default", "[node-b]", "node-a", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkResizePodNode(t, tc.nodes, tc.want, tc.replace)
		})
	}
}

const ninthDecoderPod = "svc-a-decoder-8-default-0"

func resizeWalkWithPodNodes(nodes string) string {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	placement := fmt.Sprintf("workloadResize: true, nodeName: node-a, podNodes: {%s: %s}", ninthDecoderPod, nodes)
	return strings.Replace(e.serviceWalk(), "workloadResize: true", placement, 1)
}

func TestResizeRejectsAnOutageBeforeStartup(t *testing.T) {
	walk := resizeWalkWithPodNodes("[node-b]") + `  - tick: 3
    events: [{member.capacityLost: {component: decoder, index: 8, kubeletStopped: true}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, ninthDecoderPod+" must be assigned to a node")
}

func TestResizeListsTheGangOnItsDeclaredNodes(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	_, walk := resizeWithWorkers(e, 1)
	const leader, worker = "svc-a-decoder-8-leader-0", "svc-a-decoder-8-worker-0"
	placement := fmt.Sprintf("workloadResize: true, podNodes: {%s: [node-b], %s: [node-c]}", leader, worker)
	walk = strings.Replace(walk, "workloadResize: true", placement, 1) + `  - tick: 3
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
`
	view := lastTick(t, walk)
	pods := query.BucketPodsByInstanceIdx(view.Pods[e.component])[8]
	require.Len(t, pods, 2)
	byName := query.IndexPodsByName(pods)
	require.Contains(t, byName, leader)
	require.Contains(t, byName, worker)
	require.Equal(t, "node-b", byName[leader].Spec.NodeName)
	require.Equal(t, "node-c", byName[worker].Spec.NodeName)
	for _, pod := range pods {
		require.True(t, isReady(pod))
	}
	svc := query.PerRevisionServiceName(view.Service.Name, v1beta1convert.ComponentTypeToWorkload(e.component), byName[leader].Labels[query.LabelRevisionHash])
	var addresses []string
	for _, slice := range view.EndpointSlices {
		if slice.Labels[discoveryv1.LabelServiceName] != svc {
			continue
		}
		for _, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.UID == byName[leader].UID {
				addresses = append(addresses, ep.Addresses...)
			}
		}
	}
	require.Len(t, addresses, 1, "the ready leader needs a routed address")
	require.NotEmpty(t, byName[leader].Status.PodIP)
	require.Equal(t, byName[leader].Status.PodIP, addresses[0])
	require.NotEmpty(t, byName[worker].Status.PodIP)
	require.NotEqual(t, byName[leader].Status.PodIP, byName[worker].Status.PodIP)
}

func checkResizePodNode(t *testing.T, nodes, want string, replace bool) {
	t.Helper()
	walk := resizeWalkWithPodNodes(nodes) + `  - tick: 3
  - tick: 4
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
  - tick: 5
    events: [{member.capacityLost: {component: decoder, index: 8, kubeletStopped: true}}]
`
	var previous *corev1.Pod
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick == 1 {
			return
		}
		pod := &corev1.Pod{}
		require.NoError(t, d.cluster.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: ninthDecoderPod}, pod))
		require.NotEmpty(t, pod.UID)
		if previous != nil {
			require.Equal(t, replace && tick == 3, pod.UID != previous.UID, "UID change at tick %d", tick)
		}
		if tick < 4 {
			require.Empty(t, pod.Spec.NodeName, "node before startup at tick %d", tick)
			require.Empty(t, pod.Status.PodIP)
			require.Empty(t, pod.Status.ContainerStatuses)
		} else {
			require.Equal(t, want, pod.Spec.NodeName, "node at tick %d", tick)
			require.NotEmpty(t, pod.Status.PodIP)
			require.Len(t, pod.Status.ContainerStatuses, 1)
			require.True(t, pod.Status.ContainerStatuses[0].Ready)
			require.Equal(t, tick == 4, isReady(pod))
		}
		if tick == 2 && replace {
			require.NoError(t, d.dropStoredPod(t.Context(), ninthDecoderPod))
		}
		previous = pod
	})
}
