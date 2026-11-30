package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestReplicaChoosesTheFirstAnnotationUpdateDuringANodeOutage(t *testing.T) {
	for _, strategy := range []string{"InPlaceOnly", "RecreatePod"} {
		t.Run(strategy, func(t *testing.T) {
			walk := strings.Replace(withPodOnSeparateNode(podDeletionWalk, "node-a", firstEnginePod), "replicas: 1", "replicas: 2, updateStrategy: {type: "+strategy+", rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}", 1)
			walk += `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}, {spec.templateAnnotations: {annotations: {engine: {release: two}}}}]
  - tick: 3
  - tick: 4
    events: [{ir.straggling: {component: engine, trailing: 1}}]
  - tick: 5
    events: [{ir.converged: {component: engine}}]
`
			views := recreateViews(t, walk)
			before := enginePods(views[0])[firstEnginePod]
			for _, v := range views[2:] {
				a, b := enginePods(v)[firstEnginePod], enginePods(v)[nextEnginePod]
				require.NotNil(t, a)
				require.NotEqual(t, a.Spec.NodeName, b.Spec.NodeName)
				require.Equal(t, before.UID, a.UID)
				require.Equal(t, before.Status.ContainerStatuses, a.Status.ContainerStatuses)
				require.False(t, podreadiness.IsPodReady(a))
				row := engineRow(t, v, 0)
				require.Equal(t, v1beta1.OMENativeInstanceUpdating, row.Phase)
				require.NotNil(t, row.Operation)
				require.Empty(t, b.Annotations["release"])
				require.True(t, podreadiness.IsPodReady(b))
				if v.Tick == 3 {
					require.False(t, podreadiness.IsServing(a))
				}
				if strategy == "InPlaceOnly" {
					require.Equal(t, "two", a.Annotations["release"])
					require.Equal(t, "InPlace", row.Operation.Step)
				} else {
					require.Empty(t, a.Annotations["release"])
					require.Equal(t, "Drain", row.Operation.Step)
				}
			}
		})
	}
}

func TestAProbeEditWaitsForTheUnavailablePod(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1", "replicas: 2, updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}", 1)
	walk = strings.Replace(walk, "nodeName: node-a", "nodeName: node-b, podNodes: {"+firstEnginePod+": [node-a]}", 1)
	walk += `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
      - spec.templateAnnotations: {readinessProbes: {engine: {exec: {command: ['true']}}}}
  - tick: 3
  - tick: 4
    events: [{ir.straggling: {component: engine, trailing: 1}}]
  - tick: 5
    events: [{ir.converged: {component: engine}}]
`
	views := recreateViews(t, walk)
	initial := enginePods(views[0])
	require.NotNil(t, views[1].Replicas[v1beta1.EngineComponent].Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe)
	for _, view := range views[2:] {
		pods := enginePods(view)
		peer := pods[nextEnginePod]
		require.Equal(t, initial[nextEnginePod].UID, peer.UID, "the healthy peer must wait at tick %d", view.Tick)
		require.Nil(t, peer.Spec.Containers[0].ReadinessProbe)
		require.True(t, podreadiness.IsPodReady(peer))
		pod := pods[firstEnginePod]
		require.Equal(t, initial[firstEnginePod].UID, pod.UID)
		require.False(t, podreadiness.IsPodReady(pod))
		require.NotNil(t, pod.DeletionTimestamp, "the replica requested deletion of the unavailable pod at tick %d", view.Tick)
	}
}
