package replay

import (
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestAReportOnTheOldPodKeepsTheNewPodsWait(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - member.surgePodCreated: {component: engine, index: 0, waiting: ImagePullBackOff}
  - tick: 3
    events:
      - member.readyOnTarget: {component: engine, index: 0, image: registry.example.com/runtime:v1}
`
	views := recreateViews(t, walk)
	for _, v := range views[1:] {
		ir := v.Replicas[v1beta1.EngineComponent]
		op := ir.Status.InstanceStatuses[0].Operation
		require.NotNil(t, op)
		require.Equal(t, "ImagePullBackOff", op.Waiting)
	}
}
