package replay

import (
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestAReplacementGetsItsOwnUIDBetweenPasses(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events:
      - member.capacityLost: {component: engine, index: 0, gone: true}
      - pod.stableBack: {component: engine, index: 0}
`
	v := recreateViews(t, walk)
	original := enginePods(v[1])[firstEnginePod]
	replacement := enginePods(v[2])[firstEnginePod]
	require.NotEmpty(t, original.UID)
	require.NotEqual(t, original.UID, replacement.UID)
	require.False(t, podreadiness.IsPodReady(original))
	require.True(t, podreadiness.IsPodReady(replacement))
}
