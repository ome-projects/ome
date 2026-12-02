package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestUnchangedInstanceKeepsItsStoppedKubeletDuringABatch(t *testing.T) {
	walk := strings.Replace(stablePodBackWalk, "timeline:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {"+firstEnginePod+": [node-a]}}\ntimeline:", 1) + `  - tick: 2
    events: [{"member.capacityLost[oldRevision]": {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{"spec.revision[new]": {component: engine, image: registry.example.com/runtime:v2}}]
  - tick: 4
    events: [{ir.straggling: {component: engine, trailing: 1}}]
`
	views := recreateViews(t, walk)
	old := enginePods(views[1])[firstEnginePod]
	after := enginePods(views[3])[firstEnginePod]
	require.False(t, podreadiness.IsPodReady(after))
	require.NotEqual(t, after.Spec.NodeName, enginePods(views[3])[nextEnginePod].Spec.NodeName)
	require.Equal(t, old.UID, after.UID)
	require.Equal(t, old.Status, after.Status)
	require.True(t, podreadiness.IsPodReady(enginePods(views[3])[nextEnginePod]))
}
