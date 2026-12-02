package replay

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestUncordonOpensOnlyTheNamedNode(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ctx := t.Context()
	taint := corev1.Taint{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoSchedule}
	for _, name := range []string{"worker-a", "worker-b"} {
		require.NoError(t, d.writeNode(ctx, name, func(node *corev1.Node) {
			node.Spec.Unschedulable = true
			node.Spec.Taints = []corev1.Taint{taint}
		}))
	}
	require.NoError(t, stageRecovery(t, d, "node.uncordoned: {node: worker-a}"))
	for _, name := range []string{"worker-a", "worker-b"} {
		node := &corev1.Node{}
		require.NoError(t, d.cli.Get(ctx, client.ObjectKey{Name: name}, node))
		require.Equal(t, name == "worker-b", node.Spec.Unschedulable)
		require.Equal(t, []corev1.Taint{taint}, node.Spec.Taints)
	}
	require.ErrorContains(t, stageRecovery(t, d, "node.uncordoned: {node: worker-a}"), "already accepts pods")
	require.Error(t, stageRecovery(t, d, "node.uncordoned: {node: absent}"))
}
