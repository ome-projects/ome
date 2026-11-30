package replay

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

func TestTheHeadlessServiceBacksAvailablePodsDuringAnOutage(t *testing.T) {
	for _, tc := range []struct{ name, walk, stop string }{
		{"one runner", strings.Replace(withPodOnSeparateNode(podDeletionWalk, "node-a", firstEnginePod), "replicas: 1", "replicas: 4", 1), "component: engine, index: 0"},
		{"a gang", strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {nodeName: node-b, podNodes: {svc-a-engine-1-leader-0: [node-a]}}\n    decoder: {nodeName: node-b}\n  config:", 1), "component: engine, index: 1, runner: leader, ordinal: 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := tc.walk + "  - tick: 2\n    events:\n      - member.capacityLost: {" + tc.stop + ", kubeletStopped: true}\n"
			visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
				m := d.members[v1beta1.EngineComponent]
				ir, err := d.replica(ctx, m.component)
				require.NoError(t, err)
				pods, err := d.memberPods(ctx, m)
				require.NoError(t, err)
				service := query.HeadlessServiceName(ir.NamePrefix(), v1beta1convert.ComponentTypeToWorkload(m.component))
				observed, err := status.AvailablePodSet(ctx, d.cluster.cli, ir.Namespace, service)
				require.NoError(t, err)
				counts := map[int32]int32{}
				for i := range pods.Items {
					pod := &pods.Items[i]
					index, ok := query.InstanceIdxFromLabels(pod)
					require.True(t, ok)
					n, _ := status.CountAvailablePods([]*corev1.Pod{pod}, observed, status.AvailabilityWindow{Now: d.clock.Now(), MinReadySeconds: ir.Spec.MinReadySeconds})
					counts[index] += n
				}
				for _, row := range ir.Status.InstanceStatuses {
					require.Equal(t, counts[row.Index], row.AvailablePodCount, "tick %d Instance %d", tick, row.Index)
				}
				require.NotEmpty(t, observed)
			})
		})
	}
}
