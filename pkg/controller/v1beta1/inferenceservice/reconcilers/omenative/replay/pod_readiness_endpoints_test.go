package replay

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

func TestProbeWalkPublishesAvailablePodsFromTheHeadlessService(t *testing.T) {
	walk := strings.Replace(pairingProbeWalk, ", instanceReadyTimeout: 30m", "", 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick < 7 || tick > 8 {
			return
		}
		ir, err := d.replica(ctx, v1beta1.DecoderComponent)
		if err != nil {
			t.Fatal(err)
		}
		comp := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
		set, err := status.AvailablePodSet(ctx, d.cluster.cli, ir.Namespace, query.HeadlessServiceName(ir.NamePrefix(), comp))
		if err != nil {
			t.Fatal(err)
		}
		list, err := d.memberPods(ctx, d.members[ir.Spec.Component])
		if err != nil {
			t.Fatal(err)
		}
		var pods []*corev1.Pod
		for i := range list.Items {
			pods = append(pods, &list.Items[i])
		}
		available, _ := status.CountAvailablePods(pods, set, status.AvailabilityWindow{Now: d.clock.Now()})
		row := recreateRows(t, ir)[0]
		if row.AvailablePodCount != available || ir.Status.AvailableReplicas != 1 || ir.Status.ServingReplicas != 1 {
			t.Errorf("tick %d: %d available pods, replica reports %d and counts %d available and %d serving Instances", tick,
				available, row.AvailablePodCount, ir.Status.AvailableReplicas, ir.Status.ServingReplicas)
		}
	})
}

func TestPodsWithIndividualNodeAssignmentsPublishAvailableEndpoints(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "replicas: 1", "replicas: 2", 1)
	walk = strings.Replace(walk, "nodeName: node-a", "podNodes: {"+firstEnginePod+": [node-a], "+nextEnginePod+": [node-b]}", 1)
	walk += `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
`
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 2 {
			return
		}
		ir, err := d.replica(ctx, v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		pass, err := d.replicaConsult(ctx, ir)
		if err != nil {
			t.Fatal(err)
		}
		if got, observed := ir.Status.AvailableReplicas, pass.status.AvailableReplicas; got != 1 || observed != 1 {
			t.Fatalf("at tick 2 the service replay reports %d available engines and the replica counts %d, want one engine on the healthy node", got, observed)
		}
	})
}
