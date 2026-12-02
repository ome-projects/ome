package replay

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestDecoderContainerReadinessBeforeServing(t *testing.T) {
	const changes = `  - tick: 6
    events: [{'member.capacityLost[oldRevision]': {component: decoder, index: 0}}]
  - tick: 7
    events: [{member.readyOnTarget: {component: decoder, index: 0, containersOnly: true}}]
`
	views := recreateViews(t, decoderSurgeCountWalk+changes)
	v := views[len(views)-1]
	replacement := v.Pods[v1beta1.DecoderComponent][1]
	if !podreadiness.IsContainersReady(replacement) || podreadiness.IsPodReady(replacement) || podreadiness.ReadyAndServing(replacement) {
		t.Fatalf("tick %d needs a ready container whose pod has yet to serve", v.Tick)
	}
	s := v.Replicas[v1beta1.DecoderComponent].Status
	if s.ReadyReplicas != 1 || s.AvailableReplicas != 0 || s.ServingReplicas != 0 {
		t.Fatalf("tick %d has %d ready, %d available and %d serving Instances, want 1, 0 and 0",
			v.Tick, s.ReadyReplicas, s.AvailableReplicas, s.ServingReplicas)
	}
}

func TestDecoderAvailabilityDuringASurge(t *testing.T) {
	visitDrainTicks(t, decoderSurgeCountWalk, func(ctx context.Context, d *driver, tick int) {
		decoder := d.members[v1beta1.DecoderComponent]
		ir, err := d.replica(ctx, decoder.component)
		if err != nil {
			t.Fatal(err)
		}
		headless := query.HeadlessServiceName(ir.NamePrefix(), types.ComponentDecoder)
		listed, err := status.AvailablePodSet(ctx, d.cluster.cli, ir.Namespace, headless)
		if err != nil {
			t.Fatal(err)
		}
		pods, err := d.memberPods(ctx, decoder)
		if err != nil {
			t.Fatal(err)
		}
		var observed []*corev1.Pod
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.Status.PodIP == "" || pod.Spec.NodeName == "" {
				t.Fatalf("tick %d: decoder pod %s needs an address and a node", tick, pod.Name)
			}
			observed = append(observed, pod)
		}
		available, _ := status.CountAvailablePods(observed, listed, status.AvailabilityWindow{Now: d.clock.Now()})
		if available != 1 || ir.Status.AvailableReplicas != available {
			t.Errorf("tick %d: the headless Service and pods give %d available, replica reports %d, want 1",
				tick, available, ir.Status.AvailableReplicas)
		}
	})
}

func checkDecoderSurgePods(t *testing.T, tick int, row v1beta1.OMENativeInstanceStatus, source, old, replacement *corev1.Pod) {
	t.Helper()
	oldIndex, oldOK := query.InstanceIdxFromLabels(old)
	targetIndex, targetOK := query.InstanceIdxFromLabels(replacement)
	if row.Index != 0 || !oldOK || !targetOK || oldIndex != row.Index || targetIndex != row.Index {
		t.Fatalf("tick %d puts the decoder row at %d and its pods at %d and %d, want index 0", tick, row.Index, oldIndex, targetIndex)
	}
	if old.Spec.NodeName == "" || replacement.Spec.NodeName == "" {
		t.Fatalf("tick %d needs both decoder pods on a node before their containers start", tick)
	}
	if source.UID == "" || replacement.UID == "" || old.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(row.RunningRevision) ||
		old.UID != source.UID || old.Labels[query.LabelRevisionHash] != source.Labels[query.LabelRevisionHash] ||
		replacement.UID == source.UID || replacement.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(row.TargetRevision) {
		t.Fatalf("tick %d has the wrong decoder pods for %s and %s: %s and %s", tick, row.RunningRevision, row.TargetRevision, old.Name, replacement.Name)
	}
}
