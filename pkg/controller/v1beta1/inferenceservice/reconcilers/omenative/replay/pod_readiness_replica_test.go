package replay

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestReplacementProbeWaitsForItsReplicaPass(t *testing.T) {
	const ready = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	const deferred = "ir.stale: {component: decoder, lag: status}"
	walk := strings.Replace(pairingProbeWalk, ready, deferred, 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick < 8 {
			return
		}
		var pod corev1.Pod
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: "svc-a-decoder-0-default-1"}
		if err := d.cluster.cli.Get(ctx, key, &pod); err != nil {
			t.Fatal(err)
		}
		if podreadiness.IsServing(&pod) != (tick == 9) || podreadiness.IsPodReady(&pod) {
			t.Errorf("tick %d has gate %t and PodReady %t", tick, podreadiness.IsServing(&pod), podreadiness.IsPodReady(&pod))
		}
	})
	for _, events := range []string{ready + "}, {" + deferred, deferred + "}, {" + ready} {
		_, err := runWalk(t, strings.Replace(pairingProbeWalk, ready, events, 1), nil)
		if err == nil || !strings.Contains(err.Error(), "before its serving gate opens") {
			t.Errorf("kubelet reported Ready while the replica pass waited: %v", err)
		}
	}
}

func TestReplacementProbeFollowsTheProjectedProtocol(t *testing.T) {
	const probe = "pod.containersReady: {component: decoder, index: 0, ordinal: 1}"
	walk := strings.Replace(pairingProbeWalk, probe, probe+"}, {spec.pairingProtocol: {protocol: pair-v3}", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "before its serving gate opens") {
		t.Fatalf("the decoder on protocol version 2 requested PodReady after version 3 reached its replica: %v", err)
	}
}
