package replay

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestCreateKeepsThePodThatHasPassedItsProbe(t *testing.T) {
	const walk = `scenario: first-probe-before-an-image-edit
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 1, image: example.com/runner:v1}
  config: {requeue: 5s}
  replicas:
    engine: {current: none, nodeName: node-a}
timeline:
  - tick: 1
    events: [{pod.containersReady: {component: engine, index: 0, ordinal: 0}}]
  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/runner:v2}}]
  - tick: 3
    events: [{pod.ready: {component: engine, index: 0, ordinal: 0}}]
`
	var first corev1.Pod
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		var pod corev1.Pod
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}
		if err := d.cluster.cli.Get(ctx, key, &pod); err != nil {
			t.Fatal(err)
		}
		if tick == 1 {
			first = pod
		}
		if pod.UID == "" || pod.UID != first.UID || pod.Spec.Containers[0].Image != "example.com/runner:v1" {
			t.Fatalf("tick %d has pod %s with image %s", tick, pod.UID, pod.Spec.Containers[0].Image)
		}
		checkProbeConditions(t, &pod, tick, true, tick >= 2, tick == 3)
	})
}

func TestSurgeKeepsItsProbedPodWhenTheSourceIsGone(t *testing.T) {
	const probe = "pod.containersReady: {component: decoder, index: 0, ordinal: 1}"
	walk := strings.Replace(pairingProbeWalk, probe, probe+"}, {pod.stableGone: {component: decoder, index: 0, gone: true}", 1)
	walk = strings.Replace(walk, "pod.ready: {component: decoder, index: 0, ordinal: 1}", "spec.pairingProtocol: {protocol: pair-v3}", 1)
	walk = strings.Replace(walk, "  - tick: 9\n    events: [{spec.pairingProtocol: {protocol: pair-v3}}]", "  - tick: 9", 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 9 {
			return
		}
		m := d.members[v1beta1.DecoderComponent]
		p := m.podAt(0, 1)
		row := m.row(0)
		if p == nil || row == nil || row.target != p.version || row.target == m.target {
			t.Fatal("the decoder lost its attempt on version 2 before its only pod could report Ready")
		}
	})
}
