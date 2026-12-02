package replay

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestSamePodCanReportItsProbeAfterARestart(t *testing.T) {
	walk, _, _ := strings.Cut(pairingProbeWalk, "  - tick: 9")
	walk = strings.Replace(walk, "    pairingProtocol:", "    containerName: "+constants.MainContainerName+"\n    pairingProtocol:", 1)
	walk += `  - tick: 9
    events: [{clock.advance: 3s}, {pod.canaryRestarted: {component: decoder, index: 0, ordinal: 1, ready: false}}]
  - tick: 10
    events: [{clock.advance: 1s}, {pod.containersReady: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 11
    events: [{clock.advance: 2s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
`
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick < 9 {
			return
		}
		var pod corev1.Pod
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: "svc-a-decoder-0-default-1"}
		if err := d.cluster.cli.Get(ctx, key, &pod); err != nil {
			t.Fatal(err)
		}
		checkProbeConditions(t, &pod, tick, tick >= 10, true, tick == 11)
		if tick == 11 {
			checkProbeTime(t, &pod, corev1.ContainersReady, d.clock.Now().Add(-2*time.Second))
			checkProbeTime(t, &pod, corev1.PodReady, d.clock.Now())
		}
	})
}

func TestPodWaitsForTheKubeletWhenAnotherHoldEnds(t *testing.T) {
	walk, _, _ := strings.Cut(pairingProbeWalk, "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 3s}]
  - tick: 10
    events: [{clock.advance: 5s}]
  - tick: 11
    events: [{clock.advance: 2s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
`
	hold := podreadiness.Message{UserAgent: podreadiness.WriterDeleteDrain, Key: "deleting"}
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick < 8 {
			return
		}
		var pod corev1.Pod
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: "svc-a-decoder-0-default-1"}
		cli := d.cluster.cli
		if err := cli.Get(ctx, key, &pod); err != nil {
			t.Fatal(err)
		}
		switch tick {
		case 8:
			if err := podreadiness.AddNotReadyKey(ctx, cli, cli, &pod, hold); err != nil {
				t.Fatal(err)
			}
		case 9:
			checkProbeConditions(t, &pod, tick, true, false, false)
			checkProbeTime(t, &pod, corev1.PodReady, d.clock.Now())
			if err := podreadiness.RemoveNotReadyKey(ctx, cli, cli, &pod, hold); err != nil {
				t.Fatal(err)
			}
		case 10:
			checkProbeConditions(t, &pod, tick, true, true, false)
		case 11:
			checkProbeConditions(t, &pod, tick, true, true, true)
			checkProbeTime(t, &pod, corev1.PodReady, d.clock.Now())
		}
	})
}
