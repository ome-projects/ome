package replay

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const rebuildProbeWalk = `scenario: rebuilt-prefill-waits-for-its-ready-report
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine:
        replicas: 12
        image: example.com/runner:v1
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 10%}}
      decoder:
        replicas: 8
        image: example.com/runner:v1
        env: [{name: TEST_STARTUP_DELAY, value: "40"}]
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: 10%}}
    groups: [{components: [engine, decoder], rollingUpdate: {}, maintainRatio: {tolerance: 20}}]
  config: {requeue: 5s, ratioTolerancePercent: 5, instanceReadyTimeout: 30m}
  replicas:
    engine: {nodeName: node-a, terminationGracePeriodSeconds: 60}
    decoder: {nodeName: node-b, terminationGracePeriodSeconds: 60}
timeline:
  - tick: 1
  - tick: 2
    events: [{"spec.planEdit[allGroupsRemoved]": {groups: []}}]
  - tick: 3
    events:
      - spec.templateAnnotations: {annotations: {engine: {version: v2}, decoder: {version: v2}}}
  - tick: 4
  - tick: 5
    events: [{member.recreateStarted: {component: engine, index: 0}}]
  - tick: 6
    events: [{"member.capacityLost[oldRevision]": {component: engine, index: 0, gracePeriodSeconds: 60}}]
  - tick: 7
    events: [{clock.advance: 2s}, {"member.capacityLost[oldRevision]": {component: engine, index: 0, gone: true}}]
  - tick: 8
    events: [{member.surgePodCreated: {component: engine, index: 0, ordinal: 0}}]
  - tick: 9
    events: [{clock.advance: 15s}, {pod.containersReady: {component: engine, index: 0, ordinal: 0}}]
  - tick: 10
    events: [{clock.advance: 5s}]
  - tick: 11
    events: [{member.readyOnTarget: {component: engine, index: 0, ordinal: 0, listedAfter: 2s}}]
  - tick: 12
    events: [{clock.advance: 2s}, {member.oldPodsGone: {component: engine, index: 0}}]
`

func TestRebuiltPodWaitsForTheKubeletAfterItsGateOpens(t *testing.T) {
	var old, replacement *corev1.Pod
	visitDrainTicks(t, rebuildProbeWalk, func(ctx context.Context, d *driver, tick int) {
		if tick > 1 && tick < 8 {
			return
		}
		pod := &corev1.Pod{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}, pod); err != nil {
			t.Fatal(err)
		}
		if tick == 1 {
			old = pod
			return
		}
		if tick == 8 {
			replacement = pod
		}
		if pod.UID == "" || pod.UID == old.UID || pod.UID != replacement.UID || pod.Labels[query.LabelRevisionHash] == old.Labels[query.LabelRevisionHash] {
			t.Fatalf("tick %d got pod %s with revision %s", tick, pod.UID, pod.Labels[query.LabelRevisionHash])
		}
		checkProbeConditions(t, pod, tick, tick >= 9, tick >= 10, tick >= 11)
		checkRebuiltCapacity(t, ctx, d, tick)
		if listed := probePodRouted(t, ctx, d, pod); listed != (tick == 12) {
			t.Errorf("tick %d routed endpoint Ready=%t", tick, listed)
		}
		if tick == 10 {
			if available, _ := query.PodSetPromotable([]*corev1.Pod{pod}, 0, d.clock.Now()); available {
				t.Error("the open gate allowed promotion before PodReady")
			}
			checkProbeTime(t, pod, query.ServingConditionType, d.clock.Now())
		}
	})
}

func checkRebuiltCapacity(t *testing.T, ctx context.Context, d *driver, tick int) {
	t.Helper()
	ir, err := d.replica(ctx, v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	ready, serving := int32(11), int32(11)
	if tick >= 9 {
		ready++
	}
	if tick >= 11 {
		serving++
	}
	if ir.Status.ReadyReplicas != ready || ir.Status.AvailableReplicas != serving || ir.Status.ServingReplicas != serving {
		t.Errorf("tick %d published Ready/available/serving %d/%d/%d, want %d/%d/%d", tick,
			ir.Status.ReadyReplicas, ir.Status.AvailableReplicas, ir.Status.ServingReplicas, ready, serving, serving)
	}
	row := recreateRows(t, ir)[0]
	if (row.Operation != nil) != (tick < 12) {
		t.Errorf("tick %d rebuilt row has operation %+v", tick, row.Operation)
	}
}

func TestReplacementReadyNeedsItsOwnPublishedProbe(t *testing.T) {
	const probe = "pod.containersReady: {component: decoder, index: 0, ordinal: 1}"
	const ready = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	for _, tc := range []struct{ name, replace, with, want string }{
		{"unpublished probe", probe, probe + "}, {" + ready, "before its serving gate opens"},
		{"other side", ready, "pod.ready: {component: engine, index: 0, ordinal: 1}", "before pod.ready"},
		{"source pod", ready, "pod.ready: {component: decoder, index: 0, ordinal: 0}", "before pod.ready"},
		{"early promotion", ready, "member.oldPodsGone: {component: decoder, index: 0}", "still needs PodReady"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runWalk(t, strings.Replace(pairingProbeWalk, tc.replace, tc.with, 1), nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRepeatedProbeKeepsTheContainerClock(t *testing.T) {
	const ready = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	walk := strings.Replace(pairingProbeWalk, ready, "pod.containersReady: {component: decoder, index: 0, ordinal: 1}}, {"+ready, 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 8 {
			return
		}
		pod := &corev1.Pod{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: "svc-a-decoder-0-default-1"}, pod); err != nil {
			t.Fatal(err)
		}
		if !podreadiness.ReadyAndServing(pod) {
			t.Fatal("the replacement did not enter service")
		}
		checkProbeTime(t, pod, corev1.ContainersReady, d.clock.Now().Add(-5*time.Second))
	})
}

func TestProbeAndGateKeepTheirTimesAcrossAClockAdvance(t *testing.T) {
	const target = "{component: decoder, index: 0, ordinal: 1}"
	walk := strings.Replace(pairingProbeWalk, "pod.containersReady: "+target+"}]", "pod.containersReady: "+target+"}, {clock.advance: 1s}]", 1)
	walk = strings.Replace(walk, "{clock.advance: 5s}, {pod.ready: "+target+"}]", "{clock.advance: 4s}, {pod.ready: "+target+"}, {clock.advance: 2s}]", 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 8 {
			return
		}
		pod := &corev1.Pod{}
		if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: "svc-a-decoder-0-default-1"}, pod); err != nil {
			t.Fatal(err)
		}
		now := d.clock.Now()
		checkProbeTime(t, pod, corev1.ContainersReady, now.Add(-7*time.Second))
		checkProbeTime(t, pod, query.ServingConditionType, now.Add(-2*time.Second))
		checkProbeTime(t, pod, corev1.PodReady, now.Add(-2*time.Second))
	})
}

func TestReplacementProbeCannotOpenAnotherPodsGate(t *testing.T) {
	walk, _, _ := strings.Cut(pairingProbeWalk, "  - tick: 8")
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 7 {
			return
		}
		m := d.members[v1beta1.DecoderComponent]
		p := m.podAt(0, 1)
		pod := &corev1.Pod{}
		cli := d.cluster.cli
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *p)}
		if err := cli.Get(ctx, key, pod); err != nil {
			t.Fatal(err)
		}
		if err := cli.Delete(ctx, pod); err != nil {
			t.Fatal(err)
		}
		pod.UID, pod.ResourceVersion = "", ""
		if err := cli.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
		if err := d.reportPodReady(ctx, m, p); err == nil || !strings.Contains(err.Error(), "changed UID") {
			t.Fatalf("Ready report for a different UID got %v", err)
		}
	})
}

func TestReplacementProbeRespectsAnotherServingHold(t *testing.T) {
	walk := strings.Replace(pairingProbeWalk, "pod.ready: {component: decoder, index: 0, ordinal: 1}", "ctrl.resync: {}", 1)
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 7 && tick != 8 {
			return
		}
		cli := d.cluster.cli
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: "svc-a-decoder-0-default-1"}
		if err := cli.Get(ctx, key, pod); err != nil {
			t.Fatal(err)
		}
		hold := podreadiness.Message{UserAgent: podreadiness.WriterDeleteDrain, Key: "deleting"}
		if tick == 7 {
			if err := podreadiness.AddNotReadyKey(ctx, cli, cli, pod, hold); err != nil {
				t.Fatal(err)
			}
			return
		}
		if !podreadiness.ContainsNotReadyKey(pod, hold) || podreadiness.IsServing(pod) || probePodRouted(t, ctx, d, pod) {
			t.Fatalf("the pod must keep its drain while the probe passes, got %+v", pod.Status.Conditions)
		}
	})
}
