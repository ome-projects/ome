package replay

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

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

// The headless Service records which pods are available during an outage.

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

// A rebuilt pod must finish its readiness window before the replica promotes it.

func TestRebuildPublishesReadyBeforeItsReplicaPromotes(t *testing.T) {
	const ready = "member.readyOnTarget: {component: engine, index: 0, ordinal: 0, listedAfter: 2s}"
	const finish = "member.oldPodsGone: {component: engine, index: 0}"
	walk, _, _ := strings.Cut(rebuildProbeWalk, "  - tick: 12")
	walk = strings.Replace(walk, ready+"}]", ready+"}, {"+finish+"}]", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "replica to promote") {
		t.Fatalf("the replica still reads the rebuilt pod as unready, got %v", err)
	}
}

func TestRebuildWaitsForItsReadyWindow(t *testing.T) {
	walk, _, _ := strings.Cut(rebuildProbeWalk, "  - tick: 12")
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 11 {
			return
		}
		ir, err := d.replica(ctx, v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		ir.Spec.MinReadySeconds = 10
		if err := d.cluster.cli.Update(ctx, ir); err != nil {
			t.Fatal(err)
		}
		index := int32(0)
		ev := TimelineEvent{ID: "member.oldPodsGone", Args: EventArgs{Index: &index, Component: string(ir.Spec.Component)}}
		if _, err := applyOldPodsGone(ctx, d, ev); err == nil || !strings.Contains(err.Error(), "replica to promote") {
			t.Fatalf("the rebuilt pod has served for zero of its ten required seconds, got %v", err)
		}
	})
}

// Creating or replacing a pod preserves the probe it already passed.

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

// A replacement reports readiness against the protocol its replica has received.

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

// The pod needs a report from its kubelet after a restart or a wait.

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

// A returning kubelet reports readiness for its own container and pod.

func TestReturningKubeletReportsOnlyItsContainer(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 45}", "engine: {nodeName: node-a, pods: [{index: 0, ready: false}]}", 1)
	walk += `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{member.readyOnTarget: {component: engine, index: 0, containersOnly: true}}]
`
	views := recreateViews(t, walk)
	pod := enginePods(views[2])[firstEnginePod]
	require.True(t, podreadiness.IsContainersReady(pod))
	require.False(t, podreadiness.IsServing(pod))
	require.False(t, podreadiness.IsPodReady(pod))
	require.Zero(t, views[2].Replicas[v1beta1.EngineComponent].Status.ServingReplicas)
}

func TestReturningKubeletCompletesItsEarlierProbe(t *testing.T) {
	walk, _, _ := strings.Cut(withPodOnSeparateNode(pairingProbeWalk, "node-b", "svc-a-decoder-0-default-1"), "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 1s}, {"member.capacityLost[newRevision]": {component: decoder, index: 0, kubeletStopped: true}}]
  - tick: 10
    events: [{clock.advance: 2s}, {member.readyOnTarget: {component: decoder, index: 0, ordinal: 1}}]
`
	views := recreateViews(t, walk)
	for _, v := range views[8:] {
		for _, p := range v.Pods[v1beta1.DecoderComponent] {
			if p.Name != "svc-a-decoder-0-default-1" {
				continue
			}
			checkProbeConditions(t, p, v.Tick, true, true, v.Tick == 10)
			checkProbeTime(t, p, corev1.ContainersReady, views[6].Now)
			checkProbeTime(t, p, corev1.PodReady, v.Now)
		}
	}
}

func TestStoppedKubeletKeepsTheReportBeforeThePass(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "engine: {nodeName: node-a, terminationGracePeriodSeconds: 45}", "engine: {nodeName: node-a, pods: [{index: 0, ready: false}]}", 1)
	walk += `  - tick: 2
    events:
      - clock.advance: 1s
      - member.readyOnTarget: {component: engine, index: 0}
      - clock.advance: 2s
      - member.capacityLost: {component: engine, index: 0, kubeletStopped: true}
`
	views := recreateViews(t, walk)
	pod := enginePods(views[1])[firstEnginePod]
	require.True(t, podreadiness.IsContainersReady(pod))
	require.True(t, podreadiness.IsServing(pod))
	require.False(t, podreadiness.IsPodReady(pod))
	require.Equal(t, int32(1), views[1].Replicas[v1beta1.EngineComponent].Status.ReadyReplicas)
}

func TestAContainersReadyReportResumesTheSameKubelet(t *testing.T) {
	walk, _, _ := strings.Cut(withPodOnSeparateNode(pairingProbeWalk, "node-b", "svc-a-decoder-0-default-1"), "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 1s}, {"member.capacityLost[newRevision]": {component: decoder, index: 0, kubeletStopped: true}}]
  - tick: 10
    events: [{clock.advance: 2s}, {pod.containersReady: {component: decoder, index: 0, ordinal: 1}}]
  - tick: 11
    events: [{clock.advance: 2s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
`
	v := recreateViews(t, walk)
	for _, view := range v[9:] {
		found := false
		for _, pod := range view.Pods[v1beta1.DecoderComponent] {
			if pod.Name != "svc-a-decoder-0-default-1" {
				continue
			}
			found = true
			checkProbeConditions(t, pod, view.Tick, true, true, view.Tick == 11)
			checkProbeTime(t, pod, corev1.ContainersReady, v[6].Now)
		}
		require.True(t, found)
	}
}

func TestAPodReadyReportCompletesTheReturningKubeletsProbe(t *testing.T) {
	walk, _, _ := strings.Cut(withPodOnSeparateNode(pairingProbeWalk, "node-b", "svc-a-decoder-0-default-1"), "  - tick: 9")
	walk += `  - tick: 9
    events: [{clock.advance: 1s}, {"member.capacityLost[newRevision]": {component: decoder, index: 0, kubeletStopped: true}}]
  - tick: 10
    events: [{clock.advance: 2s}, {pod.ready: {component: decoder, index: 0, ordinal: 1}}]
`
	v := recreateViews(t, walk)
	found := false
	for _, pod := range v[9].Pods[v1beta1.DecoderComponent] {
		if pod.Name != "svc-a-decoder-0-default-1" {
			continue
		}
		found = true
		checkProbeConditions(t, pod, 10, true, true, true)
		checkProbeTime(t, pod, corev1.PodReady, v[9].Now)
		checkProbeTime(t, pod, corev1.ContainersReady, v[6].Now)
	}
	require.True(t, found)
}
