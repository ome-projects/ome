package replay

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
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

type readinessPodRead struct {
	client.Client
	pod  *corev1.Pod
	err  error
	keys []client.ObjectKey
}

// Get records the pod read even when the API refuses it.
func (r *readinessPodRead) Get(_ context.Context, key client.ObjectKey, object client.Object, _ ...client.GetOption) error {
	r.keys = append(r.keys, key)
	if r.err == nil {
		r.pod.DeepCopyInto(object.(*corev1.Pod))
	}
	return r.err
}

// Each report reads the same named pod from the API at a known instant.
func newReadinessDriver() (*driver, *readinessPodRead) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: firstEnginePod, UID: "first"},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
	}
	reader := &readinessPodRead{pod: pod}
	d := &driver{opts: Options{Namespace: pod.Namespace, ServiceName: "svc-a"}, clock: clocktesting.NewFakeClock(time.Unix(60, 0).UTC()), cluster: &cluster{cli: reader}}
	return d, reader
}

func TestContainersReadyChecksThePublishedPodBeforeTheProbe(t *testing.T) {
	const needsNode = "replay: " + firstEnginePod + " needs a live pod assigned to a node"
	const passed = "replay: pod " + firstEnginePod + " has already passed its probe or opened its serving gate"
	const changed = "replay: pod " + firstEnginePod + " changed UID after its probe"
	const missing = "replay: pod " + firstEnginePod + " has no kubelet readiness report"
	for _, tc := range []struct {
		name    string
		prepare func(*podState, *readinessPodRead)
		want    string
	}{
		{"read failure before publication", func(p *podState, r *readinessPodRead) {
			p.published = false
			r.err = errors.New("read refused")
		}, "read refused"},
		{"unpublished", func(p *podState, _ *readinessPodRead) { p.published = false }, needsNode},
		{"no node before a changed UID", func(p *podState, r *readinessPodRead) {
			r.pod.Spec.NodeName = ""
			p.probe = &podProbe{uid: "other"}
		}, needsNode},
		{"deleting", func(_ *podState, r *readinessPodRead) { r.pod.DeletionTimestamp = &metav1.Time{} }, needsNode},
		{"failed", func(_ *podState, r *readinessPodRead) { r.pod.Status.Phase = corev1.PodFailed }, needsNode},
		{"succeeded", func(_ *podState, r *readinessPodRead) { r.pod.Status.Phase = corev1.PodSucceeded }, needsNode},
		{"new UID before a repeated report", func(p *podState, _ *readinessPodRead) {
			p.probe = &podProbe{uid: "other"}
			p.ready = true
		}, changed},
		{"repeat before checking the gate or conditions", func(p *podState, _ *readinessPodRead) {
			p.probe = &podProbe{uid: "first"}
			p.ready, p.serving = true, true
		}, ""},
		{"already ready", func(p *podState, _ *readinessPodRead) { p.ready = true }, passed},
		{"already serving", func(p *podState, _ *readinessPodRead) { p.serving = true }, passed},
		{"no PodReady condition", func(_ *podState, r *readinessPodRead) {
			r.pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.ContainersReady}}
		}, missing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, reader := newReadinessDriver()
			p := podState{published: true}
			tc.prepare(&p, reader)
			want := p
			if p.probe != nil {
				probe := *p.probe
				want.probe = &probe
			}
			err := d.reportContainersReady(t.Context(), reader.pod.Name, &p)
			require.Equal(t, []client.ObjectKey{client.ObjectKeyFromObject(reader.pod)}, reader.keys)
			requireReadinessError(t, err, tc.want)
			if reader.err != nil {
				require.Same(t, reader.err, err)
			}
			require.Equal(t, want, p)
		})
	}
}

// A rejected report keeps the text that the replay returns to the caller.
func requireReadinessError(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" {
		require.NoError(t, err)
		return
	}
	require.EqualError(t, err, want)
}

func TestContainersReadyKeepsTheFirstPodCondition(t *testing.T) {
	for _, priorProbe := range []bool{false, true} {
		d, reader := newReadinessDriver()
		now := d.clock.Now()
		first := podCondition(corev1.PodReady, false, now.Add(-time.Second))
		first.Message = "waiting for the gate"
		reader.pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.ContainersReady}, first, podCondition(corev1.PodReady, true, now)}
		p := podState{published: true, serving: true, kubeletStopped: true}
		want := podProbe{uid: reader.pod.UID, ready: first}
		if priorProbe {
			p.kubeletStopped = false
			want.ready.Message = "earlier probe"
			want.gate = podCondition(query.ServingConditionType, true, now)
			existing := want
			p.probe = &existing
		}
		require.NoError(t, d.reportContainersReady(t.Context(), reader.pod.Name, &p))
		require.Equal(t, []client.ObjectKey{client.ObjectKeyFromObject(reader.pod)}, reader.keys)
		require.Equal(t, &want, p.probe)
		require.True(t, p.ready && p.runner.Ready && p.serving)
		require.False(t, p.kubeletStopped)
		require.Equal(t, now, p.readyAt)
		require.Equal(t, now, p.containersReadyAt)
		require.Equal(t, now, p.runner.State.Running.StartedAt.Time)
	}
}

func TestGangGateObservationWaitsForAProbedPod(t *testing.T) {
	for _, tc := range []struct {
		name string
		keep bool
		pods []podState
	}{
		{"replica keeps its status", true, []podState{{probeReady: true}}},
		{"no pod has passed its probe", false, []podState{{}}},
		{"probed pod already serving", false, []podState{{probeReady: true, serving: true}}},
		{"only a terminating pod has passed", false, []podState{{probeReady: true, terminating: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, reader := newReadinessDriver()
			reader.err = errors.New("unexpected API read")
			m := &member{keepStatus: tc.keep, pods: tc.pods}
			require.NoError(t, d.observeGangGates(t.Context(), m))
			require.Empty(t, reader.keys)
		})
	}
}

type gangPodLists struct {
	client.Client
	reads    []string
	passPods func(*corev1.PodList) error
	livePods func(*corev1.PodList) error
}

// List separates the pods in the replica's copy from those read back from the live API.
func (r *gangPodLists) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	switch items := list.(type) {
	case *v1beta1.InferenceReplicaList:
		// A replica awaiting another finalizer leaves the supplied pod conditions intact.
		for i := range items.Items {
			items.Items[i].DeletionTimestamp = &metav1.Time{Time: time.Unix(30, 0).UTC()}
			items.Items[i].Finalizers = []string{"example.com/cleanup"}
		}
	case *corev1.PodList:
		if len(opts) == 0 {
			r.reads = append(r.reads, "replica")
			return r.passPods(items)
		}
		if len(r.reads) != 0 {
			r.reads = append(r.reads, "live")
			return r.livePods(items)
		}
	}
	return nil
}

func TestGangGateObservationReadsBothPodListsInOrder(t *testing.T) {
	bothReads := []string{"replica", "live"}
	keepPods := func(*corev1.PodList) error { return nil }
	losePod := func(pods *corev1.PodList) error {
		pods.Items = nil
		return nil
	}
	replacePod := func(pods *corev1.PodList) error {
		pods.Items[0].UID = "replacement"
		return nil
	}
	for _, tc := range []struct {
		name                                            string
		livePods                                        func(*corev1.PodList) error
		copyError, missing, open, emptyUID, wantServing bool
		wantError                                       string
		wantReads                                       []string
	}{
		{name: "replica pass fails", copyError: true, livePods: keepPods, wantError: "replica read refused", wantReads: []string{"replica"}},
		{name: "live list fails", livePods: func(*corev1.PodList) error { return errors.New("live read refused") }, wantError: "replay: list pods of engine: live read refused", wantReads: bothReads},
		{name: "another pod has the name", open: true, livePods: replacePod, wantReads: bothReads},
		{name: "pod missing from the replica pass", missing: true, open: true, livePods: keepPods, wantReads: bothReads},
		{name: "replica kept the gate closed", livePods: keepPods, wantReads: bothReads},
		{name: "live list lost the pod", open: true, livePods: losePod, wantReads: bothReads},
		{name: "empty UID matches an absent live entry", emptyUID: true, open: true, livePods: losePod, wantServing: true, wantReads: bothReads},
		{name: "replica opened the same pod", open: true, livePods: keepPods, wantServing: true, wantReads: bothReads},
	} {
		t.Run(tc.name, func(t *testing.T) {
			visitDrainTicks(t, podDeletionWalk, func(ctx context.Context, d *driver, _ int) {
				m := d.members[v1beta1.EngineComponent]
				p := &m.pods[0]
				p.probeReady, p.serving = true, false
				reader := &gangPodLists{Client: d.cluster.cli, livePods: tc.livePods}
				reader.passPods = func(pods *corev1.PodList) error {
					if tc.copyError {
						return errors.New("replica read refused")
					}
					require.Len(t, pods.Items, 1)
					pods.Items[0].Status.Conditions = []corev1.PodCondition{podCondition(query.ServingConditionType, tc.open, d.clock.Now())}
					if tc.emptyUID {
						pods.Items[0].UID = ""
					}
					if tc.missing {
						pods.Items = nil
					}
					return nil
				}
				d.cluster.cli = reader
				err := d.observeGangGates(ctx, m)
				requireReadinessError(t, err, tc.wantError)
				require.Equal(t, tc.wantReads, reader.reads)
				require.Equal(t, tc.wantServing, p.serving)
			})
		})
	}
}

func TestGangGateObservationReturnsTheErrorFromTheReplicaPodList(t *testing.T) {
	visitDrainTicks(t, podDeletionWalk, func(ctx context.Context, d *driver, _ int) {
		m := d.members[v1beta1.EngineComponent]
		m.pods[0].probeReady, m.pods[0].serving = true, false
		reader := &gangPodLists{Client: d.cluster.cli}
		invalidTime := metav1.Unix(1<<40, 0)
		wire, err := invalidTime.MarshalJSON()
		require.NoError(t, err)
		var decoded metav1.Time
		decodeError := decoded.UnmarshalJSON(wire)
		require.Error(t, decodeError)
		reader.passPods = func(pods *corev1.PodList) error {
			// The replica reconciles in its own namespace. Only the following list reads the malformed pod.
			d.opts.Namespace = "other"
			pod := pods.Items[0].DeepCopy()
			pod.Namespace, pod.CreationTimestamp = d.opts.Namespace, invalidTime
			pods.Items = append(pods.Items, *pod)
			return nil
		}
		d.cluster.cli = reader
		reader.livePods = func(*corev1.PodList) error { return errors.New("unexpected live read") }
		require.EqualError(t, d.observeGangGates(ctx, m), decodeError.Error())
		require.Equal(t, []string{"replica"}, reader.reads)
		require.False(t, m.pods[0].serving)
	})
}

func TestGangGateObservationChecksEachProbedPodByName(t *testing.T) {
	visitDrainTicks(t, gangWalk, func(ctx context.Context, d *driver, _ int) {
		m := d.members[v1beta1.EngineComponent]
		for i := range m.pods {
			m.pods[i].serving = false
			m.pods[i].probeReady = i != 1
		}
		m.pods[2].terminating = true
		last := len(m.pods) - 1
		m.pods[last].serving = true
		closed := d.podName(m.component, m.pods[last])
		reader := &gangPodLists{Client: d.cluster.cli}
		reader.passPods = func(pods *corev1.PodList) error {
			for i := range pods.Items {
				p := &pods.Items[i]
				p.Status.Conditions = []corev1.PodCondition{podCondition(query.ServingConditionType, p.Name != closed, d.clock.Now())}
			}
			return nil
		}
		reader.livePods = func(pods *corev1.PodList) error {
			for i := range pods.Items {
				if pods.Items[i].Name == d.podName(m.component, m.pods[0]) {
					pods.Items[i].UID = "replacement"
				}
			}
			return nil
		}
		d.cluster.cli = reader
		require.NoError(t, d.observeGangGates(ctx, m))
		for i, p := range m.pods {
			require.Equal(t, i >= 2, p.serving, "pod %s", d.podName(m.component, p))
		}
	})
}

func TestSyncPodProbeKeepsTheReadinessTimeOfItsWriter(t *testing.T) {
	d, reader := newReadinessDriver()
	now := d.clock.Now()
	before := now.Add(-time.Second)
	report := podCondition(corev1.PodReady, true, before)
	report.Message = "earlier report"
	unknown := corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionUnknown, Reason: "Waiting"}
	closed := podCondition(corev1.PodReady, false, now)
	unready := podCondition(corev1.PodReady, false, before)
	current, next := &memberVersion{image: "first"}, &memberVersion{image: "second"}
	drain := []rowState{{running: current, draining: next}}
	for _, tc := range []struct {
		name        string
		state       podState
		imageRoll   bool
		rows        []rowState
		input, want corev1.PodCondition
		read        bool
	}{
		{"image update with a stopped kubelet", podState{kubeletStopped: true}, true, nil, report, report, false},
		{"stopped kubelet outside an image update", podState{kubeletStopped: true}, false, nil, report, unready, false},
		{"active kubelet during an image update", podState{}, true, nil, report, unready, false},
		{"unready before draining", podState{draining: true}, false, nil, report, unready, false},
		{"unknown report stays unknown", podState{}, false, nil, unknown, unknown, false},
		{"false report keeps its own time", podState{}, false, nil, closed, closed, false},
		{"draining ready pod", podState{ready: true, draining: true}, false, nil, report, report, false},
		{"terminating ready pod", podState{ready: true, terminating: true}, false, nil, report, report, false},
		{"draining source outside service", podState{ready: true, version: current}, false, drain, report, closed, false},
		{"replacement checks its gate", podState{ready: true, version: next}, false, drain, report, closed, true},
		{"serving source checks its gate", podState{ready: true, serving: true, version: current}, false, drain, report, closed, true},
		{"row without a drain", podState{ready: true, version: current}, false, []rowState{{running: current}}, report, closed, true},
		{"no row and a closed gate", podState{ready: true}, false, nil, unknown, unknown, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader.keys = nil
			p := tc.state
			p.probe = &podProbe{uid: reader.pod.UID, ready: tc.input}
			p.readyAt = before
			m := &member{component: v1beta1.EngineComponent, imageRoll: tc.imageRoll, rows: tc.rows}
			require.NoError(t, d.syncPodProbe(t.Context(), m, &p))
			require.Equal(t, tc.want, p.probe.ready)
			var keys []client.ObjectKey
			if tc.read {
				keys = []client.ObjectKey{client.ObjectKeyFromObject(reader.pod)}
			}
			require.Equal(t, keys, reader.keys)
		})
	}
}

func TestSyncPodProbeReturnsTheReadErrorBeforeChangingReady(t *testing.T) {
	d, reader := newReadinessDriver()
	reader.err = errors.New("gate read refused")
	report := podCondition(corev1.PodReady, true, d.clock.Now().Add(-time.Second))
	p := podState{ready: true, probe: &podProbe{uid: reader.pod.UID, ready: report}}
	err := d.syncPodProbe(t.Context(), &member{component: v1beta1.EngineComponent}, &p)
	require.Same(t, reader.err, err)
	require.EqualError(t, err, "gate read refused")
	require.Equal(t, report, p.probe.ready)
}

func TestTargetPodReadinessSetsOnlyTheStagedTimes(t *testing.T) {
	d, _ := newReadinessDriver()
	now := d.clock.Now()
	before := now.Add(-time.Second)
	for _, tc := range []struct {
		name                                    string
		workers                                 int32
		ready, serving, waiting, containersOnly bool
		wantReadyAt                             time.Time
		skip                                    bool
	}{
		{name: "ready gang pod already serving", workers: 1, ready: true, serving: true, wantReadyAt: before, skip: true},
		{name: "gang pod first becomes ready", workers: 1, waiting: true, wantReadyAt: now},
		{name: "gang pod starts its serving window", workers: 1, ready: true, wantReadyAt: now},
		{name: "gang pod already waiting for service", workers: 1, ready: true, waiting: true, wantReadyAt: before},
		{name: "single pod keeps its ready time", ready: true, wantReadyAt: before},
		{name: "containers start before service", workers: 1, containersOnly: true, wantReadyAt: now},
		{name: "container report keeps an open gate", serving: true, containersOnly: true, wantReadyAt: now},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &member{workers: tc.workers}
			p := podState{ready: tc.ready, readyAt: before, serving: tc.serving, servingAt: before, waitForServing: tc.waiting, listedAfter: time.Second, probeReady: true}
			ev := TimelineEvent{Args: EventArgs{ContainersOnly: tc.containersOnly}}
			require.NoError(t, d.readyTargetPodState(t.Context(), m, &p, ev, 2*time.Second, now))
			require.True(t, p.ready)
			require.Equal(t, tc.wantReadyAt, p.readyAt)
			require.Equal(t, tc.skip, p.probeReady)
			require.Equal(t, tc.waiting || tc.containersOnly, p.waitForServing)
			require.Equal(t, !tc.skip, p.runner.Ready)
			if tc.skip {
				require.Nil(t, p.runner.State.Running)
				require.Zero(t, p.containersReadyAt)
			} else {
				require.Equal(t, now, p.runner.State.Running.StartedAt.Time)
				require.Equal(t, now, p.containersReadyAt)
			}
			writesGate := !tc.containersOnly && !tc.skip
			require.Equal(t, tc.serving || writesGate, p.serving)
			require.Equal(t, writesGate, p.publishedServing)
			if writesGate {
				require.Equal(t, 2*time.Second, p.listedAfter)
				require.Equal(t, now, p.servingAt)
			} else {
				require.Equal(t, time.Second, p.listedAfter)
				require.Equal(t, before, p.servingAt)
			}
		})
	}
}

func TestTargetPodRecordsTheEndpointDelayBeforeTheReadyReport(t *testing.T) {
	const needsProbe = "replay: pod " + firstEnginePod + " needs a successful probe on this pod before pod.ready"
	const closed = "replay: pod " + firstEnginePod + " cannot report Ready before its serving gate opens"
	const changed = "replay: pod " + firstEnginePod + " changed UID after its probe"
	for _, tc := range []struct {
		name                         string
		leaving, replacing, canServe bool
		want                         string
	}{
		{name: "draining pod", leaving: true, want: needsProbe},
		{name: "different UID", replacing: true, want: changed},
		{name: "gate still closed", want: closed},
		{name: "pod ready to serve", canServe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, r := newReadinessDriver()
			now := d.clock.Now()
			p := podState{ready: true, draining: tc.leaving, probe: &podProbe{uid: r.pod.UID}}
			m := &member{component: v1beta1.EngineComponent, keepStatus: true, rows: []rowState{{waiting: "probe"}}}
			r.pod.Status.Conditions = []corev1.PodCondition{
				podCondition(corev1.ContainersReady, true, now),
				podCondition(query.ServingConditionType, tc.canServe, now),
			}
			if tc.replacing {
				r.pod.UID = "replacement"
			}
			err := d.readyTargetPodState(t.Context(), m, &p, TimelineEvent{}, time.Second, now)
			requireReadinessError(t, err, tc.want)
			require.Equal(t, time.Second, p.listedAfter)
			require.Equal(t, tc.canServe, p.podReady())
			if tc.canServe {
				require.Equal(t, now, p.podReadySince())
				require.Empty(t, m.rows[0].waiting)
			} else {
				require.Equal(t, "probe", m.rows[0].waiting)
			}
		})
	}
}

func TestTargetPodResumesItsSeparateProbeBeforeCheckingTheGang(t *testing.T) {
	d, reader := newReadinessDriver()
	m := &member{component: v1beta1.EngineComponent, workers: 1}
	now := d.clock.Now()
	for _, tc := range []struct {
		name                                        string
		stopped, runnerReady, ready, containersOnly bool
		wantError                                   string
	}{
		{"returning kubelet with a ready runner", true, true, false, false, "gate read refused"},
		{"returning kubelet with an unready runner", true, false, true, false, ""},
		{"active kubelet keeps its readiness", false, false, true, false, "gate read refused"},
		{"container report waits for pod readiness", true, true, false, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader.keys = nil
			reader.err = errors.New("gate read refused")
			p := podState{ready: tc.ready, serving: true, kubeletStopped: tc.stopped, probe: &podProbe{uid: reader.pod.UID}, runner: corev1.ContainerStatus{Ready: tc.runnerReady}}
			ev := TimelineEvent{Args: EventArgs{ContainersOnly: tc.containersOnly}}
			err := d.readyTargetPodState(t.Context(), m, &p, ev, time.Second, now)
			requireReadinessError(t, err, tc.wantError)
			require.False(t, p.kubeletStopped)
			require.True(t, p.ready)
			if tc.wantError != "" {
				require.Equal(t, []client.ObjectKey{client.ObjectKeyFromObject(reader.pod)}, reader.keys)
			} else {
				require.Empty(t, reader.keys)
			}
			if tc.containersOnly {
				require.Zero(t, p.listedAfter)
			} else {
				require.Equal(t, time.Second, p.listedAfter)
			}
		})
	}
}
