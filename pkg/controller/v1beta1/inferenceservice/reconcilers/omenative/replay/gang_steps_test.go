package replay

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const growingGangs = `scenario: gangs-grow-during-a-rebuild
cells: [run/example-cell]
initial:
  service:
    components:
      engine:
        replicas: 4
        workers: 1
        image: registry.example.com/runtime:v1
        updateStrategy: {type: RecreatePod, rollingUpdate: {maxSurge: 0, maxUnavailable: "25%"}}
    groups: [{components: [engine], blueGreen: {}}]
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, runner: leader, gracePeriodSeconds: 5}
  - tick: 4
    events:
      - spec.replicas: {component: engine, to: 6}
  - tick: 5
    events:
      - clock.advance: 5s
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.surgePodCreated: {component: engine, index: 4, runner: leader}
      - member.surgePodCreated: {component: engine, index: 5, runner: worker, ordinal: 0}
  - tick: 6
    events:
      - member.readyOnTarget: {component: engine, index: 4, runner: leader, containersOnly: true}
      - member.surgePodCreated: {component: engine, index: 5, runner: leader}
      - member.readyOnTarget: {component: engine, index: 5, runner: leader, containersOnly: true}
  - tick: 7
    events:
      - member.surgePodCreated: {component: engine, index: 4, runner: worker}
      - member.readyOnTarget: {component: engine, index: 5, runner: worker, containersOnly: true}
  - tick: 8
    events:
      - clock.advance: 5s
      - member.readyOnTarget: {component: engine, index: 4, runner: worker, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 4, runner: leader}
      - member.readyOnTarget: {component: engine, index: 5, runner: worker}
  - tick: 9
    events:
      - member.readyOnTarget: {component: engine, index: 4, runner: worker}
      - member.readyOnTarget: {component: engine, index: 5, runner: leader}
  - tick: 10
    events:
      - member.surgePodCreated: {component: engine, index: 0}
      - member.readyOnTarget: {component: engine, index: 0}
      - member.oldPodsGone: {component: engine, index: 0}
`

func gangWalkWithHeadlessEndpoints() string {
	return strings.Replace(gangWalk, "  config: {requeue: 5s}\ntimeline:", "  config: {requeue: 5s}\n  replicas:\n    engine: {headlessEndpoints: true}\ntimeline:", 1)
}

func TestGangMembersStartOnSeparateTicks(t *testing.T) {
	t.Run("both gangs fill", func(t *testing.T) { checkGrowingGangs(t, growingGangs, true) })
	t.Run("one worker never starts", func(t *testing.T) {
		walk := strings.ReplaceAll(growingGangs, "      - member.surgePodCreated: {component: engine, index: 4, runner: worker}\n", "")
		walk = strings.ReplaceAll(walk, "      - member.readyOnTarget: {component: engine, index: 4, runner: worker}\n", "")
		walk = strings.ReplaceAll(walk, "      - member.readyOnTarget: {component: engine, index: 4, runner: worker, containersOnly: true}\n", "")
		walk = strings.ReplaceAll(walk, "      - member.readyOnTarget: {component: engine, index: 4, runner: leader}\n", "")
		checkGrowingGangs(t, walk, false)
	})
}

func checkGrowingGangs(t *testing.T, walk string, workerStarts bool) {
	t.Helper()
	seen := map[string]types.UID{}
	leader := podArrival{5, 6, 8}
	lastWorker := podArrival{7, 8, 9}
	if !workerStarts {
		lastWorker = podArrival{}
		leader.ready = 0
	}
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		checkGrowingGangUIDs(t, tick, pods, seen)
		if tick < 5 {
			_, status := engineGangRow(t, d, 0)
			serving := int32(4)
			if tick >= 3 {
				serving--
			}
			if status.Replicas != 4 || status.ReadyReplicas != 4 || status.ServingReplicas != serving || status.AvailableReplicas != serving {
				t.Fatalf("tick %d: expected 4 ready and %d serving and available before the resize, got %+v", tick, serving, status)
			}
			if len(pods) != 8 {
				t.Fatalf("tick %d: got %d pods, want 8", tick, len(pods))
			}
			return
		}
		leaderFirst := checkGrowingGang(t, d, pods, tick, 4, leader, lastWorker)
		workerFirst := checkGrowingGang(t, d, pods, tick, 5, podArrival{6, 6, 9}, podArrival{5, 7, 8})
		_, status := engineGangRow(t, d, 0)
		serving := int32(3) + leaderFirst + workerFirst
		if tick == 10 {
			serving++
		}
		if status.Replicas != 6 || status.ServingReplicas != serving || status.AvailableReplicas != serving {
			t.Fatalf("tick %d: got %d serving, %d available, %d total Instances, want %d serving and available of 6",
				tick, status.ServingReplicas, status.AvailableReplicas, status.Replicas, serving)
		}
		probed := serving
		if tick == 7 || tick == 8 {
			probed++
		}
		if workerStarts && tick == 8 {
			probed++
		}
		if tick >= 5 && status.ReadyReplicas != probed {
			t.Fatalf("tick %d: got %d Instances with all probes ready, want %d", tick, status.ReadyReplicas, probed)
		}
	})
}

var growingGangPodName = regexp.MustCompile(`^svc-a-engine-[0-5]-(leader|worker)-0$`)

func checkGrowingGangUIDs(t *testing.T, tick int, pods map[string]*corev1.Pod, seen map[string]types.UID) {
	t.Helper()
	for name, uid := range seen {
		p := pods[name]
		source := strings.HasPrefix(name, "svc-a-engine-0-")
		gone := source && tick >= 5 && tick < 10
		if (p == nil) != gone {
			t.Fatalf("tick %d: expected %s gone=%t", tick, name, gone)
		}
		if p != nil && (p.UID != uid) != (source && tick == 10) {
			t.Fatalf("tick %d: %s had UID %s and now has %s", tick, name, uid, p.UID)
		}
	}
	for name, p := range pods {
		if !growingGangPodName.MatchString(name) {
			t.Fatalf("tick %d: pod %s has no place in the six gangs", tick, name)
		}
		if p.UID == "" {
			t.Fatalf("tick %d: %s has no UID", tick, name)
		}
		seen[name] = p.UID
	}
}

type podArrival struct{ created, probe, ready int }

func checkGrowingGang(t *testing.T, d *driver, pods map[string]*corev1.Pod, tick int, index int32, leader, worker podArrival) int32 {
	t.Helper()
	var present, available, serving int32
	gates := leader.probe > 0 && worker.probe > 0 && tick >= max(leader.probe, worker.probe)
	for role, arrival := range map[string]podArrival{"leader": leader, "worker": worker} {
		name := fmt.Sprintf("svc-a-engine-%d-%s-0", index, role)
		checkGrowingGangPod(t, pods[name], name, role, tick, arrival, gates)
		present++
		if arrival.ready > 0 && tick >= arrival.ready {
			available++
		}
	}
	if leader.ready > 0 && tick >= leader.ready {
		serving = available
	}
	row, status := engineGangRow(t, d, index)
	if row.PodCount != present || row.AvailablePodCount != available || row.ServingPodCount != serving {
		t.Fatalf("tick %d: expected gang %d to report %d pods, %d available, %d serving, got %+v", tick, index, present, available, serving, row)
	}
	if available == 2 {
		if row.Phase != v1beta1.OMENativeInstanceReady || row.RunningRevision != status.UpdateRevision || row.Operation != nil {
			t.Fatalf("tick %d: both pods are Ready, got %+v", tick, row)
		}
		return 1
	}
	if row.Phase != v1beta1.OMENativeInstanceCreating || row.RunningRevision != "" || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationCreate {
		t.Fatalf("tick %d: gang %d should still be creating, got %+v", tick, index, row)
	}
	return 0
}

func checkGrowingGangPod(t *testing.T, pod *corev1.Pod, name, role string, tick int, arrival podArrival, gate bool) {
	t.Helper()
	if pod == nil {
		t.Fatalf("tick %d: the replica created %s when it observed the resize", tick, name)
	}
	if arrival.created == 0 || tick < arrival.created {
		if pod.Status.Phase != corev1.PodPending || pod.Status.PodIP != "" || pod.Spec.NodeName != "" || len(pod.Status.ContainerStatuses) != 0 {
			t.Fatalf("tick %d: expected %s to wait for its kubelet, got %+v", tick, name, pod)
		}
	} else if pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
		t.Fatalf("tick %d: expected %s to run with an address, got %+v", tick, name, pod)
	}
	probed := arrival.probe > 0 && tick >= arrival.probe
	ready := arrival.ready > 0 && tick >= arrival.ready
	if podreadiness.IsContainersReady(pod) != probed || podreadiness.IsServing(pod) != gate || isReady(pod) != ready {
		t.Fatalf("tick %d: %s needs containersReady=%t servingGate=%t podReady=%t, got %v", tick, name, probed, gate, ready, pod.Status.Conditions)
	}
	if pod.Labels[query.LabelRunner] != role || pod.Labels[query.LabelPodOrdinal] != "0" {
		t.Fatalf("tick %d: %s has the wrong runner or ordinal: %v", tick, name, pod.Labels)
	}
}

func TestGangMembersRecoverOnSeparateTicks(t *testing.T) {
	walk := gangWalkWithHeadlessEndpoints() + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, runner: leader, gone: true}
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, gone: true}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 1, runner: worker, ordinal: 2}
      - member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 2, containersOnly: true}
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 1, runner: leader}
      - member.readyOnTarget: {component: engine, index: 1, runner: leader, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 2}
      - member.readyOnTarget: {component: engine, index: 1, runner: leader}
  - tick: 5
    events:
      - member.capacityLost: {component: engine, index: 1, runner: leader, containersOnly: true}
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, containersOnly: true}
  - tick: 6
    events: [{member.readyOnTarget: {component: engine, index: 1, runner: leader}}]
  - tick: 7
    events: [{member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 2}}]
`
	var initial map[string]*corev1.Pod
	returned := map[string]types.UID{}
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		if tick == 1 {
			initial = pods
		}
		for name, old := range initial {
			checkRecoveringGangPod(t, tick, old, pods[name], returned)
		}
		counts := [][3]int32{{4, 4, 4}, {2, 2, 0}, {4, 2, 0}, {4, 4, 4}, {4, 2, 0}, {4, 3, 3}, {4, 4, 4}}
		want := counts[tick-1]
		checkGangRowDuringRefill(t, d, want[0], want[1], want[2], tick == 3)
	})
}

func checkRecoveringGangPod(t *testing.T, tick int, old, pod *corev1.Pod, returned map[string]types.UID) {
	t.Helper()
	name := old.Name
	leader, worker := name == "svc-a-engine-1-leader-0", name == "svc-a-engine-1-worker-2"
	missing := (leader || worker) && tick == 2
	if (pod == nil) != missing {
		t.Fatalf("tick %d: expected %s missing=%t", tick, name, missing)
	}
	if missing {
		return
	}
	fresh := (leader || worker) && tick >= 3
	ready := !((leader || worker) && tick == 5 || (worker || leader) && tick == 3 || worker && tick == 6)
	if pod.UID == "" || (pod.UID != old.UID) != fresh || isReady(pod) != ready {
		t.Fatalf("tick %d: expected %s replaced=%t Ready=%t, got UID %s and Ready=%t", tick, name, fresh, ready, pod.UID, isReady(pod))
	}
	if uid := returned[name]; uid != "" && uid != pod.UID {
		t.Fatalf("tick %d: %s changed UID again from %s to %s", tick, name, uid, pod.UID)
	}
	if fresh {
		returned[name] = pod.UID
	}
}

func checkPendingGangPods(t *testing.T, pods map[string]*corev1.Pod, prefix string, names ...string) {
	t.Helper()
	for _, name := range names {
		pod := pods[prefix+name]
		if pod == nil || pod.Status.Phase != corev1.PodPending {
			t.Fatalf("expected %s%s to be Pending, got %+v", prefix, name, pod)
		}
	}
}

func TestGangStartsAWorkerAtTheRebuildIndex(t *testing.T) {
	walk := strings.Replace(gangAnnotationWalk, "InPlaceIfPossible", "RecreatePod", 1) + `  - tick: 4
    events:
      - member.recreateStarted: {component: engine, index: 1}
      - member.capacityLost[oldRevision]: {component: engine, index: 1, gone: true}
  - tick: 5
    events: [{member.surgePodCreated: {component: engine, index: 1, runner: worker, ordinal: 2}}]
  - tick: 6
    events:
      - member.surgePodCreated: {component: engine, index: 1}
      - member.readyOnTarget: {component: engine, index: 1}
      - member.oldPodsGone: {component: engine, index: 1}
`
	const name = "svc-a-engine-1-worker-2"
	var old, first types.UID
	previous := map[string]types.UID{}
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		removed := ""
		if tick == 4 {
			removed = "svc-a-engine-1-"
		}
		checkSurvivingGangUIDs(t, tick, previous, pods, removed)
		row, _ := engineGangRow(t, d, 1)
		switch tick {
		case 1:
			old = pods[name].UID
		case 5:
			checkPendingGangPods(t, pods, "svc-a-engine-1-", "leader-0", "worker-0", "worker-1")
			p := pods[name]
			if row.PodCount != 4 || p == nil || p.Status.Phase != corev1.PodRunning || p.UID == old || isReady(p) {
				t.Fatalf("expected the new third worker to start first in gang 1, got %+v", row)
			}
			first = p.UID
		case 6:
			if row.ServingPodCount != 4 || row.Operation != nil || pods[name].UID != first {
				t.Fatalf("expected four serving pods including the same third worker, got %+v", row)
			}
		}
	})
}

func TestGangStartsOnePodAtAReplacementIndex(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: worker, ordinal: 1}
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 2, runner: worker, ordinal: 1, containersOnly: true}}]
  - tick: 5
    events:
      - member.surgePodCreated: {component: engine, index: 2}
      - member.readyOnTarget: {component: engine, index: 2}
      - member.oldPodsGone: {component: engine, index: 0}
`
	var uid types.UID
	previous := map[string]types.UID{}
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		removed := ""
		if tick == 5 {
			removed = "svc-a-engine-0-"
		}
		checkSurvivingGangUIDs(t, tick, previous, pods, removed)
		if tick < 3 {
			return
		}
		row, _ := engineGangRow(t, d, 2)
		p := pods["svc-a-engine-2-worker-1"]
		if p == nil || p.Status.Phase != corev1.PodRunning || isReady(p) != (tick >= 5) || (tick > 3 && p.UID != uid) {
			t.Fatalf("tick %d: expected the same worker at the replacement index, got %+v", tick, p)
		}
		uid = p.UID
		if tick < 5 {
			checkPendingGangPods(t, pods, "svc-a-engine-2-", "leader-0", "worker-0", "worker-2")
			if row.PodCount != 4 || row.ServingPodCount != 0 || row.Operation == nil {
				t.Fatalf("tick %d: one worker should keep the gang incomplete, got %+v", tick, row)
			}
		}
		if tick == 5 && (row.ServingPodCount != 4 || row.Operation != nil) {
			t.Fatalf("four serving pods should finish the replacement, got %+v", row)
		}
	})
}

func checkSurvivingGangUIDs(t *testing.T, tick int, previous map[string]types.UID, pods map[string]*corev1.Pod, removed string) {
	t.Helper()
	for name, uid := range previous {
		pod := pods[name]
		if pod == nil {
			if removed == "" || !strings.HasPrefix(name, removed) {
				t.Fatalf("tick %d: surviving pod %s disappeared", tick, name)
			}
			delete(previous, name)
			continue
		}
		if pod.UID != uid {
			t.Fatalf("tick %d: surviving pod %s changed UID from %s to %s", tick, name, uid, pod.UID)
		}
	}
	for name, pod := range pods {
		if pod.UID == "" {
			t.Fatalf("tick %d: pod %s has no UID", tick, name)
		}
		previous[name] = pod.UID
	}
}

func TestGangStepsRequireTheNamedPod(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"member.surgePodCreated: {component: engine, runner: leader}", "needs an Instance index"},
		{"member.surgePodCreated: {component: engine, index: 1, runner: worker, ordinal: 2}", "already has its worker pod"},
		{"member.readyOnTarget: {component: engine, index: 1, ordinal: 0}", "needs runner leader or worker"},
		{"member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 3}", "ordinal 3 does not exist"},
	} {
		checkGangRefusal(t, gangWalk+"  - tick: 2\n    events: ["+tc.event+"]\n", tc.want)
	}
	checkGangRefusal(t, strings.Split(growingGangs, "  - tick: 6")[0]+"  - tick: 6\n    events: [{member.readyOnTarget: {component: engine, index: 4, runner: leader}}]\n", "needs its full set")
	const partial = `  - tick: 2
    events:
      - spec.replicas: {component: engine, to: 3}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 2, runner: leader}
      - member.surgePodCreated: {component: engine, index: 2, runner: worker, ordinal: 1}
  - tick: 4
    events:
      - member.capacityLost: {component: engine, index: 2, runner: leader, gone: true}
`
	walk := strings.ReplaceAll(gangWalk, ", restartPolicy: None", "") + partial
	checkGangRefusal(t, walk+"  - tick: 5\n    events: [{member.readyOnTarget: {component: engine, index: 2, runner: leader}}]\n", "has no leader pod")
	checkGangRefusal(t, walk+"  - tick: 5\n    events: [{member.surgePodCreated: {component: engine, index: 2, runner: leader}}]\n", "builds the whole gang again")
}

func TestGangReusesTheNameWithANewUID(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, gone: true}
      - member.surgePodCreated: {component: engine, index: 1, runner: leader}
`
	const name = "svc-a-engine-1-leader-0"
	var old types.UID
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		p := pods[name]
		if p == nil || p.UID == "" || p.UID == old {
			t.Fatalf("tick %d: expected a new UID for %s, got %+v", tick, name, p)
		}
		old = p.UID
	})
}

func TestGangStartWaitsForTheReplica(t *testing.T) {
	const revision = "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n"
	const surge = "      - member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: leader}\n"
	const tick2 = "  - tick: 2\n    events:\n"
	const tick3 = "  - tick: 3\n    events:\n"
	const tick4 = "  - tick: 4\n    events:\n"
	const held = "      - member.held[set]: {component: engine, attempts: 3}\n"
	checkGangRefusal(t, gangWalk+tick2+surge, "no running update")
	checkGangRefusal(t, gangWalk+tick2+revision+surge, "has not received")
	checkGangRefusal(t, gangWalk+tick2+revision+tick3+held+tick4+surge, "retry record holds")
	const resize = "      - spec.replicas: {component: engine, to: 3}\n"
	const leader = "      - member.surgePodCreated: {component: engine, index: 2, runner: leader}\n"
	checkGangRefusal(t, gangWalk+tick2+resize+leader, "no row 2")
	checkGangRefusal(t, gangWalk+tick2+revision+tick3+held+resize+tick4+leader, "no row 2")
	checkGangRefusal(t, gangWalk+tick2+revision+tick3+strings.Replace(surge, "replacement: 2", "replacement: 9", 1), "selects replacement index 2")
	const budget = "updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 0}}, restartPolicy: None"
	checkGangRefusal(t, strings.ReplaceAll(gangWalk, "restartPolicy: None", budget)+tick2+revision+tick3+surge, "limit of 0")
	const worker = "      - member.surgePodCreated: {component: engine, index: 2, runner: worker}\n"
	if _, err := runWalk(t, gangWalk+tick2+revision+resize+tick3+leader+tick4+held+worker, nil); err != nil {
		t.Fatalf("a worker requested before the hold can start: %v", err)
	}
	// A new request for a worker that has already returned and left needs permission.
	const lost = "      - member.capacityLost: {component: engine, index: 2, runner: worker, gone: true}\n"
	afterLoss := gangWalk + tick2 + revision + resize + tick3 + leader + worker + tick4 + held + lost
	checkGangRefusal(t, afterLoss+worker, "retry record holds")
	const nextWorker = "      - member.surgePodCreated: {component: engine, index: 2, runner: worker, ordinal: 1}\n"
	if _, err := runWalk(t, afterLoss+nextWorker, nil); err != nil {
		t.Fatalf("worker 1 was requested before the hold: %v", err)
	}
	checkGangRefusal(t, afterLoss+nextWorker+worker, "retry record holds")
}

func TestGangRecordsTheNamedMember(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, gone: true}
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 1, runner: worker, ordinal: 2}}]
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 1}}]
`
	trace, err := runWalk(t, walk, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"tick=3 apply member.surgePodCreated component=engine instances=1 revision=registry.example.com/runtime:v1 index=1 runner=worker ordinal=2 ",
		"tick=4 apply member.readyOnTarget component=engine pods=1 index=1 runner=worker ordinal=1 ",
	} {
		if !strings.Contains(trace, want) {
			t.Errorf("the trace needs %q", want)
		}
	}
}

func TestGangStartsKeepEachPodsContainerWait(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, gone: true}
      - member.surgePodCreated: {component: engine, index: 1, runner: worker, ordinal: 1, containerWaiting: ImagePullBackOff}
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 1, runner: leader, containerWaiting: ContainerCreating}}]
`
	var leaderUID types.UID
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick == 1 {
			return
		}
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		leader := pods["svc-a-engine-1-leader-0"]
		worker := pods["svc-a-engine-1-worker-1"]
		requireGangContainerWait(t, worker, "ImagePullBackOff")
		if tick == 2 {
			if leader == nil || leader.UID == "" || len(leader.Status.ContainerStatuses) != 0 {
				t.Fatalf("expected the leader to wait for its first kubelet report, got %+v", leader)
			}
			leaderUID = leader.UID
			return
		}
		requireGangContainerWait(t, leader, "ContainerCreating")
		if leader.UID != leaderUID {
			t.Fatalf("expected the same leader, got UIDs %s and %s", leaderUID, leader.UID)
		}
	})
}

func requireGangContainerWait(t *testing.T, pod *corev1.Pod, reason string) {
	t.Helper()
	if pod == nil || pod.Status.Phase != corev1.PodPending || len(pod.Status.ContainerStatuses) != 1 {
		t.Fatalf("expected a Pending pod with one container waiting for %s, got %+v", reason, pod)
	}
	runner := pod.Status.ContainerStatuses[0]
	if runner.Name != pod.Spec.Containers[0].Name || runner.State.Waiting == nil || runner.State.Waiting.Reason != reason {
		t.Fatalf("expected the container in %s to report %s, got %+v", pod.Name, reason, runner)
	}
}

func TestGangStartsFollowComponentReadinessReports(t *testing.T) {
	walk := gangWalkWithHeadlessEndpoints() + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, gone: true}
      - member.surgePodCreated: {component: engine, index: 1, runner: worker, ordinal: 1}
      - member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 1, containersOnly: true}
  - tick: 3
    events: [{member.dark: {component: engine}}]
  - tick: 4
    events: [{ir.converged: {component: engine}}]
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		pods := gangWalkPods(t, d)
		checkGangEndpoints(t, d, pods)
		switch tick {
		case 2, 3:
			worker := pods["svc-a-engine-1-worker-1"]
			if worker == nil || podreadiness.IsContainersReady(worker) != (tick == 2) || isReady(worker) {
				t.Fatalf("tick %d: expected only the worker's probe to change, got %+v", tick, worker)
			}
		case 4:
			checkGangRow(t, d, 4, 4, 4)
			for _, pod := range pods {
				if pod.Status.Phase != corev1.PodRunning || !isReady(pod) {
					t.Fatalf("expected %s to be running and Ready after convergence, got %+v", pod.Name, pod.Status)
				}
			}
		}
	})
}

func TestDeletingGangPodCannotReportReady(t *testing.T) {
	walk := gangWalk + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, gracePeriodSeconds: 5}}]
  - tick: 3
    events: [{member.readyOnTarget: {component: engine, index: 1, runner: worker, ordinal: 2}}]
`
	checkGangRefusal(t, walk, "the worker pod at ordinal 2 of Instance 1 is being deleted")
}

func TestGangStopsWaitingForNamesWhenTheAttemptEnds(t *testing.T) {
	const starts = `  - tick: 2
    events: [{spec.replicas: {component: engine, to: 3}}]
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 2, runner: leader}}]
`
	for _, outcome := range []string{"changed revision", "group converged", "replica recovered", "instance ready"} {
		t.Run(outcome, func(t *testing.T) {
			runGangTicks(t, gangWalk+starts, func(d *driver, tick int) {
				if tick != 3 {
					return
				}
				m := d.members[v1beta1.EngineComponent]
				row := m.row(2)
				if n := pendingGangStarts(m, row); n != 3 {
					t.Fatalf("one leader started and three workers should be Pending, got %d", n)
				}
				var err error
				switch outcome {
				case "changed revision":
					next := m.version("registry.example.com/runtime:v2", "", ComponentState{})
					m.retargetCreateAttempts(next, nil)
				case "group converged":
					err = d.settlePods(t.Context(), m, m.target, 0)
				case "replica recovered":
					_, err = d.stableGangBack(t.Context(), m, row, TimelineEvent{})
				case "instance ready":
					_, err = d.setInstance(m, row.index, m.target, d.clock.Now())
				}
				if err != nil {
					t.Fatal(err)
				}
				if n := pendingGangStarts(m, m.row(2)); n != 0 {
					t.Fatalf("the attempt ended with %d pods still waiting to start", n)
				}
			})
		})
	}
}

func pendingGangStarts(m *member, row *rowState) int {
	n := 0
	for _, pod := range m.pods {
		if pod.index == row.index && pod.pendingStart {
			n++
		}
	}
	return n
}

// A gang starts replacement pods when its replica admits them.

func TestGangReplacementWaitsAtThePartition(t *testing.T) {
	const revision = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
`
	const start = `  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: worker}}]
`
	base := strings.Replace(gangWalkWithHeadlessEndpoints(), "headlessEndpoints: true", "headlessEndpoints: true, workloadResize: true", 1)
	walk := strings.Replace(base, "engine: {replicas: 2", "engine: {partition: 2, replicas: 2", 1) + revision
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick != 2 {
			return
		}
		ir, err := d.replica(t.Context(), v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		pass, err := d.replicaConsult(t.Context(), ir)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range pass.rows {
			if row.Index == 2 || (row.Operation != nil && row.Operation.SurgeIndex != nil) {
				t.Fatalf("the replica started work inside its partition: %+v", row)
			}
		}
	})
	if _, err := runWalk(t, walk+start, nil); err == nil {
		t.Fatal("the walk started gang 2 while the replica kept both existing gangs on version 1")
	}
}

func TestGangGroupedStartWaitsForAnotherRequest(t *testing.T) {
	const starts = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - spec.replicas: {component: engine, to: 3}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 2, runner: leader}
      - member.surgePodCreated: {component: engine, index: 2, runner: worker}
  - tick: 4
    events:
      - member.held[set]: {component: engine, attempts: 3}
      - member.capacityLost: {component: engine, index: 2, runner: worker, gone: true}
      - member.surgePodCreated: {component: engine, index: 2}
`
	if _, err := runWalk(t, gangWalk+starts, nil); err == nil {
		t.Fatal("a grouped start replaced worker 0 after its revision stopped accepting new requests")
	}
}

func TestGangGroupedStartNeedsAReplicaPass(t *testing.T) {
	const push = `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: example.com/engine:v2}}]
  - tick: 3
  - tick: 4
    events:
`
	const deferPass = "      - ir.stale: {component: engine, lag: status}\n"
	const start = "      - member.surgePodCreated: {component: engine, index: 0, replacement: 2}\n"
	for _, events := range []string{deferPass + start, start + deferPass} {
		checkGangRefusal(t, gangWalk+push+events, "must run")
	}
	walk := gangWalk + push + deferPass + "  - tick: 5\n    events:\n" + start
	views := recreateViews(t, walk)
	if before, after := len(enginePods(views[3])), len(enginePods(views[4])); before != 8 || after != 12 {
		t.Errorf("expected 8 pods while the replica waited and 12 after it ran, got %d and %d", before, after)
	}
}

func TestGangLostWorkerNeedsAReplicaPass(t *testing.T) {
	const lost = `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 2, gone: true}
      - ir.stale: {component: engine, lag: status}
`
	const refill = "      - member.surgePodCreated: {component: engine, index: 1}\n"
	checkGangRefusal(t, gangWalk+lost+refill, "must run")
	views := recreateViews(t, gangWalk+lost+"  - tick: 3\n    events:\n"+refill)
	const pod = "svc-a-engine-1-worker-2"
	before, during, after := enginePods(views[0])[pod], enginePods(views[1])[pod], enginePods(views[2])[pod]
	if before == nil || during != nil || after == nil || after.UID == before.UID {
		t.Fatal("the missing worker must receive a new UID after the replica runs")
	}
}

func TestGangPendingWorkerCanStartDuringAnImageEdit(t *testing.T) {
	const edit = `  - tick: 7
    events:
      - spec.revision[new]: {component: engine, image: example.com/engine:v3}
      - ir.stale: {component: engine, lag: status}
      - member.surgePodCreated: {component: engine, index: 4, runner: worker}
`
	walk := strings.Split(growingGangs, "  - tick: 7")[0] + edit
	views := recreateViews(t, walk)
	const name = "svc-a-engine-4-worker-0"
	before, after := enginePods(views[5])[name], enginePods(views[6])[name]
	if before == nil || after == nil || before.UID == "" || before.UID != after.UID {
		t.Fatal("the worker must report against the pod the replica already created")
	}
	if before.Status.Phase != corev1.PodPending || after.Status.Phase != corev1.PodRunning {
		t.Errorf("expected the waiting worker to start, got %s and %s", before.Status.Phase, after.Status.Phase)
	}
}

// A gang member reports its probe after its kubelet and replica can act.

func TestGangProbeWaitsForTheReplicaToRun(t *testing.T) {
	const last = "      - member.readyOnTarget: {component: engine, index: 5, runner: worker, containersOnly: true}\n"
	walk := strings.Split(growingGangs, "  - tick: 8")[0]
	const delayed = "      - ir.stale: {component: engine, lag: status}\n"
	walk = strings.Replace(walk, last, last+delayed, 1) + "  - tick: 8\n"
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick < 7 {
			return
		}
		for _, name := range []string{"svc-a-engine-5-leader-0", "svc-a-engine-5-worker-0"} {
			p := gangWalkPods(t, d)[name]
			if p == nil {
				t.Fatalf("tick %d: the API lost pod %s", tick, name)
			}
			if !podreadiness.IsContainersReady(p) || podreadiness.IsServing(p) != (tick == 8) || isReady(p) {
				t.Errorf("tick %d: both probes passed, %s should open its serving gate on tick 8: %+v", tick, name, p.Status.Conditions)
			}
		}
	})
}

func TestGangContainerRestartKeepsTheServingGate(t *testing.T) {
	walk := strings.Replace(gangWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1) + `  - tick: 2
    events:
      - clock.advance: 5s
      - pod.canaryRestarted: {component: engine, index: 0, reason: Error, waiting: CrashLoopBackOff}
      - ir.stale: {component: engine, lag: status}
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick != 2 {
			return
		}
		p := gangWalkPods(t, d)["svc-a-engine-0-leader-0"]
		if isReady(p) || podreadiness.IsContainersReady(p) || !podreadiness.IsServing(p) {
			t.Fatalf("the kubelet reported the exit while the replica waited: %+v", p.Status.Conditions)
		}
	})
}

func TestGangProbesOnAGroupedStart(t *testing.T) {
	walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {current: none}\n  config:", 1) + `  - tick: 2
    events:
      - member.readyOnTarget: {component: engine, index: 0, runner: leader, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 0, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 1, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 0, runner: worker, ordinal: 2, containersOnly: true}
  - tick: 3
    events: [{member.readyOnTarget: {component: engine, index: 0, runner: leader}}]
`
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick < 2 {
			return
		}
		p := gangWalkPods(t, d)["svc-a-engine-0-leader-0"]
		if p == nil || !podreadiness.IsServing(p) || isReady(p) != (tick == 3) {
			t.Fatalf("tick %d: the leader should report Ready after the replica opens its gate", tick)
		}
	})
}

func TestGangProbeLossNeedsAReportingKubelet(t *testing.T) {
	walk := strings.Replace(gangWalk, "  config:", "  replicas:\n    engine: {nodeName: node-a}\n  config:", 1) + `  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, runner: leader, kubeletStopped: true, containersOnly: true}
`
	if _, err := runWalk(t, walk, nil); err == nil || !strings.Contains(err.Error(), "stopped kubelet cannot report") {
		t.Fatalf("a stopped kubelet must keep its last probe report, got %v", err)
	}
}

// A probe report applies to the gang member on the named revision.

func TestGangProbeUsesTheNamedRevision(t *testing.T) {
	const start = `  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 0, replacement: 2, runner: leader}}]
  - tick: 4
    events:
`
	const probe = "      - member.readyOnTarget: {component: engine, index: 2, runner: leader, image: registry.example.com/runtime:v1, containersOnly: true}\n"
	_, err := runWalk(t, gangWalk+start+probe, nil)
	if err == nil || !strings.Contains(err.Error(), "has no leader pod") {
		t.Fatalf("the new leader on version 2 accepted a probe for version 1: %v", err)
	}
	const recover = "      - member.capacityLost[oldRevision]: {component: engine, index: 1, runner: leader, containersOnly: true}\n" +
		"      - member.readyOnTarget: {component: engine, index: 1, runner: leader, image: registry.example.com/runtime:v1}\n"
	if _, err := runWalk(t, gangWalk+start+recover, nil); err != nil {
		t.Fatalf("the surviving leader should regain readiness on version 1: %v", err)
	}
}

// Refilling a gang preserves the time its readiness window began.

func TestGangRefillKeepsItsReadyWindow(t *testing.T) {
	const extra = `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 1, runner: worker, gone: true}}]
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 1, runner: worker}}]
  - tick: 4
    events:
      - member.readyOnTarget: {component: engine, index: 1, runner: worker, containersOnly: true}
      - member.readyOnTarget: {component: engine, index: 1, runner: worker}
  - tick: 5
    events: [{clock.advance: 11s}]
`
	walk := gangWalkWithHeadlessEndpoints() + extra
	runGangTicks(t, walk, func(d *driver, tick int) {
		ir, err := d.replica(t.Context(), v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		if tick == 3 || tick == 4 {
			ir.Spec.MinReadySeconds = 10
			if err := d.cluster.cli.Update(t.Context(), ir); err != nil {
				t.Fatal(err)
			}
		}
		if tick >= 4 {
			row, _ := engineGangRow(t, d, 1)
			if (row.Operation != nil) != (tick == 4) {
				t.Errorf("tick %d: a worker must keep Ready for ten seconds before its Create ends, got phase=%s operation=%+v", tick, row.Phase, row.Operation)
			}
		}
	})
}
