package replay_test

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The staged walks below hand the watch events and ticks built by hand:
// four Instances, and a loss that takes Instance 3 at tick 2. Each walk
// reads one rule of the count apart from any recording.

// lossStart is the clock of a staged walk's first tick.
var lossStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// lossPod is a pod of the runner at the ordinal that stands, reports Ready
// and keeps the serving gate.
func lossPod(uid, runner string, ordinal int) *corev1.Pod {
	pod := servingPodOf(uid, runner)
	pod.Name = uid
	pod.Labels[query.LabelPodOrdinal] = strconv.Itoa(ordinal)
	return pod
}

// onNode is the pod bound to the node.
func onNode(pod *corev1.Pod, node string) *corev1.Pod {
	pod.Spec.NodeName = node
	return pod
}

// readyFor is the pod with its Ready condition turned True so long before
// the staged clock's start.
func readyFor(pod *corev1.Pod, d time.Duration) *corev1.Pod {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(lossStart.Add(-d))
		}
	}
	return pod
}

// lossTick is one tick of a staged walk: the walk's events before the
// pass, how far the clock moved since the tick before, and what the view
// then shows.
type lossTick struct {
	events []replay.TimelineEvent
	after  time.Duration
	rows   []types.InstanceStatus
	pods   map[int32][]*corev1.Pod
	holds  []types.RolloutHold
}

// lossWalk is one rule of the count as a staged walk: the pods one Instance
// runs, the grace for a restarting pod, the ticks, what the watch must
// refuse, word for word, and what it must count.
type lossWalk struct {
	name        string
	perInstance int32
	grace       time.Duration
	ticks       []lossTick
	refused     []string
	tally       rolloutspec.LossTally
}

// read shows the walk to a fresh watch and returns what it read.
func (w lossWalk) read() lossRead {
	scenario := &replay.Scenario{}
	for i, tick := range w.ticks {
		scenario.Timeline = append(scenario.Timeline, replay.Tick{Tick: i + 1, Events: tick.events})
	}
	watch := newLossWatch(scenario)
	now := lossStart
	for i, tick := range w.ticks {
		now = now.Add(tick.after)
		watch.observe(replay.TickView{
			Tick: i + 1, Now: now, Rows: tick.rows, Pods: tick.pods, Holds: tick.holds, StuckPodGrace: w.grace,
			Spec: replay.TickSpec{Replicas: int32(len(tick.rows)), PodsPerInstance: w.perInstance},
		})
	}
	return watch.read
}

// lossRows are the rows of four Instances, each Ready, with an update open
// on the ones named.
func lossRows(updating ...int32) []types.InstanceStatus {
	rows := make([]types.InstanceStatus, 4)
	for i := range rows {
		rows[i] = types.InstanceStatus{Index: int32(i), Phase: types.InstancePhaseReady}
		if slices.Contains(updating, int32(i)) {
			rows[i].Phase, rows[i].Operation = types.InstancePhaseUpdating, &types.InstanceOperation{Type: types.InstanceOperationUpdate}
		}
	}
	return rows
}

// lossPods are the pods of four single-pod Instances, each serving, with
// the pods of the Instances in changed as given there.
func lossPods(changed map[int32][]*corev1.Pod) map[int32][]*corev1.Pod {
	pods := map[int32][]*corev1.Pod{}
	for i := range 4 {
		pods[int32(i)] = []*corev1.Pod{lossPod(fmt.Sprintf("p%d", i), replay.DefaultRunner, 0)}
	}
	for index, list := range changed {
		pods[index] = list
	}
	return pods
}

// lossOf is the event of a walk that takes the first pod of the runner of
// Instance 3.
func lossOf(id, runner string) replay.TimelineEvent {
	return replay.TimelineEvent{ID: id, Args: replay.EventArgs{Pod: &replay.PodRef{Index: 3, Runner: runner}}}
}

// budgetHoldOf is a hold of the side's own budget, with the clause that
// names what it counts.
func budgetHoldOf(budget int, names string) []types.RolloutHold {
	return []types.RolloutHold{{
		Gate:   types.RolloutHoldGateBudget,
		Reason: fmt.Sprintf("per-Component unavailability budget %d exhausted (would become %d)%s", budget, budget+1, names),
	}}
}

// lossSays is the sentence of a finding about Instance 3, taken at tick 2.
func lossSays(tick int, how string, ticks int, span string, charged, budget int) string {
	return fmt.Sprintf("tick %d: Instance 3, %s at tick 2, has stood down for %d ticks in a row (%s of the walk's clock) with no operation on its row "+
		"and no pod made after the loss, while its side holds on gate Budget with room: %d Instance(s) charged against a budget of %d",
		tick, how, ticks, span, charged, budget)
}

const (
	lossDeleted      = "whose pod was deleted from outside"
	namesTheLost     = "; Instance 3 not serving (the Instance has no pod set yet)"
	namesARestarted  = "; Instance 1 not serving (pod p1 restarted since Ready, Ready again for less than the 60s window (40s left))"
	lossNodeOfOthers = "node-a"
	lossNodeLost     = "node-b"
)

// lossRules are the rules of the count, one staged walk each.
func lossRules() []lossWalk {
	settled := lossTick{rows: lossRows(), pods: lossPods(nil)}
	gone := map[int32][]*corev1.Pod{3: nil}
	deleted := []replay.TimelineEvent{lossOf("pod.deleted", "")}
	// idle is a tick with Instance 3 gone and nothing on its row, beside a
	// hold; lost is that tick with the event that deletes the pod.
	idle := func(holds []types.RolloutHold, updating ...int32) lossTick {
		return lossTick{rows: lossRows(updating...), pods: lossPods(gone), holds: holds}
	}
	lost := func(tick lossTick) lossTick {
		tick.events = deleted
		return tick
	}
	thrice := func(tick lossTick) []lossTick { return []lossTick{settled, lost(tick), tick, tick} }
	room := idle(budgetHoldOf(2, namesTheLost), 0)
	refused := thrice(room)
	refusal := lossOf("pod.refusalStatus", "")
	refusal.Variant = "NodeAffinity"
	refused[1].events = []replay.TimelineEvent{refusal}
	return []lossWalk{
		{
			name: "a lost Instance left idle beside a Budget hold with room is refused on the third tick", ticks: thrice(room),
			refused: []string{lossSays(4, lossDeleted, 3, "0s", 1, 2)},
			tally:   rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Room: 3, Longest: 2},
		},
		{
			name:  "an operation on its row is its rebuild",
			ticks: thrice(lossTick{rows: lossRows(0, 3), pods: lossPods(gone), holds: budgetHoldOf(2, "")}),
			tally: rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Rebuilt: 3},
		},
		{
			name: "a pod made after the loss is its rebuild",
			ticks: thrice(lossTick{
				rows: lossRows(0), holds: budgetHoldOf(2, namesTheLost),
				pods: lossPods(map[int32][]*corev1.Pod{3: {podNotReady(lossPod("p3b", replay.DefaultRunner, 1))}}),
			}),
			tally: rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Rebuilt: 3},
		},
		{
			name: "a refusal takes the Instance when the phase becomes Failed", ticks: refused,
			refused: []string{lossSays(4, "whose pod its node refused", 3, "0s", 1, 2)},
			tally:   rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Room: 3, Longest: 2},
		},
		lossOfAGangLeader(),
		{
			name: "operations that fill the budget pace the roll", ticks: thrice(idle(budgetHoldOf(1, namesTheLost), 0)),
			tally: rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Paced: 3},
		},
		lossBesideARestartedInstance("an Instance the hold names fills the budget while its pod is inside the proven window", 20*time.Second, nil,
			rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Paced: 3, Differs: 3}),
		lossBesideARestartedInstance("a hold that names an Instance serving through the whole window spends the budget on it", 2*time.Minute,
			[]string{lossSays(4, lossDeleted, 3, "0s", 0, 1)}, rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Room: 3, Longest: 2}),
		{
			name: "a hold of another gate is not read",
			ticks: thrice(idle([]types.RolloutHold{{
				Gate: types.RolloutHoldGateRetryBlock, Reason: "update to rev-2 in backoff after 1 failed attempt(s): CrashLoopBackOff",
			}})),
			tally: rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3},
		},
		{
			name:  "two ticks are within the span, and the run starts again after a tick with a rebuild",
			ticks: []lossTick{settled, lost(room), room, {rows: lossRows(0, 3), pods: lossPods(gone)}, room, room},
			tally: rolloutspec.LossTally{Taken: 1, Ticks: 5, Down: 5, Rebuilt: 1, Idle: 4, Held: 4, Room: 4, Longest: 2},
		},
		{
			name:    "two ticks 15 seconds apart are refused on the second",
			ticks:   []lossTick{settled, lost(room), {after: 15 * time.Second, rows: room.rows, pods: room.pods, holds: room.holds}},
			refused: []string{lossSays(3, lossDeleted, 2, "15s", 1, 2)},
			tally:   rolloutspec.LossTally{Taken: 1, Ticks: 2, Down: 2, Idle: 2, Held: 2, Room: 2, Longest: 1},
		},
		{
			name: "a pod.deleted that ends a delete already in flight takes nothing",
			ticks: []lossTick{
				{rows: lossRows(3), pods: lossPods(map[int32][]*corev1.Pod{3: {servingDeleteInFlight(lossPod("p3", replay.DefaultRunner, 0))}})},
				lost(room), room, room,
			},
		},
		lossOnALostNode(),
		lossByAPushPastItsDeadline(),
	}
}

// lossBesideARestartedInstance is Instance 3 lost and idle under a budget of
// 1 whose hold names Instance 1: a pod that restarted and has been Ready
// again for the time given. The proven window, the time the engine waits
// before it counts such a pod as serving again, is one minute.
func lossBesideARestartedInstance(name string, readyAgain time.Duration, refused []string, tally rolloutspec.LossTally) lossWalk {
	settled := lossTick{rows: lossRows(), pods: lossPods(nil)}
	idle := lossTick{
		rows: lossRows(), holds: budgetHoldOf(1, namesARestarted),
		pods: lossPods(map[int32][]*corev1.Pod{1: {readyFor(lossPod("p1", replay.DefaultRunner, 0), readyAgain)}, 3: nil}),
	}
	lost := idle
	lost.events = []replay.TimelineEvent{lossOf("pod.deleted", "")}
	return lossWalk{name: name, grace: time.Minute, ticks: []lossTick{settled, lost, idle, idle}, refused: refused, tally: tally}
}

// lossOfAGangLeader is a gang of a leader and a worker whose leader is
// deleted. The worker stood at the loss, so it rebuilds nothing.
func lossOfAGangLeader() lossWalk {
	gangs := func(third []*corev1.Pod) map[int32][]*corev1.Pod {
		pods := map[int32][]*corev1.Pod{}
		for i := range 3 {
			pods[int32(i)] = []*corev1.Pod{lossPod(fmt.Sprintf("l%d", i), replay.RunnerLeader, 0), lossPod(fmt.Sprintf("w%d", i), replay.RunnerWorker, 0)}
		}
		pods[3] = third
		return pods
	}
	whole := lossTick{rows: lossRows(), pods: gangs([]*corev1.Pod{lossPod("l3", replay.RunnerLeader, 0), lossPod("w3", replay.RunnerWorker, 0)})}
	workerOnly := lossTick{rows: lossRows(0), pods: gangs([]*corev1.Pod{lossPod("w3", replay.RunnerWorker, 0)}), holds: budgetHoldOf(2, namesTheLost)}
	first := workerOnly
	first.events = []replay.TimelineEvent{lossOf("pod.deleted", replay.RunnerLeader)}
	return lossWalk{
		name: "the worker a gang keeps after its leader is deleted rebuilds nothing", perInstance: 2,
		ticks:   []lossTick{whole, first, workerOnly, workerOnly},
		refused: []string{lossSays(4, lossDeleted, 3, "0s", 1, 2)},
		tally:   rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Room: 3, Longest: 2},
	}
}

// lossOnALostNode is a node lost under the pods of Instances 2 and 3. The
// pod of Instance 3 keeps its name on the node, so the count stands aside
// for it, and reads Instance 2, whose pod is gone.
func lossOnALostNode() lossWalk {
	bound := func(third []*corev1.Pod, second []*corev1.Pod) map[int32][]*corev1.Pod {
		pods := lossPods(nil)
		for _, list := range pods {
			for _, pod := range list {
				onNode(pod, lossNodeOfOthers)
			}
		}
		pods[2], pods[3] = second, third
		return pods
	}
	p2 := func() *corev1.Pod { return onNode(lossPod("p2", replay.DefaultRunner, 0), lossNodeLost) }
	p3 := func() *corev1.Pod { return onNode(lossPod("p3", replay.DefaultRunner, 0), lossNodeLost) }
	before := lossTick{rows: lossRows(), pods: bound([]*corev1.Pod{p3()}, []*corev1.Pod{p2()})}
	after := lossTick{rows: lossRows(2), pods: bound([]*corev1.Pod{podNotReady(p3())}, nil), holds: budgetHoldOf(2, namesTheLost)}
	first := after
	first.events = []replay.TimelineEvent{lossOf("pod.nodeLost", "")}
	return lossWalk{
		name:  "a lost node takes every Instance on it, and a lost pod that keeps its name there waits for the force delete",
		ticks: []lossTick{before, first, after, after},
		tally: rolloutspec.LossTally{Taken: 2, Ticks: 3, Down: 6, Rebuilt: 3, Waited: 3},
	}
}

// lossByAPushPastItsDeadline is an update of Instance 3 that runs into its
// deadline with its new pod never Ready. The pod stood when the deadline
// took the Instance, so it rebuilds nothing.
func lossByAPushPastItsDeadline() lossWalk {
	unready := func() map[int32][]*corev1.Pod {
		return lossPods(map[int32][]*corev1.Pod{3: {podNotReady(lossPod("p3b", replay.DefaultRunner, 1))}})
	}
	open := lossRows(3)
	open[3].Operation.Deadline = metav1.NewTime(lossStart.Add(90 * time.Second))
	failed := lossRows()
	failed[3].Phase = types.InstancePhaseFailed
	holds := []types.RolloutHold{{
		Gate: types.RolloutHoldGateBudget, Reason: "per-Component unavailability budget 1 exhausted; Instance 3 on revision rev-2 not serving",
	}}
	after := lossTick{rows: failed, pods: unready(), holds: holds}
	first := after
	first.events, first.after = []replay.TimelineEvent{{ID: lossDeadlineEvent}}, 91*time.Second
	return lossWalk{
		name:    "an update that runs into its deadline takes its Instance",
		ticks:   []lossTick{{rows: open, pods: unready()}, first, after, after},
		refused: []string{lossSays(4, lossByDeadline, 3, "0s", 0, 1)},
		tally:   rolloutspec.LossTally{Taken: 1, Ticks: 3, Down: 3, Idle: 3, Held: 3, Room: 3, Longest: 2},
	}
}

// lossRefusesAStagedWalk hands the count the first staged walk, a lost
// Instance left idle beside a Budget hold with room, and returns what the
// count finds.
func lossRefusesAStagedWalk(t *testing.T) []string {
	t.Helper()
	return lossRules()[0].read().says()
}

// TestLostInstancesChargedOnceOnStagedWalks holds the watch to its rules on
// walks built by hand. A walk that names a refusal is a control: the watch
// must refuse it, in those words and at that tick.
func TestLostInstancesChargedOnceOnStagedWalks(t *testing.T) {
	for _, walk := range lossRules() {
		t.Run(walk.name, func(t *testing.T) {
			read := walk.read()
			if says := read.says(); !slices.Equal(says, walk.refused) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(walk.refused, "\n"), strings.Join(says, "\n"))
			}
			if read.LossTally != walk.tally {
				t.Errorf("the watch counts %+v, and the walk has %+v", read.LossTally, walk.tally)
			}
		})
	}
}

// lossControlWalk is a recorded walk whose one Instance loses its pod at
// tick 2. The engine rebuilds it, and the clock moves two minutes at tick 3.
const lossControlWalk = "failed-repair-resume"

// lossShown reads a recorded walk with each tick shown as shown returns it,
// and returns what the count finds.
func lossShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) []string {
	t.Helper()
	var watch *lossWatch
	recordedWalkShown(t, name, shown, func(scenario *replay.Scenario) replay.TickObserver {
		watch = newLossWatch(scenario)
		return watch.observe
	})
	return watch.read.says()
}

// fromTick shows the ticks from the one given on as broken returns them.
func fromTick(tick int, broken func(view replay.TickView) replay.TickView) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick < tick {
			return view
		}
		return broken(view)
	}
}

// leftIdleUnderAHoldWithRoom is a tick's view as it would read had the
// engine left Instance 0 alone under a Budget hold with room: no pod of the
// Instance, no operation on a row, and the hold.
func leftIdleUnderAHoldWithRoom(view replay.TickView) replay.TickView {
	pods := maps.Clone(view.Pods)
	delete(pods, 0)
	view.Pods = pods
	view.Rows = slices.Clone(view.Rows)
	for i := range view.Rows {
		view.Rows[i].Operation = nil
	}
	view.Holds = budgetHoldOf(1, "")
	return view
}

// TestALostInstanceLeftIdleOnARecordedWalkIsRefused reads a recorded walk
// for the loss its own event stages. As recorded the engine rebuilds the
// Instance, and the count says nothing. Shown from the loss on as left idle
// under a Budget hold with room, the walk is refused at tick 3: its second
// tick in that picture, two minutes after the first.
func TestALostInstanceLeftIdleOnARecordedWalkIsRefused(t *testing.T) {
	if recorded := lossShown(t, lossControlWalk, asRecorded); len(recorded) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(recorded, "\n"))
	}
	want := "tick 3: Instance 0, whose pod was deleted from outside at tick 2, has stood down for 2 ticks in a row (2m0s of the walk's clock) " +
		"with no operation on its row and no pod made after the loss, while its side holds on gate Budget with room: " +
		"0 Instance(s) charged against a budget of 1"
	got := lossShown(t, lossControlWalk, fromTick(2, leftIdleUnderAHoldWithRoom))
	if len(got) != 1 || got[0] != want {
		t.Fatalf("with the lost Instance shown idle from tick 2 on, the count must say exactly\n%s\nand it says:\n%s", want, strings.Join(got, "\n"))
	}
}
