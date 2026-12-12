package replay_test

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A lost Instance is charged to the budget once. This is reading Y, made
// on every walk of the lane on which a loss takes an Instance, with no row
// per walk. The rule, in one example: 12 pods roll two at a time, and the
// pod of Instance 3 is deleted by hand. One update is in flight, so the
// budget of 2 has room for one more. If the side now holds on gate Budget
// and nobody rebuilds Instance 3, the engine counted the lost Instance
// twice: once as down, and once more as the start that would rebuild it.
//
// The words, as the count reads them off the walk's events and one tick's
// view:
//
//   - A loss takes an Instance when an event of the walk takes its pod and
//     the engine did not ask for it: lossEvents lists the events. A
//     pod.deleted that ends a delete already in flight is the engine's own
//     and takes nothing. A lost node takes every Instance with a pod on it.
//     An update that runs into its deadline is a push whose new pod never
//     reported Ready, and takes its Instance too.
//   - A taken Instance is down while its standing pods are not a whole
//     serving set. A pod stands while no delete is in flight on it, and it
//     serves when it reports Ready and keeps the serving gate.
//   - Somebody rebuilds a down Instance when its row names an operation, or
//     when it has a standing pod that was made after the loss. A pod that
//     already stood at the loss rebuilds nothing.
//   - A lost pod that still holds its name on a lost node waits for the
//     force delete to free the name. The count stands aside there.
//   - The side holds on gate Budget when the pass recorded a hold of that
//     gate whose reason names a budget.
//   - The budget has room when the Instances charged to it, plus one, fit in
//     the named number. Charged are the rows that name an operation and the
//     Instances the hold itself names as not serving. The idle taken
//     Instances are not among them: their one charge is the room the count
//     asks about.
//
// The count is strict in three places. Only a pod made after the loss is a
// rebuild, so the three workers a gang keeps after its leader is deleted
// do not excuse the gang. The count reads every Budget hold the pass
// recorded, not only the one hold the status keeps. And it waits
// rolloutspec.LossSettleTicks ticks before it refuses the picture.
//
// The count charges what the engine charges. Beside the rows with an
// operation, the engine charges the Instances its hold names as not
// serving: one whose pod restarted and has been Ready again for less than
// the proven window, the time the engine waits before it counts such a pod
// as serving again. Example: a budget of 1, Instance 1 named by the hold
// as Ready again for 20 of 60 seconds, Instance 3 lost and idle. A count of
// the rows with an operation alone reads 0 charged and a loss charged
// twice. The count charges Instance 1 and reads the hold as the roll's own
// pacing. It takes the hold's word only where the pods bear it out: a named
// Instance that serves whole and has done so for the whole window is no
// charge, so a hold that spends the budget on serving Instances is refused.

// lossEvents are the events of a walk that take a pod the engine did not
// ask to lose, each with the clause a finding names the loss by.
var lossEvents = map[string]string{
	"pod.deleted":           "whose pod was deleted from outside",
	"pod.terminating":       "whose pod was told to leave from outside",
	"pod.evicted":           "whose pod its node evicted",
	"pod.admissionRejected": "whose pod its node refused",
	"pod.refusalStatus":     "whose pod its node refused",
	"pod.phaseTerminal":     "whose pod ended on its node",
	"pod.uidRotated":        "whose pod was replaced under its name",
	"pod.stuckTerminating":  "whose terminating pod lost its kubelet",
	"pod.nodeLost":          "whose node was lost",
	"pod.containerRestart":  "whose pod restarted a container",
	"pod.waiting":           "whose pod waits on its kubelet",
	"pod.runningNotReady":   "whose pod ran and never turned Ready",
}

const (
	// lossDeadlineEvent is the event that runs an operation into its
	// deadline, and lossByDeadline the clause for the Instance a push takes
	// that way: its update ended before a pod of it reported Ready.
	lossDeadlineEvent = "timer.operationDeadline"
	lossByDeadline    = "whose push ran into its deadline with no Ready pod"
)

// podBefore is one pod as the last view listed it, or as the scenario
// seeds it before any view.
type podBefore struct {
	slot     podSlot
	uid      k8stypes.UID
	node     string
	deleting bool
}

// takenInstance is one Instance a loss took: the tick and the clause of the
// first loss, and the pods that stood when a loss took it. start holds the
// slots of such pods while no view has shown their UIDs yet.
type takenInstance struct {
	tick  int
	how   string
	lost  map[k8stypes.UID]bool
	start map[podSlot]bool
}

// lossLeftIdle is one finding: a taken Instance left down, with nobody
// rebuilding it, beside a Budget hold with room, for the settle span.
type lossLeftIdle struct {
	tick, index, since int
	how                string
	ticks              int
	span               time.Duration
	charge             rolloutspec.Charge
}

func (l lossLeftIdle) String() string {
	return fmt.Sprintf("tick %d: Instance %d, %s at tick %d, has stood down for %d ticks in a row (%s of the walk's clock) with no operation on its row "+
		"and no pod made after the loss, while its side holds on gate Budget with room: %d Instance(s) charged against a budget of %d",
		l.tick, l.index, l.how, l.since, l.ticks, l.span, l.charge.Total(), l.charge.Budget)
}

// lossRead is what the watch read off one walk: the findings, and the
// counts behind them.
type lossRead struct {
	refused []lossLeftIdle
	rolloutspec.LossTally
}

// says are the findings as sentences, in tick order.
func (r lossRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// lossWatch reads one walk, tick by tick, for a lost Instance left idle
// beside a Budget hold with room.
type lossWatch struct {
	timeline []replay.Tick
	lastTick int
	// before are the pods by Instance as the last view listed them, and
	// rows that view's rows. Until a view is read, before holds the pods
	// the scenario starts with.
	before    map[int32][]podBefore
	rows      []types.InstanceStatus
	viewed    bool
	taken     map[int32]*takenInstance
	lostNodes map[string]bool
	run       rolloutspec.LossRun
	read      lossRead
}

func newLossWatch(scenario *replay.Scenario) *lossWatch {
	w := &lossWatch{timeline: scenario.Timeline, before: map[int32][]podBefore{}, taken: map[int32]*takenInstance{}, lostNodes: map[string]bool{}}
	for _, pod := range scenario.Initial.Pods {
		runner := pod.Runner
		if runner == "" {
			runner = replay.DefaultRunner
		}
		w.before[pod.Index] = append(w.before[pod.Index], podBefore{slot: podSlot{pod.Index, runner, pod.Ordinal}, node: pod.Node, deleting: pod.Terminating})
	}
	return w
}

func (w *lossWatch) observe(view replay.TickView) {
	for at := max(w.lastTick+1, 1); at <= view.Tick && at <= len(w.timeline); at++ {
		for _, event := range w.timeline[at-1].Events {
			w.takeBy(at, event, view.Now)
		}
	}
	w.lastTick = view.Tick
	w.resolveStart(view)
	if !view.Spec.Teardown && len(w.taken) > 0 {
		w.read.Ticks++
		w.readTick(view)
	}
	w.remember(view)
}

// takeBy reads one event of the walk against the pods that stood before it.
func (w *lossWatch) takeBy(tick int, event replay.TimelineEvent, now time.Time) {
	if event.ID == lossDeadlineEvent {
		w.takeOverdue(tick, now)
		return
	}
	how, loss := lossEvents[event.ID]
	if !loss || event.Args.Pod == nil {
		return
	}
	index, slot := event.Args.Pod.Index, podSlot{event.Args.Pod.Index, event.Args.Pod.RunnerName(), event.Args.Pod.Ordinal}
	at := slices.IndexFunc(w.before[index], func(pod podBefore) bool { return pod.slot == slot })
	if at < 0 {
		return
	}
	pod := w.before[index][at]
	switch event.ID {
	case "pod.deleted", "pod.uidRotated":
		// The pod is gone, so a pod at its slot from here on is a new one.
		w.before[index] = slices.Delete(slices.Clone(w.before[index]), at, at+1)
		if event.ID == "pod.deleted" && pod.deleting {
			return
		}
	case "pod.terminating":
		w.before[index][at].deleting = true
	case "pod.nodeLost":
		if pod.node != "" {
			w.takeNode(pod.node, tick, how)
			return
		}
	}
	w.take(index, tick, how)
}

// takeNode takes every Instance with a pod on the lost node.
func (w *lossWatch) takeNode(node string, tick int, how string) {
	w.lostNodes[node] = true
	for index, pods := range w.before {
		if slices.ContainsFunc(pods, func(on podBefore) bool { return on.node == node }) {
			w.take(index, tick, how)
		}
	}
}

// takeOverdue takes the Instances whose update ran into its deadline: a
// push whose new pod never reported Ready.
func (w *lossWatch) takeOverdue(tick int, now time.Time) {
	for i := range w.rows {
		op := w.rows[i].Operation
		if op != nil && op.Type == types.InstanceOperationUpdate && !op.Deadline.IsZero() && !now.Before(op.Deadline.Time) {
			w.take(w.rows[i].Index, tick, lossByDeadline)
		}
	}
}

// take records that a loss took the Instance, with the pods that stood
// then: none of them is a rebuild.
func (w *lossWatch) take(index int32, tick int, how string) {
	taken := w.taken[index]
	if taken == nil {
		taken = &takenInstance{tick: tick, how: how, lost: map[k8stypes.UID]bool{}, start: map[podSlot]bool{}}
		w.taken[index] = taken
		w.read.Taken++
	}
	for _, pod := range w.before[index] {
		if w.viewed {
			taken.lost[pod.uid] = true
		} else {
			taken.start[pod.slot] = true
		}
	}
}

// resolveStart gives the pods that stood at a loss before the first view
// their UIDs, read off this view.
func (w *lossWatch) resolveStart(view replay.TickView) {
	for index, taken := range w.taken {
		for _, pod := range view.Pods[index] {
			if taken.start[slotOf(index, pod)] {
				taken.lost[pod.UID] = true
			}
		}
		clear(taken.start)
	}
}

// remember keeps the view's pods and rows for the events of the next tick.
func (w *lossWatch) remember(view replay.TickView) {
	w.before = make(map[int32][]podBefore, len(view.Pods))
	for index, pods := range view.Pods {
		for _, pod := range pods {
			w.before[index] = append(w.before[index], podBefore{slot: slotOf(index, pod), uid: pod.UID, node: pod.Spec.NodeName, deleting: pod.DeletionTimestamp != nil})
		}
	}
	w.rows, w.viewed = view.Rows, true
}

// slotOf is the slot a pod of the Instance holds, read off its labels.
func slotOf(index int32, pod *corev1.Pod) podSlot {
	runner := pod.Labels[query.LabelRunner]
	if runner == "" {
		runner = replay.DefaultRunner
	}
	ordinal, _ := strconv.ParseInt(pod.Labels[query.LabelPodOrdinal], 10, 32)
	return podSlot{index, runner, int32(ordinal)}
}

// readTick reads one tick for the picture the reading forbids, and counts
// the ticks in a row it has stood for.
func (w *lossWatch) readTick(view replay.TickView) {
	idle := w.idleTaken(view)
	if len(idle) == 0 {
		w.run.Ends()
		return
	}
	charge, ticks, span, refuse := w.read.Read(&w.run, view.Now, budgetHolds(view, idle))
	if !refuse {
		return
	}
	taken := w.taken[idle[0]]
	w.read.refused = append(w.read.refused, lossLeftIdle{
		tick: view.Tick, index: int(idle[0]), since: taken.tick, how: taken.how, ticks: ticks, span: span, charge: charge,
	})
}

// idleTaken lists, in order, the taken Instances that are down with nobody
// rebuilding them, and counts the others.
func (w *lossWatch) idleTaken(view replay.TickView) []int32 {
	rows := map[int32]*types.InstanceStatus{}
	for i := range view.Rows {
		rows[view.Rows[i].Index] = &view.Rows[i]
	}
	var idle []int32
	for index, taken := range w.taken {
		row := rows[index]
		if row == nil && index >= view.Spec.Replicas {
			continue // the spec asks for no such Instance
		}
		standing := standingPods(view.Pods[index])
		if servesWhole(view, standing) {
			continue
		}
		w.read.Down++
		made := slices.ContainsFunc(standing, func(pod *corev1.Pod) bool { return !taken.lost[pod.UID] })
		switch {
		case (row != nil && row.Operation != nil) || made:
			w.read.Rebuilt++
		case w.holdsItsName(view.Pods[index], taken):
			w.read.Waited++
		default:
			idle = append(idle, index)
		}
	}
	slices.Sort(idle)
	return idle
}

// servesWhole reports standing pods that are a whole serving set of one
// Instance.
func servesWhole(view replay.TickView, standing []*corev1.Pod) bool {
	if int32(len(standing)) < max(view.Spec.PodsPerInstance, 1) {
		return false
	}
	return !slices.ContainsFunc(standing, func(pod *corev1.Pod) bool { return !podServes(pod) })
}

// holdsItsName reports a pod the loss took that the apiserver still lists
// on a lost node: no rebuild can open until the force delete frees it.
func (w *lossWatch) holdsItsName(pods []*corev1.Pod, taken *takenInstance) bool {
	return slices.ContainsFunc(pods, func(pod *corev1.Pod) bool {
		return taken.lost[pod.UID] && w.lostNodes[pod.Spec.NodeName]
	})
}

// budgetHolds are the charges of the Budget holds the pass recorded, in
// order. A hold of another gate, or one whose reason names no budget, is
// not read.
func budgetHolds(view replay.TickView, idle []int32) []rolloutspec.Charge {
	var out []rolloutspec.Charge
	for _, hold := range view.Holds {
		budget, named := rolloutspec.HoldBudget(hold.Reason)
		if hold.Gate != types.RolloutHoldGateBudget || !named {
			continue
		}
		charge := rolloutspec.Charge{Budget: budget}
		open := map[int32]bool{}
		for i := range view.Rows {
			if view.Rows[i].Operation != nil {
				open[view.Rows[i].Index] = true
				charge.Operations++
			}
		}
		for _, index := range rolloutspec.HoldNamesNotServing(hold.Reason) {
			if !open[index] && !slices.Contains(idle, index) && !servesProven(view, index) {
				charge.Credited++
			}
		}
		out = append(out, charge)
	}
	return out
}

// servesProven reports an Instance whose standing pods are a whole serving
// set and have each been Ready for the proven window: the longer of the
// Component's minReadySeconds and the grace for a pod its kubelet keeps
// restarting. A hold that names such an Instance as not serving charges a
// serving Instance.
func servesProven(view replay.TickView, index int32) bool {
	standing := standingPods(view.Pods[index])
	if !servesWhole(view, standing) {
		return false
	}
	window := max(time.Duration(view.Spec.MinReadySeconds)*time.Second, view.StuckPodGrace)
	for _, pod := range standing {
		for i := range pod.Status.Conditions {
			ready := &pod.Status.Conditions[i]
			if ready.Type == corev1.PodReady && !ready.LastTransitionTime.IsZero() && view.Now.Sub(ready.LastTransitionTime.Time) < window {
				return false
			}
		}
	}
	return true
}

// lossKinds are the kinds of step behind a listed finding, by the key the
// list file names each with.
var lossKinds = map[string]string{
	"runner-exits-after-ready": "the pushed version's runner exits after Ready, and the engine waits for the kubelet's restart and then for the retry pause " +
		"before it rebuilds the Instance, while the roll's hold names the budget and the crashed Instance",
}

// lostInstances lists the walks whose recording shows a lost Instance left
// idle beside a Budget hold with room.
var lostInstances = &findingsList{File: "lost-instances-left-idle-under-a-budget-hold.tsv", Kinds: lossKinds}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "Y loss-charged-once", Probe: "TestNoWalkChargesALostInstanceTwice", By: "lossRead.says",
		Counts: "reads every Instance a loss of the walk took, on every tick: a pod deleted, told to leave, evicted, refused or ended from outside, " +
			"a lost node, a pod its kubelet restarts or keeps waiting, and an update that runs into its deadline. While the Instance is down, " +
			"with no operation on its row and no pod made after the loss, the side may not hold on gate Budget with room: the rows with an " +
			"operation and the Instances the hold names as not serving, plus one, within the budget the hold names. The count refuses the " +
			"picture on the third tick in a row, or on a second tick 15 seconds after the first. A walk is listed when a loss takes an " +
			"Instance on it. The count reads no loss that the walk does not stage, and it reads the hold the engine records: a " +
			"wait the engine names with another gate is not read.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return lostInstances.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.losses.Taken > 0 }))
		},
		Named: lostInstances.Names, Refuses: lossRefusesAStagedWalk,
	})
}

// TestNoWalkChargesALostInstanceTwice reads every walk of the lane on every
// tick. An Instance a loss took is not left down, with nobody rebuilding
// it, while its side holds on gate Budget with room left in that budget.
func TestNoWalkChargesALostInstanceTwice(t *testing.T) {
	// The count reads the replay itself. A walk whose replay stopped, or
	// whose trace left its golden, shows what the count found before its
	// subtest fails for that.
	scenarios, replays := loadScenarios(t), observedCorpus(t)
	for i, tc := range scenarios {
		r := replays[i]
		t.Run(tc.name, func(t *testing.T) {
			lostInstances.HoldWalk(t, tc.name, r.losses.says())
			if r.err != nil {
				t.Fatal(r.err)
			}
		})
	}
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	lostInstances.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	longest := 0
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.Add(r.losses.Numbers()...)
			longest = max(longest, r.losses.Longest)
		}
	}
	t.Logf("lost Instances charged once: %d walks read, %d on which a loss takes an Instance and %d with no loss; %d Instances taken, read on %d ticks; "+
		"tick by tick a taken Instance is down %d times, %d of them with a rebuild open and %d while its lost pod holds its name on a lost node; "+
		"on %d ticks a taken Instance is down with nobody rebuilding it, %d of them beside a Budget hold: %d with room and %d paced by what the hold charges; "+
		"on %d of the paced ticks a count of operations alone has room; the longest run with room that the count does not refuse is %d tick(s); "+
		"%d walks are listed with a lost Instance left idle",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], sum.Of[2], sum.Of[3], sum.Of[4], sum.Of[5], sum.Of[6], sum.Of[7], sum.Of[8], sum.Of[9],
		longest, len(lostInstances.Names()))
	if sum.Of[0] == 0 || sum.Of[3] == 0 || sum.Of[6] == 0 {
		t.Fatalf("the count read %d taken Instances, %d rebuilds and %d Budget holds beside an idle one, so it reads nothing", sum.Of[0], sum.Of[3], sum.Of[6])
	}
}
