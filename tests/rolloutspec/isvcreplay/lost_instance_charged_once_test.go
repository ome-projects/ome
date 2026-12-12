package isvcreplay_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A lost Instance is charged to the budget once. This is reading Y, made
// on every walk of the lane on which a loss takes an Instance, with no row
// per walk. The Instance lane's count of the same name states the whole
// rule. This lane can hold one half of it.
//
// The replica controller does not run here. A walk's events say which pod
// goes and when its replacement is made, and no side records a hold. So no
// test of this lane can say that the engine rebuilds a lost Instance: the
// Instance lane's count holds that. What runs here is the group's own
// gate, and the count holds its arithmetic:
//
//   - A loss is one of the stand-in's words. pod.stableGone and
//     pod.canaryCrashed always take their Instance. member.capacityLost also
//     stages a step of the roll itself, so it takes an Instance only where
//     the Instance served whole before, does not now, and its row names no
//     attempt of the replica controller in the same publication.
//   - While a taken Instance is down, the count asks the production gate
//     whether the group's unavailability budget refuses the side one more
//     Instance out of rotation. A refusal that names a budget is the Budget
//     hold the engine records for a start it puts to the gate.
//   - The refusal is sound when the Instances charged, plus one, are over
//     the budget. Charged are the rows that name an operation and the
//     Instances the gate names as not serving, each once and only where the
//     pods bear the gate out: the Instance does not serve whole. An
//     Instance the gate names as Ready again for less than a window is
//     charged on the gate's word: the stand-in dates a pod's conditions at
//     the tick it renders the pod, so no pod says how long it has been
//     Ready.
//
// A gate that refuses with room charges a lost Instance twice, or charges
// an Instance that serves. Example: 12 prefill Instances under a budget of
// 3. Instances 0 and 1 are Failed and the pod of Instance 11 is gone. The
// gate refuses and names the three: 3 charged, and one more is 4, over 3. A
// gate that counted Instance 11 twice would refuse the same side at a
// budget of 4, where 3 charged and one more fit, and the count fails.
//
// The gate answers from the rows and pods of the tick it is asked on, so
// the count refuses the first tick that shows the picture.
//
// The count does not read the side's own budget, which only the engine
// asks, or a loss the walk does not stage. A push whose new pod never
// reports Ready is member.failed here, a step of the roll's own retry
// record, and takes no Instance.

// memberLossEvents are the stand-in's events that take a pod, each with the
// clause a finding names the loss by, and whether the event is always a
// loss.
var memberLossEvents = map[string]struct {
	how    string
	always bool
}{
	"pod.stableGone":      {"whose pod on the current version went", true},
	"pod.canaryCrashed":   {"whose pod of the new version crashed", true},
	"member.capacityLost": {"whose pod went with no attempt on its row", false},
}

// attemptPhases are the phases a row reads while the replica controller
// acts on its Instance. The stand-in publishes some attempts by the phase
// alone, where the engine writes the operation beside it.
var attemptPhases = []v1beta1.OMENativeInstancePhase{
	v1beta1.OMENativeInstanceUpdating, v1beta1.OMENativeInstanceRestarting, v1beta1.OMENativeInstanceCreating,
	v1beta1.OMENativeInstanceMigrating, v1beta1.OMENativeInstanceDeleting,
}

// memberInstance names one Instance of one side.
type memberInstance struct {
	component v1beta1.ComponentType
	index     int32
}

// memberPodBefore is one standing pod as the last view listed it.
type memberPodBefore struct {
	uid    k8stypes.UID
	served bool
}

// takenMemberInstance is one Instance a loss took: the tick and the clause
// of the first loss, the pods that stood then, and how many they were.
type takenMemberInstance struct {
	tick  int
	how   string
	lost  map[k8stypes.UID]bool
	whole int
}

// memberChargedTwice is one finding: the gate refuses a side on Budget
// while a taken Instance of it is down, and the Instances charged leave
// room.
type memberChargedTwice struct {
	tick      int
	component v1beta1.ComponentType
	index     int32
	since     int
	how       string
	charge    rolloutspec.Charge
}

func (l memberChargedTwice) String() string {
	return fmt.Sprintf("tick %d: the group's gate refuses %s one more Instance out of rotation on a budget of %d while %s Instance %d, %s at tick %d, is down, "+
		"and the rows and pods show %d Instance(s) charged: the budget has room, so the gate charges an Instance twice or one that serves",
		l.tick, l.component, l.charge.Budget, l.component, l.index, l.how, l.since, l.charge.Total())
}

// memberLossRead is what the watch read off one walk: the findings, and the
// counts behind them. Idle counts a side tick by tick while a taken
// Instance of it is down with no attempt on its row and no pod made after
// the loss. The walk's script decides that, and the count does not read it.
type memberLossRead struct {
	refused []memberChargedTwice
	rolloutspec.LossTally
}

// says are the findings as sentences, in tick order.
func (r memberLossRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// memberLossWatch reads one walk, tick by tick, for a refusal of the
// group's Budget gate that charges a lost Instance twice.
type memberLossWatch struct {
	timeline []replay.Tick
	lastTick int
	// before are the standing pods by Instance as the last view listed them.
	before map[memberInstance][]memberPodBefore
	taken  map[memberInstance]*takenMemberInstance
	// gate asks the group's unavailability budget about one side. A staged
	// picture hands its own answer.
	gate func(view replay.TickView, c v1beta1.ComponentType) (reason string, refuses bool)
	// said are the sides whose refusal with room the watch has named, kept
	// while the side shows it tick after tick.
	said map[v1beta1.ComponentType]bool
	read memberLossRead
}

func newMemberLossWatch(scenario *replay.Scenario) *memberLossWatch {
	watch := &memberLossWatch{
		before: map[memberInstance][]memberPodBefore{}, taken: map[memberInstance]*takenMemberInstance{}, gate: askBudgetGate,
		said: map[v1beta1.ComponentType]bool{},
	}
	// A nil scenario is a twin, which stages no loss event of its own.
	if scenario != nil {
		watch.timeline = scenario.Timeline
	}
	return watch
}

func (w *memberLossWatch) observe(view replay.TickView) {
	pods := podsByMemberInstance(view)
	for at := max(w.lastTick+1, 1); at <= view.Tick && at <= len(w.timeline); at++ {
		for _, event := range w.timeline[at-1].Events {
			w.takeBy(at, event, view, pods)
		}
	}
	w.lastTick = view.Tick
	if len(w.taken) > 0 {
		w.read.Ticks++
		w.readTick(view, pods)
	}
	w.before = make(map[memberInstance][]memberPodBefore, len(pods))
	for instance, list := range pods {
		for _, pod := range standingMemberPods(list) {
			w.before[instance] = append(w.before[instance], memberPodBefore{uid: pod.UID, served: memberPodServes(pod)})
		}
	}
}

// podsByMemberInstance buckets the view's pods by side and Instance.
func podsByMemberInstance(view replay.TickView) map[memberInstance][]*corev1.Pod {
	out := map[memberInstance][]*corev1.Pod{}
	for c, list := range view.Pods {
		for _, pod := range list {
			if index, ok := query.InstanceIdxFromLabels(pod); ok {
				out[memberInstance{c, index}] = append(out[memberInstance{c, index}], pod)
			}
		}
	}
	return out
}

// standingMemberPods are the pods with no delete in flight.
func standingMemberPods(pods []*corev1.Pod) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil {
			out = append(out, pod)
		}
	}
	return out
}

// memberPodServes reports a standing pod that reports Ready and keeps the
// serving gate, read off the pod itself.
func memberPodServes(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && podConditionTrue(pod, corev1.PodReady) && podConditionTrue(pod, podreadiness.ConditionType)
}

// servesWholeSet reports standing pods, so many at least, that all serve.
func servesWholeSet(standing []*corev1.Pod, whole int) bool {
	return len(standing) >= max(whole, 1) && !slices.ContainsFunc(standing, func(pod *corev1.Pod) bool { return !memberPodServes(pod) })
}

// memberRow is the published row of one Instance, nil when its side
// publishes none.
func memberRow(view replay.TickView, instance memberInstance) *v1beta1.OMENativeInstanceStatus {
	ir := view.Replicas[instance.component]
	if ir == nil {
		return nil
	}
	rows := ir.Status.InstanceStatuses
	for i := range rows {
		if rows[i].Index == instance.index {
			return &rows[i]
		}
	}
	return nil
}

// namesAnAttempt reports a row the replica controller acts on: it names an
// operation, or reads a phase of an attempt.
func namesAnAttempt(row *v1beta1.OMENativeInstanceStatus) bool {
	return row != nil && (row.Operation != nil || slices.Contains(attemptPhases, row.Phase))
}

// takeBy reads one event of the walk against the pods that stood before it
// and the rows the members published after it.
func (w *memberLossWatch) takeBy(tick int, event replay.TimelineEvent, view replay.TickView, pods map[memberInstance][]*corev1.Pod) {
	kind, loss := memberLossEvents[event.ID]
	if !loss || event.Args.Component == "" {
		return
	}
	for instance, stood := range w.before {
		if string(instance.component) != event.Args.Component || (event.Args.Index != nil && *event.Args.Index != instance.index) {
			continue
		}
		if !kind.always && !wentWithNoAttempt(view, instance, stood, pods[instance]) {
			continue
		}
		taken := w.taken[instance]
		if taken == nil {
			taken = &takenMemberInstance{tick: tick, how: kind.how, lost: map[k8stypes.UID]bool{}, whole: len(stood)}
			w.taken[instance] = taken
			w.read.Taken++
		}
		for _, pod := range stood {
			taken.lost[pod.uid] = true
		}
	}
}

// wentWithNoAttempt reports an Instance that served whole before the tick's
// events, does not now, and whose row names no attempt of the replica
// controller: its pod went from outside.
func wentWithNoAttempt(view replay.TickView, instance memberInstance, stood []memberPodBefore, now []*corev1.Pod) bool {
	if slices.ContainsFunc(stood, func(pod memberPodBefore) bool { return !pod.served }) || servesWholeSet(standingMemberPods(now), len(stood)) {
		return false
	}
	return !namesAnAttempt(memberRow(view, instance))
}

// readTick reads one tick, side by side: while a taken Instance of a side
// is down, a refusal of the gate must be sound. A side that shows a refusal
// with room tick after tick is named at the first of those ticks.
func (w *memberLossWatch) readTick(view replay.TickView, pods map[memberInstance][]*corev1.Pod) {
	down, idle := w.downTaken(view, pods)
	shows := map[v1beta1.ComponentType]bool{}
	for _, c := range slices.Sorted(maps.Keys(down)) {
		if idle[c] {
			w.read.Idle++
		}
		reason, refuses := w.gate(view, c)
		budget, named := rolloutspec.HoldBudget(reason)
		if !refuses || !named {
			continue
		}
		w.read.Held++
		charge := chargedBy(view, c, reason, pods)
		charge.Budget = budget
		if !charge.Room() {
			w.read.Paced++
			if charge.RoomByOperationsAlone() {
				w.read.Differs++
			}
			continue
		}
		w.read.Room++
		shows[c] = true
		if w.said[c] {
			continue
		}
		first := slices.Min(down[c])
		taken := w.taken[memberInstance{c, first}]
		w.read.refused = append(w.read.refused, memberChargedTwice{tick: view.Tick, component: c, index: first, since: taken.tick, how: taken.how, charge: charge})
	}
	w.said = shows
}

// downTaken lists, by side, the taken Instances that are down, and says
// which sides have one with no attempt on its row and no pod made after the
// loss.
func (w *memberLossWatch) downTaken(view replay.TickView, pods map[memberInstance][]*corev1.Pod) (down map[v1beta1.ComponentType][]int32, idle map[v1beta1.ComponentType]bool) {
	down, idle = map[v1beta1.ComponentType][]int32{}, map[v1beta1.ComponentType]bool{}
	for instance, taken := range w.taken {
		row := memberRow(view, instance)
		if ir := view.Replicas[instance.component]; row == nil && (ir == nil || ir.Spec.Replicas == nil || instance.index >= *ir.Spec.Replicas) {
			continue // the spec asks for no such Instance
		}
		standing := standingMemberPods(pods[instance])
		if servesWholeSet(standing, taken.whole) {
			continue
		}
		w.read.Down++
		down[instance.component] = append(down[instance.component], instance.index)
		if namesAnAttempt(row) || slices.ContainsFunc(standing, func(pod *corev1.Pod) bool { return !taken.lost[pod.UID] }) {
			w.read.Rebuilt++
		} else {
			idle[instance.component] = true
		}
	}
	return down, idle
}

// chargedBy counts what a refusal of the gate charges: the rows that name
// an operation, and the Instances the reason names as not serving, each
// once. A named Instance is charged where it does not serve whole, or
// where the reason states a window for it.
func chargedBy(view replay.TickView, c v1beta1.ComponentType, reason string, pods map[memberInstance][]*corev1.Pod) rolloutspec.Charge {
	var charge rolloutspec.Charge
	ir := view.Replicas[c]
	if ir == nil {
		return charge
	}
	open := map[int32]bool{}
	rows := ir.Status.InstanceStatuses
	for i := range rows {
		if rows[i].Operation != nil {
			open[rows[i].Index] = true
			charge.Operations++
		}
	}
	var perInstance int32
	for _, runner := range ir.Spec.Runners {
		perInstance += runner.Size
	}
	windows := rolloutspec.HoldStatesWindows(reason)
	for _, index := range rolloutspec.HoldNamesNotServing(reason) {
		if open[index] {
			continue
		}
		_, insideAWindow := windows[index]
		if insideAWindow || !servesWholeSet(standingMemberPods(pods[memberInstance{c, index}]), int(perInstance)) {
			charge.Credited++
		}
	}
	return charge
}

// budgetGateScheme is the scheme of the reader the gate is asked through.
var budgetGateScheme = sync.OnceValues(func() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	return scheme, nil
})

// budgetGateReads is the live reader the gate consults: the service, the
// revisions, the replicas as the members published them, and the pods.
func budgetGateReads(view replay.TickView) (client.Reader, error) {
	scheme, err := budgetGateScheme()
	if err != nil {
		return nil, err
	}
	objs := []client.Object{view.Service.DeepCopy()}
	seen := map[string]bool{}
	for _, cr := range view.Revisions {
		seen[cr.Name] = true
		objs = append(objs, cr.DeepCopy())
	}
	for c, ir := range view.Replicas {
		objs = append(objs, ir.DeepCopy())
		for _, name := range []string{ir.Status.CurrentRevision, ir.Status.UpdateRevision} {
			if name != "" && !seen[name] {
				seen[name] = true
				objs = append(objs, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: ir.Namespace, Name: name}})
			}
		}
		for _, pod := range view.Pods[c] {
			objs = append(objs, podForGateRead(pod))
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build(), nil
}

// askBudgetGate asks the production gate whether the group's unavailability
// budget refuses the side one more Instance out of rotation. A side in no
// group, or one whose plan no run has recorded, is asked nothing: no start
// of it reaches the budget.
func askBudgetGate(view replay.TickView, c v1beta1.ComponentType) (reason string, refuses bool) {
	if view.Service == nil {
		return "", false
	}
	reads, err := budgetGateReads(view)
	if err != nil {
		return "", false
	}
	gate := coordination.ResolveGateContextWithDefaults(context.Background(), reads, view.Service, c, coordination.GroupDefaults{})
	if gate.ShortCircuit || gate.Hold {
		return "", false
	}
	allowed, reason := gate.CheckUnavailability(0)
	return reason, !allowed
}

// memberLossKinds are the kinds of step behind a listed finding, by the key
// the list file names each with.
var memberLossKinds = map[string]string{
	"failed-surge-off-the-serving-count": "the stand-in leaves a Failed row out of the serving count it publishes while the row's old pod still serves",
}

// lostMemberInstances lists the walks whose recording shows the gate
// refusing a side with room while a taken Instance of it is down.
var lostMemberInstances = &findingsList{File: "lost-instances-charged-twice-by-the-group-gate.tsv", Kinds: memberLossKinds}

func init() {
	declareHeld(heldReading{
		Reading: "Y loss-charged-once", Probe: "TestNoWalkChargesALostInstanceTwice", By: "memberLossRead.says",
		Counts: "reads every Instance a loss of the walk took, on every tick: a pod that pod.stableGone or pod.canaryCrashed takes, and a pod " +
			"member.capacityLost takes off an Instance whose row names no attempt. While the Instance is down, the count asks the production " +
			"gate whether the group's unavailability budget refuses its side. A refusal must be sound: the rows with an operation and the " +
			"Instances the gate names as not serving, each once and only where the pods bear the gate out, plus one, are over the budget. " +
			"A walk is listed when a loss takes an Instance on it. The replica controller does not run in this lane, so the count holds the " +
			"gate's arithmetic and no rebuild: the Instance lane's count holds that the engine rebuilds a lost Instance. It does not " +
			"read the side's own budget.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return lostMemberInstances.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.losses.Taken > 0 }))
		},
		Named: lostMemberInstances.Names, Refuses: memberLossRefusesAStagedWalk,
	})
}

// TestNoWalkChargesALostInstanceTwice reads every walk of the lane on every
// tick. While an Instance a loss took is down, the group's gate refuses its
// side on Budget only when the Instances it charges fill the budget.
func TestNoWalkChargesALostInstanceTwice(t *testing.T) {
	// The count reads the replay itself. A walk whose replay stopped, or
	// whose trace left its golden, shows what the count found before its
	// subtest fails for that.
	scenarios, replays := loadScenarios(t), observedCorpus(t)
	for i, tc := range scenarios {
		r := replays[i]
		t.Run(tc.name, func(t *testing.T) {
			lostMemberInstances.HoldWalk(t, tc.name, r.losses.says())
			if r.err != nil {
				t.Fatal(r.err)
			}
		})
	}
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	lostMemberInstances.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.Add(r.losses.Numbers()...)
		}
	}
	t.Logf("lost Instances charged once: %d walks read, %d on which a loss takes an Instance and %d with no loss; %d Instances taken, read on %d ticks; "+
		"tick by tick a taken Instance is down %d times, %d of them with an attempt on its row or a pod made after the loss; "+
		"a side has a taken Instance down with neither on %d ticks, which the walk's script decides; "+
		"the gate refuses a side on Budget beside a taken Instance that is down %d times: %d sound and %d with room; "+
		"on %d of the sound refusals a count of the rows with an operation alone has room; %d walks are listed",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], sum.Of[2], sum.Of[3], sum.Of[5], sum.Of[6], sum.Of[8], sum.Of[7], sum.Of[9],
		len(lostMemberInstances.Names()))
	if sum.Of[0] == 0 || sum.Of[8] == 0 {
		t.Fatalf("the count read %d taken Instances and %d sound refusals of the gate, so it reads nothing", sum.Of[0], sum.Of[8])
	}
}
