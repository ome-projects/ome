package replay_test

import (
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// An Instance reported Ready takes traffic. This is reading
// G, ready serving, made on every walk of the lane with no row per walk.
// The rule, in one sentence: an Instance whose row reads Ready,
// and whose full set of pods reports Ready, has a pod with the serving
// gate True that a Service of its version lists.
//
// The words, as the count reads them off one tick's view:
//
//   - A pod stands while no delete is in flight on it. The count reads no
//     other pod.
//   - The count does not read an Instance that is short of a pod or has a
//     pod that does not report Ready. Such an Instance belongs to the
//     status-truth reading and to the readings of a wait. They are
//     counted apart.
//   - The lane runs no endpoints controller. A Service of a version lists
//     a nonterminal pod that stands, reports Ready, keeps the serving gate and is no
//     gang worker. That is the rule the test of reading B derives every
//     list by, so the count takes a pod as listed by the same rule.
//   - The count reads the Ready condition, the serving gate and the runner
//     label off the pod itself. It calls no reader of the engine, so an
//     engine that takes a pod for serving changes nothing the count sees.
//
// The count waits for nothing before it fails: the pass that writes Ready
// on the row opens the gate, and the view is read once the pass has run.
// The count refuses a row on the first tick.
//
// The count does not read two things. First, a row that does not read
// Ready: a Ready pod under a row that still starts is a step of the roll.
// Second, the traffic weights and the request path: a version at a share
// of zero keeps its pods listed and passes.

// readyRowOut is one Ready row whose Instance has every pod Ready and none
// in rotation.
type readyRowOut struct {
	tick  int
	index int32
	pods  int
	// why says what keeps the Instance out of rotation.
	why string
}

func (r readyRowOut) String() string {
	return fmt.Sprintf("tick %d: the row of Instance %d reads Ready with all %d pod(s) Ready, and %s", r.tick, r.index, r.pods, r.why)
}

// rotationRead is what the watch read off one walk.
type rotationRead struct {
	// refused are the rows the rule refuses.
	refused []readyRowOut
	// held counts the Ready rows read against their pods. excused counts
	// the Ready rows the count does not read: an Instance short of a pod,
	// or with a pod that does not report Ready.
	held, excused int
}

// says are the refused rows as sentences, in tick order.
func (r rotationRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// rotationWatch reads one walk, tick by tick, for a Ready row whose
// Instance takes no traffic.
type rotationWatch struct{ read rotationRead }

func (w *rotationWatch) observe(view replay.TickView) {
	for i := range view.Rows {
		row := &view.Rows[i]
		if row.Phase != types.InstancePhaseReady {
			continue
		}
		pods := standingPods(view.Pods[row.Index])
		if int32(len(pods)) < max(view.Spec.PodsPerInstance, 1) || !everyPodReady(pods) {
			w.read.excused++
			continue
		}
		w.read.held++
		if why := outOfRotation(pods); why != "" {
			w.read.refused = append(w.read.refused, readyRowOut{tick: view.Tick, index: row.Index, pods: len(pods), why: why})
		}
	}
}

// standingPods are the pods with no delete in flight.
func standingPods(pods []*corev1.Pod) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil {
			out = append(out, pod)
		}
	}
	return out
}

// conditionTrue reports a pod whose status carries the condition at True.
func conditionTrue(pod *corev1.Pod, kind corev1.PodConditionType) bool {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == kind {
			return pod.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

// everyPodReady reports pods that all report Ready.
func everyPodReady(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if !conditionTrue(pod, corev1.PodReady) {
			return false
		}
	}
	return true
}

// outOfRotation says what keeps an Instance out of rotation whose standing
// pods all report Ready, and nothing when one of them keeps the serving
// gate and is a pod a Service lists.
func outOfRotation(pods []*corev1.Pod) string {
	var gated []string
	ended := false
	for _, pod := range pods {
		if !conditionTrue(pod, podreadiness.ConditionType) {
			continue
		}
		if rolloutspec.PodEnded(pod) {
			ended = true
			continue
		}
		if pod.Labels[query.LabelRunner] != replay.RunnerWorker {
			return ""
		}
		gated = append(gated, pod.Name)
	}
	if len(gated) == 0 {
		if ended {
			return "only pods in a terminal phase keep the serving gate True"
		}
		return "no pod of it has the serving gate True"
	}
	return fmt.Sprintf("only %s keeps the serving gate, which no Service lists", strings.Join(gated, ", "))
}

// readyRowKinds are the kinds of step behind a listed Ready row, by the
// key the list file names each with.
var readyRowKinds = map[string]string{
	"restart-staged-ready": "the walk restarts a runner and takes its pod out of the serving gate with events that leave the pod's Ready condition True, " +
		"and the row reads Ready until the kubelet backs the pod off",
}

// readyRows lists the walks whose recording shows a Ready row with every
// pod Ready and none in rotation.
var readyRows = &findingsList{File: "ready-rows-out-of-rotation.tsv", Kinds: readyRowKinds}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "G ready-not-serving", Probe: "TestNoReadyRowStandsOutOfRotation", By: "rotationRead.says",
		Counts: "reads every row that says Ready, on every tick. Where the Instance has its full set of standing pods and each " +
			"reports Ready, one of them must keep the serving gate and be a pod a Service of its version lists: one that stands, " +
			"reports Ready, keeps the gate and is no gang worker. A walk is listed when the count read a row on it. The count " +
			"does not read an Instance short of a pod or with a pod not Ready. The lane runs no " +
			"endpoints controller, so the count does not read how long the controller takes to list a pod.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return readyRows.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.rotation.held > 0 }))
		},
		Named: readyRows.Names, Refuses: rotationRefusesOneTick,
	})
}

// TestNoReadyRowStandsOutOfRotation reads every walk of the lane on every
// tick. An Instance whose row reads Ready, with its full set of pods
// Ready, has a pod in rotation.
func TestNoReadyRowStandsOutOfRotation(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		readyRows.HoldWalk(t, tc.name, r.rotation.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	readyRows.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.Add(r.rotation.held, r.rotation.excused)
		}
	}
	t.Logf("Ready rows in rotation: %d walks read, %d with a row held and %d with none; %d Ready rows held to their pods; "+
		"%d Ready rows not read: the Instance is short of a pod or has a pod not Ready; "+
		"%d walks are listed with a Ready row out of rotation",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], len(readyRows.Names()))
	if sum.Of[0] == 0 || sum.Of[1] == 0 {
		t.Fatalf("the count held %d Ready rows and left %d unread, so it reads nothing", sum.Of[0], sum.Of[1])
	}
}
