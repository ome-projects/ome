package replay_test

import (
	"fmt"
	"sort"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// readingFinding is one disagreement with the scenario and tick it was
// made in.
type readingFinding struct {
	scenario string
	tick     int
	replay.ReadingFinding
}

// knownReadingClasses are the disagreement classes the corpus shows, each
// with one line saying what the two readers say differently. A class in
// the list is reported and counted, a class outside it fails the test. Two
// readers the comparison sets beside the reading show no class in the
// corpus: the writers' gate admission, which is the reading's RuntimeReady
// level by construction, and adoption's Ready stamp, which on every row
// the trigger asks it of finds a set that serves and has held Ready for
// the window.
var knownReadingClasses = map[string]string{
	// query.PodSetFullyServing reads the promotion bar, the reading the
	// rotation bar.
	"fullyServing/query=true/reading=false": "the set serves on its containers and the gate, but the kubelet has not folded the gate into PodReady yet; the replay folds PodReady only on a pod.ready event, so a stopped attempt's set stays in this shape for the rest of its scenario",

	// coordination.PodReadyAndServing counts PodReady alone and reads a
	// missing gate as serving; podreadiness.ReadyAndServing and the
	// reading need the gate.
	"podReadyAndServing/coordination=true/podreadiness=false": "a pod the scenario reported Ready before the engine wrote its gate; a real kubelet holds PodReady False until the declared gate is True, so the replay's pod.ready event is what makes this shape",
	"podReadyAndServing/coordination=false/podreadiness=true": "a pod being deleted, or one reported Ready while still Pending, whose conditions still read healthy: coordination excludes it on its deletion timestamp or phase, podreadiness counts its conditions; the reading excludes a deleting pod and ignores the phase",

	// status.CountServingPods counts the serving pods of an Instance with
	// a routable serving pod and none of an Instance without one; the
	// reading's Serving level counts every pod on its conditions.
	"servingCount/status<reading": "a gang whose leader is out of rotation while a worker still carries PodReady and the gate: the counter reads an Instance nobody can reach as serving nothing, the reading counts the worker's conditions; a difference of definition the publication makes on purpose, since no Service publishes a worker",

	// The persisted serving count is the publication's count of the pod
	// set the pass started from, read one pass later; the reading counts
	// the pods as they are now.
	"persistedServingCount/row<reading": "the pods entered rotation after the pass's starting pod set was counted: the gate was written or PodReady folded this pass, and the published count trails by one pass; or a gang whose leader is out of rotation while a worker keeps the gate, which the publication counts as serving nothing and the reading counts by the worker's conditions",
	"persistedServingCount/row>reading": "the pods left rotation after the pass's starting pod set was counted: a drain took the gate off, a delete or a crash took the pod; the published count trails by one pass",

	// FreshStartOnUnservingRow reads the previous serving count. The pods can enter or leave rotation in this pass.
	"recreateOfDarkRow/row=true/reading=false": "a Failed row whose pods are all being deleted, or whose pod came back into rotation after the count: the counter reads a set with nothing serving as dark; the reading needs a live member before it calls a set out of rotation, and a pod being deleted is not one",
	"recreateOfDarkRow/row=false/reading=true": "a routable pod that left rotation after the count: the persisted count trails the pods by one pass, and the reading reads this pass's routable members",

	// status.CountReadyPods reads ContainersReady on every pod listed; the
	// reading's RuntimeReady level reads it on live pods only.
	"readyCount/status>reading": "a pod being deleted or in a terminal phase whose ContainersReady still reads True: the published ready count keeps it until it leaves the apiserver, the reading drops it at once; a difference of definition in the product's counter, not a defect the replay made",

	// The persisted available count is membership in the headless
	// Service's rotation plus the availability window, read one pass
	// later; the reading's Available level is Serving plus the window.
	"persistedAvailableCount/row<reading[unrouted]":           "a pod that is Serving on its conditions while no Service publishes it: the publication counts available pods out of the headless rotation, the reading out of the Serving level; a difference of definition, made loud by every scenario that promotes a pod without staging its endpoint",
	"persistedAvailableCount/row>reading":                     "the pod was deleted or went terminal after the publication counted it in the rotation; one pass later the reading sees no live pod; the published count trails by one pass",
	"persistedAvailableCount/row>reading[routed-not-serving]": "a drain took the gate off, or PodReady dropped, while the headless rotation still publishes the pod: the publication counts the rotation, the reading counts Serving; the endpoint controller is the scenario's own hand here, so the window is as long as the scenario leaves it",

	// podreadiness.IsPodAvailable reads PodReady held for the window on a
	// pod outside a terminal phase, and nothing else; the reading's
	// Available level needs Serving on a live pod. The publication takes
	// the predicate over pods in the rotation only, so its counter is
	// guarded; the predicate alone is wider.
	"podAvailable/podreadiness=true/reading=false[not-live]":    "a pod being deleted with PodReady still True: the predicate reads no deletion timestamp; a difference of definition, harmless under the publication's rotation guard; a reader that takes the predicate alone counts the pod",
	"podAvailable/podreadiness=true/reading=false[not-serving]": "a pod whose gate was taken off, or never written, while PodReady reads True: the predicate reads no gate; the replay folds PodReady only on a pod.ready event and never back, so a drained pod keeps this shape for the rest of its scenario, where a real kubelet folds the gate within seconds; a driver artefact in the main, with the predicate's missing gate behind it",

	// The publication's pod count is every pod listed; the reading's Live
	// count leaves out a pod being deleted or in a terminal phase. The
	// readers of the count for presence see the dead pod as present.
	"podCount/status>reading[terminal]":    "a pod in a terminal phase still listed: the publication counts it, the reading does not; the published pod count is every pod by definition, and the demotion of a Ready row with no pod waits for the deletion; a difference of definition, tied to the rule for a Ready row whose only pod is gone",
	"podCount/status>reading[terminating]": "a pod being deleted still listed: the publication counts it, the reading does not; the same definition, for the length of the deletion",

	// The Instance's term in readyReplicas reads ContainersReady on every
	// pod listed against the desired count, and the top-level Ready
	// condition reads "all Instances Ready" from it; the reading rolls
	// up the Serving level.
	"readyReplicas/status=true/reading=false[dead-pod]":    "a pod being deleted or in a terminal phase whose containers still answer their probes: readyReplicas counts the Instance Ready on it while nothing serves; a product defect candidate of definition: the Component's Ready condition reads True on a pod on its way out",
	"readyReplicas/status=true/reading=false[not-serving]": "a live pod whose containers answer their probes while its gate is off (a drain, an in-place or recreate step) or not folded yet: readyReplicas counts the Instance Ready while nothing serves, so the Component's Ready condition reads True through a drain; a product defect candidate of definition, tied to what Ready means",

	// query.ExcludeTerminalPods is the presence count the restart trigger
	// and the refill read; a pod being deleted still holds its name.
	"liveCount/query>reading": "a pod being deleted still holds its name: the restart trigger and the refill count it present until it is gone, the reading's Live count does not; a difference of definition, tied to the rule for a Ready row whose only pod is being deleted",

	// query.PodSetPromotable is the bar every Ready stamp but adoption
	// waits for: PodReady held for the window, with no gate read; the
	// reading's Available level needs the gate.
	"promotable/query=true/reading=false[not-serving]": "a pod whose gate is off or absent while PodReady reads True: the bar reads no gate; the replay never folds PodReady back when a drain takes the gate off, so a drained set keeps this shape for the rest of its scenario, where a real kubelet folds the gate within seconds; a driver artefact in the main, with the bar's missing gate read behind it",

	// podreadiness.IsServing is the gate alone, which the writers read to
	// decide whether a gate write is owed; the reading's Serving level
	// needs PodReady on a live pod.
	"gateWritten/podreadiness=true/reading=false[not-folded]":           "the gate was written and the kubelet has not folded it into PodReady: the writers read nothing owed, the reading reads no serving pod yet; the replay folds PodReady only on a pod.ready event, so a stopped attempt's set keeps this shape for the rest of its scenario; a driver artefact in the main, one kubelet sync in production",
	"gateWritten/podreadiness=true/reading=false[containers-not-ready]": "a promoted pod whose containers stopped answering their probes while the gate stays True: the writers read the gate as written, which it is, and the reading reads no serving pod; a difference of what the two ask, not a defect: the gate is the controller's admission, not the pod's health",
	"gateWritten/podreadiness=true/reading=false[not-live]":             "a pod being deleted or in a terminal phase with its gate still True: the gate outlives the pod; the writers skip such a pod before they read its gate, so the difference costs them nothing",

	// The escalation's capacity exemption is the rotation bar with the
	// operation's source-unrouted report; the reading is the bar alone.
	"podSetIsCapacity/escalation=false/reading=true[source-unrouted]": "a surge over a source that left the rotation under another hand (a crash loop, a stopped repair): in the pass the replacement serves and the step moves to the drain, the pods read fully serving while the operation still carries the report the hold pass recorded at the Surge step and releases at the next pass, so the escalation withholds the capacity exemption for that one pass; a one-pass lag of the report, not a defect",

	// ops.RolledInstanceDark is the roll's unserving-Instance rule, which frees
	// a budget slot; the reading composes the same rule from its levels.
	"rolledInstanceUnserving/ops=false/reading=true[crashed]":      "a set unready past the grace whose row remembers a container failure or whose runner restarted since Ready: the roll reads a crash the repair or the retry schedule owns and keeps the Instance's slot, the composition reads unserving pods; a difference of design: a stopped crash loop holds its slot",
	"rolledInstanceUnserving/ops=false/reading=true[continuation]": "a source member unready past the grace while the row keeps its update claim: beside a serving leader under a live surge, or on a failed gang surge while the pair waits to be retired; the roll reads a continuation the surge or the retirement owns and keeps the Instance's slot, the composition reads a set short of serving; a difference of design, as for a crash loop the retry schedule holds",

	// ops.RunnerRestartedSinceReady is the restart detector's memory of a
	// runner restart dated after the row entered Ready; the reading has no
	// memory and reads the pod as it is now.
	"runnerRestarted/ops=false/reading=out-of-service[no-restart]": "a Ready row's pod held in a waiting reason, or unready past the grace, whose runner never restarted since Ready: the detector reads no restart; the stuck-pod grace and the unserving readers own such a pod; a difference of what the two ask",
	"runnerRestarted/ops=true/reading=coming-up":                   "a runner restarted since Ready that is up again and not serving yet, inside the grace or waiting for the fold: the detector remembers the restart until the row enters Ready again, the reading reads a pod coming up; the retry schedule decides whether it is a loop",
	"runnerRestarted/ops=true/reading=serving":                     "a runner restarted since Ready that serves again: the detector remembers the restart, the reading has no memory; one restart a set serves through is not a crash to the detector either, the retry schedule decides",
}

// TestReadingBesideThePassReadersOverTheCorpus replays every scenario with
// the reading comparison on. Two things are proven: the trace is
// byte-identical to the golden, so the observer changes nothing the engine
// writes; and every disagreement between a reader the passes use and the
// one reading falls in a known class.
func TestReadingBesideThePassReadersOverTheCorpus(t *testing.T) {
	var findings []readingFinding
	ticks := 0
	eachObservedReplay(t, func(_ *testing.T, _ loaded, r *observedReplay) {
		ticks += r.ticks
		findings = append(findings, r.readings...)
	})
	byClass := map[string][]readingFinding{}
	for _, finding := range findings {
		byClass[finding.Class] = append(byClass[finding.Class], finding)
	}
	t.Logf("the reading beside the pass readers over the replay corpus: %d ticks compared, %d disagreements in %d classes",
		ticks, len(findings), len(byClass))
	classes := make([]string, 0, len(byClass))
	for class := range byClass {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	unknown := 0
	for _, class := range classes {
		list := byClass[class]
		ticksSeen := map[string]struct{}{}
		scenarios := map[string]struct{}{}
		for _, finding := range list {
			ticksSeen[fmt.Sprintf("%s@%d", finding.scenario, finding.tick)] = struct{}{}
			scenarios[finding.scenario] = struct{}{}
		}
		note, known := knownReadingClasses[class]
		if !known {
			note = "UNKNOWN"
			unknown++
		}
		example := list[0]
		t.Logf("class %s (%d findings, %d ticks, %d scenarios): %s\n  reader: %s\n  e.g. %s@%d %s",
			class, len(list), len(ticksSeen), len(scenarios), note, example.Reader, example.scenario, example.tick, example.Detail)
	}
	if unknown > 0 {
		t.Fatalf("%d disagreement class(es) are not accounted for; see the log", unknown)
	}
}
