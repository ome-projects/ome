package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The controls of the count of lost Instances read one recorded walk: 12
// prefill Instances under a budget of 3. The first batch of a push fails on
// Instances 0 and 1, and at tick 7 a drain takes the pod of Instance 11.
// The production gate refuses the prefill side there and names the three,
// which is sound. Each control hands the watch another answer at tick 7, in
// the gate's own words, or shows it other pods and rows, and says what the
// count must find.

const (
	// memberLossControlWalk is the recorded walk the controls read.
	memberLossControlWalk = "node-fault-twelve-eight-ratio-recreate-ten-percent-decode-slow-prefill-side-node-drained-under-a-serving-pod-while-the-roll-is-held"
	// memberLossControlTick is the tick the loss lands on.
	memberLossControlTick = 7
	// memberLossNoLossWalk is a recorded walk on which no loss takes an
	// Instance.
	memberLossNoLossWalk = "canary-finishes-its-cutover-with-no-run"
	// The clause the gate's rows give at the loss, and the same clause with
	// Instance 2, which serves, named beside them.
	lossCountsThree = "; counted as unavailable: Instances 0, 1 Failed, Instance 11 being rebuilt"
	lossCountsFour  = "; counted as unavailable: Instances 0 to 2 Failed, Instance 11 being rebuilt"
)

// budgetAnswer is an answer of the group's unavailability budget.
type budgetAnswer func(view replay.TickView, c v1beta1.ComponentType) (reason string, refuses bool)

// refusesAtTheLoss is a refusal at the tick of the loss, in the gate's own
// words: the budget, the count it states, the clause that names the
// Instances its rows count, and the Instances it names as not serving
// beside them. On every other tick the gate admits.
func refusesAtTheLoss(budget, current int32, rowsClause string, notServing ...string) budgetAnswer {
	return func(view replay.TickView, _ v1beta1.ComponentType) (string, bool) {
		if view.Tick != memberLossControlTick {
			return "within unavailable budget", false
		}
		return coordination.UnavailableBudgetHold(budget, current, 0, rowsClause, notServing), true
	}
}

// memberLossShown reads a recorded walk through a fresh watch. Each tick is
// shown as shown returns it, and the gate answers as gate does, the
// production gate when gate is nil.
func memberLossShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView, gate budgetAnswer) memberLossRead {
	t.Helper()
	watch := newMemberLossWatch(scenarioNamed(t, name).scenario)
	if gate != nil {
		watch.gate = gate
	}
	observeWalk(t, name, func(view replay.TickView) { watch.observe(shown(view)) })
	return watch.read
}

// lossViewAsRecorded shows a tick as the walk recorded it.
func lossViewAsRecorded(view replay.TickView) replay.TickView { return view }

// withoutPodsOfInstance is a tick's view with the pods of one Instance gone.
func withoutPodsOfInstance(c v1beta1.ComponentType, index int32) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		pods := maps.Clone(view.Pods)
		pods[c] = slices.DeleteFunc(slices.Clone(pods[c]), func(pod *corev1.Pod) bool {
			at, ok := query.InstanceIdxFromLabels(pod)
			return ok && at == index
		})
		view.Pods = pods
		return view
	}
}

// withOperationOn is a tick's view in which the row of one Instance names
// an operation.
func withOperationOn(c v1beta1.ComponentType, index int32) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Replicas[c] == nil {
			return view
		}
		ir := view.Replicas[c].DeepCopy()
		for i := range ir.Status.InstanceStatuses {
			if row := &ir.Status.InstanceStatuses[i]; row.Index == index {
				row.Operation = &v1beta1.InstanceOperation{}
			}
		}
		replicas := maps.Clone(view.Replicas)
		replicas[c] = ir
		view.Replicas = replicas
		return view
	}
}

// memberLossSays is the sentence of a finding on the control walk.
func memberLossSays(budget, charged int) string {
	return fmt.Sprintf("tick %d: the group's gate refuses engine one more Instance out of rotation on a budget of %d while engine Instance 11, "+
		"whose pod on the current version went at tick %d, is down, and the rows and pods show %d Instance(s) charged: "+
		"the budget has room, so the gate charges an Instance twice or one that serves", memberLossControlTick, budget, memberLossControlTick, charged)
}

// memberLossRule is one rule of the count as a control: what the watch is
// shown, what the gate answers, and what the watch must say, word for word.
type memberLossRule struct {
	name  string
	shown func(view replay.TickView) replay.TickView
	gate  budgetAnswer
	says  []string
}

// memberLossRules are the rules of the count, one control each.
func memberLossRules() []memberLossRule {
	const (
		prefill       = v1beta1.EngineComponent
		namedAgain    = "Instance 11 not serving (the Instance has no pod set yet)"
		insideAWindow = "Instance 2 not serving (pod restarted since Ready, Ready again for less than the 60s window (40s left))"
	)
	room := []string{memberLossSays(4, 3)}
	return []memberLossRule{
		{name: "a refusal with room for one more Instance is refused at its tick", gate: refusesAtTheLoss(4, 3, lossCountsThree), says: room},
		{name: "a refusal the charged Instances fill is sound", gate: refusesAtTheLoss(3, 3, lossCountsThree)},
		{name: "an Instance the gate names that serves is not charged", gate: refusesAtTheLoss(4, 4, lossCountsFour), says: room},
		{name: "the same answer is sound where the pods bear the gate out", gate: refusesAtTheLoss(4, 4, lossCountsFour), shown: withoutPodsOfInstance(prefill, 2)},
		{name: "an Instance the gate names twice is charged once", gate: refusesAtTheLoss(4, 4, lossCountsThree, namedAgain), says: room},
		{name: "an operation on a row is charged", gate: refusesAtTheLoss(4, 3, lossCountsThree), shown: withOperationOn(prefill, 2)},
		{name: "an Instance the gate names inside a window is charged on its word", gate: refusesAtTheLoss(4, 4, lossCountsThree, insideAWindow)},
	}
}

// memberLossRefusesAStagedWalk hands the count the first control, a refusal
// with room for one more Instance, and returns what the count finds.
func memberLossRefusesAStagedWalk(t *testing.T) []string {
	t.Helper()
	rule := memberLossRules()[0]
	return memberLossShown(t, memberLossControlWalk, lossViewAsRecorded, rule.gate).says()
}

// TestLostInstancesChargedOnceOnARecordedWalk holds the watch to its rules
// on one recorded walk. As recorded, the production gate refuses the side
// that lost the Instance and the count finds the refusal sound. A control
// that names a refusal must be refused, in those words and at that tick.
func TestLostInstancesChargedOnceOnARecordedWalk(t *testing.T) {
	recorded := memberLossShown(t, memberLossControlWalk, lossViewAsRecorded, nil)
	if says := recorded.says(); len(says) > 0 || recorded.Taken != 1 || recorded.Paced == 0 {
		t.Fatalf("as recorded the walk must lose one Instance and show the production gate refuse its side soundly; the count read %+v and says:\n%s",
			recorded.LossTally, strings.Join(says, "\n"))
	}
	for _, rule := range memberLossRules() {
		t.Run(rule.name, func(t *testing.T) {
			shown := rule.shown
			if shown == nil {
				shown = lossViewAsRecorded
			}
			if says := memberLossShown(t, memberLossControlWalk, shown, rule.gate).says(); !slices.Equal(says, rule.says) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(rule.says, "\n"), strings.Join(says, "\n"))
			}
		})
	}
}

// TestAWalkWithNoLossIsAskedNothing reads a recorded walk on which no loss
// takes an Instance, under a gate that would refuse every side with room.
// The count takes no Instance, asks the gate nothing and finds nothing.
func TestAWalkWithNoLossIsAskedNothing(t *testing.T) {
	asked := 0
	read := memberLossShown(t, memberLossNoLossWalk, lossViewAsRecorded, func(replay.TickView, v1beta1.ComponentType) (string, bool) {
		asked++
		return coordination.UnavailableBudgetHold(4, 1, 0, "", nil), true
	})
	if says := read.says(); read.Taken != 0 || asked != 0 || len(says) > 0 {
		t.Fatalf("the walk loses no Instance, and the count took %d, asked the gate %d times and says:\n%s", read.Taken, asked, strings.Join(says, "\n"))
	}
}
