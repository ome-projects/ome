package replay_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// genTightNoNode is the scheduler's reason on a pod it has no node for. A
// row names its wait by the same word, and so does the failure of a try the
// placement grace ended.
const genTightNoNode = corev1.PodReasonUnschedulable

// genTightHasNoNode reports whether the scheduler's last word on the pod is
// "no node".
func genTightHasNoNode(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled {
			return cond.Status == corev1.ConditionFalse && cond.Reason == genTightNoNode
		}
	}
	return false
}

// genTightNamesTheWait reports whether the row's operation names the wait
// for a node.
func genTightNamesTheWait(row *types.InstanceStatus) bool {
	return row != nil && row.Operation != nil && row.Operation.Waiting == genTightNoNode
}

// genTightEndedByTheGrace reports whether the row reads Failed with the
// scheduler's reason, as it does once the placement grace has ended its try.
func genTightEndedByTheGrace(row *types.InstanceStatus) bool {
	return row != nil && row.Phase == types.InstancePhaseFailed && row.LastFailure != nil && row.LastFailure.Reason == genTightNoNode
}

// genTightRowWords says what a row reads, for a finding.
func genTightRowWords(row *types.InstanceStatus) string {
	if row == nil {
		return "its Instance has no row"
	}
	if row.Operation == nil {
		return fmt.Sprintf("its row reads %s with no operation", row.Phase)
	}
	return fmt.Sprintf("its row reads %s with operation %s at step %s and waiting %q", row.Phase, row.Operation.Type, row.Operation.Step, row.Operation.Waiting)
}

// genTightWait is what one cordon walk shows of its wait for a node.
type genTightWait struct {
	// refused counts the pod-ticks on which a live pod carried "no node".
	// unnamed lists each of them whose row named no wait.
	refused int
	unnamed []string
	// heard holds each pod that has carried "no node", by name and UID.
	heard map[string]bool
	// named is the clock on the first tick a row named the wait. told is the
	// clock on the last tick a pod first carried "no node" before a try
	// ended. ended is the clock on the first tick a row read Failed with the
	// scheduler's reason, and before the clock on the tick ahead of it.
	named, told, before, ended time.Time
	err                        error
}

// readPods holds each live pod under the word "no node" to its row. It
// reports whether a pod carries the word for the first time on this tick.
func (w *genTightWait) readPods(view replay.TickView, rows map[int32]*types.InstanceStatus) bool {
	fresh := false
	for _, index := range slices.Sorted(maps.Keys(view.Pods)) {
		for _, pod := range view.Pods[index] {
			if pod.DeletionTimestamp != nil || !genTightHasNoNode(pod) {
				continue
			}
			w.refused++
			if key := pod.Name + "/" + string(pod.UID); !w.heard[key] {
				w.heard[key], fresh = true, true
			}
			if row := rows[index]; !genTightNamesTheWait(row) && !genTightEndedByTheGrace(row) {
				w.unnamed = append(w.unnamed, fmt.Sprintf("tick %d: the scheduler has no node for pod %s, and %s", view.Tick, pod.Name, genTightRowWords(row)))
			}
		}
	}
	return fresh
}

// readClock keeps the clock of the first naming and of the first ended try.
func (w *genTightWait) readClock(now time.Time, named, ended bool) {
	switch {
	case !w.ended.IsZero():
	case !w.named.IsZero() && ended:
		w.ended = now
	case !w.named.IsZero():
		w.before = now
	case named:
		w.named, w.before = now, now
	}
}

// observe reads one tick after its pass.
func (w *genTightWait) observe(view replay.TickView) {
	rows := make(map[int32]*types.InstanceStatus, len(view.Rows))
	named, ended := false, false
	for i := range view.Rows {
		row := &view.Rows[i]
		rows[row.Index] = row
		named = named || genTightNamesTheWait(row)
		ended = ended || genTightEndedByTheGrace(row)
	}
	if fresh := w.readPods(view, rows); fresh && w.ended.IsZero() {
		w.told = view.Now
	}
	w.readClock(view.Now, named, ended)
}

// readGenTightWait replays one walk and reads its wait on every tick.
func readGenTightWait(scenario *replay.Scenario) *genTightWait {
	wait := &genTightWait{heard: map[string]bool{}}
	if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: wait.observe}); err != nil {
		wait.err = fmt.Errorf("run: %w\npartial trace:\n%s", err, trace)
	}
	return wait
}

// genTightCordonScenarios are the cordon walks of the family, by name.
func genTightCordonScenarios(t *testing.T) map[string]*replay.Scenario {
	t.Helper()
	corpus := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		corpus[tc.name] = tc.scenario
	}
	out := map[string]*replay.Scenario{}
	for _, name := range cordonWalksGenTight {
		scenario, ok := corpus[name]
		if !ok {
			t.Fatalf("the cordon walk %s is not in the corpus", name)
		}
		out[name] = scenario
	}
	if len(out) == 0 {
		t.Fatalf("the family lists no cordon walk")
	}
	return out
}

// genTightPlacesAPod reports whether the walk stages a placing, as a walk
// does whose cordon is taken away.
func genTightPlacesAPod(scenario *replay.Scenario) bool {
	for _, tick := range scenario.Timeline {
		if slices.ContainsFunc(tick.Events, func(event replay.TimelineEvent) bool { return event.ID == "pod.scheduled" }) {
			return true
		}
	}
	return false
}

// TestGenTightRowsNameTheWaitOfARefusedPod reads every tick of every cordon
// walk of gen-tight after its pass. While the scheduler's last word on a
// live pod is "no node", the row of the pod's gang names the wait with that
// reason. A row that reads Failed with the reason also passes: the placement
// grace has ended its try. The reading comes off the walk's pods and rows,
// so it fails an engine that names no wait whatever the recorded results say.
func TestGenTightRowsNameTheWaitOfARefusedPod(t *testing.T) {
	scenarios := genTightCordonScenarios(t)
	for _, name := range cordonWalksGenTight {
		t.Run(name, func(t *testing.T) {
			read := readGenTightWait(scenarios[name])
			if read.err != nil {
				t.Fatal(read.err)
			}
			if read.refused == 0 {
				t.Fatalf("no live pod of the walk ever carries the word \"no node\", so the count reads nothing")
			}
			if len(read.unnamed) > 0 {
				t.Errorf("%d of %d pod-ticks under the word \"no node\" have a row that names no wait:\n%s", len(read.unnamed), read.refused, strings.Join(read.unnamed, "\n"))
			}
		})
	}
}

// genTightGraceBounds are the walk's placement grace and the requeue of an
// operation, as its config spells them.
func genTightGraceBounds(t *testing.T, scenario *replay.Scenario) (grace, requeue time.Duration) {
	t.Helper()
	config := scenario.Initial.Config
	grace, err := time.ParseDuration(config.UnschedulableGrace)
	if err != nil {
		t.Fatalf("the walk's unschedulableGrace %q is no duration: %v", config.UnschedulableGrace, err)
	}
	requeue, err = time.ParseDuration(config.RequeueOperation)
	if err != nil {
		t.Fatalf("the walk's requeueOperation %q is no duration: %v", config.RequeueOperation, err)
	}
	return grace, requeue
}

// checkGenTightGrace holds one walk whose cordon stays to its placement
// grace.
func checkGenTightGrace(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	grace, requeue := genTightGraceBounds(t, scenario)
	read := readGenTightWait(scenario)
	switch {
	case read.err != nil:
		t.Fatal(read.err)
	case read.named.IsZero():
		t.Fatalf("no row of the walk ever names the wait for a node")
	case read.ended.IsZero():
		t.Fatalf("the walk runs %s past the tick a row first named the wait, and no row reads Failed with reason %s: the placement grace of %s ended no try",
			read.before.Sub(read.named), genTightNoNode, grace)
	}
	waited, sinceTold, lead := read.ended.Sub(read.named), read.ended.Sub(read.told), read.before.Sub(read.named)
	if waited < grace {
		t.Errorf("OME ended the try %s after a row first named the wait, short of the placement grace of %s", waited, grace)
	}
	if sinceTold > grace+requeue {
		t.Errorf("OME ended the try %s after the last pod of the waiting gang heard \"no node\", more than one requeue of %s past the placement grace of %s", sinceTold, requeue, grace)
	}
	if lead < grace-requeue {
		t.Errorf("the last call ahead of the ended try came %s after the wait was named: call the engine between %s and %s after it, so that an early end shows",
			lead, grace-requeue, grace)
	}
}

// TestGenTightPlacementGraceEndsTheTry reads the cordon walks of gen-tight
// that place no pod: their cordon stays. The pods of one gang may hear "no
// node" on different ticks, and OME counts the grace from the word of the
// pod it names. So OME ends the waiting try no earlier than the walk's
// placement grace after a row first named the wait. It ends the try no later
// than one requeue past the grace after the last pod of the gang heard. The
// walk also calls the engine within one requeue ahead of the grace, so that
// an early end shows on a tick. The reading comes off the clock, the pods
// and the rows of the walk's ticks.
func TestGenTightPlacementGraceEndsTheTry(t *testing.T) {
	scenarios := genTightCordonScenarios(t)
	kept := 0
	for _, name := range cordonWalksGenTight {
		scenario := scenarios[name]
		if genTightPlacesAPod(scenario) {
			continue
		}
		kept++
		t.Run(name, func(t *testing.T) { checkGenTightGrace(t, scenario) })
	}
	if kept == 0 {
		t.Fatalf("no cordon walk of the family keeps its cordon to the end, so the count reads nothing")
	}
}
