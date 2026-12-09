package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The controls change one start or hold at a time and check which members must wait.
func TestBatchOrderControls(t *testing.T) {
	loadScenarios(t)
	t.Run("the plan gives the expected batches for 12 prefill beside 8 decode", batchOrderPlanControl)
	t.Run("a counted picture with an early batch is found", batchOrderPictureControl)
	t.Run("one tick broken in the middle of a roll is found on that tick", batchOrderMidRollControl)
	t.Run("a start on the tick a target moves is numbered unless it was in flight", batchOrderRetargetControl)
	t.Run("the later of two starts is set aside only while the gate holds it", batchOrderTwoStartsControl)
	t.Run("a side that starts everything at once is found with its rows written", batchOrderEverythingControl)
	t.Run("a gate that admits every start is found", batchOrderGateControl)
	t.Run("a router that opens its next batch early is found", batchOrderRouterEarlyControl)
	t.Run("three members that step together hold the reading", batchOrderRouterTogetherControl)
	t.Run("a router that steps alone is excused", batchOrderRouterAloneControl)
	t.Run("a batch hold on a left-out router is found", batchOrderOutsideHeldControl)
}

// batchOrderPlanControl holds the planned batches to a worked example: 12
// prefill beside 8 decode at steps of 2 and 1 and a tolerance of 10. It
// holds the own-step batches to a count the step cuts short.
func batchOrderPlanControl(t *testing.T) {
	prefill, decode := batchOrderPairedPlan(12, 8, 2, 1, 10)
	if want := []int32{2, 4, 5, 7, 8, 10, 11, 12}; !slices.Equal(prefill, want) {
		t.Errorf("the planned prefill marks are %v, want %v", prefill, want)
	}
	if want := []int32{1, 2, 3, 4, 5, 6, 7, 8}; !slices.Equal(decode, want) {
		t.Errorf("the planned decode marks are %v, want %v", decode, want)
	}
	own := batchOrderOwnMarks(7, 3)
	if want := []int32{3, 6, 7}; !slices.Equal(own, want) {
		t.Errorf("7 Instances at a step of 3 end their batches at %v, want %v", own, want)
	}
	if got := batchOrderBatchOfStart(own, 4); got != 2 {
		t.Errorf("the fourth start lies in batch %d, want 2", got)
	}
	if got := batchOrderNeed(own, 5); got != 7 {
		t.Errorf("a batch past the last asks for %d Instances, want all 7", got)
	}
	if got := batchOrderSizes(own); got != "batches of 3, 3, 1" {
		t.Errorf("the batches read %q", got)
	}
}

// batchOrderPictureControl hands the check 12 prefill and 8 decode Instances
// at steps of 3 and 2. The prefill side has started 4, so its newest start
// lies in batch 2, and 3 of them serve. With no decode Instance on the new
// version the picture is the one the reading forbids. With batch 1 served on
// the decode side it is not. A decode step that grows afterwards changes
// nothing of what the placed start asked, and a decode side cut to nothing
// is asked for nothing.
func batchOrderPictureControl(t *testing.T) {
	picture := func(decodeServing int32) []*batchOrderSide {
		sides := []*batchOrderSide{
			{component: v1beta1.EngineComponent, desired: 12, marks: batchOrderOwnMarks(12, 3), started: []int32{0, 1, 2, 3}, serving: 3, batch: 1},
			{component: v1beta1.DecoderComponent, desired: 8, marks: batchOrderOwnMarks(8, 2), started: []int32{0, 1}, serving: decodeServing, batch: 0},
		}
		for _, side := range sides {
			side.asks = batchOrderAsks(sides, side.batch)
		}
		return sides
	}
	early := batchOrderShortfalls(picture(0))
	if len(early) != 1 || early[0].opener.component != v1beta1.EngineComponent || early[0].peer.component != v1beta1.DecoderComponent || early[0].need != 2 {
		t.Fatalf("12:8 at 3 and 2 with 4 prefill started and no decode serving gives %d finding(s), want one that asks the decode side for 2", len(early))
	}
	finding := early[0].early(picture(0))
	if !strings.Contains(finding.detail, "the prefill side opened batch 2") || !strings.Contains(finding.detail, "0 of the 2") {
		t.Errorf("the finding does not say which batch opened and what the other side serves: %s", finding.detail)
	}
	if served := batchOrderShortfalls(picture(2)); len(served) != 0 {
		t.Errorf("with the decode side's first batch served the check still finds %d wait(s) broken", len(served))
	}
	resized := picture(2)
	resized[1].marks = batchOrderOwnMarks(8, 4)
	if grown := batchOrderShortfalls(resized); len(grown) != 0 {
		t.Errorf("a decode step that grows to 4 after the prefill start was placed makes the check find %d wait(s) broken", len(grown))
	}
	cut := picture(0)
	cut[1].desired = 0
	if gone := batchOrderShortfalls(cut); len(gone) != 0 {
		t.Errorf("a decode side cut to no Instance is still asked for some: %d wait(s) broken", len(gone))
	}
}

// batchOrderReplay replays one walk with the batch-order reading alone and
// returns its watch. prepare may change the watch before the first tick,
// and change may hand the reading another picture of a tick than the
// walk's own.
func batchOrderReplay(t *testing.T, walk string, prepare func(*batchOrderWatch), change func(replay.TickView) replay.TickView) *batchOrderWatch {
	t.Helper()
	watch := newBatchOrderWatch(scenarioNamed(t, walk).scenario)
	if prepare != nil {
		prepare(watch)
	}
	observeWalk(t, walk, func(view replay.TickView) {
		if change != nil {
			view = change(view)
		}
		watch.observe(view)
	})
	return watch
}

// batchOrderStarted is a tick's view on which one side has started the
// Instances chosen. Each of their pods that does not run the revision the
// side rolls to becomes a pod of that revision that does not serve yet.
func batchOrderStarted(view replay.TickView, c v1beta1.ComponentType, chosen func(index int32) bool) replay.TickView {
	ir := view.Replicas[c]
	if ir == nil {
		return view
	}
	target := batchOrderHash(ir.Status.UpdateRevision)
	started := make([]*corev1.Pod, 0, len(view.Pods[c]))
	for _, pod := range view.Pods[c] {
		if index, ok := query.InstanceIdxFromLabels(pod); ok && chosen(index) && pod.Labels[query.LabelRevisionHash] != target {
			pod = pod.DeepCopy()
			pod.Labels[query.LabelRevisionHash] = target
			pod.Status.Conditions = nil
		}
		started = append(started, pod)
	}
	pods := maps.Clone(view.Pods)
	pods[c] = started
	view.Pods = pods
	return view
}

// batchOrderEveryInstance chooses every Instance of a side.
func batchOrderEveryInstance(int32) bool { return true }

// batchOrderRowsStarted is a tick's view on which the status rows of one
// side show a start toward its update revision on every Instance that does
// not run it. That is the picture after the engine has written those
// starts. The rows are changed on a copy of the replica.
func batchOrderRowsStarted(view replay.TickView, c v1beta1.ComponentType) replay.TickView {
	ir := view.Replicas[c]
	if ir == nil {
		return view
	}
	written := ir.DeepCopy()
	for i := range written.Status.InstanceStatuses {
		row := &written.Status.InstanceStatuses[i]
		if row.RunningRevision != written.Status.UpdateRevision {
			row.TargetRevision = written.Status.UpdateRevision
		}
	}
	replicas := maps.Clone(view.Replicas)
	replicas[c] = written
	view.Replicas = replicas
	return view
}

// batchOrderWithoutTheGate leaves the production update gate out, so a
// control that hands the reading a changed picture is read on the count
// alone.
func batchOrderWithoutTheGate(w *batchOrderWatch) { w.gate = nil }

// batchOrderAdmitsEverything puts a gate that admits every start in place
// of the production gate.
func batchOrderAdmitsEverything(w *batchOrderWatch) {
	w.gate = func(replay.TickView, batchOrderCase, v1beta1.ComponentType, int32) (bool, v1beta1.RolloutHoldGate, string, bool) {
		return true, "", "a gate that admits every start", true
	}
}

// batchOrderMiddleTicks lists the ticks a reading read from the middle
// outward, never the first or the last of them.
func batchOrderMiddleTicks(read []int) []int {
	var out []int
	middle := len(read) / 2
	for offset := 0; offset < len(read); offset++ {
		for _, at := range []int{middle - offset, middle + offset} {
			if at > 0 && at < len(read)-1 && !slices.Contains(out, read[at]) {
				out = append(out, read[at])
			}
		}
	}
	return out
}

// batchOrderTicksTried is how many ticks a control breaks, one per replay,
// before it gives up.
const batchOrderTicksTried = 6

// batchOrderBrokenInTheMiddle replays a walk as it is, then replays it with
// one tick from the middle of the roll broken. On that tick alone the
// prefill side has started every Instance it had left. It returns the tick
// it broke and what the reading found, and zero when the walk has no tick
// to break. A reading that looks at a walk's last tick finds nothing here.
func batchOrderBrokenInTheMiddle(t *testing.T, walk string) (int, []batchOrderFinding) {
	t.Helper()
	whole := batchOrderReplay(t, walk, batchOrderWithoutTheGate, nil)
	if len(whole.findings) > 0 {
		return 0, nil
	}
	for i, tick := range batchOrderMiddleTicks(whole.read) {
		if i == batchOrderTicksTried {
			break
		}
		broken := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(view replay.TickView) replay.TickView {
			if view.Tick != tick {
				return view
			}
			return batchOrderStarted(view, v1beta1.EngineComponent, batchOrderEveryInstance)
		})
		if len(broken.findings) > 0 {
			return tick, broken.findings
		}
	}
	return 0, nil
}

// batchOrderFindingWords renders findings one sentence each.
func batchOrderFindingWords(findings []batchOrderFinding) []string {
	out := make([]string, 0, len(findings))
	for _, f := range findings {
		out = append(out, fmt.Sprintf("tick %d: %s: %s", f.tick, f.class, f.detail))
	}
	return out
}

// batchOrderOn keeps the findings of one class on one tick.
func batchOrderOn(findings []batchOrderFinding, tick int, class string) []batchOrderFinding {
	var out []batchOrderFinding
	for _, f := range findings {
		if f.tick == tick && strings.HasPrefix(f.class, class) {
			out = append(out, f)
		}
	}
	return out
}

// batchOrderRefusesAnEarlyBatch is the control of the declarations. It
// breaks one tick in the middle of a walk the record counts every tick and
// returns what batchOrderWatch.observe found on that tick.
func batchOrderRefusesAnEarlyBatch(t *testing.T) []string {
	return refusedOnAWalk(batchOrderHeldWalks(), func(walk string) []string {
		tick, findings := batchOrderBrokenInTheMiddle(t, walk)
		return batchOrderFindingWords(slices.DeleteFunc(findings, func(f batchOrderFinding) bool { return f.tick != tick }))
	})
}

// batchOrderMidRollControl breaks one tick in the middle of a held walk and
// asks for a finding that names that tick, and for no finding on any other.
func batchOrderMidRollControl(t *testing.T) {
	for i, walk := range batchOrderHeldWalks() {
		if i == controlWalks {
			break
		}
		tick, findings := batchOrderBrokenInTheMiddle(t, walk)
		if tick == 0 {
			continue
		}
		for _, f := range findings {
			if f.tick != tick || !strings.HasPrefix(f.class, batchOrderEarlyBatch) {
				t.Errorf("%s: tick %d alone was broken, and the reading reports %s on tick %d", walk, tick, f.class, f.tick)
			}
		}
		t.Logf("%s with tick %d broken:\n  %s", walk, tick, strings.Join(batchOrderFindingWords(findings), "\n  "))
		return
	}
	t.Fatalf("no walk the record counts every tick has a tick in the middle of its roll on which a side that starts everything at once is found")
}

// batchOrderAsk is one question the reading puts to the gate: the tick and
// the side whose next start would come too early. moved counts the side's
// Instances that the tick does not show whole on an old version.
type batchOrderAsk struct {
	tick  int
	side  v1beta1.ComponentType
	moved int
}

// batchOrderMoved counts the Instances of a side that a tick does not show
// whole on an old version.
func batchOrderMoved(view replay.TickView, c v1beta1.ComponentType) int {
	ir := view.Replicas[c]
	if ir == nil || ir.Spec.Replicas == nil {
		return 0
	}
	instances := batchOrderPods(view.Pods[c], batchOrderHash(ir.Status.UpdateRevision))
	moved := 0
	for index := int32(0); index < *ir.Spec.Replicas; index++ {
		if !instances[index].servesOld() {
			moved++
		}
	}
	return moved
}

// batchOrderEarlyStarts replays a walk under a gate that holds every start.
// It lists the questions the reading put to that gate, and returns the
// watch. Each question names a tick on which one more start of a side would
// come too early.
func batchOrderEarlyStarts(t *testing.T, walk string) ([]batchOrderAsk, *batchOrderWatch) {
	t.Helper()
	var asks []batchOrderAsk
	watch := batchOrderReplay(t, walk, func(w *batchOrderWatch) {
		w.gate = func(view replay.TickView, _ batchOrderCase, c v1beta1.ComponentType, taken int32) (bool, v1beta1.RolloutHoldGate, string, bool) {
			if taken == 0 {
				asks = append(asks, batchOrderAsk{tick: view.Tick, side: c, moved: batchOrderMoved(view, c)})
			}
			return false, "", "a gate that holds every start", true
		}
	}, nil)
	return asks, watch
}

// batchOrderRetargetControl hands the reading the tick on which a side's
// count begins anew, as it does when the side's target moves. 12 prefill
// Instances roll 3 at a time beside 8 decode Instances that roll 2 at a
// time. The tick shows 4 prefill Instances without a pod. The tick before
// showed 3 of them in flight and the fourth whole on the version the side
// leaves. The reading takes the 3 as made before and numbers the fourth. It
// lies in batch 2 while no prefill Instance serves, so the tick is a
// finding. With all 4 in flight on the tick before, the tick shows no new
// start, and the reading finds nothing. The watch is a fresh one over a
// held walk, and the sides are the control's own.
func batchOrderRetargetControl(t *testing.T) {
	const left, target, started = "the version the side leaves", "the version the side rolls to", int32(4)
	walks := batchOrderHeldWalks()
	if len(walks) == 0 {
		t.Fatal("the record counts no walk on every tick, so the control has no watch to borrow")
	}
	scenario := scenarioNamed(t, walks[0]).scenario
	read := func(inFlightBefore int32) (int32, []batchOrderFinding) {
		watch := newBatchOrderWatch(scenario)
		watch.gate, watch.protocol = nil, false
		sides := []*batchOrderSide{
			{component: v1beta1.EngineComponent, desired: 12, marks: batchOrderOwnMarks(12, 3), counts: true},
			{component: v1beta1.DecoderComponent, desired: 8, marks: batchOrderOwnMarks(8, 2), counts: true},
		}
		watch.stood = map[v1beta1.ComponentType]map[int32]string{}
		for _, side := range sides {
			side.target, side.kind, side.batch, side.laterBatch = target, batchOrderRebuilds, -1, -1
			side.instances, watch.stood[side.component] = map[int32]batchOrderInstance{}, map[int32]string{}
			down, flying := int32(0), int32(0)
			if side.component == v1beta1.EngineComponent {
				down, flying = started, inFlightBefore
			}
			for index := int32(0); index < side.desired; index++ {
				if index >= down {
					side.instances[index] = batchOrderInstance{oldPods: 1, oldServing: 1}
				}
				if index >= flying {
					watch.stood[side.component][index] = left
				}
			}
			watch.beginAfresh(side)
		}
		found := watch.readTheTick(replay.TickView{Tick: 1}, sides)
		return watch.placed[v1beta1.EngineComponent][started-1].batch + 1, found
	}
	batch, found := read(started - 1)
	if batch != 2 || len(found) == 0 {
		t.Fatalf("the fourth prefill Instance stood whole on the version its side leaves, and the reading places its start in batch %d and finds %d wait(s) broken, want batch 2 and a finding", batch, len(found))
	}
	for _, f := range found {
		if !strings.HasPrefix(f.class, batchOrderEarlyBatch) {
			t.Errorf("the reading reports %s, want %s", f.class, batchOrderEarlyBatch)
		}
	}
	t.Logf("a start on the tick a count begins anew, numbered:\n  %s", strings.Join(batchOrderFindingWords(found), "\n  "))
	if batch, found = read(started); batch != 1 || len(found) != 0 {
		t.Errorf("all 4 prefill Instances were in flight on the tick before, and the reading places the fourth in batch %d and finds %d wait(s) broken, want batch 1 and none", batch, len(found))
	}
}

// batchOrderTwoStartsControl replays a walk that shows two starts of one
// side on one picture. Under the production gate the reading sets the later
// start aside and finds nothing. Under a gate that admits every start
// nothing holds the later start, and the same picture is a finding.
func batchOrderTwoStartsControl(t *testing.T) {
	record := batchOrderWalksFile()
	for _, walk := range batchOrderWalksWhere(func(l batchOrderLine) bool { return l.counted == batchOrderTwoStarts }) {
		if slices.ContainsFunc(record.byWalk[walk], func(l batchOrderLine) bool { return l.counted != batchOrderTwoStarts }) {
			continue
		}
		held := batchOrderReplay(t, walk, nil, nil)
		if len(held.findings) > 0 || len(held.setAside) == 0 {
			t.Fatalf("%s under the production gate: %d finding(s) and %d picture(s) set aside, want none and some", walk, len(held.findings), len(held.setAside))
		}
		admitted := batchOrderReplay(t, walk, batchOrderAdmitsEverything, nil)
		early := slices.DeleteFunc(slices.Clone(admitted.findings), func(f batchOrderFinding) bool { return !strings.HasPrefix(f.class, batchOrderEarlyBatch) })
		if len(early) == 0 || len(admitted.setAside) > 0 {
			t.Fatalf("%s under a gate that admits every start: %d early batch(es) found and %d picture(s) set aside, want some and none", walk, len(early), len(admitted.setAside))
		}
		t.Logf("%s: %d picture(s) set aside under the production gate; under a gate that admits every start: %s", walk, len(held.setAside), batchOrderFindingWords(early[:1])[0])
		return
	}
	t.Skip("the record names no walk that only shows two starts on one picture")
}

// batchOrderEverythingAtOnce replays a walk with one tick changed. On that
// tick one side has started every Instance it had left, in its pods and on
// its rows. It returns the watch, and how many of those starts the reading
// set aside as later ones.
func batchOrderEverythingAtOnce(t *testing.T, walk string, ask batchOrderAsk) (*batchOrderWatch, int) {
	t.Helper()
	var watch *batchOrderWatch
	later, counted := 0, false
	batchOrderReplay(t, walk, func(w *batchOrderWatch) { watch = w }, func(view replay.TickView) replay.TickView {
		switch {
		case view.Tick == ask.tick:
			return batchOrderRowsStarted(batchOrderStarted(view, ask.side, batchOrderEveryInstance), ask.side)
		case view.Tick > ask.tick && !counted:
			counted = true
			for _, start := range watch.placed[ask.side] {
				if start.later {
					later++
				}
			}
		}
		return view
	})
	return watch, later
}

// batchOrderEverythingControl shows every remaining start of a side on one
// tick on which even one more start comes too early, pods and rows. The
// later starts lie in later batches. The production gate holds them once
// the earlier ones stand on their rows, so the reading sets them aside. Two
// things must hold. The changed walk does not show what the walks file says
// of it, so no held walk hides such a tick. And on a quiet tick, one on which
// the walk itself shows no new start of that side, the earliest start is
// found.
func batchOrderEverythingControl(t *testing.T) {
	record := batchOrderWalksFile()
	hidden, tried := false, 0
	for _, walk := range batchOrderWalksAsked(batchOrderGateOwn, batchOrderGateOther) {
		if tried == batchOrderTicksTried {
			break
		}
		asks, _ := batchOrderEarlyStarts(t, walk)
		before := map[v1beta1.ComponentType]batchOrderAsk{}
		for _, ask := range asks {
			last, asked := before[ask.side]
			before[ask.side] = ask
			quiet := asked && last.tick == ask.tick-1 && last.moved == ask.moved
			if (!quiet && hidden) || tried == batchOrderTicksTried {
				continue
			}
			if quiet {
				tried++
			}
			watch, later := batchOrderEverythingAtOnce(t, walk, ask)
			if later == 0 {
				continue
			}
			if slices.Equal(batchOrderLineWords(record.byWalk[walk]), batchOrderLineWords(watch.lines(walk))) {
				t.Fatalf("%s: on tick %d the %s side starts every Instance it has left, the reading sets %d later start(s) aside, and the walk still shows what %s says of it",
					walk, ask.tick, batchOrderWord(ask.side), later, batchOrderWalksFileName)
			}
			hidden = true
			found := batchOrderOn(watch.findings, ask.tick, batchOrderEarlyBatch)
			switch {
			case !quiet:
			case len(found) == 0:
				t.Fatalf("%s: on tick %d the %s side starts every Instance it has left, the reading sets %d later start(s) aside, and the earliest goes unseen", walk, ask.tick, batchOrderWord(ask.side), later)
			default:
				t.Logf("%s with every %s start shown on tick %d: %d later start(s) set aside, and still:\n  %s", walk, batchOrderWord(ask.side), ask.tick, later, strings.Join(batchOrderFindingWords(found), "\n  "))
				return
			}
		}
	}
	t.Fatalf("on %d quiet tick(s) a side that starts everything at once left no later start to set aside", tried)
}

// batchOrderWalksAsked lists the held walks whose gate column reads one of
// the words given, in the order of the words.
func batchOrderWalksAsked(words ...string) []string {
	var out []string
	for _, word := range words {
		out = append(out, batchOrderWalksWhere(func(l batchOrderLine) bool {
			return l.counted == rolloutspec.CountedEveryTick && l.gate == word
		})...)
	}
	return out
}

// batchOrderGateControl replays held walks with a gate that admits every
// start in place of the production gate. It asks for a finding of the gate
// about a start that waits on the other side's previous batch. It asks for
// another about a start that waits on its own side's previous batch.
func batchOrderGateControl(t *testing.T) {
	if walks := batchOrderWalksAsked(batchOrderGateOther, batchOrderGateOwn); !batchOrderGateFinds(t, walks, false) {
		t.Errorf("under a gate that admits every start the reading finds no start that waits on the other side's previous batch, on the first of %d walk(s)", len(walks))
	}
	if walks := batchOrderWalksAsked(batchOrderGateOwn); !batchOrderGateFinds(t, walks, true) {
		t.Errorf("under a gate that admits every start the reading finds no start that waits on its own side's previous batch, on the first of %d walk(s)", len(walks))
	}
}

// The second router must wait for the first decoder to serve. Each pass stages that router's start on its own.
func batchOrderRouterEarlyControl(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	whole := batchOrderReplay(t, walk, batchOrderWithoutTheGate, nil)
	if len(whole.findings) > 0 {
		t.Fatalf("%s as staged: %d finding(s), want none:\n  %s", walk, len(whole.findings), strings.Join(batchOrderFindingWords(whole.findings), "\n  "))
	}
	if len(whole.read) == 0 {
		t.Fatalf("%s: the reading read no tick, so the control proves nothing", walk)
	}
	for _, tick := range whole.read {
		broken := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(view replay.TickView) replay.TickView {
			if view.Tick != tick {
				return view
			}
			return batchOrderStarted(view, v1beta1.RouterComponent, batchOrderNextStart(view, v1beta1.RouterComponent))
		})
		for _, f := range broken.findings {
			if f.tick == tick && f.class == batchOrderEarlyBatch+"[router,decoder]" {
				t.Logf("%s with the router's next Instance started on tick %d:\n  tick %d: %s: %s", walk, tick, f.tick, f.class, f.detail)
				return
			}
		}
	}
	t.Fatalf("%s: starting the router's next Instance early on each of %d read tick(s) found no early batch", walk, len(whole.read))
}

// batchOrderNextStart chooses the smallest index of the side with no pod on
// the revision the side rolls to: the Instance its next start would take.
// It chooses nothing once every Instance has such a pod.
func batchOrderNextStart(view replay.TickView, c v1beta1.ComponentType) func(int32) bool {
	ir := view.Replicas[c]
	if ir == nil || ir.Spec.Replicas == nil {
		return func(int32) bool { return false }
	}
	target := batchOrderHash(ir.Status.UpdateRevision)
	onTarget := map[int32]bool{}
	for _, pod := range view.Pods[c] {
		if index, ok := query.InstanceIdxFromLabels(pod); ok && pod.Labels[query.LabelRevisionHash] == target {
			onTarget[index] = true
		}
	}
	next, found := int32(0), false
	for index := int32(0); index < *ir.Spec.Replicas; index++ {
		if !onTarget[index] {
			next, found = index, true
			break
		}
	}
	return func(index int32) bool { return found && index == next }
}

// batchOrderRouterTogetherControl replays the two walks that roll 6 prefill
// beside 2 decode with 2 routers in one group under the production gate.
// All three members step together, so the reading holds on every tick.
func batchOrderRouterTogetherControl(t *testing.T) {
	for _, walk := range []string{
		"six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode",
		"six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-prefill",
	} {
		watch := batchOrderReplay(t, walk, nil, nil)
		if len(watch.findings) > 0 {
			t.Errorf("%s: %d finding(s), want none:\n  %s", walk, len(watch.findings), strings.Join(batchOrderFindingWords(watch.findings), "\n  "))
		}
		want := []int{2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
		if !slices.Equal(watch.read, want) {
			t.Errorf("%s checked passes %v, want %v from the push through the last batch", walk, watch.read, want)
		}
		lines := watch.lines(walk)
		if len(lines) != 1 || lines[0].counted != rolloutspec.CountedEveryTick {
			t.Errorf("%s: the reading counts %v, want one line of %s", walk, batchOrderLineWords(lines), rolloutspec.CountedEveryTick)
		}
		t.Logf("%s: %d tick(s) read with all three members counted, nothing found", walk, len(watch.read))
	}
}

// A surging router can start both replacements while the prefill and decode sides rebuild in batches.
func batchOrderRouterAloneControl(t *testing.T) {
	walks := []string{
		"six-two-recreate-three-and-one-two-surging-routers-slow-decode",
		"six-two-recreate-three-and-one-two-surging-routers-slow-prefill",
		"six-two-recreate-three-and-one-two-surging-routers-ratio-twenty-slow-decode",
		"six-two-recreate-three-and-one-two-surging-routers-ratio-twenty-slow-prefill",
	}
	for _, walk := range walks {
		whole := batchOrderReplay(t, walk, nil, nil)
		if len(whole.findings) > 0 {
			t.Errorf("%s as staged: %d finding(s), want none:\n  %s", walk, len(whole.findings), strings.Join(batchOrderFindingWords(whole.findings), "\n  "))
		}
		if len(whole.read) == 0 {
			t.Errorf("%s: the reading read no tick, so the control proves nothing", walk)
			continue
		}
		for _, tick := range whole.read {
			broken := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(view replay.TickView) replay.TickView {
				if view.Tick != tick {
					return view
				}
				return batchOrderStarted(view, v1beta1.RouterComponent, batchOrderEveryInstance)
			})
			for _, f := range broken.findings {
				if strings.Contains(f.class, string(v1beta1.RouterComponent)) {
					t.Errorf("%s with every router Instance started on tick %d: tick %d: %s: %s", walk, tick, f.tick, f.class, f.detail)
				}
			}
		}
		t.Logf("%s: the routers stand outside the batches on %d read tick(s)", walk, len(whole.read))
	}
}

// A router outside the batches can wait for its own budget. A batch hold on any pass breaks that rule.
func batchOrderOutsideHeldControl(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-two-surging-routers-slow-decode"
	held := func(gate v1beta1.RolloutHoldGate, reason string) func(*batchOrderWatch) {
		return func(w *batchOrderWatch) {
			w.gate = func(_ replay.TickView, _ batchOrderCase, c v1beta1.ComponentType, _ int32) (bool, v1beta1.RolloutHoldGate, string, bool) {
				if c == v1beta1.RouterComponent {
					return false, gate, reason, true
				}
				return false, v1beta1.RolloutHoldGateBudget, "surge budget 1 exhausted", true
			}
		}
	}
	batchHeld := batchOrderReplay(t, walk, held(v1beta1.RolloutHoldGateRatio, "router batch 2 waits for engine batch 1 to serve (0 of 3 serving)"), nil)
	if len(batchHeld.read) == 0 {
		t.Fatalf("%s: the reading read no tick, so the control proves nothing", walk)
	}
	var ticks []int
	for _, f := range batchHeld.findings {
		if f.class != batchOrderOutsideHeld {
			t.Errorf("%s: tick %d: %s, want only %s", walk, f.tick, f.class, batchOrderOutsideHeld)
		}
		ticks = append(ticks, f.tick)
	}
	if !slices.Equal(ticks, batchHeld.read) {
		t.Errorf("%s reports the router's batch hold on ticks %v, want %v", walk, ticks, batchHeld.read)
	}
	t.Logf("%s under a gate that batch-holds the left-out router: %s on %d tick(s)", walk, batchOrderOutsideHeld, len(batchHeld.findings))
	budgetHeld := batchOrderReplay(t, walk, held(v1beta1.RolloutHoldGateBudget, "surge budget 1 exhausted"), nil)
	if len(budgetHeld.findings) > 0 {
		t.Errorf("%s under a gate that budget-holds the left-out router: %d finding(s), want none:\n  %s", walk, len(budgetHeld.findings), strings.Join(batchOrderFindingWords(budgetHeld.findings), "\n  "))
	}
	admitted := batchOrderReplay(t, walk, func(w *batchOrderWatch) {
		w.gate = func(_ replay.TickView, _ batchOrderCase, c v1beta1.ComponentType, _ int32) (bool, v1beta1.RolloutHoldGate, string, bool) {
			if c == v1beta1.RouterComponent {
				return true, "", "admitted", true
			}
			return false, v1beta1.RolloutHoldGateBudget, "surge budget 1 exhausted", true
		}
	}, nil)
	if len(admitted.findings) > 0 {
		t.Errorf("%s under a gate that admits the left-out router: %d finding(s), want none:\n  %s", walk, len(admitted.findings), strings.Join(batchOrderFindingWords(admitted.findings), "\n  "))
	}
}

// Each case names the ticks on which both readers must count a fault.
type orderedDepartureCase struct {
	name     string
	timeline string
	want     map[int]bool
}

var orderedDepartureCases = []orderedDepartureCase{
	{name: "ordered-departure-replacement-a-tick-later", want: map[int]bool{}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "order-before-the-loss", want: map[int]bool{}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "same-tick-pair-with-no-order", want: map[int]bool{}, timeline: `
  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "loss-with-no-order", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "ordered-loss-with-no-replacement", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
`},
	{name: "loss-after-the-order-landed", want: map[int]bool{3: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost[newRevision]: {component: engine, index: 0, image: runner:v2, gone: true}
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "replacement-on-the-other-side", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: decoder, index: 0}
`},
	{name: "replacement-on-another-index", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 1}
`},
	{name: "new-pod-lost-on-its-create-tick", want: map[int]bool{2: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
      - member.capacityLost[newRevision]: {component: engine, index: 0, image: runner:v2, gone: true}
`},
	{name: "order-after-loss-before-create-on-one-tick", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.recreateStarted: {component: engine, index: 0}
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "order-after-the-fault", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "readiness-loss-before-the-old-pod-leaves", want: map[int]bool{2: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "rebuild-on-another-target", want: map[int]bool{2: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 3
    events:
      - spec.revision[new]: {component: engine, image: runner:v3}
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "another-order-before-the-create", want: map[int]bool{2: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 3
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "unnamed-new-version-loss", want: map[int]bool{1: true}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[newRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "explicit-image-of-departing-pod", want: map[int]bool{}, timeline: `
  - tick: 1
    events:
      - member.recreateStarted: {component: engine, index: 0}
      - member.capacityLost[newRevision]: {component: engine, index: 0, image: runner:v1, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
}

// orderedDepartureWalk parses a walk of one side over the given timeline.
func orderedDepartureWalk(t *testing.T, name, timeline string) *replay.Scenario {
	t.Helper()
	walk := "scenario: " + name + "\ncells: [\"run/example-cell\"]\ninitial:\n  service: {containerName: ome-container, components: {engine: {replicas: 1, image: runner:v1}}}\ntimeline:\n" + timeline
	s, err := replay.Parse([]byte(walk), replay.Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Both readers keep checking the roll while its own rebuild removes a pod.
func TestOrderedDepartureIsTheRollsOwnMove(t *testing.T) {
	for _, kase := range orderedDepartureCases {
		s := orderedDepartureWalk(t, kase.name, kase.timeline)
		if got := batchOrderFaultTicks(s); !maps.Equal(got, kase.want) {
			t.Errorf("%s: the batch-order reading calls ticks %v the walk's own fault, want %v", kase.name, got, kase.want)
		}
		if got := ownFaultTicks(s); !maps.Equal(got, kase.want) {
			t.Errorf("%s: the two-sides readings call ticks %v the walk's own fault, want %v", kase.name, got, kase.want)
		}
	}
	loadScenarios(t)
	whole := scenarioNamed(t, "sixteen-prefill-eight-decode-recreate-after-a-pause").scenario
	if got := batchOrderFaultTicks(whole); len(got) != 0 {
		t.Errorf("the recreate-after-a-pause walk calls %d tick(s) the walk's own fault, want none", len(got))
	}
	if got := ownFaultTicks(whole); len(got) != 0 {
		t.Errorf("the recreate-after-a-pause walk calls %d tick(s) the walk's own fault, want none", len(got))
	}
}

// batchOrderGateFinds replays the first walks under a gate that admits
// every start. It reports a finding of the gate on a tick before the
// reading's last. With own set the start must wait on its own side's
// previous batch, else on the other side's.
func batchOrderGateFinds(t *testing.T, walks []string, own bool) bool {
	t.Helper()
	for i, walk := range walks {
		if i == controlWalks {
			break
		}
		watch := batchOrderReplay(t, walk, batchOrderAdmitsEverything, nil)
		if len(watch.read) == 0 {
			continue
		}
		last := watch.read[len(watch.read)-1]
		for _, f := range watch.findings {
			itsOwn := f.class == fmt.Sprintf("%s[%s,%s]", batchOrderGateAdmits, f.side, f.side)
			if strings.HasPrefix(f.class, batchOrderGateAdmits) && itsOwn == own && f.tick < last {
				t.Logf("%s under a gate that admits every start: tick %d: %s", walk, f.tick, f.detail)
				return true
			}
		}
	}
	return false
}

// Each scripted rebuild starts after the production gate admits it on the
// previous observation. The gate reads the group's plan and both replicas.
func TestRecreateControlsStartWhenAdmitted(t *testing.T) {
	for _, name := range []string{
		"prefill-decode-two-two-recreate-fault-takes-an-old-pod-with-no-order-then-rebuilt",
		"prefill-decode-two-two-recreate-ordered-loss-with-no-replacement",
	} {
		t.Run(name, func(t *testing.T) {
			walk := scenarioNamed(t, name).scenario
			var previous replay.TickView
			forTick := make(map[int][]replay.TimelineEvent)
			for _, tick := range walk.Timeline {
				forTick[tick.Tick] = tick.Events
			}
			observeWalk(t, name, func(view replay.TickView) {
				for _, event := range forTick[view.Tick] {
					side := v1beta1.ComponentType(event.Args.Component)
					switch event.ID {
					case replay.RecreateStarted:
						checkRecreateControlStart(t, previous, event)
					case "spec.revision":
						if previous.Replicas[side].Status.UpdateRevision != view.Replicas[side].Status.UpdateRevision {
							t.Errorf("tick %d: %s reported its new revision before the service projected it", view.Tick, side)
						}
					}
				}
				previous = batchOrderCopyView(view)
			})
		})
	}
}

func checkRecreateControlStart(t *testing.T, before replay.TickView, event replay.TimelineEvent) {
	t.Helper()
	side := v1beta1.ComponentType(event.Args.Component)
	allowed, _, reason, asked := batchOrderAskTheGate(before, batchOrderCase{}, side, 0)
	if !asked || !allowed {
		t.Fatalf("after tick %d the gate did not admit %s instance %d: %s", before.Tick, side, *event.Args.Index, reason)
	}
	ir := before.Replicas[side]
	lifecycle := v1beta1convert.LifecycleSpecToWorkload(*ir.Spec.Lifecycle)
	desired := *ir.Spec.Replicas
	budget := escalation.PerComponentMaxUnavailableBudget(lifecycle.UpdateStrategy.RollingUpdate, desired)
	if count, denied := escalation.BudgetDenies(budget, desired-ir.Status.ServingReplicas, 0); denied {
		t.Errorf("after tick %d rebuilding %s instance %d would leave %d unavailable with a limit of %d", before.Tick, side, *event.Args.Index, count, budget)
	}
}

// Both readers check the rollout before the scripted fault. Each then
// sets it aside while the other side can still serve the old version.
func TestRecreateControlsKeepTheFault(t *testing.T) {
	for _, name := range []string{
		"prefill-decode-two-two-recreate-fault-takes-an-old-pod-with-no-order-then-rebuilt",
		"prefill-decode-two-two-recreate-ordered-loss-with-no-replacement",
	} {
		t.Run(name, func(t *testing.T) {
			walk := scenarioNamed(t, name).scenario
			batch, sides := newBatchOrderWatch(walk), newTwoSidesWatch(walk)
			observeWalk(t, name, func(view replay.TickView) {
				batch.observe(view)
				sides.observe(view)
			})
			if len(batch.read) == 0 || batch.countedWord() != batchOrderAsideAfterFault {
				t.Errorf("batch order checked %d ticks and recorded %s", len(batch.read), batch.countedWord())
			}
			for _, result := range sides.results {
				if len(result.applied) == 0 || sides.countedWord(result) != countedAsideAfterOwnFault {
					t.Errorf("%s checked %d ticks and recorded %s", result.reading, len(result.applied), sides.countedWord(result))
				}
			}
		})
	}
}
