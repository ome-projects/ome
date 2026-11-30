package workload_test

import (
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// These tests make a pod crash in the same pass as another start. The revision must wait until its retry time
// and reach Held when it spends its attempts. OME_RETRY_DUE_HUNT=full explores more configurations.

// Both moves crash a serving runner alongside a second event. countBesideMove first waits for a retry to finish rebuilding its pods.
const (
	crashBesideMove = "crash-beside"
	countBesideMove = "count-beside"
)

// These events can share a pass with a crash.
const (
	besideNothing        = "nothing"
	besideSecondCrash    = "second-crash"
	besideScaleUp        = "resize:+1"
	besideScaleDown      = "resize:-1"
	besidePartitionClear = "partition:clear"
	besidePartitionOne   = "partition:1"
	besidePush           = "push:v2"
	besidePause          = "pause"
	besideResume         = "resume"
)

var besideEvents = []string{besideNothing, besideSecondCrash, besideScaleUp, besideScaleDown, besidePartitionClear, besidePartitionOne, besidePush, besidePause, besideResume}

// newRetryDueWorld is the crash-loop world with this file's moves.
func newRetryDueWorld(t *testing.T, cfg crashLoopConfig) *crashLoopWorld {
	t.Helper()
	w := newCrashLoopWorld(t, cfg)
	w.moreMoves = w.crashBesideMoves
	w.playMore = w.playCrashBeside
	return w
}

// servingOnCrashRevision lists the Instances below the spec's replicas
// that serve whole on the crashing revision with nothing open, lowest
// first.
func (w *crashLoopWorld) servingOnCrashRevision(n *crashNode, h *recoveryHarness) []int32 {
	var out []int32
	for _, s := range h.irStatuses() {
		if s.Index < h.replicas && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == n.mem.crashRev && w.servingSet(h, s.Index) {
			out = append(out, s.Index)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// crashBesideMoves pairs the death of a serving runner with another change in the same pass.
func (w *crashLoopWorld) crashBesideMoves(n *crashNode, h *recoveryHarness, all bool) []repairMove {
	block := h.findBlock(n.mem.crashRev)
	if n.mem.crashRev == "" || block == nil {
		return nil
	}
	serving := w.servingOnCrashRevision(n, h)
	var out []repairMove
	for _, event := range besideEvents {
		if !besideEventApplies(event, h, len(serving), all) {
			continue
		}
		if len(serving) > 0 {
			out = append(out, repairMove{kind: crashBesideMove, arg: event, idx: serving[0]})
		}
		if block.State != workloadtypes.RetryBlockHeld && !h.desired.Paused && event != besideSecondCrash {
			out = append(out, repairMove{kind: countBesideMove, arg: event})
		}
	}
	return out
}

// Each event needs a live target. Only seeded runs pause and resume the rollout.
func besideEventApplies(event string, h *recoveryHarness, serving int, all bool) bool {
	switch event {
	case besideSecondCrash:
		return serving >= 2
	case besideScaleDown:
		return h.replicas > 1
	case besidePartitionClear:
		return partitionOf(h) > 0
	case besidePartitionOne:
		return partitionOf(h) == 0 && h.replicas >= 2
	case besidePush:
		return h.desired.PodSpec.Containers[0].Image != fixedImage
	case besidePause:
		return all && !h.desired.Paused
	case besideResume:
		return all && h.desired.Paused
	}
	return true
}

// playCrashBeside makes the runner exit on the kubelet's next report and applies the other change before OME runs.
func (w *crashLoopWorld) playCrashBeside(n *crashNode, h *recoveryHarness, mv repairMove) bool {
	w.t.Helper()
	idx := mv.idx
	switch mv.kind {
	case crashBesideMove:
	case countBesideMove:
		promoted, ok := w.runUntilAttemptPromoted(n, h)
		if !ok {
			return true
		}
		idx = promoted
	default:
		return false
	}
	w.exitServingRunner(h, idx)
	switch {
	case mv.arg == besideNothing:
	case mv.arg == besideSecondCrash:
		if serving := w.servingOnCrashRevision(n, h); len(serving) > 1 {
			w.exitServingRunner(h, serving[1])
		}
	case strings.HasPrefix(mv.arg, "push:"):
		w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(mv.arg, "push:")})
	case strings.HasPrefix(mv.arg, "resize:"):
		w.playRollMove(h, repairMove{kind: "resize", arg: strings.TrimPrefix(mv.arg, "resize:")})
	case strings.HasPrefix(mv.arg, "partition:"):
		w.playRollMove(h, repairMove{kind: "partition", arg: strings.TrimPrefix(mv.arg, "partition:")})
	default:
		w.playRollMove(h, repairMove{kind: mv.arg})
	}
	return true
}

// runUntilAttemptPromoted finds the Instance whose repair finished during an open retry.
// It stops if the retry record disappears, becomes Held or the model reaches its pass limit.
func (w *crashLoopWorld) runUntilAttemptPromoted(n *crashNode, h *recoveryHarness) (int32, bool) {
	w.t.Helper()
	prev := ""
	for i := 0; i < 8*w.settlePasses; i++ {
		before := len(h.events)
		w.fresh(n, h)
		block := h.findBlock(n.mem.crashRev)
		if block == nil || block.State == workloadtypes.RetryBlockHeld {
			return 0, false
		}
		if block.State == workloadtypes.RetryBlockRetryInProgress {
			for _, e := range h.events[before:] {
				if !strings.Contains(e, " "+string(workloadtypes.EventReasonRestartCompleted)+" ") {
					continue
				}
				for _, s := range h.irStatuses() {
					if s.RunningRevision == n.mem.crashRev && strings.Contains(e, " "+workloadtypes.InstanceKey(h.component, s.Index)+" ") {
						return s.Index, true
					}
				}
			}
		}
		key := w.stableKey(h)
		if key == prev {
			timers := w.timers(h)
			if len(timers) == 0 {
				return 0, false
			}
			stepPast(h, timers[0].at)
		}
		prev = key
	}
	return 0, false
}

// exitServingRunner stops the single pod or the gang leader on the kubelet's next report.
func (w *crashLoopWorld) exitServingRunner(h *recoveryHarness, idx int32) {
	runner := ""
	if w.cfg.repair.shape.pods > 1 {
		runner = workloadtypes.RunnerLeader
	}
	if pod := w.podFor(h, idx, runner); pod != nil && containerRunning(pod) {
		h.killRunnerOnce(pod)
	}
}

// retryDueConfigs covers both update strategies, restart policies and schedules. Some gangs wait an extra pass for their worker.
func retryDueConfigs(full bool) []crashLoopConfig {
	chart := repairKnobs{deadlines: "chart", tries: 3}
	short := repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}
	recreate, none := v1beta1.InstanceRestartPolicyRecreateInstance, v1beta1.InstanceRestartPolicyNone
	recreatePod, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	cfg := func(shape repairShape, policy v1beta1.InstanceRestartPolicy, knobs repairKnobs, strategy workloadtypes.UpdateStrategyType, tag string, late bool, partition int32) crashLoopConfig {
		return crashLoopConfig{repair: repairConfig{shape: shape, policy: policy, knobs: knobs, story: storyPushCrashLoop, strategy: strategy, partition: partition}, tag: tag, lateWorker: late}
	}
	out := []crashLoopConfig{
		cfg(repairShape{2, 1}, recreate, chart, recreatePod, crashTagStaysDown, false, 0),
		cfg(repairShape{2, 1}, none, chart, recreatePod, crashTagFlaps, false, 0),
		cfg(repairShape{3, 1}, recreate, chart, recreatePod, crashTagStaysDown, false, 1),
		cfg(repairShape{4, 1}, recreate, short, surge, crashTagStaysDown, false, 0),
		cfg(repairShape{2, 2}, recreate, chart, recreatePod, crashTagStaysDown, false, 0),
		cfg(repairShape{2, 2}, recreate, chart, recreatePod, crashTagStaysDown, true, 0),
		cfg(repairShape{2, 2}, none, chart, surge, crashTagFlaps, true, 0),
		cfg(repairShape{3, 2}, recreate, short, recreatePod, crashTagFlaps, true, 1),
		cfg(repairShape{2, 4}, recreate, chart, surge, crashTagStaysDown, true, 0),
		cfg(repairShape{3, 1}, none, short, recreatePod, crashTagAtStart, false, 0),
		cfg(repairShape{4, 1}, recreate, chart, surge, crashTagAtStart, false, 1),
		cfg(repairShape{2, 8}, recreate, chart, recreatePod, crashTagStaysDown, true, 0),
		cfg(repairShape{1, 1}, recreate, chart, recreatePod, crashTagStaysDown, false, 0),
		cfg(repairShape{1, 2}, none, chart, recreatePod, crashTagFlaps, true, 0),
	}
	if !full {
		return out
	}
	shapes := []repairShape{{4, 1}, {8, 1}, {12, 1}, {3, 2}, {4, 2}, {4, 4}, {2, 8}, {3, 3}, {6, 1}, {5, 2}}
	rng := rand.New(rand.NewSource(20261111))
	for k := 0; k < 36; k++ {
		shape := shapes[rng.Intn(len(shapes))]
		policy := recreate
		if rng.Intn(2) == 0 {
			policy = none
		}
		knobs := chart
		if rng.Intn(3) == 0 {
			knobs = short
		}
		strategy := recreatePod
		if rng.Intn(2) == 0 {
			strategy = surge
		}
		tag := crashTags[rng.Intn(len(crashTags))]
		if policy == none && tag == crashTagStaysDown {
			tag = crashTagFlaps
		}
		partition := int32(0)
		if shape.instances > 2 && rng.Intn(2) == 0 {
			partition = 1
		}
		out = append(out, cfg(shape, policy, knobs, strategy, tag, shape.pods > 1 && rng.Intn(2) == 0, partition))
	}
	return out
}

// retryDueLockConfig uses the chart's retry schedule for a runner that stays down.
func retryDueLockConfig(instances, pods int32, policy v1beta1.InstanceRestartPolicy) crashLoopConfig {
	return crashLoopConfig{repair: repairConfig{shape: repairShape{instances, pods}, policy: policy, knobs: repairKnobs{deadlines: "chart", tries: 3},
		story: storyPushCrashLoop, strategy: workloadtypes.UpdateStrategyRecreatePod}, tag: crashTagStaysDown}
}

// runUntilRecord runs fresh passes until the crashing revision has a
// record.
func (w *crashLoopWorld) runUntilRecord(n *crashNode, h *recoveryHarness) *workloadtypes.RetryBlock {
	w.t.Helper()
	return w.runUntilRecordReads(n, h, "present", func(block *workloadtypes.RetryBlock) bool { return block != nil })
}

// runUntilRecordReads advances one pass at a time so a serving pod can crash inside its revision's crash window.
func (w *crashLoopWorld) runUntilRecordReads(n *crashNode, h *recoveryHarness, what string, want func(*workloadtypes.RetryBlock) bool) *workloadtypes.RetryBlock {
	w.t.Helper()
	for i := 0; i < 8*w.settlePasses; i++ {
		w.fresh(n, h)
		if block := h.findBlock(n.mem.crashRev); want(block) {
			return block
		}
	}
	w.t.Fatalf("[%s] the crashing revision's record never read %s; picture:\n%s", w.cfg, what, w.picture(h))
	return nil
}

// When a scale-up and a crash share a pass, the new Instance starts and the revision keeps its retry time.
func TestRetryBlockDue_AScaleUpBesideACountLeavesTheRecordWaiting(t *testing.T) {
	for _, cfg := range []crashLoopConfig{retryDueLockConfig(1, 1, v1beta1.InstanceRestartPolicyRecreateInstance), retryDueLockConfig(1, 2, v1beta1.InstanceRestartPolicyRecreateInstance)} {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			w.runUntilRecord(n, h)
			if !w.playCrashBeside(n, h, repairMove{kind: countBesideMove, arg: besideScaleUp}) {
				t.Fatalf("the count-beside move was not played")
			}
			w.fresh(n, h)
			block := h.findBlock(n.mem.crashRev)
			if block == nil || block.State != workloadtypes.RetryBlockBackoff || block.NextRetryAt == nil || !h.clk.Now().Before(block.NextRetryAt.Time) {
				t.Fatalf("the pass after the scale must leave the record in backoff with its retry time ahead; record %+v; picture:\n%s", block, w.picture(h))
			}
			if created := h.instance(1); created == nil || !w.crashSetBuilt(n, h, 1, created.Incarnation) {
				t.Fatalf("the scale should create Instance 1's set on the crashing revision. Got:\n%s", w.picture(h))
			}
			t.Logf("the record waits in backoff (%d attempts, %s to its retry time) while Instance 1 is started on the crashing revision", block.AttemptsStarted, block.NextRetryAt.Sub(h.clk.Now()).Round(time.Second))
			requireHeldAfterTheSchedule(t, w, n, h, cfg.repair.knobs.tries)
		})
	}
}

// A repair admitted before another Instance fails can build its set while the revision waits for the next retry.
func TestRetryBlockDue_ARepairTheRecordAdmittedBuildsItsSetWhileTheRecordWaits(t *testing.T) {
	for _, cfg := range []crashLoopConfig{retryDueLockConfig(2, 1, v1beta1.InstanceRestartPolicyRecreateInstance), retryDueLockConfig(2, 2, v1beta1.InstanceRestartPolicyRecreateInstance)} {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			w.runUntilRecord(n, h)
			crashed, ok := w.runUntilAttemptPromoted(n, h)
			if !ok {
				t.Fatal("the retry did not finish rebuilding an Instance")
			}
			w.exitServingRunner(h, crashed)
			w.fresh(n, h)
			block := h.findBlock(n.mem.crashRev)
			opened := int32(-1)
			for _, s := range h.irStatuses() {
				if s.Index != crashed && s.Phase == workloadtypes.InstancePhaseRestarting && s.Index < h.replicas {
					opened = s.Index
				}
			}
			if block == nil || block.State != workloadtypes.RetryBlockBackoff || opened < 0 {
				t.Fatalf("the pass that counted the attempt's set must leave the record in backoff and the other Instance's repair open; record %+v; picture:\n%s", block, w.picture(h))
			}
			set, built := h.instance(opened).Incarnation, false
			for i := 0; i < w.settlePasses && !built; i++ {
				w.fresh(n, h)
				live := h.findBlock(n.mem.crashRev)
				built = live != nil && live.State == workloadtypes.RetryBlockBackoff && live.NextRetryAt != nil &&
					h.clk.Now().Before(live.NextRetryAt.Time) && w.crashSetBuilt(n, h, opened, set)
			}
			if !built {
				t.Fatalf("the repair the record admitted builds its set while the record waits; picture:\n%s", w.picture(h))
			}
			t.Logf("Instance %d got set %d while the record waits in backoff (%d attempts)", opened, set, block.AttemptsStarted)
			requireHeldAfterTheSchedule(t, w, n, h, cfg.repair.knobs.tries)
		})
	}
}

func (w *crashLoopWorld) crashSetBuilt(n *crashNode, h *recoveryHarness, idx int32, set int64) bool {
	pods := h.podsOf(idx)
	if len(pods) != int(w.cfg.repair.shape.pods) || !h.atIncarnation(idx, set) {
		return false
	}
	hash := query.RevisionFromName(n.mem.crashRev).Hash()
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || pod.Labels[query.LabelRevisionHash] != hash {
			return false
		}
	}
	return true
}

// The version must reach Held at the configured attempt count, with every retry starting on time.
func requireHeldAfterTheSchedule(t *testing.T, w *crashLoopWorld, n *crashNode, h *recoveryHarness, tries int32) {
	t.Helper()
	left, early, held := w.runUntilEarlyAttemptOrHeld(n, h)
	if early {
		t.Fatalf("the record read an attempt in progress %s before its retry time; picture:\n%s", left, w.picture(h))
	}
	block := h.findBlock(n.mem.crashRev)
	if !held || block == nil || block.AttemptsStarted != tries {
		t.Fatalf("the version must be held after %d attempts; record %+v; picture:\n%s", tries, block, w.picture(h))
	}
	noFailingClass(t, n, "on the way to Held")
}

// A partition keeps one Instance on the crashing revision while its sibling updates.
// Repairs on the old revision leave the retry count unchanged.
func TestRetryBlockDue_AnInstanceHeldOnACrashingOldVersionIsRebuiltOutsideTheSchedule(t *testing.T) {
	for _, cfg := range []crashLoopConfig{retryDueLockConfig(2, 1, v1beta1.InstanceRestartPolicyRecreateInstance), retryDueLockConfig(2, 2, v1beta1.InstanceRestartPolicyRecreateInstance)} {
		t.Run(cfg.String(), func(t *testing.T) {
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			before := *w.runUntilRecord(n, h)
			w.setPartition(h, 1)
			w.play(n, h, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
			rebuilt := w.rebuildsOnCrashRevision(n, h, 4)
			after := h.findBlock(n.mem.crashRev)
			if rebuilt < 4 {
				t.Fatalf("the held Instance is rebuilt again and again; it was rebuilt %d times; picture:\n%s", rebuilt, w.picture(h))
			}
			if after != nil && (after.State == workloadtypes.RetryBlockHeld || after.AttemptsStarted != before.AttemptsStarted) {
				t.Fatalf("the record stands still, or is removed with the target gone, while the held Instance is rebuilt; before %+v after %+v; picture:\n%s", before, after, w.picture(h))
			}
			record := "removed once the target moved on"
			if after != nil {
				record = fmt.Sprintf("at %s with %d attempts", after.State, after.AttemptsStarted)
			}
			t.Logf("the held Instance was rebuilt %d times while the record stayed %s", rebuilt, record)
		})
	}
}

// A new Instance can become Ready while a sibling rebuilds. Its success releases the revision's retry record.
// A later failure starts a new count.
func TestRetryBlockDue_AScaleUpDuringAnAttemptRestartsTheSchedule(t *testing.T) {
	cfg := retryDueLockConfig(1, 2, v1beta1.InstanceRestartPolicyNone)
	cfg.tag, cfg.lateWorker = crashTagFlaps, true
	w := newRetryDueWorld(t, cfg)
	n := w.start()
	h := w.prepare(w.restore(n.snap))
	w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
	w.runUntilRecord(n, h)
	if _, ok := w.runUntilAttemptPromoted(n, h); !ok {
		t.Fatalf("the first attempt's set was never promoted; picture:\n%s", w.picture(h))
	}
	before := *w.runUntilRecordReads(n, h, "a backoff after the first attempt's set died", func(block *workloadtypes.RetryBlock) bool {
		return block != nil && block.State == workloadtypes.RetryBlockBackoff && block.AttemptsStarted == 2
	})
	w.playRollMove(h, repairMove{kind: "resize", arg: "+1"})
	w.runUntilRecordReads(n, h, "released", func(block *workloadtypes.RetryBlock) bool { return block == nil })
	if !rowRebuildingOn(h.irStatuses(), h.replicas, n.mem.crashRev) {
		t.Fatalf("the record was released with no row being rebuilt on the crashing revision; picture:\n%s", w.picture(h))
	}
	after := w.runUntilRecord(n, h)
	if after.AttemptsStarted != 1 || after.FirstFailureAt == nil || before.FirstFailureAt == nil || !after.FirstFailureAt.After(before.FirstFailureAt.Time) {
		t.Fatalf("the next record starts the schedule over at attempt one; before %+v after %+v; picture:\n%s", before, after, w.picture(h))
	}
	// The new instance already has its first set when it releases the record.
	// A further set in backoff needs its own admission.
	idx := int32(1)
	pods := h.podsOf(idx)
	if len(pods) == 0 || after.State != workloadtypes.RetryBlockBackoff {
		t.Fatalf("need a surviving pod and the new wait, got %d pods and %s", len(pods), after.State)
	}
	extra := pods[0].DeepCopy()
	extra.Name += "-extra"
	extra.ResourceVersion, extra.UID = "", ""
	extra.Labels[query.LabelInstanceIncarnation] = fmt.Sprint(h.instance(idx).Incarnation + 1)
	if err := h.c.Create(h.ctx, extra); err != nil {
		t.Fatal(err)
	}
	previous := len(n.found)
	w.watchSets(n, h, h.irStatuses())
	rejected := false
	for _, f := range n.found[previous:] {
		rejected = rejected || f.class == classSetOutsideAttempt
	}
	if !rejected {
		t.Fatal("a new pod set without an admitted repair passed during the next retry wait")
	}
	t.Logf("the record with %d attempts started was released while Instance 0 was being rebuilt; the next record starts at attempt %d, %s later",
		before.AttemptsStarted, after.AttemptsStarted, after.FirstFailureAt.Sub(before.FirstFailureAt.Time).Round(time.Second))
}

// rebuildsOnCrashRevision counts new sets on Instances still running the crashing version.
// Advancing one pass at a time keeps each crash inside the crash window.
func (w *crashLoopWorld) rebuildsOnCrashRevision(n *crashNode, h *recoveryHarness, want int) int {
	w.t.Helper()
	rebuilt, last := 0, map[int32]int64{}
	for i := 0; i < 8*w.settlePasses && rebuilt < want; i++ {
		w.fresh(n, h)
		for _, s := range h.irStatuses() {
			if s.RunningRevision != n.mem.crashRev || s.Index >= h.replicas {
				continue
			}
			if seen, ok := last[s.Index]; ok && s.Incarnation > seen {
				rebuilt++
			}
			last[s.Index] = s.Incarnation
		}
	}
	return rebuilt
}

// The model checks the retry times and attempt counts through crashes, concurrent starts and operator edits.
func TestRetryBlockDue_AnAttemptOpensOnlyOnceItsRetryTimeHasPassed(t *testing.T) {
	t.Parallel()
	full := os.Getenv("OME_RETRY_DUE_HUNT") == "full"
	runCrashLoopHunt(t, keptConfigs(retryDueConfigs(full), os.Getenv("OME_RETRY_DUE_HUNT_ONLY")), crashHuntBoundsFor(full), newRetryDueWorld)
}

func TestRetryBlockDue_TheModelChecksEachConfiguredRolloutBudget(t *testing.T) {
	for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain} {
		t.Run(string(strategy), func(t *testing.T) {
			cfg := retryDueLockConfig(2, 2, v1beta1.InstanceRestartPolicyRecreateInstance)
			cfg.repair.strategy = strategy
			w := newRetryDueWorld(t, cfg)
			n := w.start()
			h := w.prepare(w.restore(n.snap))
			w.play(n, h, repairMove{kind: "push", arg: cfg.tag})
			first := w.runUntilUpdateStarts(n, h)
			rows := h.irStatuses()
			n.found = nil
			w.watchBudget(n, h, rows)
			if len(n.found) != 0 {
				t.Fatalf("one admitted update exceeded the budget: %+v", n.found)
			}
			second := *first
			second.Index = 1 - first.Index
			for i := range rows {
				if rows[i].Index == second.Index {
					rows[i] = second
				}
			}
			w.watchBudget(n, h, rows)
			if len(n.found) != 1 || n.found[0].class != classOverBudget {
				t.Fatalf("the model accepted two %s starts under a limit of one: %+v", strategy, n.found)
			}
		})
	}
}

func (w *crashLoopWorld) runUntilUpdateStarts(n *crashNode, h *recoveryHarness) *workloadtypes.InstanceStatus {
	w.t.Helper()
	var first *workloadtypes.InstanceStatus
	for i := 0; i < w.settlePasses && first == nil; i++ {
		w.fresh(n, h)
		for _, s := range h.irStatuses() {
			if s.Phase == workloadtypes.InstancePhaseUpdating && s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate {
				first = &s
			}
		}
	}
	if first == nil {
		w.t.Fatal("the controller did not open the update")
	}
	return first
}
