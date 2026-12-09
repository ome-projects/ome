package isvcreplay_test

import (
	"context"
	"os"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
)

// canaryEnd is how a canary that did not complete ended: rolled back, the
// run closed RolledBack and every Instance back on the stable revision;
// rolled back with a stable pod down, the same close while a pod of the
// stable revision was lost before the push and is still down; held, the
// push stopped before its promotion with the stable revision still
// serving; held with a stable pod down, the same stop while a pod of the
// stable revision was lost before or during the run and is still down; or
// stopped with rows waiting, the same stop while the first step's rows
// still wait on placement with their operations open.
type canaryEnd string

const (
	canaryRolledBack           canaryEnd = "rolled back"
	canaryRolledBackStableDown canaryEnd = "rolled back with a stable pod down"
	canaryHeld                 canaryEnd = "held"
	canaryHeldStableDown       canaryEnd = "held with a stable pod down"
	canaryStoppedWaiting       canaryEnd = "stopped with rows waiting"
)

// canaryEndScenario is one canary timeline with the end its golden shows.
type canaryEndScenario struct {
	name string
	end  canaryEnd
}

// canaryEndScenarios are the canary timelines that end rolled back, held
// or stopped with rows waiting: a rollback by the operator or by a gate
// at any step, a metric breach at the failure limit at each gate, a
// source that answers nothing usable at each gate under a hold or a
// rollback policy, a ready timeout, an image that cannot be pulled, a
// policy that cannot be found, a taint that keeps the first step's pod
// unplaced, a verb or a scale at a stop that leaves the stop standing,
// and a stop at the last step of a prefill/decode canary. A canary that
// completes is held to the settled end state with every other walk, in
// settledEndScenarios.
var canaryEndScenarios = []canaryEndScenario{
	{"eight-engines-canary-breach-gate-one-rolls-back", canaryRolledBack},
	{"eight-engines-canary-breach-gate-three-rolls-back", canaryRolledBack},
	{"eight-engines-canary-breach-gate-two-rolls-back", canaryRolledBack},
	{"eight-engines-canary-source-lost-gate-one-stalls-and-holds", canaryHeld},
	{"eight-engines-canary-source-lost-gate-one-stalls-and-rolls-back", canaryRolledBack},
	{"eight-engines-canary-source-lost-gate-three-stalls-and-holds", canaryHeld},
	{"eight-engines-canary-source-lost-gate-three-stalls-and-rolls-back", canaryRolledBack},
	{"eight-engines-canary-source-lost-gate-two-stalls-and-holds", canaryHeld},
	{"eight-engines-canary-source-lost-gate-two-stalls-and-rolls-back", canaryRolledBack},
	{"eight-engines-canary-stopped-at-the-ready-timeout-rolled-back-by-the-operator", canaryRolledBack},
	{"eight-engines-canary-whose-image-cannot-be-pulled-stops-at-the-ready-timeout", canaryHeld},
	{"eight-engines-manual-canary-pushed-again-while-serving-then-rolled-back-to-the-original-stable", canaryRolledBack},
	{"eight-engines-manual-canary-rolled-back-from-its-first-split", canaryRolledBack},
	{"eight-prefill-eight-decode-canary-breach-gate-one-rolls-back", canaryRolledBack},
	{"eight-prefill-eight-decode-canary-breach-gate-three-rolls-back", canaryRolledBack},
	{"eight-prefill-eight-decode-canary-breach-gate-two-rolls-back", canaryRolledBack},
	{"eight-prefill-eight-decode-canary-source-lost-gate-one-stalls-and-holds", canaryHeld},
	{"eight-prefill-eight-decode-canary-source-lost-gate-one-stalls-and-rolls-back", canaryRolledBack},
	{"eight-prefill-eight-decode-canary-source-lost-gate-three-stalls-and-holds", canaryHeld},
	{"eight-prefill-eight-decode-canary-source-lost-gate-three-stalls-and-rolls-back", canaryRolledBack},
	{"eight-prefill-eight-decode-canary-source-lost-gate-two-stalls-and-holds", canaryHeld},
	{"eight-prefill-eight-decode-canary-source-lost-gate-two-stalls-and-rolls-back", canaryRolledBack},
	{"eight-routed-engines-canary-breach-gate-one-rolls-back", canaryRolledBack},
	{"eight-routed-engines-canary-breach-gate-three-rolls-back", canaryRolledBack},
	{"eight-routed-engines-canary-breach-gate-two-rolls-back", canaryRolledBack},
	{"eight-routed-engines-canary-source-lost-gate-one-stalls-and-holds", canaryHeld},
	{"eight-routed-engines-canary-source-lost-gate-one-stalls-and-rolls-back", canaryRolledBack},
	{"eight-routed-engines-canary-source-lost-gate-three-stalls-and-holds", canaryHeld},
	{"eight-routed-engines-canary-source-lost-gate-three-stalls-and-rolls-back", canaryRolledBack},
	{"eight-routed-engines-canary-source-lost-gate-two-stalls-and-holds", canaryHeld},
	{"eight-routed-engines-canary-source-lost-gate-two-stalls-and-rolls-back", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-fails-its-only-check-and-rolls-back", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-reads-no-answer-past-the-ready-timeout", canaryHeld},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-rolled-back-by-the-operator", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-canary-whose-only-step-is-metric-gated-at-full-traffic-fails-and-rolls-back", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-decoder-pushed-to-an-image-that-cannot-be-pulled-stops-at-the-ready-timeout", canaryHeld},
	{"prefill-decode-router-eight-eight-two-manual-canary-pushed-again-while-serving-then-rolled-back-with-lingering-pods", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-manual-canary-rolled-back-from-its-first-split", canaryRolledBack},
	{"prefill-decode-router-eight-eight-two-three-step-canary-analysis-fails-at-its-first-step-and-rolls-back", canaryRolledBack},
	{"prefill-decode-router-four-four-two-canary-analysis-step-fails-and-rolls-every-member-back", canaryRolledBack},
	{"prefill-decode-router-twelve-twelve-two-canary-analysis-step-fails-its-only-check-and-rolls-back", canaryRolledBack},
	{"prefill-decode-router-two-two-two-router-canary-never-ready-stops-the-unit-at-the-ready-timeout", canaryHeld},
	{"prefill-decode-two-two-canary-stopped-with-the-decoder-never-ready-decoder-scaled-up-stays-stopped", canaryHeld},
	{"prefill-decode-two-two-canary-stopped-with-the-decoder-never-ready-rolled-back-by-the-operator", canaryRolledBack},
	{"prefill-decode-two-two-decoder-canary-never-ready-stops-the-unit-at-the-ready-timeout", canaryHeld},
	{"prefill-decode-two-two-manual-canary-decoder-scaled-up-while-rolling-back-grows-on-the-stable-revision", canaryRolledBack},
	{"prefill-decode-two-two-rolled-back-canary-decoder-scaled-up-grows-on-the-stable-revision", canaryRolledBack},
	{"sixteen-engines-canary-analysis-step-fails-its-only-check-and-rolls-back", canaryRolledBack},
	{"sixteen-prefill-eight-decode-canary-last-gate-never-answers-and-holds-the-roll", canaryHeld},
	{"sixteen-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", canaryHeld},
	{"twelve-engines-canary-analysis-step-fails-its-only-check-and-rolls-back", canaryRolledBack},
	{"twelve-engines-canary-analysis-step-fails-three-checks-and-rolls-back", canaryRolledBack},
	{"twelve-engines-canary-analysis-step-reads-no-answer-under-a-rollback-policy-and-rolls-back", canaryRolledBack},
	{"twelve-prefill-eight-decode-canary-last-gate-never-answers-and-holds-the-roll", canaryHeld},
	{"twelve-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", canaryHeld},
	{"twenty-four-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", canaryHeld},
	{"two-engines-canary-breach-gate-two-rolls-back", canaryRolledBack},
	{"two-engines-canary-group-pointed-at-a-missing-policy-holds-the-push-whole", canaryHeld},
	{"two-engines-canary-source-lost-gate-two-stalls-and-holds", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-group-removed-stays-stopped", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-paused-and-unpaused-stays-stopped", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-plan-edited-stays-stopped-on-the-recorded-plan", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-plan-reread-is-cleanup-and-the-stop-stands", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-promote-is-left-in-place", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-resumed-re-enters-and-stops-again", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-run-lost-is-taken-over-and-the-stop-stands", canaryHeld},
	{"two-engines-canary-stopped-at-the-ready-timeout-scaled-up-stays-stopped", canaryHeld},
	{"two-engines-canary-whose-only-step-is-metric-gated-reads-no-answer-past-the-ready-timeout", canaryHeld},
	{"two-engines-canary-whose-only-step-is-metric-gated-reads-no-answer-past-the-ready-timeout-under-rollback-on-stall", canaryRolledBack},
	{"two-engines-manual-canary-paused-while-rolling-back-finishes-the-drain-after-the-pause-is-removed", canaryRolledBack},
	{"two-engines-manual-canary-plan-edited-while-rolling-back-keeps-the-recorded-plan", canaryRolledBack},
	{"two-engines-manual-canary-plan-reread-while-rolling-back-keeps-the-drain-to-stable", canaryRolledBack},
	{"two-engines-manual-canary-promote-while-rolling-back-is-left-in-place", canaryRolledBack},
	{"two-engines-manual-canary-resume-while-rolling-back-is-consumed-and-the-drain-finishes", canaryRolledBack},
	{"two-engines-manual-canary-rolled-back-during-the-drain-window-ends-rolled-back", canaryRolledBack},
	{"two-engines-manual-canary-run-lost-while-rolling-back-is-taken-over-and-still-drains-to-stable", canaryRolledBack},
	{"two-engines-manual-canary-scaled-up-while-rolling-back-grows-on-the-stable-revision", canaryRolledBack},
	{"two-engines-manual-canary-second-rollback-while-rolling-back-is-inert", canaryRolledBack},
	{"two-engines-rolled-back-canary-paused-and-unpaused-keeps-the-hold", canaryRolledBack},
	{"two-engines-rolled-back-canary-plan-edited-keeps-the-hold", canaryRolledBack},
	{"two-engines-rolled-back-canary-plan-reread-leaves-the-hold-in-place", canaryRolledBack},
	{"two-engines-rolled-back-canary-promote-is-left-in-place", canaryRolledBack},
	{"two-engines-rolled-back-canary-run-lost-before-the-close-opens-nothing", canaryRolledBack},
	{"two-engines-rolled-back-canary-scaled-up-grows-on-the-stable-revision", canaryRolledBack},
	{"two-engines-rolled-back-canary-second-rollback-is-inert", canaryRolledBack},
	{"two-engines-three-step-timed-canary-rolled-back-from-the-pre-step-hold", canaryRolledBack},
	{"two-engines-timed-canary-rolled-back-while-staging-ends-rolled-back", canaryRolledBack},
	{"two-prefill-two-decode-canary-breach-gate-two-rolls-back", canaryRolledBack},
	{"two-prefill-two-decode-canary-source-lost-gate-two-stalls-and-holds", canaryHeld},
	{"two-routed-engines-canary-breach-gate-two-rolls-back", canaryRolledBack},
	{"two-routed-engines-canary-source-lost-gate-two-stalls-and-holds", canaryHeld},
}

// TestCanaryEndsRolledBackOrHeld replays each scenario with the observer
// on, holds the trace to its golden, and holds the last tick to the end
// the table names. Rolled back: no run open and the last run closed
// RolledBack, or none left; the member carrying the canary record with
// the record naming the revision it rolled back; every member not
// promoted with every row Ready with no operation on its stable revision,
// its counters full and every pod on that revision Ready and serving;
// every other member settled. Held: no run closed
// Completed, the pushed member not promoted, every row with no operation
// in flight, and every pod of the stable revision Ready and serving. Held
// with a stable pod down: the same, with at least one pod of the stable
// revision down and its row short of Ready.
func TestCanaryEndsRolledBackOrHeld(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, sc := range canaryEndScenarios {
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			var last replay.TickView
			observe := func(view replay.TickView) { last = view }
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", sc.name)
			}
			switch sc.end {
			case canaryRolledBack:
				checkCanaryRolledBack(t, last)
			case canaryRolledBackStableDown:
				checkCanaryRolledBackStableDown(t, last)
			case canaryHeld:
				checkCanaryHeld(t, last)
			case canaryHeldStableDown:
				checkCanaryHeldStableDown(t, last)
			case canaryStoppedWaiting:
				checkCanaryStoppedWaiting(t, last)
			default:
				t.Fatalf("the table names no end for %s", sc.name)
			}
		})
	}
}

// checkCanaryRolledBack reads the last tick of a rolled-back canary.
func checkCanaryRolledBack(t *testing.T, last replay.TickView) {
	t.Helper()
	checkCanaryRolledBackWith(t, last, false)
}

// checkCanaryRolledBackStableDown reads the last tick of a rolled-back
// canary whose stable side lost a pod: the same close, with at least one
// pod of the stable revision still down.
func checkCanaryRolledBackStableDown(t *testing.T, last replay.TickView) {
	t.Helper()
	run := last.Service.Status.Rollout
	if run == nil || run.LastRun == nil || run.LastRun.Outcome != v1beta1.RolloutRunRolledBack {
		t.Errorf("tick %d: the service has no closed rollback", last.Tick)
	}
	checkCanaryRolledBackWith(t, last, true)
}

func checkCanaryRolledBackWith(t *testing.T, last replay.TickView, stableDown bool) {
	t.Helper()
	if rollout := last.Service.Status.Rollout; rollout != nil {
		if rollout.ActiveRun != nil {
			t.Errorf("tick %d: a run is still open: %+v", last.Tick, rollout.ActiveRun)
		}
		if rollout.LastRun != nil && rollout.LastRun.Outcome != v1beta1.RolloutRunRolledBack {
			t.Errorf("tick %d: the last run closed %s, want RolledBack", last.Tick, rollout.LastRun.Outcome)
		}
	}
	// The unit that owns the service's entrypoint carries the canary
	// record; the other members of its group carry none and are read by
	// their revision pair: settled, or back on their current revision.
	governed, down := 0, 0
	for _, c := range sortedComponents(last) {
		ir := last.Replicas[c]
		record := last.Service.Status.Components[c].Canary
		switch {
		case record != nil:
			governed++
			if record.RolledBackRevisionHash == "" {
				t.Errorf("tick %d: the %s canary record names no revision it rolled back", last.Tick, c)
			}
			down += rolledBackMemberOnStable(t, last, c, record.StableRevisionHash, stableDown)
		case ir.Status.CurrentRevision != ir.Status.UpdateRevision:
			down += rolledBackMemberOnStable(t, last, c, query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision), stableDown)
		}
	}
	if governed == 0 {
		t.Errorf("tick %d: no member carries a canary record; the scenario proves nothing about a rollback", last.Tick)
	}
	if stableDown && down == 0 {
		t.Errorf("tick %d: no pod of the stable revision is down; the walk belongs in the rolled-back class", last.Tick)
	}
}

// rolledBackMemberOnStable holds a member to the stable revision after a
// rollback and counts the stable pods still down; without a down pod the
// shared whole-member check reads it.
func rolledBackMemberOnStable(t *testing.T, last replay.TickView, c v1beta1.ComponentType, stable string, stableDown bool) int {
	t.Helper()
	if !stableDown {
		checkMemberOnStable(t, last, c, stable, true)
		return 0
	}
	return memberOnStable(t, last, c, stable, true, true)
}

// checkCanaryHeld reads the last tick of a held canary.
func checkCanaryHeld(t *testing.T, last replay.TickView) {
	t.Helper()
	checkCanaryHeldWith(t, last, false)
}

// checkCanaryHeldStableDown reads the last tick of a held canary whose
// stable side lost a pod: the same stop, with at least one pod of a stable
// revision still down.
func checkCanaryHeldStableDown(t *testing.T, last replay.TickView) {
	t.Helper()
	if down := checkCanaryHeldWith(t, last, true); down == 0 {
		t.Errorf("tick %d: every pod of the stable revision is Ready and serving; the walk belongs in the held class", last.Tick)
	}
}

// The capacity timeout ends the first step while every old pod still serves.
func checkCanaryStoppedWaiting(t *testing.T, last replay.TickView) {
	t.Helper()
	run := last.Service.Status.Rollout
	if run == nil || run.ActiveRun == nil || len(run.ActiveRun.Plan.Groups) == 0 || len(run.ActiveRun.TargetRevisions) == 0 {
		t.Fatalf("tick %d: the stopped canary has no open run with targets", last.Tick)
	}
	targets := map[v1beta1.ComponentType]bool{}
	for _, target := range run.ActiveRun.TargetRevisions {
		targets[target.Component] = true
		checkUnplacedCanaryMember(t, last, target)
	}
	for _, group := range run.ActiveRun.Plan.Groups {
		for _, member := range group.Group.Components {
			if !targets[member] {
				t.Errorf("tick %d: %s has no target revision in the open run", last.Tick, member)
			}
		}
		primary := rollout.PrimaryOf(&group.Group)
		status := last.Service.Status.Components[primary]
		if status.RolloutPhase != v1beta1.RolloutPhaseFailed || status.Canary == nil || status.Canary.CurrentStep != 0 || status.Canary.Failed == nil ||
			status.Canary.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
			t.Errorf("tick %d: %s has no capacity timeout at the end of the first step", last.Tick, primary)
		}
	}
	for _, member := range sortedComponents(last) {
		ir := last.Replicas[member]
		if ir.Status.UpdateRevision != ir.Status.CurrentRevision && !targets[member] {
			t.Errorf("tick %d: %s has an update outside the run's targets", last.Tick, member)
		}
	}
}

// An unplaced replacement leaves the old pod serving at each index.
func checkUnplacedCanaryMember(t *testing.T, last replay.TickView, target v1beta1.RolloutRunTarget) {
	t.Helper()
	c := target.Component
	ir := last.Replicas[c]
	if ir == nil || ir.Spec.Replicas == nil {
		t.Fatalf("tick %d: %s has no replica count", last.Tick, c)
	}
	desired := *ir.Spec.Replicas
	rows := ir.Status.InstanceStatuses
	if target.StableRevision == target.Revision || query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision) != target.StableRevision ||
		query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision) != target.Revision {
		t.Errorf("tick %d: %s must keep its old revision current while the new revision waits", last.Tick, c)
	}
	ready, unplaced := stoppedMemberPods(t, last, target, desired)
	if len(ready) != int(desired) || len(rows) != int(desired) {
		t.Errorf("tick %d: %s has %d serving Instances and %d rows, want %d", last.Tick, c, len(ready), len(rows), desired)
	}
	waiting := 0
	for _, row := range rows {
		if !ready[row.Index] || query.RevisionHashFromControllerRevisionName(row.RunningRevision) != target.StableRevision {
			t.Errorf("tick %d: %s Instance %d has no serving pod on the stable revision", last.Tick, c, row.Index)
		}
		delete(ready, row.Index)
		op := row.Operation
		if op == nil && row.TargetRevision == "" && row.Phase == v1beta1.OMENativeInstanceReady {
			continue
		}
		if op == nil || op.Type != v1beta1.InstanceOperationUpdate || op.TargetRevision != row.TargetRevision || op.Waiting != workloadtypes.WaitingReasonUnschedulable ||
			row.Phase != v1beta1.OMENativeInstanceUpdating || query.RevisionHashFromControllerRevisionName(row.TargetRevision) != target.Revision {
			t.Errorf("tick %d: %s Instance %d has no placement wait for the new revision", last.Tick, c, row.Index)
		}
		if !unplaced[row.Index] {
			t.Errorf("tick %d: %s Instance %d has no unplaced pod on the new revision", last.Tick, c, row.Index)
		}
		waiting++
	}
	if waiting == 0 {
		t.Errorf("tick %d: %s has no Instance waiting for placement", last.Tick, c)
	}
}

func stoppedMemberPods(t *testing.T, last replay.TickView, target v1beta1.RolloutRunTarget, desired int32) (ready, unplaced map[int32]bool) {
	t.Helper()
	ready, unplaced = map[int32]bool{}, map[int32]bool{}
	for _, pod := range last.Pods[target.Component] {
		index, ok := query.InstanceIdxFromLabels(pod)
		revision := pod.Labels[query.LabelRevisionHash]
		if ok && revision == target.Revision && pod.Spec.NodeName == "" && pod.DeletionTimestamp == nil && !query.IsTerminalPod(pod) && !podreadiness.IsPodReady(pod) {
			unplaced[index] = true
		}
		if !podreadiness.ReadyAndServing(pod) {
			if revision == target.StableRevision {
				t.Errorf("tick %d: stable pod %s is outside service", last.Tick, pod.Name)
			}
			continue
		}
		if !ok || index < 0 || index >= desired || ready[index] || revision != target.StableRevision {
			t.Errorf("tick %d: unexpected serving pod %s on %s", last.Tick, pod.Name, target.Component)
		}
		ready[index] = true
	}
	return ready, unplaced
}

// checkCanaryHeldWith reads a held canary's last tick and returns how many
// pods of the stable revisions are down; a down pod is an error unless
// stableDown is set.
func checkCanaryHeldWith(t *testing.T, last replay.TickView, stableDown bool) int {
	t.Helper()
	if rollout := last.Service.Status.Rollout; rollout != nil && rollout.ActiveRun == nil && rollout.LastRun != nil && rollout.LastRun.Outcome == v1beta1.RolloutRunCompleted {
		t.Errorf("tick %d: the last run closed Completed; the push was not held", last.Tick)
	}
	unpromoted, down := 0, 0
	for _, c := range sortedComponents(last) {
		ir := last.Replicas[c]
		if ir.Status.CurrentRevision == ir.Status.UpdateRevision {
			continue
		}
		unpromoted++
		stable := query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision)
		if record := last.Service.Status.Components[c].Canary; record != nil && record.StableRevisionHash != "" {
			stable = record.StableRevisionHash
		}
		down += memberOnStable(t, last, c, stable, false, stableDown)
	}
	if unpromoted == 0 {
		t.Errorf("tick %d: every member promoted its update revision; the push was not held", last.Tick)
	}
	return down
}

// checkMemberOnStable holds a member to the stable revision: no row with an
// operation or a target in flight, every pod of the stable revision Ready
// and serving, and, when whole is set, every row Ready on it, the counters
// full and no pod of another revision left.
func checkMemberOnStable(t *testing.T, last replay.TickView, c v1beta1.ComponentType, stable string, whole bool) {
	t.Helper()
	memberOnStable(t, last, c, stable, whole, false)
}

// memberOnStable is checkMemberOnStable's reading; it returns how many pods
// of the stable revision are down, and with stableDown set a down pod and
// its row short of Ready are counted, not errors.
func memberOnStable(t *testing.T, last replay.TickView, c v1beta1.ComponentType, stable string, whole, stableDown bool) int {
	t.Helper()
	ir := last.Replicas[c]
	desired := int32(len(ir.Status.InstanceStatuses))
	if ir.Spec.Replicas != nil {
		desired = *ir.Spec.Replicas
	}
	var onStable int32
	for _, row := range ir.Status.InstanceStatuses {
		if row.Operation != nil || row.TargetRevision != "" {
			t.Errorf("tick %d: %s row %d still moves: op=%+v target=%q", last.Tick, c, row.Index, row.Operation, row.TargetRevision)
		}
		if query.RevisionHashFromControllerRevisionName(row.RunningRevision) == stable {
			onStable++
			if row.Phase != v1beta1.OMENativeInstanceReady && !stableDown {
				t.Errorf("tick %d: %s row %d on the stable revision reads %s, want Ready", last.Tick, c, row.Index, row.Phase)
			}
		} else if whole {
			t.Errorf("tick %d: %s row %d runs %q, want the stable revision %s", last.Tick, c, row.Index, row.RunningRevision, stable)
		}
	}
	var stablePods, otherPods, down int32
	for _, pod := range last.Pods[c] {
		if pod.Labels[query.LabelRevisionHash] != stable {
			otherPods++
			continue
		}
		stablePods++
		if !podreadiness.ReadyAndServing(pod) {
			down++
			if !stableDown {
				t.Errorf("tick %d: %s pod %s on the stable revision is not Ready and serving", last.Tick, c, pod.Name)
			}
		}
	}
	if stablePods != onStable {
		t.Errorf("tick %d: %s has %d pod(s) on the stable revision for %d row(s) on it", last.Tick, c, stablePods, onStable)
	}
	if !whole {
		return int(down)
	}
	if onStable != desired || otherPods != 0 {
		t.Errorf("tick %d: %s has %d of %d rows on the stable revision and %d pod(s) of another revision left", last.Tick, c, onStable, desired, otherPods)
	}
	wantReady := desired - down
	if ir.Status.Replicas != desired || ir.Status.ReadyReplicas != wantReady {
		t.Errorf("tick %d: %s reports %d replicas and %d ready, want %d replicas and %d ready", last.Tick, c, ir.Status.Replicas, ir.Status.ReadyReplicas, desired, wantReady)
	}
	return int(down)
}
