package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

// settledEndScenarios are the whole-service timelines held to the end
// state of a settled service: a push of one member or of both sides,
// under a group of any kind or under none, alone, beside a competing
// writer or pushed again; a scale of one side or both; a push under a
// partition; a canary that completed, or whose group was removed after
// its rollback; or a resync that changes nothing.
var settledEndScenarios = []string{
	"eight-engines-canary-every-status-write-refused-once-until-stable",
	"eight-engines-canary-status-write-refused-once-as-the-second-pause-ends",
	"no-group-engine-push-beside-decoder-and-router-every-status-write-refused-once",
	"no-group-engine-push-beside-decoder-and-router-status-write-refused-once",
	"no-group-settled-service-resync-writes-nothing",
	"canary-removed-after-a-rollback-releases-the-rollback-target",
	"engine-idle-rollback-ignored-then-two-step-canary-completes",
	"prefill-decode-idle-resume-rejected-then-two-step-canary-completes",
	"prefill-decode-idle-rollback-ignored-then-two-step-canary-completes",
	"prefill-decode-two-two-bluegreen-group-surge-one-at-a-time-beside-two-routers",
	"prefill-decode-two-two-pushed-together-with-no-group-beside-two-routers",
	"prefill-decode-two-two-rolling-group-surge-one-at-a-time-beside-two-routers",
	"prefill-decode-recreate-per-component-fast-decode-slow-prefill",
	"eight-engines-canary-breach-gate-one-recovers-under-the-limit",
	"eight-engines-canary-breach-gate-three-recovers-under-the-limit",
	"eight-engines-canary-breach-gate-two-recovers-under-the-limit",
	"eight-engines-canary-source-lost-gate-one-resumes",
	"eight-engines-canary-source-lost-gate-three-resumes",
	"eight-engines-canary-source-lost-gate-two-resumes",
	"eight-engines-canary-staging-full-capacity-at-zero-traffic-then-shifting-completes",
	"eight-engines-canary-stopped-at-the-ready-timeout-pushed-to-an-image-that-pulls-completes",
	"eight-engines-four-step-canary-from-a-policy-pushed-again-while-serving-its-first-step-retargets-and-completes",
	"eight-engines-four-step-canary-from-a-policy-pushed-again-while-staging-retargets-and-completes",
	"eight-engines-four-step-canary-pushed-again-while-serving-its-first-step-retargets-and-completes",
	"eight-engines-four-step-canary-pushed-again-while-staging-retargets-and-completes",
	"eight-engines-four-step-metric-gated-canary-pushed-again-while-serving-its-first-step-retargets-and-completes",
	"eight-engines-four-step-metric-gated-canary-pushed-again-while-staging-retargets-and-completes",
	"eight-engines-idle-service-rollback-is-refused-and-the-next-canary-completes",
	"eight-engines-manual-canary-half-then-full-promoted-and-completes",
	"eight-engines-manual-canary-promote-naming-the-stable-revision-is-left-in-place",
	"eight-engines-stall-rollback-canary-source-lost-gate-one-resumes",
	"eight-engines-stall-rollback-canary-source-lost-gate-three-resumes",
	"eight-engines-stall-rollback-canary-source-lost-gate-two-resumes",
	"eight-engines-three-step-manual-canary-promoted-twice-and-completes",
	"eight-engines-three-step-timed-canary-completes",
	"eight-engines-timed-canary-half-then-full-completes",
	"eight-engines-timed-canary-promoted-inside-its-wait-advances-at-once",
	"eight-prefill-eight-decode-canary-breach-gate-one-recovers-under-the-limit",
	"eight-prefill-eight-decode-canary-breach-gate-three-recovers-under-the-limit",
	"eight-prefill-eight-decode-canary-breach-gate-two-recovers-under-the-limit",
	"eight-prefill-eight-decode-canary-source-lost-gate-one-resumes",
	"eight-prefill-eight-decode-canary-source-lost-gate-three-resumes",
	"eight-prefill-eight-decode-canary-source-lost-gate-two-resumes",
	"eight-prefill-eight-decode-stall-rollback-canary-source-lost-gate-one-resumes",
	"eight-prefill-eight-decode-stall-rollback-canary-source-lost-gate-three-resumes",
	"eight-prefill-eight-decode-stall-rollback-canary-source-lost-gate-two-resumes",
	"eight-routed-engines-canary-breach-gate-one-recovers-under-the-limit",
	"eight-routed-engines-canary-breach-gate-three-recovers-under-the-limit",
	"eight-routed-engines-canary-breach-gate-two-recovers-under-the-limit",
	"eight-routed-engines-canary-source-lost-gate-one-resumes",
	"eight-routed-engines-canary-source-lost-gate-three-resumes",
	"eight-routed-engines-canary-source-lost-gate-two-resumes",
	"eight-routed-engines-stall-rollback-canary-source-lost-gate-one-resumes",
	"eight-routed-engines-stall-rollback-canary-source-lost-gate-three-resumes",
	"eight-routed-engines-stall-rollback-canary-source-lost-gate-two-resumes",
	"prefill-decode-four-four-behind-two-routers-manual-canary-promoted-and-completes",
	"prefill-decode-four-four-behind-two-routers-timed-canary-leaves-the-routers-idle",
	"prefill-decode-four-two-timed-canary-engine-scaled-up-while-serving-keeps-the-step",
	"prefill-decode-router-eight-eight-two-canary-analysis-step-passes-and-completes",
	"prefill-decode-router-eight-eight-two-decoder-only-push-walks-the-unit-canary",
	"prefill-decode-router-eight-eight-two-engine-only-push-walks-the-unit-canary",
	"prefill-decode-router-eight-eight-two-four-step-canary-pushed-again-while-serving-its-first-step-retargets-and-completes",
	"prefill-decode-router-eight-eight-two-four-step-canary-pushed-again-while-staging-retargets-and-completes",
	"prefill-decode-router-eight-eight-two-four-step-metric-gated-canary-pushed-again-while-serving-its-first-step-retargets-and-completes",
	"prefill-decode-router-eight-eight-two-four-step-metric-gated-canary-pushed-again-while-staging-retargets-and-completes",
	"prefill-decode-router-eight-eight-two-manual-canary-half-then-full-promoted-and-completes",
	"prefill-decode-router-eight-eight-two-three-step-canary-analysis-gates-pass-and-completes",
	"prefill-decode-router-eight-eight-two-three-step-timed-canary-completes",
	"prefill-decode-router-eight-eight-two-timed-canary-half-then-full-completes",
	"prefill-decode-router-eight-eight-two-timed-canary-paused-past-its-wait-advances-when-the-pause-is-removed",
	"prefill-decode-router-two-two-two-decoder-canary-pushed-again-while-serving-retargets-and-completes",
	"prefill-decode-two-two-completed-canary-decoder-scaled-up-grows-on-the-promoted-revision",
	"prefill-decode-two-two-decoder-scaled-up-while-idle-starts-the-canary-on-the-new-fleet",
	"prefill-decode-two-two-three-step-timed-canary-decoder-scaled-up-at-the-pre-step-hold-keeps-the-hold",
	"prefill-decode-two-two-timed-canary-decoder-scaled-up-during-the-drain-window-releases-at-the-new-count",
	"prefill-decode-two-two-timed-canary-decoder-scaled-up-while-serving-keeps-the-step",
	"prefill-decode-two-two-timed-canary-pushed-again-while-rolling-back-re-enters-both-members",
	"router-pushed-after-the-engine-canary-settled-leaves-the-engine-unit-idle",
	"six-engines-behind-two-routers-timed-canary-leaves-the-routers-idle",
	"sixteen-engines-three-step-canary-analysis-gates-pass-and-completes",
	"twelve-engines-canary-analysis-step-passes-and-completes",
	"twelve-engines-canary-analysis-step-then-a-timed-step-completes",
	"twelve-engines-canary-one-failing-check-under-a-wide-limit-recovers-and-the-step-advances",
	"twelve-engines-canary-promoted-past-failing-checks-below-the-limit-advances",
	"twelve-engines-canary-staging-full-capacity-ahead-of-a-metric-gate-at-zero-traffic-completes",
	"twelve-engines-canary-whose-only-step-is-metric-gated-at-full-traffic-passes-and-completes",
	"two-canary-groups-engine-and-decoder-pushed-leave-the-router-group-idle",
	"two-canary-groups-router-pushed-leaves-the-engine-group-idle",
	"two-engines-canary-breach-gate-two-recovers-under-the-limit",
	"two-engines-canary-source-lost-gate-two-resumes",
	"two-engines-completed-canary-group-removed-changes-nothing",
	"two-engines-completed-canary-leaves-no-run-to-lose",
	"two-engines-completed-canary-paused-and-unpaused-stays-stable",
	"two-engines-completed-canary-plan-reread-opens-no-run",
	"two-engines-completed-canary-promote-is-left-in-place",
	"two-engines-completed-canary-pushed-again-opens-a-new-run-and-completes",
	"two-engines-completed-canary-resume-is-consumed-without-a-re-entry",
	"two-engines-completed-canary-rollback-is-refused-without-a-drain",
	"two-engines-completed-canary-scaled-up-grows-on-the-promoted-revision",
	"two-engines-group-removed-while-idle-makes-the-next-push-a-plain-rollout",
	"two-engines-idle-service-resume-naming-no-canary-is-refused",
	"two-engines-manual-canary-from-a-policy-promoted-while-staging-advances-as-soon-as-its-capacity-stands",
	"two-engines-manual-canary-group-removed-while-rolling-back-finishes-the-drain-then-the-spec-revision-rolls-out",
	"two-engines-manual-canary-promoted-while-staging-advances-as-soon-as-its-capacity-stands",
	"two-engines-rolled-back-canary-from-a-policy-resumed-re-enters-and-completes",
	"two-engines-rolled-back-canary-pushed-again-opens-a-new-run-and-completes",
	"two-engines-rolled-back-canary-resumed-re-enters-and-completes",
	"two-engines-scaled-to-four-while-idle-start-the-canary-on-the-new-fleet",
	"two-engines-three-step-timed-canary-group-removed-at-the-pre-step-hold-keeps-the-hold-until-a-promote",
	"two-engines-three-step-timed-canary-paused-at-the-pre-step-hold-keeps-the-hold-until-a-promote",
	"two-engines-three-step-timed-canary-plan-edited-at-the-pre-step-hold-keeps-the-recorded-plan",
	"two-engines-three-step-timed-canary-plan-reread-again-at-the-pre-step-hold-keeps-the-hold",
	"two-engines-three-step-timed-canary-plan-reread-that-raises-exposure-holds-until-a-promote",
	"two-engines-three-step-timed-canary-pushed-again-at-the-pre-step-hold-retargets-and-completes",
	"two-engines-three-step-timed-canary-resume-at-the-pre-step-hold-is-consumed-and-the-hold-stays",
	"two-engines-three-step-timed-canary-run-lost-at-the-pre-step-hold-is-taken-over-and-the-hold-stays",
	"two-engines-three-step-timed-canary-scaled-up-at-the-pre-step-hold-keeps-the-hold",
	"two-engines-timed-canary-from-a-policy-paused-while-staging-holds-at-the-capacity-gate",
	"two-engines-timed-canary-group-removed-during-the-drain-window-finishes-and-completes",
	"two-engines-timed-canary-group-removed-while-serving-keeps-stepping-on-the-recorded-plan",
	"two-engines-timed-canary-group-removed-while-staging-keeps-stepping-on-the-recorded-plan",
	"two-engines-timed-canary-paused-during-the-drain-window-releases-after-the-pause-is-removed",
	"two-engines-timed-canary-paused-while-staging-holds-at-the-capacity-gate",
	"two-engines-timed-canary-plan-edited-during-the-drain-window-keeps-the-recorded-plan",
	"two-engines-timed-canary-plan-edited-while-idle-is-recorded-by-the-next-run",
	"two-engines-timed-canary-plan-edited-while-serving-keeps-the-recorded-plan",
	"two-engines-timed-canary-plan-edited-while-staging-keeps-the-recorded-plan",
	"two-engines-timed-canary-plan-reread-with-nothing-changed-during-the-drain-window-keeps-full-traffic",
	"two-engines-timed-canary-plan-reread-with-nothing-changed-while-serving-keeps-the-step",
	"two-engines-timed-canary-plan-reread-with-nothing-changed-while-staging-keeps-the-step",
	"two-engines-timed-canary-promoted-during-the-drain-window-releases-when-the-window-elapses",
	"two-engines-timed-canary-pushed-again-during-the-drain-window-retargets-and-completes",
	"two-engines-timed-canary-pushed-again-while-rolling-back-re-enters-toward-the-new-target",
	"two-engines-timed-canary-pushed-again-while-staging-retargets-and-completes",
	"two-engines-timed-canary-pushed-under-a-pause-starts-when-the-pause-is-removed",
	"two-engines-timed-canary-pushed-with-a-plan-reread-on-the-service-consumes-it-at-the-open",
	"two-engines-timed-canary-pushed-with-a-stale-promote-on-the-service-waits-out-its-first-step",
	"two-engines-timed-canary-resume-during-the-drain-window-is-consumed-without-effect",
	"two-engines-timed-canary-resume-while-serving-is-consumed-without-effect",
	"two-engines-timed-canary-resume-while-staging-is-consumed-without-effect",
	"two-engines-timed-canary-run-lost-during-the-drain-window-is-taken-over-in-place",
	"two-engines-timed-canary-run-lost-while-serving-is-taken-over-in-place",
	"two-engines-timed-canary-run-lost-while-staging-is-taken-over-in-place",
	"two-engines-timed-canary-scaled-down-to-one-while-serving-recomputes-the-step",
	"two-engines-timed-canary-scaled-down-to-one-while-staging-recomputes-the-step",
	"two-engines-timed-canary-scaled-up-to-four-during-the-drain-window-releases-at-the-new-count",
	"two-engines-timed-canary-scaled-up-to-four-while-serving-keeps-the-step-and-its-weight",
	"two-engines-timed-canary-scaled-up-to-four-while-staging-recomputes-the-step",
	"two-engines-timed-canary-whose-final-step-is-timed-holds-then-completes",
	"two-engines-timed-canary-with-a-drain-window-releases-when-the-window-elapses",
	"two-prefill-two-decode-canary-breach-gate-two-recovers-under-the-limit",
	"two-prefill-two-decode-canary-source-lost-gate-two-resumes",
	"two-routed-engines-canary-breach-gate-two-recovers-under-the-limit",
	"two-routed-engines-canary-source-lost-gate-two-resumes",
	// The engine scaled on a settled service: under a rollingUpdate group
	// with the decoder, whose group stays Idle since a scale rolls nothing;
	// and beside a sibling whose Instance is broken, which the scale does
	// not take and which recovers on its own.
	"engine-four-behind-two-routers-router-instance-zero-failed-engine-scaled-down-to-three",
	"engine-four-behind-two-routers-router-instance-zero-failed-engine-scaled-up-to-five",
	"engine-two-behind-two-routers-router-instance-zero-failed-engine-scaled-down-to-one",
	"engine-two-behind-two-routers-router-instance-zero-failed-engine-scaled-up-to-three",
	"prefill-decode-four-four-no-group-decoder-instance-zero-failed-engine-scaled-down-to-three",
	"prefill-decode-four-four-no-group-decoder-instance-zero-failed-engine-scaled-up-to-five",
	"prefill-decode-four-four-rolling-engine-scaled-down-to-one",
	"prefill-decode-four-four-rolling-engine-scaled-down-to-three",
	"prefill-decode-four-four-rolling-engine-scaled-down-to-two",
	"prefill-decode-four-four-rolling-engine-scaled-up-to-five",
	"prefill-decode-two-two-no-group-decoder-instance-zero-failed-engine-scaled-down-to-one",
	"prefill-decode-two-two-no-group-decoder-instance-zero-failed-engine-scaled-up-to-three",
	"prefill-decode-two-two-rolling-engine-scaled-down-to-one",
	"prefill-decode-two-two-rolling-engine-scaled-up-to-three",
}

// TestServiceSettlesAtItsEnd replays each scenario with the observer on,
// holds the trace to its golden, and holds the last tick to the end state
// an operator expects of a settled service: no run open; every member's
// replica with its spec's count of rows, each Ready with no operation and
// no target, on the member's update revision, except the Instances a
// partition holds, which keep theirs, on one revision; the replica's
// current revision promoted to its update revision where nothing is held; the counters
// agreeing with the rows; every pod Ready and serving and labelled with
// the revision its row runs; and every group Idle, or Staged while a
// partition holds part of a member.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of settledEndScenarios, dealt out by position. Every run builds the list
// in the same order, so the n parts together replay every row once.
func TestServiceSettlesAtItsEnd(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	shard := scenarioShard(t)
	for i, name := range settledEndScenarios {
		if !shard.Owns(i) {
			continue
		}
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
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
				t.Fatalf("the probe changed the trace of %s", name)
			}
			perInstance := map[v1beta1.ComponentType]int32{}
			for comp, cs := range tc.scenario.Initial.Service.Components {
				perInstance[v1beta1.ComponentType(comp)] = 1 + cs.Workers
			}
			checkServiceSettled(t, last, perInstance)
		})
	}
}

// checkServiceSettled reads the last tick. perInstance is the pods each
// Instance of a member runs: one, plus the workers its scenario declares.
func checkServiceSettled(t *testing.T, last replay.TickView, perInstance map[v1beta1.ComponentType]int32) {
	t.Helper()
	if last.Service.Status.Rollout != nil && last.Service.Status.Rollout.ActiveRun != nil {
		t.Errorf("tick %d: a run is still open: %+v", last.Tick, last.Service.Status.Rollout.ActiveRun)
	}
	partitioned := false
	for _, c := range sortedComponents(last) {
		partitioned = checkMemberSettled(t, last, c, perInstance[c]) || partitioned
	}
	if last.Service.Status.RolloutCoordination != nil {
		for i, group := range last.Service.Status.RolloutCoordination.Groups {
			if group.Phase == v1beta1.CoordinationPhaseIdle || (partitioned && group.Phase == v1beta1.CoordinationPhaseStaged) {
				continue
			}
			t.Errorf("tick %d: group %d reads %s at the end, want Idle", last.Tick, i, group.Phase)
		}
	}
}

// A settled component has a full set of serving pods for each instance's running revision.
// The result reports whether a partition kept any instance on an earlier revision.
func checkMemberSettled(t *testing.T, last replay.TickView, c v1beta1.ComponentType, podsEach int32) bool {
	t.Helper()
	ir := last.Replicas[c]
	if ir.Spec.Replicas == nil {
		t.Errorf("tick %d: the %s replica names no count", last.Tick, c)
		return false
	}
	desired := *ir.Spec.Replicas
	update := ir.Status.UpdateRevision
	if update == "" {
		t.Errorf("tick %d: the %s replica names no update revision", last.Tick, c)
		return false
	}
	held, keptRevision := checkSettledRows(t, last, c, ir, desired, update)
	podsEach = max(1, podsEach)
	if width := servicePodCount(last, c); desired > 0 && width != podsEach {
		t.Errorf("tick %d: the %s service requests %d pods per Instance, the walk expects %d", last.Tick, c, width, podsEach)
	}
	keptWidth := podsEach
	if held > 0 {
		if workers, ok := revision.WorkerSizeFromRevision(revisionNamed(last, ir.Namespace, keptRevision)); ok {
			keptWidth = 1 + workers
		}
	}
	checkSettledPods(t, last, c, update, (desired-held)*podsEach, held*keptWidth)
	if podsEach > 1 || keptWidth > 1 {
		checkSettledGangPods(t, last, c, podsEach, keptWidth)
	}
	// A gang with one width everywhere has one leader and each worker
	// ordinal on every row's revision. Rows held at another width are
	// checked against their own revision below.
	if podsEach > 1 && keptWidth == podsEach {
		checkSettledGangMembers(t, last, c, publishedStartRows(t, ir), podsEach-1)
	}
	if err := settledPods(last, c, publishedStartRows(t, ir)); err != nil {
		t.Errorf("tick %d: %s: %v", last.Tick, c, err)
	}
	return held > 0
}

// checkSettledRows reads one member's published rows: the count, each
// row Ready with no operation and no target, the rows a partition holds,
// the promoted revision and the counters.
func checkSettledRows(t *testing.T, last replay.TickView, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica, desired int32, update string) (int32, string) {
	t.Helper()
	rows := publishedStartRows(t, ir)
	if int32(len(rows)) != desired {
		t.Errorf("tick %d: the %s replica publishes %d rows for a count of %d", last.Tick, c, len(rows), desired)
	}
	// The rows a partition holds keep their revision; a partition the
	// projection still writes once every row is promoted holds nothing.
	var onUpdate, held int32
	var keptRevision string
	keptOn := map[string]bool{}
	for _, row := range rows {
		switch {
		case row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil:
			t.Errorf("tick %d: %s row %d reads phase=%s op=%+v, want Ready with no operation", last.Tick, c, row.Index, row.Phase, row.Operation)
		case row.TargetRevision != "":
			t.Errorf("tick %d: %s row %d still targets %q", last.Tick, c, row.Index, row.TargetRevision)
		}
		if row.RunningRevision == update {
			onUpdate++
		} else {
			held++
			keptOn[row.RunningRevision] = true
			keptRevision = row.RunningRevision
		}
	}
	if partition := irprojector.IRPartition(ir); held > partition || len(keptOn) > 1 {
		t.Errorf("tick %d: %s keeps %d row(s) off the update revision on %d revision(s) under a partition of %d, want at most the partition's on one",
			last.Tick, c, held, len(keptOn), partition)
	}
	if held == 0 && ir.Status.CurrentRevision != update {
		t.Errorf("tick %d: the %s replica reads current=%s update=%s, want the update revision promoted", last.Tick, c, ir.Status.CurrentRevision, update)
	}
	if ir.Status.Replicas != desired || ir.Status.ReadyReplicas != desired || ir.Status.UpdatedReplicas != desired-held {
		t.Errorf("tick %d: the %s replica counts replicas=%d ready=%d updated=%d, want %d, %d and %d",
			last.Tick, c, ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.UpdatedReplicas, desired, desired, desired-held)
	}
	return held, keptRevision
}

// checkSettledPods reads one member's pods on the last tick: every pod
// Ready and serving, the pods of a gang on the update revision except
// the rows a partition holds.
func checkSettledPods(t *testing.T, last replay.TickView, c v1beta1.ComponentType, update string, wantUpdated, wantKept int32) {
	t.Helper()
	var podsOnUpdate, podsKept int32
	hash := query.RevisionHashFromControllerRevisionName(update)
	for _, pod := range last.Pods[c] {
		if !podreadiness.ReadyAndServing(pod) {
			t.Errorf("tick %d: %s pod %s is not Ready and serving", last.Tick, c, pod.Name)
		}
		if pod.Labels[query.LabelRevisionHash] == hash {
			podsOnUpdate++
		} else {
			podsKept++
		}
	}
	if podsOnUpdate != wantUpdated || podsKept != wantKept {
		t.Errorf("tick %d: %s pods: %d on the update revision and %d on another, want %d and %d", last.Tick, c, podsOnUpdate, podsKept, wantUpdated, wantKept)
	}
}

// Each row needs exactly the runners its revision declares, all serving that revision.
func settledPods(view replay.TickView, c v1beta1.ComponentType, rows []v1beta1.OMENativeInstanceStatus) error {
	pods := view.Pods[c]
	byIndex := query.BucketPodsByInstanceIdx(pods)
	accounted := 0
	for _, row := range rows {
		group := byIndex[row.Index]
		runners := settledRunners(view, c, row.RunningRevision)
		var want int
		for _, r := range runners {
			want += int(r.Size)
		}
		if len(group) != want || !returnHasMembers(group, runners) {
			return fmt.Errorf("instance %d has %d pods, want %d in the declared runner roles", row.Index, len(group), want)
		}
		hash := query.RevisionHashFromControllerRevisionName(row.RunningRevision)
		for _, pod := range group {
			if pod.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(pod) || pod.Labels[query.LabelRevisionHash] != hash {
				return fmt.Errorf("pod %s must be live and serving revision %s", pod.Name, hash)
			}
		}
		accounted += len(group)
		delete(byIndex, row.Index)
	}
	if accounted != len(pods) {
		return fmt.Errorf("%d pods belong to the settled instances, found %d", accounted, len(pods))
	}
	return nil
}

// A partition can keep a gang on a revision with a different worker count.
func settledRunners(view replay.TickView, c v1beta1.ComponentType, running string) []v1beta1.Runner {
	runners := view.Replicas[c].Spec.Runners
	worker := slices.IndexFunc(runners, func(r v1beta1.Runner) bool { return r.Name == v1beta1.RunnerNameWorker })
	if worker == -1 {
		return runners
	}
	for _, cr := range view.Revisions {
		if cr.Name != running {
			continue
		}
		if workers, known := revision.WorkerSizeFromRevision(cr); known {
			runners = slices.Clone(runners)
			runners[worker].Size = workers
		}
		break
	}
	return runners
}

func TestSettledServiceRequiresEachRunner(t *testing.T) {
	const single = "no-group-settled-service-resync-writes-nothing"
	const gangs = "gen-runtime-edits-two-gangs-in-place-stand-still-after-a-refused-edit"
	for _, tc := range []struct {
		name, walk string
		change     func([]*corev1.Pod) []*corev1.Pod
	}{
		{"extra pod for each single engine", single, func(pods []*corev1.Pod) []*corev1.Pod {
			for _, pod := range pods {
				extra := pod.DeepCopy()
				extra.Name += "-extra"
				extra.UID += "-extra"
				pods = append(pods, extra)
			}
			return pods
		}},
		{"missing worker in each gang", gangs, func(pods []*corev1.Pod) []*corev1.Pod {
			return slices.DeleteFunc(pods, func(p *corev1.Pod) bool {
				return p.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker)
			})
		}},
		{"second leader in the worker's place", gangs, func(pods []*corev1.Pod) []*corev1.Pod {
			for _, p := range pods {
				p.Labels[query.LabelRunner] = string(v1beta1.RunnerNameLeader)
			}
			return pods
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const engine = v1beta1.EngineComponent
			var last replay.TickView
			observeWalk(t, tc.walk, func(v replay.TickView) { last = v })
			rows, err := lossRows(last.Replicas[engine])
			if err != nil {
				t.Fatal(err)
			}
			if err := settledPods(last, engine, rows); err != nil {
				t.Fatal(err)
			}
			last.Pods[engine] = tc.change(last.Pods[engine])
			if err := settledPods(last, engine, rows); err == nil {
				t.Error("the incomplete or extra set of pods passed")
			}
		})
	}
}

// Each settled gang has one leader and every expected worker on its row's revision.
func checkSettledGangMembers(t *testing.T, view replay.TickView, component v1beta1.ComponentType, rows []v1beta1.OMENativeInstanceStatus, workers int32) {
	t.Helper()
	type slot struct {
		index   int32
		runner  string
		ordinal int32
	}
	want := map[slot]string{}
	for _, row := range rows {
		hash := query.RevisionHashFromControllerRevisionName(row.RunningRevision)
		want[slot{row.Index, string(v1beta1.RunnerNameLeader), 0}] = hash
		for ordinal := int32(0); ordinal < workers; ordinal++ {
			want[slot{row.Index, string(v1beta1.RunnerNameWorker), ordinal}] = hash
		}
	}
	for _, pod := range view.Pods[component] {
		index, ok := query.InstanceIdxFromLabels(pod)
		ordinal, named := query.PodOrdinalFromLabels(pod)
		key := slot{index, pod.Labels[query.LabelRunner], ordinal}
		if !ok || !named || want[key] != pod.Labels[query.LabelRevisionHash] || want[key] == "" {
			t.Errorf("tick %d: %s pod %s has unexpected gang member or revision %+v", view.Tick, component, pod.Name, key)
		}
		delete(want, key)
	}
	for key := range want {
		t.Errorf("tick %d: %s has no pod for %+v", view.Tick, component, key)
	}
}

// sortedComponents lists the members the view publishes, in name order.
func sortedComponents(view replay.TickView) []v1beta1.ComponentType {
	out := make([]v1beta1.ComponentType, 0, len(view.Replicas))
	for c, ir := range view.Replicas {
		if ir != nil {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Each settled row has its own full gang on the version it reports.
func checkSettledGangPods(t *testing.T, view replay.TickView, component v1beta1.ComponentType, width, keptWidth int32) {
	t.Helper()
	pods := query.BucketPodsByInstanceIdx(view.Pods[component])
	ir := view.Replicas[component]
	for _, row := range publishedStartRows(t, ir) {
		want := width
		if row.RunningRevision != ir.Status.UpdateRevision {
			want = keptWidth
		}
		gang := pods[row.Index]
		if int32(len(gang)) != want {
			t.Errorf("tick %d: %s gang %d has %d pods, want %d", view.Tick, component, row.Index, len(gang), want)
		}
		for _, pod := range gang {
			if pod.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(row.RunningRevision) {
				t.Errorf("tick %d: pod %s does not run gang %d's revision %s", view.Tick, pod.Name, row.Index, row.RunningRevision)
			}
		}
	}
}

// A partition can leave two engine instances on an earlier version with fewer workers.
func TestSettledServiceCountsEachGangsRunningVersion(t *testing.T) {
	const engine = v1beta1.EngineComponent
	var view replay.TickView
	observeWalk(t, "prefill-decode-rolling-surge-partition-holds-two-prefill", func(v replay.TickView) { view = v })
	workerCount := 3
	view.Service.Spec.Engine.Leader = &v1beta1.LeaderSpec{}
	view.Service.Spec.Engine.Worker = &v1beta1.WorkerSpec{Size: &workerCount}
	ir := view.Replicas[engine]
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1},
		{Name: v1beta1.RunnerNameWorker, Size: int32(workerCount)},
	}
	for _, cr := range view.Revisions {
		if cr.Name == ir.Status.CurrentRevision {
			if cr.Annotations == nil {
				cr.Annotations = make(map[string]string)
			}
			cr.Annotations[query.AnnotationWorkerSize] = "1"
		}
	}
	earlier := query.RevisionHashFromControllerRevisionName(ir.Status.CurrentRevision)
	var gangs []*corev1.Pod
	for _, pod := range view.Pods[engine] {
		workers := workerCount
		if pod.Labels[query.LabelRevisionHash] == earlier {
			workers = 1
		}
		gangs = append(gangs, settledGangForPod(pod, workers)...)
	}
	view.Pods[engine] = gangs
	checkServiceSettled(t, view, map[v1beta1.ComponentType]int32{engine: int32(1 + workerCount), v1beta1.DecoderComponent: 1})
}

func settledGangForPod(pod *corev1.Pod, workers int) []*corev1.Pod {
	leader := pod.DeepCopy()
	leader.Labels[query.LabelRunner] = string(v1beta1.RunnerNameLeader)
	leader.Labels[query.LabelPodOrdinal] = "0"
	gang := []*corev1.Pod{leader}
	for i := range workers {
		worker := pod.DeepCopy()
		ordinal := strconv.Itoa(i)
		worker.Labels[query.LabelRunner] = string(v1beta1.RunnerNameWorker)
		worker.Labels[query.LabelPodOrdinal] = ordinal
		worker.Name += "-worker-" + ordinal
		worker.UID = types.UID(worker.Name)
		gang = append(gang, worker)
	}
	return gang
}

func TestSettledServiceReadsColumnarGangRows(t *testing.T) {
	const engine = v1beta1.EngineComponent
	const walk = "two-engine-gangs-recreate-to-surge-at-first-new-pod-after-a-runner-that-exits-once-after-ready-annotation-push"
	var last replay.TickView
	observeWalk(t, walk, func(view replay.TickView) { last = view })
	ir := last.Replicas[engine]
	forms, err := irstatus.SelectCandidate(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		t.Fatal(err)
	}
	if forms.ColumnarV2 == nil {
		t.Fatalf("cannot store the settled rows in columns: %s", forms.IneligibleReason)
	}
	ir.Status = *forms.ColumnarV2.Status
	checkServiceSettled(t, last, map[v1beta1.ComponentType]int32{engine: 2})
}
