package replay_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podimage"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The two engines on version 1 become eligible when engine 3 can retry.
// That gives the group a healthy peer and a replacement to choose between on the same pass.
func stoppedScaleUpWithPeersHeldUntilRetry(t *testing.T, ticks int) *replay.Scenario {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("scenarios", stoppedScaleUp+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := replay.Parse(data, vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	scenario.Initial.Spec.Partition = ptr.To(int32(2))
	scenario.Timeline = scenario.Timeline[:ticks]
	due := &scenario.Timeline[9]
	due.Events = append(due.Events, replay.TimelineEvent{ID: "spec.partition", Args: replay.EventArgs{To: ptr.To(int32(0))}})
	return scenario
}

func TestGroupBudgetLetsOneHealthyPeerDrainDuringTheFirstRebuild(t *testing.T) {
	scenario := stoppedScaleUpWithPeersHeldUntilRetry(t, 12)
	scenario.Initial.Config.GroupMaxUnavailable = "1"
	var drains []int
	_, err := replay.Run(t.Context(), scenario, replay.Options{Observer: func(view replay.TickView) {
		for _, row := range view.Commits {
			if row.Index < 3 && row.Outcome == replay.PreconditionOK && row.Before != nil && row.Before.Phase == workloadtypes.InstancePhaseReady &&
				row.After != nil && row.After.Operation != nil && row.After.Operation.Type == workloadtypes.InstanceOperationUpdate &&
				row.After.Operation.Step == workloadtypes.UpdateStepDrain {
				drains = append(drains, view.Tick)
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(drains) != 1 || drains[0] < 10 || drains[0] > 11 {
		t.Fatalf("expected one healthy peer to drain as the fourth engine starts, got ticks %v", drains)
	}
}

func TestGroupWithOneOutageKeepsTheRetryForTheReplacement(t *testing.T) {
	scenario := stoppedScaleUpWithPeersHeldUntilRetry(t, 11)
	scenario.Initial.Config.GroupMaxUnavailable = "1"
	due := &scenario.Timeline[9]
	due.Events = append(due.Events, replay.TimelineEvent{ID: "spec.strategy", Args: replay.EventArgs{MaxUnavailable: "2"}})
	var retry, next replay.TickView
	_, err := replay.Run(t.Context(), scenario, replay.Options{Observer: func(view replay.TickView) {
		switch view.Tick {
		case 10:
			retry = view
		case 11:
			next = view
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(retry.Commits) != 1 || len(retry.RetryCommits) != 1 || retry.Commits[0].Index != 3 ||
		retry.Commits[0].Batch != retry.RetryCommits[0].Batch || retry.Commits[0].Outcome != replay.PreconditionOK {
		t.Fatalf("engine 3 must start its replacement and claim its retry together, got %+v and %+v", retry.Commits, retry.RetryCommits)
	}
	if len(next.Commits) != 1 || next.Commits[0].Index != 0 || next.Commits[0].Outcome != replay.PreconditionOK ||
		next.Commits[0].After == nil || next.Commits[0].After.Operation == nil || next.Commits[0].After.Operation.Step != workloadtypes.UpdateStepDrain {
		t.Fatalf("engine 0 must start draining on the next pass, got %+v", next.Commits)
	}
}

// rollBudget is what one scenario's golden shows on every tick: the most
// Instances' worth of live pods the Component ever runs, and the fewest
// Instances serving in a routed rotation once every Instance has served.
// An Instance serves when a pod of it is Ready, serving and published by
// a routed Service; a gang's workers are never published, so its leader
// speaks for it. A minimum of zero records a golden in which the whole
// set is out of rotation at some point, as a recreate of every Instance
// at once leaves it.
type rollBudget struct {
	name    string
	ceiling int32
	minimum int32
}

// rollBudgetScenarios are the scenarios whose goldens the ceiling and the
// serving minimum are read off. The numbers are the golden's own,
// tightened to what it shows.
var rollBudgetScenarios = []rollBudget{
	// The replacement gang is never published in a routed rotation, so
	// the golden shows no serving minimum.
	{"surgedrain-gang-complete", 2, 0},
	// The competing-writer walks whose header claims a ceiling at the count:
	// a scale down and a resync that changes nothing.
	{"four-instances-scaled-down-to-three-every-status-write-refused-once", 4, 3},
	{"four-instances-settled-resync-writes-nothing", 4, 4},
	{"two-gangs-scaled-down-to-one-every-status-write-refused-once", 2, 1},
	{"two-gangs-settled-resync-writes-nothing", 2, 2},
	// The budget-edit walks: the ceiling is the count plus the wider of the
	// surge budgets before and after the edit; the serving minimum is the
	// count less the most Instances a drain-first roll had out at once,
	// which under a group's fill is the fill plus the attempts open at the
	// edit for one batch.
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-as-the-push-lands", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", 16, 12},
	{"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", 16, 12},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-first-new-pod", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", 16, 12},
	{"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", 16, 12},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-first-drain", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-drain", 16, 12},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-as-the-push-lands", 20, 16},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-as-the-push-lands", 16, 12},
	{"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands", 16, 12},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod", 20, 16},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", 16, 12},
	{"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", 16, 12},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-first-drain", 20, 16},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-drain", 16, 12},
	{"sixteen-surge-max-surge-two-to-one-as-the-push-lands", 18, 16},
	{"sixteen-recreate-max-unavailable-two-to-one-as-the-push-lands", 16, 14},
	{"sixteen-in-place-max-unavailable-two-to-one-as-the-push-lands", 16, 14},
	{"sixteen-surge-max-surge-two-to-one-at-the-first-new-pod", 18, 16},
	{"sixteen-recreate-max-unavailable-two-to-one-at-the-first-new-pod", 16, 14},
	{"sixteen-in-place-max-unavailable-two-to-one-at-the-first-new-pod", 16, 14},
	{"sixteen-surge-max-surge-two-to-one-at-the-first-drain", 18, 16},
	{"sixteen-recreate-max-unavailable-two-to-one-at-the-first-drain", 16, 14},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-as-the-push-lands", 22, 16},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 16, 10},
	{"sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 16, 10},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-at-the-first-new-pod", 22, 16},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-new-pod", 16, 10},
	{"sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-new-pod", 16, 10},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-at-the-first-drain", 22, 16},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-drain", 16, 10},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-last-batch", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-last-batch", 16, 12},
	{"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-last-batch", 16, 12},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-last-batch", 20, 16},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-last-batch", 16, 12},
	{"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-last-batch", 16, 12},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up", 16, 12},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", 20, 16},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-first-canary-step-comes-up", 16, 12},
	{"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", 22, 16},
	{"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up", 16, 10},
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves", 16, 12},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves", 20, 16},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves", 16, 12},
	{"sixteen-surge-max-surge-two-to-one-while-the-second-canary-step-serves", 18, 16},
	{"sixteen-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves", 16, 14},
	{"sixteen-surge-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", 17, 16},
	{"sixteen-surge-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", 17, 16},
	{"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-as-the-push-lands", 33, 24},
	{"twenty-four-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod", 30, 24},
	{"twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 24, 15},
	{"twenty-four-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", 24, 18},
	{"twenty-four-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 24, 15},
	{"twenty-four-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", 24, 18},
	{"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-as-the-push-lands", 24, 18},
	{"grouped-sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 16, 10},
	{"grouped-sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod", 16, 12},
	{"grouped-sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 16, 10},
	{"grouped-sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod", 16, 12},
	// The same edits made while the pushed revision is held: the failed first
	// batch stands beside the sources under surge, out of service under recreate.
	{"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-revision-is-held", 20, 16},
	{"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-revision-is-held", 20, 16},
	{"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-revision-is-held", 16, 12},
	{"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-revision-is-held", 16, 12},
	{"grouped-twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands", 24, 15},
	// The plain four-Instance walks at a drain budget of one: never over the
	// count, one Instance out of service at a time.
	{"four-instances-plain-push-recreate-one-at-a-time", 4, 3},
	{"four-instances-plain-push-in-place-one-at-a-time", 4, 3},
	// The pushes that raise a resource request and change nothing else: a surge
	// peaks one over the count and never serves fewer than the count; a
	// rebuild, drain first or under InPlaceIfPossible, never goes over the
	// count and has one Instance out of service at a time.
	{"four-instances-cpu-request-edit-recreate-one-at-a-time", 4, 3},
	{"four-instances-cpu-request-edit-under-in-place-rebuilds-one-at-a-time", 4, 3},
	{"four-instances-memory-request-edit-surge-one-at-a-time", 5, 4},
	{"four-instances-memory-request-edit-under-in-place-rebuilds-one-at-a-time", 4, 3},
	{"six-instances-cpu-request-edit-surge-one-at-a-time", 7, 6},
	{"six-instances-memory-request-edit-recreate-one-at-a-time", 6, 5},
	{"two-instances-cpu-request-edit-surge-one-at-a-time", 3, 2},
	{"two-instances-memory-request-edit-recreate-one-at-a-time", 2, 1},
	{"two-instances-memory-request-edit-surge-one-at-a-time", 3, 2},
	{"one-engine-recreate-a-larger-memory-request", 1, 0},
	// Six Instances rolled in place two at a time with the manager restarted
	// mid-roll: never over the count, and four serve at every tick whichever
	// manager makes the pass.
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-as-the-first-two-leave-rotation", 6, 4},
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-between-the-transition-record-and-the-patch", 6, 4},
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-once-the-first-two-are-patched", 6, 4},
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-at-the-first-new-pod", 6, 4},
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-twice-as-the-first-two-leave-rotation", 6, 4},
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-with-a-pod-read-one-tick-behind", 6, 4},
	{"six-instances-in-place-two-at-a-time-the-manager-restarted-and-its-first-start-refused", 6, 4},
	// A move beside a push under recreate or in-place: the move's replacement
	// is the one Instance over the count, and the roll takes one Instance out
	// of service at a time (a whole gang under the gang shapes). The surge
	// shapes are held by the lane's ceiling and minimum invariants instead.
	{"four-instances-in-place-one-at-a-time-move-requested-as-the-push-lands", 5, 3},
	{"four-instances-in-place-one-at-a-time-move-requested-at-the-first-new-pod", 5, 3},
	{"four-instances-in-place-one-at-a-time-move-requested-at-the-last-old-instance", 5, 3},
	{"four-instances-in-place-one-at-a-time-pushed-as-the-move-drains-its-source", 5, 3},
	{"four-instances-in-place-one-at-a-time-pushed-as-the-move-is-accepted", 5, 3},
	{"four-instances-in-place-one-at-a-time-pushed-as-the-move-replacement-starts", 5, 3},
	{"four-instances-recreate-one-at-a-time-move-requested-as-the-push-lands", 5, 3},
	{"four-instances-recreate-one-at-a-time-move-requested-at-the-first-new-pod", 5, 3},
	{"four-instances-recreate-one-at-a-time-move-requested-after-the-last-pod-is-created", 5, 3},
	{"four-instances-recreate-one-at-a-time-move-requested-at-the-last-old-instance", 4, 3},
	{"four-instances-recreate-one-at-a-time-pushed-as-the-move-drains-its-source", 5, 3},
	{"four-instances-recreate-one-at-a-time-pushed-as-the-move-is-accepted", 5, 3},
	{"four-instances-recreate-one-at-a-time-pushed-as-the-move-replacement-starts", 5, 3},
	{"two-gangs-in-place-one-at-a-time-move-requested-as-the-push-lands", 3, 1},
	{"two-gangs-in-place-one-at-a-time-move-requested-at-the-first-new-pod", 3, 1},
	{"two-gangs-in-place-one-at-a-time-move-requested-after-the-last-gang-is-created", 3, 1},
	{"two-gangs-in-place-one-at-a-time-move-requested-at-the-last-old-gang", 2, 1},
	{"two-gangs-in-place-one-at-a-time-pushed-as-the-move-drains-its-source", 3, 1},
	{"two-gangs-in-place-one-at-a-time-pushed-as-the-move-is-accepted", 3, 1},
	{"two-gangs-in-place-one-at-a-time-pushed-as-the-move-replacement-starts", 3, 1},
	{"two-gangs-recreate-one-at-a-time-move-requested-as-the-push-lands", 3, 1},
	{"two-gangs-recreate-one-at-a-time-move-requested-at-the-first-new-pod", 3, 1},
	{"two-gangs-recreate-one-at-a-time-move-requested-after-the-last-gang-is-created", 3, 1},
	{"two-gangs-recreate-one-at-a-time-move-requested-at-the-last-old-gang", 2, 1},
	{"two-gangs-recreate-one-at-a-time-pushed-as-the-move-drains-its-source", 3, 1},
	{"two-gangs-recreate-one-at-a-time-pushed-as-the-move-is-accepted", 3, 1},
	{"two-gangs-recreate-one-at-a-time-pushed-as-the-move-replacement-starts", 3, 1},
	// The scale-under-a-fault walks: the ceiling is the count, or the
	// count plus one for a scale-up whose new Instance is created; the
	// serving minimum is the count less the broken Instance, or the new
	// count of a scale-down, since nothing surges and nothing but the
	// broken Instance leaves rotation.
	{"four-instances-one-broken-by-config-key-missing-cause-removed-after-the-scale-down-to-three", 4, 3},
	{"four-instances-one-broken-by-config-key-missing-cause-removed-after-the-scale-up-to-five", 5, 3},
	{"four-instances-one-broken-by-config-key-missing-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-config-key-missing-scaled-up-to-five-new-instance-waits-on-the-key", 5, 3},
	{"four-instances-one-broken-by-crash-after-ready-cause-removed-after-the-scale-down-to-three", 4, 3},
	{"four-instances-one-broken-by-crash-after-ready-cause-removed-after-the-scale-up-to-five", 5, 3},
	{"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-up-to-five", 5, 3},
	{"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-up-to-five", 5, 3},
	{"four-instances-one-broken-by-crash-at-start-cause-removed-after-the-scale-down-to-three", 4, 3},
	{"four-instances-one-broken-by-crash-at-start-cause-removed-after-the-scale-up-to-five", 5, 3},
	{"four-instances-one-broken-by-crash-at-start-policy-none-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-crash-at-start-policy-none-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-crash-at-start-policy-none-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-crash-at-start-policy-none-scaled-up-to-five", 5, 3},
	{"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-up-to-five", 5, 3},
	{"four-instances-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-down-to-three", 4, 3},
	{"four-instances-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-up-to-five", 5, 3},
	{"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-up-to-five", 5, 3},
	{"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-up-to-five", 5, 3},
	{"four-instances-one-broken-by-readiness-lost-cause-removed-after-the-scale-down-to-three", 4, 3},
	{"four-instances-one-broken-by-readiness-lost-cause-removed-after-the-scale-up-to-five", 5, 3},
	{"four-instances-one-broken-by-readiness-lost-policy-none-scaled-down-to-one", 4, 1},
	{"four-instances-one-broken-by-readiness-lost-policy-none-scaled-down-to-three", 4, 3},
	{"four-instances-one-broken-by-readiness-lost-policy-none-scaled-down-to-two", 4, 2},
	{"four-instances-one-broken-by-readiness-lost-policy-none-scaled-up-to-five", 5, 3},
	{"four-instances-scaled-down-to-three", 4, 3},
	{"four-instances-scaled-down-to-three-under-a-full-quota", 4, 3},
	{"four-instances-scaled-down-to-three-under-a-standing-taint", 4, 3},
	{"four-instances-scaled-up-to-five", 5, 4},
	{"four-instances-scaled-up-to-five-new-pod-unplaceable-to-the-end", 5, 4},
	{"four-instances-scaled-up-to-five-new-pod-unplaceable-until-the-taint-is-removed", 5, 4},
	{"four-instances-scaled-up-to-five-under-a-full-quota-to-the-end", 4, 4},
	{"four-instances-scaled-up-to-five-under-a-full-quota-until-it-is-raised", 5, 4},
	{"two-gangs-one-broken-by-config-key-missing-cause-removed-after-the-scale-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-config-key-missing-cause-removed-after-the-scale-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-config-key-missing-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-config-key-missing-scaled-up-to-three-new-instance-waits-on-the-key", 3, 1},
	{"two-gangs-one-broken-by-crash-after-ready-cause-removed-after-the-scale-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-crash-after-ready-cause-removed-after-the-scale-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-crash-after-ready-policy-none-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-crash-after-ready-policy-none-scaled-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-crash-after-ready-recreate-on-restart-scaled-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-crash-at-start-cause-removed-after-the-scale-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-crash-at-start-cause-removed-after-the-scale-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-crash-at-start-policy-none-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-crash-at-start-policy-none-scaled-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-crash-at-start-recreate-on-restart-scaled-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-image-cannot-be-pulled-policy-none-scaled-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-readiness-lost-cause-removed-after-the-scale-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-readiness-lost-cause-removed-after-the-scale-up-to-three", 3, 1},
	{"two-gangs-one-broken-by-readiness-lost-policy-none-scaled-down-to-one", 2, 1},
	{"two-gangs-one-broken-by-readiness-lost-policy-none-scaled-up-to-three", 3, 1},
	{"two-gangs-scaled-down-to-one", 2, 1},
	{"two-gangs-scaled-down-to-one-under-a-full-quota", 2, 1},
	{"two-gangs-scaled-down-to-one-under-a-standing-taint", 2, 1},
	{"two-gangs-scaled-up-to-three", 3, 2},
	{"two-gangs-scaled-up-to-three-new-pod-unplaceable-to-the-end", 3, 2},
	{"two-gangs-scaled-up-to-three-new-pod-unplaceable-until-the-taint-is-removed", 3, 2},
	{"two-gangs-scaled-up-to-three-under-a-full-quota-to-the-end", 2, 2},
	{"two-gangs-scaled-up-to-three-under-a-full-quota-until-it-is-raised", 3, 2},
	// The plain-operation walks: the ceiling is the count plus the surge
	// budget, or the count when no pod is built beside an old one; the
	// serving minimum is the count less the drain budget, the new count
	// after a scale, and zero where every Instance is rebuilt at once.
	{"eight-gangs-move-one-off-its-node", 9, 8},
	{"eight-gangs-move-one-off-its-node-under-mode-surge", 9, 8},
	{"eight-gangs-of-four-scaled-down-to-four-under-in-place", 8, 4},
	{"eight-gangs-of-four-scaled-down-to-four-under-recreate", 8, 4},
	{"eight-gangs-of-four-scaled-down-to-four-under-surge", 8, 4},
	{"eight-gangs-of-four-scaled-down-to-four-under-the-default-strategy", 8, 4},
	{"eight-gangs-of-four-scaled-up-to-sixteen-under-in-place", 16, 8},
	{"eight-gangs-of-four-scaled-up-to-sixteen-under-recreate", 16, 8},
	{"eight-gangs-of-four-scaled-up-to-sixteen-under-surge", 16, 8},
	{"eight-gangs-of-three-plain-push-recreate-two-at-a-time", 8, 6},
	{"eight-gangs-partition-two-push-recreate-one-at-a-time", 8, 7},
	{"eight-gangs-partition-two-push-surge-one-at-a-time", 9, 8},
	{"eight-gangs-plain-push-in-place-only-rebuilds-each-gang", 8, 7},
	{"eight-gangs-plain-push-surge-half-at-a-time", 12, 8},
	{"eight-gangs-plain-push-surge-one-at-a-time", 9, 8},
	{"eight-gangs-plain-push-surge-three-at-a-time", 11, 8},
	{"eight-gangs-plain-push-surge-two-at-a-time", 10, 8},
	{"eight-gangs-scaled-down-to-two", 8, 2},
	{"eight-gangs-second-push-while-the-replacement-gang-starts", 9, 8},
	{"eight-instances-env-edit-under-in-place-rebuilds-three-at-a-time", 8, 5},
	{"eight-instances-move-one-off-its-node", 9, 8},
	{"eight-instances-move-one-off-its-node-under-mode-surge", 9, 8},
	{"eight-instances-move-refused-under-mode-never", 8, 8},
	{"eight-instances-move-the-third-off-its-node", 9, 8},
	{"eight-instances-partition-four-push-surge-one-at-a-time", 9, 8},
	{"eight-instances-partition-four-push-surge-under-no-budget", 12, 8},
	{"eight-instances-partition-one-push-surge-one-at-a-time", 9, 8},
	{"eight-instances-partition-six-push-surge-one-at-a-time", 9, 8},
	{"eight-instances-partition-three-push-surge-one-at-a-time", 9, 8},
	{"eight-instances-partition-two-push-in-place-one-at-a-time", 8, 7},
	{"eight-instances-partition-two-push-recreate-one-at-a-time", 8, 7},
	{"eight-instances-partition-two-push-surge-one-at-a-time", 9, 8},
	{"eight-instances-plain-push-in-place-one-at-a-time", 8, 7},
	{"eight-instances-plain-push-in-place-only-one-at-a-time", 8, 7},
	{"eight-instances-plain-push-in-place-without-leaving-rotation", 8, 8},
	{"eight-instances-plain-push-recreate-all-at-once", 8, 0},
	{"eight-instances-plain-push-recreate-a-quarter-at-a-time", 8, 6},
	{"eight-instances-plain-push-recreate-half-at-a-time", 8, 4},
	{"eight-instances-plain-push-recreate-one-at-a-time", 8, 7},
	{"eight-instances-plain-push-recreate-three-at-a-time", 8, 5},
	{"eight-instances-plain-push-recreate-two-at-a-time", 8, 6},
	{"eight-instances-plain-push-surge-all-at-once", 16, 8},
	{"eight-instances-plain-push-surge-all-with-one-unavailable", 16, 8},
	{"eight-instances-plain-push-surge-a-quarter-at-a-time", 10, 8},
	{"eight-instances-plain-push-surge-a-quarter-with-a-quarter-unavailable", 10, 8},
	{"eight-instances-plain-push-surge-half-at-a-time", 12, 8},
	{"eight-instances-plain-push-surge-half-with-a-quarter-unavailable", 12, 8},
	{"eight-instances-plain-push-surge-half-with-half-unavailable", 12, 8},
	{"eight-instances-plain-push-surge-one-at-a-time", 9, 8},
	{"eight-instances-plain-push-surge-one-with-one-unavailable", 9, 8},
	{"eight-instances-plain-push-surge-three-at-a-time", 11, 8},
	{"eight-instances-plain-push-surge-two-at-a-time", 10, 8},
	{"eight-instances-plain-push-surge-two-with-one-unavailable", 10, 8},
	{"eight-instances-plain-push-surge-two-with-two-unavailable", 10, 8},
	{"eight-instances-scaled-down-to-two", 8, 2},
	{"eight-instances-second-push-while-the-first-replacement-starts", 9, 8},
	{"eight-instances-two-moves-requested-at-once", 9, 8},
	{"four-gangs-scaled-down-to-one", 4, 1},
	{"four-gangs-scaled-down-to-two", 4, 2},
	{"four-instances-scaled-down-to-one", 4, 1},
	{"four-instances-scaled-down-to-two", 4, 2},
	{"one-gang-plain-push-recreate", 1, 0},
	{"one-instance-plain-push-surge", 2, 1},
	{"three-gangs-of-three-plain-push-surge-one-at-a-time", 4, 3},
	{"three-gangs-plain-push-recreate-one-at-a-time", 3, 2},
	{"three-gangs-plain-push-surge-one-at-a-time", 4, 3},
	{"three-instances-plain-push-surge-one-at-a-time", 4, 3},
	{"twelve-gangs-of-three-plain-push-surge-two-at-a-time", 14, 12},
	{"two-gangs-of-four-plain-push-recreate-one-at-a-time", 2, 1},
	{"two-gangs-of-four-plain-push-surge-one-at-a-time", 3, 2},
	{"two-gangs-of-three-plain-push-recreate-one-at-a-time", 2, 1},
	{"two-gangs-of-three-plain-push-surge-one-at-a-time", 3, 2},
	{"two-gangs-plain-push-in-place-only-rebuilds-each-gang", 2, 1},
	{"two-gangs-plain-push-in-place-rebuilds-each-gang", 2, 1},
	{"two-gangs-plain-push-recreate-one-at-a-time", 2, 1},
	{"two-gangs-plain-annotation-push-surge-one-at-a-time", 3, 2},
	{"two-gangs-plain-push-surge-one-at-a-time", 3, 2},
	{"two-gangs-scaled-up-to-eight", 8, 2},
	{"two-gangs-scaled-up-to-four", 4, 2},
	{"two-gangs-second-push-while-the-replacement-gang-starts", 3, 2},
	{"two-instances-plain-push-surge-both-at-once", 4, 2},
	{"two-instances-plain-push-surge-half-at-a-time", 3, 2},
	{"two-instances-plain-push-surge-one-at-a-time", 3, 2},
	{"two-instances-scaled-up-to-four", 4, 2},
	{"one-gang-plain-push-surge", 2, 1},
}

// TestRollHoldsItsCeilingAndMinimum replays each scenario with the
// observer on and holds every tick to the ceiling, counted in pods of one
// Instance each, and, from the first tick on which every Instance of the
// spec serves, to the serving minimum.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of rollBudgetScenarios, dealt out by position. Every run builds the list
// in the same order, so the n parts together replay every row once.
func TestRollHoldsItsCeilingAndMinimum(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	shard := scenarioShard(t)
	for i, tc := range rollBudgetScenarios {
		if !shard.Owns(i) {
			continue
		}
		scenario, ok := byName[tc.name]
		if !ok {
			t.Fatalf("scenario %s not found", tc.name)
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkRollBudget(t, scenario, tc)
		})
	}
}

// checkRollBudget runs one scenario and reads every tick.
func checkRollBudget(t *testing.T, scenario *replay.Scenario, want rollBudget) {
	t.Helper()
	reader := &rollBudgetReader{want: want, fewest: -1}
	reader.routedGang = slices.Contains(wideGangUnityWalksGenCompetingGangAnnotation, want.name)
	crashWalk := slices.ContainsFunc(retryTriesGenBudget, func(row retryTryReading) bool { return row.scenario == want.name })
	observe := func(view replay.TickView) {
		if crashWalk {
			reader.observeBudgetCrash(scenario.Timeline[view.Tick-1], want.minimum)
		}
		for _, finding := range reader.read(view) {
			t.Error(finding)
		}
	}
	if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if !reader.stood {
		t.Fatalf("no tick shows every Instance of the spec serving; the golden proves no serving minimum")
	}
	t.Logf("Counting live pods by instance size gave a peak of %d (maximum %d). Counting instances by routed pods gave a low of %d (minimum %d).", reader.peak, want.ceiling, reader.fewest, want.minimum)
}

var completeGangBudgetWalks = map[string]bool{}

// rollBudgetReader reads one scenario's ticks against its row: whether
// every Instance of the spec has served yet, the most Instances' worth of
// live pods seen, and the fewest Instances serving since the set stood.
type rollBudgetReader struct {
	want         rollBudget
	stood        bool
	routedGang   bool
	peak, fewest int32
	crashed      *replay.PodRef
}

// After the test breaks a pod, the minimum counts the Instances that the test left alone.
func (r *rollBudgetReader) observeBudgetCrash(step replay.Tick, minimum int32) {
	for _, event := range step.Events {
		if event.ID == podimage.Event {
			r.crashed = event.Args.Pod
		}
	}
	r.want.minimum = minimum
	if r.crashed == nil {
		r.want.minimum++
	}
}

// read is checkRollBudget's reading of one tick, returned as the sentences
// the check fails with.
func (r *rollBudgetReader) read(view replay.TickView) []string {
	var findings []string
	podsPerInstance := max(view.Spec.PodsPerInstance, 1)
	var live int32
	servingBy := map[int32]bool{}
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if query.IsTerminalPod(pod) {
				continue
			}
			if pod.DeletionTimestamp == nil {
				live++
			}
			if r.routedGang && (pod.DeletionTimestamp != nil || !query.RoutedRunner(pod)) {
				continue
			}
			if podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != "" {
				servingBy[index] = true
			}
		}
	}
	serving := int32(len(servingBy))
	if instances := (live + podsPerInstance - 1) / podsPerInstance; instances > r.peak {
		r.peak = instances
	}
	if r.routedGang {
		if gangs := liveGangCount(view.Pods); gangs > r.want.ceiling {
			findings = append(findings, fmt.Sprintf("tick %d: %d Instances have live pods, over the ceiling of %d", view.Tick, gangs, r.want.ceiling))
		}
	}
	if live > r.want.ceiling*podsPerInstance {
		findings = append(findings, fmt.Sprintf("tick %d: %d live pods, %d Instances' worth, over the ceiling of %d Instances", view.Tick, live, (live+podsPerInstance-1)/podsPerInstance, r.want.ceiling))
	}
	if serving >= view.Spec.Replicas && view.Spec.Replicas > 0 {
		r.stood = true
	}
	if completeGangBudgetWalks[r.want.name] {
		var allPods []*corev1.Pod
		for _, pods := range view.Pods {
			allPods = append(allPods, pods...)
		}
		routed := func(pod *corev1.Pod) bool { return view.Routed[pod.Name] != "" }
		findings = append(findings, rolloutspec.CheckWholeGangs(view.Tick, allPods, podsPerInstance, r.want.ceiling, r.want.minimum, r.stood, routed)...)
	}
	if !r.stood {
		return findings
	}
	if r.crashed != nil && servingBy[r.crashed.Index] {
		serving--
	}
	if r.fewest < 0 || serving < r.fewest {
		r.fewest = serving
	}
	if serving < r.want.minimum {
		findings = append(findings, fmt.Sprintf("tick %d: %d Instance(s) serve in a routed rotation, under the serving minimum of %d", view.Tick, serving, r.want.minimum))
	}
	return findings
}

func liveGangCount(byIndex map[int32][]*corev1.Pod) int32 {
	var count int32
	for _, pods := range byIndex {
		if slices.ContainsFunc(pods, func(pod *corev1.Pod) bool { return pod.DeletionTimestamp == nil }) {
			count++
		}
	}
	return count
}

func TestGangCeilingCountsIncompleteGangs(t *testing.T) {
	view := replay.TickView{Pods: map[int32][]*corev1.Pod{0: {{}}, 1: {{}, {}}, 2: {{}}}}
	view.Spec.PodsPerInstance = 2
	reader := rollBudgetReader{want: rollBudget{ceiling: 2}, routedGang: true}
	if got := reader.read(view); len(got) != 1 {
		t.Fatalf("four pending pods on three gang indices must exceed a two-gang ceiling: %v", got)
	}
	view.Pods[2][0].DeletionTimestamp = &metav1.Time{}
	if got := reader.read(view); len(got) != 0 {
		t.Fatalf("only two gangs have a pod outside deletion: %v", got)
	}
}

func TestStandingTaintScaleDownKeepsEverySurvivingPod(t *testing.T) {
	for _, tc := range []struct {
		name string
		kept int32
	}{
		{"four-instances-scaled-down-to-three-under-a-standing-taint", 3},
		{"two-gangs-scaled-down-to-one-under-a-standing-taint", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := map[string]types.UID{}
			observeWalk(t, tc.name, func(view replay.TickView) {
				for index := range tc.kept {
					pods := view.Pods[index]
					if !stoppedNodeInstanceServesWhole(view, pods, int(view.Spec.PodsPerInstance)) {
						t.Errorf("tick %d: instance %d needs all %d pods serving and its endpoint listed", view.Tick, index, view.Spec.PodsPerInstance)
					}
					for _, pod := range pods {
						if view.Tick == 1 {
							original[pod.Name] = pod.UID
						}
						if pod.UID == "" || pod.UID != original[pod.Name] {
							t.Errorf("tick %d: surviving pod %s has UID %q, started with %q", view.Tick, pod.Name, pod.UID, original[pod.Name])
						}
					}
				}
			})
		})
	}
}

func init() {
	servingMinimumHeld("TestRollHoldsItsCeilingAndMinimum", "checkRollBudget",
		"counts the Instances with a pod Ready, serving and in a routed rotation on every tick, once every Instance has served, against the row's minimum.",
		rollBudgetHeldWalks, rollBudgetRefusesASetOutOfRotation)
}

// rollBudgetHeldWalks lists walks whose budget row requires at least one
// Instance to keep serving after the full set first serves together.
func rollBudgetHeldWalks() []string {
	var out []string
	for _, row := range rollBudgetScenarios {
		if row.minimum > 0 {
			out = append(out, row.name)
		}
	}
	return out
}

// rollBudgetRefusesASetOutOfRotation replays the first listed row's walk
// and, once the set has stood whole, hands the check the same ticks with
// no pod in a routed rotation. A listed row at zero gives the check
// nothing to find, and a listed walk with no row is not read at all, so
// the control returns nothing for a list that names either.
func rollBudgetRefusesASetOutOfRotation(t *testing.T) []string {
	listed := map[string]bool{}
	for _, name := range rollBudgetHeldWalks() {
		listed[name] = true
	}
	rows := map[string]bool{}
	var findings []string
	replayed := false
	for _, row := range rollBudgetScenarios {
		if !listed[row.name] {
			continue
		}
		if row.minimum <= 0 {
			return nil
		}
		rows[row.name] = true
		if replayed {
			continue
		}
		replayed = true
		reader := &rollBudgetReader{want: row, fewest: -1}
		observeWalk(t, row.name, func(view replay.TickView) {
			if reader.stood {
				view.Routed = nil
			}
			findings = append(findings, reader.read(view)...)
		})
	}
	if len(rows) != len(listed) {
		return nil
	}
	return findings
}

func TestRollCountsLiveGangIndexesBeforeServing(t *testing.T) {
	var view replay.TickView
	view.Tick = 1
	view.Spec.Replicas, view.Spec.PodsPerInstance = 3, 8
	view.Pods = map[int32][]*corev1.Pod{}
	for i, index := range []string{"0", "1", "2", "3"} {
		pod := &corev1.Pod{}
		pod.Labels = map[string]string{query.LabelInstanceIdx: index}
		view.Pods[int32(i)] = []*corev1.Pod{pod}
	}
	reader := rollBudgetReader{want: rollBudgetScenariosGenGangWidthRotatingLosses[0]}
	want := []string{"tick 1: 4 live gang indexes exceed the maximum of 3"}
	if got := reader.read(view); !slices.Equal(got, want) {
		t.Errorf("four partial gangs before any serves gave %v, want %v", got, want)
	}
}

func TestRollBudgetNeedsARoutedWholeGang(t *testing.T) {
	row := rollBudgetScenariosGenGangWidthCanary[0]
	saw := false
	observeWalk(t, row.name, func(view replay.TickView) {
		if view.Tick != 1 {
			return
		}
		saw = true
		reader := rollBudgetReader{want: row}
		if got := reader.read(view); len(got) != 0 || !reader.stood {
			t.Fatalf("both gangs must serve at first, got %v", got)
		}
		view.Pods = maps.Clone(view.Pods)
		view.Pods[0] = slices.DeleteFunc(slices.Clone(view.Pods[0]), func(pod *corev1.Pod) bool {
			return pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker && pod.Labels[query.LabelPodOrdinal] == "0"
		})
		if len(view.Pods[0]) != 7 {
			t.Fatalf("gang 0 has %d pods after one worker leaves, want 7", len(view.Pods[0]))
		}
		if got := reader.read(view); len(got) != 0 {
			t.Fatalf("gang 1 still has its routed leader and all eight pods, got %v", got)
		}
		view.Routed = maps.Clone(view.Routed)
		for _, pod := range view.Pods[1] {
			delete(view.Routed, pod.Name)
		}
		want := []string{"tick 1: 0 complete gangs serve, below the minimum of 1"}
		if got := reader.read(view); !slices.Equal(got, want) {
			t.Errorf("only the short gang has its leader in rotation, got %v, want %v", got, want)
		}
	})
	if !saw {
		t.Fatal("the walk needs its first observation")
	}
}
