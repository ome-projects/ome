package coordination

import (
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// unavailableHold asks the group's unavailable budget gate alone, off the
// engine's replica as given, about one more drain-first start with inFlight
// Instances already taken this pass.
func unavailableHold(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica, inFlight int32) (bool, string) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
	return ResolveGateContext(t.Context(), c, isvc, v1beta1.EngineComponent).CheckUnavailability(inFlight)
}

// scaledUpPrefill is the prefill side of the reference roll scaled from 12
// to 24 between two batches: 4 Instances on version 2, 8 still on version 1,
// and the 12 the scale-up adds published Creating when published is true,
// else not yet published at all, the replica still counting 12 rows.
func scaledUpPrefill(published bool) *v1beta1.InferenceReplica {
	m := batchMemberFixture{desired: 24, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 4, creating: 12}
	ir := batchReplica(v1beta1.EngineComponent, m)
	if !published {
		ir.Status.InstanceStatuses = ir.Status.InstanceStatuses[:12]
		ir.Status.Replicas = 12
	}
	return ir
}

// Twelve engines still starting leave the next drain open. A hold names a failed serving engine.
func TestCheckUnavailability_AScaleUpsInstancesAreNeitherCountedNorNamed(t *testing.T) {
	t.Parallel()
	isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20))}, nil)
	t.Run("the-new-rows-published-creating", func(t *testing.T) {
		if allowed, reason := unavailableHold(t, isvc, scaledUpPrefill(true), 0); !allowed {
			t.Fatalf("held with %q, want the start admitted beside the 12 Instances the scale-up is creating", reason)
		}
	})
	t.Run("the-new-rows-not-yet-published", func(t *testing.T) {
		if allowed, reason := unavailableHold(t, isvc, scaledUpPrefill(false), 0); !allowed {
			t.Fatalf("held with %q, want the start admitted beside the 12 Instances the scale-up has not published yet", reason)
		}
	})
	t.Run("an-instance-failed-beside-the-scale-up-is-named-alone", func(t *testing.T) {
		ir := scaledUpPrefill(true)
		ir.Status.InstanceStatuses[7].Phase, ir.Status.InstanceStatuses[7].PodCount, ir.Status.InstanceStatuses[7].ServingPodCount = v1beta1.OMENativeInstanceFailed, 0, 0
		ir.Status.ServingReplicas--
		const want = "unavailable budget 6 exhausted (current 1, in-flight 5, would become 7); counted as unavailable: Instance 7 Failed"
		if allowed, reason := unavailableHold(t, isvc, ir, 5); allowed || reason != want {
			t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
		}
	})
	t.Run("the-gate-stack-admits-the-prefill-side", func(t *testing.T) {
		members := map[v1beta1.ComponentType]batchMemberFixture{
			v1beta1.EngineComponent:  {desired: 24, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 4, creating: 12},
			v1beta1.DecoderComponent: {desired: 8, step: "10%", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
		}
		svc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20))}, members)
		if allowed, gate, reason := batchGate(t, svc, batchClient(t, members), v1beta1.EngineComponent, workloadtypes.UpdateStrategyRecreatePod, 0); !allowed {
			t.Fatalf("held under %q with %q, want the prefill side's next start admitted", gate, reason)
		}
	})
}

// TestCheckUnavailability_HoldSpentByThisPassNamesNoInstance keeps the
// text a hold had when nothing is down: 4 engine gangs under a budget of
// one, the first drain of the pass taken and the second asked. Every
// Instance serves, so the hold carries the numbers alone, as it did.
func TestCheckUnavailability_HoldSpentByThisPassNamesNoInstance(t *testing.T) {
	t.Parallel()
	const want = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	allowed, reason := unavailableHold(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), drainFirstGangRoll(gangRollFixture{desired: 4}, false), 1)
	if allowed || reason != want {
		t.Fatalf("allowed=%v reason=%q, want exactly %q", allowed, reason, want)
	}
}

// The group reports the index and reason for each instance that served and is down.
func TestCheckUnavailability_HoldNamesEachInstanceDownWithItsReason(t *testing.T) {
	t.Parallel()
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 9, strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 2, inFlight: 1})
	rows := ir.Status.InstanceStatuses
	rows[3].Phase, rows[3].PodCount, rows[3].ServingPodCount = v1beta1.OMENativeInstanceRestarting, 1, 0
	rows[4].Phase, rows[4].PodCount, rows[4].ServingPodCount = v1beta1.OMENativeInstanceFailed, 0, 0
	rows[5].PodCount, rows[5].ServingPodCount = 0, 0
	rows[6].Phase, rows[6].PodCount, rows[6].ServingPodCount = v1beta1.OMENativeInstancePending, 0, 0
	ir.Status.InstanceStatuses = rows[:7]
	ir.Status.Replicas = 7
	ir.Status.ServingReplicas = 2
	const want = "unavailable budget 1 exhausted (current 5, in-flight 0, would become 6); counted as unavailable: Instance 2 being updated, Instance 3 restarting, Instance 4 Failed, Instance 5 not serving, Instance 6 being rebuilt"
	if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
		t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
	}
	t.Run("a-gang-with-one-pod-serving-is-named", func(t *testing.T) {
		gang := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 2, strategy: v1beta1.UpdateStrategyRecreatePod, gang: true})
		gang.Status.InstanceStatuses[0].PodCount, gang.Status.InstanceStatuses[0].ServingPodCount = 3, 3
		gang.Status.InstanceStatuses[1].PodCount, gang.Status.InstanceStatuses[1].ServingPodCount = 3, 1
		gang.Status.ServingReplicas = 1
		allowed, reason := unavailableHold(t, isvc, gang, 0)
		if allowed || !strings.HasSuffix(reason, "; counted as unavailable: Instance 1 not serving") {
			t.Fatalf("allowed=%v reason=%q, want the gang with one of three pods serving named", allowed, reason)
		}
	})
}

// TestOrdinalSpans holds the list the clause writes: single ordinals, a
// pair, and three or more in a row as a span.
func TestOrdinalSpans(t *testing.T) {
	t.Parallel()
	cases := []struct {
		ordinals []int32
		want     string
	}{
		{[]int32{3}, "3"},
		{[]int32{3, 7}, "3, 7"},
		{[]int32{12, 13}, "12, 13"},
		{[]int32{12, 13, 14}, "12 to 14"},
		{[]int32{3, 12, 13, 14, 15, 20}, "3, 12 to 15, 20"},
	}
	for _, tc := range cases {
		if got := ordinalSpans(tc.ordinals); got != tc.want {
			t.Errorf("ordinalSpans(%v) = %q, want %q", tc.ordinals, got, tc.want)
		}
	}
}

// The hold checks serving only for published instances that could spend the budget.
func TestUnavailableInstancesClauseSelectsPublishedRows(t *testing.T) {
	t.Parallel()
	served := &workloadtypes.InstanceStatus{RunningRevision: "v1"}
	readyOnce := &workloadtypes.InstanceStatus{ReadySince: &metav1.Time{}}
	replacement := &workloadtypes.InstanceStatus{RunningRevision: "v2", Operation: &workloadtypes.InstanceOperation{Step: workloadtypes.UpdateStepGangSurgeTarget}}
	migrating := &workloadtypes.InstanceStatus{RunningRevision: "v2", Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationMigrate}}
	serving := &workloadtypes.InstanceStatus{RunningRevision: "v1", ServingPodCount: 1}
	for _, test := range []struct {
		name    string
		index   int32
		phase   v1beta1.OMENativeInstancePhase
		row     *workloadtypes.InstanceStatus
		covered bool
		checks  int
		want    string
	}{
		{"a serving replacement covers the published index", 4, v1beta1.OMENativeInstanceFailed, served, true, 0, ""},
		{"a covered index needs no decoded row", 4, v1beta1.OMENativeInstanceFailed, nil, true, 0, ""},
		{"the engine never served", 1, v1beta1.OMENativeInstanceFailed, &workloadtypes.InstanceStatus{}, false, 0, ""},
		{"a gang replacement counts with its source", 1, v1beta1.OMENativeInstanceFailed, replacement, false, 0, ""},
		{"a move replacement counts with its source", 1, v1beta1.OMENativeInstanceReady, migrating, false, 0, ""},
		{"a serving engine spends no budget", 1, v1beta1.OMENativeInstanceReady, serving, false, 1, ""},
		{"deletion at the requested size", 3, v1beta1.OMENativeInstanceDeleting, served, false, 0, ""},
		{"deletion above the requested size", 4, v1beta1.OMENativeInstanceDeleting, served, false, 0, ""},
		{"deletion inside the requested size", 2, v1beta1.OMENativeInstanceDeleting, served, false, 1, "; counted as unavailable: Instance 2 being deleted"},
		{"an engine can keep a higher index after a move", 5, v1beta1.OMENativeInstanceFailed, served, false, 1, "; counted as unavailable: Instance 5 Failed"},
		{"a ready time alone counts as serving history", 1, v1beta1.OMENativeInstanceUpdating, readyOnce, false, 1, "; counted as unavailable: Instance 1 being updated"},
	} {
		t.Run(test.name, func(t *testing.T) {
			published := []v1beta1.OMENativeInstanceStatus{{Index: test.index, Phase: test.phase}}
			var rows []workloadtypes.InstanceStatus
			if test.row != nil {
				rows = append(rows, *test.row)
			}
			checks := 0
			serves := func(row *workloadtypes.InstanceStatus) bool {
				checks++
				return row.ServingPodCount > 0
			}
			got := unavailableInstancesClause(published, rows, map[int32]bool{test.index: test.covered}, 3, serves)
			if got != test.want || checks != test.checks {
				t.Errorf("got %q after %d serving checks, want %q after %d", got, checks, test.want, test.checks)
			}
		})
	}
}

// Each reason appears once, in order of its lowest published index.
func TestUnavailableInstancesClauseGroupsByReason(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		rows []v1beta1.OMENativeInstanceStatus
		want string
	}{
		{"no published instances", nil, ""},
		{"a create operation explains the outage", []v1beta1.OMENativeInstanceStatus{
			{Index: 7, Phase: v1beta1.OMENativeInstanceFailed, Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate}},
		}, "; counted as unavailable: Instance 7 being rebuilt"},
		{"repeated indices retain both entries", []v1beta1.OMENativeInstanceStatus{
			{Index: 1}, {Index: 1},
		}, "; counted as unavailable: Instances 1, 1 not serving"},
		{"interleaved reasons with a range and a gap", []v1beta1.OMENativeInstanceStatus{
			{Index: 7, Phase: v1beta1.OMENativeInstanceFailed}, {Index: 3, Phase: v1beta1.OMENativeInstanceFailed},
			{Index: 2, Phase: v1beta1.OMENativeInstanceCreating}, {Index: 4, Phase: v1beta1.OMENativeInstanceFailed},
			{Index: 1, Phase: v1beta1.OMENativeInstanceMigrating}, {Index: 5, Phase: v1beta1.OMENativeInstanceFailed},
			{Index: 6, Phase: v1beta1.OMENativeInstancePending},
		}, "; counted as unavailable: Instance 1 migrating, Instances 2, 6 being rebuilt, Instances 3 to 5, 7 Failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var rows []workloadtypes.InstanceStatus
			var publishedOrder, checked []int32
			for _, row := range test.rows {
				rows = append(rows, workloadtypes.InstanceStatus{Index: row.Index, RunningRevision: "v1"})
				publishedOrder = append(publishedOrder, row.Index)
			}
			serves := func(row *workloadtypes.InstanceStatus) bool {
				checked = append(checked, row.Index)
				return false
			}
			if got := unavailableInstancesClause(test.rows, rows, nil, 3, serves); got != test.want {
				t.Errorf("got %q, want %q", got, test.want)
			}
			if !slices.Equal(checked, publishedOrder) {
				t.Errorf("checked indices %v, want %v", checked, publishedOrder)
			}
		})
	}
}

// A first rebuild needs an unserved engine that still has its operation's target.
func TestFirstRebuildRequiresAnUnservedEngineOnItsTarget(t *testing.T) {
	t.Parallel()
	update := &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: "v2"}
	emptyTarget := *update
	emptyTarget.TargetRevision = ""
	for _, test := range []struct {
		name      string
		running   string
		ready     *metav1.Time
		serving   int32
		target    string
		operation *workloadtypes.InstanceOperation
		want      bool
	}{
		{"a stopped first update", "", nil, 0, "v2", update, true},
		{"a zero time records no readiness", "", &metav1.Time{}, 0, "v2", update, true},
		{"the engine ran a version", "v1", nil, 0, "v2", update, false},
		{"the engine reached Ready", "", ptr.To(metav1.NewTime(time.Unix(1, 0))), 0, "v2", update, false},
		{"a pod serves", "", nil, 1, "v2", update, false},
		{"a negative serving count differs from zero", "", nil, -1, "v2", update, false},
		{"no operation", "", nil, 0, "v2", nil, false},
		{"both targets are empty", "", nil, 0, "", &emptyTarget, false},
		{"the row and operation target different versions", "", nil, 0, "v1", update, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			row := workloadtypes.InstanceStatus{RunningRevision: test.running, ReadySince: test.ready, ServingPodCount: test.serving,
				Phase: workloadtypes.InstancePhaseFailed, TargetRevision: test.target, Operation: test.operation}
			if got := firstRebuild(&row, nil); got != test.want {
				t.Errorf("firstRebuild = %t, want %t", got, test.want)
			}
		})
	}
}

// A stopped update waits for every live pod to leave. A create waits only for a pod that can serve traffic.
func TestFirstRebuildChecksTheOperationAndItsPods(t *testing.T) {
	t.Parallel()
	failed, creating := workloadtypes.InstancePhaseFailed, workloadtypes.InstancePhaseCreating
	update := &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: "v2"}
	active := &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: "v2"}
	create := &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationCreate, TargetRevision: "v2"}
	failure := &workloadtypes.InstanceTermination{}
	single := rotationPod(v1beta1.EngineComponent, 0, workloadtypes.RunnerDefault, 0, "", true)
	leader := rotationPod(v1beta1.EngineComponent, 0, workloadtypes.RunnerLeader, 0, "", true)
	worker := rotationPod(v1beta1.EngineComponent, 0, workloadtypes.RunnerWorker, 0, "", true)
	terminal := leader.DeepCopy()
	terminal.Status.Phase = corev1.PodFailed
	pending := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}
	unready := rotationPod(v1beta1.EngineComponent, 0, workloadtypes.RunnerLeader, 0, "", false)
	readyOnly := unready.DeepCopy()
	readyOnly.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	servingOnly := unready.DeepCopy()
	servingOnly.Status.Conditions = []corev1.PodCondition{{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue}}
	for _, test := range []struct {
		name      string
		phase     workloadtypes.InstancePhase
		operation *workloadtypes.InstanceOperation
		failure   *workloadtypes.InstanceTermination
		pods      []*corev1.Pod
		want      bool
	}{
		{"a stopped update with only terminal pods", failed, update, nil, []*corev1.Pod{nil, terminal}, true},
		{"a stopped update with a live worker", failed, update, nil, []*corev1.Pod{worker}, false},
		{"a stopped update with a Pending pod", failed, update, nil, []*corev1.Pod{pending}, false},
		{"an update still draining", failed, active, nil, nil, false},
		{"a stopped update outside Failed", creating, update, failure, nil, false},
		{"a create outside Creating", failed, create, failure, nil, false},
		{"a create without a recorded failure", creating, create, nil, nil, false},
		{"a create with no pods", creating, create, failure, nil, true},
		{"only a worker is serving", creating, create, failure, []*corev1.Pod{nil, unready, worker}, true},
		{"a ready leader is outside rotation", creating, create, failure, []*corev1.Pod{readyOnly}, true},
		{"a leader in rotation lacks readiness", creating, create, failure, []*corev1.Pod{servingOnly}, true},
		{"a terminal leader still reports Ready", creating, create, failure, []*corev1.Pod{terminal}, true},
		{"a serving leader follows a worker", creating, create, failure, []*corev1.Pod{worker, leader}, false},
		{"a single-pod engine is serving", creating, create, failure, []*corev1.Pod{single}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			row := workloadtypes.InstanceStatus{Phase: test.phase, Operation: test.operation, LastFailure: test.failure, TargetRevision: "v2"}
			if got := firstRebuild(&row, test.pods); got != test.want {
				t.Errorf("firstRebuild = %t, want %t", got, test.want)
			}
		})
	}
}

// A due retry takes priority only when a new engine would use the retry's target.
func TestRetryHoldChecksWhenAndWhichRevisionCanRetry(t *testing.T) {
	t.Parallel()
	now := time.Unix(100, 0)
	backoff := func(at *metav1.Time) *workloadtypes.RetryBlock {
		return &workloadtypes.RetryBlock{TargetRevision: "v2", State: workloadtypes.RetryBlockBackoff, NextRetryAt: at}
	}
	const wait = "Waiting for instance 4 to start its replacement. Check its pods and retry status."
	for _, test := range []struct {
		name      string
		block     *workloadtypes.RetryBlock
		current   string
		partition *int32
		want      string
	}{
		{"no retry record", nil, "", nil, ""},
		{"a held retry", &workloadtypes.RetryBlock{TargetRevision: "v2", State: workloadtypes.RetryBlockHeld}, "", nil, ""},
		{"a retry in progress", &workloadtypes.RetryBlock{TargetRevision: "v2", State: workloadtypes.RetryBlockRetryInProgress}, "", nil, ""},
		{"one nanosecond before the retry", backoff(ptr.To(metav1.NewTime(now.Add(time.Nanosecond)))), "", nil, ""},
		{"at the retry time", backoff(ptr.To(metav1.NewTime(now))), "", nil, wait},
		{"one nanosecond after the retry", backoff(ptr.To(metav1.NewTime(now.Add(-time.Nanosecond)))), "", nil, wait},
		{"no retry time", backoff(nil), "v1", nil, wait},
		{"a canary keeps new engines on the current version", backoff(nil), "v1", ptr.To(int32(1)), ""},
		{"the current version is the target", backoff(nil), "v2", ptr.To(int32(1)), wait},
		{"there is no current version", backoff(nil), "", ptr.To(int32(1)), wait},
		{"a zero partition lets new engines use the target", backoff(nil), "v1", ptr.To(int32(0)), wait},
	} {
		t.Run(test.name, func(t *testing.T) {
			first := FirstRebuilds{4: "v2"}
			if got := first.RetryHold(0, test.block, test.current, test.partition, now); got != test.want {
				t.Errorf("got %q, want %q", got, test.want)
			}
		})
	}
}

// When the matching replacements exceed the available starts, the lowest matching index goes first.
func TestRetryHoldNamesTheLowestIndexNeedingTheRetry(t *testing.T) {
	t.Parallel()
	const wait = "Waiting for instance 4 to start its replacement. Check its pods and retry status."
	for _, test := range []struct {
		name   string
		first  FirstRebuilds
		room   int32
		target string
		want   string
	}{
		{"no replacements", nil, 0, "v2", ""},
		{"all replacements fit exactly", FirstRebuilds{4: "v2"}, 1, "v2", ""},
		{"only one of three entries needs this retry", FirstRebuilds{1: "", 2: "v1", 4: "v2"}, 1, "v2", ""},
		{"two matching entries exceed one start", FirstRebuilds{0: "", 1: "v1", 4: "v2", 7: "v2"}, 1, "v2", wait},
		{"the replacement already started", FirstRebuilds{4: ""}, 0, "", ""},
		{"only another revision needs a retry", FirstRebuilds{4: "v1"}, 0, "v2", ""},
		{"zero is the lowest matching index", FirstRebuilds{0: "v2", 4: "v2"}, 0, "v2", "Waiting for instance 0 to start its replacement. Check its pods and retry status."},
		{"negative room with no entries", nil, -1, "v2", "Waiting for instance 0 to start its replacement. Check its pods and retry status."},
	} {
		t.Run(test.name, func(t *testing.T) {
			block := &workloadtypes.RetryBlock{State: workloadtypes.RetryBlockBackoff, TargetRevision: test.target}
			if got := test.first.RetryHold(test.room, block, "", nil, time.Time{}); got != test.want {
				t.Errorf("got %q, want %q", got, test.want)
			}
		})
	}
}
