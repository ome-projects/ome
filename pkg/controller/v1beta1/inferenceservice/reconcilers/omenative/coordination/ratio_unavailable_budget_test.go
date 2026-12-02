package coordination

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// The group unavailable budget on an engine of gangs whose roll changed
// strategy while a gang surge pair stands. The operator pushed version 2
// under SurgeThenDrain and OME built one gang's replacement as a row of its
// own beside its source, the pair ratio_surge_budget_test.go describes. The
// operator then changed the update strategy to RecreatePod, so every later
// start takes a gang out of rotation and asks the unavailable budget. That
// budget is a share of the Instance count the spec asks for, so the extra
// row must not widen it: 4 gangs at 25 percent lose one gang at a time, and
// 3 of the 4 keep serving, whether the replica publishes 4 rows or 5.

// drainFirstGangRoll is gangRollReplica after the strategy change: the rows
// as the surge wrote them, the spec now asking for RecreatePod. With
// replacementServing the open pairs' replacement gangs serve beside their
// sources, the moment before the old gangs leave, and the replica counts
// them as serving.
func drainFirstGangRoll(f gangRollFixture, replacementServing bool) *v1beta1.InferenceReplica {
	ir := gangRollReplica(f)
	ir.Spec.Lifecycle.UpdateStrategy = &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod}
	if !replacementServing {
		return ir
	}
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		if row.Operation == nil || row.Operation.Step != workloadtypes.UpdateStepGangSurgeTarget {
			continue
		}
		row.ReadyPodCount, row.ServingPodCount, row.AvailablePodCount = gangPods, gangPods, gangPods
		ir.Status.ServingReplicas++
		ir.Status.ReadyReplicas++
	}
	return ir
}

func drainFirstGangClient(t *testing.T, f gangRollFixture, replacementServing bool) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(drainFirstGangRoll(f, replacementServing)).Build()
}

// namedQuarterService is the service the gangs roll in when the group names
// its budget: a rollingUpdate group of the engine alone with maxUnavailable
// 25 percent and a run open. gangRollService is the group that names none
// and is read with the default quarter.
func namedQuarterService() *v1beta1.InferenceService {
	return batchService(batchGroupFixture{maxUnavailable: "25%", components: []v1beta1.ComponentType{v1beta1.EngineComponent}}, nil)
}

// expectDrainHeld asks the gate stack about taking one more engine gang out
// of rotation with inFlight gangs already taken this pass and requires the
// Budget hold with the given numbers.
func expectDrainHeld(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, inFlight int32, want string) {
	t.Helper()
	allowed, gate, reason := batchGate(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategyRecreatePod, inFlight)
	if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(reason, want) {
		t.Errorf("drain with %d out this pass: allowed=%v gate=%q reason=%q, want the Budget hold %q", inFlight, allowed, gate, reason, want)
	}
}

// expectDrainAdmitted is the admitted counterpart.
func expectDrainAdmitted(t *testing.T, isvc *v1beta1.InferenceService, c client.Client, inFlight int32) {
	t.Helper()
	if allowed, gate, reason := batchGate(t, isvc, c, v1beta1.EngineComponent, workloadtypes.UpdateStrategyRecreatePod, inFlight); !allowed {
		t.Errorf("drain with %d out this pass: held under %q with %q, want it admitted", inFlight, gate, reason)
	}
}

// TestEvaluateUpdateGate_AGangSurgeRowDoesNotWidenTheGroupUnavailableBudget
// is the operator's story: 4 engine gangs of one leader and one worker in a
// blueGreen group of the engine alone that names no budget, so the group's
// unavailable budget is the default quarter of 4 rounded up, one gang.
// Version 2 was pushed under SurgeThenDrain, one gang's replacement stands
// beside its source, 5 rows for 4 gangs, and the operator changed the
// strategy to RecreatePod. With no pair open the first drain is admitted and
// a second in the same pass is held. With the pair open the same holds, and
// the hold names the budget of one, not a quarter of the 5 rows. Once the
// replacement gang serves beside its source the replica counts 5 serving,
// and a second drain in the same pass must still be held: otherwise two
// gangs leave rotation and 2 of the 4 serve once the pair's old gang goes.
// On 8 gangs with two pairs open the budget is 2.
func TestEvaluateUpdateGate_AGangSurgeRowDoesNotWidenTheGroupUnavailableBudget(t *testing.T) {
	t.Parallel()
	isvc := gangRollService(v1beta1.CoordinationPolicyBlueGreen)
	const heldAtOne = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	t.Run("no-pair-open-4-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4}, false)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("one-pair-open-5-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4, open: 1}, false)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("one-pair-open-replacement-serving-5-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4, open: 1}, true)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("one-promoted-one-pair-open-5-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 4, promoted: 1, open: 1}, false)
		expectDrainAdmitted(t, isvc, c, 0)
		expectDrainHeld(t, isvc, c, 1, heldAtOne)
	})
	t.Run("eight-gangs-two-pairs-open-10-rows", func(t *testing.T) {
		c := drainFirstGangClient(t, gangRollFixture{desired: 8, open: 2}, false)
		expectDrainAdmitted(t, isvc, c, 1)
		expectDrainHeld(t, isvc, c, 2, "unavailable budget 2 exhausted (current 0, in-flight 2, would become 3)")
	})
}

// TestCheckUnavailability_PercentBudgetIsSizedByTheDesiredCountNotTheRows
// asks the unavailable budget gate alone, off the same replica: the quarter
// is scaled against the 4 gangs the spec asks for, so with one pair open and
// its replacement serving (5 rows, 5 serving) the second drain of a pass is
// held, under the default quarter and under a named one alike, and a replica
// that records no desired count is sized by its rows.
func TestCheckUnavailability_PercentBudgetIsSizedByTheDesiredCountNotTheRows(t *testing.T) {
	t.Parallel()
	ask := func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica, inFlight int32) (bool, string) {
		t.Helper()
		c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
		return ResolveGateContext(t.Context(), c, isvc, v1beta1.EngineComponent).CheckUnavailability(inFlight)
	}
	const secondHeld = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	t.Run("one-pair-open-holds-the-second-drain-of-a-pass", func(t *testing.T) {
		allowed, reason := ask(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, true), 1)
		if allowed || !strings.Contains(reason, secondHeld) {
			t.Fatalf("allowed=%v reason=%q, want the budget of one spent by the first drain", allowed, reason)
		}
	})
	t.Run("a-named-quarter-reads-the-same", func(t *testing.T) {
		allowed, reason := ask(t, namedQuarterService(), drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, true), 1)
		if allowed || !strings.Contains(reason, secondHeld) {
			t.Fatalf("allowed=%v reason=%q, want the named quarter of 4 to hold the second drain", allowed, reason)
		}
	})
	t.Run("no-desired-count-recorded-sizes-by-the-rows", func(t *testing.T) {
		ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1}, true)
		ir.Spec.Replicas = nil
		if allowed, reason := ask(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), ir, 1); !allowed {
			t.Fatalf("held with %q, want the quarter of the 5 rows, 2, to admit the second drain", reason)
		}
	})
}

// TestEvaluateUpdateGate_UnavailableBudgetHoldsWhateverPhaseTheGroupReads
// builds the pictures of the gang roll in which the group reads each rolling
// phase and Failed, the pictures the surge budget is proved on, checks the
// phase off the same replica the gate reads, and requires the budget of one
// on the next drain in every one. Where the picture has a gang down already,
// a promoted gang restarting (Waiting) or a gang whose pods died (Failed),
// the first drain of the pass is held; elsewhere the second is.
func TestEvaluateUpdateGate_UnavailableBudgetHoldsWhateverPhaseTheGroupReads(t *testing.T) {
	t.Parallel()
	blueGreen, rolling := v1beta1.CoordinationPolicyBlueGreen, v1beta1.CoordinationPolicyRollingUpdate
	const secondHeld = "unavailable budget 1 exhausted (current 0, in-flight 1, would become 2)"
	const firstHeld = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)"
	cases := []struct {
		name     string
		policy   v1beta1.CoordinationPolicy
		fixture  gangRollFixture
		phase    v1beta1.CoordinationPhase
		inFlight int32
		want     string
	}{
		{"Surging", blueGreen, gangRollFixture{desired: 4, open: 1}, v1beta1.CoordinationPhaseSurging, 1, secondHeld},
		{"Waiting", blueGreen, gangRollFixture{desired: 4, promoted: 1, open: 1, promotedUnready: true}, v1beta1.CoordinationPhaseWaiting, 0, firstHeld},
		{"Shifting", blueGreen, gangRollFixture{desired: 4, promoted: 1, open: 1}, v1beta1.CoordinationPhaseShifting, 1, secondHeld},
		{"ScalingDown", rolling, gangRollFixture{desired: 4, promoted: 1, open: 1}, v1beta1.CoordinationPhaseScalingDown, 1, secondHeld},
		{"Failed", blueGreen, gangRollFixture{desired: 4, open: 1, failed: 1}, v1beta1.CoordinationPhaseFailed, 0, firstHeld},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := gangRollPhase(tc.policy, tc.fixture); got != tc.phase {
				t.Fatalf("group phase %q, want %q", got, tc.phase)
			}
			expectDrainHeld(t, gangRollService(tc.policy), drainFirstGangClient(t, tc.fixture, false), tc.inFlight, tc.want)
		})
	}
}

// TestCheckUnavailability_AReplacementGangServingBesideItsSourceCountsOnce
// keeps a second gang in rotation while one is already down. 4 gangs with
// one allowed down: gang 1 is down and gang 0's replacement serves beside
// its source, so the replica counts 4 serving rows for the 4 gangs the spec
// asks for, though only 3 Instances serve. The budget counts the
// replacement once with its source, reads one Instance out, and holds the
// next drain naming the gang down. A promoted gang whose pods are
// restarting beside the serving pair reads the same.
func TestCheckUnavailability_AReplacementGangServingBesideItsSourceCountsOnce(t *testing.T) {
	t.Parallel()
	const firstHeld = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)"
	cases := []struct {
		name    string
		fixture gangRollFixture
		phase   v1beta1.CoordinationPhase
		want    string
	}{
		{"one-gang-down-beside-the-serving-pair", gangRollFixture{desired: 4, open: 1, failed: 1}, v1beta1.CoordinationPhaseFailed, firstHeld + "; counted as unavailable: Instance 1 Failed"},
		{"a-promoted-gang-restarting-beside-the-serving-pair", gangRollFixture{desired: 4, promoted: 1, open: 1, promotedUnready: true}, v1beta1.CoordinationPhaseWaiting, firstHeld},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := gangRollPhase(v1beta1.CoordinationPolicyBlueGreen, tc.fixture); got != tc.phase {
				t.Fatalf("group phase %q, want %q", got, tc.phase)
			}
			expectDrainHeld(t, gangRollService(v1beta1.CoordinationPolicyBlueGreen), drainFirstGangClient(t, tc.fixture, true), 0, tc.want)
		})
	}
}

// Version one serves with two pods while version two needs three. Each
// gang reads against the width its own pods were rendered at.
func withWiderReplacement(t *testing.T, complete bool) (bool, string) {
	t.Helper()
	ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1, failed: 1}, complete)
	ir.Spec.Runners[1].Size++
	row := &ir.Status.InstanceStatuses[4]
	if complete {
		row.PodCount++
		row.ServingPodCount++
	} else {
		row.ServingPodCount = row.PodCount
	}
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
	ctx := ResolveGateContext(t.Context(), c, namedQuarterService(), v1beta1.EngineComponent)
	ctx.ComponentPods = func() ([]*corev1.Pod, error) {
		return []*corev1.Pod{podWithGangWidth(0, "old", 2), podWithGangWidth(4, "target", 3)}, nil
	}
	return ctx.CheckUnavailability(0)
}

func podWithGangWidth(index int32, hash string, size int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			query.LabelInstanceIdx: strconv.Itoa(int(index)), query.LabelRevisionHash: hash,
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Env: []corev1.EnvVar{{
			Name: query.InstancePodCountEnv, Value: strconv.Itoa(size),
		}}}}},
	}
}

func TestCheckUnavailability_AWiderReplacementCountsOnceWithItsSource(t *testing.T) {
	t.Parallel()
	allowed, why := withWiderReplacement(t, true)
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 Failed"
	if allowed || why != want {
		t.Fatalf("one of four gangs is down: allowed=%v reason=%q", allowed, why)
	}
}

func TestCheckUnavailability_AWiderReplacementWithOnlyPartOfItsGang(t *testing.T) {
	t.Parallel()
	allowed, why := withWiderReplacement(t, false)
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 Failed"
	if allowed || why != want {
		t.Fatalf("the replacement lacks a worker and one old gang is down: allowed=%v reason=%q", allowed, why)
	}
}

// crashLoopDecoderPods are the decoder's four single pods as the engine
// labels them under the service's replica prefix, every one Ready and
// serving; the kubelet restarted the runner of Instance 0, whose new run
// is Ready again for readyAgainFor.
func crashLoopDecoderPods(now time.Time, readyAgainFor time.Duration) []client.Object {
	objs := make([]client.Object, 0, 4)
	for idx := int32(0); idx < 4; idx++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: batchNamespace,
			Name:      fmt.Sprintf("%s-decoder-%d-default-0", batchServiceName, idx),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: batchServiceName,
				constants.OMEComponentLabel:           string(v1beta1.DecoderComponent),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                strconv.Itoa(int(idx)),
				query.LabelRunner:                     "default",
				query.LabelPodOrdinal:                 "0",
			},
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		}}
		readyAt := now.Add(-time.Hour)
		runner := corev1.ContainerStatus{Name: constants.MainContainerName, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAt)}}}
		if idx == 0 {
			readyAt = now.Add(-readyAgainFor)
			runner.RestartCount = 1
			runner.State.Running.StartedAt = metav1.NewTime(readyAt.Add(-2 * time.Second))
			runner.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1, Reason: "Error",
				StartedAt:  metav1.NewTime(now.Add(-time.Hour)),
				FinishedAt: metav1.NewTime(readyAt.Add(-3 * time.Second)),
			}}
		}
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{runner}
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(readyAt)},
			{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(readyAt)},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		}
		objs = append(objs, pod)
	}
	return objs
}

// TestEvaluateUpdateGate_UnavailableBudgetCountsAnInstanceUpOnlyBetweenItsCrashes
// is the operator's story: 4 prefill and 4 decode Instances in one
// rollingUpdate group with the group's maxUnavailable 1 and each
// Component's own 2, under RecreatePod. One decode runner dies every 15 s
// and the kubelet restarts it, and the replica counts the Instance as
// serving whenever its pod is Ready at the status write. A push asks to
// take a serving decode Instance out of rotation while the crash-looping
// one is Ready again for 5 s of the 30 s window: that Instance is the one
// the group's budget allows down, so the start is held under Budget and
// the hold names it. A gate that read the published count of 4 serving
// would admit the start and leave 2 of the 4 decode Instances out while
// the group promised at most one. Once the pod
// has held Ready for the window the start is admitted. A row that records
// no entry into Ready reads the pod's own restart record the same way, and
// the window is the operator's grace for a pod the kubelet keeps restarting
// when minReadySeconds is unset.
func TestEvaluateUpdateGate_UnavailableBudgetCountsAnInstanceUpOnlyBetweenItsCrashes(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
		v1beta1.DecoderComponent: {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
	}
	if got := batchGroupPhase(members, v1beta1.EngineComponent, v1beta1.DecoderComponent); got != v1beta1.CoordinationPhaseSurging {
		t.Fatalf("group phase %q, want %q", got, v1beta1.CoordinationPhaseSurging)
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); Instance 0 not serving (pod svc-decoder-0-default-0 restarted"
	cases := []struct {
		name            string
		readyAgainFor   time.Duration
		noReadyAnchor   bool
		minReadySeconds int32
		defaults        GroupDefaults
		want            string
	}{
		{name: "Ready again for 5 s of a 30 s window", readyAgainFor: 5 * time.Second, minReadySeconds: 30,
			want: held + " since Ready, Ready again for less than the 30s window"},
		{name: "Ready again for the whole window", readyAgainFor: 40 * time.Second, minReadySeconds: 30},
		{name: "no record of when the Instance entered Ready", readyAgainFor: 5 * time.Second, noReadyAnchor: true, minReadySeconds: 30,
			want: held + ", with no record of when the Instance entered Ready, Ready again for less than the 30s window"},
		{name: "the window is the operator's grace", readyAgainFor: 5 * time.Second, defaults: GroupDefaults{ProvingGrace: time.Minute},
			want: held + " since Ready, Ready again for less than the 60s window"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
			decoder.Spec.MinReadySeconds = tc.minReadySeconds
			for i := range decoder.Status.InstanceStatuses {
				if !tc.noReadyAnchor {
					decoder.Status.InstanceStatuses[i].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
				}
			}
			objs := append([]client.Object{batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent]), decoder},
				crashLoopDecoderPods(now, tc.readyAgainFor)...)
			c := fakeclient.New(t, fakeclient.WithObjects(objs...))
			allowed, gate, reason := batchGateWith(t, isvc, c, v1beta1.DecoderComponent, workloadtypes.UpdateStrategyRecreatePod, 0, tc.defaults)
			if tc.want == "" {
				if !allowed {
					t.Fatalf("held under %q with %q, want the start admitted once the pod has held Ready for the window", gate, reason)
				}
				return
			}
			if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("allowed=%v gate=%q reason=%q, want the Budget hold %q...", allowed, gate, reason, tc.want)
			}
		})
	}
}

// TestEvaluateUpdateGate_UnavailableBudgetReadsARolledInstancesFailureAgainstTheTargetsBirth
// is the operator's story: two engine gangs and a decoder roll in one
// rollingUpdate group with the group's maxUnavailable 1. One gang's leader
// on the old revision points at an image the cluster cannot pull; the
// repair that rebuilds it on that revision records the failure on its row. The push then rolls that gang
// first and its fresh set on the fixed revision comes up 21 s after the
// recorded failure, inside the operator's 10 min grace. The group's budget
// reads that failure against the target's birth, as the roll does: a death
// older than the target belongs to the set on the revision before, so
// the rolled gang serves and the healthy gang's start is admitted. A death
// recorded after the target was born is a rebuild still proving itself,
// and the start is held under Budget naming it.
func TestEvaluateUpdateGate_UnavailableBudgetReadsARolledInstancesFailureAgainstTheTargetsBirth(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
		v1beta1.DecoderComponent: {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); Instance 0 not serving (pod svc-decoder-0-default-0 rebuilt after the failure recorded at"
	cases := []struct {
		name       string
		targetBorn time.Duration // relative to the recorded failure
		want       string
	}{
		{name: "the failure older than the target", targetBorn: 10 * time.Second},
		{name: "the failure after the target was born", targetBorn: -time.Minute, want: held},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			readyAgain := now.Add(-5 * time.Second)
			created := readyAgain.Add(-6 * time.Second)
			failedAt := created.Add(-21 * time.Second)
			decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
			decoder.Spec.MinReadySeconds = 30
			for i := range decoder.Status.InstanceStatuses {
				decoder.Status.InstanceStatuses[i].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
			}
			rolled := &decoder.Status.InstanceStatuses[0]
			rolled.ReadySince = &metav1.Time{Time: readyAgain}
			rolled.LastFailure = &v1beta1.InstanceTermination{PodName: "svc-decoder-0-default-0", ContainerName: constants.MainContainerName, Reason: "Error", Time: metav1.NewTime(failedAt)}
			objs := append([]client.Object{batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent]), decoder},
				crashLoopDecoderPods(now, 5*time.Second)...)
			fresh := objs[2].(*corev1.Pod)
			fresh.CreationTimestamp = metav1.NewTime(created)
			fresh.Status.ContainerStatuses[0].RestartCount = 0
			fresh.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
			fresh.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(created)
			c := fakeclient.New(t, fakeclient.WithObjects(objs...))
			target := forwardTarget(isvc, v1beta1.DecoderComponent)
			target.CreationTimestamp = metav1.NewTime(failedAt.Add(tc.targetBorn))
			allowed, gate, reason := EvaluateUpdateGate(context.Background(), c, isvc, v1beta1.DecoderComponent, "", target, nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
			if tc.want == "" {
				if !allowed {
					t.Fatalf("held under %q with %q, want the start admitted: the failure belongs to the set on the revision before", gate, reason)
				}
				return
			}
			if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("allowed=%v gate=%q reason=%q, want the Budget hold %q...", allowed, gate, reason, tc.want)
			}
		})
	}
}

// TestEvaluateUpdateGate_UnavailableBudgetReadsTheHandedPods proves the gate
// reads the Component's own pods from the list the caller hands it, once per
// consult, and lists them through the reader only when no list is handed:
// a reader that holds no pods beside a handed list carrying the
// crash-looping decode Instance holds the start and names the Instance; the
// same pods in the reader and no list handed hold it too; a handed list that
// fails holds the start closed.
func TestEvaluateUpdateGate_UnavailableBudgetReadsTheHandedPods(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
		v1beta1.DecoderComponent: {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod},
	}
	isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
	now := time.Now()
	decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
	decoder.Spec.MinReadySeconds = 30
	for i := range decoder.Status.InstanceStatuses {
		decoder.Status.InstanceStatuses[i].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	replicas := []client.Object{batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent]), decoder}
	crashLooping := crashLoopDecoderPods(now, 5*time.Second)
	pods := make([]*corev1.Pod, 0, len(crashLooping))
	for _, obj := range crashLooping {
		pods = append(pods, obj.(*corev1.Pod))
	}
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); Instance 0 not serving (pod svc-decoder-0-default-0 restarted since Ready"
	cases := []struct {
		name      string
		inReader  []client.Object
		handed    func() ([]*corev1.Pod, error)
		want      string
		wantReads int
	}{
		{name: "the handed list carries the crash-looping Instance, the reader holds no pods", inReader: replicas,
			handed: func() ([]*corev1.Pod, error) { return pods, nil }, want: held, wantReads: 1},
		{name: "no list handed, the reader holds the pods", inReader: append(append([]client.Object{}, replicas...), crashLooping...), want: held},
		{name: "the handed list fails", inReader: replicas,
			handed: func() ([]*corev1.Pod, error) { return nil, errors.New("pod list refused") },
			want:   "cannot list decoder pods, failing closed: pod list refused", wantReads: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := fakeclient.New(t, fakeclient.WithObjects(tc.inReader...))
			reads := 0
			var source PodSource
			if tc.handed != nil {
				source = func() ([]*corev1.Pod, error) { reads++; return tc.handed() }
			}
			allowed, gate, reason := EvaluateUpdateGateWithPods(context.Background(), c, isvc, v1beta1.DecoderComponent, "", forwardTarget(isvc, v1beta1.DecoderComponent), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0, source)
			if allowed || gate != v1beta1.RolloutHoldGateBudget || !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("allowed=%v gate=%q reason=%q, want the Budget hold %q...", allowed, gate, reason, tc.want)
			}
			if reads != tc.wantReads {
				t.Fatalf("the handed list was read %d time(s) in one consult, want %d", reads, tc.wantReads)
			}
		})
	}
}

func TestEvaluateUpdateGate_FirstRebuildKeepsTheOtherEnginesProtected(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		served      bool
		creating    bool
		anotherDown bool
		staleTotal  bool
		inFlight    int32
		wantAllow   bool
	}{
		{name: "the fourth engine never served", wantAllow: true},
		{name: "the new pods are starting", creating: true, wantAllow: true},
		{name: "another engine already drains", inFlight: 1},
		{name: "the fourth engine served before", served: true},
		{name: "a serving engine has since failed", anotherDown: true},
		{name: "the serving total includes an extra engine", anotherDown: true, staleTotal: true},
		{name: "the replacement starts while the serving total still includes a failed peer", creating: true, anotherDown: true, staleTotal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := map[v1beta1.ComponentType]batchMemberFixture{
				v1beta1.EngineComponent:  {desired: 4, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod},
				v1beta1.DecoderComponent: {desired: 4, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod},
			}
			isvc := batchService(batchGroupFixture{maxUnavailable: "1"}, members)
			engine := batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent])
			engine.Status.ServingReplicas--
			engine.Status.ReadyReplicas--
			if tc.anotherDown {
				engine.Status.InstanceStatuses[1].ServingPodCount = 0
				engine.Status.InstanceStatuses[1].Phase = v1beta1.OMENativeInstanceFailed
				if !tc.staleTotal {
					engine.Status.ServingReplicas--
					engine.Status.ReadyReplicas--
				}
			}
			row := &engine.Status.InstanceStatuses[3]
			*row = v1beta1.OMENativeInstanceStatus{
				Index: 3, Incarnation: 2, Phase: v1beta1.OMENativeInstanceFailed, TargetRevision: engine.Status.UpdateRevision,
				Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: engine.Status.UpdateRevision},
			}
			if tc.served {
				ready := metav1.NewTime(time.Unix(1, 0))
				row.ReadySince = &ready
			}
			if tc.creating {
				row.Phase = v1beta1.OMENativeInstanceCreating
				row.Operation.Type = v1beta1.InstanceOperationCreate
				row.Operation.Step = workloadstatus.CreateStepCreatePods
				row.LastFailure = &v1beta1.InstanceTermination{Reason: "DeadlineExceeded"}
			}
			decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
			c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(engine, decoder).Build()
			allowed, gate, why := EvaluateUpdateGate(t.Context(), c, isvc, v1beta1.EngineComponent,
				batchRevision(v1beta1.EngineComponent, "old"), forwardTarget(isvc, v1beta1.EngineComponent), nil,
				GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, tc.inFlight)
			if allowed != tc.wantAllow || (!allowed && gate != v1beta1.RolloutHoldGateBudget) {
				t.Fatalf("allow=%t, gate=%s, reason=%s", allowed, gate, why)
			}
			if !allowed && !tc.staleTotal && strings.Contains(why, "Instance 3 Failed") != tc.served {
				t.Fatalf("the hold should name engine 3 only after it served: %s", why)
			}
		})
	}
}

// With four engines serving, a fifth still starting leaves the group room for one drain.
func TestCheckUnavailability_ANeverServedInstanceHoldsNoSlot(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	fiveServing := func() *v1beta1.InferenceReplica {
		return batchReplica(eng, batchMemberFixture{desired: 5, strategy: v1beta1.UpdateStrategyRecreatePod})
	}
	cases := []struct {
		name string
		ir   func() *v1beta1.InferenceReplica
		held string // An empty reason admits the start.
	}{
		{name: "the fifth row is still being created", ir: func() *v1beta1.InferenceReplica {
			ir := fiveServing()
			row := &ir.Status.InstanceStatuses[4]
			row.Phase, row.RunningRevision, row.ServingPodCount = v1beta1.OMENativeInstanceCreating, "", 0
			row.Operation = &v1beta1.InstanceOperation{ID: "create", Type: v1beta1.InstanceOperationCreate, Step: "CreatePods", TargetRevision: row.TargetRevision}
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 4, 4
			return ir
		}},
		{name: "the fifth row is not published yet", ir: func() *v1beta1.InferenceReplica {
			ir := fiveServing()
			ir.Status.InstanceStatuses = ir.Status.InstanceStatuses[:4]
			ir.Status.Replicas, ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 4, 4, 4
			return ir
		}},
		{name: "the fifth gang's worker has not arrived", ir: func() *v1beta1.InferenceReplica {
			ir := drainFirstGangRoll(gangRollFixture{desired: 4}, false)
			ir.Spec.Replicas = ptr.To(int32(5))
			ir.Status.Replicas = 5
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
				Index: 4, Phase: v1beta1.OMENativeInstanceCreating, PodCount: 1, ServingPodCount: 1,
			})
			return ir
		}},
		{name: "the fifth Instance served and then failed", held: "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2)", ir: func() *v1beta1.InferenceReplica {
			ir := fiveServing()
			row := &ir.Status.InstanceStatuses[4]
			row.Phase, row.ServingPodCount = v1beta1.OMENativeInstanceFailed, 0
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 4, 4
			return ir
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(tc.ir()).Build()
			allowed, reason := ResolveGateContext(t.Context(), c, isvc, eng).CheckUnavailability(0)
			switch {
			case tc.held == "" && !allowed:
				t.Fatalf("held with %q, want the first start admitted beside an Instance that never served", reason)
			case tc.held != "" && (allowed || !strings.Contains(reason, tc.held)):
				t.Fatalf("allowed=%v reason=%q, want %q", allowed, reason, tc.held)
			}
		})
	}
}

// The engine allows two outages. A group with room for only one lets the replacement take its retry first.
func TestEvaluateUpdateGate_TheGroupWaitsForTheReplacementRetry(t *testing.T) {
	t.Parallel()
	members := map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 4, step: "2", strategy: v1beta1.UpdateStrategyRecreatePod, creating: 1, backoff: 2},
		v1beta1.DecoderComponent: {desired: 4, step: "1", strategy: v1beta1.UpdateStrategyRecreatePod, promoted: 1},
	}
	engine := batchReplica(v1beta1.EngineComponent, members[v1beta1.EngineComponent])
	replacement := &engine.Status.InstanceStatuses[3]
	replacement.Phase = v1beta1.OMENativeInstanceFailed
	replacement.Operation.Type = v1beta1.InstanceOperationUpdate
	replacement.Operation.Step = workloadtypes.UpdateStepParked
	decoder := batchReplica(v1beta1.DecoderComponent, members[v1beta1.DecoderComponent])
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(engine, decoder).Build()
	for _, tc := range []struct {
		limit string
		allow bool
	}{{"1", false}, {"2", true}} {
		t.Run(tc.limit, func(t *testing.T) {
			isvc := batchService(batchGroupFixture{maxUnavailable: tc.limit}, members)
			allowed, gate, why := EvaluateUpdateGate(t.Context(), c, isvc, v1beta1.EngineComponent,
				batchRevision(v1beta1.EngineComponent, "old"), forwardTarget(isvc, v1beta1.EngineComponent), nil,
				GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
			if allowed != tc.allow {
				t.Fatalf("with a group allowance of %s, allow=%t, gate=%s, reason=%s", tc.limit, allowed, gate, why)
			}
			if !allowed && (gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(why, "instance 3 to start its replacement")) {
				t.Fatalf("expected the group to wait for engine 3 to claim its retry, got %s: %s", gate, why)
			}
		})
	}
}

// A moving engine and its replacement share one slot. Losing its only serving pod spends that slot.
func TestCheckUnavailability_AMovesReplacementRowIsNoInstanceOfItsOwn(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	moving := func(sourceServing bool) *v1beta1.InferenceReplica {
		ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: 4, Phase: v1beta1.OMENativeInstanceCreating, PodCount: 1,
			Operation: &v1beta1.InstanceOperation{ID: "move-target", Type: v1beta1.InstanceOperationMigrate, Step: workloadtypes.MigrateStepCreateSurge, SurgeIndex: ptr.To(int32(1))}})
		ir.Status.Replicas = 5
		source := &ir.Status.InstanceStatuses[1]
		source.Phase = v1beta1.OMENativeInstanceMigrating
		source.Operation = &v1beta1.InstanceOperation{ID: "move", Type: v1beta1.InstanceOperationMigrate, Step: workloadtypes.MigrateStepCreateSurge, SurgeIndex: ptr.To(int32(4))}
		if !sourceServing {
			source.ServingPodCount = 0
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
		}
		return ir
	}
	if allowed, reason := unavailableHold(t, isvc, moving(true), 0); !allowed {
		t.Fatalf("held with %q, want the first start admitted while the moving Instance serves beside its replacement", reason)
	}
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 migrating"
	if allowed, reason := unavailableHold(t, isvc, moving(false), 0); allowed || reason != want {
		t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
	}
	t.Run("a serving move replacement cannot cover another engine's outage", func(t *testing.T) {
		ir := moving(true)
		ir.Status.InstanceStatuses[4].ServingPodCount = 1
		ir.Status.InstanceStatuses[3].Phase = v1beta1.OMENativeInstanceFailed
		ir.Status.InstanceStatuses[3].ServingPodCount = 0
		const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 3 Failed"
		if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
			t.Fatalf("allowed=%v reason=%q, want %q", allowed, reason, want)
		}
		ir.Status.InstanceStatuses[1].ServingPodCount = 0
		ir.Status.ServingReplicas--
		if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
			t.Fatalf("after the source stops, allowed=%v reason=%q, want only the failed engine named", allowed, reason)
		}
	})
}

// Losing every pod of a stopped update spends the group's outage allowance.
func TestCheckUnavailability_AStoppedUpdateWithNoPodsSpendsTheGroupBudget(t *testing.T) {
	t.Parallel()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Status.InstanceStatuses[3] = v1beta1.OMENativeInstanceStatus{
		Index: 3, Phase: v1beta1.OMENativeInstanceFailed,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: ir.Status.UpdateRevision},
	}
	ir.Status.ServingReplicas = 3
	allowed, reason := unavailableHold(t, namedQuarterService(), ir, 0)
	if allowed || !strings.Contains(reason, "current 1") || !strings.Contains(reason, "Instance 3") {
		t.Fatalf("the fourth engine lost every pod of its stopped update: allowed=%v reason=%q", allowed, reason)
	}
}

func TestCheckUnavailability_FourServingEnginesFillTheGroupBesideAStoppedFifth(t *testing.T) {
	t.Parallel()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
		Index: 4, Phase: v1beta1.OMENativeInstanceFailed,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: ir.Status.UpdateRevision},
	})
	allowed, why := unavailableHold(t, namedQuarterService(), ir, 0)
	if !allowed {
		t.Fatalf("all four requested engines serve beside a stopped fifth: %s", why)
	}
}

func TestCheckUnavailability_CountsTheStoppedEngineBesideAFirstRebuild(t *testing.T) {
	t.Parallel()
	engine := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "2", components: []v1beta1.ComponentType{engine}}, nil)
	for _, rebuilding := range []int32{0, 3} {
		ir := batchReplica(engine, batchMemberFixture{desired: 5, strategy: v1beta1.UpdateStrategyRecreatePod})
		ir.Spec.Replicas = ptr.To(int32(4))
		ir.Status.ReadyReplicas, ir.Status.ServingReplicas = 2, 2
		rows := ir.Status.InstanceStatuses
		rows[4].Phase, rows[4].ServingPodCount = v1beta1.OMENativeInstanceFailed, 0
		for _, index := range []int32{0, 3} {
			rows[index] = v1beta1.OMENativeInstanceStatus{
				Index: index, Phase: v1beta1.OMENativeInstanceFailed,
				Operation: &v1beta1.InstanceOperation{
					Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked, TargetRevision: ir.Status.UpdateRevision,
				},
			}
		}
		rows[rebuilding].TargetRevision = ir.Status.UpdateRevision
		allowed, reason := unavailableHold(t, isvc, ir, 0)
		stopped := fmt.Sprintf("Instance %d has no live pod", 3-rebuilding)
		if allowed || !strings.Contains(reason, "current 2") || !strings.Contains(reason, stopped) {
			t.Errorf("with engine %d rebuilding, another drain got allow=%t and reason %q", rebuilding, allowed, reason)
		}
	}
}

// A recreate can clear the running revision. The time the engine entered Ready still shows it served.
func TestCheckUnavailability_AnInstanceThatWasReadyOnceSpendsTheBudgetWithNoRevisionRecorded(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	recreating := func(readyOnce bool) *v1beta1.InferenceReplica {
		ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
		row := &ir.Status.InstanceStatuses[1]
		row.Phase, row.RunningRevision, row.TargetRevision = v1beta1.OMENativeInstanceUpdating, "", ir.Status.UpdateRevision
		row.PodCount, row.ServingPodCount = 0, 0
		if readyOnce {
			row.ReadySince = &metav1.Time{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		}
		row.Operation = &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: ir.Status.UpdateRevision}
		ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
		return ir
	}
	const want = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: Instance 1 being updated"
	if allowed, reason := unavailableHold(t, isvc, recreating(true), 0); allowed || reason != want {
		t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
	}
	if allowed, reason := unavailableHold(t, isvc, recreating(false), 0); !allowed {
		t.Fatalf("held with %q, want the first start admitted beside a first create being rebuilt, which never served", reason)
	}
}

// A scale-down can retire an unstarted engine below the index of a serving engine.
func TestCheckUnavailability_AScaleDownKeepsTheMovedEnginesProtected(t *testing.T) {
	t.Parallel()
	isvc := namedQuarterService()
	ir := batchReplica(v1beta1.EngineComponent, batchMemberFixture{desired: 5, strategy: v1beta1.UpdateStrategyRecreatePod})
	ir.Spec.Replicas = ptr.To(int32(4))
	rows := ir.Status.InstanceStatuses
	rows[1] = v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceDeleting,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationDelete, Step: workloadtypes.DeleteStepDrain}}
	rows[3].Phase = v1beta1.OMENativeInstanceFailed
	rows[3].ServingPodCount = 0
	ir.Status.ServingReplicas = 3
	allowed, reason := unavailableHold(t, isvc, ir, 0)
	if allowed || !strings.Contains(reason, "Instance 3 Failed") {
		t.Fatalf("three of four engines serve while engine 1 leaves: allowed=%v reason=%q", allowed, reason)
	}
}

// A moved engine can keep an index above the desired count. A retiring first start cannot cover its outage.
func TestCheckUnavailability_ANeverServedRowAboveTheCountCancelsNoOutage(t *testing.T) {
	t.Parallel()
	eng := v1beta1.EngineComponent
	isvc := batchService(batchGroupFixture{maxUnavailable: "1", components: []v1beta1.ComponentType{eng}}, nil)
	const held = "unavailable budget 1 exhausted (current 1, in-flight 0, would become 2); counted as unavailable: "
	for _, phase := range []v1beta1.OMENativeInstancePhase{v1beta1.OMENativeInstanceDeleting, v1beta1.OMENativeInstanceCreating} {
		t.Run("Instance 3 Failed beside a never-served row 4 "+string(phase), func(t *testing.T) {
			ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
			down := &ir.Status.InstanceStatuses[3]
			down.Phase, down.ServingPodCount = v1beta1.OMENativeInstanceFailed, 0
			extra := v1beta1.OMENativeInstanceStatus{Index: 4, Phase: phase, PodCount: 1}
			if phase == v1beta1.OMENativeInstanceDeleting {
				extra.Operation = &v1beta1.InstanceOperation{ID: "retire", Type: v1beta1.InstanceOperationDelete, Step: workloadtypes.DeleteStepDrain}
			} else {
				extra.Operation = &v1beta1.InstanceOperation{ID: "create", Type: v1beta1.InstanceOperationCreate, Step: "CreatePods", TargetRevision: ir.Status.UpdateRevision}
			}
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, extra)
			ir.Status.Replicas = 5
			ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
			want := held + "Instance 3 Failed"
			if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
				t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
			}
		})
	}
	t.Run("an Instance a move left above the count is down", func(t *testing.T) {
		ir := batchReplica(eng, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategyRecreatePod})
		moved := ir.Status.InstanceStatuses[1]
		moved.Index, moved.Phase, moved.ServingPodCount = 4, v1beta1.OMENativeInstanceFailed, 0
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses[:1], ir.Status.InstanceStatuses[2:]...)
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, moved)
		ir.Status.ServingReplicas, ir.Status.ReadyReplicas = 3, 3
		want := held + "Instance 4 Failed"
		if allowed, reason := unavailableHold(t, isvc, ir, 0); allowed || reason != want {
			t.Fatalf("allowed=%v reason=%q, want the hold %q", allowed, reason, want)
		}
	})
}

func TestCheckUnavailability_LastSourcePodLeftBeforeTheStatusWrite(t *testing.T) {
	t.Parallel()
	ir := drainFirstGangRoll(gangRollFixture{desired: 4, open: 1, failed: 1}, true)
	ir.Spec.Runners[1].Size++
	// Two peers and the replacement serve with three pods each. The source
	// still reports its two old pods, although both have left.
	for _, index := range []int{2, 3, 4} {
		row := &ir.Status.InstanceStatuses[index]
		row.PodCount, row.ServingPodCount = 3, 3
		if index != 4 {
			row.RunningRevision = ir.Status.UpdateRevision
		}
	}
	saved := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Namespace: ir.Namespace, Name: ir.Status.CurrentRevision, Annotations: map[string]string{query.AnnotationWorkerSize: "1"},
	}}
	tests := []struct {
		name    string
		objects []client.Object
		reason  string
	}{
		{"recorded width", []client.Object{ir, saved}, "counted as unavailable: Instance 1 Failed"},
		{"width unavailable", []client.Object{ir}, "cannot determine how many pods served together"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(tc.objects...).Build()
			service := namedQuarterService()
			ctx := ResolveGateContext(t.Context(), c, service, v1beta1.EngineComponent)
			ctx.ComponentPods = func() ([]*corev1.Pod, error) {
				var live []*corev1.Pod
				member := passFleetMember{component: v1beta1.EngineComponent, instances: 5, workers: 2}
				for _, pod := range passFleetPods(service, ir, member) {
					index, _ := query.InstanceIdxFromLabels(pod)
					if index >= 2 {
						pod.Labels[query.LabelRevisionHash] = "target"
						pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: query.InstancePodCountEnv, Value: "3"}}
						live = append(live, pod)
					}
				}
				return live, nil
			}
			if allowed, reason := ctx.CheckUnavailability(0); allowed || !strings.Contains(reason, tc.reason) {
				t.Fatalf("three of four gangs serve: allowed=%v reason=%q", allowed, reason)
			}
		})
	}
}
