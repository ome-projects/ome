package escalation_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Escalation-pass guards: the pass decides the Failed transition from
// snapshot evidence, and it must never stamp Failed over an Instance
// whose blamed pod set is actually serving (the stale-bookkeeping /
// wedged-Operation shape), while still firing identically for a
// genuinely wedged pod set.

// TestEscalation_DeadlineElapsedButServing_NoFailedStamp pins the
// Failed-while-serving guard: an Instance whose Operation.Deadline has
// elapsed but whose pods are all present, Ready AND serving must NOT be
// stamped Failed (no mutation, no WarnInstanceFailed, no RetryBlock).
// Stamping Failed over a serving workload is a status lie — the pods
// are fine, only the Operation bookkeeping is stale.
func TestEscalation_DeadlineElapsedButServing_NoFailedStamp(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseUpdating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			TargetRevision: "own-engine-newhash",
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {servingPod("engine-0-default-0")}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating (serving Instance must not be stamped Failed)", rec.store[0].Phase)
	}
	if rec.store[0].Operation == nil {
		t.Errorf("Operation: got nil want untouched (guard skips the Instance entirely)")
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none", rec.blocks)
	}
}

// TestEscalation_DeadlineElapsedBelowDesiredServing_StillEscalates pins
// the guard's bound: pods serving but FEWER than desired do not prove
// health — the deadline expiry still fires (a partially-serving gang
// that never converged is exactly what InstanceReadyTimeout bounds).
//
// Cells: instance/Create/CreatePods/timer.operationDeadline/before
func TestEscalation_DeadlineElapsedBelowDesiredServing_StillEscalates(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 2,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationCreate,
			Deadline: metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 2),
		map[int32][]*corev1.Pod{0: {servingPod("engine-0-leader-0")}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed (1/2 serving is not converged)", rec.store[0].Phase)
	}
	if len(rec.warns) != 1 {
		t.Errorf("WarnInstanceFailed: got %v want one call", rec.warns)
	}
}

// TestEscalation_StuckPodNotServing_IdenticalDispositionOutcome pins the
// evidence-driven fast path: a genuinely stuck pod (ImagePullBackOff
// past grace, not serving) on a single-pod Update attempt still lands
// the full disposition outcome — RetryBlock for the attempt's target
// revision, Operation cleared, Phase=Failed, one operator warning.
func TestEscalation_StuckPodNotServing_IdenticalDispositionOutcome(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseUpdating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           workloadtypes.UpdateStepDrain,
			TargetRevision: "own-engine-badhash",
			Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
		},
	}}
	input, rec := escalationFixture(insts)
	input.StuckPodGrace = time.Second

	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-default-1",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
			}},
		},
	}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {stuck}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", rec.store[0].Phase)
	}
	if op := rec.store[0].Operation; !workloadtypes.OperationParked(op) || op.Waiting != string(workloadtypes.RolloutHoldGateHeld) {
		t.Errorf("Operation: got %+v want the attempt parked under the hold (its pod is alive)", op)
	}
	if len(rec.blocks) != 1 || rec.blocks[0].TargetRevision != "own-engine-badhash" {
		t.Errorf("RetryBlock: got %+v want one block for own-engine-badhash", rec.blocks)
	}
	if len(rec.warns) != 1 {
		t.Errorf("WarnInstanceFailed: got %v want one call", rec.warns)
	}
}

// TestEscalation_SinglePodSurgeRelocatesTheFailedTarget pins the
// source/target split for a single-pod SurgeThenDrain attempt. The healthy
// source and failed target share one Instance index, but relocation evidence
// must name only the target's node so the retry can be rendered away from it.
func TestEscalation_SinglePodSurgeRelocatesTheFailedTarget(t *testing.T) {
	now := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	fc := clocktesting.NewFakeClock(now)
	// The target revision serves on Instance 1, so the replacement's
	// failure may be its node's.
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseUpdating,
		PodCount: 2,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           workloadtypes.UpdateStepSurge,
			TargetRevision: "own-engine-targethash",
			StartedAt:      metav1.NewTime(now.Add(-time.Minute)),
			Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
		},
	}, servingRowOn(1, "own-engine-targethash")}
	c := fakeLedgerClient(t)
	input, rec := dispositionFixtureInput(fc, &insts, "own-engine-targethash", nil, ledgerOwnerCM())
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
	input.StuckPodGrace = time.Second
	input.Disposition.AutoMigrateMaxAttempts = 3

	source := servingPod("engine-0-default-0")
	source.Spec.NodeName = "node-source"
	target := waitingPod("engine-0-default-1", "CreateContainerError", "node-target", now.Add(-time.Minute))

	plan := singleInstancePlan(0, 1)
	plan.MigrationMode = workloadtypes.MigrationModeAuto
	if err := runEscalationPass(t, workloadtypes.Deps{Client: c, Clock: fc}, input, plan,
		map[int32][]*corev1.Pod{0: {source, target}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	ledger := loadLedger(t, c)
	if len(ledger.Entries) != 1 || ledger.Entries[0].FromNode != "node-target" {
		t.Fatalf("relocation entries: got %+v want one directive for node-target", ledger.Entries)
	}
	if insts[0].Phase != workloadtypes.InstancePhaseFailed || insts[0].Operation != nil {
		t.Fatalf("instance: got Phase=%q Operation=%+v want Failed with no operation", insts[0].Phase, insts[0].Operation)
	}
	if insts[0].LastFailure == nil || insts[0].LastFailure.PodName != target.Name ||
		insts[0].LastFailure.Reason != "CreateContainerError" {
		t.Fatalf("LastFailure: got %+v want target pod CreateContainerError", insts[0].LastFailure)
	}
	if len(rec.blockCalls) != 0 {
		t.Fatalf("RetryBlocks: got %+v want none for ambiguous node-local failure", rec.blockCalls)
	}
}

// createAttemptRevision is the revision the Create attempts below build.
const createAttemptRevision = "own-engine-targethash"

// createAttempt is a single-pod Create attempt at createAttemptRevision and
// its pod on node-a, created when the attempt opened and waiting in
// CreateContainerError. Migration is automatic with relocation budget left
// and the revision has a retry policy, so a failed attempt either steers
// its rebuild off node-a (the revision serves on a sibling) or counts as a
// failed attempt of the revision (it serves nowhere).
type createAttempt struct {
	fc    *clocktesting.FakeClock
	insts []workloadtypes.InstanceStatus
	input workloadtypes.ReconcileInput
	rec   *dispositionRecorders
	c     client.Client
	pod   *corev1.Pod
}

func newCreateAttempt(t *testing.T, now, started, deadline time.Time, message string, served bool) *createAttempt {
	t.Helper()
	a := &createAttempt{fc: clocktesting.NewFakeClock(now), c: fakeLedgerClient(t)}
	a.insts = []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationCreate,
			Step:           status.CreateStepCreatePods,
			TargetRevision: createAttemptRevision,
			StartedAt:      metav1.NewTime(started),
			Deadline:       metav1.NewTime(deadline),
		},
	}}
	if served {
		a.insts = append(a.insts, servingRowOn(1, createAttemptRevision))
	}
	retry := &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}
	a.input, a.rec = dispositionFixtureInput(a.fc, &a.insts, createAttemptRevision, retry, ledgerOwnerCM())
	a.input.StuckPodGrace = time.Minute
	a.input.Disposition.AutoMigrateMaxAttempts = 3
	a.pod = waitingPod("engine-0-default-0", "CreateContainerError", "node-a", started)
	a.pod.Status.ContainerStatuses[0].State.Waiting.Message = message
	return a
}

// relocations returns the relocation entries the attempt's pass recorded.
func (a *createAttempt) relocations(t *testing.T) []audit.Entry {
	t.Helper()
	return loadLedger(t, a.c).Entries
}

func (a *createAttempt) escalate(t *testing.T) {
	t.Helper()
	plan := singleInstancePlan(0, 1)
	plan.MigrationMode = workloadtypes.MigrationModeAuto
	if err := runEscalationPass(t, workloadtypes.Deps{Client: a.c, Clock: a.fc}, a.input, plan,
		map[int32][]*corev1.Pod{0: {a.pod}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
}

// TestEscalation_CreateStillInFlight_KeepsTheAttemptWaiting checks a create
// the runtime has not finished. When many pods start at once, the runtime
// can take longer than the kubelet's CRI deadline to create a container:
// the kubelet reports CreateContainerError, and its retries find the
// container name still reserved until the first create ends. Five minutes
// in, well past the one-minute grace for a pod in a terminal waiting state,
// the attempt keeps waiting: no node is excluded and no failed attempt is
// counted, whether the revision serves on a sibling or nowhere.
func TestEscalation_CreateStillInFlight_KeepsTheAttemptWaiting(t *testing.T) {
	now := time.Date(2026, 9, 22, 12, 0, 0, 0, time.UTC)
	for _, msg := range []struct{ name, text string }{
		{name: "name still reserved by the first create", text: fixture.CreateReservedMessage},
		{name: "call ran past the CRI deadline", text: "context deadline exceeded"},
		{name: "runtime cancelled the call at its deadline", text: "stream terminated by RST_STREAM with error code: CANCEL"},
	} {
		for _, rev := range []struct {
			name   string
			served bool
		}{{name: "revision serves elsewhere", served: true}, {name: "revision serves nowhere"}} {
			t.Run(msg.name+", "+rev.name, func(t *testing.T) {
				a := newCreateAttempt(t, now, now.Add(-5*time.Minute), now.Add(25*time.Minute), msg.text, rev.served)
				a.escalate(t)

				if entries := a.relocations(t); len(entries) != 0 {
					t.Fatalf("relocation entries: got %+v want none: the runtime is still creating the container", entries)
				}
				if len(a.rec.blockCalls) != 0 {
					t.Fatalf("RetryBlocks: got %+v want none: the attempt has not failed", a.rec.blockCalls)
				}
				if a.insts[0].Phase != workloadtypes.InstancePhaseCreating || a.insts[0].Operation == nil || a.insts[0].LastFailure != nil {
					t.Fatalf("instance: got Phase=%q Operation=%+v LastFailure=%+v want the attempt still Creating", a.insts[0].Phase, a.insts[0].Operation, a.insts[0].LastFailure)
				}
				if len(a.rec.warns) != 0 {
					t.Fatalf("WarnInstanceFailed: got %+v want none", a.rec.warns)
				}
			})
		}
	}
}

// TestEscalation_CreateRefusedByTheRuntime_RelocatesOffTheNode checks every
// other CreateContainerError: a create the runtime refused on this node,
// here because its disk is full, waits past the grace, so the attempt
// ends and its rebuild is steered off the node while the revision serves
// elsewhere.
func TestEscalation_CreateRefusedByTheRuntime_RelocatesOffTheNode(t *testing.T) {
	const refused = "failed to create containerd container: error unpacking image: no space left on device"
	now := time.Date(2026, 9, 22, 12, 0, 0, 0, time.UTC)
	a := newCreateAttempt(t, now, now.Add(-5*time.Minute), now.Add(25*time.Minute), refused, true)
	a.escalate(t)

	if entries := a.relocations(t); len(entries) != 1 || entries[0].FromNode != "node-a" {
		t.Fatalf("relocation entries: got %+v want one directive for node-a", entries)
	}
	if a.insts[0].Phase != workloadtypes.InstancePhaseFailed || a.insts[0].Operation != nil {
		t.Fatalf("instance: got Phase=%q Operation=%+v want Failed with no operation", a.insts[0].Phase, a.insts[0].Operation)
	}
	if lf := a.insts[0].LastFailure; lf == nil || lf.Reason != "CreateContainerError" || lf.Message != refused {
		t.Fatalf("LastFailure: got %+v want the refused create", lf)
	}
	if len(a.rec.blockCalls) != 0 {
		t.Fatalf("RetryBlocks: got %+v want none: the relocation claims the attempt", a.rec.blockCalls)
	}
}

// TestEscalation_GangCreateRefusedOnOneMember_RecordNamesTheRefusedPod checks
// the failure record of a two-pod Create attempt whose first pod's create
// is still running on node-a while the runtime refused the second pod's
// create on node-b. The refused pod ends the attempt, and the record names
// that pod with the runtime's message, not the first pod that shares its
// waiting reason.
func TestEscalation_GangCreateRefusedOnOneMember_RecordNamesTheRefusedPod(t *testing.T) {
	const refused = "failed to create containerd container: error unpacking image: no space left on device"
	now := time.Date(2026, 9, 22, 12, 0, 0, 0, time.UTC)
	started := now.Add(-5 * time.Minute)
	a := newCreateAttempt(t, now, started, now.Add(25*time.Minute), fixture.CreateReservedMessage, false)
	a.insts[0].PodCount = 2
	a.input.ObservedState.InstanceStatuses[0].PodCount = 2
	refusedPod := waitingPod("engine-0-default-1", "CreateContainerError", "node-b", started)
	refusedPod.Status.ContainerStatuses[0].State.Waiting.Message = refused
	plan := singleInstancePlan(0, 2)
	plan.MigrationMode = workloadtypes.MigrationModeAuto
	if err := runEscalationPass(t, workloadtypes.Deps{Client: a.c, Clock: a.fc}, a.input, plan,
		map[int32][]*corev1.Pod{0: {a.pod, refusedPod}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if a.insts[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Fatalf("instance: got Phase=%q want Failed: the refused create ends the attempt", a.insts[0].Phase)
	}
	lf := a.insts[0].LastFailure
	if lf == nil || lf.PodName != refusedPod.Name || lf.Reason != "CreateContainerError" || lf.Message != refused {
		t.Fatalf("LastFailure: got %+v want pod %s with the refused create's message", lf, refusedPod.Name)
	}
}

// TestEscalation_CreateStillInFlightPastTheDeadline_EndsTheAttempt checks the
// bound on that wait: a create the runtime has still not finished when the
// attempt's deadline (instanceReadyTimeout) passes ends the attempt as an
// elapsed deadline. Its rebuild is steered off the node while the revision
// serves elsewhere; otherwise the deadline counts as a failed attempt.
func TestEscalation_CreateStillInFlightPastTheDeadline_EndsTheAttempt(t *testing.T) {
	now := time.Date(2026, 9, 22, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		served bool
	}{{name: "revision serves elsewhere", served: true}, {name: "revision serves nowhere"}} {
		t.Run(tc.name, func(t *testing.T) {
			a := newCreateAttempt(t, now, now.Add(-31*time.Minute), now.Add(-time.Minute), fixture.CreateReservedMessage, tc.served)
			a.escalate(t)

			if a.insts[0].Phase != workloadtypes.InstancePhaseFailed || a.insts[0].Operation != nil {
				t.Fatalf("instance: got Phase=%q Operation=%+v want Failed with no operation", a.insts[0].Phase, a.insts[0].Operation)
			}
			if lf := a.insts[0].LastFailure; lf == nil || lf.Reason != escalation.DeadlineExceededReason {
				t.Fatalf("LastFailure: got %+v want the elapsed deadline", lf)
			}
			entries := a.relocations(t)
			if tc.served {
				if len(entries) != 1 || entries[0].FromNode != "node-a" || len(a.rec.blockCalls) != 0 {
					t.Fatalf("got relocation entries %+v and RetryBlocks %+v want one directive for node-a and no block", entries, a.rec.blockCalls)
				}
				return
			}
			if len(entries) != 0 || len(a.rec.blockCalls) != 1 || a.rec.blockCalls[0].block.Reason != escalation.DeadlineExceededReason {
				t.Fatalf("got relocation entries %+v and RetryBlocks %+v want no directive and the deadline counted once", entries, a.rec.blockCalls)
			}
		})
	}
}

// TestEscalation_SinglePodSurgeDeadlineRelocatesOffTheTargetNode pins the
// deadline path of the same split. The source serves on its own node and
// the replacement sits on another; when the operation deadline ends the
// attempt, the directive must name the replacement's node — the source
// is not the attempt's, so it can neither be blamed nor, by sitting on a
// second node, turn the reading empty and lose the directive. Two shapes
// reach the deadline without the fast escalator: a replacement bound but
// never started, and a wedged one with the stuck-pod grace disabled.
//
// Cells: instance/Update/Surge/timer.operationDeadline/before
func TestEscalation_SinglePodSurgeDeadlineRelocatesOffTheTargetNode(t *testing.T) {
	const oldRev, targetRev = "own-engine-oldhash", "own-engine-targethash"
	now := time.Date(2026, 9, 22, 12, 0, 0, 0, time.UTC)
	label := func(pod *corev1.Pod, rev string) *corev1.Pod {
		pod.Labels = map[string]string{query.LabelRevisionHash: query.RevisionFromName(rev).Hash()}
		return pod
	}
	boundNeverStarted := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-0-default-1", CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour))},
		Spec:       corev1.PodSpec{NodeName: "node-target"},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	for _, tc := range []struct {
		name   string
		target *corev1.Pod
		grace  time.Duration
	}{
		{name: "bound but never started", target: boundNeverStarted, grace: time.Second},
		{name: "wedged with the fast escalator disabled", target: waitingPod("engine-0-default-1", "RunContainerError", "node-target", now.Add(-2*time.Hour)), grace: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := clocktesting.NewFakeClock(now)
			insts := []workloadtypes.InstanceStatus{{
				Index:           0,
				Phase:           workloadtypes.InstancePhaseUpdating,
				PodCount:        1,
				RunningRevision: oldRev,
				Operation: &workloadtypes.InstanceOperation{
					Type:           workloadtypes.InstanceOperationUpdate,
					Step:           workloadtypes.UpdateStepSurge,
					TargetRevision: targetRev,
					StartedAt:      metav1.NewTime(now.Add(-2 * time.Hour)),
					Deadline:       metav1.NewTime(now.Add(-time.Hour)),
				},
			}, servingRowOn(1, targetRev)}
			c := fakeLedgerClient(t)
			input, rec := dispositionFixtureInput(fc, &insts, targetRev, nil, ledgerOwnerCM())
			input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
			input.StuckPodGrace = tc.grace
			input.Disposition.AutoMigrateMaxAttempts = 3

			source := label(servingPod("engine-0-default-0"), oldRev)
			source.Spec.NodeName = "node-source"
			target := label(tc.target.DeepCopy(), targetRev)

			plan := singleInstancePlan(0, 1)
			plan.MigrationMode = workloadtypes.MigrationModeAuto
			if err := runEscalationPass(t, workloadtypes.Deps{Client: c, Clock: fc}, input, plan,
				map[int32][]*corev1.Pod{0: {source, target}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}

			ledger := loadLedger(t, c)
			if len(ledger.Entries) != 1 || ledger.Entries[0].FromNode != "node-target" {
				t.Fatalf("relocation entries: got %+v want one directive for node-target", ledger.Entries)
			}
			if insts[0].Phase != workloadtypes.InstancePhaseFailed || insts[0].Operation != nil {
				t.Fatalf("instance: got Phase=%q Operation=%+v want Failed with no operation", insts[0].Phase, insts[0].Operation)
			}
			if len(rec.blockCalls) != 0 {
				t.Fatalf("RetryBlocks: got %+v want none (the deadline blames no revision)", rec.blockCalls)
			}
		})
	}
}

// TestEscalation_MultiInstanceStamps_OneBatchedWrite pins the batched
// flush: when the adapter wires ApplyInstanceMutations, a
// multi-instance escalation of plain Failed stamps lands in ONE batched
// write — zero per-instance MutateInstance calls — with every warning
// fired after the write, one per instance.
func TestEscalation_MultiInstanceStamps_OneBatchedWrite(t *testing.T) {
	now := time.Now()
	var insts []workloadtypes.InstanceStatus
	for idx := int32(0); idx < 3; idx++ {
		insts = append(insts, workloadtypes.InstanceStatus{
			Index:    idx,
			Phase:    workloadtypes.InstancePhaseRestarting,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:     workloadtypes.InstanceOperationRestart,
				Deadline: metav1.NewTime(now.Add(-time.Hour)),
			},
		})
	}
	store := append([]workloadtypes.InstanceStatus(nil), insts...)
	batchCalls, mutateCalls := 0, 0
	var warns []int32
	warnsBeforeWrite := -1
	input := workloadtypes.ReconcileInput{
		ApplyInstanceMutations: func(_ context.Context, muts []workloadtypes.InstanceMutation) error {
			batchCalls++
			warnsBeforeWrite = len(warns)
			for _, m := range muts {
				for i := range store {
					if store[i].Index == m.Index && m.Mutate(&store[i]) && m.OnCommit != nil {
						m.OnCommit(nil, nil)
					}
				}
			}
			return nil
		},
		MutateInstance: func(_ context.Context, _ int32, _ func(*workloadtypes.InstanceStatus) bool) error {
			mutateCalls++
			return nil
		},
		WarnInstanceFailed: func(idx int32, _, _ string) {
			warns = append(warns, idx)
		},
	}
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
	pods := map[int32][]*corev1.Pod{}
	for _, inst := range insts {
		pods[inst.Index] = []*corev1.Pod{waitingPod("engine-"+strconv.Itoa(int(inst.Index))+"-default-0", "PodInitializing", "node-a", now.Add(-time.Hour))}
	}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, pods); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if batchCalls != 1 {
		t.Errorf("ApplyInstanceMutations calls: got %d want 1 (k stamps must coalesce into one batched write)", batchCalls)
	}
	if mutateCalls != 0 {
		t.Errorf("MutateInstance calls: got %d want 0 (plain stamps must route through the batch)", mutateCalls)
	}
	for i := range store {
		if store[i].Phase != workloadtypes.InstancePhaseFailed {
			t.Errorf("instance %d Phase: got %q want Failed", store[i].Index, store[i].Phase)
		}
		if store[i].Operation == nil {
			t.Errorf("instance %d Operation: got nil want preserved (deadline stamp keeps the Operation)", store[i].Index)
		}
	}
	if len(warns) != 3 {
		t.Errorf("WarnInstanceFailed: got %v want one call per instance", warns)
	}
	if warnsBeforeWrite != 0 {
		t.Errorf("warnings fired before the batched write: got %d want 0 (warn follows its write)", warnsBeforeWrite)
	}
}

// TestEscalation_BatchedWriteFails_NoWarnings pins the flush error
// contract: a failed batched write emits no warnings (same as the
// immediate path — the stamp's warning follows its write) and surfaces
// the error.
func TestEscalation_BatchedWriteFails_NoWarnings(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseRestarting,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationRestart,
			Deadline: metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	warned := 0
	input := workloadtypes.ReconcileInput{
		ApplyInstanceMutations: func(_ context.Context, _ []workloadtypes.InstanceMutation) error {
			return context.DeadlineExceeded
		},
		WarnInstanceFailed: func(_ int32, _, _ string) { warned++ },
	}
	input.ObservedState.InstanceStatuses = insts

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
		map[int32][]*corev1.Pod{0: {waitingPod("engine-0-default-0", "PodInitializing", "node-a", now.Add(-time.Hour))}}); err == nil {
		t.Fatalf("escalation pass: got nil error, want the flush failure surfaced")
	}
	if warned != 0 {
		t.Errorf("WarnInstanceFailed: got %d calls want 0 (no warning without a landed write)", warned)
	}
}

// TestEscalation_DispositionFlushesPendingStamps pins the write-ahead
// preservation: when a buffered plain stamp is followed by a
// disposition-routed instance, the buffer flushes BEFORE the
// disposition's own writes (RetryBlock upsert, then the immediate
// op-clear MutateInstance) so the overall write order matches the
// unbatched pass.
func TestEscalation_DispositionFlushesPendingStamps(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{
		{
			// Buffered: Restart deadline expiry takes the plain stamp.
			Index:    0,
			Phase:    workloadtypes.InstancePhaseRestarting,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:     workloadtypes.InstanceOperationRestart,
				Deadline: metav1.NewTime(now.Add(-time.Hour)),
			},
		},
		{
			// Disposition: single-pod Update attempt with a stuck pod.
			Index:    1,
			Phase:    workloadtypes.InstancePhaseUpdating,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepDrain,
				TargetRevision: "own-engine-badhash",
				Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
			},
		},
	}
	store := append([]workloadtypes.InstanceStatus(nil), insts...)
	var sequence []string
	input := workloadtypes.ReconcileInput{
		ApplyInstanceMutations: func(_ context.Context, muts []workloadtypes.InstanceMutation) error {
			sequence = append(sequence, "batch")
			for _, m := range muts {
				for i := range store {
					if store[i].Index == m.Index {
						m.Mutate(&store[i])
					}
				}
			}
			return nil
		},
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			sequence = append(sequence, "mutate")
			for i := range store {
				if store[i].Index == idx {
					mutate(&store[i])
				}
			}
			return nil
		},
		MutateRetryBlock: func(_ context.Context, _ string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
			sequence = append(sequence, "retryblock")
			b := workloadtypes.RetryBlock{}
			mutate(&b)
			return nil
		},
		WarnInstanceFailed: func(_ int32, _, _ string) {},
	}
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
	input.StuckPodGrace = time.Second

	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-1-default-0",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
			}},
		},
	}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input,
		workloadtypes.ComponentPlan{Instances: []workloadtypes.InstancePlan{
			{Index: 0, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		}},
		map[int32][]*corev1.Pod{
			0: {waitingPod("engine-0-default-0", "PodInitializing", "node-a", now.Add(-time.Hour))},
			1: {stuck},
		}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	// The disposition reads the fresh row through the row seam before it
	// writes anything (the first "mutate" commits nothing), then writes
	// the block ahead of the row.
	want := []string{"batch", "mutate", "retryblock", "mutate"}
	if len(sequence) != len(want) {
		t.Fatalf("write sequence: got %v want %v", sequence, want)
	}
	for i := range want {
		if sequence[i] != want[i] {
			t.Fatalf("write sequence: got %v want %v (pending stamps must flush before the disposition's write-ahead-ordered writes)", sequence, want)
		}
	}
	if store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("instance 0 Phase: got %q want Failed", store[0].Phase)
	}
	if store[1].Phase != workloadtypes.InstancePhaseFailed || !workloadtypes.OperationParked(store[1].Operation) {
		t.Errorf("instance 1: got Phase=%q Operation=%v want Failed with the attempt parked (disposition path)", store[1].Phase, store[1].Operation)
	}
}

// TestEscalation_MigratePair_StuckSurgePod_NotStamped pins the
// migration-authority contract on the FAST path: a migration surge pod
// stuck in a terminal waiting state past the stuck-pod grace must NOT
// stamp either pair side Failed. podsForStuckCheck blames a Migrate
// pair through own-plus-sibling pods, so without the exclusion the
// stuck surge pod fails the healthy still-serving source — and a
// Failed source drops out of migrationSourceIndices, letting the plan
// allocate a phantom index. The migration record's expiry pass owns
// migration failure.
func TestEscalation_MigratePair_StuckSurgePod_NotStamped(t *testing.T) {
	now := time.Now()
	surgeIdx := int32(1)
	sourceIdx := int32(0)
	future := metav1.NewTime(now.Add(30 * time.Minute))
	insts := []workloadtypes.InstanceStatus{
		{
			Index:    0,
			Phase:    workloadtypes.InstancePhaseMigrating,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:        workloadtypes.InstanceOperationMigrate,
				Step:        "CreateSurge",
				RequestUUID: "mig-1",
				SurgeIndex:  &surgeIdx,
				Deadline:    future,
			},
		},
		{
			Index: 1,
			Phase: workloadtypes.InstancePhaseCreating,
			Operation: &workloadtypes.InstanceOperation{
				Type:        workloadtypes.InstanceOperationMigrate,
				Step:        "CreateSurge",
				RequestUUID: "mig-1",
				SurgeIndex:  &sourceIdx,
				Deadline:    future,
			},
		},
	}
	input, rec := escalationFixture(insts)
	input.StuckPodGrace = time.Second

	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-1-default-0",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			}},
		},
	}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input,
		workloadtypes.ComponentPlan{Instances: []workloadtypes.InstancePlan{
			{Index: 0, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		}},
		map[int32][]*corev1.Pod{
			0: {servingPod("engine-0-default-0")},
			1: {stuck},
		}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if got := rec.store[0]; got.Phase != workloadtypes.InstancePhaseMigrating || got.Operation == nil {
		t.Errorf("migration source must be untouched by the stuck-pod fast path; got phase=%q op=%+v", got.Phase, got.Operation)
	}
	if got := rec.store[1]; got.Phase != workloadtypes.InstancePhaseCreating || got.Operation == nil {
		t.Errorf("migration surge must be untouched by the stuck-pod fast path; got phase=%q op=%+v", got.Phase, got.Operation)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none (Migrate pairs are record-owned)", rec.warns)
	}
}

// TestEscalation_GangSurgeSource_GatedAttemptPods_DeadlineSkipped pins
// the gate exemption across the surge pair: a gang-surge SOURCE's
// attempt pods live in its Operation.SurgeIndex bucket, so while they
// queue for admission the source's elapsed deadline must not expire —
// failing it would tear down the queued gang (losing queue position)
// and RetryBlock a healthy target revision.
func TestEscalation_GangSurgeSource_GatedAttemptPods_DeadlineSkipped(t *testing.T) {
	now := time.Now()
	surgeIdx := int32(2)
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseUpdating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           "Surge",
			TargetRevision: "own-engine-newhash",
			SurgeIndex:     &surgeIdx,
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	gated := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-2-default-0",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
		},
	}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{
			0: {servingPod("engine-0-default-0")},
			2: {gated},
		}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating (queued attempt pods must park the source's deadline, not expire it)", rec.store[0].Phase)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none", rec.blocks)
	}
}

// A Restart attempt whose Operation.Deadline elapsed is not disposable:
// the stamp lands Phase=Failed with the Operation PRESERVED (a Restart
// parked at Failed is a spent attempt the gang trigger may re-arm) and a
// bare DeadlineExceeded LastFailure when no pod names a better cause.
//
// Cells: instance/Restart/Drain/timer.operationDeadline/before
func TestEscalation_RestartDeadlineElapsed_FailsInstance(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:       0,
		Incarnation: 2,
		Phase:       workloadtypes.InstancePhaseRestarting,
		PodCount:    1,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationRestart,
			Step:     "Drain",
			Deadline: metav1.NewTime(now.Add(-time.Minute)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {waitingPod("engine-0-default-0", "PodInitializing", "node-a", now.Add(-time.Hour))}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", got.Phase)
	}
	if got.Operation == nil || got.Operation.Type != workloadtypes.InstanceOperationRestart {
		t.Errorf("Operation: got %+v want the Restart attempt preserved", got.Operation)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != escalation.DeadlineExceededReason {
		t.Errorf("LastFailure: got %+v want Reason=%s", got.LastFailure, escalation.DeadlineExceededReason)
	}
	if len(rec.warns) != 1 {
		t.Errorf("WarnInstanceFailed: got %v want one call", rec.warns)
	}
}

// The deadline backstop writes the Failed row with its operation kept and
// no deadline on it, while a sibling attempt whose clock still runs is left
// alone with its deadline: a Failed row is outside every pass that reads
// the clock, a live attempt is inside them.
func TestEscalation_RestartDeadlineElapsed_FailedRowCarriesNoDeadline(t *testing.T) {
	now := time.Now()
	live := metav1.NewTime(now.Add(20 * time.Minute))
	insts := []workloadtypes.InstanceStatus{
		{Index: 0, Incarnation: 2, Phase: workloadtypes.InstancePhaseRestarting, PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationRestart, Step: "Drain", RetryCount: 1,
				Deadline: metav1.NewTime(now.Add(-time.Minute))}},
		{Index: 1, Incarnation: 2, Phase: workloadtypes.InstancePhaseRestarting, PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationRestart, Step: "Drain", Deadline: live}},
	}
	input, rec := escalationFixture(insts)
	plan := workloadtypes.ComponentPlan{Instances: []workloadtypes.InstancePlan{
		{Index: 0, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		{Index: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
	}}
	pods := map[int32][]*corev1.Pod{
		0: {waitingPod("engine-0-default-0", "PodInitializing", "node-a", now.Add(-time.Hour))},
		1: {waitingPod("engine-1-default-0", "PodInitializing", "node-a", now.Add(-time.Minute))},
	}
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, plan, pods); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	ended := rec.store[0]
	if ended.Phase != workloadtypes.InstancePhaseFailed || ended.Operation == nil || ended.Operation.Type != workloadtypes.InstanceOperationRestart {
		t.Fatalf("row 0 = %+v, want Failed with the Restart kept", ended)
	}
	if !ended.Operation.Deadline.IsZero() {
		t.Errorf("row 0 deadline = %v, want none on a Failed row", ended.Operation.Deadline)
	}
	if ended.Operation.RetryCount != 1 || ended.Operation.Step != "Drain" {
		t.Errorf("row 0 operation = %+v, want the step and retry count kept", *ended.Operation)
	}
	kept := rec.store[1]
	if kept.Phase != workloadtypes.InstancePhaseRestarting || kept.Operation == nil || !kept.Operation.Deadline.Equal(&live) {
		t.Errorf("row 1 = %+v, want Restarting with its deadline %v untouched", kept, live)
	}
	if len(rec.warns) != 1 {
		t.Errorf("WarnInstanceFailed: got %v want one call", rec.warns)
	}
}

// A Restart's elapsed deadline parks a set, and the pass reads which set
// there is off the live pods, not off the observation the deadline was
// judged on: the repair's drain may have deleted that set since. With the
// set gone, or deleting inside its own deletion deadline, the stamp waits
// and the row keeps its repair; with a pod live — the drain not finished,
// the rebuilt set present, or a pod deleting past its own deletion
// deadline, which no delete in flight explains and which holds the name
// the rebuild needs — the row parks with the Restart preserved.
//
// Cells: instance/Restart/Drain/timer.operationDeadline/before, instance/Restart/Drain/pod.stuckTerminating/before
func TestEscalation_RestartDeadlineParksOnlyALiveSet(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name  string
		live  []*corev1.Pod
		parks bool
	}{
		{name: "the drained set is gone", live: nil, parks: false},
		{name: "the drained set is terminating", live: []*corev1.Pod{terminating(incarnationPod("engine-0-default-0", 1, now))}, parks: false},
		{name: "the drain has not finished", live: []*corev1.Pod{incarnationPod("engine-0-default-0", 1, now)}, parks: true},
		{name: "the rebuilt set exists", live: []*corev1.Pod{terminating(incarnationPod("engine-0-default-0", 1, now)), incarnationPod("engine-0-default-0-r", 2, now)}, parks: true},
		{name: "the drained set is terminating past its own deletion deadline", live: []*corev1.Pod{terminatingOverdue(incarnationPod("engine-0-default-0", 1, now))}, parks: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{{
				Index:       0,
				Incarnation: 2,
				Phase:       workloadtypes.InstancePhaseRestarting,
				PodCount:    1,
				Operation: &workloadtypes.InstanceOperation{
					Type:     workloadtypes.InstanceOperationRestart,
					Step:     "Drain",
					Deadline: metav1.NewTime(now.Add(-time.Minute)),
				},
			}}
			input, rec := escalationFixture(insts)
			input.Key = workloadtypes.Key{Namespace: "ns", OwnerName: "own", Component: workloadtypes.ComponentEngine}
			objs := make([]client.Object, 0, len(tc.live))
			for _, pod := range tc.live {
				objs = append(objs, pod)
			}
			deps := workloadtypes.Deps{APIReader: fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objs...).Build()}
			plan := singleInstancePlan(0, 1)
			plan.Component = workloadtypes.ComponentEngine

			// The observation predates the drain's delete: the old pod reads live.
			observed := incarnationPod("engine-0-default-0", 1, now)
			if err := runEscalationPass(t, deps, input, plan, map[int32][]*corev1.Pod{0: {observed}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}

			got := rec.store[0]
			if got.Operation == nil || got.Operation.Type != workloadtypes.InstanceOperationRestart {
				t.Fatalf("Operation: got %+v want the Restart kept either way", got.Operation)
			}
			if !tc.parks {
				if got.Phase != workloadtypes.InstancePhaseRestarting {
					t.Errorf("Phase: got %q want Restarting, the repair still owns the set", got.Phase)
				}
				if len(rec.warns) != 0 {
					t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
				}
				return
			}
			if got.Phase != workloadtypes.InstancePhaseFailed {
				t.Errorf("Phase: got %q want Failed", got.Phase)
			}
			if len(rec.warns) != 1 {
				t.Errorf("WarnInstanceFailed: got %v want one call", rec.warns)
			}
		})
	}
}

// DeadlineExceeded is outside the terminal waiting set, so the fast
// escalation never fires on it: a Restart whose pod holds that reason
// past the stuck-pod grace keeps its step and waits out its own
// operation deadline. A terminal reason on the same shape does escalate,
// which is what makes the negative meaningful.
//
// Cells: instance/Restart/Drain/pod.waiting[DeadlineExceeded]/before
func TestEscalation_RestartDeadlineExceededWaiting_NoFastFail(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		reason string
		want   workloadtypes.InstancePhase
	}{
		{reason: escalation.DeadlineExceededReason, want: workloadtypes.InstancePhaseRestarting},
		{reason: "CrashLoopBackOff", want: workloadtypes.InstancePhaseFailed},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{{
				Index:       0,
				Incarnation: 2,
				Phase:       workloadtypes.InstancePhaseRestarting,
				PodCount:    1,
				Operation: &workloadtypes.InstanceOperation{
					Type:     workloadtypes.InstanceOperationRestart,
					Step:     "Drain",
					Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
				},
			}}
			input, rec := escalationFixture(insts)
			input.StuckPodGrace = time.Second

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
				map[int32][]*corev1.Pod{0: {waitingPod("engine-0-default-0", tc.reason, "node-a", now.Add(-time.Hour))}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}

			if rec.store[0].Phase != tc.want {
				t.Errorf("Phase: got %q want %q", rec.store[0].Phase, tc.want)
			}
			if tc.want == workloadtypes.InstancePhaseRestarting {
				if rec.store[0].Operation == nil {
					t.Errorf("Operation: got nil want the in-flight Restart untouched")
				}
				if len(rec.warns) != 0 {
					t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
				}
			}
		})
	}
}

// TestEscalation_AdmissionGatedInstance_DeadlineSkipped pins the gated
// skip: an Instance whose pod is still held by an admission scheduling
// gate is queued, not stuck — an elapsed deadline observed before the
// parking step zeroes it must not expire the Instance.
func TestEscalation_AdmissionGatedInstance_DeadlineSkipped(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationCreate,
			Deadline: metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	gated := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-default-0",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
		},
	}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {gated}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseCreating {
		t.Errorf("Phase: got %q want Creating (gated Instance is queued, not stuck)", rec.store[0].Phase)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
}

// TestEscalation_DrainingPodDoesNotMaskStuckReplacement pins the
// capacity reading's deleting-pod rule from three sides. A completed
// surge leaves the drained source next to its serving replacement, so a
// deleting pod must not disqualify an otherwise healthy set (a); but it
// proves nothing on its own, so it cannot cover the desired count (b),
// and it cannot vouch for a replacement the set is actually waiting on
// (c). Only (a) suppresses escalation.
//
// Cells: instance/Update/SurgeDrain/pod.terminating[source]/before, instance/Update/SurgeDrain/pod.phaseTerminal[Failed]/before, instance/Update/SurgeDrain/timer.operationDeadline/before
func TestEscalation_DrainingPodDoesNotMaskStuckReplacement(t *testing.T) {
	now := time.Now()
	deleting := func(pod *corev1.Pod) *corev1.Pod {
		ts := metav1.NewTime(now.Add(-time.Minute))
		pod.DeletionTimestamp = &ts
		pod.Finalizers = []string{"ome.io/test"}
		return pod
	}
	terminalPod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				Conditions: []corev1.PodCondition{
					{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
					{Type: "ome.io/serving", Status: corev1.ConditionTrue},
				},
			},
		}
	}
	surgeDrainInstance := func() []workloadtypes.InstanceStatus {
		return []workloadtypes.InstanceStatus{{
			Index:    0,
			Phase:    workloadtypes.InstancePhaseUpdating,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurgeDrain,
				TargetRevision: "own-engine-newhash",
				Deadline:       metav1.NewTime(now.Add(-time.Hour)),
			},
		}}
	}

	cases := []struct {
		name     string
		pods     []*corev1.Pod
		escalate bool
	}{
		{
			name:     "drained source beside its serving replacement",
			pods:     []*corev1.Pod{deleting(servingPod("engine-0-default-0")), servingPod("engine-0-default-1")},
			escalate: false,
		},
		{
			name:     "deleting pod alone cannot cover the desired count",
			pods:     []*corev1.Pod{deleting(servingPod("engine-0-default-0"))},
			escalate: true,
		},
		{
			name:     "drain in flight beside a terminal replacement",
			pods:     []*corev1.Pod{deleting(servingPod("engine-0-default-0")), terminalPod("engine-0-default-1")},
			escalate: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input, rec := escalationFixture(surgeDrainInstance())
			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
				map[int32][]*corev1.Pod{0: tc.pods}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			failed := rec.store[0].Phase == workloadtypes.InstancePhaseFailed
			if failed != tc.escalate {
				t.Fatalf("Phase: got %q (escalated=%v) want escalated=%v", rec.store[0].Phase, failed, tc.escalate)
			}
			want := 0
			if tc.escalate {
				want = 1
			}
			if len(rec.warns) != want {
				t.Errorf("WarnInstanceFailed: got %v want %d call(s)", rec.warns, want)
			}
		})
	}
}

// TestEscalation_SourceTheSurgeDrainedCountsBesideItsServingReplacement
// pins the drained-source rule of the fully-serving reading. The surge
// takes its source out of rotation under its own writer a whole endpoint
// convergence ahead of deleting it, so inside that window the source is
// read like a deleting pod: it does not disqualify a set whose
// replacement serves (a), covers no desired slot on its own (b), vouches
// for no terminal replacement (c), and a source some other writer took
// out is not the surge's drain (d). Only (a) suppresses escalation.
//
// Cells: instance/Update/SurgeDrain/timer.operationDeadline/before
func TestEscalation_SourceTheSurgeDrainedCountsBesideItsServingReplacement(t *testing.T) {
	now := time.Now()
	const drainKey = "update-surge-drain-0-1"
	terminalPod := func(name string) *corev1.Pod {
		pod := servingPod(name)
		pod.Status.Phase = corev1.PodFailed
		return pod
	}
	surgeDrainInstance := func() []workloadtypes.InstanceStatus {
		return []workloadtypes.InstanceStatus{{
			Index:    0,
			Phase:    workloadtypes.InstancePhaseUpdating,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurgeDrain,
				TargetRevision: "own-engine-newhash",
				Deadline:       metav1.NewTime(now.Add(-time.Hour)),
			},
		}}
	}

	cases := []struct {
		name     string
		pods     []*corev1.Pod
		escalate bool
	}{
		{
			name:     "source the surge drained beside its serving replacement",
			pods:     []*corev1.Pod{heldOutOfRotationBy("engine-0-default-0", podreadiness.WriterUpdateSurgeDrain, drainKey), servingPod("engine-0-default-1")},
			escalate: false,
		},
		{
			name:     "source the surge drained cannot cover the desired count alone",
			pods:     []*corev1.Pod{heldOutOfRotationBy("engine-0-default-0", podreadiness.WriterUpdateSurgeDrain, drainKey)},
			escalate: true,
		},
		{
			name:     "source the surge drained beside a terminal replacement",
			pods:     []*corev1.Pod{heldOutOfRotationBy("engine-0-default-0", podreadiness.WriterUpdateSurgeDrain, drainKey), terminalPod("engine-0-default-1")},
			escalate: true,
		},
		{
			name:     "source another writer took out beside the serving replacement",
			pods:     []*corev1.Pod{heldOutOfRotationBy("engine-0-default-0", podreadiness.WriterDeleteDrain, "0"), servingPod("engine-0-default-1")},
			escalate: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input, rec := escalationFixture(surgeDrainInstance())
			// An ending past the drain step writes the source's serving
			// gate, so the pass needs a store it can write the pods to.
			plan, byIdx := singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: tc.pods}
			deps := workloadtypes.Deps{Client: escalation.ObservedPodClientForTest(input, plan, byIdx)}
			if err := runEscalationPass(t, deps, input, plan, byIdx); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			failed := rec.store[0].Phase == workloadtypes.InstancePhaseFailed
			if failed != tc.escalate {
				t.Fatalf("Phase: got %q (escalated=%v) want escalated=%v", rec.store[0].Phase, failed, tc.escalate)
			}
			want := 0
			if tc.escalate {
				want = 1
			}
			if len(rec.warns) != want {
				t.Errorf("WarnInstanceFailed: got %v want %d call(s)", rec.warns, want)
			}
		})
	}
}

// Cells: instance/Update/Surge/spec.pauseTrue/before
func TestEscalation_PausedHoldSkipsStuckPodFastPath(t *testing.T) {
	now := time.Now()
	insts := func(waiting string) []workloadtypes.InstanceStatus {
		return []workloadtypes.InstanceStatus{{
			Index:    0,
			Phase:    workloadtypes.InstancePhaseUpdating,
			PodCount: 1,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurge,
				TargetRevision: "own-engine-badhash",
				Waiting:        waiting,
				Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
			},
		}}
	}
	stuck := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "engine-0-default-1",
				CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "main",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
				}},
			},
		}
	}

	input, rec := escalationFixture(insts(workloadtypes.WaitingReasonPaused))
	input.StuckPodGrace = time.Second
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {stuck()}}); err != nil {
		t.Fatalf("escalation pass (held): %v", err)
	}
	if rec.store[0].Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("held Phase: got %q want Updating (an operator holds the row)", rec.store[0].Phase)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}

	input, rec = escalationFixture(insts(""))
	input.StuckPodGrace = time.Second
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {stuck()}}); err != nil {
		t.Fatalf("escalation pass (released): %v", err)
	}
	if rec.store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("released Phase: got %q want Failed", rec.store[0].Phase)
	}

	// The guard is scoped to the pause token, so a row whose surge took
	// the token over to report its source out of rotation is still the
	// pass's business once the pause is cleared.
	input, rec = escalationFixture(insts(workloadtypes.WaitingReasonSourceUnrouted))
	input.StuckPodGrace = time.Second
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {stuck()}}); err != nil {
		t.Fatalf("escalation pass (unrouted): %v", err)
	}
	if rec.store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("unrouted Phase: got %q want Failed (the pause guard must not cover it)", rec.store[0].Phase)
	}
}

// TestEscalation_UnroutedSourceDoesNotExemptAWedgedSurge: the
// failed-while-serving guard exempts an Instance whose pod set reads
// healthy, and pod conditions alone can read healthy while nothing is in
// rotation. A surge that has reported its source out of rotation is
// exactly that case, so the exemption must not apply and the wedged pod
// must still escalate.
//
// Cells: instance/Update/Surge/pod.servingOff[source]/before, instance/Update/Surge/endpoint.rotationOut[source]/before
func TestEscalation_UnroutedSourceDoesNotExemptAWedgedSurge(t *testing.T) {
	insts := surgingInstanceWithWaiting(workloadtypes.WaitingReasonSourceUnrouted)
	input, rec := escalationFixture(insts)
	input.StuckPodGrace = time.Second

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {wedgedButGatedPod("engine-0-default-0", "ImagePullBackOff")}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed (nothing is in rotation to exempt the row)", rec.store[0].Phase)
	}
	if len(rec.warns) != 1 {
		t.Errorf("WarnInstanceFailed: got %v want one call", rec.warns)
	}
}

// TestEscalation_RoutedSourceKeepsTheServingExemption pins the other
// side: with no report of an unrouted source the guard stands, and a row
// whose pods read healthy is left alone whatever the evidence says.
//
// Cells: instance/Update/Surge/pod.servingOff[source]/before
func TestEscalation_RoutedSourceKeepsTheServingExemption(t *testing.T) {
	insts := surgingInstanceWithWaiting("")
	input, rec := escalationFixture(insts)
	input.StuckPodGrace = time.Second

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {wedgedButGatedPod("engine-0-default-0", "ImagePullBackOff")}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseUpdating {
		t.Errorf("Phase: got %q want Updating (a serving pod set is never stamped Failed)", rec.store[0].Phase)
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
}

// The hold arms judge an Instance on pod health alone. A row whose pods
// are all serving releases the token it was parked behind — the PodGroup
// bookkeeping may still say the name is being collected, but a gang
// already in rotation is not waiting on it, and a row left holding a
// stale token has its own deadline parked with it. The stricter capacity
// question, which a source out of rotation answers no, belongs to the
// failed-while-serving exemption alone: it decides what is exempt from
// escalating, never who owns the Waiting token.
//
// Cells: instance/Update/Surge/pod.servingOff[source]/before
func TestEscalation_ServingRowKeepsTheHoldArmsOnPodHealth(t *testing.T) {
	t.Run("gang hold released", func(t *testing.T) {
		input, rec := escalationFixture(surgingInstanceWithWaiting(workloadtypes.WaitingReasonPodGroupTerminating))
		input.Gangs = gangObservations(0, workloadtypes.GangStateTerminating, gangTerminatingMessage)

		if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
			map[int32][]*corev1.Pod{0: {servingPod("engine-0-default-0")}}); err != nil {
			t.Fatalf("escalation pass: %v", err)
		}

		got := rec.store[0]
		if got.Operation == nil || got.Operation.Waiting != "" {
			t.Errorf("Operation.Waiting: got %+v want cleared; serving pods are not waiting on a name", got.Operation)
		}
		if got.Phase != workloadtypes.InstancePhaseUpdating {
			t.Errorf("Phase: got %q want Updating", got.Phase)
		}
	})
	t.Run("rotation report kept", func(t *testing.T) {
		// The source is healthy but out of rotation: the surge's own report
		// stands, and the gang arm reading a Terminating group neither takes
		// the row from it nor ends the attempt.
		input, rec := escalationFixture(surgingInstanceWithWaiting(workloadtypes.WaitingReasonSourceUnrouted))
		input.Gangs = gangObservations(0, workloadtypes.GangStateTerminating, gangTerminatingMessage)
		source := servingPod("engine-0-default-0")
		for i := range source.Status.Conditions {
			if source.Status.Conditions[i].Type == query.ServingConditionType {
				source.Status.Conditions[i].Status = corev1.ConditionFalse
			}
		}

		if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
			map[int32][]*corev1.Pod{0: {source}}); err != nil {
			t.Fatalf("escalation pass: %v", err)
		}

		got := rec.store[0]
		if got.Operation == nil || got.Operation.Waiting != workloadtypes.WaitingReasonSourceUnrouted {
			t.Errorf("Operation.Waiting: got %+v want the report kept; no arm may take a row from it", got.Operation)
		}
		if got.Phase != workloadtypes.InstancePhaseUpdating {
			t.Errorf("Phase: got %q want Updating", got.Phase)
		}
		if len(rec.warns) != 0 {
			t.Errorf("WarnInstanceFailed: got %v want none (the attempt has time left)", rec.warns)
		}
	})
}

// TestEscalation_CorrectiveRevisionDoesNotRideTheFailingSurge: a
// revision edit that lands in the window where the attempt is being ended
// — by its operation deadline or by the stuck-pod fast path — does not
// retarget it. The escalation commits against the revision the surge was
// pinned to, so the blame lands where the evidence is, and the row that
// comes out of it is Failed. From there the corrective revision is a
// different subject: the Failed row owns the decision to re-drive, and
// what it drives is a fresh attempt rather than a continuation.
//
// Cells: instance/Update/Surge/spec.revision/boundary@T-surge-deadline, instance/Update/Surge/spec.revision/after@T-surge-deadline, instance/Update/Surge/spec.revision/boundary@T-surge-stuck, instance/Update/Surge/spec.revision/after@T-surge-stuck
func TestEscalation_CorrectiveRevisionDoesNotRideTheFailingSurge(t *testing.T) {
	const pinned = "llama-70b-engine-pinnedrv"
	now := time.Now()

	// failingSurge is a single-pod surge committed to pinned, with the
	// operator's corrective revision already observed.
	failingSurge := func(deadline time.Time) []workloadtypes.InstanceStatus {
		return []workloadtypes.InstanceStatus{{
			Index:           0,
			Incarnation:     1,
			Phase:           workloadtypes.InstancePhaseUpdating,
			PodCount:        1,
			RunningRevision: "llama-70b-engine-priorrev",
			TargetRevision:  pinned,
			Operation: &workloadtypes.InstanceOperation{
				ID:             "surge-0",
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurge,
				TargetRevision: pinned,
				StartedAt:      metav1.NewTime(now.Add(-time.Hour)),
				Deadline:       metav1.NewTime(deadline),
			},
		}}
	}

	for _, tc := range []struct {
		name     string
		deadline time.Time
		pods     map[int32][]*corev1.Pod
		grace    time.Duration
	}{
		{
			name:     "the operation deadline ends it",
			deadline: now.Add(-time.Minute),
			pods:     map[int32][]*corev1.Pod{0: {waitingPod("engine-0-default-1", "ContainerCreating", "node-a", now.Add(-time.Hour))}},
		},
		{
			name:     "the stuck-pod fast path ends it",
			deadline: now.Add(30 * time.Minute),
			pods:     map[int32][]*corev1.Pod{0: {waitingPod("engine-0-default-1", "ImagePullBackOff", "node-a", now.Add(-time.Hour))}},
			grace:    time.Second,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Boundary: the corrective revision is observed on the very
			// pass that ends the attempt.
			input, rec := escalationFixture(failingSurge(tc.deadline))
			input.StuckPodGrace = tc.grace
			input.ObservedState.UpdateRevision = updateTarget().Name
			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), tc.pods); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			got := rec.store[0]
			if got.Phase != workloadtypes.InstancePhaseFailed {
				t.Fatalf("Phase: got %q want Failed (the stamp is what this window commits)", got.Phase)
			}
			for _, b := range rec.blocks {
				if b.TargetRevision != pinned {
					t.Errorf("RetryBlock subject: got %q want the pinned %q (the edit is not what failed)",
						b.TargetRevision, pinned)
				}
			}

			// After: the row is Failed and the corrective revision drives a
			// fresh attempt, not the surge that just ended.
			in := minimalInput(t)
			forbidMutations(t, &in)
			// The row the escalation just wrote, carried forward.
			failed := rec.store[0]
			failed.RunningRevision = "prior-rev"
			in.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{failed}
			d := planTargetOrFail(t, in, minimalPlan(), updateTarget(),
				planSnapshot(in, map[int32][]*corev1.Pod{0: {enginePod(in.Key.OwnerName, in.Key.Namespace, 0)}}))
			ua := findAction(d, workload.ActionUpdate)
			if ua == nil {
				t.Fatalf("the corrective revision drove nothing from Failed; got %v", actionKinds(d))
			}
			if !ua.Update.Items[0].StartingFresh {
				t.Errorf("update item: got %+v want a fresh attempt, not the ended surge continued", ua.Update.Items[0])
			}
		})
	}
}

// Verifies the escalation pass consults the injected clock for deadline
// expiry:
// one tick before the deadline nothing expires; one tick after, the
// instance fails with DeadlineExceeded. Only possible with a fake clock.

func TestExpireOperations_ExactBoundary(t *testing.T) {
	t0 := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	deadline := t0.Add(30 * time.Minute)
	fc := clocktesting.NewFakeClock(deadline.Add(-time.Second)) // 1s BEFORE

	instances := []workloadtypes.InstanceStatus{{
		Index: 0, Phase: workloadtypes.InstancePhaseCreating,
		Operation: &workloadtypes.InstanceOperation{
			Type:      workloadtypes.InstanceOperationCreate,
			StartedAt: metav1.NewTime(t0), Deadline: metav1.NewTime(deadline),
		},
	}}

	var mutated []int32
	var warned []int32
	input := workloadtypes.ReconcileInput{
		Clock: fc,
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			if mutate(&instances[idx]) {
				mutated = append(mutated, idx)
			}
			return nil
		},
		WarnInstanceFailed: func(idx int32, podName, reason string) {
			warned = append(warned, idx)
		},
	}
	// Same backing slice: the second and third pass observe the prior
	// pass's mutations, like consecutive reconciles would.
	input.ObservedState.InstanceStatuses = instances

	if err := escalation.EscalateFromEvidenceForTest(context.Background(), workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil, nil); err != nil {
		t.Fatalf("expire (before deadline): %v", err)
	}
	if len(mutated) != 0 {
		t.Fatalf("1s before deadline must not expire; mutated %v", mutated)
	}

	// AT the deadline: now.After(deadline) is false — still no expiry.
	fc.SetTime(deadline)
	if err := escalation.EscalateFromEvidenceForTest(context.Background(), workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil, nil); err != nil {
		t.Fatalf("expire (at deadline): %v", err)
	}
	if len(mutated) != 0 {
		t.Fatalf("now == deadline must not expire (After, not !Before); mutated %v", mutated)
	}

	fc.SetTime(deadline.Add(time.Second)) // 1s AFTER
	if err := escalation.EscalateFromEvidenceForTest(context.Background(), workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{}, nil, nil); err != nil {
		t.Fatalf("expire (after deadline): %v", err)
	}
	if len(mutated) != 1 || mutated[0] != 0 {
		t.Fatalf("1s after deadline must expire instance 0; mutated %v", mutated)
	}
	if len(warned) != 1 || warned[0] != 0 {
		t.Fatalf("expiry must emit exactly one operator-facing warning for instance 0; warned %v", warned)
	}
}

// Gate limbo: every container runs and passes its probes, but the pod's
// Ready condition never follows because a readiness gate it declares stays
// unsatisfied. The pod is not eligible for its Service, so every promote bar
// it stands behind waits forever and the operation deadline is the only exit.
// The record that exit leaves must name the gate rather than the clock.

// TestEscalation_DeadlineWithGateNotFoldedPod_NamesTheGate: the deadline
// expires on a Create attempt whose pod passed every probe but never became
// eligible for its Service. The record names the unsatisfied gate. Evidence
// only — the blame is the one the attempt would have taken with no evidence
// at all, because an unsatisfied gate is ambiguous between a gate nobody
// owns and a second writer deliberately holding one.
//
// Cells: instance/Create/CreatePods/timer.operationDeadline/before
func TestEscalation_DeadlineWithGateNotFoldedPod_NamesTheGate(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationCreate,
			TargetRevision: "own-engine-newhash",
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {gateNotFoldedPod("engine-0-default-0", now.Add(-time.Hour))}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", got.Phase)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonReadinessGateNotSatisfied {
		t.Fatalf("LastFailure.Reason: got %+v want %q", got.LastFailure, evidence.ReasonReadinessGateNotSatisfied)
	}
	if !strings.Contains(got.LastFailure.Message, string(podreadiness.ConditionType)) {
		t.Errorf("LastFailure.Message: got %q want the unsatisfied gate named", got.LastFailure.Message)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (an unsatisfied gate is ambiguous, not revision-scoped)", rec.blocks)
	}
}

// TestEscalation_RestartDeadlineWithGateNotFoldedPod_NamesTheGate: the same
// evidence on the repair path. A restart whose rebuilt pod passes its probes
// but never returns to its Service fails on the deadline with the gate named,
// and the attempt keeps the blame it would have had without the evidence.
//
// Cells: instance/Restart/Drain/timer.operationDeadline/before
func TestEscalation_RestartDeadlineWithGateNotFoldedPod_NamesTheGate(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:       0,
		Incarnation: 2,
		Phase:       workloadtypes.InstancePhaseRestarting,
		PodCount:    1,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationRestart,
			Step:     "Drain",
			Deadline: metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {gateNotFoldedPod("engine-0-default-0", now.Add(-time.Hour))}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", got.Phase)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonReadinessGateNotSatisfied {
		t.Fatalf("LastFailure.Reason: got %+v want %q", got.LastFailure, evidence.ReasonReadinessGateNotSatisfied)
	}
	if !strings.Contains(got.LastFailure.Message, string(podreadiness.ConditionType)) {
		t.Errorf("LastFailure.Message: got %q want the unsatisfied gate named", got.LastFailure.Message)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (an unsatisfied gate is ambiguous, not revision-scoped)", rec.blocks)
	}
}

// The other way Ready never follows: the serving gate IS written, and a
// second readiness gate the pod declares stays unsatisfied. The pod reads
// ContainersReady and serving, yet it is in no Service's endpoints, so it
// is not capacity and no exemption may keep it from the deadline.

// TestEscalation_RestartDeadlineWithGateWrittenButNeverReady_NamesTheGate:
// a restart's rebuilt pod passes its probes and receives the serving gate,
// but never becomes Ready because a second readiness gate stays
// unsatisfied. The row is not capacity, so the elapsed deadline fails the
// repair with that gate named and the attempt keeps its blame.
//
// Cells: instance/Restart/Drain/pod.runningNotReady[source]/before, instance/Restart/Drain/timer.operationDeadline/before
func TestEscalation_RestartDeadlineWithGateWrittenButNeverReady_NamesTheGate(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:       0,
		Incarnation: 2,
		Phase:       workloadtypes.InstancePhaseRestarting,
		PodCount:    1,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationRestart,
			Step:     "Drain",
			Deadline: metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {gateWrittenNeverReadyPod("engine-0-default-0", now.Add(-time.Hour))}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Fatalf("Phase: got %q want Failed (a pod the serving gate alone cannot make Ready is not capacity)", got.Phase)
	}
	if got.Operation == nil || got.Operation.Type != workloadtypes.InstanceOperationRestart {
		t.Errorf("Operation: got %+v want the Restart preserved", got.Operation)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonReadinessGateNotSatisfied {
		t.Fatalf("LastFailure.Reason: got %+v want %q", got.LastFailure, evidence.ReasonReadinessGateNotSatisfied)
	}
	if !strings.Contains(got.LastFailure.Message, string(secondReadinessGate)) {
		t.Errorf("LastFailure.Message: got %q want the unsatisfied gate %q named", got.LastFailure.Message, secondReadinessGate)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (an unsatisfied gate is ambiguous, not revision-scoped)", rec.blocks)
	}
}

// TestEscalation_RestartDeadlineWithOneGangMemberNeverReady_NamesItsGate:
// the gang form. One rebuilt member is Ready and serving, the other has
// the serving gate but never becomes Ready, so the set is short of
// rotation and the deadline fails the repair naming that member's gate.
//
// Cells: instance/Restart/Drain/pod.runningNotReady[source]/before, instance/Restart/Drain/timer.operationDeadline/before
func TestEscalation_RestartDeadlineWithOneGangMemberNeverReady_NamesItsGate(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:       0,
		Incarnation: 2,
		Phase:       workloadtypes.InstancePhaseRestarting,
		PodCount:    2,
		Operation: &workloadtypes.InstanceOperation{
			Type:     workloadtypes.InstanceOperationRestart,
			Step:     "Drain",
			Deadline: metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	pods := []*corev1.Pod{
		servingPod("engine-0-leader-0"),
		gateWrittenNeverReadyPod("engine-0-worker-0", now.Add(-time.Hour)),
	}
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 2),
		map[int32][]*corev1.Pod{0: pods}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Fatalf("Phase: got %q want Failed (a gang with a member out of rotation is not capacity)", got.Phase)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonReadinessGateNotSatisfied {
		t.Fatalf("LastFailure.Reason: got %+v want %q", got.LastFailure, evidence.ReasonReadinessGateNotSatisfied)
	}
	if got.LastFailure.PodName != "engine-0-worker-0" {
		t.Errorf("LastFailure.PodName: got %q want the member that never became Ready", got.LastFailure.PodName)
	}
	if !strings.Contains(got.LastFailure.Message, string(secondReadinessGate)) {
		t.Errorf("LastFailure.Message: got %q want the unsatisfied gate %q named", got.LastFailure.Message, secondReadinessGate)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (an unsatisfied gate is ambiguous, not revision-scoped)", rec.blocks)
	}
}

// Running-but-never-Ready limbo: the pod runs every container, the
// kubelet reports no waiting reason, and ContainersReady simply never
// flips. The operation deadline is the only exit, and the record it
// leaves must say what was never ready rather than "the clock ran out".

// TestEscalation_DeadlineWithRunningNotReadyPod_NamesTheProbe: when the
// deadline expires on a single-pod Create attempt whose pod runs but
// never reports ready, the failure record names the unready container
// and the readiness condition. Evidence only — the disposition is the
// one the attempt would have taken with no evidence at all, because a
// pod that runs yet never passes its probes is ambiguous between the
// revision and the node it landed on.
//
// Cells: instance/Create/CreatePods/timer.operationDeadline/before, instance/Create/CreatePods/pod.runningNotReady[source]/before
func TestEscalation_DeadlineWithRunningNotReadyPod_NamesTheProbe(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationCreate,
			TargetRevision: "own-engine-newhash",
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {runningNotReadyPod("engine-0-default-0", now.Add(-time.Hour))}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", got.Phase)
	}
	if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonContainersNotReady {
		t.Fatalf("LastFailure.Reason: got %+v want %q", got.LastFailure, evidence.ReasonContainersNotReady)
	}
	if got.LastFailure.ContainerName != "main" {
		t.Errorf("LastFailure.ContainerName: got %q want the unready container \"main\"", got.LastFailure.ContainerName)
	}
	if !strings.Contains(got.LastFailure.Message, probeMessage) {
		t.Errorf("LastFailure.Message: got %q want the readiness condition message", got.LastFailure.Message)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (readiness limbo is ambiguous, not revision-scoped)", rec.blocks)
	}
}

// TestEscalation_DeadlineWithCrashLoopPod_KeepsAmbiguousBlame: a pod
// backing off is ambiguous between a broken binary and broken hardware,
// so the deadline must not start blaming the revision for it just
// because the pod is also not ready.
//
// Cells: instance/Create/CreatePods/timer.operationDeadline/before
func TestEscalation_DeadlineWithCrashLoopPod_KeepsAmbiguousBlame(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationCreate,
			TargetRevision: "own-engine-newhash",
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	pod := runningNotReadyPod("engine-0-default-0", now.Add(-time.Hour))
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff", Message: "back-off 5m0s"},
	}
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {pod}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", rec.store[0].Phase)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (CrashLoopBackOff stays ambiguous)", rec.blocks)
	}
}

// TestEscalation_RunningNotReadyBeforeDeadline_Untouched: the readiness
// wait itself changes nothing. Only the deadline ends it, so a live
// deadline leaves the attempt alone however long the probes have failed.
//
// Cells: instance/Create/CreatePods/pod.runningNotReady[source]/before
func TestEscalation_RunningNotReadyBeforeDeadline_Untouched(t *testing.T) {
	now := time.Now()
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseCreating,
		PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationCreate,
			TargetRevision: "own-engine-newhash",
			Deadline:       metav1.NewTime(now.Add(time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {runningNotReadyPod("engine-0-default-0", now.Add(-24*time.Hour))}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if rec.store[0].Phase != workloadtypes.InstancePhaseCreating {
		t.Errorf("Phase: got %q want Creating (the deadline is the only exit)", rec.store[0].Phase)
	}
	if len(rec.warns) != 0 || len(rec.blocks) != 0 {
		t.Errorf("writes before the deadline: warns=%v blocks=%v want none", rec.warns, rec.blocks)
	}
}

// TestEscalation_GangDeadlineWithRunningNotReadyPods_NamesTheProbe: a
// gang surge keeps its Operation for the abandon path, and the record it
// leaves behind must still name the readiness failure — that record is
// what the abandon charges the revision's ladder on.
//
// Cells: instance/Update/Surge/timer.operationDeadline/before, instance/Update/Surge/pod.runningNotReady[target]/before
func TestEscalation_GangDeadlineWithRunningNotReadyPods_NamesTheProbe(t *testing.T) {
	now := time.Now()
	surge := int32(1)
	insts := []workloadtypes.InstanceStatus{{
		Index:    0,
		Phase:    workloadtypes.InstancePhaseUpdating,
		PodCount: 2,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           workloadtypes.UpdateStepGangSurgeTarget,
			SurgeIndex:     &surge,
			TargetRevision: "own-engine-newhash",
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 2),
		map[int32][]*corev1.Pod{1: {
			runningNotReadyPod("engine-1-leader-0", now.Add(-time.Hour)),
			runningNotReadyPod("engine-1-worker-0", now.Add(-time.Hour)),
		}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", got.Phase)
	}
	if got.Operation == nil {
		t.Errorf("Operation: got nil want preserved (the abandon path consumes the continuation)")
	}
	if got.LastFailure == nil || got.LastFailure.Reason != evidence.ReasonContainersNotReady {
		t.Fatalf("LastFailure.Reason: got %+v want %q", got.LastFailure, evidence.ReasonContainersNotReady)
	}
	if workloadtypes.IsWorkloadCausedReason(got.LastFailure.Reason) {
		t.Errorf("IsWorkloadCausedReason(%q): got true want false — the abandon must not charge the ladder for an ambiguous failure", got.LastFailure.Reason)
	}
}

// TestEscalation_SurgeDeadlineBlamesTheTargetNotTheSource: a single-pod
// surge shares its Instance index with the source it is replacing, so
// the deadline sees both pods. When the replacement is in readiness
// limbo and the source's probes are flapping too, the EVIDENCE must name
// the replacement — the pod the attempt is about — rather than a source
// that belongs to a superseded revision.
//
// Cells: instance/Update/Surge/timer.operationDeadline/before, instance/Update/Surge/pod.runningNotReady[target]/before
func TestEscalation_SurgeDeadlineBlamesTheTargetNotTheSource(t *testing.T) {
	now := time.Now()
	const targetRev = "own-engine-newhash"
	insts := []workloadtypes.InstanceStatus{{
		Index:           0,
		Phase:           workloadtypes.InstancePhaseUpdating,
		PodCount:        1,
		RunningRevision: "own-engine-oldhash",
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           workloadtypes.UpdateStepSurge,
			TargetRevision: targetRev,
			Deadline:       metav1.NewTime(now.Add(-time.Hour)),
		},
	}}
	input, rec := escalationFixture(insts)
	input.ObservedState.UpdateRevision = targetRev

	// The source is listed first, so a set-wide scan reaches it first.
	source := runningNotReadyPod("engine-0-default-0", now.Add(-2*time.Hour))
	source.Labels = map[string]string{query.LabelRevisionHash: query.RevisionFromName("own-engine-oldhash").Hash()}
	target := runningNotReadyPod("engine-0-default-1", now.Add(-time.Hour))
	target.Labels = map[string]string{query.LabelRevisionHash: query.RevisionFromName(targetRev).Hash()}

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {source, target}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	got := rec.store[0]
	if got.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed (an expired deadline must resolve)", got.Phase)
	}
	if got.Operation != nil {
		t.Errorf("Operation: got %+v want cleared (a single-pod surge is a disposable attempt)", got.Operation)
	}
	if got.LastFailure == nil || got.LastFailure.PodName != target.Name {
		t.Errorf("LastFailure: got %+v want the replacement %s blamed", got.LastFailure, target.Name)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none (readiness limbo blames nobody)", rec.blocks)
	}
}

// A migration pair is owned by its record: the record's Deadline is the
// timeout authority for both rows, and the escalation pass is the place
// that has to respect it. These tests pin the two readings that reach a
// pinned row from this package — the Instance operation deadline, which
// is stamped but never consumed, and the Instance's PodGroup.

// TestEscalation_MigrationPairIgnoresTheInstanceOperationDeadline: both
// rows of a pair carry an operation with a deadline, and both deadlines
// are long past here. Neither ends anything: the fast and the broad
// escalation paths skip the Migrate pin, because failing a healthy
// serving source on a clock the migration does not own would cost
// capacity for a move the record is still driving.
//
// Cells: instance/Migrate/CreateSurge/timer.operationDeadline/before, instance/Migrate/SurgeTarget/timer.operationDeadline/before
func TestEscalation_MigrationPairIgnoresTheInstanceOperationDeadline(t *testing.T) {
	now := time.Now()
	input, rec := escalationFixture(migrationPair(now.Add(-time.Hour)))
	plan := workloadtypes.ComponentPlan{Instances: []workloadtypes.InstancePlan{
		{Index: 0, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
		{Index: 1, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}},
	}}

	// The source is serving and the replacement has not come up: exactly
	// the shape the broad backstop would end on any unpinned row.
	pending := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-1-default-0"},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, plan, map[int32][]*corev1.Pod{
		0: {servingPod("engine-0-default-0")},
		1: {pending},
	}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	for _, s := range rec.store {
		if s.Phase == workloadtypes.InstancePhaseFailed {
			t.Errorf("instance %d: got Failed want the record left in charge of the move", s.Index)
		}
	}
	if len(rec.warns) != 0 {
		t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
	}
	if len(rec.blocks) != 0 {
		t.Errorf("RetryBlock: got %v want none", rec.blocks)
	}
}

// TestHasWedgedPodAgainstCurrent pins the wedged-pod recovery probe:
// disagreement between pod's revision-hash label and currentHash flags
// the wedge; empty currentHash is the no-rollout-ever guard that
// suppresses false fires.
func TestHasWedgedPodAgainstCurrent(t *testing.T) {
	label := "ome.io/revision-hash"
	mk := func(hash string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{label: hash}}}
	}

	cases := []struct {
		name        string
		pods        []*corev1.Pod
		currentHash string
		labelKey    string
		want        bool
	}{
		{name: "empty currentHash never flags", pods: []*corev1.Pod{mk("anything")}, currentHash: "", labelKey: label, want: false},
		{name: "empty labelKey never flags", pods: []*corev1.Pod{mk("anything")}, currentHash: "x", labelKey: "", want: false},
		{name: "all pods match", pods: []*corev1.Pod{mk("x"), mk("x")}, currentHash: "x", labelKey: label, want: false},
		{name: "one pod disagrees", pods: []*corev1.Pod{mk("x"), mk("y")}, currentHash: "x", labelKey: label, want: true},
		{name: "pods missing label are skipped", pods: []*corev1.Pod{{ObjectMeta: metav1.ObjectMeta{}}}, currentHash: "x", labelKey: label, want: false},
		{name: "nil pods are skipped", pods: []*corev1.Pod{nil}, currentHash: "x", labelKey: label, want: false},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if got := escalation.HasWedgedPodAgainstCurrent(tt.pods, tt.currentHash, tt.labelKey); got != tt.want {
				t.Errorf("got %v want %v", got, tt.want)
			}
		})
	}
}

// TestShouldCheckForStuckPods pins the two-path qualifier: transient
// phase + Operation qualifies; wedged-pod (label-hash disagreement)
// qualifies; Failed / Deleting never qualify; empty currentHash
// suppresses the wedged branch.
func TestShouldCheckForStuckPods(t *testing.T) {
	label := "ome.io/revision-hash"
	podWithHash := func(hash string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{label: hash}}}
	}

	cases := []struct {
		name        string
		status      *workloadtypes.InstanceStatus
		pods        []*corev1.Pod
		currentHash string
		want        bool
	}{
		{name: "nil status", status: nil, want: false},
		{name: "Failed never qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseFailed},
			want:   false,
		},
		{name: "Deleting never qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseDeleting},
			want:   false,
		},
		{name: "Creating + Operation qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseCreating, Operation: &workloadtypes.InstanceOperation{}},
			want:   true,
		},
		{name: "Updating + Operation qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseUpdating, Operation: &workloadtypes.InstanceOperation{}},
			want:   true,
		},
		{name: "Restarting + Operation qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseRestarting, Operation: &workloadtypes.InstanceOperation{}},
			want:   true,
		},
		{name: "Migrating + Operation qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseMigrating, Operation: &workloadtypes.InstanceOperation{}},
			want:   true,
		},
		{name: "Creating without Operation falls to wedged-pod check",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseCreating},
			pods:   []*corev1.Pod{podWithHash("x")}, currentHash: "y",
			want: true,
		},
		{name: "Ready + wedged-pod qualifies",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseReady},
			pods:   []*corev1.Pod{podWithHash("y")}, currentHash: "x",
			want: true,
		},
		{name: "Ready + matching pod hash does not qualify",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseReady},
			pods:   []*corev1.Pod{podWithHash("x")}, currentHash: "x",
			want: false,
		},
		{name: "Ready + wedged pod but empty currentHash does not qualify",
			status: &workloadtypes.InstanceStatus{Phase: workloadtypes.InstancePhaseReady},
			pods:   []*corev1.Pod{podWithHash("y")}, currentHash: "",
			want: false,
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if got := escalation.ShouldCheckForStuckPods(tt.status, tt.pods, tt.currentHash, label); got != tt.want {
				t.Errorf("got %v want %v", got, tt.want)
			}
		})
	}
}

// TestEscalateStuckPodFailures_EscalatesAndEmitsEvent pins the
// integration contract for the escalation pass's wedged-pod recovery
// branch: a wedged pod past grace whose revision-hash label disagrees
// with CurrentRevision flips the InstanceStatus Phase to Failed via
// MutateInstance and fires WarnInstanceFailed exactly once.
func TestEscalateStuckPodFailures_EscalatesAndEmitsEvent(t *testing.T) {
	grace := 1 * time.Millisecond

	now := time.Now()
	terminal := corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}
	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-default-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "newhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &terminal}}},
		},
	}

	// Local mirror of the per-Instance status the closure mutates.
	insts := []workloadtypes.InstanceStatus{{Index: 0, Phase: workloadtypes.InstancePhaseReady, RunningRevision: "own-engine-oldhash"}}
	var eventFired struct {
		idx    int32
		pod    string
		reason string
		count  int
	}
	input := workloadtypes.ReconcileInput{
		StuckPodGrace: grace,
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range insts {
				if insts[i].Index == idx {
					mutate(&insts[i])
					return nil
				}
			}
			return nil
		},
		WarnInstanceFailed: func(idx int32, podName, reason string) {
			eventFired.idx = idx
			eventFired.pod = podName
			eventFired.reason = reason
			eventFired.count++
		},
	}
	input.ObservedState.InstanceStatuses = insts
	input.ObservedState.CurrentRevision = "own-engine-oldhash"

	err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
		map[int32][]*corev1.Pod{0: {stuck}})
	if err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if insts[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed", insts[0].Phase)
	}
	if eventFired.count != 1 {
		t.Errorf("event count: got %d want 1", eventFired.count)
	}
	if eventFired.pod != stuck.Name {
		t.Errorf("event pod: got %q want %q", eventFired.pod, stuck.Name)
	}
	if eventFired.reason != "ImagePullBackOff" {
		t.Errorf("event reason: got %q want ImagePullBackOff", eventFired.reason)
	}
}

// TestEscalateStuckPodFailures_GangSurgeAttributedToSource pins the
// gang-surge attribution: a SOURCE Instance whose in-flight surge lives at
// a SEPARATE index must escalate to Failed when the SURGE gang wedges, even
// though the source's own pods are healthy. Without attributing the surge
// index's stuck pods to the source, a bad-revision gang surge hangs the
// rollout at Phase=Updating forever.
func TestEscalateStuckPodFailures_GangSurgeAttributedToSource(t *testing.T) {
	grace := 1 * time.Millisecond

	now := time.Now()
	healthy := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-leader-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "oldhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
	terminal := corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}
	surgeStuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-2-leader-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "badhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &terminal}}},
		},
	}

	surgeIdx := int32(2)
	insts := []workloadtypes.InstanceStatus{{
		Index:           0,
		Phase:           workloadtypes.InstancePhaseUpdating,
		RunningRevision: "own-engine-oldhash",
		Operation: &workloadtypes.InstanceOperation{
			Type:       workloadtypes.InstanceOperationUpdate,
			Step:       "Surge",
			SurgeIndex: &surgeIdx,
		},
	}}
	var eventFired struct {
		idx   int32
		pod   string
		count int
	}
	input := workloadtypes.ReconcileInput{
		StuckPodGrace: grace,
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range insts {
				if insts[i].Index == idx {
					mutate(&insts[i])
					return nil
				}
			}
			return nil
		},
		WarnInstanceFailed: func(idx int32, podName, _ string) {
			eventFired.idx = idx
			eventFired.pod = podName
			eventFired.count++
		},
	}
	input.ObservedState.InstanceStatuses = insts
	input.ObservedState.CurrentRevision = "own-engine-oldhash"

	err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
		map[int32][]*corev1.Pod{0: {healthy}, 2: {surgeStuck}})
	if err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	if insts[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("source Phase: got %q want Failed", insts[0].Phase)
	}
	if eventFired.count != 1 || eventFired.idx != 0 {
		t.Errorf("event: got count=%d idx=%d want count=1 idx=0", eventFired.count, eventFired.idx)
	}
	if eventFired.pod != surgeStuck.Name {
		t.Errorf("event pod: got %q want %q (the wedged surge pod)", eventFired.pod, surgeStuck.Name)
	}
}

// TestEscalateStuckPodFailures_GangSurgeIgnoresFailedSource pins corrective
// rollout behavior: once a replacement gang is in flight, a terminal failure
// on the old source must not be attributed to that surge. Otherwise the gang
// recovery path abandons each new replacement before it can start.
func TestEscalateStuckPodFailures_GangSurgeIgnoresFailedSource(t *testing.T) {
	grace := 1 * time.Millisecond

	now := time.Now()
	oldStuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-leader-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "oldhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
			}},
		},
	}
	replacementHealthy := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-2-leader-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "newhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	replacementStuck := replacementHealthy.DeepCopy()
	replacementStuck.Name = "engine-2-worker-0"
	replacementStuck.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"},
	}

	for _, tc := range []struct {
		name         string
		replacement  []*corev1.Pod
		wantPhase    workloadtypes.InstancePhase
		wantEventPod string
	}{
		{name: "replacement pods not created yet", wantPhase: workloadtypes.InstancePhaseUpdating},
		{name: "replacement pods healthy", replacement: []*corev1.Pod{replacementHealthy}, wantPhase: workloadtypes.InstancePhaseUpdating},
		{name: "replacement pod also stuck", replacement: []*corev1.Pod{replacementStuck}, wantPhase: workloadtypes.InstancePhaseFailed, wantEventPod: replacementStuck.Name},
	} {
		t.Run(tc.name, func(t *testing.T) {
			surgeIdx := int32(2)
			insts := []workloadtypes.InstanceStatus{{
				Index:           0,
				Phase:           workloadtypes.InstancePhaseUpdating,
				RunningRevision: "own-engine-oldhash",
				Operation: &workloadtypes.InstanceOperation{
					Type:       workloadtypes.InstanceOperationUpdate,
					Step:       "Surge",
					SurgeIndex: &surgeIdx,
				},
			}}
			var eventPod string
			input := workloadtypes.ReconcileInput{
				StuckPodGrace: grace,
				MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
					for i := range insts {
						if insts[i].Index == idx {
							mutate(&insts[i])
						}
					}
					return nil
				},
				WarnInstanceFailed: func(_ int32, podName, _ string) { eventPod = podName },
			}
			input.ObservedState.InstanceStatuses = insts
			input.ObservedState.CurrentRevision = "own-engine-newhash"

			err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
				map[int32][]*corev1.Pod{
					0: {oldStuck},
					2: tc.replacement,
				})
			if err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			if insts[0].Phase != tc.wantPhase {
				t.Errorf("source Phase: got %q want %q", insts[0].Phase, tc.wantPhase)
			}
			if eventPod != tc.wantEventPod {
				t.Errorf("event pod: got %q want %q", eventPod, tc.wantEventPod)
			}
		})
	}
}

// TestEscalateStuckPodFailures_UpdateAttemptIgnoresTheWedgedSource pins
// the single-pod half of the rule the gang surge already follows: an
// update attempt is judged on the pods that carry its revision. The pod
// it replaces may be the very wedge the roll corrects — a source crash-
// looping on the prior revision beside a single-pod surge's replacement,
// or a pod an in-place patch has not yet restamped — and blaming the
// attempt for it would fail every corrective roll on the row and charge
// the corrective revision's retry ladder for the old revision's crash.
// A replacement wedged on the attempt's own revision still fails it.
//
// Cells: instance/Update/Surge/pod.waiting[CrashLoopBackOff]/before, instance/Update/InPlace/pod.waiting[CrashLoopBackOff]/before
func TestEscalateStuckPodFailures_UpdateAttemptIgnoresTheWedgedSource(t *testing.T) {
	grace := 1 * time.Millisecond
	now := time.Now()
	wedged := func(name, hash string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
				Labels:            map[string]string{"ome.io/revision-hash": hash},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "main",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				}},
			},
		}
	}
	replacement := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-default-1",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "newhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}

	for _, tc := range []struct {
		name      string
		step      string
		pods      []*corev1.Pod
		wantPhase workloadtypes.InstancePhase
		wantPod   string
	}{
		{name: "surge: source wedged, replacement coming up", step: workloadtypes.UpdateStepSurge,
			pods: []*corev1.Pod{wedged("engine-0-default-0", "oldhash"), replacement}, wantPhase: workloadtypes.InstancePhaseUpdating},
		{name: "surge: replacement wedged on the attempt's revision", step: workloadtypes.UpdateStepSurge,
			pods: []*corev1.Pod{wedged("engine-0-default-1", "newhash")}, wantPhase: workloadtypes.InstancePhaseFailed, wantPod: "engine-0-default-1"},
		{name: "in-place: pod wedged before the patch restamped it", step: workloadtypes.UpdateStepInPlace,
			pods: []*corev1.Pod{wedged("engine-0-default-0", "oldhash")}, wantPhase: workloadtypes.InstancePhaseUpdating},
		{name: "in-place: pod wedged after the patch restamped it", step: workloadtypes.UpdateStepInPlace,
			pods: []*corev1.Pod{wedged("engine-0-default-0", "newhash")}, wantPhase: workloadtypes.InstancePhaseFailed, wantPod: "engine-0-default-0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{{
				Index:           0,
				Phase:           workloadtypes.InstancePhaseUpdating,
				PodCount:        1,
				RunningRevision: "own-engine-oldhash",
				Operation: &workloadtypes.InstanceOperation{
					Type:           workloadtypes.InstanceOperationUpdate,
					Step:           tc.step,
					TargetRevision: "own-engine-newhash",
					Deadline:       metav1.NewTime(now.Add(time.Hour)),
				},
			}}
			input := workloadtypes.ReconcileInput{
				StuckPodGrace: grace,
				MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
					for i := range insts {
						if insts[i].Index == idx {
							mutate(&insts[i])
						}
					}
					return nil
				},
				WarnInstanceFailed: func(int32, string, string) {},
			}
			input.ObservedState.InstanceStatuses = insts
			input.ObservedState.CurrentRevision = "own-engine-oldhash"

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
				map[int32][]*corev1.Pod{0: tc.pods}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			if insts[0].Phase != tc.wantPhase {
				t.Errorf("Phase: got %q want %q", insts[0].Phase, tc.wantPhase)
			}
			if tc.wantPod == "" {
				// The hold pass may still record the source's rotation state
				// as evidence; what must not appear is the wedge as a failure.
				if lf := insts[0].LastFailure; lf != nil && lf.Reason == "CrashLoopBackOff" {
					t.Errorf("LastFailure: got %+v, want the wedge the roll corrects left unblamed", lf)
				}
				return
			}
			if insts[0].LastFailure == nil || insts[0].LastFailure.PodName != tc.wantPod {
				t.Errorf("LastFailure: got %+v, want the wedged pod %q blamed", insts[0].LastFailure, tc.wantPod)
			}
		})
	}
}

// TestEscalateStuckPodFailures_InPlaceAttemptInheritsNoWedge pins the
// grace an in-place attempt is given over a pod that was already wedged
// when the attempt opened. The patch restamps the pod to the attempt's
// revision before the kubelet has replaced its container, so the old
// container's waiting reason is still on the pod when the next pass reads
// it: for one grace from the attempt's start that reason is the attempt's
// reason, not its failure, and a pod still parked past that grace fails the
// attempt as its own wedge. Without the floor the pass right after the
// restamp disposes every corrective roll over a crash-looping pod and
// charges the fix's ladder for the crash it corrects.
//
// Cells: instance/Update/InPlace/pod.waiting[CrashLoopBackOff]/before
func TestEscalateStuckPodFailures_InPlaceAttemptInheritsNoWedge(t *testing.T) {
	grace := time.Minute
	now := time.Now()
	// Restamped to the attempt's revision, ContainersReady False since the
	// old revision crashed ten minutes ago, the old container still parked.
	restamped := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "engine-0-default-0",
				CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
				Labels:            map[string]string{"ome.io/revision-hash": "newhash"},
			},
			Status: corev1.PodStatus{
				Conditions: []corev1.PodCondition{{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(now.Add(-10 * time.Minute))}},
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "main",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				}},
			},
		}
	}
	for _, tc := range []struct {
		name       string
		startedAgo time.Duration
		wantPhase  workloadtypes.InstancePhase
	}{
		{name: "inside the attempt's grace: the inherited wedge is not the attempt's failure", startedAgo: 5 * time.Second, wantPhase: workloadtypes.InstancePhaseUpdating},
		{name: "past the attempt's grace: a pod still parked is the attempt's own wedge", startedAgo: 2 * time.Minute, wantPhase: workloadtypes.InstancePhaseFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{{
				Index:           0,
				Phase:           workloadtypes.InstancePhaseUpdating,
				PodCount:        1,
				RunningRevision: "own-engine-oldhash",
				Operation: &workloadtypes.InstanceOperation{
					Type:           workloadtypes.InstanceOperationUpdate,
					Step:           workloadtypes.UpdateStepInPlace,
					TargetRevision: "own-engine-newhash",
					StartedAt:      metav1.NewTime(now.Add(-tc.startedAgo)),
					Deadline:       metav1.NewTime(now.Add(time.Hour)),
				},
			}}
			input := workloadtypes.ReconcileInput{
				StuckPodGrace: grace,
				MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
					for i := range insts {
						if insts[i].Index == idx {
							mutate(&insts[i])
						}
					}
					return nil
				},
				WarnInstanceFailed: func(int32, string, string) {},
			}
			input.ObservedState.InstanceStatuses = insts
			input.ObservedState.CurrentRevision = "own-engine-oldhash"

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1),
				map[int32][]*corev1.Pod{0: {restamped()}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			if insts[0].Phase != tc.wantPhase {
				t.Errorf("Phase: got %q want %q", insts[0].Phase, tc.wantPhase)
			}
			if tc.wantPhase == workloadtypes.InstancePhaseUpdating {
				if lf := insts[0].LastFailure; lf != nil && lf.Reason == "CrashLoopBackOff" {
					t.Errorf("LastFailure: got %+v, want the wedge the patch replaces left unblamed", lf)
				}
				return
			}
			if lf := insts[0].LastFailure; lf == nil || lf.PodName != "engine-0-default-0" || lf.Reason != "CrashLoopBackOff" {
				t.Errorf("LastFailure: got %+v, want the restamped pod blamed for its crash loop", lf)
			}
		})
	}
}

// TestEscalateStuckPodFailures_AlreadyFailedNoOp pins the idempotency:
// the escalator must not re-fire on an already-Failed Instance even
// though the wedged pod is still in front of it.
func TestEscalateStuckPodFailures_AlreadyFailedNoOp(t *testing.T) {
	grace := 1 * time.Millisecond

	now := time.Now()
	terminal := corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}
	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-default-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "newhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &terminal}}},
		},
	}

	insts := []workloadtypes.InstanceStatus{{Index: 0, Phase: workloadtypes.InstancePhaseFailed}}
	var eventFired int
	input := workloadtypes.ReconcileInput{
		StuckPodGrace: grace,
		MutateInstance: func(_ context.Context, _ int32, _ func(*workloadtypes.InstanceStatus) bool) error {
			t.Errorf("MutateInstance must not be called for already-Failed Instance")
			return nil
		},
		WarnInstanceFailed: func(_ int32, _, _ string) { eventFired++ },
	}
	input.ObservedState.InstanceStatuses = insts
	input.ObservedState.CurrentRevision = "own-engine-oldhash"

	err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
		map[int32][]*corev1.Pod{0: {stuck}})
	if err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	if eventFired != 0 {
		t.Errorf("event count: got %d want 0 (already-Failed must not re-fire)", eventFired)
	}
}

// TestEscalateStuckPodFailures_NoOpWarnCallback pins the panic-on-nil
// contract escape hatch: callers that don't wire a real recorder
// (workload-side unit tests, adapters with no event surface) set an
// explicit no-op closure and the Phase=Failed mutation still lands.
func TestEscalateStuckPodFailures_NoOpWarnCallback(t *testing.T) {
	now := time.Now()
	terminal := corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}
	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &terminal}}},
		},
	}
	insts := []workloadtypes.InstanceStatus{{Index: 0, Phase: workloadtypes.InstancePhaseUpdating, Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: "Drain"}}}
	input := workloadtypes.ReconcileInput{
		StuckPodGrace: 1 * time.Millisecond,
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range insts {
				if insts[i].Index == idx {
					mutate(&insts[i])
				}
			}
			return nil
		},
		// Explicit no-op stub — the panic-on-nil contract requires a
		// non-nil callback; adapters that don't emit events wire this
		// shape (see workload.ReconcileInput docs).
		WarnInstanceFailed: func(_ int32, _, _ string) {},
	}
	input.ObservedState.InstanceStatuses = insts
	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
		map[int32][]*corev1.Pod{0: {stuck}}); err != nil {
		t.Fatalf("escalation pass with no-op WarnInstanceFailed: %v", err)
	}
	if insts[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("Phase: got %q want Failed (escalation must land even with no-op warn callback)", insts[0].Phase)
	}
}

// Stuck-pod escalation must preserve the wedged pod's diagnostics
// into InstanceStatus.LastFailure when it flips the Instance to Failed —
// the escalation is followed by a recreate / teardown that deletes the
// wedged pod, so this is the surviving trace operators read.
func TestEscalateStuckPodFailures_CapturesLastFailure(t *testing.T) {
	grace := 1 * time.Millisecond

	now := time.Now()
	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "engine-0-leader-0",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
			Labels:            map[string]string{"ome.io/revision-hash": "newhash"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "back-off pulling image"}},
			}},
		},
	}

	insts := []workloadtypes.InstanceStatus{{Index: 0, Phase: workloadtypes.InstancePhaseUpdating, RunningRevision: "own-engine-oldhash", Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, Step: "Drain"}}}
	input := workloadtypes.ReconcileInput{
		StuckPodGrace: grace,
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range insts {
				if insts[i].Index == idx {
					mutate(&insts[i])
					return nil
				}
			}
			return nil
		},
		WarnInstanceFailed: func(_ int32, _, _ string) {},
	}
	input.ObservedState.InstanceStatuses = insts
	input.ObservedState.CurrentRevision = "own-engine-oldhash"

	if err := runEscalationPass(t, workloadtypes.Deps{}, input, workloadtypes.ComponentPlan{},
		map[int32][]*corev1.Pod{0: {stuck}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if insts[0].Phase != workloadtypes.InstancePhaseFailed {
		t.Fatalf("Phase: got %q want Failed", insts[0].Phase)
	}
	lf := insts[0].LastFailure
	if lf == nil {
		t.Fatalf("LastFailure: nil, want the wedged pod's diagnostics")
	}
	if lf.PodName != stuck.Name {
		t.Errorf("LastFailure.PodName: got %q want %q", lf.PodName, stuck.Name)
	}
	if lf.Reason != "ImagePullBackOff" {
		t.Errorf("LastFailure.Reason: got %q want ImagePullBackOff", lf.Reason)
	}
	if lf.ContainerName != "main" {
		t.Errorf("LastFailure.ContainerName: got %q want main", lf.ContainerName)
	}
	// A stuck waiting-state wedge never ran a process → no exit code.
	if lf.ExitCode != nil {
		t.Errorf("LastFailure.ExitCode: got %v want nil for a waiting-state wedge", lf.ExitCode)
	}
}

// A repair parked at Failed with every re-arm of the ladder spent is
// announced once per parked attempt, so an operator learns the row will
// not move again on its own. Attempts still left, or no ladder at all,
// announce nothing.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestEscalation_ExhaustedRepairIsAnnouncedOnce(t *testing.T) {
	now := time.Now()
	parked := func(retries int32) []workloadtypes.InstanceStatus {
		rows := failedOnDeadline(now)
		rows[0].Operation.ID = "restart-0-1"
		rows[0].Operation.RetryCount = retries
		return rows
	}
	ladder := &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	for _, tc := range []struct {
		name   string
		rows   []workloadtypes.InstanceStatus
		ladder *workloadtypes.RetryPolicy
		want   int
	}{
		{"ladder spent", parked(2), ladder, 1},
		{"attempts left", parked(1), ladder, 0},
		{"no ladder", parked(2), nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, rec := escalationFixture(tc.rows)
			input.UpdateRetryPolicy = tc.ladder
			input.EventTarget = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns"}}
			recorder := record.NewFakeRecorder(8)
			deps := workloadtypes.Deps{Recorder: recorder}
			for pass := 0; pass < 2; pass++ {
				input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), rec.store...)
				if err := runEscalationPass(t, deps, input, singleInstancePlan(0, 1), nil); err != nil {
					t.Fatalf("escalation pass %d: %v", pass, err)
				}
			}
			got := 0
			for done := false; !done; {
				select {
				case e := <-recorder.Events:
					if strings.Contains(e, string(workloadtypes.EventReasonRepairRetriesExhausted)) {
						got++
					}
				default:
					done = true
				}
			}
			if got != tc.want {
				t.Errorf("RepairRetriesExhausted events over two passes = %d, want %d", got, tc.want)
			}
			if rec.store[0].Phase != workloadtypes.InstancePhaseFailed || rec.store[0].Operation == nil {
				t.Errorf("row = %+v, want the parked repair left as it is", rec.store[0])
			}
		})
	}
}

// A repair parked on a cause the kubelet retries in place is announced
// once per parked attempt as waiting for the configuration or image, and
// the row's failure message says so beside the kubelet's own message:
// ladder or no ladder, attempts left or spent, and never as exhausted. A
// park on any other cause says nothing here.
//
// Cells: instance/Failed/Repair/timer.repairRetry/before
func TestEscalation_RepairWaitingOnWorkloadIsAnnouncedOnce(t *testing.T) {
	const note = "waiting for the configuration or image the pod needs; the kubelet retries in place"
	now := time.Now()
	parked := func(reason string, retries int32) []workloadtypes.InstanceStatus {
		rows := failedOnDeadline(now)
		rows[0].Operation.ID = "restart-0-1"
		rows[0].Operation.RetryCount = retries
		rows[0].LastFailure.Reason = reason
		rows[0].LastFailure.Message = "couldn't find key mode in ConfigMap"
		return rows
	}
	ladder := &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: 10 * time.Minute, Multiplier: 2}
	for _, tc := range []struct {
		name          string
		rows          []workloadtypes.InstanceStatus
		ladder        *workloadtypes.RetryPolicy
		wantWaiting   int
		wantExhausted int
	}{
		{"config key, attempts left", parked("CreateContainerConfigError", 0), ladder, 1, 0},
		{"image pull, ladder spent", parked("ImagePullBackOff", 2), ladder, 1, 0},
		{"config key, no ladder", parked("CreateContainerConfigError", 0), nil, 1, 0},
		{"crash loop, attempts left", parked("CrashLoopBackOff", 0), ladder, 0, 0},
		{"crash loop, ladder spent", parked("CrashLoopBackOff", 2), ladder, 0, 1},
		{"deadline with no reason", parked(escalation.DeadlineExceededReason, 0), ladder, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, rec := escalationFixture(tc.rows)
			input.UpdateRetryPolicy = tc.ladder
			input.EventTarget = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns"}}
			recorder := record.NewFakeRecorder(8)
			deps := workloadtypes.Deps{Recorder: recorder}
			for pass := 0; pass < 2; pass++ {
				input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), rec.store...)
				if err := runEscalationPass(t, deps, input, singleInstancePlan(0, 1), nil); err != nil {
					t.Fatalf("escalation pass %d: %v", pass, err)
				}
			}
			waiting, exhausted := 0, 0
			for done := false; !done; {
				select {
				case e := <-recorder.Events:
					if strings.Contains(e, string(workloadtypes.EventReasonRepairWaitingOnWorkload)) {
						waiting++
					}
					if strings.Contains(e, string(workloadtypes.EventReasonRepairRetriesExhausted)) {
						exhausted++
					}
				default:
					done = true
				}
			}
			if waiting != tc.wantWaiting || exhausted != tc.wantExhausted {
				t.Errorf("events over two passes: waiting=%d exhausted=%d, want %d and %d", waiting, exhausted, tc.wantWaiting, tc.wantExhausted)
			}
			row := rec.store[0]
			if row.Phase != workloadtypes.InstancePhaseFailed || row.Operation == nil || row.LastFailure == nil ||
				row.LastFailure.Reason != tc.rows[0].LastFailure.Reason {
				t.Fatalf("row = %+v, want the parked repair left as it is", row)
			}
			if got := strings.Count(row.LastFailure.Message, note); got != tc.wantWaiting {
				t.Errorf("failure message %q carries the note %d times, want %d", row.LastFailure.Message, got, tc.wantWaiting)
			}
			if !strings.HasPrefix(row.LastFailure.Message, "couldn't find key mode in ConfigMap") {
				t.Errorf("failure message %q must keep the kubelet's own message", row.LastFailure.Message)
			}
		})
	}
}

// A Restarting row is judged on the pods at its incarnation. The set of
// the incarnation before it is what the repair drains and deletes, so a
// wedge there is the repair's reason and the row keeps its Restart; a
// wedge on the rebuild, at the row's incarnation, fails the row with the
// operation preserved and is announced once.
//
// Cells: instance/Restart/Drain/pod.waiting[CrashLoopBackOff]/before
func TestEscalation_RestartingRowIsJudgedOnItsRebuild(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name        string
		incarnation string
		wantPhase   workloadtypes.InstancePhase
		wantWarns   int
	}{
		{name: "the pod the repair is replacing", incarnation: "1", wantPhase: workloadtypes.InstancePhaseRestarting},
		{name: "the rebuilt pod", incarnation: "2", wantPhase: workloadtypes.InstancePhaseFailed, wantWarns: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{{
				Index:       0,
				Incarnation: 2,
				Phase:       workloadtypes.InstancePhaseRestarting,
				PodCount:    1,
				Operation: &workloadtypes.InstanceOperation{
					Type:     workloadtypes.InstanceOperationRestart,
					Step:     workloadtypes.RestartStepDrain,
					Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
				},
			}}
			input, rec := escalationFixture(insts)
			input.StuckPodGrace = time.Second
			input.ObservedState.CurrentRevision = "own-engine-currenthash"
			pod := parkedPodAt("engine-0-default-0", "CrashLoopBackOff", tc.incarnation, "currenthash", now)

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: {pod}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			if rec.store[0].Phase != tc.wantPhase {
				t.Errorf("Phase: got %q want %q", rec.store[0].Phase, tc.wantPhase)
			}
			if rec.store[0].Operation == nil || rec.store[0].Operation.Type != workloadtypes.InstanceOperationRestart {
				t.Errorf("Operation: got %+v want the Restart kept", rec.store[0].Operation)
			}
			if len(rec.warns) != tc.wantWarns {
				t.Errorf("WarnInstanceFailed: got %v want %d call(s)", rec.warns, tc.wantWarns)
			}
		})
	}
}

// The fast path decides on the pass's observation and stamps the fresh
// row. A repair that claimed the row's pod set since the observation —
// the row read Ready with a leftover pod against the current revision,
// and reads Restarting at a bumped incarnation when the stamp lands —
// keeps it: the stamp is withheld on both status seams and nothing is
// announced. With no claim the same evidence fails the row and is
// announced once.
//
// Cells: instance/Ready/timer.stuckPodGrace/before, instance/Ready/pod.containerRestart/before
func TestEscalation_StuckStampYieldsToARepairThatClaimedThePod(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name      string
		claimed   bool
		batched   bool
		wantPhase workloadtypes.InstancePhase
		wantWarns int
	}{
		{name: "repair claimed the set, single-row seam", claimed: true, wantPhase: workloadtypes.InstancePhaseRestarting},
		{name: "repair claimed the set, batched seam", claimed: true, batched: true, wantPhase: workloadtypes.InstancePhaseRestarting},
		{name: "no claim, single-row seam", wantPhase: workloadtypes.InstancePhaseFailed, wantWarns: 1},
		{name: "no claim, batched seam", batched: true, wantPhase: workloadtypes.InstancePhaseFailed, wantWarns: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := []workloadtypes.InstanceStatus{{Index: 0, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady, PodCount: 1, RunningRevision: "own-engine-otherhash"}}
			input, rec := escalationFixture(observed)
			input.StuckPodGrace = time.Second
			input.ObservedState.CurrentRevision = "own-engine-currenthash"
			if tc.claimed {
				rec.store[0] = workloadtypes.InstanceStatus{
					Index: 0, Incarnation: 2, Phase: workloadtypes.InstancePhaseRestarting, PodCount: 1, RunningRevision: "own-engine-otherhash",
					Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain},
				}
			}
			if tc.batched {
				input.ApplyInstanceMutations = func(_ context.Context, muts []workloadtypes.InstanceMutation) error {
					for _, m := range muts {
						for i := range rec.store {
							if rec.store[i].Index != m.Index {
								continue
							}
							if m.Mutate(&rec.store[i]) && m.OnCommit != nil {
								m.OnCommit(nil, nil)
							}
						}
					}
					return nil
				}
			}
			pod := parkedPodAt("engine-0-default-0", "CrashLoopBackOff", "1", "otherhash", now)

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: {pod}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			if rec.store[0].Phase != tc.wantPhase {
				t.Errorf("Phase: got %q want %q", rec.store[0].Phase, tc.wantPhase)
			}
			if tc.claimed && (rec.store[0].Operation == nil || rec.store[0].Operation.Type != workloadtypes.InstanceOperationRestart) {
				t.Errorf("Operation: got %+v want the repair's Restart kept", rec.store[0].Operation)
			}
			if len(rec.warns) != tc.wantWarns {
				t.Errorf("WarnInstanceFailed: got %v want %d call(s)", rec.warns, tc.wantWarns)
			}
		})
	}
}

// A crash-loop park the restart pass returned to Ready while its set
// serves between crashes keeps its record and the loop's note, on a
// revision the Component has not made current. The escalation has nothing
// to stamp on it: a serving set holds no waiting reason, and a set that is
// down again is measured from that break, not from the pod's creation, so
// the row stays the restart pass's to park. Only a set that has held the
// reason past the grace is stamped, with no operation, which is the shape
// the unpark reads back the moment the set serves again.
//
// Cells: instance/Failed/pod.containersReady[source]/before, instance/Ready/timer.stuckPodGrace/before
func TestEscalation_UnparkedCrashLoopRowIsNotReStampedWhileItServes(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name      string
		pod       *corev1.Pod
		wantPhase workloadtypes.InstancePhase
		wantWarns int
	}{
		{name: "the set serves again, back for a moment", pod: crashLoopPodBack(now, "1", "otherhash", true, 0), wantPhase: workloadtypes.InstancePhaseReady},
		{name: "the set serves again, back for an hour", pod: crashLoopPodBack(now, "1", "otherhash", true, time.Hour), wantPhase: workloadtypes.InstancePhaseReady},
		{name: "the set is down again, inside the grace", pod: crashLoopPodBack(now, "1", "otherhash", false, 0), wantPhase: workloadtypes.InstancePhaseReady},
		{name: "the set has been down past the grace", pod: crashLoopPodBack(now, "1", "otherhash", false, time.Minute), wantPhase: workloadtypes.InstancePhaseFailed, wantWarns: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{crashLoopRowNamingTheLoop(now, workloadtypes.InstancePhaseReady, 1, "own-engine-otherhash")}
			input, rec := escalationFixture(insts)
			input.StuckPodGrace = time.Second
			input.ObservedState.CurrentRevision = "own-engine-currenthash"

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: {tc.pod}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			got := rec.store[0]
			if got.Phase != tc.wantPhase {
				t.Errorf("Phase: got %q want %q", got.Phase, tc.wantPhase)
			}
			if got.Operation != nil {
				t.Errorf("Operation: got %+v want none on a settled row", got.Operation)
			}
			if len(rec.warns) != tc.wantWarns {
				t.Errorf("WarnInstanceFailed: got %v want %d call(s)", rec.warns, tc.wantWarns)
			}
			if tc.wantPhase != workloadtypes.InstancePhaseFailed {
				if got.ReadySince == nil || !got.ReadySince.Equal(insts[0].ReadySince) || got.LastFailure == nil || !got.LastFailure.Time.Equal(&insts[0].LastFailure.Time) {
					t.Errorf("row = %+v, want its anchor and record untouched", got)
				}
				return
			}
			// The stamp left the park the unpark reads: Failed, no operation,
			// a record. Once the set serves it returns to Ready.
			if err := status.UnparkServing(context.Background(), input, 0, ""); err != nil {
				t.Fatalf("UnparkServing: %v", err)
			}
			if rec.store[0].Phase != workloadtypes.InstancePhaseReady {
				t.Errorf("after the set serves: Phase got %q want Ready", rec.store[0].Phase)
			}
		})
	}
}

// A Restart attempt whose row names the loop on its failure record is
// judged as any Restart is, on the pods at its incarnation: the set the
// repair is replacing keeps the Restart in flight whatever the record
// says, and a wedged rebuild fails the row with the operation preserved.
//
// Cells: instance/Restart/Drain/pod.waiting[CrashLoopBackOff]/before
func TestEscalation_RestartingRowNamingTheLoopIsJudgedOnItsRebuild(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name        string
		incarnation string
		wantPhase   workloadtypes.InstancePhase
		wantWarns   int
	}{
		{name: "the pod the repair is replacing", incarnation: "1", wantPhase: workloadtypes.InstancePhaseRestarting},
		{name: "the rebuilt pod", incarnation: "2", wantPhase: workloadtypes.InstancePhaseFailed, wantWarns: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := crashLoopRowNamingTheLoop(now, workloadtypes.InstancePhaseRestarting, 2, "own-engine-currenthash")
			row.Operation = &workloadtypes.InstanceOperation{
				Type:     workloadtypes.InstanceOperationRestart,
				Step:     workloadtypes.RestartStepDrain,
				Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
			}
			input, rec := escalationFixture([]workloadtypes.InstanceStatus{row})
			input.StuckPodGrace = time.Second
			input.ObservedState.CurrentRevision = "own-engine-currenthash"
			pod := crashLoopPodBack(now, tc.incarnation, "currenthash", false, time.Hour)

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: {pod}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			if rec.store[0].Phase != tc.wantPhase {
				t.Errorf("Phase: got %q want %q", rec.store[0].Phase, tc.wantPhase)
			}
			if rec.store[0].Operation == nil || rec.store[0].Operation.Type != workloadtypes.InstanceOperationRestart {
				t.Errorf("Operation: got %+v want the Restart kept", rec.store[0].Operation)
			}
			if len(rec.warns) != tc.wantWarns {
				t.Errorf("WarnInstanceFailed: got %v want %d call(s)", rec.warns, tc.wantWarns)
			}
		})
	}
}

// An attempt parked after its disposition is left to its ladder: the
// clocks that ended it do not end it again, whichever phase its pods
// currently give it. A pod wedged past the grace on such a row writes no
// second disposal, charges no second wave and raises no second warning.
//
// Cells: instance/Update/Parked/timer.stuckPodGrace/before, instance/Update/Parked/pod.waiting[CrashLoopBackOff]/before, instance/Failed/timer.stuckPodGrace/before
func TestEscalation_ParkedAttemptIsLeftToItsLadder(t *testing.T) {
	for _, phase := range []workloadtypes.InstancePhase{workloadtypes.InstancePhaseUpdating, workloadtypes.InstancePhaseFailed} {
		t.Run(string(phase), func(t *testing.T) {
			now := time.Now()
			insts := []workloadtypes.InstanceStatus{{
				Index: 0, Phase: phase, PodCount: 1,
				RunningRevision: "own-engine-oldhash", TargetRevision: "own-engine-newhash",
				Operation: &workloadtypes.InstanceOperation{
					ID: "update-0-1", Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked,
					TargetRevision: "own-engine-newhash", Waiting: string(workloadtypes.RolloutHoldGateRetryBlock),
				},
				LastFailure: &workloadtypes.InstanceTermination{PodName: "engine-0-default-0", Reason: "CrashLoopBackOff", Time: metav1.NewTime(now.Add(-time.Minute))},
			}}
			input, rec := escalationFixture(insts)
			input.StuckPodGrace = 30 * time.Second
			pod := waitingPod("engine-0-default-0", "CrashLoopBackOff", "node-a", now.Add(-time.Hour))
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue})

			if err := runEscalationPass(t, workloadtypes.Deps{}, input, singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: {pod}}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			row := rec.store[0]
			if row.Phase != phase {
				t.Errorf("Phase: got %q want %q untouched", row.Phase, phase)
			}
			if row.Operation == nil || row.Operation.ID != "update-0-1" || row.Operation.Waiting != string(workloadtypes.RolloutHoldGateRetryBlock) {
				t.Errorf("Operation: got %+v want the parked attempt kept as it was", row.Operation)
			}
			if len(rec.blocks) != 0 {
				t.Errorf("RetryBlock: got %+v want no second wave", rec.blocks)
			}
			if len(rec.warns) != 0 {
				t.Errorf("WarnInstanceFailed: got %v want none", rec.warns)
			}
		})
	}
}

// A gang surge's replacement is a row of its own and its pods carry that
// row's incarnation, one, whatever the source's is. A wedge on it fails
// the source all the same: a source a repair rebuilt once takes the same
// route as a first-time one, Failed on the first pass that reads the
// reason, with the surge kept for the abandon path and the wedged
// replacement pod on its record, announced once.
//
// Cells: instance/Update/Surge/pod.waiting[CreateContainerConfigError]/before, instance/Update/Surge/timer.stuckPodGrace/before
func TestEscalation_RepairedGangSourceFailsOnAWedgedReplacement(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name        string
		incarnation int64
	}{
		{name: "a first-time source", incarnation: 1},
		{name: "a source a repair rebuilt once", incarnation: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, rec := escalationFixture(surgePairAtIncarnation(1, 2, tc.incarnation, now.Add(30*time.Minute)))
			warned := warnsByIndex(&input)
			input.StuckPodGrace = time.Second
			input.ObservedState.CurrentRevision = "own-engine-oldhash"
			inc := strconv.FormatInt(tc.incarnation, 10)
			source := []*corev1.Pod{
				gangMemberAt("engine-1-leader-0", inc, "oldhash", true, now),
				gangMemberAt("engine-1-worker-0", inc, "oldhash", true, now),
			}
			replacement := []*corev1.Pod{
				parkedPodAt("engine-2-leader-0", "CreateContainerConfigError", "1", "newhash", now),
				gangMemberAt("engine-2-worker-0", "1", "newhash", false, now),
			}

			if err := runEscalationPass(t, routedDeps(t), input, gangPlan(1, 2), map[int32][]*corev1.Pod{1: source, 2: replacement}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			src := rec.store[0]
			if src.Phase != workloadtypes.InstancePhaseFailed {
				t.Errorf("source Phase: got %q want Failed", src.Phase)
			}
			if src.Operation == nil || src.Operation.Step != workloadtypes.UpdateStepSurge || src.Operation.SurgeIndex == nil || *src.Operation.SurgeIndex != 2 {
				t.Errorf("source Operation: got %+v want the surge kept for the abandon path", src.Operation)
			}
			if src.LastFailure == nil || src.LastFailure.PodName != "engine-2-leader-0" || src.LastFailure.Reason != "CreateContainerConfigError" {
				t.Errorf("source LastFailure: got %+v want the wedged replacement pod and its reason", src.LastFailure)
			}
			sourceWarns := 0
			for _, w := range *warned {
				if strings.HasPrefix(w, "1:") {
					sourceWarns++
				}
			}
			if sourceWarns != 1 || !strings.Contains(strings.Join(*warned, " "), "1:engine-2-leader-0:CreateContainerConfigError") {
				t.Errorf("WarnInstanceFailed: got %v want the source announced once with the wedged replacement pod", *warned)
			}
		})
	}
}

// The fast path decides on the pass's observation and stamps the fresh
// row. A repair that claimed a gang surge's source since the observation
// reads at a bumped incarnation when the stamp lands and keeps the row:
// the stamp is withheld and nothing is announced for the source.
//
// Cells: instance/Update/Surge/pod.waiting[CreateContainerConfigError]/before
func TestEscalation_StuckStampYieldsToARepairThatClaimedTheGangSource(t *testing.T) {
	now := time.Now()
	input, rec := escalationFixture(surgePairAtIncarnation(1, 2, 2, now.Add(30*time.Minute)))
	warned := warnsByIndex(&input)
	input.StuckPodGrace = time.Second
	input.ObservedState.CurrentRevision = "own-engine-oldhash"
	rec.store[0] = workloadtypes.InstanceStatus{
		Index: 1, Incarnation: 3, Phase: workloadtypes.InstancePhaseRestarting, PodCount: 2, RunningRevision: "own-engine-oldhash",
		Operation: &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain},
	}
	replacement := []*corev1.Pod{
		parkedPodAt("engine-2-leader-0", "CreateContainerConfigError", "1", "newhash", now),
		gangMemberAt("engine-2-worker-0", "1", "newhash", false, now),
	}

	if err := runEscalationPass(t, routedDeps(t), input, gangPlan(1, 2), map[int32][]*corev1.Pod{1: nil, 2: replacement}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	src := rec.store[0]
	if src.Phase != workloadtypes.InstancePhaseRestarting || src.Operation == nil || src.Operation.Type != workloadtypes.InstanceOperationRestart {
		t.Errorf("source row: got phase %q op %+v want the repair's Restart kept", src.Phase, src.Operation)
	}
	for _, w := range *warned {
		if strings.HasPrefix(w, "1:") {
			t.Errorf("WarnInstanceFailed: got %v want nothing announced for the source", *warned)
		}
	}
}

// The deadline backstop reads no incarnation: a repaired gang source whose
// replacement never reports a terminal reason is failed when the attempt's
// deadline elapses, the surge kept for the abandon path.
//
// Cells: instance/Update/Surge/timer.operationDeadline/before
func TestEscalation_RepairedGangSourceDeadlineFailsOnAPendingReplacement(t *testing.T) {
	now := time.Now()
	input, rec := escalationFixture(surgePairAtIncarnation(1, 2, 2, now.Add(-time.Minute)))
	warned := warnsByIndex(&input)
	input.StuckPodGrace = time.Second
	input.ObservedState.CurrentRevision = "own-engine-oldhash"
	pending := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
				Labels:            map[string]string{query.LabelInstanceIncarnation: "1", query.LabelRevisionHash: "newhash"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
	}
	source := []*corev1.Pod{
		gangMemberAt("engine-1-leader-0", "2", "oldhash", true, now),
		gangMemberAt("engine-1-worker-0", "2", "oldhash", true, now),
	}
	replacement := []*corev1.Pod{pending("engine-2-leader-0"), pending("engine-2-worker-0")}

	if err := runEscalationPass(t, routedDeps(t), input, gangPlan(1, 2), map[int32][]*corev1.Pod{1: source, 2: replacement}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}
	src := rec.store[0]
	if src.Phase != workloadtypes.InstancePhaseFailed {
		t.Errorf("source Phase: got %q want Failed", src.Phase)
	}
	if src.Operation == nil || src.Operation.Step != workloadtypes.UpdateStepSurge {
		t.Errorf("source Operation: got %+v want the surge kept for the abandon path", src.Operation)
	}
	if src.LastFailure == nil || src.LastFailure.Reason != escalation.DeadlineExceededReason {
		t.Errorf("source LastFailure: got %+v want Reason=%s", src.LastFailure, escalation.DeadlineExceededReason)
	}
	sourceWarns := 0
	for _, w := range *warned {
		if strings.HasPrefix(w, "1:") {
			sourceWarns++
		}
	}
	if sourceWarns != 1 {
		t.Errorf("WarnInstanceFailed: got %v want the source announced once", *warned)
	}
}

// A single-pod surge's replacement shares the source's index and carries
// the source's incarnation, and its attempt is ended by the attempt's own
// identity: a source a repair rebuilt once is disposed on a wedged
// replacement exactly as a first-time one, the revision's block recorded
// and the attempt ended.
//
// Cells: instance/Update/Surge/pod.waiting[CreateContainerConfigError]/before
func TestEscalation_RepairedSinglePodSourceFailsOnAWedgedReplacement(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name        string
		incarnation int64
	}{
		{name: "a first-time source", incarnation: 1},
		{name: "a source a repair rebuilt once", incarnation: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insts := []workloadtypes.InstanceStatus{{
				Index: 0, Incarnation: tc.incarnation, Phase: workloadtypes.InstancePhaseUpdating, PodCount: 1,
				RunningRevision: "own-engine-oldhash", TargetRevision: "own-engine-newhash",
				Operation: &workloadtypes.InstanceOperation{
					ID: "update-0-1", Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge,
					TargetRevision: "own-engine-newhash", Strategy: workloadtypes.UpdateStrategySurgeThenDrain,
					Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
				},
			}}
			input, rec := escalationFixture(insts)
			input.StuckPodGrace = time.Second
			input.ObservedState.CurrentRevision = "own-engine-oldhash"
			inc := strconv.FormatInt(tc.incarnation, 10)
			pods := []*corev1.Pod{
				gangMemberAt("engine-0-default-0", inc, "oldhash", true, now),
				parkedPodAt("engine-0-default-1", "CreateContainerConfigError", inc, "newhash", now),
			}

			if err := runEscalationPass(t, routedDeps(t), input, singleInstancePlan(0, 1), map[int32][]*corev1.Pod{0: pods}); err != nil {
				t.Fatalf("escalation pass: %v", err)
			}
			row := rec.store[0]
			if row.Phase != workloadtypes.InstancePhaseFailed {
				t.Errorf("Phase: got %q want Failed", row.Phase)
			}
			if row.Operation != nil {
				t.Errorf("Operation: got %+v want the attempt ended", row.Operation)
			}
			if len(rec.blocks) != 1 || rec.blocks[0].TargetRevision != "own-engine-newhash" {
				t.Errorf("RetryBlock: got %+v want one block for own-engine-newhash", rec.blocks)
			}
			if len(rec.warns) != 1 || !strings.HasPrefix(rec.warns[0], "CreateContainerConfigError") {
				t.Errorf("WarnInstanceFailed: got %v want one call naming the wedge", rec.warns)
			}
		})
	}
}

// The original pod can serve again when its replacement attempt ends.

// surgeDrainHoldKey is the serving-gate key the single-pod surge's drain
// step writes on the source of Instance 0 while its replacement stands at
// ordinal 1 (ops.surgeDrainKey). A test that puts the hold on with it and
// reads the gate True afterwards proves the ending released that key.
const surgeDrainHoldKey = "update-surge-drain-0-1"

// drainedSourcePod is a healthy source the surge's drain step took out of
// rotation: the container runs, ContainersReady is true, and the serving
// gate reads False under the surge-drain writer's key, so PodReady is
// false too. The pod is created in c so the release can re-read it.
func drainedSourcePod(t *testing.T, c client.Client, name string) *corev1.Pod {
	t.Helper()
	pod := servingPod(name)
	pod.Namespace = "ns"
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatalf("create the source pod: %v", err)
	}
	if err := podreadiness.MarkPodNotServing(context.Background(), c, c, pod, podreadiness.WriterUpdateSurgeDrain, surgeDrainHoldKey); err != nil {
		t.Fatalf("take the source out of rotation: %v", err)
	}
	fresh := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), fresh); err != nil {
		t.Fatalf("read the drained source: %v", err)
	}
	for i := range fresh.Status.Conditions {
		if fresh.Status.Conditions[i].Type == corev1.PodReady {
			fresh.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	return fresh
}

// surgeAttemptRow is a single-pod surge attempt of Instance 0 at step,
// opened a minute before now toward the target revision, with the deadline
// given.
func surgeAttemptRow(step string, now, deadline time.Time) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{
		Index:           0,
		Phase:           workloadtypes.InstancePhaseUpdating,
		PodCount:        1,
		RunningRevision: "own-engine-runninghash",
		TargetRevision:  "own-engine-targethash",
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           step,
			TargetRevision: "own-engine-targethash",
			StartedAt:      metav1.NewTime(now.Add(-time.Minute)),
			Deadline:       metav1.NewTime(deadline),
		},
	}
}

// sourceRotationCase is one ending of a single-pod surge attempt: the step
// the attempt stands at, its deadline, the replacement at the surge slot,
// and whether a source pod stands and began the pass out of rotation.
type sourceRotationCase struct {
	name string
	step string
	// deadline is the attempt's deadline; a past one ends the attempt
	// because it elapsed, a future one leaves the ending to the grace.
	deadline time.Time
	// replacement builds the pod at the surge slot as of now.
	replacement func(now time.Time) *corev1.Pod
	// source says whether a source pod stands, and sourceDrained whether
	// it begins the pass out of rotation.
	source, sourceDrained bool
	// counted says whether the ending charges the target revision.
	counted bool
}

// sourcePod creates the case's source pod in c, or returns nil when the
// source is already gone.
func (tc sourceRotationCase) sourcePod(t *testing.T, c client.Client) *corev1.Pod {
	t.Helper()
	switch {
	case !tc.source:
		return nil
	case tc.sourceDrained:
		return drainedSourcePod(t, c, "engine-0-default-0")
	}
	source := servingPod("engine-0-default-0")
	source.Namespace = "ns"
	if err := c.Create(context.Background(), source); err != nil {
		t.Fatalf("create the source pod: %v", err)
	}
	return source
}

// run ends the attempt with one escalation pass, then checks the row, the
// retry record and, when a source stands, its serving gate.
func (tc sourceRotationCase) run(t *testing.T, now time.Time, retry *workloadtypes.RetryPolicy) {
	fc := clocktesting.NewFakeClock(now)
	c := fakeLedgerClient(t)
	insts := []workloadtypes.InstanceStatus{surgeAttemptRow(tc.step, now, tc.deadline)}
	input, rec := dispositionFixtureInput(fc, &insts, "own-engine-targethash", retry, ledgerOwnerCM())
	input.StuckPodGrace = time.Second

	pods := []*corev1.Pod{tc.replacement(now)}
	source := tc.sourcePod(t, c)
	if source != nil {
		pods = append([]*corev1.Pod{source}, pods...)
	}

	if err := runEscalationPass(t, workloadtypes.Deps{Client: c, Clock: fc}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: pods}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if insts[0].Phase != workloadtypes.InstancePhaseFailed || insts[0].Operation != nil {
		t.Fatalf("row: got Phase=%q Operation=%+v, want Failed with no operation", insts[0].Phase, insts[0].Operation)
	}
	if counted := len(rec.blockCalls) == 1; counted != tc.counted {
		t.Fatalf("retry record writes: got %d, want counted=%v", len(rec.blockCalls), tc.counted)
	}
	if source != nil {
		requireSourceServing(t, c, source)
	}
}

// requireSourceServing fails the test unless the source reads routable
// again with no surge-drain hold left on it.
func requireSourceServing(t *testing.T, c client.Client, source *corev1.Pod) {
	t.Helper()
	fresh := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh); err != nil {
		t.Fatalf("read the source after the pass: %v", err)
	}
	if !podreadiness.IsServing(fresh) || podreadiness.HeldNotServingBy(fresh, podreadiness.WriterUpdateSurgeDrain) {
		t.Fatalf("the source is out of rotation after the ending: conditions=%+v", fresh.Status.Conditions)
	}
}

// TestEscalation_AnEndedSurgeHandsItsSourceBackBeforeTheRowIsWritten
// walks the endings of a single-pod surge whose source the drain step
// took out of rotation. Whatever ends the attempt past that step, the
// revision held, the attempt counted or the deadline alone, the source is
// routed again in the same pass and before the row reads Failed: a healthy
// old pod serves the Instance while the next attempt, or the operator,
// decides what comes next. An attempt still at the Surge step never took
// its source out, so a serving source is left as it is, and a source
// already gone is nothing to write.
//
// Cells: instance/Update/SurgeDrain/pod.waiting[CrashLoopBackOff]/before, instance/Update/SurgeDrain/timer.stuckPodGrace/before, instance/Update/SurgeDrain/timer.operationDeadline/before
func TestEscalation_AnEndedSurgeHandsItsSourceBackBeforeTheRowIsWritten(t *testing.T) {
	now := time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	retry := &workloadtypes.RetryPolicy{MaxAttempts: 3, InitialDelay: time.Minute, MaxDelay: 30 * time.Minute, Multiplier: 2}
	crashed := func(now time.Time) *corev1.Pod {
		return waitingPod("engine-0-default-1", "CrashLoopBackOff", "node-b", now.Add(-30*time.Second))
	}
	for _, tc := range []sourceRotationCase{
		{
			name: "a crashed replacement past the grace, the source drained",
			step: workloadtypes.UpdateStepSurgeDrain, deadline: now.Add(30 * time.Minute),
			replacement: crashed, source: true, sourceDrained: true, counted: true,
		},
		{
			name: "a replacement that cannot pull its image past the grace, the source drained",
			step: workloadtypes.UpdateStepSurgeDrain, deadline: now.Add(30 * time.Minute),
			replacement: func(now time.Time) *corev1.Pod {
				return waitingPod("engine-0-default-1", "ImagePullBackOff", "node-b", now.Add(-30*time.Second))
			},
			source: true, sourceDrained: true, counted: true,
		},
		{
			name: "the deadline elapsed on a replacement that never came back, the source drained",
			step: workloadtypes.UpdateStepSurgeDrain, deadline: now.Add(-time.Second),
			replacement: func(now time.Time) *corev1.Pod {
				return runningNotReadyOnNode("engine-0-default-1", "node-b", now.Add(-30*time.Second))
			},
			source: true, sourceDrained: true, counted: true,
		},
		{
			name: "a crashed replacement past the grace, the source already gone",
			step: workloadtypes.UpdateStepSurgeDrain, deadline: now.Add(30 * time.Minute),
			replacement: crashed, counted: true,
		},
		{
			name: "a crashed replacement past the grace at the Surge step, the source serving",
			step: workloadtypes.UpdateStepSurge, deadline: now.Add(30 * time.Minute),
			replacement: crashed, source: true, counted: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, now, retry) })
	}
}

// TestEscalation_AGangSourceKeepsItsDrainHoldUntilThePairEnds keeps the
// boundary: the escalation writes a gang surge's source Failed with its
// surge kept, and the pair's own end, not this pass, hands the source
// back. A gang source past the drain step whose replacement crashed past
// the grace leaves this pass still out of rotation.
//
// Cells: instance/Update/SurgeDrain/timer.stuckPodGrace/before
func TestEscalation_AGangSourceKeepsItsDrainHoldUntilThePairEnds(t *testing.T) {
	now := time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	fc := clocktesting.NewFakeClock(now)
	c := fakeLedgerClient(t)
	surgeIdx := int32(1)
	source := surgeAttemptRow(workloadtypes.UpdateStepSurgeDrain, now, now.Add(30*time.Minute))
	source.Operation.SurgeIndex = &surgeIdx
	replacement := workloadtypes.InstanceStatus{
		Index: surgeIdx, Phase: workloadtypes.InstancePhaseCreating, PodCount: 1,
		Operation: &workloadtypes.InstanceOperation{
			Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepGangSurgeTarget,
			TargetRevision: "own-engine-targethash", StartedAt: metav1.NewTime(now.Add(-time.Minute)),
			Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
		},
	}
	insts := []workloadtypes.InstanceStatus{source, replacement}
	input, _ := dispositionFixtureInput(fc, &insts, "own-engine-targethash", nil, ledgerOwnerCM())
	input.StuckPodGrace = time.Second
	sourcePod := drainedSourcePod(t, c, "engine-0-default-0")
	crashed := waitingPod("engine-1-default-0", "CrashLoopBackOff", "node-b", now.Add(-30*time.Second))

	if err := runEscalationPass(t, workloadtypes.Deps{Client: c, Clock: fc}, input, singleInstancePlan(0, 1),
		map[int32][]*corev1.Pod{0: {sourcePod}, surgeIdx: {crashed}}); err != nil {
		t.Fatalf("escalation pass: %v", err)
	}

	if insts[0].Phase != workloadtypes.InstancePhaseFailed || insts[0].Operation == nil || insts[0].Operation.SurgeIndex == nil {
		t.Fatalf("source row: got Phase=%q Operation=%+v, want Failed with the surge kept", insts[0].Phase, insts[0].Operation)
	}
	fresh := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(sourcePod), fresh); err != nil {
		t.Fatalf("read the source after the pass: %v", err)
	}
	if podreadiness.IsServing(fresh) {
		t.Fatalf("the gang source was routed by the escalation; the pair's end owns that: conditions=%+v", fresh.Status.Conditions)
	}
}
