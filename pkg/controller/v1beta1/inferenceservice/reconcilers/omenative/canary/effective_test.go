package canary

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
)

// mixedUnitCanaryISVC is the one-group PD shape: the router unit and the
// engine unit share a single canary ladder, driven through the router.
func mixedUnitCanaryISVC(steps []v1beta1.RolloutGroupStep) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc"},
		Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent},
			Canary:     &v1beta1.GroupCanary{Steps: steps},
		}}}},
	}
	return pinActiveRun(isvc)
}

// The group's run state lives under its primary. Every member's partition
// must follow that state, or the members of the other unit stay at step 0's
// capacity while the primary advances and the next step's capacity gate never
// passes. At the 100% step each member holds its last stable instance, the
// held floor, until the sentinel releases it.
func TestEffectivePartition_MembersFollowTheGroupPrimaryStep(t *testing.T) {
	isvc := mixedUnitCanaryISVC(twoStep())
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.RouterComponent, &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		StableRevisionHash: "old",
		CurrentStep:        1,
	})
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent} {
		p, ok := EffectivePartition(isvc, rollout.Policies{}, c, 8)
		if !ok || p == nil {
			t.Fatalf("%s: expected a canary partition", c)
		}
		if *p != 1 {
			t.Errorf("%s: partition %d at the 100%% step, want 1; the member is held at step 0's capacity", c, *p)
		}
	}
}

// A rollback recorded on the group's primary releases every member's hold.
func TestEffectivePartition_MembersFollowTheGroupRollback(t *testing.T) {
	isvc := mixedUnitCanaryISVC(twoStep())
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.RouterComponent, &v1beta1.CanaryStatus{
		CanaryRevisionHash:     "new",
		StableRevisionHash:     "old",
		RolledBackRevisionHash: "new",
	})
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		p, ok := EffectivePartition(isvc, rollout.Policies{}, c, 8)
		if !ok || p == nil || *p != 0 {
			t.Errorf("%s: partition during the group's rollback = %v, want 0", c, p)
		}
	}
}

// A push the operator took back while an Instance still ran the canary
// revision: the run records the unit at its stable revision, the record is
// gone and the unit reads RollingBack while that Instance is still off the
// stable revision. The unit holds nothing, so the Instance rolls back; step
// 0's partition would keep it where it stands, with the run open on it for
// good. A unit that sits such a run out whole reads Stable and keeps step
// 0's partition, as it does with no run open and under a run that offers
// it a target it has no record for yet.
func TestEffectivePartition_AUnitTheRunRecordsAtItsStableHoldsNothing(t *testing.T) {
	show := func(p *int32, ok bool) string {
		if !ok || p == nil {
			return fmt.Sprintf("(%v, ok=%t)", p, ok)
		}
		return fmt.Sprint(*p)
	}
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"})
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseRollingBack)
	if p, ok := EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4); !ok || p == nil || *p != 0 {
		t.Fatalf("partition under a run that records the unit at its stable revision, an Instance still off it = %s, want 0", show(p, ok))
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseStable)
	if p, ok := EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4); !ok || p == nil || *p != 2 {
		t.Fatalf("partition of a unit that sits the run out whole = %s, want step 0's 2", show(p, ok))
	}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseRollingBack)
	isvc.Status.Rollout.ActiveRun = nil
	if p, ok := EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4); !ok || p == nil || *p != 2 {
		t.Fatalf("partition with no run open = %s, want step 0's 2", show(p, ok))
	}
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: ""})
	if p, ok := EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4); !ok || p == nil || *p != 2 {
		t.Fatalf("partition under a run that offers a target with no record yet = %s, want step 0's 2", show(p, ok))
	}
}

// A group rolling back without a step record checks each member's target.
// A member changing version keeps the first step's partition for the group.
func TestEffectivePartition_RollbackReadsGroupTargets(t *testing.T) {
	engine := v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "v1", StableRevision: "v1"}
	decoder := v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "v2", StableRevision: "v1"}
	router := v1beta1.RolloutRunTarget{Component: v1beta1.RouterComponent, Revision: "v1", StableRevision: "v1"}

	withTargets := func(targets ...v1beta1.RolloutRunTarget) *v1beta1.InferenceService {
		isvc := mixedUnitCanaryISVC(twoStep())
		isvc.Status.Rollout.ActiveRun.TargetRevisions = targets
		setPhase(isvc, v1beta1.RouterComponent, v1beta1.RolloutPhaseRollingBack)
		return isvc
	}
	checkPartitionCases(t, []partitionCase{
		{
			name:      "only the engine has a target and it matches its stable version",
			build:     func() *v1beta1.InferenceService { return withTargets(engine) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name:      "the decoder changes version while the router stays on its stable version",
			build:     func() *v1beta1.InferenceService { return withTargets(engine, decoder, router) },
			component: v1beta1.EngineComponent, desired: 4, want: 2, wantOK: true,
		},
	})
}

// With no stable revision there is nothing to shift traffic from, so a unit
// seen for the first time does not arm a ladder: a fresh service rolls out
// and reads Stable rather than parking on its first step's gate.
func TestReconcile_NoStableRevisionDoesNotArm(t *testing.T) {
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new"},
	)
	in := baseInputs(isvc, map[string]int32{"new": 4})
	in.StableRevisionHash = ""
	in.TargetID = "creation-target"

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if res.Active {
		t.Fatal("a unit with no stable revision must not arm a canary")
	}
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs != nil {
		t.Fatalf("no canary state may be written without a stable revision, got %+v", cs)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("phase = %q, want Stable", phaseOf(isvc))
	}
}

// partitionCase is one rule of the partition reader: the service to read,
// the component and fleet size to ask for, and the expected answer.
type partitionCase struct {
	name      string
	build     func() *v1beta1.InferenceService
	component v1beta1.ComponentType
	desired   int32
	want      int32
	wantOK    bool
}

// A governed component has a partition, including when its value is zero.
func checkPartitionCases(t *testing.T, cases []partitionCase) {
	t.Helper()
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			partition, governed := EffectivePartition(test.build(), rollout.Policies{}, test.component, test.desired)
			if governed != test.wantOK {
				t.Fatalf("governed = %t, want %t", governed, test.wantOK)
			}
			if !governed {
				if partition != nil {
					t.Fatalf("ungoverned component has partition %d", *partition)
				}
				return
			}
			if partition == nil {
				t.Fatalf("partition is nil, want %d", test.want)
			}
			if *partition != test.want {
				t.Errorf("partition = %d, want %d", *partition, test.want)
			}
		})
	}
}

// engineRecordISVC is a two-step engine canary service carrying the record.
func engineRecordISVC(record *v1beta1.CanaryStatus) *v1beta1.InferenceService {
	isvc := canaryISVC(twoStep(), nil)
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.EngineComponent, record)
	return isvc
}

// rollingRecord is a record for a unit rolling from revision old to new.
func rollingRecord() *v1beta1.CanaryStatus {
	return &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old"}
}

// recordAtStep is a rolling record standing on the given step.
func recordAtStep(step int32) *v1beta1.CanaryStatus {
	record := rollingRecord()
	record.CurrentStep = step
	return record
}

// forcedRecord is a rolling record under a running disruptive force.
func forcedRecord() *v1beta1.CanaryStatus {
	record := rollingRecord()
	record.Forced = &v1beta1.CanaryForce{Mode: v1beta1.CanaryForceDisruptive}
	return record
}

// failedRecord is a rolling record stopped for the given reason.
func failedRecord(reason v1beta1.CanaryFailureReason) *v1beta1.CanaryStatus {
	record := rollingRecord()
	record.Failed = &v1beta1.CanaryFailure{Reason: reason}
	return record
}

// rolledBackRecord is a rolling record holding a rolled-back revision.
func rolledBackRecord() *v1beta1.CanaryStatus {
	record := rollingRecord()
	record.RolledBackRevisionHash = "new"
	return record
}

// stableRunISVC is a service whose open run records the engine at its
// stable revision, reading the given phase with no record written.
func stableRunISVC(phase v1beta1.RolloutPhase) *v1beta1.InferenceService {
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"})
	setPhase(isvc, v1beta1.EngineComponent, phase)
	return isvc
}

// phasedRecordISVC is a rolling record reading the given phase.
func phasedRecordISVC(phase v1beta1.RolloutPhase) *v1beta1.InferenceService {
	isvc := engineRecordISVC(rollingRecord())
	setPhase(isvc, v1beta1.EngineComponent, phase)
	return isvc
}

// A component outside a canary with steps has no partition.
func TestEffectivePartition_NoCanaryGovernsNothing(t *testing.T) {
	checkPartitionCases(t, []partitionCase{
		{
			name: "no rollout in the spec governs nothing",
			build: func() *v1beta1.InferenceService {
				return &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc"}}
			},
			component: v1beta1.EngineComponent, desired: 4, wantOK: false,
		},
		{
			name: "a group with no canary body governs nothing",
			build: func() *v1beta1.InferenceService {
				return &v1beta1.InferenceService{
					ObjectMeta: metav1.ObjectMeta{Name: "svc"},
					Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
						Components:    []v1beta1.ComponentType{v1beta1.EngineComponent},
						RollingUpdate: &v1beta1.GroupRollingUpdate{},
					}}}},
				}
			},
			component: v1beta1.EngineComponent, desired: 4, wantOK: false,
		},
		{
			name:      "a canary with no steps governs nothing",
			build:     func() *v1beta1.InferenceService { return canaryISVC(nil, nil) },
			component: v1beta1.EngineComponent, desired: 4, wantOK: false,
		},
		{
			name:      "a decoder asked of an engine-only group is not governed",
			build:     func() *v1beta1.InferenceService { return canaryISVC(twoStep(), nil) },
			component: v1beta1.DecoderComponent, desired: 4, wantOK: false,
		},
	})
}

// A running force, failure or rollback can determine the partition before the controller reads the step.
func TestEffectivePartition_OverridesHoldTheirShare(t *testing.T) {
	checkPartitionCases(t, []partitionCase{
		{
			name:      "a running disruptive force rolls every instance at once",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(forcedRecord()) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name: "a running force moves instances past a recorded stop",
			build: func() *v1beta1.InferenceService {
				record := forcedRecord()
				record.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureCapacityTimeout}
				return engineRecordISVC(record)
			},
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name: "a recorded stop holds every instance where it stands",
			build: func() *v1beta1.InferenceService {
				return engineRecordISVC(failedRecord(v1beta1.CanaryFailureCapacityTimeout))
			},
			component: v1beta1.EngineComponent, desired: 4, want: 4, wantOK: true,
		},
		{
			name:      "a failed phase written from outside stops a live step",
			build:     func() *v1beta1.InferenceService { return phasedRecordISVC(v1beta1.RolloutPhaseFailed) },
			component: v1beta1.EngineComponent, desired: 4, want: 4, wantOK: true,
		},
		{
			name: "a rollback with no stable revision to return to holds every instance",
			build: func() *v1beta1.InferenceService {
				record := failedRecord(v1beta1.CanaryFailureStableRevisionMissing)
				record.RolledBackRevisionHash = "new"
				return engineRecordISVC(record)
			},
			component: v1beta1.EngineComponent, desired: 4, want: 4, wantOK: true,
		},
		{
			name:      "a rolled back revision holds nothing",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(rolledBackRecord()) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name:      "a unit the run records at its stable revision holds nothing while an instance is still off it",
			build:     func() *v1beta1.InferenceService { return stableRunISVC(v1beta1.RolloutPhaseRollingBack) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name: "a recorded step under such a run keeps its own partition",
			build: func() *v1beta1.InferenceService {
				isvc := stableRunISVC(v1beta1.RolloutPhaseRollingBack)
				rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.EngineComponent, rollingRecord())
				return isvc
			},
			component: v1beta1.EngineComponent, desired: 4, want: 2, wantOK: true,
		},
	})
}

// The last live step holds one stable instance. Completing that step releases it.
func TestEffectivePartition_StepsStageTheFleet(t *testing.T) {
	checkPartitionCases(t, []partitionCase{
		{
			name:      "a finished unit releases its last held instance",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(recordAtStep(2)) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name:      "a unit past its last step releases its last held instance",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(recordAtStep(5)) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
		{
			name:      "the first step holds half the fleet",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(rollingRecord()) },
			component: v1beta1.EngineComponent, desired: 4, want: 2, wantOK: true,
		},
		{
			name:      "a paused step keeps its partition",
			build:     func() *v1beta1.InferenceService { return phasedRecordISVC(v1beta1.RolloutPhasePaused) },
			component: v1beta1.EngineComponent, desired: 4, want: 2, wantOK: true,
		},
		{
			name:      "the last live step keeps one stable instance",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(recordAtStep(1)) },
			component: v1beta1.EngineComponent, desired: 4, want: 1, wantOK: true,
		},
		{
			name:      "a single instance stages in place",
			build:     func() *v1beta1.InferenceService { return engineRecordISVC(rollingRecord()) },
			component: v1beta1.EngineComponent, desired: 1, want: 0, wantOK: true,
		},
		{
			name:      "a unit with no record starts on its first step",
			build:     func() *v1beta1.InferenceService { return canaryISVC(twoStep(), nil) },
			component: v1beta1.EngineComponent, desired: 4, want: 2, wantOK: true,
		},
	})
}

// A Failed phase holds all instances on the last live step. Once that step
// finishes, a Failed phase alone cannot hold any instance.
func TestEffectivePartition_FailedPhaseAtCompletion(t *testing.T) {
	failedAtStep := func(step int32) *v1beta1.InferenceService {
		isvc := engineRecordISVC(recordAtStep(step))
		setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseFailed)
		return isvc
	}
	checkPartitionCases(t, []partitionCase{
		{
			name:      "a failed phase at the last live step holds all instances",
			build:     func() *v1beta1.InferenceService { return failedAtStep(1) },
			component: v1beta1.EngineComponent, desired: 4, want: 4, wantOK: true,
		},
		{
			name:      "a failed phase after the last live step releases all instances",
			build:     func() *v1beta1.InferenceService { return failedAtStep(2) },
			component: v1beta1.EngineComponent, desired: 4, want: 0, wantOK: true,
		},
	})
}

// A negative step is an external write. The partition is read at the step
// the record's own traffic places the ladder at: a drain whose 100% shift
// is recorded keeps the final step's held floor, a unit that already read
// Stable keeps the sentinel's release, and a split keeps its own step.
func TestEffectivePartition_NegativeStepReadsTheRecord(t *testing.T) {
	cases := []struct {
		name   string
		phase  v1beta1.RolloutPhase
		weight int32
		want   int32
	}{
		{"drain at 100%", v1beta1.RolloutPhasePromoting, 100, 1},
		{"held final gate at 100%", v1beta1.RolloutPhasePaused, 100, 1},
		{"completed cutover", v1beta1.RolloutPhaseStable, 100, 0},
		{"first split", v1beta1.RolloutPhasePaused, 50, 4},
		{"staging before any split", v1beta1.RolloutPhasePending, 0, 4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			isvc := mixedUnitCanaryISVC(twoStep())
			rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.RouterComponent, &v1beta1.CanaryStatus{
				CanaryRevisionHash:    "new",
				StableRevisionHash:    "old",
				CurrentStep:           -1,
				ObservedTrafficWeight: c.weight,
			})
			setPhase(isvc, v1beta1.RouterComponent, c.phase)
			for _, member := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent} {
				p, ok := EffectivePartition(isvc, rollout.Policies{}, member, 8)
				if !ok || p == nil {
					t.Fatalf("%s: expected a canary partition", member)
				}
				if *p != c.want {
					t.Errorf("%s: partition %d, want %d", member, *p, c.want)
				}
			}
		})
	}
}

// The step sets the replica counts, traffic shares and progress reported for a unit.

func TestEffectivePartition(t *testing.T) {
	mk := func(steps ...v1beta1.RolloutGroupStep) *v1beta1.InferenceService {
		return &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary:     &v1beta1.GroupCanary{Steps: steps},
			}}}}}
	}

	// No canary → not active.
	if _, ok := EffectivePartition(&v1beta1.InferenceService{}, rollout.Policies{}, v1beta1.EngineComponent, 4); ok {
		t.Fatal("no canary must be inactive")
	}

	// Step 0 (no status yet) of a 50% step at N=4 → 2 new, partition = 4-2 = 2.
	isvc := mk(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	p, ok := EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4)
	if !ok || p == nil || *p != 2 {
		t.Fatalf("step0: want partition 2, got %v ok=%v", p, ok)
	}

	// Advance to the final step → 100% new, less the held floor: the last
	// stable instance stays until the cutover completes → partition 1.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CurrentStep: 1}
	p, ok = EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4)
	if !ok || p == nil || *p != 1 {
		t.Fatalf("final: want partition 1, got %v ok=%v", p, ok)
	}

	// Done sentinel (CurrentStep == len(steps)) → partition 0 (all on the canary
	// revision, the held instance rolls). A finished canary must NOT re-default
	// to a step's partition, which would hold instances on the old revision
	// after completion.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CurrentStep: 2}
	p, ok = EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4)
	if !ok || p == nil || *p != 0 {
		t.Fatalf("done sentinel: want partition 0, got %v ok=%v", p, ok)
	}

	// Rolled back (RolledBackRevisionHash set) → partition 0 regardless of step,
	// so the IR's RollbackToRevision target drives the revert without the partition
	// fighting it. Step 0 would otherwise be partition 2.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CurrentStep: 0, RolledBackRevisionHash: "rejected"}
	p, ok = EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4)
	if !ok || p == nil || *p != 0 {
		t.Fatalf("rolled back: want partition 0, got %v ok=%v", p, ok)
	}

	// The bare ome.io/rollout-rollback annotation does NOT change the partition —
	// EffectivePartition keys off status (RolledBackRevisionHash), set by the
	// executor, not the annotation directly.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CurrentStep: 0}
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	p, ok = EffectivePartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, 4)
	if !ok || p == nil || *p != 2 {
		t.Fatalf("annotation alone: want step-0 partition 2, got %v ok=%v", p, ok)
	}
}

// TestStepPartition pins the invariant that the canary step's partition is a
// returned rollout-control value: the merged Component's lifecycle — the
// user's update strategy — is never created or rewritten to carry it.
func TestStepPartition(t *testing.T) {
	n := 4
	isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("50%"), Traffic: 50},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			}},
		}}}}}
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: 4}
	p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext))
	if p == nil || *p != 2 {
		t.Fatalf("step0 50%% of 4 → partition 2, got %v", p)
	}
	if ext.Lifecycle != nil {
		t.Fatal("the step partition must not create the user's lifecycle chain")
	}

	// The step is sized against the replica's live count: scaled to ten above
	// a declared minimum of four, a 50% step holds five and stages five. The
	// resolver the projector evaluates sizes the same way.
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(i32(10), ext)); p == nil || *p != 5 {
		t.Fatalf("step0 50%% of the live ten → partition 5, got %v", p)
	}
	resolve := PartitionResolver(isvc, rollout.Policies{}, v1beta1.EngineComponent)
	if resolve == nil {
		t.Fatal("an effective canary group governs its member's partition")
	}
	if p := resolve(10); p == nil || *p != 5 {
		t.Fatalf("the resolver at ten → partition 5, got %v", p)
	}
	if PartitionResolver(isvc, rollout.Policies{}, v1beta1.RouterComponent) != nil {
		t.Fatal("a Component outside every canary group has no partition resolver")
	}

	// A user-set rollingUpdate.partition survives the canary untouched: the
	// step value travels on spec.pacing.partition, not in the user's strategy.
	user := int32(1)
	extUser := &v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: 4,
		Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{Partition: &user}}}}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, extUser)); p == nil || *p != 2 {
		t.Fatalf("step partition must be computed regardless of the user partition, got %v", p)
	}
	if got := extUser.Lifecycle.UpdateStrategy.RollingUpdate.Partition; got == nil || *got != 1 {
		t.Fatalf("user rollingUpdate.partition must be preserved, got %v", got)
	}

	// No canary → nil (and the lifecycle chain is not created).
	ext2 := &v1beta1.ComponentExtensionSpec{MinReplicas: &n}
	if p := StepPartition(&v1beta1.InferenceService{}, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext2)); p != nil {
		t.Fatalf("no canary must yield no partition, got %d", *p)
	}
	if ext2.Lifecycle != nil {
		t.Fatal("no canary must not touch lifecycle")
	}

	// Negative CurrentStep (status is an unvalidated subresource, an external
	// write can go below 0) must clamp to step 0, not panic indexing plan.Steps.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CurrentStep: -1}
	ext3 := &v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: 4}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext3)); p == nil || *p != 2 {
		t.Fatalf("negative step must clamp to step-0 partition 2, got %v", p)
	}
}

// TestPlanGateHoldPartition pins the pre-open hold: a Component in a
// canary-kind group with no effective plan gets a full hold (every
// Instance), returned as a value and never written into the user's
// lifecycle; Components outside such a group get none.
func TestPlanGateHoldPartition(t *testing.T) {
	n := 4
	isvc := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "unresolved", Progression: v1beta1.RolloutProgressionCanary},
		}}}}}
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: 4}
	if p := PlanGateHoldPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 4 {
		t.Fatalf("canary-kind group without a plan must hold every Instance (4), got %v", p)
	}
	if ext.Lifecycle != nil {
		t.Fatal("the plan-gate hold must not create the user's lifecycle chain")
	}
	// Every Instance means the replica's live count: a fleet scaled to ten
	// above its declared minimum of four is held at ten, through the
	// resolver the projector evaluates as well.
	if p := PlanGateHoldPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(i32(10), ext)); p == nil || *p != 10 {
		t.Fatalf("the plan-gate hold must cover the live ten Instances, got %v", p)
	}
	if resolve := PartitionResolver(isvc, rollout.Policies{}, v1beta1.EngineComponent); resolve == nil {
		t.Fatal("a declared canary-kind group governs its member's partition")
	} else if p := resolve(10); p == nil || *p != 10 {
		t.Fatalf("the resolver must hold the live ten Instances, got %v", p)
	}
	if p := PlanGateHoldPartition(isvc, rollout.Policies{}, v1beta1.RouterComponent, DesiredReplicas(nil, ext)); p != nil {
		t.Fatalf("a Component outside the canary-kind group must get no hold, got %d", *p)
	}
	if !Governs(isvc, rollout.Policies{}, v1beta1.EngineComponent) || Governs(isvc, rollout.Policies{}, v1beta1.RouterComponent) {
		t.Fatal("a canary governs exactly the members of its declared group")
	}
}

// The stable revision determines which version a new replica should run.

// The revision a replica created for a Component comes up on is the name of
// the stable revision's ControllerRevision, read from the rolled-back run's
// record, the canary record, or a member's own rolled-out record; it is
// empty when the rollback stopped for want of a stable revision, when no
// canary governs the Component, and when no stable revision is known. A
// unit whose step holds a side names it too (the table below has every
// state).
func TestStableSideTarget(t *testing.T) {
	held := rolledBackPair
	policies := rollout.Policies{}

	isvc := held()
	if got := StableSideTarget(isvc, policies, v1beta1.EngineComponent); got != "svc-engine-old" {
		t.Fatalf("engine under the hold: %q, want svc-engine-old", got)
	}
	if got := StableSideTarget(isvc, policies, v1beta1.DecoderComponent); got != "svc-decoder-decold" {
		t.Fatalf("decoder under the hold: %q, want svc-decoder-decold", got)
	}
	if got := StableSideTarget(isvc, policies, v1beta1.RouterComponent); got != "" {
		t.Fatalf("a Component outside the group: %q, want none", got)
	}

	noRun := held()
	noRun.Status.Rollout = nil
	if got := StableSideTarget(noRun, policies, v1beta1.EngineComponent); got != "svc-engine-old" {
		t.Fatalf("the canary record names the primary's stable revision: %q", got)
	}
	decoder := noRun.Status.Components[v1beta1.DecoderComponent]
	decoder.LatestRolledoutRevision = coordination.PerRevisionServiceName("svc", v1beta1.DecoderComponent, "decold")
	noRun.Status.Components[v1beta1.DecoderComponent] = decoder
	if got := StableSideTarget(noRun, policies, v1beta1.DecoderComponent); got != "svc-decoder-decold" {
		t.Fatalf("a secondary's rolled-out record names its stable revision: %q", got)
	}

	unknown := held()
	unknown.Status.Rollout = nil
	if got := StableSideTarget(unknown, policies, v1beta1.DecoderComponent); got != "" {
		t.Fatalf("a member with no stable revision known: %q, want none", got)
	}

	heldUnit := held()
	cs := rollout.CanaryStatusFor(&heldUnit.Status, v1beta1.EngineComponent)
	cs.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureStableRevisionMissing, Time: &metav1.Time{Time: metav1.Now().Time}}
	if got := StableSideTarget(heldUnit, policies, v1beta1.EngineComponent); got != "" {
		t.Fatalf("a rollback stopped for want of a stable revision: %q, want none", got)
	}

	live := held()
	rollout.CanaryStatusFor(&live.Status, v1beta1.EngineComponent).RolledBackRevisionHash = ""
	if got := StableSideTarget(live, policies, v1beta1.EngineComponent); got != "svc-engine-old" {
		t.Fatalf("a unit whose step holds a side and records no rollback: %q, want svc-engine-old", got)
	}

	unmoved := pinActiveRun(held())
	rollout.CanaryStatusFor(&unmoved.Status, v1beta1.EngineComponent).RolledBackRevisionHash = ""
	unmoved.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	}
	if got := StableSideTarget(unmoved, policies, v1beta1.DecoderComponent); got != "" {
		t.Fatalf("a member the run left at its stable revision: %q, want none (its spec is that revision)", got)
	}
	if got := StableSideTarget(unmoved, policies, v1beta1.EngineComponent); got != "svc-engine-old" {
		t.Fatalf("the member the run moves, beside one it left alone: %q, want svc-engine-old", got)
	}

	ungoverned := held()
	ungoverned.Spec.Rollout = nil
	if got := StableSideTarget(ungoverned, policies, v1beta1.EngineComponent); got != "" {
		t.Fatalf("a Component no canary governs: %q, want none", got)
	}
}

// rolledBackPair is a two-member canary group whose engine rolled back to
// "old" and holds, and whose run record names "decold" as the decoder's
// stable revision.
func rolledBackPair() *v1beta1.InferenceService {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Name = "svc"
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.EngineComponent, &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new", StableRevisionHash: "old", RolledBackRevisionHash: "new",
	})
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseRolledBack
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunRolledBack,
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
			{Component: v1beta1.DecoderComponent, Revision: "decnew", StableRevision: "decold"},
		},
	}}
	return isvc
}

// stableSideCases is one row per canary state: the fixture that drives the
// unit there and the revision a replica of the engine created in that state
// comes up on. A step short of the last, a stop and a rollback keep a stable
// side. The final step keeps none: its share is the whole fleet, and a member
// rebuilt on the stable side there would break the unit's canary path and
// rest the other member's traffic on its one held Instance for two load
// rounds. A unit with no record, a cutover past its release and a stop with
// no stable revision leave the created replica to the spec as well.
func stableSideCases() []struct {
	state   string
	fixture func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)
	want    string
} {
	const stable = "svc-engine-old"
	return []struct {
		state   string
		fixture func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)
		want    string
	}{
		{"Idle", fixtureIdle, ""},
		{"Staging", fixtureStaging, stable},
		{"Staging/Final", fixtureStagingFinal, ""},
		{"Serving/Manual", fixtureServingManual, stable},
		{"Serving/Timed", fixtureServingTimed, stable},
		{"Serving/Analysis", fixtureServingAnalysis, stable},
		{"PreHold", fixturePreHold, stable},
		{"Draining", fixtureDraining, ""},
		{"Draining/Held", fixtureDrainingHeld, ""},
		{"Draining/ShortInWindow", fixtureDrainingShortInWindow, ""},
		{"Draining/ShortElapsed", fixtureDrainingShort, ""},
		{"Done/Rolling", fixtureDoneRolling, ""},
		{"Done", fixtureDone, ""},
		{"RollingBack", fixtureRollingBack, stable},
		{"RolledBack", fixtureRolledBack, stable},
		{"Failed", fixtureFailed, stable},
		{"Failed/StableMissing", fixtureFailedStableMissing, ""},
	}
}

// A replica of a canary member deleted and projected again is created on
// the stable side its unit keeps: under a step short of the last, a stop or
// a rollback it comes up on the stable revision, so the step's partition has
// a revision to hold its Instances on and the step stages its share from
// there; at the final step, with no record, after the cutover's release, and
// under a stop with no stable revision it comes up on the spec's revision.
//
// Cells: canary/Idle/replica.reprojected[primary]/before, canary/Staging/replica.reprojected[primary]/before, canary/Staging/Final/replica.reprojected[primary]/before, canary/Serving/Manual/replica.reprojected[primary]/before, canary/Serving/Timed/replica.reprojected[primary]/before, canary/Serving/Analysis/replica.reprojected[primary]/before, canary/PreHold/replica.reprojected[primary]/before, canary/Draining/replica.reprojected[primary]/before, canary/Draining/Held/replica.reprojected[primary]/before, canary/Draining/ShortInWindow/replica.reprojected[primary]/before, canary/Draining/ShortElapsed/replica.reprojected[primary]/before, canary/Done/Rolling/replica.reprojected[primary]/before, canary/Done/replica.reprojected[primary]/before, canary/RollingBack/replica.reprojected[primary]/before, canary/RolledBack/replica.reprojected[primary]/before, canary/Failed/replica.reprojected[primary]/before, canary/Failed/StableMissing/replica.reprojected[primary]/before
func TestStableSideTarget_AReplicaCreatedUnderEachUnitState(t *testing.T) {
	for _, tc := range stableSideCases() {
		t.Run(tc.state, func(t *testing.T) {
			isvc, _ := tc.fixture(t)
			got := StableSideTarget(isvc, rollout.Policies{}, v1beta1.EngineComponent)
			if got != tc.want {
				t.Fatalf("a replica created at %s comes up on %q, want %q", tc.state, got, tc.want)
			}
		})
	}
}

// An inline canary and a referenced canary make the same rollout decisions.

// projection is what the controller projects onto the InferenceReplica for
// a Component of the group.
type projection struct {
	Effective *int32
	Active    bool
	Step      *int32
	PlanGate  *int32
}

func TestProjection_ReferencedCanaryProjectsLikeInline(t *testing.T) {
	n := 4
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: 4}
	for _, phase := range executorPhases {
		t.Run(phase.name, func(t *testing.T) {
			readings := map[string]string{}
			var inline projection
			for _, f := range executorForms() {
				in := baseInputs(f.isvc, nil)
				phase.apply(t, f, &in)
				policies := rollout.PoliciesOf(f.isvc.Namespace, f.policy)
				p := projection{
					Step:     StepPartition(f.isvc, policies, v1beta1.EngineComponent, DesiredReplicas(nil, ext)),
					PlanGate: PlanGateHoldPartition(f.isvc, policies, v1beta1.EngineComponent, DesiredReplicas(nil, ext)),
				}
				p.Effective, p.Active = EffectivePartition(f.isvc, policies, v1beta1.EngineComponent, int32(n))
				raw, err := json.Marshal(p)
				if err != nil {
					t.Fatal(err)
				}
				readings[f.name] = string(raw)
				if f.name == "inline" {
					inline = p
				}
			}
			if readings["inline"] != readings["referenced"] {
				t.Fatalf("the referenced canary projects differently from its inline form\ninline:     %s\nreferenced: %s", readings["inline"], readings["referenced"])
			}
			if !inline.Active || inline.Step == nil {
				t.Fatalf("the inline form must project a step partition, got %s", readings["inline"])
			}
		})
	}
}
