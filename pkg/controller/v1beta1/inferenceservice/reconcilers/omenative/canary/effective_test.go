package canary

import (
	"context"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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
