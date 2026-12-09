package canary

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/rollout"
)

func statusWithRecord(cs *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase) *v1beta1.InferenceServiceStatus {
	return &v1beta1.InferenceServiceStatus{
		Canary: cs.DeepCopy(),
		Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {Canary: cs.DeepCopy(), RolloutPhase: phase},
		},
	}
}

func engineRecord(s *v1beta1.InferenceServiceStatus) *v1beta1.CanaryStatus {
	return s.Components[v1beta1.EngineComponent].Canary
}

// isvcWith wraps a status in an object with no rollout spec: only the
// Components carrying a record are executor-owned.
func isvcWith(s *v1beta1.InferenceServiceStatus) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{Status: *s}
}

// A pass that read the current record writes its decision.
func TestBaseKeepsADecisionMadeFromTheCurrentRecord(t *testing.T) {
	read := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new"}, v1beta1.RolloutPhasePaused)
	base := NewBase(isvcWith(read))
	desired := read.DeepCopy()
	engineRecord(desired).RolledBackRevisionHash = "new"
	live := read.DeepCopy()

	if base.PreserveFresh(desired, live) || base.Stale() {
		t.Fatal("a decision made from the current record was treated as stale")
	}
	if engineRecord(desired).RolledBackRevisionHash != "new" {
		t.Fatalf("the pass's decision was dropped: %+v", engineRecord(desired))
	}
}

// A pass that read a stale copy keeps the live record, phase and traffic,
// and reports it so the pass decides again from the current record.
func TestBaseKeepsTheLiveRecordOverAStalePass(t *testing.T) {
	stale := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new"}, v1beta1.RolloutPhasePaused)
	base := NewBase(isvcWith(stale))
	live := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", RolledBackRevisionHash: "new"}, v1beta1.RolloutPhaseRollingBack)
	entry := live.Components[v1beta1.EngineComponent]
	entry.Traffic = []v1beta1.ComponentTrafficTarget{{RevisionName: "stable", Percent: 100}}
	live.Components[v1beta1.EngineComponent] = entry
	desired := stale.DeepCopy()
	// The stale pass stepped the canary it believed was still live.
	engineRecord(desired).CurrentStep = 1
	desired.Canary.CurrentStep = 1
	entry = desired.Components[v1beta1.EngineComponent]
	entry.RolloutPhase = v1beta1.RolloutPhasePending
	entry.Lifecycle = &v1beta1.LifecycleStatus{ReadyReplicas: 3}
	desired.Components[v1beta1.EngineComponent] = entry

	if !base.PreserveFresh(desired, live) || !base.Stale() {
		t.Fatal("a decision made from a stale record was not detected")
	}
	got := desired.Components[v1beta1.EngineComponent]
	if got.Canary.RolledBackRevisionHash != "new" || got.Canary.CurrentStep != 0 || got.RolloutPhase != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the live record was not kept: %+v phase=%q", got.Canary, got.RolloutPhase)
	}
	if len(got.Traffic) != 1 || got.Traffic[0].Percent != 100 {
		t.Fatalf("the live traffic was not kept: %+v", got.Traffic)
	}
	if desired.Canary.RolledBackRevisionHash != "new" || desired.Canary.CurrentStep != 0 {
		t.Fatalf("the live alias was not kept: %+v", desired.Canary)
	}
	if got.Lifecycle == nil || got.Lifecycle.ReadyReplicas != 3 {
		t.Fatalf("state the executor does not own was touched: %+v", got.Lifecycle)
	}
}

// A live record that appeared after the pass read no record is newer too.
func TestBaseKeepsARecordThePassNeverRead(t *testing.T) {
	base := NewBase(&v1beta1.InferenceService{})
	live := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new"}, v1beta1.RolloutPhasePending)
	desired := &v1beta1.InferenceServiceStatus{}

	if !base.PreserveFresh(desired, live) {
		t.Fatal("a record the pass never read was overwritten")
	}
	if engineRecord(desired) == nil || engineRecord(desired).CanaryRevisionHash != "new" || desired.Canary == nil {
		t.Fatalf("the live record was not kept: %+v", desired)
	}
}

// The state a write persisted is the base of the pass's later decisions.
func TestBaseAdvancesToTheWrittenState(t *testing.T) {
	read := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "old", RolledBackRevisionHash: "old"}, v1beta1.RolloutPhaseRolledBack)
	base := NewBase(isvcWith(read))
	written := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new"}, v1beta1.RolloutPhasePending)
	base.Advance(written)
	desired := written.DeepCopy()
	engineRecord(desired).CurrentStep = 1

	if base.PreserveFresh(desired, written.DeepCopy()) || base.Stale() {
		t.Fatal("a decision made from the state this pass wrote was treated as stale")
	}
	if engineRecord(desired).CurrentStep != 1 {
		t.Fatalf("the pass's decision was dropped: %+v", engineRecord(desired))
	}
}

// Without a base nothing is guarded.
func TestNilBaseGuardsNothing(t *testing.T) {
	var base *Base
	desired := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new"}, v1beta1.RolloutPhasePaused)
	live := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", RolledBackRevisionHash: "new"}, v1beta1.RolloutPhaseRollingBack)
	if base.PreserveFresh(desired, live) || base.Stale() {
		t.Fatal("a nil base must not guard")
	}
	if engineRecord(desired).RolledBackRevisionHash != "" {
		t.Fatal("a nil base must not touch the status")
	}
}

// A secondary of a canary group carries no record of its own, yet its traffic
// is the executor's: a live write to it is kept over a stale pass exactly as
// the primary's is. Outside a canary group the same Component is not guarded.
func TestBaseKeepsALiveSecondaryTrafficOverAStalePass(t *testing.T) {
	read := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     &v1beta1.GroupCanary{Steps: twoStep()},
	}}}}}
	read.Status = *statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new"}, v1beta1.RolloutPhasePaused)
	split := []v1beta1.ComponentTrafficTarget{{RevisionName: "d-new", Percent: 50}, {RevisionName: "d-stable", Percent: 50}}
	whole := []v1beta1.ComponentTrafficTarget{{RevisionName: "d-stable", Percent: 100}}

	base := NewBase(read)
	live := read.Status.DeepCopy()
	live.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{Traffic: whole}
	desired := read.Status.DeepCopy()
	desired.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{Traffic: split}
	if !base.PreserveFresh(desired, live) || !base.Stale() {
		t.Fatal("a newer live split on a secondary was not detected")
	}
	if got := desired.Components[v1beta1.DecoderComponent].Traffic; len(got) != 1 || got[0].RevisionName != "d-stable" {
		t.Fatalf("the live secondary traffic was not kept: %+v", got)
	}

	unowned := NewBase(&v1beta1.InferenceService{Status: *read.Status.DeepCopy()})
	desired = read.Status.DeepCopy()
	desired.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{Traffic: split}
	if unowned.PreserveFresh(desired, live) || unowned.Stale() {
		t.Fatal("a Component outside every canary group is not the executor's to guard")
	}
	if got := desired.Components[v1beta1.DecoderComponent].Traffic; len(got) != 2 {
		t.Fatalf("the pass's own write to an unowned Component was dropped: %+v", got)
	}
}

// The rolled-out revision fields of an owned Component are the executor's:
// a live record of a completed promotion is kept over a stale pass, and a
// pass whose read differs from the live object in those fields alone read a
// stale copy.
func TestBaseKeepsTheLiveRolledOutRevisionsOverAStalePass(t *testing.T) {
	read := statusWithRecord(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", CurrentStep: 1}, v1beta1.RolloutPhasePromoting)
	base := NewBase(isvcWith(read))
	live := read.DeepCopy()
	entry := live.Components[v1beta1.EngineComponent]
	entry.LatestReadyRevision, entry.LatestRolledoutRevision, entry.PreviousRolledoutRevision = "e-new", "e-new", "e-old"
	live.Components[v1beta1.EngineComponent] = entry
	desired := read.DeepCopy()
	entry = desired.Components[v1beta1.EngineComponent]
	entry.LatestReadyRevision = "e-stale"
	desired.Components[v1beta1.EngineComponent] = entry

	if !base.PreserveFresh(desired, live) || !base.Stale() {
		t.Fatal("a live record that differs in the rolled-out revisions alone was not detected")
	}
	got := desired.Components[v1beta1.EngineComponent]
	if got.LatestReadyRevision != "e-new" || got.LatestRolledoutRevision != "e-new" || got.PreviousRolledoutRevision != "e-old" {
		t.Fatalf("the live rolled-out revisions were not kept: ready %q latest %q previous %q",
			got.LatestReadyRevision, got.LatestRolledoutRevision, got.PreviousRolledoutRevision)
	}
}

// The flush tells a stale pass apart on the whole record and the phase, not
// on the fields a step moves: a hold whose record changed only in its
// capacity-wait clock, or only in the phase the revert projected, still
// keeps the live state over a pass that read the copy before it.
//
// Cells: canary/Draining/ShortInWindow/pass.staleRecord/before, canary/Draining/ShortElapsed/pass.staleRecord/before, canary/RolledBack/pass.staleRecord/before
func TestBaseKeepsALiveHoldOverAPassThatMissedItsClockOrPhase(t *testing.T) {
	drain := &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", CurrentStep: 1, ObservedTrafficWeight: 100}
	shortDrain := drain.DeepCopy()
	shortDrain.CapacityWaitSince = &metav1.Time{Time: time.Unix(1000, 0)}
	revert := &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", RolledBackRevisionHash: "new"}
	cases := []struct {
		name        string
		stale, live *v1beta1.InferenceServiceStatus
	}{
		{"a drain that dipped since the copy was read", statusWithRecord(drain, v1beta1.RolloutPhasePromoting), statusWithRecord(shortDrain, v1beta1.RolloutPhasePromoting)},
		{"a revert that completed since the copy was read", statusWithRecord(revert, v1beta1.RolloutPhaseRollingBack), statusWithRecord(revert, v1beta1.RolloutPhaseRolledBack)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			base := NewBase(isvcWith(c.stale))
			desired := c.stale.DeepCopy()
			if !base.PreserveFresh(desired, c.live) || !base.Stale() {
				t.Fatal("a pass that read the copy before the hold moved was not treated as stale")
			}
			if got, want := engineRecord(desired), engineRecord(c.live); !equality.Semantic.DeepEqual(got, want) {
				t.Fatalf("the live record was not kept: got %+v, want %+v", got, want)
			}
			if got, want := desired.Components[v1beta1.EngineComponent].RolloutPhase, c.live.Components[v1beta1.EngineComponent].RolloutPhase; got != want {
				t.Fatalf("the live phase was not kept: got %q, want %q", got, want)
			}
		})
	}
}

// A pass that read a copy of the record from before its last write, in any
// state the executor holds a unit in, has its decision dropped and the live
// record, phase and traffic kept. Each case takes the live status from the
// grid fixture of the state and reads the copy one write older.
func TestBaseKeepsTheLiveRecordInEveryHoldingState(t *testing.T) {
	cases := []struct {
		name    string
		fixture func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)
		state   rollout.CanaryState
		phase   v1beta1.RolloutPhase
	}{
		{"Draining", fixtureDraining, rollout.CanaryStateDraining, v1beta1.RolloutPhasePromoting},
		{"DrainingHeld", fixtureDrainingHeld, rollout.CanaryStateDraining, v1beta1.RolloutPhasePaused},
		{"DoneRolling", fixtureDoneRolling, rollout.CanaryStateDone, v1beta1.RolloutPhasePromoting},
		{"Done", fixtureDone, rollout.CanaryStateDone, v1beta1.RolloutPhaseStable},
		{"RollingBack", fixtureRollingBack, rollout.CanaryStateRollingBack, v1beta1.RolloutPhaseRollingBack},
		{"Failed", fixtureFailed, rollout.CanaryStateFailed, v1beta1.RolloutPhaseFailed},
		{"FailedStableMissing", fixtureFailedStableMissing, rollout.CanaryStateFailed, v1beta1.RolloutPhaseFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			isvc, _ := c.fixture(t)
			live := isvc.Status.DeepCopy()
			steps := len(isvc.Spec.Rollout.Groups[0].Canary.Steps)
			if got := rollout.StateOf(engineRecord(live), live.Components[v1beta1.EngineComponent].RolloutPhase, steps); got != c.state {
				t.Fatalf("the fixture reads %q, want %q", got, c.state)
			}
			if got := live.Components[v1beta1.EngineComponent].RolloutPhase; got != c.phase {
				t.Fatalf("the fixture's phase is %q, want %q", got, c.phase)
			}
			// The copy predates the record's last write: its step clock is a
			// minute older, or its capacity wait is still open.
			stale := live.DeepCopy()
			older := engineRecord(stale)
			if older.StepEnteredTime != nil {
				older.StepEnteredTime = &metav1.Time{Time: older.StepEnteredTime.Add(-time.Minute)}
			} else {
				older.CapacityWaitSince = &metav1.Time{Time: time.Unix(1000, 0)}
			}
			stale.Canary = older.DeepCopy()
			base := NewBase(isvcWith(stale))
			// The stale pass decided from the copy and re-projected the phase.
			desired := stale.DeepCopy()
			entry := desired.Components[v1beta1.EngineComponent]
			entry.RolloutPhase = v1beta1.RolloutPhasePending
			desired.Components[v1beta1.EngineComponent] = entry

			if !base.PreserveFresh(desired, live) || !base.Stale() {
				t.Fatal("a pass that read the copy before the last write was not treated as stale")
			}
			if got, want := engineRecord(desired), engineRecord(live); !equality.Semantic.DeepEqual(got, want) {
				t.Fatalf("the live record was not kept: got %+v, want %+v", got, want)
			}
			if got := desired.Components[v1beta1.EngineComponent].RolloutPhase; got != c.phase {
				t.Fatalf("the live phase was not kept: got %q, want %q", got, c.phase)
			}
			if got, want := desired.Components[v1beta1.EngineComponent].Traffic, live.Components[v1beta1.EngineComponent].Traffic; !equality.Semantic.DeepEqual(got, want) {
				t.Fatalf("the live traffic was not kept: got %+v, want %+v", got, want)
			}
		})
	}
}

func TestBaseKeepsFirstWaitWarningsWithTheirTraffic(t *testing.T) {
	isvc, _, _ := inheritedEngineRoute(t)
	key := firstWaitKey(v1beta1.EngineComponent)
	for _, members := range []string{"", "engine"} {
		base := NewBase(isvc)
		live := isvc.DeepCopy()
		setFirstWaitWarnings(&live.Status, key, members)
		if !base.PreserveFresh(&isvc.Status, &live.Status) {
			t.Fatalf("a newer first wait with members %q must survive a stale write", members)
		}
		if got, ok := isvc.Status.Annotations[key]; !ok || got != members {
			t.Fatalf("stored warning members %q, present %t, want %q", got, ok, members)
		}
	}
	base := NewBase(isvc)
	live := isvc.DeepCopy()
	delete(live.Status.Annotations, key)
	if !base.PreserveFresh(&isvc.Status, &live.Status) {
		t.Fatal("the first split must clear the wait on a stale write")
	}
	if _, found := isvc.Status.Annotations[key]; found {
		t.Fatal("the stale write kept the warning after the first split")
	}
}

// A stale service read preserves the rollback while each replica observes its settings.

// newPassSim starts an engine and decoder on a new pairing protocol.
// Both replicas have the first step's partition and one Ready pod per revision.
func newPassSim(t *testing.T, name string) *passSim {
	t.Helper()
	ns := "default"
	n2 := 2
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     &v1beta1.GroupCanary{Steps: twoStep()},
	}}}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: simEngineCanary, StableRevision: simEngineStable},
		{Component: v1beta1.DecoderComponent, Revision: simDecoderCanary, StableRevision: simDecoderStable},
	}
	one := int32(1)
	replica := func(comp v1beta1.ComponentType, stable, canary string) *v1beta1.InferenceReplica {
		r := ir(ns, name, comp, canary)
		r.Spec.Component = comp
		r.Generation = 1
		r.Status.ObservedGeneration = 1
		r.Status.CurrentRevision = name + "-" + string(comp) + "-" + stable
		r.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: &one}
		return r
	}
	objs := []client.Object{isvc,
		replica(v1beta1.EngineComponent, simEngineStable, simEngineCanary),
		replica(v1beta1.DecoderComponent, simDecoderStable, simDecoderCanary),
		canaryPod(ns, name, "engine", simEngineStable, name+"-engine-0"),
		canaryPod(ns, name, "engine", simEngineCanary, name+"-engine-1"),
		canaryPod(ns, name, "decoder", simDecoderStable, name+"-decoder-0"),
		canaryPod(ns, name, "decoder", simDecoderCanary, name+"-decoder-1"),
		pairedRevision(ns, name, "engine", simEngineStable, 1, pdStableProtocol),
		pairedRevision(ns, name, "engine", simEngineCanary, 2, pdCanaryProtocol),
		pairedRevision(ns, name, "decoder", simDecoderStable, 1, pdStableProtocol),
		pairedRevision(ns, name, "decoder", simDecoderCanary, 2, pdCanaryProtocol),
	}
	return newPassSimWith(t, ns, name, []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, objs)
}

// Each replica gets a rollback target and a released partition exactly once,
// even when the next pass reads an older copy of the service.
func TestPDRollbackHoldsAcrossStalePasses(t *testing.T) {
	s := newPassSim(t, "swap")
	s.pass("serve", false)
	if got := s.persisted().Status.Components[v1beta1.EngineComponent].RolloutPhase; got != v1beta1.RolloutPhasePaused {
		t.Fatalf("the first split must serve before the rollback, got %q", got)
	}
	entered := rollout.CanaryStatusFor(&s.persisted().Status, v1beta1.EngineComponent).StepEnteredTime

	s.annotate(constants.RolloutRollbackAnnotation, "true")
	s.pass("roll back", false)
	s.expectHold("roll back")
	if s.specWrites[v1beta1.EngineComponent] != 1 || s.specWrites[v1beta1.DecoderComponent] != 1 {
		t.Fatalf("rollback must update each replica's spec once, got %v writes", s.specWrites)
	}

	// The replicas observe the rollback one at a time. The cache can serve
	// the previous service version until it catches up.
	members := []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent}
	for i := 0; i < 8; i++ {
		s.catchUp(members[i%2])
		s.pass(fmt.Sprintf("stale %d", i), true)
		s.expectHold(fmt.Sprintf("stale pass %d", i))
	}
	s.catchUp(v1beta1.EngineComponent)
	s.catchUp(v1beta1.DecoderComponent)
	s.pass("current", false)
	s.expectHold("current pass")

	if cs := rollout.CanaryStatusFor(&s.persisted().Status, v1beta1.EngineComponent); !cs.StepEnteredTime.Equal(entered) {
		t.Fatalf("the step start time changed during rollback from %v to %v", entered, cs.StepEnteredTime)
	}
	// Each replica gets two writes across all these passes.
	if s.specWrites[v1beta1.EngineComponent] != 2 || s.specWrites[v1beta1.DecoderComponent] != 2 {
		t.Fatalf("a replica's spec moves once per decided change, got %v writes", s.specWrites)
	}
	for _, comp := range members {
		if got := irprojector.IRPartition(s.replica(comp)); got != 0 {
			t.Fatalf("%s must release its partition for the revert, got %d", comp, got)
		}
	}
}

// A rollback finishes when the replica observes its new settings and the last pod returns.

const (
	simRetargetStable   = "a"
	simRetargetPartial  = "b"
	simRetargetCanary   = "c"
	simRetargetReplicas = 4
)

// newRetargetRollbackSim is a single-Component [engine] canary group after a
// mid-canary retarget: stable a, the first target b replaced by c while the
// first step held, the run recorded toward c over stable a, two ready pods on
// each of a and c, and the first step's partition projected on the replica.
func newRetargetRollbackSim(t *testing.T, name string) *passSim {
	t.Helper()
	ns := "default"
	n := simRetargetReplicas
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n}}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     &v1beta1.GroupCanary{Steps: twoStep()},
	}}}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: simRetargetCanary, StableRevision: simRetargetStable},
	}
	closed := metav1.NewTime(isvc.Status.Rollout.ActiveRun.OpenedAt.Add(-time.Minute))
	isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
		Outcome:  v1beta1.RolloutRunSuperseded,
		OpenedAt: &closed,
		ClosedAt: &closed,
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.EngineComponent, Revision: simRetargetPartial, StableRevision: simRetargetStable},
		},
	}
	partition := int32(2)
	replica := ir(ns, name, v1beta1.EngineComponent, simRetargetCanary)
	replica.Spec.Component = v1beta1.EngineComponent
	replica.Generation = 1
	replica.Status.ObservedGeneration = 1
	replica.Status.CurrentRevision = name + "-engine-" + simRetargetStable
	replica.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: &partition}
	objs := []client.Object{isvc, replica,
		canaryPod(ns, name, "engine", simRetargetStable, name+"-engine-0"),
		canaryPod(ns, name, "engine", simRetargetStable, name+"-engine-1"),
		canaryPod(ns, name, "engine", simRetargetCanary, name+"-engine-2"),
		canaryPod(ns, name, "engine", simRetargetCanary, name+"-engine-3"),
		canaryControllerRevision(ns, name, "engine", simRetargetStable, 1),
		canaryControllerRevision(ns, name, "engine", simRetargetPartial, 2),
		canaryControllerRevision(ns, name, "engine", simRetargetCanary, 3),
	}
	return newPassSimWith(t, ns, name, []v1beta1.ComponentType{v1beta1.EngineComponent}, objs)
}

// After a target change, the replica replaces pods on the rejected revision.
// The service must record RolledBack by the pass after the last pod returns
// and keep that phase on later reads.
func TestRetargetRollbackWritesRolledBackAsReplicaConverges(t *testing.T) {
	s := newRetargetRollbackSim(t, "retarget")
	s.pass("serve", false)
	if got := s.persistedPhase(); got != v1beta1.RolloutPhasePaused {
		t.Fatalf("the first split must serve before the rollback, got %q", got)
	}
	s.annotate(constants.RolloutRollbackAnnotation, "true")
	s.pass("roll back", false)
	if cs := rollout.CanaryStatusFor(&s.persisted().Status, v1beta1.EngineComponent); cs == nil ||
		cs.RolledBackRevisionHash != simRetargetCanary || s.persistedPhase() != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the rollback must record the rejected revision and hold RollingBack, got %+v phase=%q", cs, s.persistedPhase())
	}
	if !s.pinnedAtStable(v1beta1.EngineComponent, simRetargetStable) {
		t.Fatal("the rollback pass must set the replica to stable")
	}

	const budget = 24
	converged, landed := -1, -1
	var trace []string
	for i := 0; i < budget; i++ {
		// The replica controller observes the last spec write between passes,
		// except that the pass re-enqueued by the stable write runs first.
		if i > 0 {
			s.catchUp(v1beta1.EngineComponent)
		}
		remaining := true
		if s.revertObserved(v1beta1.EngineComponent) {
			remaining = s.revertTick(simRetargetStable)
		}
		if !remaining && converged < 0 {
			converged = i
		}
		s.pass(fmt.Sprintf("pass %d", i), true)
		r := s.replica(v1beta1.EngineComponent)
		cs := rollout.CanaryStatusFor(&s.persisted().Status, v1beta1.EngineComponent)
		rejected := ""
		if cs != nil {
			rejected = cs.RolledBackRevisionHash
		}
		trace = append(trace, fmt.Sprintf("pass %d: offStable=%v gen=%d observed=%d partition=%d rejected=%q phase=%s",
			i, remaining, r.Generation, r.Status.ObservedGeneration, irprojector.IRPartition(r), rejected, s.persistedPhase()))
		if s.persistedPhase() == v1beta1.RolloutPhaseRolledBack {
			if landed < 0 {
				landed = i
			}
		} else if landed >= 0 {
			t.Fatalf("the rolled-back hold regressed at pass %d:\n%s", i, strings.Join(trace, "\n"))
		}
		// The hold is checked across passes after the terminal write.
		if landed >= 0 && i >= landed+3 {
			break
		}
	}
	if converged < 0 {
		t.Fatalf("the replica never converged on stable within %d passes:\n%s", budget, strings.Join(trace, "\n"))
	}
	if landed < 0 {
		t.Fatalf("RolledBack never persisted within %d passes, the replica converged at pass %d:\n%s",
			budget, converged, strings.Join(trace, "\n"))
	}
	if landed > converged+1 {
		t.Fatalf("RolledBack must land on the first pass that reads the current record after convergence (pass %d), landed at pass %d:\n%s",
			converged, landed, strings.Join(trace, "\n"))
	}
	if cs := rollout.CanaryStatusFor(&s.persisted().Status, v1beta1.EngineComponent); cs.RolledBackRevisionHash != simRetargetCanary {
		t.Fatalf("the hold must keep its rejection, got %+v", cs)
	}
	if !s.pinnedAtStable(v1beta1.EngineComponent, simRetargetStable) {
		t.Fatal("the rolled-back hold must keep the replica at stable")
	}
	if s.specWrites[v1beta1.EngineComponent] != 2 {
		t.Fatalf("the replica's spec moves once per decided change, the stable write and the released partition, got %d writes:\n%s",
			s.specWrites[v1beta1.EngineComponent], strings.Join(trace, "\n"))
	}
	t.Logf("converged at pass %d, RolledBack persisted at pass %d\n%s", converged, landed, strings.Join(trace, "\n"))
}
