package coordination

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// helper: build an idle observation set (no rollout in flight).
func idleObs(g ResolvedGroup) GroupObservation {
	obs := GroupObservation{
		Group:      g,
		Components: map[v1beta1.ComponentType]ComponentObservation{},
	}
	for _, c := range g.Components {
		obs.Components[c] = ComponentObservation{
			Component:            c,
			DesiredReplicas:      2,
			TotalPods:            2,
			ReadyPods:            2,
			NewRevisionPods:      2,
			NewRevisionReadyPods: 2,
			TargetRevisionHash:   "rev1",
			CurrentRevisionHash:  "rev1",
			RolloutInFlight:      false,
		}
	}
	return obs
}

func TestComputeTransition_PausedGlobal(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	obs.PausedGlobal = true
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhasePaused {
		t.Errorf("global pause: phase got %q want Paused", tr.Phase)
	}
}

func TestPausedGroupExplainsWhenPodsCanStillStart(t *testing.T) {
	t.Parallel()
	pair := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	for _, tc := range []struct {
		policy     v1beta1.CoordinationPolicy
		components []v1beta1.ComponentType
		canFinish  bool
	}{
		{v1beta1.CoordinationPolicyBlueGreen, pair, true},
		{v1beta1.CoordinationPolicyRollingUpdate, pair, true},
		{v1beta1.CoordinationPolicySequential, pair, false},
		{v1beta1.CoordinationPolicyRollingUpdate, pair[:1], false},
	} {
		obs := idleObs(ResolvedGroup{Components: tc.components, Policy: tc.policy})
		obs.PausedGlobal = true
		message := ComputeTransition(obs).Message
		if strings.Contains(message, "Pods may still start") != tc.canFinish {
			t.Errorf("paused %s group with %v reports %q", tc.policy, tc.components, message)
		}
	}
}

// TestComputeTransition_UnpauseRecomputesThePhaseFromTheMembers reads the
// group on the first pass after the pause annotation is removed: nothing is
// latched by the pause, so the phase is whatever the members compute, Idle
// when no member rolls, Surging for a roll in flight, Failed for a Failed
// row.
//
// Cells: coordination/Paused/spec.unpause/before
func TestComputeTransition_UnpauseRecomputesThePhaseFromTheMembers(t *testing.T) {
	t.Parallel()
	bg := v1beta1.CoordinationPolicyBlueGreen
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	settled := func(c v1beta1.ComponentType) ComponentObservation { return settledOn(c, "rev1") }
	cases := []struct {
		name string
		obs  GroupObservation
		want v1beta1.CoordinationPhase
	}{
		{name: "nothing-rolls-reads-idle", obs: groupOf(bg, settled(engine), settled(decoder)), want: v1beta1.CoordinationPhaseIdle},
		{name: "a-roll-in-flight-reads-surging", obs: groupOf(bg, rollingTo(engine, 2, 0, 0), settled(decoder)), want: v1beta1.CoordinationPhaseSurging},
		{name: "a-failed-row-reads-failed", obs: groupOf(bg, edited(rollingTo(engine, 3, 1, 0), func(m *ComponentObservation) { m.Failed = true }), settled(decoder)), want: v1beta1.CoordinationPhaseFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			paused := tc.obs
			paused.PausedGlobal = true
			if got := ComputeTransition(paused).Phase; got != v1beta1.CoordinationPhasePaused {
				t.Fatalf("under the pause: phase %q, want Paused", got)
			}
			if got := ComputeTransition(tc.obs).Phase; got != tc.want {
				t.Fatalf("after the unpause: phase %q, want %q", got, tc.want)
			}
		})
	}
}

func TestComputeTransition_IndependentIdle(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyIndependent}
	tr := ComputeTransition(idleObs(g))
	if tr.Phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("idle: got %q want Idle", tr.Phase)
	}
}

func TestComputeTransition_IndependentInFlight(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyIndependent}
	obs := idleObs(g)
	c := obs.Components[v1beta1.EngineComponent]
	c.RolloutInFlight = true
	obs.Components[v1beta1.EngineComponent] = c
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseShifting {
		t.Errorf("Independent in-flight: got %q want Shifting", tr.Phase)
	}
}

func TestComputeTransition_IndependentFailed(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyIndependent}
	obs := idleObs(g)
	c := obs.Components[v1beta1.EngineComponent]
	c.Failed = true
	obs.Components[v1beta1.EngineComponent] = c
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseFailed {
		t.Errorf("Independent failed: got %q want Failed", tr.Phase)
	}
}

func TestComputeTransition_BlueGreenSurging(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	// One Component is rolling but has zero new pods (not surged yet).
	engine := obs.Components[v1beta1.EngineComponent]
	engine.RolloutInFlight = true
	engine.NewRevisionPods = 0
	engine.NewRevisionReadyPods = 0
	engine.TargetRevisionHash = "rev2"
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseSurging {
		t.Errorf("BlueGreen surging: got %q want Surging", tr.Phase)
	}
}

func TestComputeTransition_BlueGreenWaiting(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	// Both rolling, both have surge pods, but engine's new pods not Ready.
	for _, c := range g.Components {
		comp := obs.Components[c]
		comp.RolloutInFlight = true
		comp.NewRevisionPods = 2
		comp.NewRevisionReadyPods = 2
		comp.TotalPods = 4 // 2 new + 2 old still up
		comp.TargetRevisionHash = "rev2"
		obs.Components[c] = comp
	}
	engine := obs.Components[v1beta1.EngineComponent]
	engine.NewRevisionReadyPods = 1
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseWaiting {
		t.Errorf("BlueGreen Waiting: got %q want Waiting", tr.Phase)
	}
}

func TestComputeTransition_BlueGreenShifting(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	// Both rolling, all new pods Ready, but old pods still up.
	for _, c := range g.Components {
		comp := obs.Components[c]
		comp.RolloutInFlight = true
		comp.NewRevisionPods = 2
		comp.NewRevisionReadyPods = 2
		comp.TotalPods = 4 // 2 new + 2 old still up
		comp.TargetRevisionHash = "rev2"
		obs.Components[c] = comp
	}
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseShifting {
		t.Errorf("BlueGreen Shifting: got %q want Shifting", tr.Phase)
	}
}

func TestComputeTransition_BlueGreenScalingDown(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	// All rolling, new pods Ready, old pods gone (TotalPods == NewRevisionPods).
	for _, c := range g.Components {
		comp := obs.Components[c]
		comp.RolloutInFlight = true
		comp.NewRevisionPods = 2
		comp.NewRevisionReadyPods = 2
		comp.TotalPods = 2
		comp.TargetRevisionHash = "rev2"
		obs.Components[c] = comp
	}
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseScalingDown {
		t.Errorf("BlueGreen ScalingDown: got %q want ScalingDown", tr.Phase)
	}
}

func TestComputeTransition_BlueGreenFailed(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	engine := obs.Components[v1beta1.EngineComponent]
	engine.Failed = true
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseFailed {
		t.Errorf("BlueGreen any-failure: got %q want Failed", tr.Phase)
	}
}

// TestComputeTransition_BlueGreenPaused asserts BlueGreen honors the
// ISVC-wide PausedGlobal signal (the only pause path coordination
// supports today). Per-Component pause was never wired in production;
// it was removed in favor of PausedGlobal exclusively.
func TestComputeTransition_BlueGreenPaused(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	obs.PausedGlobal = true
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhasePaused {
		t.Errorf("BlueGreen with global pause: got %q want Paused", tr.Phase)
	}
}

// TestComputeTransition_BlueGreenStaged verifies a BlueGreen group that
// has converged to a static partition rests at Staged instead of
// churning Shifting forever. The component reached its desired
// staged shape (AtDesiredShape) with a partition intentionally holding
// old-revision pods (TotalPods > NewRevisionPods by design).
func TestComputeTransition_BlueGreenStaged(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := idleObs(g)
	engine := obs.Components[v1beta1.EngineComponent]
	engine.RolloutInFlight = true
	engine.AtDesiredShape = true
	engine.Partition = 2
	engine.DesiredReplicas = 8
	engine.NewRevisionPods = 6
	engine.NewRevisionReadyPods = 6
	engine.TotalPods = 8 // 6 new + 2 held old by partition
	engine.TargetRevisionHash = "rev2"
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseStaged {
		t.Errorf("BlueGreen partitioned converged: got %q want Staged", tr.Phase)
	}
}

// TestComputeTransition_RollingUpdateStaged is the RollingUpdate
// companion: a rolling component converged to a static partition rests
// at Staged instead of ScalingDown forever.
func TestComputeTransition_RollingUpdateStaged(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyRollingUpdate}
	obs := idleObs(g)
	engine := obs.Components[v1beta1.EngineComponent]
	engine.RolloutInFlight = true
	engine.AtDesiredShape = true
	engine.Partition = 2
	engine.DesiredReplicas = 8
	engine.NewRevisionPods = 6
	engine.NewRevisionReadyPods = 6
	engine.TotalPods = 8 // 6 new + 2 held old by partition
	engine.TargetRevisionHash = "rev2"
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseStaged {
		t.Errorf("RollingUpdate partitioned converged: got %q want Staged", tr.Phase)
	}
}

// TestComputeTransition_StagedNotWhenMidRoll is a regression guard: a
// component that has NOT reached its desired shape (new pods not all
// Ready) must NOT be reported Staged — it walks the normal
// Surging/Waiting path.
func TestComputeTransition_StagedNotWhenMidRoll(t *testing.T) {
	t.Parallel()
	for _, policy := range []v1beta1.CoordinationPolicy{
		v1beta1.CoordinationPolicyBlueGreen,
		v1beta1.CoordinationPolicyRollingUpdate,
	} {
		g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: policy}
		obs := idleObs(g)
		engine := obs.Components[v1beta1.EngineComponent]
		engine.RolloutInFlight = true
		engine.AtDesiredShape = false // mid-roll
		engine.Partition = 2
		engine.DesiredReplicas = 8
		engine.NewRevisionPods = 6
		engine.NewRevisionReadyPods = 4 // not all Ready
		engine.TotalPods = 8
		engine.TargetRevisionHash = "rev2"
		obs.Components[v1beta1.EngineComponent] = engine
		tr := ComputeTransition(obs)
		if tr.Phase == v1beta1.CoordinationPhaseStaged {
			t.Errorf("%s mid-roll must NOT be Staged; got %q", policy, tr.Phase)
		}
		if tr.Phase != v1beta1.CoordinationPhaseWaiting {
			t.Errorf("%s mid-roll: got %q want Waiting", policy, tr.Phase)
		}
	}
}

// TestComputeTransition_StagedNotWhenPartitionZero is a regression
// guard: a full rollout (Partition=0) that converged must NOT hijack
// the Staged path — it reaches ScalingDown/Idle via the existing flow.
func TestComputeTransition_StagedNotWhenPartitionZero(t *testing.T) {
	t.Parallel()
	for _, policy := range []v1beta1.CoordinationPolicy{
		v1beta1.CoordinationPolicyBlueGreen,
		v1beta1.CoordinationPolicyRollingUpdate,
	} {
		g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: policy}
		obs := idleObs(g)
		engine := obs.Components[v1beta1.EngineComponent]
		engine.RolloutInFlight = true
		engine.AtDesiredShape = true
		engine.Partition = 0 // full rollout
		engine.DesiredReplicas = 8
		engine.NewRevisionPods = 6
		engine.NewRevisionReadyPods = 6
		engine.TotalPods = 8 // old pods still draining
		engine.TargetRevisionHash = "rev2"
		obs.Components[v1beta1.EngineComponent] = engine
		tr := ComputeTransition(obs)
		if tr.Phase == v1beta1.CoordinationPhaseStaged {
			t.Errorf("%s full rollout (Partition=0) must NOT be Staged; got %q", policy, tr.Phase)
		}
	}
}

func TestComputeTransition_RollingUpdateSurging(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyRollingUpdate}
	obs := idleObs(g)
	engine := obs.Components[v1beta1.EngineComponent]
	engine.RolloutInFlight = true
	engine.NewRevisionPods = 0
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseSurging {
		t.Errorf("RollingUpdate any-surging: got %q want Surging", tr.Phase)
	}
}

func TestComputeTransition_RollingUpdateIdle(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyRollingUpdate}
	tr := ComputeTransition(idleObs(g))
	if tr.Phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("RollingUpdate idle: got %q want Idle", tr.Phase)
	}
}

func TestComputeTransition_RollingUpdateFailed(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: v1beta1.CoordinationPolicyRollingUpdate}
	obs := idleObs(g)
	engine := obs.Components[v1beta1.EngineComponent]
	engine.Failed = true
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseFailed {
		t.Errorf("RollingUpdate failure: got %q want Failed", tr.Phase)
	}
}

// TestComputeTransition_FailedExitsOnRecovery pins the terminal-state
// exit: the group Phase is a pure rollup
// of per-Component state, so once a corrective edit reconciles the
// failed Component back to health (Failed cleared, nothing rolling),
// the very next transition leaves Failed — no group-level latch, no
// operator action. Asserted per policy over the same recovered
// observation.
func TestComputeTransition_FailedExitsOnRecovery(t *testing.T) {
	t.Parallel()
	for _, policy := range []v1beta1.CoordinationPolicy{
		v1beta1.CoordinationPolicyIndependent,
		v1beta1.CoordinationPolicyBlueGreen,
		v1beta1.CoordinationPolicyRollingUpdate,
		v1beta1.CoordinationPolicySequential,
	} {
		t.Run(string(policy), func(t *testing.T) {
			g := ResolvedGroup{
				Name:       "0",
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Order:      []v1beta1.ComponentType{v1beta1.EngineComponent},
				Policy:     policy,
			}
			obs := idleObs(g)
			engine := obs.Components[v1beta1.EngineComponent]
			engine.Failed = true
			obs.Components[v1beta1.EngineComponent] = engine
			if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhaseFailed {
				t.Fatalf("failed component: got %q want Failed", tr.Phase)
			}

			// The corrective edit reconciled: Failed cleared, no rollout
			// in flight. The rollup must settle at Idle immediately.
			engine.Failed = false
			obs.Components[v1beta1.EngineComponent] = engine
			if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhaseIdle {
				t.Errorf("recovered component: got %q want Idle (Failed must exit on rollup)", tr.Phase)
			}
		})
	}
}

func TestComputeTransition_SequentialActiveComponent(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
	}
	obs := idleObs(g)
	// Decoder is rolling; engine is idle.
	decoder := obs.Components[v1beta1.DecoderComponent]
	decoder.RolloutInFlight = true
	decoder.NewRevisionPods = 0
	decoder.TargetRevisionHash = "rev2"
	obs.Components[v1beta1.DecoderComponent] = decoder
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseSurging {
		t.Errorf("Sequential active: phase got %q want Surging", tr.Phase)
	}
	if tr.CompositePhase != "decoder.Surging" {
		t.Errorf("composite phase: got %q want decoder.Surging", tr.CompositePhase)
	}
	if tr.CurrentComponent != v1beta1.DecoderComponent {
		t.Errorf("currentComponent: got %q want decoder", tr.CurrentComponent)
	}
}

func TestComputeTransition_SequentialAwaitingNext(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
	}
	// All Components idle (neither has rolled yet) — group is Idle
	// at the base layer; composite is plain Idle since no Component
	// has advanced.
	obs := idleObs(g)
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("all-idle: phase got %q want Idle", tr.Phase)
	}
	// Now decoder is on a new revision but engine isn't rolling.
	decoder := obs.Components[v1beta1.DecoderComponent]
	decoder.CurrentRevisionHash = "rev2"
	decoder.TargetRevisionHash = "rev2"
	decoder.RolloutInFlight = false
	obs.Components[v1beta1.DecoderComponent] = decoder
	// Engine still on rev1, no rollout in flight.
	tr = ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseIdle {
		t.Errorf("Sequential awaiting: phase got %q want Idle", tr.Phase)
	}
}

func TestComputeTransition_SequentialFailedBlocks(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
	}
	obs := idleObs(g)
	decoder := obs.Components[v1beta1.DecoderComponent]
	decoder.Failed = true
	decoder.FailureMessage = "ready timeout"
	obs.Components[v1beta1.DecoderComponent] = decoder
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseFailed {
		t.Errorf("Sequential failure: got %q want Failed", tr.Phase)
	}
	if tr.CompositePhase != v1beta1.CompositePhaseSequentialFailed {
		t.Errorf("composite Sequential.Failed: got %q", tr.CompositePhase)
	}
	if tr.CurrentComponent != v1beta1.DecoderComponent {
		t.Errorf("CurrentComponent: got %q want decoder", tr.CurrentComponent)
	}
}

func TestComputeTransition_SequentialNextStartsAfterPrevious(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
	}
	obs := idleObs(g)
	// Decoder done (Idle on new rev), engine now starts rolling.
	decoder := obs.Components[v1beta1.DecoderComponent]
	decoder.RolloutInFlight = false
	obs.Components[v1beta1.DecoderComponent] = decoder
	engine := obs.Components[v1beta1.EngineComponent]
	engine.RolloutInFlight = true
	engine.NewRevisionPods = 0
	engine.TargetRevisionHash = "rev2"
	obs.Components[v1beta1.EngineComponent] = engine
	tr := ComputeTransition(obs)
	if tr.CurrentComponent != v1beta1.EngineComponent {
		t.Errorf("CurrentComponent: got %q want engine", tr.CurrentComponent)
	}
	if tr.PreviousComponent != v1beta1.DecoderComponent {
		t.Errorf("PreviousComponent: got %q want decoder", tr.PreviousComponent)
	}
	if tr.Phase != v1beta1.CoordinationPhaseSurging {
		t.Errorf("phase: got %q want Surging", tr.Phase)
	}
}

// TestComputeTransition_SequentialSoakHolds verifies the soak gate
// blocks the next Component from starting until the configured Soak
// duration has elapsed since the previous Component completed (as
// recorded in PreviousPhaseEnteredAt).
func TestComputeTransition_SequentialSoakHolds(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Soak:       5 * time.Second,
	}
	now := time.Now()
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.DecoderComponent: {
				Component:           v1beta1.DecoderComponent,
				DesiredReplicas:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev2",
				RolloutInFlight:     false,
			},
			v1beta1.EngineComponent: {
				Component:           v1beta1.EngineComponent,
				DesiredReplicas:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev1",
				RolloutInFlight:     true,
			},
		},
		Now: now,
	}
	// 2s into a 5s wait after readiness, measured from the decoder's Ready transition.
	finishedAt(obs, v1beta1.DecoderComponent, now.Add(-2*time.Second))
	tr := ComputeTransition(obs)
	if tr.CompositePhase != v1beta1.CompositePhaseSequentialAwaiting {
		t.Errorf("soak should hold engine at Sequential.Awaiting; got composite=%q phase=%q msg=%q",
			tr.CompositePhase, tr.Phase, tr.Message)
	}
	if tr.CurrentComponent != v1beta1.EngineComponent {
		t.Errorf("CurrentComponent during soak: got %q want engine", tr.CurrentComponent)
	}
	if tr.PreviousComponent != v1beta1.DecoderComponent {
		t.Errorf("PreviousComponent during soak: got %q want decoder", tr.PreviousComponent)
	}
}

// TestComputeTransition_SequentialSoakReleases verifies the soak gate
// releases once the configured Soak duration has elapsed, letting the
// next Component begin its rollout.
func TestComputeTransition_SequentialSoakReleases(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Soak:       5 * time.Second,
	}
	now := time.Now()
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.DecoderComponent: {
				Component:           v1beta1.DecoderComponent,
				DesiredReplicas:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev2",
				RolloutInFlight:     false,
			},
			v1beta1.EngineComponent: {
				Component:           v1beta1.EngineComponent,
				DesiredReplicas:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev1",
				RolloutInFlight:     true,
			},
		},
		Now: now,
	}
	// the wait after readiness elapsed (10s > 5s) since the decoder's Ready transition
	finishedAt(obs, v1beta1.DecoderComponent, now.Add(-10*time.Second))
	tr := ComputeTransition(obs)
	if tr.CompositePhase == v1beta1.CompositePhaseSequentialAwaiting {
		t.Errorf("soak elapsed: must NOT be Awaiting; got composite=%q", tr.CompositePhase)
	}
	if tr.CurrentComponent != v1beta1.EngineComponent {
		t.Errorf("CurrentComponent post-soak: got %q want engine", tr.CurrentComponent)
	}
}

// TestComputeTransition_SequentialWaitDoesNotRestartOnTheNextMembersPhaseChange
// holds the wait after a member to one measurement: once it has elapsed and
// the next member has started, a change of that member's own roll (its first
// Instance rebuilt, its group entry's transition time moved a second ago)
// reads the member's phase, never Awaiting again.
func TestComputeTransition_SequentialWaitDoesNotRestartOnTheNextMembersPhaseChange(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Soak:       5 * time.Minute,
	}
	now := time.Now()
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.DecoderComponent: {
				Component:           v1beta1.DecoderComponent,
				DesiredReplicas:     2,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev2",
				RolloutInFlight:     false,
			},
			v1beta1.EngineComponent: {
				Component:           v1beta1.EngineComponent,
				DesiredReplicas:     2,
				TotalPods:           2,
				NewRevisionPods:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev1",
				RolloutInFlight:     true,
			},
		},
		Now: now,
		// The engine started when the wait elapsed and its entry's transition
		// time moved a second ago with its own phase change.
		PreviousPhaseEnteredAt: now.Add(-time.Second),
	}
	// The decoder finished five minutes and a second ago.
	finishedAt(obs, v1beta1.DecoderComponent, now.Add(-5*time.Minute-time.Second))
	tr := ComputeTransition(obs)
	if tr.CompositePhase != "engine.Waiting" || tr.Phase != v1beta1.CoordinationPhaseWaiting {
		t.Fatalf("a phase change of the member already rolling restarted the wait: composite=%q phase=%q msg=%q",
			tr.CompositePhase, tr.Phase, tr.Message)
	}
}

// TestComputeTransition_SequentialNoSoakRunsImmediately verifies the
// default behavior (Soak=0): the next Component starts the moment
// the previous Component finishes, no time-based hold.
func TestComputeTransition_SequentialNoSoakRunsImmediately(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
		Order:      []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent},
		Soak:       0,
	}
	now := time.Now()
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.DecoderComponent: {
				Component:           v1beta1.DecoderComponent,
				DesiredReplicas:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev2",
				RolloutInFlight:     false,
			},
			v1beta1.EngineComponent: {
				Component:           v1beta1.EngineComponent,
				DesiredReplicas:     1,
				TargetRevisionHash:  "rev2",
				CurrentRevisionHash: "rev1",
				RolloutInFlight:     true,
			},
		},
		Now:                    now,
		PreviousPhaseEnteredAt: now.Add(-1 * time.Millisecond), // immediately after completion
	}
	tr := ComputeTransition(obs)
	if tr.CompositePhase == v1beta1.CompositePhaseSequentialAwaiting {
		t.Errorf("Soak=0 must NOT engage Awaiting; got composite=%q", tr.CompositePhase)
	}
}

// TestComputeSurgeBudgetWithRatio_UsesServingPodsBaseline pins the
// fix for the spurious RatioSkewRejected event spam at rollout start.
// The function MUST project against live serving capacity (ServingPods),
// NOT against NewRevisionPods which is zero before the first surge lands.
//
// Without populating state.Serving the EvaluateSurge call falls back
// to NewPods={Engine:0, Decoder:0} at rollout start, and pairwise
// respectsBand sees a zero peer → `pb <= 0` → reject. Every surge
// attempt then zeros the budget and trips the RatioSkewRejected
// metric/event.
//
// This test sets ServingPods correctly and asserts the LARGER side's
// surge survives (engine 4→5, ratio 5/2=2.5 at upper band → allowed).
// The smaller-side decoder ALWAYS gets rejected here because its +1
// surge against the larger-side's flat 4 would drop the ratio to 4/3
// = 1.33 → below lower band 1.5; that's the correct ratio-preserving
// behavior, not a regression. The point of this test is that the
// LARGER side's surge gets through — that's what unblocks rollouts.
func TestComputeSurgeBudgetWithRatio_UsesServingPodsBaseline(t *testing.T) {
	t.Parallel()
	tol := int32(25)
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
		Pacing: v1beta1.CoordinationPacing{
			Type:                  v1beta1.CoordinationPacingRatioBalanced,
			RatioTolerancePercent: &tol,
		},
	}
	// Live state: both members rolling, 4 engine + 2 decoder pods, all
	// serving, NO surge pods yet (NewRevisionPods=0). With Original={4, 2} and tol=25%
	// the band is [1.5, 2.5]. A +1 engine surge against ServingPods
	// projects to 5/2=2.5 — at the boundary, in band → ALLOW.
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.EngineComponent: {
				Component:       v1beta1.EngineComponent,
				RolloutInFlight: true,
				DesiredReplicas: 4,
				TotalPods:       4,
				ReadyPods:       4,
				ServingPods:     4,
				NewRevisionPods: 0,
			},
			v1beta1.DecoderComponent: {
				Component:       v1beta1.DecoderComponent,
				RolloutInFlight: true,
				DesiredReplicas: 2,
				TotalPods:       2,
				ReadyPods:       2,
				ServingPods:     2,
				NewRevisionPods: 0,
			},
		},
		OriginalReplicas: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 2,
		},
	}
	budget, _ := computeSurgeBudgetWithRatio(obs)
	// MaxSurge defaults to 25% — for 4 engine replicas, budget = 1.
	// EvaluateSurge with +1 against Serving={4,2} projects to 5/2=2.5
	// → at upper band → ALLOW → budget stays 1. This is the
	// rollout-unblocking path: with the broken NewPods baseline
	// (peer at 0), engine would have been rejected and the rollout
	// would deadlock.
	if budget[v1beta1.EngineComponent] != 1 {
		t.Errorf("engine surge budget should be 1 (default 25%% of 4, projection 5/2=2.5 at upper band): got %d", budget[v1beta1.EngineComponent])
	}
}

// TestComputeSurgeBudgetWithRatio_NewPodsBaselineWouldDeadlock is the
// negative-side companion: documents that if ServingPods were absent
// and the function still fell back to NewPods, the budget would be
// zeroed even though the live cluster ratio sits in band. This test
// exists as a tripwire — re-introducing the NewPods fallback (e.g.,
// by reverting the ServingPods population in buildComponentObservation)
// would break this test alongside the cluster-level suite.
func TestComputeSurgeBudgetWithRatio_NewPodsBaselineWouldDeadlock(t *testing.T) {
	t.Parallel()
	tol := int32(25)
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
		Pacing: v1beta1.CoordinationPacing{
			Type:                  v1beta1.CoordinationPacingRatioBalanced,
			RatioTolerancePercent: &tol,
		},
	}
	// Same fleet, both members rolling, but ServingPods left at zero — the
	// {0, 0} shape a NewPods-based baseline would see at rollout start.
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.EngineComponent: {
				Component:       v1beta1.EngineComponent,
				RolloutInFlight: true,
				DesiredReplicas: 4,
				TotalPods:       4,
				ReadyPods:       4,
				ServingPods:     0, // <-- the zero-serving shape
				NewRevisionPods: 0,
			},
			v1beta1.DecoderComponent: {
				Component:       v1beta1.DecoderComponent,
				RolloutInFlight: true,
				DesiredReplicas: 2,
				TotalPods:       2,
				ReadyPods:       2,
				ServingPods:     0, // <-- the zero-serving shape
				NewRevisionPods: 0,
			},
		},
		OriginalReplicas: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent:  4,
			v1beta1.DecoderComponent: 2,
		},
	}
	_, held := computeSurgeBudgetWithRatio(obs)
	if len(held) == 0 {
		t.Errorf("with ServingPods=0 (a zero-serving baseline) the gate MUST trip skew — this test pins the deadlock shape so a regression is visible at unit level, not just in KIND")
	}
}

// --- Sequential handoff on desired-shape convergence ---

// TestActiveSequentialComponent_SkipsAtDesiredShape verifies a leading
// Component that reached its desired staged shape is treated as done for
// handoff (skipped) even though RolloutInFlight is still true, so the
// active selector advances to the next genuinely-unfinished Component.
func TestActiveSequentialComponent_SkipsAtDesiredShape(t *testing.T) {
	t.Parallel()
	order := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	components := map[v1beta1.ComponentType]ComponentObservation{
		v1beta1.EngineComponent:  {Component: v1beta1.EngineComponent, RolloutInFlight: true, AtDesiredShape: true},
		v1beta1.DecoderComponent: {Component: v1beta1.DecoderComponent, RolloutInFlight: true, AtDesiredShape: false},
	}
	got, ok := activeSequentialComponent(order, components)
	if !ok || got != v1beta1.DecoderComponent {
		t.Errorf("active: got (%q,%v) want (decoder,true) — a staged engine must not block", got, ok)
	}
}

// TestActiveSequentialComponent_StillBlocksWhenNotStaged is the
// regression guard: a leading Component that is in flight and NOT at its
// desired shape must still be the active/blocking Component.
func TestActiveSequentialComponent_StillBlocksWhenNotStaged(t *testing.T) {
	t.Parallel()
	order := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	components := map[v1beta1.ComponentType]ComponentObservation{
		v1beta1.EngineComponent:  {Component: v1beta1.EngineComponent, RolloutInFlight: true, AtDesiredShape: false},
		v1beta1.DecoderComponent: {Component: v1beta1.DecoderComponent, RolloutInFlight: true, AtDesiredShape: false},
	}
	got, ok := activeSequentialComponent(order, components)
	if !ok || got != v1beta1.EngineComponent {
		t.Errorf("active: got (%q,%v) want (engine,true) — an unconverged engine must still block", got, ok)
	}
}

// TestCompletedSequentialComponents_CountsAtDesiredShape verifies a
// staged leading Component counts as completed so the count advances past
// it to the next Component.
func TestCompletedSequentialComponents_CountsAtDesiredShape(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
	}
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.EngineComponent:  {Component: v1beta1.EngineComponent, RolloutInFlight: true, AtDesiredShape: true},
			v1beta1.DecoderComponent: {Component: v1beta1.DecoderComponent, RolloutInFlight: true, AtDesiredShape: false},
		},
	}
	if got := completedSequentialComponents(obs); got != 1 {
		t.Errorf("completed: got %d want 1 — a staged engine must count as completed", got)
	}
}

// TestComputeTransition_SequentialHandsOffOnStaged is the end-to-end
// selector+counter check: with engine staged (RolloutInFlight, staged)
// and decoder genuinely rolling, the group drives decoder — not engine.
func TestComputeTransition_SequentialHandsOffOnStaged(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Order:      []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicySequential,
	}
	obs := GroupObservation{
		Group: g,
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.EngineComponent: {
				Component: v1beta1.EngineComponent, DesiredReplicas: 2,
				RolloutInFlight: true, AtDesiredShape: true, Partition: 1,
			},
			v1beta1.DecoderComponent: {
				Component: v1beta1.DecoderComponent, DesiredReplicas: 2,
				RolloutInFlight: true, AtDesiredShape: false,
				NewRevisionPods: 0, TargetRevisionHash: "rev2",
			},
		},
	}
	tr := ComputeTransition(obs)
	if tr.CurrentComponent != v1beta1.DecoderComponent {
		t.Errorf("CurrentComponent: got %q want decoder — staged engine must hand off", tr.CurrentComponent)
	}
	if tr.PreviousComponent != v1beta1.EngineComponent {
		t.Errorf("PreviousComponent: got %q want engine", tr.PreviousComponent)
	}
	if tr.Phase != v1beta1.CoordinationPhaseSurging {
		t.Errorf("phase: got %q want Surging", tr.Phase)
	}
}

// --- ComputeTransition from every group state, under every event ---

// settledOn is one member at rest on rev: two Ready, serving pods on its
// only revision, which is both its current and its update revision, so it
// stands at its desired shape.
func settledOn(c v1beta1.ComponentType, rev string) ComponentObservation {
	return ComponentObservation{
		Component: c, DesiredReplicas: 2, TotalPods: 2, ReadyPods: 2, ServingPods: 2,
		NewRevisionPods: 2, NewRevisionReadyPods: 2,
		TargetRevisionHash: rev, CurrentRevisionHash: rev, AtDesiredShape: true,
	}
}

// rollingTo is one member mid-roll from rev1 to rev2 with the named pod
// counts: pods of any revision, pods on rev2, and Ready pods on rev2.
func rollingTo(c v1beta1.ComponentType, total, onTarget, readyOnTarget int32) ComponentObservation {
	serving := total - onTarget + readyOnTarget
	return ComponentObservation{
		Component: c, DesiredReplicas: 2, TotalPods: total, ReadyPods: serving, ServingPods: serving,
		NewRevisionPods: onTarget, NewRevisionReadyPods: readyOnTarget,
		TargetRevisionHash: "rev2", CurrentRevisionHash: "rev1", RolloutInFlight: true,
	}
}

// stagedMember is one member resting at its staged shape under a partition
// of one: one Instance Ready on rev2, the held one Ready on rev1.
func stagedMember(c v1beta1.ComponentType) ComponentObservation {
	m := rollingTo(c, 2, 1, 1)
	m.Partition = 1
	m.AtDesiredShape = true
	return m
}

// scaledTo is a member whose desired count was moved to n; the rows and
// pods it carries are the ones the roll has at that moment.
func scaledTo(m ComponentObservation, n int32) ComponentObservation {
	m.DesiredReplicas = n
	return m
}

// darkened takes every pod of a member out of readiness and rotation, as
// rows demoted to Pending read, without a Failed row; the replica's Ready
// condition is no longer True, so no Ready transition is read.
func darkened(m ComponentObservation) ComponentObservation {
	m.ReadyPods, m.ServingPods, m.NewRevisionReadyPods, m.AtDesiredShape = 0, 0, 0, false
	m.ReadyAt, m.NotReady = time.Time{}, true
	return m
}

// edited applies one edit to a member.
func edited(m ComponentObservation, edit func(*ComponentObservation)) ComponentObservation {
	edit(&m)
	return m
}

// groupOf builds a group observation over the members, in order; a
// Sequential group's Order is the member order.
func groupOf(policy v1beta1.CoordinationPolicy, members ...ComponentObservation) GroupObservation {
	obs := GroupObservation{
		Group:      ResolvedGroup{Name: "0", Policy: policy},
		Components: map[v1beta1.ComponentType]ComponentObservation{},
	}
	for _, m := range members {
		obs.Group.Components = append(obs.Group.Components, m.Component)
		obs.Components[m.Component] = m
	}
	if policy == v1beta1.CoordinationPolicySequential {
		obs.Group.Order = append([]v1beta1.ComponentType(nil), obs.Group.Components...)
	}
	return obs
}

// soaking is a Sequential group inside its wait after readiness: the decoder completed
// elapsed ago, which the previous pass recorded and the decoder's Ready
// transition still shows, the engine bumped and rolling, and the wait not
// yet elapsed. The group's own transition time is a second old, as after a
// phase change, and decides nothing.
func soaking(engine ComponentObservation, elapsed time.Duration) GroupObservation {
	obs := groupOf(v1beta1.CoordinationPolicySequential, settledOn(v1beta1.DecoderComponent, "rev2"), engine)
	obs.Group.Soak = 5 * time.Minute
	obs.Now = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	obs.PreviousPhaseEnteredAt = obs.Now.Add(-time.Second)
	finishedAt(obs, v1beta1.DecoderComponent, obs.Now.Add(-elapsed))
	obs.MemberFinished = MemberFinish{Component: v1beta1.DecoderComponent, At: obs.Now.Add(-elapsed)}
	return obs
}

// unrecorded drops the finish record the previous pass carried, as a group
// whose status was never written with one reads.
func unrecorded(obs GroupObservation) GroupObservation {
	obs.MemberFinished = MemberFinish{}
	return obs
}

// finishedAt records when the named member's replica reported its roll done,
// the instant the wait after it is measured from.
func finishedAt(obs GroupObservation, c v1beta1.ComponentType, at time.Time) {
	m := obs.Components[c]
	m.ReadyAt = at
	obs.Components[c] = m
}

// ratioBalanced puts the group under RatioBalanced pacing with a 25%
// tolerance and the named anchor.
func ratioBalanced(obs GroupObservation, engine, decoder int32) GroupObservation {
	tol := int32(25)
	obs.Group.Pacing = v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: &tol}
	obs.OriginalReplicas = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: engine, v1beta1.DecoderComponent: decoder}
	return obs
}

// TestComputeTransition_PhaseFollowsTheMembersFromEveryState walks the
// group machine one case at a time: the observation a state and an
// event leave behind, and the phase the transition function computes from
// it. The phase is a pure function of the members, so an event that leaves
// the facts the state already reads keeps the phase, and one that changes
// them moves it, whatever phase the previous pass persisted. BlueGreen is
// the dominant policy; a case whose outcome differs under another policy
// carries that policy's variant beside it.
//
// Cells: coordination/Idle/member.surgePodCreated/before, coordination/Idle/member.readyOnTarget/before, coordination/Idle/member.capacityLost[newRevision]/before, coordination/Idle/member.capacityLost[oldRevision]/before, coordination/Idle/member.converged/before, coordination/Idle/member.dark/before, coordination/Idle/spec.groupEdited[policyChanged]/before, coordination/Idle/spec.partition[set]/before, coordination/Idle/spec.partition[cleared]/before, coordination/Idle/ir.stale/before
// Cells: coordination/SeqAwaiting/member.surgePodCreated/before, coordination/SeqAwaiting/member.readyOnTarget/before, coordination/SeqAwaiting/member.capacityLost[newRevision]/before, coordination/SeqAwaiting/member.capacityLost[oldRevision]/before, coordination/SeqAwaiting/member.dark/before, coordination/SeqAwaiting/spec.groupEdited[policyChanged]/before, coordination/SeqAwaiting/spec.partition[set]/before, coordination/SeqAwaiting/spec.partition[cleared]/before, coordination/SeqAwaiting/ir.missing/before, coordination/SeqAwaiting/ir.stale/before, coordination/SeqAwaiting/ctrl.resync/before
// Cells: coordination/Surging/spec.replicas[up]/before, coordination/Surging/member.targetChanged[first]/before, coordination/Surging/member.capacityLost[newRevision]/before, coordination/Surging/member.capacityLost[oldRevision]/before, coordination/Surging/member.oldPodsGone/before, coordination/Surging/member.dark/before, coordination/Surging/ratio.met/before, coordination/Surging/spec.groupEdited[policyChanged]/before, coordination/Surging/spec.partition[set]/before, coordination/Surging/spec.partition[cleared]/before, coordination/Surging/ir.missing/before, coordination/Surging/ctrl.resync/before
// Cells: coordination/Waiting/spec.replicas[down]/before, coordination/Waiting/member.targetChanged[first]/before, coordination/Waiting/member.surgePodCreated/before, coordination/Waiting/member.capacityLost[newRevision]/before, coordination/Waiting/member.capacityLost[oldRevision]/before, coordination/Waiting/member.oldPodsGone/before, coordination/Waiting/member.dark/before, coordination/Waiting/ratio.met/before, coordination/Waiting/spec.groupEdited[policyChanged]/before, coordination/Waiting/spec.partition[set]/before, coordination/Waiting/spec.partition[cleared]/before, coordination/Waiting/ir.missing/before, coordination/Waiting/ctrl.resync/before
// Cells: coordination/Shifting/spec.replicas[up]/before, coordination/Shifting/spec.replicas[down]/before, coordination/Shifting/member.targetChanged[first]/before, coordination/Shifting/member.surgePodCreated/before, coordination/Shifting/member.readyOnTarget/before, coordination/Shifting/member.capacityLost[newRevision]/before, coordination/Shifting/member.capacityLost[oldRevision]/before, coordination/Shifting/member.dark/before, coordination/Shifting/spec.groupEdited[policyChanged]/before, coordination/Shifting/spec.partition[set]/before, coordination/Shifting/spec.partition[cleared]/before, coordination/Shifting/ir.missing/before, coordination/Shifting/ctrl.resync/before
// Cells: coordination/ScalingDown/spec.replicas[up]/before, coordination/ScalingDown/spec.replicas[down]/before, coordination/ScalingDown/member.targetChanged[first]/before, coordination/ScalingDown/member.surgePodCreated/before, coordination/ScalingDown/member.readyOnTarget/before, coordination/ScalingDown/member.capacityLost[newRevision]/before, coordination/ScalingDown/member.capacityLost[oldRevision]/before, coordination/ScalingDown/member.dark/before, coordination/ScalingDown/spec.groupEdited[policyChanged]/before, coordination/ScalingDown/spec.partition[set]/before, coordination/ScalingDown/spec.partition[cleared]/before, coordination/ScalingDown/ir.missing/before, coordination/ScalingDown/ctrl.resync/before
// Cells: coordination/Staged/member.targetChanged[first]/before, coordination/Staged/member.surgePodCreated/before, coordination/Staged/member.readyOnTarget/before, coordination/Staged/member.capacityLost[newRevision]/before, coordination/Staged/member.capacityLost[oldRevision]/before, coordination/Staged/member.oldPodsGone/before, coordination/Staged/member.dark/before, coordination/Staged/spec.groupEdited[policyChanged]/before, coordination/Staged/spec.replicas[up]/before, coordination/Staged/spec.replicas[down]/before, coordination/Staged/spec.partition[set]/before, coordination/Staged/ir.missing/before, coordination/Staged/ctrl.resync/before
// Cells: coordination/Failed/member.surgePodCreated/before, coordination/Failed/member.readyOnTarget/before, coordination/Failed/member.oldPodsGone/before, coordination/Failed/member.converged/before, coordination/Failed/member.staged/before, coordination/Failed/member.rollback[settled]/before, coordination/Failed/member.rollback[inFlight]/before, coordination/Failed/member.capacityLost[newRevision]/before, coordination/Failed/member.capacityLost[oldRevision]/before, coordination/Failed/member.dark/before, coordination/Failed/spec.groupEdited[memberRemoved]/before, coordination/Failed/spec.groupEdited[policyChanged]/before, coordination/Failed/spec.partition[set]/before, coordination/Failed/spec.partition[cleared]/before, coordination/Failed/ir.missing/before, coordination/Failed/ctrl.resync/before
// Cells: coordination/Paused/timer.soak/before, coordination/Paused/spec.pause/before, coordination/Paused/spec.groupEdited[policyChanged]/before, coordination/Paused/spec.partition[set]/before, coordination/Paused/spec.partition[cleared]/before, coordination/Paused/ir.missing/before, coordination/Paused/ir.stale/before, coordination/Paused/ctrl.resync/before
func TestComputeTransition_PhaseFollowsTheMembersFromEveryState(t *testing.T) {
	t.Parallel()
	const (
		idle    = v1beta1.CoordinationPhaseIdle
		surging = v1beta1.CoordinationPhaseSurging
		waiting = v1beta1.CoordinationPhaseWaiting
		shift   = v1beta1.CoordinationPhaseShifting
		scaling = v1beta1.CoordinationPhaseScalingDown
		stagedP = v1beta1.CoordinationPhaseStaged
		failed  = v1beta1.CoordinationPhaseFailed
		paused  = v1beta1.CoordinationPhasePaused
	)
	bg, ru, ind, seq := v1beta1.CoordinationPolicyBlueGreen, v1beta1.CoordinationPolicyRollingUpdate, v1beta1.CoordinationPolicyIndependent, v1beta1.CoordinationPolicySequential
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	settled := func(c v1beta1.ComponentType) ComponentObservation { return settledOn(c, "rev1") }
	missing := func(c v1beta1.ComponentType) ComponentObservation { return buildComponentObservation(nil, c, nil, 0) }
	failedMember := func(c v1beta1.ComponentType) ComponentObservation {
		return edited(rollingTo(c, 3, 1, 0), func(m *ComponentObservation) { m.Failed = true })
	}
	retargeted := func(m ComponentObservation) ComponentObservation {
		return edited(m, func(m *ComponentObservation) {
			m.TargetRevisionHash, m.NewRevisionPods, m.NewRevisionReadyPods, m.AtDesiredShape = "rev3", 0, 0, false
		})
	}
	withPartition := func(m ComponentObservation, p int32) ComponentObservation {
		return edited(m, func(m *ComponentObservation) { m.Partition = p })
	}
	pausedGroup := func(obs GroupObservation) GroupObservation { obs.PausedGlobal = true; return obs }
	// readyAgain is a completed member whose pods are Ready again after a
	// loss: its Ready condition turned True ago before now.
	readyAgain := func(ago time.Duration) func(ComponentObservation) ComponentObservation {
		return func(m ComponentObservation) ComponentObservation {
			m.ReadyAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(-ago)
			return m
		}
	}
	readyAgainNow := readyAgain(0)

	cases := []struct {
		name      string
		obs       GroupObservation
		want      v1beta1.CoordinationPhase
		composite string
		skew      *bool
	}{
		// Idle: the bump and later facts observed in one pass enter at the
		// phase the facts compute; facts that do not open a roll keep Idle.
		{name: "idle-surge-pod-observed-with-the-bump", obs: groupOf(bg, rollingTo(engine, 3, 1, 0), settled(decoder)), want: waiting},
		{name: "idle-ready-target-observed-with-the-bump", obs: groupOf(bg, rollingTo(engine, 4, 2, 2), settled(decoder)), want: shift},
		{name: "idle-ready-target-observed-with-no-old-pod", obs: groupOf(bg, rollingTo(engine, 2, 2, 2), settled(decoder)), want: scaling},
		{name: "idle-capacity-lost-keeps-idle", obs: groupOf(bg, darkened(settled(engine)), settled(decoder)), want: idle},
		{name: "idle-dark-member-keeps-idle", obs: groupOf(bg, darkened(settled(engine)), darkened(settled(decoder))), want: idle},
		{name: "idle-converged-members-keep-idle", obs: groupOf(bg, settledOn(engine, "rev2"), settledOn(decoder, "rev2")), want: idle},
		{name: "idle-partition-set-keeps-idle", obs: groupOf(bg, edited(withPartition(settled(engine), 1), func(m *ComponentObservation) { m.AtDesiredShape = true }), settled(decoder)), want: idle},
		{name: "idle-partition-cleared-keeps-idle", obs: groupOf(bg, withPartition(settled(engine), 0), settled(decoder)), want: idle},
		{name: "idle-counters-trailing-keep-idle", obs: groupOf(bg, edited(settled(engine), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods = 1, 1 }), settled(decoder)), want: idle},
		{name: "idle-under-rollingupdate", obs: groupOf(ru, settled(engine), settled(decoder)), want: idle},
		{name: "idle-under-independent", obs: groupOf(ind, settled(engine), settled(decoder)), want: idle},
		{name: "idle-under-sequential", obs: groupOf(seq, settled(decoder), settled(engine)), want: idle, composite: "Idle"},

		// Sequential, awaiting the next member: the soak hold is judged before the active member's
		// pods, so nothing the member does under the window moves the group.
		{name: "awaiting-surge-pod-under-the-soak-keeps-awaiting", obs: soaking(rollingTo(engine, 3, 1, 0), time.Minute), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-ready-target-under-the-soak-keeps-awaiting", obs: soaking(rollingTo(engine, 4, 2, 2), time.Minute), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-soak-elapsed-enters-the-member-phase", obs: soaking(rollingTo(engine, 3, 1, 0), 6*time.Minute), want: waiting, composite: "engine.Waiting"},
		{name: "awaiting-soak-long-elapsed-reads-the-member-phase", obs: soaking(rollingTo(engine, 2, 0, 0), time.Hour), want: surging, composite: "engine.Surging"},
		{name: "awaiting-completed-member-capacity-lost-keeps-awaiting", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), time.Minute), decoder, darkened), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-completed-member-out-of-rotation-keeps-the-recorded-window", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), 2*time.Minute+45*time.Second), decoder, darkened), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-completed-member-recovered-keeps-the-recorded-window", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), 3*time.Minute), decoder, readyAgainNow), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-completed-member-recovered-releases-at-the-recorded-deadline", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), 5*time.Minute+time.Second), decoder, readyAgain(2*time.Minute+time.Second)), want: surging, composite: "engine.Surging"},
		{name: "awaiting-completed-member-not-ready-past-the-window-stays-held", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), 6*time.Minute), decoder, darkened), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-completed-member-ready-again-past-the-window-releases", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), 6*time.Minute), decoder, readyAgainNow), want: surging, composite: "engine.Surging"},
		{name: "awaiting-completed-member-missing-keeps-the-recorded-window", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), 2*time.Minute+15*time.Second), decoder, func(ComponentObservation) ComponentObservation { return missing(decoder) }), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-unrecorded-finish-is-recorded-from-the-ready-transition", obs: unrecorded(soaking(rollingTo(engine, 2, 0, 0), 4*time.Minute)), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-unrecorded-finish-with-no-ready-transition-is-recorded-now", obs: edited2(unrecorded(soaking(rollingTo(engine, 2, 0, 0), time.Hour)), decoder, darkened), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-completed-member-rolling-again-drops-the-record", obs: groupOf(seq, rollingTo(decoder, 2, 0, 0), rollingTo(engine, 2, 0, 0)), want: surging, composite: "decoder.Surging"},
		{name: "awaiting-partition-on-the-next-member-keeps-awaiting", obs: soaking(withPartition(rollingTo(engine, 2, 0, 0), 1), time.Minute), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-partition-cleared-keeps-awaiting", obs: soaking(withPartition(rollingTo(engine, 2, 0, 0), 0), time.Minute), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-counters-trailing-keep-awaiting", obs: edited2(soaking(rollingTo(engine, 2, 0, 0), time.Minute), decoder, func(m ComponentObservation) ComponentObservation { m.ReadyPods = 1; return m }), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-resync-keeps-awaiting", obs: soaking(rollingTo(engine, 2, 0, 0), 2*time.Minute), want: idle, composite: v1beta1.CompositePhaseSequentialAwaiting},
		{name: "awaiting-next-member-missing-reads-complete", obs: soaking(missing(engine), time.Minute), want: idle, composite: "Idle"},
		{name: "awaiting-collapsed-to-bluegreen-reads-the-rolling-member", obs: groupOf(bg, settledOn(decoder, "rev2"), rollingTo(engine, 2, 0, 0)), want: surging},

		// Surging: a member with no new pod is what Surging means, so facts on
		// other pods keep it; a new pod on every member moves it.
		{name: "surging-rebump-keeps-surging", obs: groupOf(bg, retargeted(rollingTo(engine, 2, 0, 0)), settled(decoder)), want: surging},
		{name: "surging-new-pod-unready-elsewhere-keeps-surging", obs: groupOf(bg, rollingTo(engine, 2, 0, 0), rollingTo(decoder, 3, 1, 0)), want: surging},
		{name: "surging-old-capacity-lost-keeps-surging", obs: groupOf(bg, darkened(rollingTo(engine, 2, 0, 0)), settled(decoder)), want: surging},
		{name: "surging-old-pods-gone-first-keeps-surging", obs: groupOf(bg, rollingTo(engine, 0, 0, 0), settled(decoder)), want: surging},
		{name: "surging-dark-settled-member-keeps-surging", obs: groupOf(bg, rollingTo(engine, 2, 0, 0), darkened(settled(decoder))), want: surging},
		{name: "surging-ratio-admits-the-step-keeps-surging", obs: ratioBalanced(groupOf(bg, fourWide(rollingTo(engine, 4, 0, 0)), fourWide(rollingTo(decoder, 4, 0, 0))), 4, 4), want: surging, skew: ptr.To(false)},
		{name: "surging-under-rollingupdate", obs: groupOf(ru, rollingTo(engine, 2, 0, 0), settled(decoder)), want: surging},
		{name: "surging-under-independent-reads-shifting", obs: groupOf(ind, rollingTo(engine, 2, 0, 0), settled(decoder)), want: shift},
		{name: "surging-partition-set-keeps-surging", obs: groupOf(bg, withPartition(rollingTo(engine, 2, 0, 0), 1), settled(decoder)), want: surging},
		{name: "surging-partition-cleared-keeps-surging", obs: groupOf(bg, withPartition(rollingTo(engine, 2, 0, 0), 0), settled(decoder)), want: surging},
		{name: "surging-only-rolling-member-missing-reads-idle", obs: groupOf(bg, missing(engine), settled(decoder)), want: idle},
		{name: "surging-resync-keeps-surging", obs: groupOf(bg, rollingTo(engine, 2, 0, 0), settled(decoder)), want: surging},
		{name: "surging-scale-up-counts-the-new-instance-on-the-target-reads-waiting", obs: groupOf(bg, scaledTo(rollingTo(engine, 3, 1, 0), 3), settled(decoder)), want: waiting},
		{name: "surging-scale-down-of-old-instances-keeps-surging", obs: groupOf(bg, scaledTo(rollingTo(engine, 1, 0, 0), 1), settled(decoder)), want: surging},

		// Waiting: every rolling member has a new pod and one is not Ready.
		{name: "waiting-rebump-reads-surging", obs: groupOf(bg, retargeted(rollingTo(engine, 3, 1, 0)), settled(decoder)), want: surging},
		{name: "waiting-member-joining-the-roll-reads-surging", obs: groupOf(bg, rollingTo(engine, 3, 1, 0), rollingTo(decoder, 2, 0, 0)), want: surging},
		{name: "waiting-further-new-pod-keeps-waiting", obs: groupOf(bg, rollingTo(engine, 4, 2, 0), settled(decoder)), want: waiting},
		{name: "waiting-new-pods-all-gone-reads-surging", obs: groupOf(bg, rollingTo(engine, 2, 0, 0), settled(decoder)), want: surging},
		// The new-revision counts are the replica's updated rows, so the pods of two rebuilt
		// Instances disappearing while their rows keep the target leaves the group Waiting.
		{name: "waiting-new-pods-gone-while-their-rows-keep-the-target-keeps-waiting", obs: groupOf(bg, edited(rollingTo(engine, 2, 2, 0), func(m *ComponentObservation) { m.TotalPods, m.ReadyPods, m.ServingPods = 0, 0, 0 }), settled(decoder)), want: waiting},
		{name: "waiting-old-capacity-lost-keeps-waiting", obs: groupOf(bg, edited(rollingTo(engine, 3, 1, 0), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods = 0, 0 }), settled(decoder)), want: waiting},
		{name: "waiting-old-pods-gone-keeps-waiting", obs: groupOf(bg, rollingTo(engine, 1, 1, 0), settled(decoder)), want: waiting},
		{name: "waiting-dark-settled-member-keeps-waiting", obs: groupOf(bg, rollingTo(engine, 3, 1, 0), darkened(settled(decoder))), want: waiting},
		{name: "waiting-ratio-admits-the-step-keeps-waiting", obs: ratioBalanced(groupOf(bg, fourWide(rollingTo(engine, 5, 1, 0)), fourWide(rollingTo(decoder, 5, 1, 0))), 4, 4), want: waiting, skew: ptr.To(false)},
		{name: "waiting-under-rollingupdate", obs: groupOf(ru, rollingTo(engine, 3, 1, 0), settled(decoder)), want: waiting},
		{name: "waiting-partition-set-keeps-waiting", obs: groupOf(bg, withPartition(rollingTo(engine, 3, 1, 0), 1), settled(decoder)), want: waiting},
		{name: "waiting-partition-cleared-keeps-waiting", obs: groupOf(bg, withPartition(rollingTo(engine, 3, 1, 0), 0), settled(decoder)), want: waiting},
		{name: "waiting-only-rolling-member-missing-reads-idle", obs: groupOf(bg, missing(engine), settled(decoder)), want: idle},
		{name: "waiting-resync-keeps-waiting", obs: groupOf(bg, rollingTo(engine, 3, 1, 0), settled(decoder)), want: waiting},
		{name: "waiting-scale-up-adds-an-instance-on-the-target-keeps-waiting", obs: groupOf(bg, scaledTo(rollingTo(engine, 4, 2, 0), 3), settled(decoder)), want: waiting},
		{name: "waiting-scale-down-removes-the-only-instance-on-the-target-reads-surging", obs: groupOf(bg, scaledTo(rollingTo(engine, 2, 0, 0), 2), settled(decoder)), want: surging},

		// Shifting: every new pod Ready, old pods remain.
		{name: "shifting-rebump-reads-surging", obs: groupOf(bg, retargeted(rollingTo(engine, 4, 2, 2)), settled(decoder)), want: surging},
		{name: "shifting-further-new-pod-reads-waiting", obs: groupOf(bg, rollingTo(engine, 5, 3, 2), settled(decoder)), want: waiting},
		{name: "shifting-another-ready-pod-keeps-shifting", obs: groupOf(bg, rollingTo(engine, 4, 2, 2), settled(decoder)), want: shift},
		{name: "shifting-new-pod-unready-reads-waiting", obs: groupOf(bg, rollingTo(engine, 4, 2, 1), settled(decoder)), want: waiting},
		{name: "shifting-new-pods-all-gone-reads-surging", obs: groupOf(bg, rollingTo(engine, 2, 0, 0), settled(decoder)), want: surging},
		{name: "shifting-new-pods-gone-while-their-rows-keep-the-target-reads-waiting", obs: groupOf(bg, edited(rollingTo(engine, 4, 2, 2), func(m *ComponentObservation) {
			m.TotalPods, m.ReadyPods, m.ServingPods, m.NewRevisionReadyPods = 2, 2, 2, 0
		}), settled(decoder)), want: waiting},
		{name: "shifting-old-capacity-lost-keeps-shifting", obs: groupOf(bg, edited(rollingTo(engine, 4, 2, 2), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods = 2, 2 }), settled(decoder)), want: shift},
		// a failed surge replacement is a live pod that never serves beside the old pod it was to
		// replace: the counters of Instances on the target stand, and the old pods keep the phase
		{name: "shifting-failed-replacement-keeps-shifting", obs: groupOf(bg, edited(rollingTo(engine, 5, 2, 2), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods = 4, 4 }), settled(decoder)), want: shift},
		{name: "shifting-dark-settled-member-reads-waiting", obs: groupOf(bg, rollingTo(engine, 4, 2, 2), darkened(settled(decoder))), want: waiting},
		{name: "shifting-dark-settled-member-under-rollingupdate-keeps-shifting", obs: groupOf(ru, rollingTo(engine, 2, 2, 2), darkened(settled(decoder))), want: shift},
		{name: "shifting-under-rollingupdate-reads-scalingdown", obs: groupOf(ru, rollingTo(engine, 4, 2, 2), settled(decoder)), want: scaling},
		{name: "shifting-under-independent", obs: groupOf(ind, rollingTo(engine, 4, 2, 2), settled(decoder)), want: shift},
		{name: "shifting-partition-set-keeps-shifting", obs: groupOf(bg, withPartition(rollingTo(engine, 4, 2, 2), 1), settled(decoder)), want: shift},
		{name: "shifting-partition-cleared-keeps-shifting", obs: groupOf(bg, withPartition(rollingTo(engine, 4, 2, 2), 0), settled(decoder)), want: shift},
		{name: "shifting-only-rolling-member-missing-reads-idle", obs: groupOf(bg, missing(engine), settled(decoder)), want: idle},
		{name: "shifting-resync-keeps-shifting", obs: groupOf(bg, rollingTo(engine, 4, 2, 2), settled(decoder)), want: shift},
		{name: "shifting-scale-up-counts-the-new-instance-on-the-target-reads-waiting", obs: groupOf(bg, scaledTo(rollingTo(engine, 4, 2, 1), 3), settled(decoder)), want: waiting},
		{name: "shifting-scale-down-removes-the-only-instance-on-the-target-reads-surging", obs: groupOf(bg, scaledTo(rollingTo(engine, 1, 0, 0), 1), settled(decoder)), want: surging},

		// ScalingDown: every new pod Ready, no old pod left, not promoted.
		{name: "scalingdown-rebump-reads-surging", obs: groupOf(bg, retargeted(rollingTo(engine, 2, 2, 2)), settled(decoder)), want: surging},
		{name: "scalingdown-further-new-pod-reads-waiting", obs: groupOf(bg, rollingTo(engine, 3, 3, 2), settled(decoder)), want: waiting},
		{name: "scalingdown-another-ready-pod-keeps-scalingdown", obs: groupOf(bg, rollingTo(engine, 2, 2, 2), settled(decoder)), want: scaling},
		{name: "scalingdown-new-pod-unready-reads-waiting", obs: groupOf(bg, rollingTo(engine, 2, 2, 1), settled(decoder)), want: waiting},
		{name: "scalingdown-new-pods-all-gone-reads-surging", obs: groupOf(bg, rollingTo(engine, 0, 0, 0), settled(decoder)), want: surging},
		{name: "scalingdown-new-pods-gone-while-their-rows-keep-the-target-reads-waiting", obs: groupOf(bg, edited(rollingTo(engine, 2, 2, 2), func(m *ComponentObservation) {
			m.TotalPods, m.ReadyPods, m.ServingPods, m.NewRevisionReadyPods = 0, 0, 0, 0
		}), settled(decoder)), want: waiting},
		{name: "scalingdown-dark-settled-member-reads-waiting", obs: groupOf(bg, rollingTo(engine, 2, 2, 2), darkened(settled(decoder))), want: waiting},
		{name: "scalingdown-under-rollingupdate-reads-shifting", obs: groupOf(ru, rollingTo(engine, 2, 2, 2), settled(decoder)), want: shift},
		// RollingUpdate between two batches: old pods still serve beside the promoted ones. The
		// last old pod of one member leaving keeps the phase while another member keeps one, and a
		// failed surge replacement adds a live pod that never serves while the counters stand.
		{name: "scalingdown-under-rollingupdate-one-member-old-pods-gone-keeps-scalingdown", obs: groupOf(ru, rollingTo(engine, 2, 2, 2), rollingTo(decoder, 4, 2, 2)), want: scaling},
		{name: "scalingdown-under-rollingupdate-failed-replacement-keeps-scalingdown", obs: groupOf(ru, edited(rollingTo(engine, 5, 2, 2), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods = 4, 4 }), settled(decoder)), want: scaling},
		{name: "scalingdown-under-rollingupdate-old-capacity-lost-keeps-scalingdown", obs: groupOf(ru, edited(rollingTo(engine, 4, 2, 2), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods = 2, 2 }), settled(decoder)), want: scaling},
		{name: "scalingdown-partition-set-keeps-scalingdown", obs: groupOf(bg, withPartition(rollingTo(engine, 2, 2, 2), 1), settled(decoder)), want: scaling},
		{name: "scalingdown-partition-cleared-keeps-scalingdown", obs: groupOf(bg, withPartition(rollingTo(engine, 2, 2, 2), 0), settled(decoder)), want: scaling},
		{name: "scalingdown-only-rolling-member-missing-reads-idle", obs: groupOf(bg, missing(engine), settled(decoder)), want: idle},
		{name: "scalingdown-resync-keeps-scalingdown", obs: groupOf(bg, rollingTo(engine, 2, 2, 2), settled(decoder)), want: scaling},
		{name: "scalingdown-scale-up-counts-the-new-instance-on-the-target-reads-waiting", obs: groupOf(bg, scaledTo(rollingTo(engine, 3, 3, 2), 3), settled(decoder)), want: waiting},
		{name: "scalingdown-scale-down-removes-the-only-instance-on-the-target-reads-surging", obs: groupOf(bg, scaledTo(rollingTo(engine, 0, 0, 0), 1), settled(decoder)), want: surging},

		// Staged: the staged shape is re-judged against every fact.
		{name: "staged-rebump-reads-surging", obs: groupOf(bg, retargeted(stagedMember(engine)), settled(decoder)), want: surging},
		{name: "staged-released-instance-surges-reads-waiting", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) { m.NewRevisionPods, m.TotalPods, m.AtDesiredShape = 2, 3, false }), settled(decoder)), want: waiting},
		{name: "staged-another-ready-pod-keeps-staged", obs: groupOf(bg, stagedMember(engine), settled(decoder)), want: stagedP},
		{name: "staged-new-pod-unready-reads-waiting", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) { m.NewRevisionReadyPods, m.AtDesiredShape = 0, false }), settled(decoder)), want: waiting},
		{name: "staged-held-pod-unready-reads-shifting", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) { m.ReadyPods, m.ServingPods, m.AtDesiredShape = 1, 1, false }), settled(decoder)), want: shift},
		{name: "staged-held-pods-gone-reads-scalingdown", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) {
			m.TotalPods, m.ReadyPods, m.ServingPods, m.AtDesiredShape = 1, 1, 1, false
		}), settled(decoder)), want: scaling},
		{name: "staged-rollback-reads-idle", obs: groupOf(bg, withPartition(settled(engine), 1), settled(decoder)), want: idle},
		{name: "staged-dark-member-reads-waiting", obs: groupOf(bg, darkened(stagedMember(engine)), settled(decoder)), want: waiting},
		{name: "staged-under-rollingupdate", obs: groupOf(ru, stagedMember(engine), settled(decoder)), want: stagedP},
		{name: "staged-under-independent-reads-shifting", obs: groupOf(ind, stagedMember(engine), settled(decoder)), want: shift},
		{name: "staged-scale-up-reads-waiting", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) {
			m.DesiredReplicas, m.NewRevisionPods, m.AtDesiredShape = 3, 2, false
		}), settled(decoder)), want: waiting},
		{name: "staged-scale-down-drops-the-target-rows-reads-surging", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) {
			m.DesiredReplicas, m.TotalPods, m.NewRevisionPods, m.NewRevisionReadyPods, m.AtDesiredShape = 1, 1, 0, 0, false
		}), settled(decoder)), want: surging},
		{name: "staged-scale-down-at-which-the-shape-holds-keeps-staged", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) {
			m.DesiredReplicas, m.TotalPods, m.ReadyPods, m.ServingPods, m.NewRevisionPods, m.NewRevisionReadyPods = 2, 2, 2, 2, 1, 1
		}), settled(decoder)), want: stagedP},
		{name: "staged-partition-moved-reads-shifting", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) {
			// Three Instances under a partition of two, lowered to one: the
			// released Instance still runs its old pod.
			m.DesiredReplicas, m.TotalPods, m.ReadyPods, m.ServingPods, m.Partition, m.AtDesiredShape = 3, 3, 3, 3, 1, false
		}), settled(decoder)), want: shift},
		{name: "staged-partition-raised-above-the-old-count-keeps-staged", obs: groupOf(bg, edited(stagedMember(engine), func(m *ComponentObservation) { m.Partition = 2 }), settled(decoder)), want: stagedP},
		{name: "staged-only-rolling-member-missing-reads-idle", obs: groupOf(bg, missing(engine), settled(decoder)), want: idle},
		{name: "staged-resync-keeps-staged", obs: groupOf(bg, stagedMember(engine), settled(decoder)), want: stagedP},

		// Failed: the rollup is judged first, so no other fact moves the
		// group until no row reads Failed.
		{name: "failed-surge-pod-elsewhere-keeps-failed", obs: groupOf(bg, failedMember(engine), rollingTo(decoder, 3, 1, 0)), want: failed},
		{name: "failed-ready-target-elsewhere-keeps-failed", obs: groupOf(bg, failedMember(engine), rollingTo(decoder, 4, 2, 2)), want: failed},
		{name: "failed-old-pods-gone-elsewhere-keeps-failed", obs: groupOf(bg, failedMember(engine), rollingTo(decoder, 2, 2, 2)), want: failed},
		{name: "failed-converged-elsewhere-keeps-failed", obs: groupOf(bg, failedMember(engine), settledOn(decoder, "rev2")), want: failed},
		{name: "failed-staged-elsewhere-keeps-failed", obs: groupOf(bg, failedMember(engine), stagedMember(decoder)), want: failed},
		{name: "failed-rollback-keeps-failed", obs: groupOf(bg, edited(settled(engine), func(m *ComponentObservation) { m.Failed = true }), settled(decoder)), want: failed},
		{name: "failed-capacity-lost-keeps-failed", obs: groupOf(bg, failedMember(engine), darkened(rollingTo(decoder, 3, 1, 0))), want: failed},
		{name: "failed-dark-member-keeps-failed", obs: groupOf(bg, darkened(failedMember(engine)), darkened(settled(decoder))), want: failed},
		{name: "failed-member-removed-recomputes-the-rest", obs: groupOf(bg, settled(decoder)), want: idle},
		{name: "failed-under-rollingupdate", obs: groupOf(ru, failedMember(engine), settled(decoder)), want: failed},
		{name: "failed-under-independent", obs: groupOf(ind, failedMember(engine), settled(decoder)), want: failed},
		{name: "failed-under-sequential", obs: groupOf(seq, settled(decoder), failedMember(engine)), want: failed, composite: v1beta1.CompositePhaseSequentialFailed},
		{name: "failed-partition-set-keeps-failed", obs: groupOf(bg, withPartition(failedMember(engine), 1), settled(decoder)), want: failed},
		{name: "failed-partition-cleared-keeps-failed", obs: groupOf(bg, withPartition(failedMember(engine), 0), settled(decoder)), want: failed},
		{name: "failed-member-missing-reads-the-rest", obs: groupOf(bg, missing(engine), settled(decoder)), want: idle},
		{name: "failed-resync-keeps-failed", obs: groupOf(bg, failedMember(engine), settled(decoder)), want: failed},

		// Paused: the pause is judged before any member fact.
		{name: "paused-soak-elapsed-keeps-paused", obs: pausedGroup(soaking(rollingTo(engine, 2, 0, 0), time.Hour)), want: paused},
		{name: "paused-value-change-keeps-paused", obs: pausedGroup(groupOf(bg, rollingTo(engine, 3, 1, 0), settled(decoder))), want: paused},
		{name: "paused-under-rollingupdate", obs: pausedGroup(groupOf(ru, rollingTo(engine, 3, 1, 0), settled(decoder))), want: paused},
		{name: "paused-partition-set-keeps-paused", obs: pausedGroup(groupOf(bg, withPartition(rollingTo(engine, 3, 1, 0), 1), settled(decoder))), want: paused},
		{name: "paused-partition-cleared-keeps-paused", obs: pausedGroup(groupOf(bg, withPartition(rollingTo(engine, 3, 1, 0), 0), settled(decoder))), want: paused},
		{name: "paused-member-missing-keeps-paused", obs: pausedGroup(groupOf(bg, missing(engine), settled(decoder))), want: paused},
		{name: "paused-counters-trailing-keep-paused", obs: pausedGroup(groupOf(bg, edited(rollingTo(engine, 3, 1, 0), func(m *ComponentObservation) { m.ReadyPods = 0 }), settled(decoder))), want: paused},
		{name: "paused-resync-keeps-paused", obs: pausedGroup(groupOf(bg, rollingTo(engine, 3, 1, 0), settled(decoder))), want: paused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := ComputeTransition(tc.obs)
			if tr.Phase != tc.want {
				t.Fatalf("phase: got %q want %q (composite %q, message %q)", tr.Phase, tc.want, tr.CompositePhase, tr.Message)
			}
			if tc.composite != "" && tr.CompositePhase != tc.composite {
				t.Fatalf("composite: got %q want %q", tr.CompositePhase, tc.composite)
			}
			if tc.skew != nil && tr.RatioSkewRejected != *tc.skew {
				t.Fatalf("ratio skew: got %v want %v", tr.RatioSkewRejected, *tc.skew)
			}
		})
	}
}

// A Sequential chain holds the next member while the finished one is not
// Ready, names that member in the group status, and keeps the window
// running from the recorded finish meanwhile: decoder then engine with a
// five-minute wait, every decoder pod out of rotation at t+2m45s and still
// out at t+6m, then Ready again at t+6m.
//
// Cells: coordination/SeqAwaiting/member.dark/before, coordination/SeqAwaiting/member.capacityLost[oldRevision]/before, coordination/SeqAwaiting/timer.soak/before
func TestComputeTransition_SequentialHoldsWhileTheFinishedMemberIsNotReady(t *testing.T) {
	t.Parallel()
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	// readyAgainNow is the decoder Ready again at this instant.
	readyAgainNow := func(m ComponentObservation) ComponentObservation {
		m.ReadyAt, m.NotReady = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), false
		return m
	}
	held := ComputeTransition(edited2(soaking(rollingTo(engine, 2, 0, 0), 2*time.Minute+45*time.Second), decoder, darkened))
	if held.CompositePhase != v1beta1.CompositePhaseSequentialAwaiting || held.MemberNotReady != decoder {
		t.Fatalf("at t+2m45s the group must await the engine naming the decoder as not Ready; got %q (%q)", held.CompositePhase, held.MemberNotReady)
	}
	if want := "Sequential soak: decoder not Ready; 2m15s remaining before engine starts, once decoder is Ready"; held.Message != want {
		t.Fatalf("message at t+2m45s: got %q want %q", held.Message, want)
	}
	past := ComputeTransition(edited2(soaking(rollingTo(engine, 2, 0, 0), 6*time.Minute), decoder, darkened))
	if past.CompositePhase != v1beta1.CompositePhaseSequentialAwaiting || past.MemberNotReady != decoder {
		t.Fatalf("at t+6m with the decoder still not Ready the group must keep awaiting the engine; got %q (%q)", past.CompositePhase, past.MemberNotReady)
	}
	if want := "Sequential soak: decoder not Ready; engine starts once decoder is Ready"; past.Message != want {
		t.Fatalf("message at t+6m: got %q want %q", past.Message, want)
	}
	released := ComputeTransition(edited2(soaking(rollingTo(engine, 2, 0, 0), 6*time.Minute), decoder, readyAgainNow))
	if released.CompositePhase != "engine.Surging" || released.MemberNotReady != "" {
		t.Fatalf("the decoder Ready again at t+6m releases the engine at once; got %q (%q)", released.CompositePhase, released.MemberNotReady)
	}
}

// edited2 applies one edit to the named member of a group.
func edited2(obs GroupObservation, c v1beta1.ComponentType, edit func(ComponentObservation) ComponentObservation) GroupObservation {
	obs.Components[c] = edit(obs.Components[c])
	return obs
}

// fourWide widens a member to four desired, serving pods, the shape the
// ratio band is measured against.
func fourWide(m ComponentObservation) ComponentObservation {
	m.DesiredReplicas = 4
	m.ServingPods = 4
	m.ReadyPods = 4
	return m
}

// The group phase reflects each member's progress through a blue-green rollout.

// blueGreenTransition reads a BlueGreen group as one gang: a Failed member
// fails the group, no roll in flight is Idle, a member without a pod on the
// target revision makes the group Surging, a target pod that is not Ready
// makes it Waiting, rolling members at the shape a partition asks for rest
// at Staged, old pods still serving beside Ready target pods are Shifting,
// and none left is ScalingDown. Every member is read for its target pods,
// rolling or not, where a RollingUpdate group reads only the rolling ones.
// The ratio gate's held start is named in the phases where a start may
// still be asked. One row per rule: the members as observed and the whole
// decision the pass writes.

// blueGreenRow is one shape of members, either built directly or as the
// 12:8 pair the ratio gate paces.
type blueGreenRow struct {
	name string
	// members are the observations the group reads.
	members []ComponentObservation
	// pair is the engine and router pair under maintainRatio at tolerance
	// 20, with the given counts on version 2; edit changes the observations
	// before the pass.
	pair map[v1beta1.ComponentType]batchMemberFixture
	edit func(map[v1beta1.ComponentType]*ComponentObservation)
	want GroupTransition
}

var (
	blueGreenFailed      = phaseOf(v1beta1.CoordinationPhaseFailed, "one or more Components in the BlueGreen group failed")
	blueGreenIdle        = phaseOf(v1beta1.CoordinationPhaseIdle, "no rollout in flight")
	blueGreenSurging     = phaseOf(v1beta1.CoordinationPhaseSurging, "creating new-revision pods")
	blueGreenWaiting     = phaseOf(v1beta1.CoordinationPhaseWaiting, "waiting for new-revision pods to be Ready")
	blueGreenStaged      = phaseOf(v1beta1.CoordinationPhaseStaged, "converged to partitioned target; holding old-revision pods by design")
	blueGreenShifting    = phaseOf(v1beta1.CoordinationPhaseShifting, "shifting traffic; old-revision pods still serving")
	blueGreenScalingDown = phaseOf(v1beta1.CoordinationPhaseScalingDown, "scaling down old-revision pods")
)

// atShape is the member with its replica reporting the desired shape reached.
func atShape(m ComponentObservation) ComponentObservation {
	return edited(m, func(m *ComponentObservation) { m.AtDesiredShape = true })
}

// withPartition is the member with a spec that keeps partition Instances on
// the old revision.
func withPartition(m ComponentObservation, partition int32) ComponentObservation {
	return edited(m, func(m *ComponentObservation) { m.Partition = partition })
}

// emptyAtRest is a member at rest whose replica manages no Instance, so it
// has no pod on any revision.
func emptyAtRest(c v1beta1.ComponentType) ComponentObservation {
	return edited(settledOn(c, "rev2"), func(m *ComponentObservation) {
		m.DesiredReplicas, m.TotalPods, m.ReadyPods, m.ServingPods = 0, 0, 0, 0
		m.NewRevisionPods, m.NewRevisionReadyPods = 0, 0
	})
}

var blueGreenRows = []blueGreenRow{
	{
		name:    "a Failed member fails the group whatever its peer does",
		members: []ComponentObservation{flaggedFailed(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 2, 0, 0)},
		want:    blueGreenFailed,
	},
	{
		name:    "a Failed member at rest reads Failed before Idle",
		members: []ComponentObservation{flaggedFailed(v1beta1.EngineComponent), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    blueGreenFailed,
	},
	{
		name: "the held start is named beside a Failed router",
		pair: skewPair(4, 1, 1),
		want: withEngineHeld(blueGreenFailed),
	},
	{
		name:    "no member in flight is Idle",
		members: []ComponentObservation{settledOn(v1beta1.EngineComponent, "rev2"), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    blueGreenIdle,
	},
	{
		name:    "a member at rest without a pod is still Idle",
		members: []ComponentObservation{settledOn(v1beta1.EngineComponent, "rev2"), emptyAtRest(v1beta1.DecoderComponent)},
		want:    blueGreenIdle,
	},
	{
		name:    "a member without a target pod makes the group Surging",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 0, 0), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    blueGreenSurging,
	},
	{
		name:    "a surging member outranks a waiting peer",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 0, 0), rollingTo(v1beta1.DecoderComponent, 3, 1, 0)},
		want:    blueGreenSurging,
	},
	{
		name:    "a member at rest without a pod holds a rolling peer at Surging",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 2, 2), emptyAtRest(v1beta1.DecoderComponent)},
		want:    blueGreenSurging,
	},
	{
		name:    "a target pod that is not Ready makes the group Waiting",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 3, 1, 0), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    blueGreenWaiting,
	},
	{
		name:    "a waiting member outranks a peer with old pods beside Ready target pods",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 3, 1, 0), rollingTo(v1beta1.DecoderComponent, 3, 1, 1)},
		want:    blueGreenWaiting,
	},
	{
		name: "a level pair at the start of the roll holds nothing while Surging",
		pair: skewPair(0, 0, 0),
		want: blueGreenSurging,
	},
	{
		name: "the held start is named while a router has no target pod yet",
		pair: skewPair(4, 0, 0),
		want: withEngineHeld(blueGreenSurging),
	},
	{
		name: "the held start is named while a router's target pod is not Ready",
		pair: skewPair(4, 1, 0),
		edit: func(m map[v1beta1.ComponentType]*ComponentObservation) {
			m[v1beta1.RouterComponent].NewRevisionReadyPods--
		},
		want: withEngineHeld(blueGreenWaiting),
	},
	{
		name:    "rolling members at the shape their partitions ask for rest at Staged",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), stagedMember(v1beta1.DecoderComponent)},
		want:    blueGreenStaged,
	},
	{
		name: "a member at rest is not read for its shape",
		members: []ComponentObservation{
			stagedMember(v1beta1.EngineComponent),
			edited(settledOn(v1beta1.DecoderComponent, "rev2"), func(m *ComponentObservation) { m.AtDesiredShape = false }),
		},
		want: blueGreenStaged,
	},
	{
		name: "a partition on a member at rest does not make the group Staged",
		members: []ComponentObservation{
			withPartition(settledOn(v1beta1.EngineComponent, "rev2"), 1),
			atShape(rollingTo(v1beta1.DecoderComponent, 2, 2, 2)),
		},
		want: blueGreenScalingDown,
	},
	{
		name: "a rolling member below the shape its partition asks for is not Staged",
		members: []ComponentObservation{
			withPartition(rollingTo(v1beta1.EngineComponent, 2, 1, 1), 1),
			stagedMember(v1beta1.DecoderComponent),
		},
		want: blueGreenShifting,
	},
	{
		name: "members at their shape without a partition scale down",
		members: []ComponentObservation{
			atShape(rollingTo(v1beta1.EngineComponent, 2, 2, 2)),
			atShape(rollingTo(v1beta1.DecoderComponent, 2, 2, 2)),
		},
		want: blueGreenScalingDown,
	},
	{
		name:    "a staged member beside a surging peer is Surging",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 2, 0, 0)},
		want:    blueGreenSurging,
	},
	{
		name:    "a staged member beside a waiting peer is Waiting",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 3, 1, 0)},
		want:    blueGreenWaiting,
	},
	{
		name: "a member whose partition covers every Instance reads Surging before Staged",
		members: []ComponentObservation{
			atShape(withPartition(rollingTo(v1beta1.EngineComponent, 2, 0, 0), 2)),
			settledOn(v1beta1.DecoderComponent, "rev2"),
		},
		want: blueGreenSurging,
	},
	{
		name: "a target pod that is not Ready reads Waiting before Staged, whatever shape the replica last reported",
		members: []ComponentObservation{
			atShape(withPartition(rollingTo(v1beta1.EngineComponent, 3, 1, 0), 1)),
			stagedMember(v1beta1.DecoderComponent),
		},
		want: blueGreenWaiting,
	},
	{
		name: "a group at rest on a partition holds nothing",
		pair: skewPair(4, 1, 0),
		edit: func(m map[v1beta1.ComponentType]*ComponentObservation) {
			for _, co := range m {
				co.Partition, co.AtDesiredShape = 1, true
			}
		},
		want: blueGreenStaged,
	},
	{
		name:    "old pods beside Ready target pods are Shifting",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 1, 1), rollingTo(v1beta1.DecoderComponent, 2, 1, 1)},
		want:    blueGreenShifting,
	},
	{
		name:    "a member at rest does not hold the group from Shifting",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 1, 1), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    blueGreenShifting,
	},
	{
		name: "the engine the ratio gate holds is named while the group shifts",
		pair: skewPair(4, 1, 0),
		want: withEngineHeld(blueGreenShifting),
	},
	{
		name:    "every pod on the target and Ready is ScalingDown",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 2, 2), rollingTo(v1beta1.DecoderComponent, 2, 2, 2)},
		want:    blueGreenScalingDown,
	},
	{
		name: "nothing left to start holds nothing while scaling down",
		pair: skewPair(4, 1, 0),
		edit: func(m map[v1beta1.ComponentType]*ComponentObservation) {
			for _, co := range m {
				co.NewRevisionPods, co.NewRevisionReadyPods = co.TotalPods, co.TotalPods
			}
		},
		want: blueGreenScalingDown,
	},
}

func TestBlueGreenTransition(t *testing.T) {
	t.Parallel()
	for _, row := range blueGreenRows {
		t.Run(row.name, func(t *testing.T) {
			var got GroupTransition
			if row.pair != nil {
				got = skewTransition(t, v1beta1.CoordinationPolicyBlueGreen, row.pair, row.edit)
			} else {
				got = blueGreenTransition(groupOf(v1beta1.CoordinationPolicyBlueGreen, row.members...))
			}
			if diff := cmp.Diff(row.want, got); diff != "" {
				t.Errorf("decision (-want +got):\n%s", diff)
			}
		})
	}
}

// A blue-green rollout can finish its current step at a partition.

// A blueGreen group of 12 prefill with a partition of 2 and 8 decode rolls
// to version 2. The prefill side rests at its partition, every decoder runs
// version 2, and the decoder's spec carries a partition of 8 set after its
// roll, so that no later push moves a decoder. The decoder has no roll in
// flight, so it neither holds the group from Staged nor counts as holding
// Instances: the group reads Staged, the way a rollingUpdate group reads
// the same picture, and the run's close reads the rest.
//
// Cells: coordination/Shifting/spec.partition[set]/before, coordination/Staged/spec.partition[set]/before
func TestComputeTransition_BlueGreenStagedLeavesAConvergedMemberWithAPartitionOut(t *testing.T) {
	t.Parallel()
	for _, policy := range []v1beta1.CoordinationPolicy{v1beta1.CoordinationPolicyBlueGreen, v1beta1.CoordinationPolicyRollingUpdate} {
		g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Policy: policy}
		obs := idleObs(g)
		engine := obs.Components[v1beta1.EngineComponent]
		engine.RolloutInFlight = true
		engine.AtDesiredShape = true
		engine.Partition = 2
		engine.DesiredReplicas = 12
		engine.TotalPods = 12
		engine.ReadyPods, engine.ServingPods = 12, 12
		engine.NewRevisionPods, engine.NewRevisionReadyPods = 10, 10
		engine.CurrentRevisionHash, engine.TargetRevisionHash = "rev1", "rev2"
		obs.Components[v1beta1.EngineComponent] = engine
		decoder := obs.Components[v1beta1.DecoderComponent]
		decoder.RolloutInFlight = false
		decoder.AtDesiredShape = false // every Instance runs the target; the shape reading needs a held one
		decoder.Partition = 8
		decoder.DesiredReplicas = 8
		decoder.TotalPods = 8
		decoder.ReadyPods, decoder.ServingPods = 8, 8
		decoder.NewRevisionPods, decoder.NewRevisionReadyPods = 8, 8
		decoder.CurrentRevisionHash, decoder.TargetRevisionHash = "rev2", "rev2"
		obs.Components[v1beta1.DecoderComponent] = decoder
		if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhaseStaged {
			t.Errorf("%s: a converged member with a partition leaves the group's Staged reading to the member resting at its partition; got %q (%s)", policy, tr.Phase, tr.Message)
		}
	}
}

// The group phase follows the members of a rolling update.

// rollingUpdateTransition reads a RollingUpdate group as the union of its
// members' rolls: a Failed member fails the group, no roll in flight is Idle,
// a member without a new pod makes the group Surging, one whose new pod is
// not Ready makes it Waiting, old pods beside Ready new ones make it
// ScalingDown, every pod new and Ready is Shifting, and rolling members at
// the shape a partition asks for rest at Staged. The ratio gate's held start
// is named in the phases where a start may still be asked. One row per rule:
// the members as observed and the whole decision the pass writes.

// rollingUpdateRow is one shape of members, either built directly or as the
// 12:8 pair the ratio gate paces.
type rollingUpdateRow struct {
	name string
	// members are the observations the group reads.
	members []ComponentObservation
	// pair is the engine and router pair under maintainRatio at tolerance
	// 20, with the given counts on version 2; edit changes the observations
	// before the pass.
	pair map[v1beta1.ComponentType]batchMemberFixture
	edit func(map[v1beta1.ComponentType]*ComponentObservation)
	want GroupTransition
}

// phaseOf is a decision with the phase and its message and no held start.
func phaseOf(phase v1beta1.CoordinationPhase, message string) GroupTransition {
	return GroupTransition{Phase: phase, CompositePhase: string(phase), Message: message}
}

// withEngineHeld adds the engine's surge start as the one the ratio gate holds.
func withEngineHeld(decision GroupTransition) GroupTransition {
	decision.RatioSkewRejected = true
	decision.RatioHeldStarts = []HeldStart{{Component: v1beta1.EngineComponent, Strategy: workloadtypes.UpdateStrategySurgeThenDrain}}
	return decision
}

var (
	rollingFailed      = phaseOf(v1beta1.CoordinationPhaseFailed, "one or more Components in the RollingUpdate group failed")
	rollingIdle        = phaseOf(v1beta1.CoordinationPhaseIdle, "no rollout in flight")
	rollingSurging     = phaseOf(v1beta1.CoordinationPhaseSurging, "at least one Component is surging")
	rollingWaiting     = phaseOf(v1beta1.CoordinationPhaseWaiting, "waiting for new-revision pods to be Ready")
	rollingScalingDown = phaseOf(v1beta1.CoordinationPhaseScalingDown, "scaling down old-revision pods")
	rollingShifting    = phaseOf(v1beta1.CoordinationPhaseShifting, "writing per-Component traffic weights")
	rollingStaged      = phaseOf(v1beta1.CoordinationPhaseStaged, "converged to partitioned target; holding old-revision pods by design")
)

// flaggedFailed is a member at rest whose reconciler flagged a terminal failure.
func flaggedFailed(c v1beta1.ComponentType) ComponentObservation {
	return edited(settledOn(c, "rev2"), func(m *ComponentObservation) { m.Failed = true })
}

var rollingUpdateRows = []rollingUpdateRow{
	{
		name:    "a Failed member fails the group whatever its peer does",
		members: []ComponentObservation{flaggedFailed(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 2, 0, 0)},
		want:    rollingFailed,
	},
	{
		name:    "no member in flight is Idle",
		members: []ComponentObservation{settledOn(v1beta1.EngineComponent, "rev2"), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    rollingIdle,
	},
	{
		name:    "a member without a new pod makes the group Surging",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 0, 0), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    rollingSurging,
	},
	{
		name:    "a surging member outranks a waiting peer",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 0, 0), rollingTo(v1beta1.DecoderComponent, 3, 1, 0)},
		want:    rollingSurging,
	},
	{
		name:    "a member whose new pod is not Ready makes the group Waiting",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 3, 1, 0), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    rollingWaiting,
	},
	{
		name:    "a waiting member outranks a peer scaling down",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 3, 1, 0), rollingTo(v1beta1.DecoderComponent, 3, 1, 1)},
		want:    rollingWaiting,
	},
	{
		name:    "old pods beside Ready new ones make the group ScalingDown",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 3, 1, 1), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    rollingScalingDown,
	},
	{
		name:    "members with every pod new and Ready are Shifting",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 2, 2), rollingTo(v1beta1.DecoderComponent, 2, 2, 2)},
		want:    rollingShifting,
	},
	{
		name:    "a member at rest does not hold the group from Shifting",
		members: []ComponentObservation{rollingTo(v1beta1.EngineComponent, 2, 2, 2), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    rollingShifting,
	},
	{
		name: "a member at rest is not read for its pods",
		members: []ComponentObservation{
			rollingTo(v1beta1.EngineComponent, 2, 2, 2),
			edited(settledOn(v1beta1.DecoderComponent, "rev2"), func(m *ComponentObservation) { m.NewRevisionPods = 0 }),
		},
		want: rollingShifting,
	},
	{
		name:    "a rolling member at the shape its partition asks for rests the group at Staged",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), settledOn(v1beta1.DecoderComponent, "rev2")},
		want:    rollingStaged,
	},
	{
		name:    "two members at their staged shapes rest at Staged",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), stagedMember(v1beta1.DecoderComponent)},
		want:    rollingStaged,
	},
	{
		name:    "a staged member beside a peer still scaling down is ScalingDown",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 3, 1, 1)},
		want:    rollingScalingDown,
	},
	{
		name:    "a staged member beside a surging peer is Surging",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 2, 0, 0)},
		want:    rollingSurging,
	},
	{
		name:    "a staged member beside a waiting peer is Waiting",
		members: []ComponentObservation{stagedMember(v1beta1.EngineComponent), rollingTo(v1beta1.DecoderComponent, 3, 1, 0)},
		want:    rollingWaiting,
	},
	{
		name: "a member at its shape without a partition is not Staged",
		members: []ComponentObservation{
			edited(stagedMember(v1beta1.EngineComponent), func(m *ComponentObservation) { m.Partition = 0 }),
			settledOn(v1beta1.DecoderComponent, "rev2"),
		},
		want: rollingScalingDown,
	},
	{
		name: "a member whose partition covers every Instance reads Surging before Staged",
		members: []ComponentObservation{
			edited(rollingTo(v1beta1.EngineComponent, 2, 0, 0), func(m *ComponentObservation) { m.Partition, m.AtDesiredShape = 2, true }),
			settledOn(v1beta1.DecoderComponent, "rev2"),
		},
		want: rollingSurging,
	},
	{
		name: "a partition on a member at rest does not make the group Staged",
		members: []ComponentObservation{
			edited(settledOn(v1beta1.EngineComponent, "rev2"), func(m *ComponentObservation) { m.Partition = 1 }),
			edited(rollingTo(v1beta1.DecoderComponent, 2, 2, 2), func(m *ComponentObservation) { m.AtDesiredShape = true }),
		},
		want: rollingShifting,
	},
	{
		name: "the engine the ratio gate holds is named while the group scales down",
		pair: skewPair(4, 1, 0),
		want: withEngineHeld(rollingScalingDown),
	},
	{
		name: "the held start is named beside a Failed router",
		pair: skewPair(4, 1, 1),
		want: withEngineHeld(rollingFailed),
	},
	{
		name: "a level pair at the start of the roll holds nothing while Surging",
		pair: skewPair(0, 0, 0),
		want: rollingSurging,
	},
	{
		name: "the engine the ratio gate holds is named while the router surges",
		pair: skewPair(4, 0, 0),
		want: withEngineHeld(rollingSurging),
	},
	{
		name: "the held start is named while a router's new pod is not Ready",
		pair: skewPair(4, 1, 0),
		edit: func(m map[v1beta1.ComponentType]*ComponentObservation) {
			m[v1beta1.RouterComponent].NewRevisionReadyPods--
		},
		want: withEngineHeld(rollingWaiting),
	},
	{
		name: "nothing left to start holds nothing while Shifting",
		pair: skewPair(4, 1, 0),
		edit: func(m map[v1beta1.ComponentType]*ComponentObservation) {
			for _, co := range m {
				co.NewRevisionPods, co.NewRevisionReadyPods = co.TotalPods, co.TotalPods
			}
		},
		want: rollingShifting,
	},
	{
		name: "a group at rest on a partition holds nothing",
		pair: skewPair(4, 1, 0),
		edit: func(m map[v1beta1.ComponentType]*ComponentObservation) {
			for _, co := range m {
				co.Partition, co.AtDesiredShape = 1, true
			}
		},
		want: rollingStaged,
	},
}

func TestRollingUpdateTransition(t *testing.T) {
	t.Parallel()
	for _, row := range rollingUpdateRows {
		t.Run(row.name, func(t *testing.T) {
			var got GroupTransition
			if row.pair != nil {
				got = skewTransition(t, v1beta1.CoordinationPolicyRollingUpdate, row.pair, row.edit)
			} else {
				got = rollingUpdateTransition(groupOf(v1beta1.CoordinationPolicyRollingUpdate, row.members...))
			}
			if diff := cmp.Diff(row.want, got); diff != "" {
				t.Errorf("decision (-want +got):\n%s", diff)
			}
		})
	}
}

// The group phase follows the active member of a sequential rollout.

// sequentialTransition reads a Sequential group one member at a time: a
// Failed member in the order blocks the group, the first member still
// rolling drives the phase once the wait since the previous member finished
// has run, and a group with nothing rolling is complete, between members, or
// waiting for its first change. One row per rule: the order, the wait, the
// members as observed, the finish record the status carries, and the whole
// decision the pass writes.

// sequentialRow is one shape of order, wait, members and carried record.
type sequentialRow struct {
	name string
	// wait is the operator's wait after a member finishes; zero means none.
	wait time.Duration
	// order lists the members in the order they roll.
	order []v1beta1.ComponentType
	// members are the observations; a member of the order may be missing.
	members []ComponentObservation
	// record is the finish the previously written status carries.
	record MemberFinish
	// want is the decision; its Message is empty when wantMessageParts is set.
	want GroupTransition
	// wantMessageParts holds the message text before and after the one word
	// the engine names the wait with, which the rows leave to the engine.
	wantMessageParts []string
}

// sequentialNow is the instant every row reads as now.
var sequentialNow = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// earlier is the instant the given duration before sequentialNow.
func earlier(d time.Duration) time.Time { return sequentialNow.Add(-d) }

// restingAt is a member at rest on the target revision whose replica
// recorded its roll done at the instant.
func restingAt(c v1beta1.ComponentType, at time.Time) ComponentObservation {
	return edited(settledOn(c, "rev2"), func(m *ComponentObservation) { m.ReadyAt = at })
}

// failedMember is a member whose reconciler flagged a terminal failure.
func failedMember(c v1beta1.ComponentType) ComponentObservation {
	return edited(settledOn(c, "rev2"), func(m *ComponentObservation) {
		m.Failed, m.FailureMessage = true, "ready timeout"
	})
}

var (
	decoderEngine       = []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent}
	decoderEngineRouter = []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent, v1beta1.RouterComponent}
	tenMinutes          = 10 * time.Minute
)

// blocked is the decision for a Failed member, with the member before it in
// the order.
func blocked(failed, previous v1beta1.ComponentType) GroupTransition {
	return GroupTransition{
		Phase: v1beta1.CoordinationPhaseFailed, CompositePhase: v1beta1.CompositePhaseSequentialFailed,
		CurrentComponent: failed, PreviousComponent: previous,
		Message: "Sequential group blocked by Failed Component: " + string(failed),
	}
}

// rolls is the decision while the member drives the group's phase.
func rolls(c v1beta1.ComponentType, phase v1beta1.CoordinationPhase, message string, previous v1beta1.ComponentType) GroupTransition {
	return GroupTransition{
		Phase: phase, CompositePhase: string(c) + "." + string(phase),
		CurrentComponent: c, PreviousComponent: previous, Message: message,
	}
}

// awaits is the decision while the member waits for the one before it.
func awaits(c, previous v1beta1.ComponentType) GroupTransition {
	return GroupTransition{
		Phase: v1beta1.CoordinationPhaseIdle, CompositePhase: v1beta1.CompositePhaseSequentialAwaiting,
		CurrentComponent: c, PreviousComponent: previous,
	}
}

// withFinish adds the finish record the decision carries.
func withFinish(decision GroupTransition, c v1beta1.ComponentType, at time.Time) GroupTransition {
	decision.MemberFinished = MemberFinish{Component: c, At: at}
	return decision
}

var complete = GroupTransition{Phase: v1beta1.CoordinationPhaseIdle, CompositePhase: "Idle", Message: "Sequential group complete"}

var sequentialRows = []sequentialRow{
	{
		name:    "a Failed first member blocks the group",
		order:   decoderEngine,
		members: []ComponentObservation{failedMember(v1beta1.DecoderComponent), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    blocked(v1beta1.DecoderComponent, ""),
	},
	{
		name:    "a Failed later member outranks the first member's roll",
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 0, 0), failedMember(v1beta1.EngineComponent)},
		want:    blocked(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	},
	{
		name:    "the first Failed member in the order is named",
		order:   decoderEngine,
		members: []ComponentObservation{failedMember(v1beta1.DecoderComponent), failedMember(v1beta1.EngineComponent)},
		want:    blocked(v1beta1.DecoderComponent, ""),
	},
	{
		name:    "a Failed member outside the order does not block",
		order:   []v1beta1.ComponentType{v1beta1.DecoderComponent},
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 0, 0), failedMember(v1beta1.EngineComponent)},
		want:    rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", ""),
	},
	{
		name:    "an unobserved member of the order is skipped on the way to a Failed one",
		order:   decoderEngine,
		members: []ComponentObservation{failedMember(v1beta1.EngineComponent)},
		want:    blocked(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	},
	{
		name:    "a Failed group keeps the recorded finish of a done member",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{settledOn(v1beta1.DecoderComponent, "rev2"), failedMember(v1beta1.EngineComponent)},
		record:  MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(5 * time.Minute)},
		want:    withFinish(blocked(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(5*time.Minute)),
	},
	{
		name:    "a Failed group drops the record of a member that rolls again",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 0, 0), failedMember(v1beta1.EngineComponent)},
		record:  MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(5 * time.Minute)},
		want:    blocked(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	},
	{
		name:    "the first member's surge is the group's phase",
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 0, 0), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", ""),
	},
	{
		name:    "the first member waiting for Ready pods is the group's phase",
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 4, 2, 1), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseWaiting, "waiting for new-revision pods to be Ready", ""),
	},
	{
		name:    "the first member shifting traffic is the group's phase",
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 4, 2, 2), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseShifting, "shifting traffic; old-revision pods still serving", ""),
	},
	{
		name:    "the first member scaling down is the group's phase",
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 2, 2), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseScalingDown, "scaling down old-revision pods", ""),
	},
	{
		name:    "the next member starts at once when the group has no wait",
		order:   decoderEngine,
		members: []ComponentObservation{restingAt(v1beta1.DecoderComponent, earlier(time.Minute)), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		want:    rolls(v1beta1.EngineComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", v1beta1.DecoderComponent),
	},
	{
		name:    "a member at its staged shape lets the next member roll",
		order:   decoderEngine,
		members: []ComponentObservation{stagedMember(v1beta1.DecoderComponent), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		want:    rolls(v1beta1.EngineComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", v1beta1.DecoderComponent),
	},
	{
		name:             "the next member waits out the time since the previous member's Ready",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{restingAt(v1beta1.DecoderComponent, earlier(4*time.Minute)), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		want:             withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(4*time.Minute)),
		wantMessageParts: []string{"Sequential ", ": 6m0s remaining before engine starts"},
	},
	{
		name:             "a done member without a Ready instant starts the wait now",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{settledOn(v1beta1.DecoderComponent, "rev2"), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		want:             withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, sequentialNow),
		wantMessageParts: []string{"Sequential ", ": 10m0s remaining before engine starts"},
	},
	{
		name:             "the recorded finish measures the wait, not the member's Ready instant",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{restingAt(v1beta1.DecoderComponent, earlier(time.Minute)), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		record:           MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(9 * time.Minute)},
		want:             withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(9*time.Minute)),
		wantMessageParts: []string{"Sequential ", ": 1m0s remaining before engine starts"},
	},
	{
		name:  "a record of an earlier member gives way to the member before the active one",
		wait:  tenMinutes,
		order: decoderEngineRouter,
		members: []ComponentObservation{
			settledOn(v1beta1.DecoderComponent, "rev2"), restingAt(v1beta1.EngineComponent, earlier(3*time.Minute)), rollingTo(v1beta1.RouterComponent, 2, 0, 0),
		},
		record:           MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(9 * time.Minute)},
		want:             withFinish(awaits(v1beta1.RouterComponent, v1beta1.EngineComponent), v1beta1.EngineComponent, earlier(3*time.Minute)),
		wantMessageParts: []string{"Sequential ", ": 7m0s remaining before router starts"},
	},
	{
		name:    "the next member starts when the wait has elapsed",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{settledOn(v1beta1.DecoderComponent, "rev2"), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		record:  MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(11 * time.Minute)},
		want: withFinish(
			rolls(v1beta1.EngineComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", v1beta1.DecoderComponent),
			v1beta1.DecoderComponent, earlier(11*time.Minute)),
	},
	{
		name:    "the next member starts when the wait has elapsed exactly",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{settledOn(v1beta1.DecoderComponent, "rev2"), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		record:  MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(tenMinutes)},
		want: withFinish(
			rolls(v1beta1.EngineComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", v1beta1.DecoderComponent),
			v1beta1.DecoderComponent, earlier(tenMinutes)),
	},
	{
		name:             "the next member holds while the finished member is not Ready within the wait",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{darkened(settledOn(v1beta1.DecoderComponent, "rev2")), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		record:           MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(4 * time.Minute)},
		want:             heldBy(withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(4*time.Minute)), v1beta1.DecoderComponent),
		wantMessageParts: []string{"Sequential ", ": decoder not Ready; 6m0s remaining before engine starts, once decoder is Ready"},
	},
	{
		name:             "the next member holds with no time remaining while the finished member is not Ready at the end of the wait",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{darkened(settledOn(v1beta1.DecoderComponent, "rev2")), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		record:           MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(tenMinutes)},
		want:             heldBy(withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(tenMinutes)), v1beta1.DecoderComponent),
		wantMessageParts: []string{"Sequential ", ": decoder not Ready; engine starts once decoder is Ready"},
	},
	{
		name:             "the next member holds while the finished member is not Ready after the wait",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{darkened(settledOn(v1beta1.DecoderComponent, "rev2")), rollingTo(v1beta1.EngineComponent, 2, 0, 0)},
		record:           MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(11 * time.Minute)},
		want:             heldBy(withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(11*time.Minute)), v1beta1.DecoderComponent),
		wantMessageParts: []string{"Sequential ", ": decoder not Ready; engine starts once decoder is Ready"},
	},
	{
		name:    "the first member starts at once and keeps the record of a done member",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 0, 0), settledOn(v1beta1.EngineComponent, "rev2")},
		record:  MemberFinish{Component: v1beta1.EngineComponent, At: earlier(time.Minute)},
		want: withFinish(rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", ""),
			v1beta1.EngineComponent, earlier(time.Minute)),
	},
	{
		name:    "a record of a member that rolls again is dropped",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{rollingTo(v1beta1.DecoderComponent, 2, 0, 0), settledOn(v1beta1.EngineComponent, "rev2")},
		record:  MemberFinish{Component: v1beta1.DecoderComponent, At: earlier(5 * time.Minute)},
		want:    rolls(v1beta1.DecoderComponent, v1beta1.CoordinationPhaseSurging, "creating new-revision pods", ""),
	},
	{
		name:    "a group with every member done is complete",
		order:   decoderEngine,
		members: []ComponentObservation{restingAt(v1beta1.DecoderComponent, earlier(time.Minute)), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    complete,
	},
	{
		name:    "a complete group keeps the recorded finish of a done member",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{settledOn(v1beta1.DecoderComponent, "rev2"), settledOn(v1beta1.EngineComponent, "rev2")},
		record:  MemberFinish{Component: v1beta1.EngineComponent, At: earlier(time.Minute)},
		want:    withFinish(complete, v1beta1.EngineComponent, earlier(time.Minute)),
	},
	{
		name:    "a complete group drops the record of a member that left the group",
		wait:    tenMinutes,
		order:   decoderEngine,
		members: []ComponentObservation{settledOn(v1beta1.DecoderComponent, "rev2"), settledOn(v1beta1.EngineComponent, "rev2")},
		record:  MemberFinish{Component: v1beta1.RouterComponent, At: earlier(time.Minute)},
		want:    complete,
	},
	{
		name:             "a group with no member observed waits for the first change",
		wait:             tenMinutes,
		order:            decoderEngine,
		want:             GroupTransition{Phase: v1beta1.CoordinationPhaseIdle, CompositePhase: "Idle"},
		wantMessageParts: []string{"Sequential group awaiting first Component spec ", ""},
	},
	{
		name:             "a group waiting for its first change keeps the record of a done later member",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{settledOn(v1beta1.EngineComponent, "rev2")},
		record:           MemberFinish{Component: v1beta1.EngineComponent, At: earlier(time.Minute)},
		want:             withFinish(GroupTransition{Phase: v1beta1.CoordinationPhaseIdle, CompositePhase: "Idle"}, v1beta1.EngineComponent, earlier(time.Minute)),
		wantMessageParts: []string{"Sequential group awaiting first Component spec ", ""},
	},
	{
		name:             "a done member before an unobserved member is between members",
		order:            decoderEngine,
		members:          []ComponentObservation{restingAt(v1beta1.DecoderComponent, earlier(2*time.Minute))},
		want:             awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent),
		wantMessageParts: []string{"Sequential group in ", " window between Components"},
	},
	{
		name:             "the wait between members records the done member's Ready instant",
		wait:             tenMinutes,
		order:            decoderEngine,
		members:          []ComponentObservation{restingAt(v1beta1.DecoderComponent, earlier(2*time.Minute))},
		want:             withFinish(awaits(v1beta1.EngineComponent, v1beta1.DecoderComponent), v1beta1.DecoderComponent, earlier(2*time.Minute)),
		wantMessageParts: []string{"Sequential group in ", " window between Components"},
	},
	{
		name:    "a member at its staged shape counts as done for the group",
		order:   decoderEngine,
		members: []ComponentObservation{stagedMember(v1beta1.DecoderComponent), settledOn(v1beta1.EngineComponent, "rev2")},
		want:    complete,
	},
}

// heldBy names the finished member whose readiness holds the decision.
func heldBy(decision GroupTransition, member v1beta1.ComponentType) GroupTransition {
	decision.MemberNotReady = member
	return decision
}

// messageAround reports whether message is the two parts joined by one
// lower-case word.
func messageAround(parts []string, message string) bool {
	pattern := "^" + regexp.QuoteMeta(parts[0]) + "[a-z]+" + regexp.QuoteMeta(parts[1]) + "$"
	return regexp.MustCompile(pattern).MatchString(message)
}

func TestSequentialTransition(t *testing.T) {
	t.Parallel()
	for _, row := range sequentialRows {
		t.Run(row.name, func(t *testing.T) {
			obs := groupOf(v1beta1.CoordinationPolicySequential, row.members...)
			obs.Group.Components, obs.Group.Order, obs.Group.Soak = row.order, row.order, row.wait
			obs.Now, obs.MemberFinished = sequentialNow, row.record

			got := sequentialTransition(obs)

			if row.wantMessageParts != nil {
				if !messageAround(row.wantMessageParts, got.Message) {
					t.Errorf("message %q, want %q and %q around one word", got.Message, row.wantMessageParts[0], row.wantMessageParts[1])
				}
				got.Message = ""
			}
			if diff := cmp.Diff(row.want, got); diff != "" {
				t.Errorf("decision (-want +got):\n%s", diff)
			}
		})
	}
}

// Group status reports when the ratio prevents another start.

// The group's skew signal, the RatioSkewRejected event and the status field
// surgeHeldByRatio, in every phase of a roll. The replica-side ratio gate
// runs for every start, whatever phase the group reads, so the group
// computes the signal wherever a start may still be asked: while a rolling
// member keeps a pod on an old revision. A group with nothing left to
// start, or at rest, raises none.

// skewPair is the pair the band and the lockstep pace on their own, with no
// batch step: 12 engines beside 8 routers, both SurgeThenDrain under
// maintainRatio at tolerance 20, with the given Instances on version 2 on
// each side and routerFailed router Instances whose surge ended Failed.
func skewPair(enginePromoted, routerPromoted, routerFailed int32) map[v1beta1.ComponentType]batchMemberFixture {
	surge := v1beta1.UpdateStrategySurgeThenDrain
	return map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent: {desired: 12, surge: "10%", strategy: surge, promoted: enginePromoted},
		v1beta1.RouterComponent: {desired: 8, surge: "10%", strategy: surge, promoted: routerPromoted, failed: routerFailed},
	}
}

// skewTransition runs the group machine under policy over the engine and
// the router as the coordination pass observes them from their replicas
// and pods, the group under maintainRatio at tolerance 20 with its
// reference at the members' counts; edit changes the observations before
// the pass.
func skewTransition(t *testing.T, policy v1beta1.CoordinationPolicy, members map[v1beta1.ComponentType]batchMemberFixture, edit func(map[v1beta1.ComponentType]*ComponentObservation)) GroupTransition {
	t.Helper()
	return skewTransitionOver(t, policy, []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent}, members, edit)
}

// skewTransitionOver is skewTransition over the listed members, in the
// group's order.
func skewTransitionOver(t *testing.T, policy v1beta1.CoordinationPolicy, components []v1beta1.ComponentType, members map[v1beta1.ComponentType]batchMemberFixture, edit func(map[v1beta1.ComponentType]*ComponentObservation)) GroupTransition {
	t.Helper()
	group := ResolvedGroup{
		Name: "0", Policy: policy, Components: components,
		Pacing: v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: ptr.To(int32(20))},
	}
	isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20)), components: group.Components, blueGreen: policy == v1beta1.CoordinationPolicyBlueGreen}, members)
	pods := map[v1beta1.ComponentType]map[string]int32{}
	for comp, m := range members {
		pods[comp] = map[string]int32{batchRevision(comp, "old"): m.desired - m.promoted, batchRevision(comp, "target"): m.promoted}
	}
	obs, err := buildGroupObservation(context.Background(), batchClient(t, members), isvc, group, pods)
	if err != nil {
		t.Fatalf("observe the group: %v", err)
	}
	obs.OriginalReplicas = map[v1beta1.ComponentType]int32{}
	byComponent := map[v1beta1.ComponentType]*ComponentObservation{}
	for comp, m := range members {
		co := obs.Components[comp]
		byComponent[comp] = &co
		obs.OriginalReplicas[comp] = m.desired
	}
	if edit != nil {
		edit(byComponent)
	}
	for comp, co := range byComponent {
		obs.Components[comp] = *co
	}
	return ComputeTransition(obs)
}

// TestComputeTransition_SkewSignalFollowsTheRatioGateIntoEveryPhase is the
// operator's story: 12 engines beside 8 routers under maintainRatio at
// tolerance 20, both SurgeThenDrain, 4 engines and 1 router on version 2,
// every new pod Ready and the old pods still serving. The engine runs ahead
// of the router by more than the tolerance, so the ratio gate holds its next
// surge whatever the group reads: ScalingDown under RollingUpdate, Shifting
// under BlueGreen, and Failed beside a router Instance whose surge ended
// Failed. The group's skew signal says so in each of them, naming the
// engine's surge start as the held move, so the event RatioSkewRejected and
// the status field surgeHeldByRatio follow the hold as they do in Surging
// and Waiting.
//
// Cells: coordination/ScalingDown/ratio.lost/before, coordination/Shifting/ratio.lost/before, coordination/Failed/ratio.lost/before
func TestComputeTransition_SkewSignalFollowsTheRatioGateIntoEveryPhase(t *testing.T) {
	t.Parallel()
	rolling, blueGreen := v1beta1.CoordinationPolicyRollingUpdate, v1beta1.CoordinationPolicyBlueGreen
	cases := []struct {
		name    string
		policy  v1beta1.CoordinationPolicy
		members map[v1beta1.ComponentType]batchMemberFixture
		phase   v1beta1.CoordinationPhase
	}{
		{"between-two-steps-under-rollingupdate", rolling, skewPair(4, 1, 0), v1beta1.CoordinationPhaseScalingDown},
		{"between-two-steps-under-bluegreen", blueGreen, skewPair(4, 1, 0), v1beta1.CoordinationPhaseShifting},
		{"beside-a-failed-router-under-rollingupdate", rolling, skewPair(4, 1, 1), v1beta1.CoordinationPhaseFailed},
		{"beside-a-failed-router-under-bluegreen", blueGreen, skewPair(4, 1, 1), v1beta1.CoordinationPhaseFailed},
	}
	engineHeld := []HeldStart{{Component: v1beta1.EngineComponent, Strategy: workloadtypes.UpdateStrategySurgeThenDrain}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := batchService(batchGroupFixture{tolerance: ptr.To(int32(20)), components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent}, blueGreen: tc.policy == blueGreen}, tc.members)
			allowed, gate, reason := batchGate(t, isvc, batchClient(t, tc.members), v1beta1.EngineComponent, workloadtypes.UpdateStrategySurgeThenDrain, 0)
			if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "outpace") {
				t.Fatalf("the gate answers allowed=%v gate=%q reason=%q, want the engine held by the lockstep", allowed, gate, reason)
			}
			tr := skewTransition(t, tc.policy, tc.members, nil)
			if tr.Phase != tc.phase {
				t.Fatalf("phase %s, want %s", tr.Phase, tc.phase)
			}
			if !tr.RatioSkewRejected {
				t.Errorf("the group reads %s with the engine held by the ratio gate and raises no skew signal; RatioSkewRejected and surgeHeldByRatio would not be recorded", tr.Phase)
			}
			if !slices.Equal(tr.RatioHeldStarts, engineHeld) {
				t.Errorf("the group names %v as held in %s, want the engine's surge start alone", tr.RatioHeldStarts, tr.Phase)
			}
		})
	}
}

// TestComputeTransition_NoSkewSignalWhereNoStartCanBeAsked holds the signal
// to the starts the gate can still be asked for. In Surging a level pair at
// the start of the roll raises none; in Waiting the same lead raises it
// while a router's new pod is not yet Ready. Where no start can be asked it
// is never raised: a RollingUpdate group reading Shifting with every pod of
// both members on version 2 and nothing converged yet, the same picture
// under BlueGreen reading ScalingDown, a group at rest on a partition
// (Staged), an Idle group, and a paused one. The held starts the signal
// names are empty exactly when it is not raised.
//
// Cells: coordination/Surging/ratio.met/before, coordination/Waiting/ratio.lost/before, coordination/Shifting/ratio.met/before, coordination/ScalingDown/ratio.met/before
func TestComputeTransition_NoSkewSignalWhereNoStartCanBeAsked(t *testing.T) {
	t.Parallel()
	rolling, blueGreen := v1beta1.CoordinationPolicyRollingUpdate, v1beta1.CoordinationPolicyBlueGreen
	routerNewPodNotReady := func(m map[v1beta1.ComponentType]*ComponentObservation) {
		m[v1beta1.RouterComponent].NewRevisionReadyPods--
	}
	allOnVersionTwo := func(m map[v1beta1.ComponentType]*ComponentObservation) {
		for _, co := range m {
			co.NewRevisionPods, co.NewRevisionReadyPods = co.TotalPods, co.TotalPods
		}
	}
	staged := func(m map[v1beta1.ComponentType]*ComponentObservation) {
		for _, co := range m {
			co.Partition, co.AtDesiredShape = 1, true
		}
	}
	cases := []struct {
		name   string
		policy v1beta1.CoordinationPolicy
		edit   func(map[v1beta1.ComponentType]*ComponentObservation)
		phase  v1beta1.CoordinationPhase
		skew   bool
	}{
		{"surging-level-pair-no-skew", rolling, nil, v1beta1.CoordinationPhaseSurging, false},
		{"waiting-engine-ahead-skew", rolling, routerNewPodNotReady, v1beta1.CoordinationPhaseWaiting, true},
		{"shifting-nothing-left-to-start", rolling, allOnVersionTwo, v1beta1.CoordinationPhaseShifting, false},
		{"scalingdown-nothing-left-to-start-under-bluegreen", blueGreen, allOnVersionTwo, v1beta1.CoordinationPhaseScalingDown, false},
		{"staged-under-rollingupdate", rolling, staged, v1beta1.CoordinationPhaseStaged, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			members := skewPair(4, 1, 0)
			if tc.phase == v1beta1.CoordinationPhaseSurging {
				members = skewPair(0, 0, 0)
			}
			tr := skewTransition(t, tc.policy, members, tc.edit)
			if tr.Phase != tc.phase {
				t.Fatalf("phase %s, want %s", tr.Phase, tc.phase)
			}
			if tr.RatioSkewRejected != tc.skew {
				t.Errorf("RatioSkewRejected=%v in %s, want %v", tr.RatioSkewRejected, tr.Phase, tc.skew)
			}
			if (len(tr.RatioHeldStarts) > 0) != tr.RatioSkewRejected {
				t.Errorf("held starts %v beside RatioSkewRejected=%v in %s; the signal names a held start exactly when it is raised", tr.RatioHeldStarts, tr.RatioSkewRejected, tr.Phase)
			}
		})
	}
	t.Run("idle-and-paused-raise-none", func(t *testing.T) {
		members := map[v1beta1.ComponentType]batchMemberFixture{
			v1beta1.EngineComponent: {desired: 12, surge: "10%", strategy: v1beta1.UpdateStrategySurgeThenDrain, promoted: 12},
			v1beta1.RouterComponent: {desired: 8, surge: "10%", strategy: v1beta1.UpdateStrategySurgeThenDrain, promoted: 8},
		}
		settled := func(m map[v1beta1.ComponentType]*ComponentObservation) {
			for _, co := range m {
				co.RolloutInFlight, co.AtDesiredShape = false, true
			}
		}
		if tr := skewTransition(t, rolling, members, settled); tr.Phase != v1beta1.CoordinationPhaseIdle || tr.RatioSkewRejected || len(tr.RatioHeldStarts) > 0 {
			t.Errorf("settled pair reads %s with RatioSkewRejected=%v held=%v, want Idle and no signal", tr.Phase, tr.RatioSkewRejected, tr.RatioHeldStarts)
		}
		obs := GroupObservation{PausedGlobal: true, Group: ResolvedGroup{Name: "0", Policy: rolling}}
		if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhasePaused || tr.RatioSkewRejected || len(tr.RatioHeldStarts) > 0 {
			t.Errorf("paused group reads %s with RatioSkewRejected=%v held=%v, want Paused and no signal", tr.Phase, tr.RatioSkewRejected, tr.RatioHeldStarts)
		}
	})
}

// The reported ratio counts serving instances during a surge.

// The group's skew signal, the RatioSkewRejected event and its counter, on
// an engine of gangs rolled under SurgeThenDrain beside a decoder, in one
// rollingUpdate group that keeps their ratio within 20 percent. A gang's
// replacement is a row of its own beside its source until the old gang
// leaves, so the replica publishes 5 rows for 4 gangs and, once the
// replacement serves, counts 5 serving. The signal reads the fleet in
// Instances, as the replica-side gate does: the step it proposes for a
// member is a share of the Instance count the spec asks for, and a
// replacement gang serving beside its source counts once with that source.
// A gang surge alone therefore raises no signal; a real skew still does.

// skewGroup is the group of the engine and the decoder under maintainRatio
// at tolerance 20 that names no budget, so the proposed step is the default
// quarter.
func skewGroup() ResolvedGroup {
	tol := int32(20)
	return ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicyRollingUpdate,
		Pacing:     v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced, RatioTolerancePercent: &tol},
	}
}

// observeMember reads a member the way the coordination pass reads it: the
// observation built from the replica's status, with the spec's count beside
// it. The pod counts per revision only feed TotalPods, which the signal does
// not read, so one pod per row on the current revision stands in for them.
func observeMember(ir *v1beta1.InferenceReplica) ComponentObservation {
	pods := map[string]int32{ir.Status.CurrentRevision: ir.Status.Replicas}
	co := buildComponentObservation(&ir.Status, ir.Spec.Component, pods, 0)
	co.SpecReplicas = specReplicasOf(ir)
	return co
}

// skewSignal runs the group machine over the two members with the anchor at
// 4:4 and reports the phase and whether the pass would raise the signal.
func skewSignal(engine, decoder *v1beta1.InferenceReplica) GroupTransition {
	return ComputeTransition(GroupObservation{
		Group: skewGroup(),
		Components: map[v1beta1.ComponentType]ComponentObservation{
			v1beta1.EngineComponent:  observeMember(engine),
			v1beta1.DecoderComponent: observeMember(decoder),
		},
		OriginalReplicas: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 4},
	})
}

// replacementGangsServing marks every open pair's replacement gang as
// serving beside its source, the moment before the old gang leaves, and
// counts it the way the replica does.
func replacementGangsServing(ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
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

// sourceGangsLeaving takes every open pair's source gang out of rotation, the
// window after the replacement took over and before it is promoted in the
// source's place.
func sourceGangsLeaving(ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		if row.Operation == nil || row.Operation.Step != workloadtypes.UpdateStepSurge {
			continue
		}
		row.ServingPodCount, row.AvailablePodCount = 0, 0
		ir.Status.ServingReplicas--
	}
	return ir
}

// singlePodDecoder is a decoder of four single-pod Instances with promoted
// of them already on the new version.
func singlePodDecoder(promoted int32) *v1beta1.InferenceReplica {
	return batchReplica(v1beta1.DecoderComponent, batchMemberFixture{desired: 4, strategy: v1beta1.UpdateStrategySurgeThenDrain, promoted: promoted})
}

// TestComputeTransition_AReplacementGangServingBesideItsSourceRaisesNoSkew
// is the operator's story: 4 engine gangs of one leader and one worker
// beside 4 decoders, in a group that keeps their ratio within 20 percent.
// Version 2 is pushed under SurgeThenDrain. The first gang's replacement is
// built as a row of its own and comes up serving beside its source, so the
// replica publishes 5 rows and counts 5 serving for 4 gangs, and the decoder
// has not moved yet. The fleet still serves 4 gangs beside 4 decoders, so the
// group records no skew: the replacement and its source are one Instance,
// and the step the signal proposes is a quarter of the 4 gangs the spec asks
// for, not of the 5 rows. Once the old gang leaves rotation and before the
// replacement is promoted in its place, the engine serves 4 again and the
// answer is the same.
//
// Cells: coordination/Surging/ratio.met/before
func TestComputeTransition_AReplacementGangServingBesideItsSourceRaisesNoSkew(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		engine *v1beta1.InferenceReplica
	}{
		{name: "replacement-gang-serving-beside-its-source-5-rows", engine: replacementGangsServing(gangRollReplica(gangRollFixture{desired: 4, open: 1}))},
		{name: "replacement-gang-not-yet-serving-5-rows", engine: gangRollReplica(gangRollFixture{desired: 4, open: 1})},
		{name: "source-gang-left-replacement-not-yet-promoted-5-rows", engine: sourceGangsLeaving(replacementGangsServing(gangRollReplica(gangRollFixture{desired: 4, open: 1})))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := skewSignal(tc.engine, singlePodDecoder(0))
			if tr.Phase != v1beta1.CoordinationPhaseSurging {
				t.Fatalf("phase %s, want Surging: the first pair is open and nothing is promoted yet", tr.Phase)
			}
			if tr.RatioSkewRejected {
				t.Errorf("the pass would raise RatioSkewRejected on 4 gangs serving beside 4 decoders; a gang surge alone is no skew (engine rows %d, serving %d)",
					tc.engine.Status.Replicas, tc.engine.Status.ServingReplicas)
			}
		})
	}
}

// TestComputeTransition_ARealSkewWithoutAGangSurgeStillRaisesTheSignal keeps
// the signal where it belongs, on the same 4 gangs beside 4 decoders with no
// gang surge open. With 2 gangs already on version 2 and no decoder moved,
// the engine runs ahead of the decoder by half its count, past the tolerance
// of a fifth, and the signal says so. With one gang's pods down and no surge
// open, 3 gangs serve beside 4 decoders, and the decoder's next step would
// widen the gap to 3:5, so the signal says so as well.
//
// Cells: coordination/Surging/ratio.lost/before
func TestComputeTransition_ARealSkewWithoutAGangSurgeStillRaisesTheSignal(t *testing.T) {
	t.Parallel()
	gangDown := gangRollReplica(gangRollFixture{desired: 4})
	gangDown.Status.InstanceStatuses[0].ServingPodCount, gangDown.Status.InstanceStatuses[0].AvailablePodCount = 0, 0
	gangDown.Status.ServingReplicas--
	cases := []struct {
		name   string
		engine *v1beta1.InferenceReplica
	}{
		{name: "two-gangs-on-the-new-version-ahead-of-the-decoder", engine: gangRollReplica(gangRollFixture{desired: 4, promoted: 2})},
		{name: "one-gang-down-the-decoder-step-would-widen-the-gap", engine: gangDown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := skewSignal(tc.engine, singlePodDecoder(0))
			if tr.Phase != v1beta1.CoordinationPhaseSurging {
				t.Fatalf("phase %s, want Surging: the decoder has no Instance on the new version", tr.Phase)
			}
			if !tr.RatioSkewRejected {
				t.Errorf("the pass would raise no RatioSkewRejected; the skew is real (engine rows %d, serving %d, on the new version %d)",
					tc.engine.Status.Replicas, tc.engine.Status.ServingReplicas, tc.engine.Status.UpdatedReplicas)
			}
		})
	}
}

// A member with no remaining starts cannot be waiting to start.

// The group's skew signal names a member only while the ratio gate may still
// be asked about a start of it. A member that keeps its template, one whose
// movable Instances are all on the target and one resting at its partition
// have no next start, so a change of one member alone, or the tail of a roll
// one side finished first, writes no surgeHeldByRatio and records no
// RatioSkewRejected.

// prefillDecodeSurge is the reference pair the band and the lockstep pace
// on their own: 12 prefill beside 8 decode, both SurgeThenDrain at maxSurge
// 10 percent under maintainRatio at tolerance 20, with the given Instances
// on version 2 on each side.
func prefillDecodeSurge(enginePromoted, decoderPromoted int32) map[v1beta1.ComponentType]batchMemberFixture {
	surge := v1beta1.UpdateStrategySurgeThenDrain
	return map[v1beta1.ComponentType]batchMemberFixture{
		v1beta1.EngineComponent:  {desired: 12, surge: "10%", strategy: surge, promoted: enginePromoted},
		v1beta1.DecoderComponent: {desired: 8, surge: "10%", strategy: surge, promoted: decoderPromoted},
	}
}

// withRouter adds 4 routers, SurgeThenDrain at maxSurge 10 percent, with
// the given Instances on version 2.
func withRouter(members map[v1beta1.ComponentType]batchMemberFixture, promoted int32) map[v1beta1.ComponentType]batchMemberFixture {
	members[v1beta1.RouterComponent] = batchMemberFixture{desired: 4, surge: "10%", strategy: v1beta1.UpdateStrategySurgeThenDrain, promoted: promoted}
	return members
}

// standing marks the named members as keeping their template, the way the
// pass observes a member whose replica rests: no roll in flight and every
// Instance on the one revision it runs and serving.
func standing(comps ...v1beta1.ComponentType) func(map[v1beta1.ComponentType]*ComponentObservation) {
	return func(m map[v1beta1.ComponentType]*ComponentObservation) {
		for _, c := range comps {
			co := m[c]
			co.RolloutInFlight, co.AtDesiredShape = false, true
			co.NewRevisionPods, co.NewRevisionReadyPods, co.ServingPods = co.TotalPods, co.TotalPods, co.TotalPods
		}
	}
}

// standingScaledUp marks the engine as keeping its template with a scale-up
// of two Instances pending: 14 asked for, 12 on the one revision it runs.
func standingScaledUp(m map[v1beta1.ComponentType]*ComponentObservation) {
	standing(v1beta1.EngineComponent)(m)
	m[v1beta1.EngineComponent].SpecReplicas = 14
}

// restingAtPartition marks the engine as resting at a partition of four:
// eight Instances on version 2, the four the partition holds on version 1,
// the replica's current revision still version 1.
func restingAtPartition(m map[v1beta1.ComponentType]*ComponentObservation) {
	m[v1beta1.EngineComponent].Partition, m[v1beta1.EngineComponent].AtDesiredShape = 4, true
}

// TestComputeTransition_AMemberWithNoStartLeftIsNeverNamedHeld is the
// operator's story: 12 prefill beside 8 decode under maintainRatio at
// tolerance 20, both SurgeThenDrain, and the decode image alone is pushed.
// The prefill side keeps its template, so its progress reads 12 of 12 and
// the lockstep would hold its next surge start against a decoder at 0 of 8,
// a start no replica will ever ask for. The group names no held start and
// the service writes no surgeHeldByRatio, whichever member stands and under
// either policy; the same holds for a side that finished while its peer
// trails, for one resting at its partition and for a standing side with a
// scale-up pending. A member with a start left that runs ahead is still
// named.
//
// Cells: coordination/Surging/ratio.met/before, coordination/ScalingDown/ratio.met/before, coordination/Shifting/ratio.met/before, coordination/Surging/ratio.lost/before
func TestComputeTransition_AMemberWithNoStartLeftIsNeverNamedHeld(t *testing.T) {
	t.Parallel()
	rolling, blueGreen := v1beta1.CoordinationPolicyRollingUpdate, v1beta1.CoordinationPolicyBlueGreen
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	pair := []v1beta1.ComponentType{eng, dec}
	trio := []v1beta1.ComponentType{eng, dec, rtr}
	engineSurge := []HeldStart{{Component: eng, Strategy: workloadtypes.UpdateStrategySurgeThenDrain}}
	cases := []struct {
		name       string
		policy     v1beta1.CoordinationPolicy
		components []v1beta1.ComponentType
		members    map[v1beta1.ComponentType]batchMemberFixture
		edit       func(map[v1beta1.ComponentType]*ComponentObservation)
		phase      v1beta1.CoordinationPhase
		held       []HeldStart
	}{
		{"decoder-changes-alone-under-rollingupdate", rolling, pair, prefillDecodeSurge(12, 0), standing(eng), v1beta1.CoordinationPhaseSurging, nil},
		{"decoder-changes-alone-under-bluegreen", blueGreen, pair, prefillDecodeSurge(12, 0), standing(eng), v1beta1.CoordinationPhaseSurging, nil},
		{"engine-changes-alone-the-decoder-standing", rolling, pair, prefillDecodeSurge(0, 8), standing(dec), v1beta1.CoordinationPhaseSurging, nil},
		{"engine-standing-with-a-scale-up-pending", rolling, pair, prefillDecodeSurge(12, 0), standingScaledUp, v1beta1.CoordinationPhaseSurging, nil},
		{"router-changes-alone-in-a-three-member-group", rolling, trio, withRouter(prefillDecodeSurge(12, 8), 0), standing(eng, dec), v1beta1.CoordinationPhaseSurging, nil},
		{"engine-finished-while-the-decoder-trails-under-rollingupdate", rolling, pair, prefillDecodeSurge(12, 1), nil, v1beta1.CoordinationPhaseScalingDown, nil},
		{"engine-finished-while-the-decoder-trails-under-bluegreen", blueGreen, pair, prefillDecodeSurge(12, 1), nil, v1beta1.CoordinationPhaseShifting, nil},
		{"engine-resting-at-its-partition-beside-the-trailing-decoder", rolling, pair, prefillDecodeSurge(8, 1), restingAtPartition, v1beta1.CoordinationPhaseScalingDown, nil},
		{"engine-ahead-with-starts-left-is-named", rolling, pair, prefillDecodeSurge(4, 0), nil, v1beta1.CoordinationPhaseSurging, engineSurge},
		{"a-standing-router-hides-no-lead-of-the-pair", rolling, trio, withRouter(prefillDecodeSurge(4, 0), 4), standing(rtr), v1beta1.CoordinationPhaseSurging, engineSurge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := skewTransitionOver(t, tc.policy, tc.components, tc.members, tc.edit)
			if tr.Phase != tc.phase {
				t.Fatalf("phase %s, want %s", tr.Phase, tc.phase)
			}
			if tr.RatioSkewRejected != (len(tc.held) > 0) {
				t.Errorf("RatioSkewRejected=%v in %s, want %v: the signal names a member only while a start of it may still be asked", tr.RatioSkewRejected, tr.Phase, len(tc.held) > 0)
			}
			if !slices.Equal(tr.RatioHeldStarts, tc.held) {
				t.Errorf("held starts %v in %s, want %v", tr.RatioHeldStarts, tr.Phase, tc.held)
			}
		})
	}
}

// An observation records whether a member has instances left to update.

// TestComponentObservation_StartsRemain reads the one rule the signal
// applies per member: a roll in flight with an Instance beyond the partition
// not yet on the target.
func TestComponentObservation_StartsRemain(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		obs  ComponentObservation
		want bool
	}{
		{"keeps its template", ComponentObservation{SpecReplicas: 12, NewRevisionPods: 12}, false},
		{"rolling with Instances left", ComponentObservation{RolloutInFlight: true, SpecReplicas: 12, NewRevisionPods: 4}, true},
		{"rolling with every Instance on the target", ComponentObservation{RolloutInFlight: true, SpecReplicas: 12, NewRevisionPods: 12}, false},
		{"resting at its partition", ComponentObservation{RolloutInFlight: true, SpecReplicas: 12, Partition: 4, NewRevisionPods: 8}, false},
		{"one movable Instance left under a partition", ComponentObservation{RolloutInFlight: true, SpecReplicas: 12, Partition: 4, NewRevisionPods: 7}, true},
		{"spec not yet observed, rows count", ComponentObservation{RolloutInFlight: true, DesiredReplicas: 3, NewRevisionPods: 2}, true},
		{"scaled below its promoted count", ComponentObservation{RolloutInFlight: true, SpecReplicas: 6, NewRevisionPods: 7}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.obs.startsRemain(); got != tc.want {
				t.Errorf("startsRemain=%v, want %v", got, tc.want)
			}
		})
	}
}
