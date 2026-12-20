package engine

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/defrag"
	"sigs.k8s.io/ome/pkg/alfred/policy/nodehealth"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

var testNow = testutil.ReferenceTime

func TestMaintenancePriorityAndCooldowns(t *testing.T) {
	b := scenario().WithNode("node4", "h100", 8).
		WithInstance("prod/c", v1beta1.EngineComponent, constants.RawDeployment, "node4", 2)
	m := cand("prod/b", "node3")
	m.Reason = policy.ReasonNodeMaintenance
	m.Score = -100
	h := health("prod/c", "node4")
	h.Score = -1000
	got := admit(t, &Arbiter{}, b.Build(), config.Default(), cand("prod/a", "node1"), m, h)
	if len(got) != 3 || got[0].Candidate.Reason != policy.ReasonNodeUnhealthy ||
		got[1].Candidate.Reason != policy.ReasonNodeMaintenance || got[2].Candidate.Reason != policy.ReasonFragmentation {
		t.Fatalf("priority must be health, planned maintenance, defrag: %+v", got)
	}
	for _, placement := range []bool{false, true} {
		t.Run(fmt.Sprintf("placement=%t", placement), func(t *testing.T) {
			snap := scenario().Build()
			w := snap.Workloads[m.Workload]
			last := testNow.Add(-6 * time.Minute)
			want := RejectCooldown
			if placement {
				w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].StartTime = &last
				want = RejectPlacementCooldown
			} else {
				w.LastMigration = &last
			}
			cfg := config.Default()
			cfg.PerWorkloadCooldownMinutes = 30
			cfg.RecentPlacementCooldownMinutes = 30
			got := admit(t, &Arbiter{}, snap, cfg, m)
			if len(got) != 1 || got[0].Admitted || got[0].Reason != want || got[0].CooldownOverridden {
				t.Fatalf("maintenance must not use health floor: %+v", got)
			}
		})
	}
}

func TestArbiterRejectsUnavailableTargetsFromUntrustedHints(t *testing.T) {
	for _, state := range []string{"unhealthy", "unknown", "suspect", "maintenance", "cordoned", "scale-down"} {
		t.Run(state, func(t *testing.T) {
			snap := scenario().Build()
			node := snap.Nodes["node2"]
			switch state {
			case "unhealthy":
				node.Health.State = snapshot.NodeHealthUnhealthy
			case "unknown":
				node.Health.State = snapshot.NodeHealthUnknown
			case "suspect":
				node.Health.State = snapshot.NodeHealthSuspect
			case "maintenance":
				node.Maintenance.Requested = true
			case "cordoned":
				node.Cordoned = true
			case "scale-down":
				node.ScaleDownMarked = true
			}
			for _, reason := range []string{policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance, policy.ReasonFragmentation} {
				for _, exhaustive := range []bool{false, true} {
					c := cand("prod/a", "node1")
					c.Reason = reason
					if exhaustive {
						c.HintTargetNodes = []string{"node3"}
						c.PlacementTargetNodes = []string{"node2"}
					}
					got := admit(t, &Arbiter{}, snap, config.Default(), c)
					if len(got) != 1 || got[0].Admitted || got[0].Reason != RejectTargetUnavailable {
						t.Fatalf("%s policy hint admitted unavailable %s target: %+v", reason, state, got)
					}
				}
			}
			got := admit(t, &Arbiter{}, snap, config.Default(), cand("prod/a", "node1", "node2", "node3"))
			if len(got) != 1 || !got[0].Admitted || got[0].Target != "node3" {
				t.Fatalf("unavailable first hint hid feasible alternate: %+v", got)
			}
		})
	}
}

func TestPlannedMaintenanceRetainsGlobalBudgetsAndNodeCooldown(t *testing.T) {
	m := cand("prod/a", "node1")
	m.Reason = policy.ReasonNodeMaintenance
	for _, gate := range []string{RejectHourlyCap, RejectInFlightCap, RejectNodeCooldown} {
		t.Run(gate, func(t *testing.T) {
			cfg := config.Default()
			ledger := NewLedger()
			switch gate {
			case RejectHourlyCap:
				cfg.MaxMigrationsPerHour = 0
			case RejectInFlightCap:
				cfg.MaxInFlightMigrations = 0
			case RejectNodeCooldown:
				ledger.RecordDispatch(DispatchRecord{Workload: types.NamespacedName{Namespace: "prod", Name: "earlier"},
					FromNode: "previous", Target: "node1", GPUs: 1, At: testNow.Add(-time.Minute)})
			}
			d := admit(t, &Arbiter{Ledger: ledger}, scenario().Build(), cfg, m)[0]
			if d.Admitted || d.Reason != gate || d.CooldownOverridden {
				t.Fatalf("maintenance bypassed %s: %+v", gate, d)
			}
		})
	}
}

// scenario: prod/a (2 GPUs) on node1, prod/b (2 GPUs) on node3, node2 empty.
func scenario() *testutil.SnapshotBuilder {
	return testutil.NewSnapshot().
		WithNode("node1", "h100", 8).
		WithNode("node2", "h100", 8).
		WithNode("node3", "h100", 8).
		WithInstance("prod/a", v1beta1.EngineComponent, constants.RawDeployment, "node1", 2).
		WithInstance("prod/b", v1beta1.EngineComponent, constants.RawDeployment, "node3", 2)
}

// cand is an executable surge-shaped defrag candidate for a scenario
// workload ("namespace/name"). Hints default to node2.
func cand(workload, from string, hints ...string) policy.Candidate {
	if len(hints) == 0 {
		hints = []string{"node2"}
	}
	parts := strings.SplitN(workload, "/", 2)
	if len(parts) != 2 {
		panic("workload must be namespace/name: " + workload)
	}
	nn := types.NamespacedName{Namespace: parts[0], Name: parts[1]}
	return policy.Candidate{
		Policy:          "defragmentation",
		Workload:        nn,
		Component:       v1beta1.EngineComponent,
		Instance:        0,
		Mode:            constants.RawDeployment,
		Reason:          policy.ReasonFragmentation,
		FromNode:        from,
		HintTargetNodes: hints,
		Executable:      true,
		SurgeShaped:     true,
		FootprintGPUs:   2,
		Score:           0.2,
	}
}

func health(workload, from string, hints ...string) policy.Candidate {
	c := cand(workload, from, hints...)
	c.Policy = "nodehealth"
	c.Reason = policy.ReasonNodeUnhealthy
	c.Score = 0.1 // deliberately below the defrag scores in tests
	return c
}

func nodeHealthScenario() *snapshot.ClusterSnapshot {
	return testutil.NewSnapshot().
		WithNode("bad", "h100", 8, testutil.NodeUnhealthy()).
		WithNode("target", "h100", 8).
		WithInstance("prod/model", v1beta1.EngineComponent, constants.OMENative, "bad", 1).
		Build()
}

func actualHealthCandidate(t *testing.T, snap *snapshot.ClusterSnapshot, cfg *config.Config) policy.Candidate {
	t.Helper()
	for _, candidate := range (&nodehealth.Policy{}).Evaluate(snap, cfg) {
		if candidate.Remediation == nil && candidate.Reason == policy.ReasonNodeUnhealthy {
			if !candidate.Executable {
				t.Fatalf("actual node-health candidate is advisory: %+v", candidate)
			}
			return candidate
		}
	}
	t.Fatal("actual node-health policy produced no workload candidate")
	return policy.Candidate{}
}

func admit(t *testing.T, a *Arbiter, snap *snapshot.ClusterSnapshot, cfg *config.Config, cands ...policy.Candidate) []Decision {
	t.Helper()
	if a.Ledger == nil {
		a.Ledger = NewLedger()
	}
	return a.Admit(snap, cands, cfg, testNow)
}

func decisionFor(t *testing.T, decisions []Decision, workload string) Decision {
	t.Helper()
	for _, d := range decisions {
		if d.Candidate.Workload.String() == workload {
			return d
		}
	}
	t.Fatalf("no decision for %s in %+v", workload, decisions)
	return Decision{}
}

func TestAdmitHappyPathAndAdvisoryBypass(t *testing.T) {
	advisory := cand("prod/b", "node3")
	advisory.Executable = false
	advisory.AdvisoryReason = "RawDeploymentMigrationUnsupported"
	advisory.FootprintGPUs = 8 // advisory metadata must never reserve this

	decisions := admit(t, &Arbiter{}, scenario().Build(), config.Default(),
		advisory, cand("prod/a", "node1"))

	if len(decisions) != 1 {
		t.Fatalf("advisories must not be arbitrated: %+v", decisions)
	}
	d := decisions[0]
	if !d.Admitted || d.Reason != "" || d.Target != "node2" || d.CooldownOverridden {
		t.Fatalf("Raw advisory must not enter arbitration or claim node2: %+v", d)
	}
}

func TestFourTargetOMENativeSurgePreservesPlacementProof(t *testing.T) {
	b := testutil.NewSnapshot()
	for i := 1; i <= 4; i++ {
		b.WithNode(fmt.Sprintf("source%d", i), "h100", 8)
		b.WithNode(fmt.Sprintf("target%d", i), "h100", 8)
		b.WithNode(fmt.Sprintf("blocker-source%d", i), "h100", 8)
		b.WithOtherOccupant(fmt.Sprintf("target%d", i), 7)
		b.WithInstance(fmt.Sprintf("prod/blocker-%d", i), v1beta1.EngineComponent,
			constants.RawDeployment, fmt.Sprintf("blocker-source%d", i), 1)
	}
	b.WithMultiPodInstance("prod/wide", v1beta1.EngineComponent, constants.OMENative, 1,
		"source1", "source2", "source3", "source4")
	snap := b.Build()
	cfg := config.Default()
	*cfg.Policies.Defragmentation.FragmentationThreshold = 0.01
	cfg.Policies.Defragmentation.Aggressiveness = config.AggressivenessAggressive

	var p defrag.Policy
	var wide policy.Candidate
	for _, c := range p.Evaluate(snap, cfg) {
		if c.Executable && c.Workload.String() == "prod/wide" {
			wide = c
			break
		}
	}
	if wide.Workload.Name == "" {
		t.Fatal("defrag policy did not emit the wide OMENative candidate")
	}
	wantHints := []string{"target1", "target2", "target3"}
	if len(wide.HintTargetNodes) != len(wantHints) {
		t.Fatalf("operator hints = %v, want %v", wide.HintTargetNodes, wantHints)
	}
	for i := range wantHints {
		if wide.HintTargetNodes[i] != wantHints[i] {
			t.Fatalf("operator hints = %v, want %v", wide.HintTargetNodes, wantHints)
		}
	}
	wantPlacementTargets := []string{"target1", "target2", "target3", "target4"}
	if len(wide.PlacementTargetNodes) < len(wantPlacementTargets) {
		t.Fatalf("placement targets = %v, want at least %v", wide.PlacementTargetNodes, wantPlacementTargets)
	}
	for i := range wantPlacementTargets {
		if wide.PlacementTargetNodes[i] != wantPlacementTargets[i] {
			t.Fatalf("placement targets = %v, want prefix %v", wide.PlacementTargetNodes, wantPlacementTargets)
		}
	}
	for _, target := range append(append([]string(nil), wide.HintTargetNodes...), wide.PlacementTargetNodes...) {
		if strings.HasPrefix(target, "source") {
			t.Fatalf("source node leaked into target lists: %+v", wide)
		}
	}

	wide.Score = 10 // keep the proof-producing candidate first in arbitration
	candidates := []policy.Candidate{wide}
	for i := 1; i <= 4; i++ {
		blocker := cand(fmt.Sprintf("prod/blocker-%d", i), fmt.Sprintf("blocker-source%d", i), fmt.Sprintf("target%d", i))
		blocker.Score = 0.01
		candidates = append(candidates, blocker)
	}
	decisions := admit(t, &Arbiter{}, snap, cfg, candidates...)
	wideDecision := decisionFor(t, decisions, "prod/wide")
	if !wideDecision.Admitted || wideDecision.Target != "target1" {
		t.Fatalf("four-target placement proof must be admitted: %+v", wideDecision)
	}
	for i := 1; i <= 4; i++ {
		d := decisionFor(t, decisions, fmt.Sprintf("prod/blocker-%d", i))
		if d.Admitted || d.Reason != RejectTargetNodeBusy {
			t.Fatalf("target%d must be claimed by the wide surge: %+v", i, d)
		}
	}
}

func TestDefragReroutesUsingPlacementAlternatives(t *testing.T) {
	b := testutil.NewSnapshot().
		WithNode("source", "h100", 8).
		WithNode("target1", "h100", 8).
		WithNode("target2", "h100", 8).
		WithNode("blocker-source", "h100", 8).
		WithInstance("prod/mover", v1beta1.EngineComponent, constants.OMENative, "source", 1).
		WithInstance("prod/blocker", v1beta1.EngineComponent, constants.RawDeployment, "blocker-source", 1)
	b.WithOtherOccupant("target1", 7)
	b.WithOtherOccupant("target2", 7)
	snap := b.Build()
	cfg := config.Default()
	*cfg.Policies.Defragmentation.FragmentationThreshold = 0.01
	cfg.Policies.Defragmentation.Aggressiveness = config.AggressivenessAggressive

	var p defrag.Policy
	var mover policy.Candidate
	for _, c := range p.Evaluate(snap, cfg) {
		if c.Executable && c.Workload.String() == "prod/mover" {
			mover = c
			break
		}
	}
	if mover.Workload.Name == "" {
		t.Fatal("defrag policy did not emit the mover candidate")
	}
	if len(mover.PlacementTargetNodes) < 2 || mover.PlacementTargetNodes[0] != "target1" || mover.PlacementTargetNodes[1] != "target2" {
		t.Fatalf("placement alternatives = %v, want target1 then target2", mover.PlacementTargetNodes)
	}

	blocker := cand("prod/blocker", "blocker-source", "target1")
	blocker.Score = mover.Score + 1
	decisions := admit(t, &Arbiter{}, snap, cfg, mover, blocker)
	if d := decisionFor(t, decisions, "prod/blocker"); !d.Admitted || d.Target != "target1" {
		t.Fatalf("higher-priority move must consume target1: %+v", d)
	}
	if d := decisionFor(t, decisions, "prod/mover"); !d.Admitted || d.Target != "target2" {
		t.Fatalf("defrag must reroute to its second placement alternative: %+v", d)
	}
}

func TestHealthPreemptsDefragOnSameWorkload(t *testing.T) {
	defrag := cand("prod/a", "node1")
	defrag.Score = 5.0 // even a much better defrag score must lose

	decisions := admit(t, &Arbiter{}, scenario().Build(), config.Default(),
		defrag, health("prod/a", "node1"))

	if decisions[0].Candidate.Reason != policy.ReasonNodeUnhealthy || !decisions[0].Admitted {
		t.Fatalf("health must be arbitrated first and admitted: %+v", decisions)
	}
	if decisions[1].Admitted || decisions[1].Reason != RejectWorkloadBusy {
		t.Fatalf("defrag on the same workload must lose: %+v", decisions[1])
	}
}

func TestDefragNeverLandsOnEvacuatingNode(t *testing.T) {
	// prod/b is being evacuated off node3; defrag wants to move prod/a
	// onto node3.
	snap := scenario().Build()
	cfg := config.Default()

	blocked := admit(t, &Arbiter{}, snap, cfg,
		health("prod/b", "node3"), cand("prod/a", "node1", "node3"))
	d := decisionFor(t, blocked, "prod/a")
	if d.Admitted || d.Reason != RejectTargetUnderEvac {
		t.Fatalf("move toward an evacuating node must be rejected: %+v", d)
	}

	// With an alternative hint the move proceeds — around both the
	// evacuation and the node the evacuation itself lands on (node2).
	four := scenario().WithNode("node4", "h100", 8).Build()
	rerouted := admit(t, &Arbiter{}, four, cfg,
		health("prod/b", "node3"), cand("prod/a", "node1", "node3", "node2", "node4"))
	if d := decisionFor(t, rerouted, "prod/b"); !d.Admitted || d.Target != "node2" {
		t.Fatalf("evacuation must land on node2: %+v", d)
	}
	d = decisionFor(t, rerouted, "prod/a")
	if !d.Admitted || d.Target != "node4" {
		t.Fatalf("defrag must reroute around the evacuation and its landing: %+v", d)
	}
}

func TestWorkloadMutualExclusion(t *testing.T) {
	b := scenario().
		WithInstance("prod/a", v1beta1.EngineComponent, constants.RawDeployment, "node1", 2)
	second := cand("prod/a", "node1")
	second.Instance = 1
	second.Score = 0.1

	decisions := admit(t, &Arbiter{}, b.Build(), config.Default(),
		cand("prod/a", "node1"), second)
	if !decisions[0].Admitted {
		t.Fatalf("first candidate must be admitted: %+v", decisions[0])
	}
	if decisions[1].Admitted || decisions[1].Reason != RejectWorkloadBusy {
		t.Fatalf("second candidate on one workload must lose the cycle: %+v", decisions[1])
	}

	inFlight := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{UUID: "u1", Component: v1beta1.EngineComponent, RequestedAt: testNow.Add(-2 * time.Minute)}}
	})
	d := admit(t, &Arbiter{}, inFlight.Build(), config.Default(), cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectWorkloadBusy {
		t.Fatalf("an in-flight migration must exclude the workload: %+v", d)
	}
}

func TestTargetNodeExclusionPerCycle(t *testing.T) {
	// node2 has room for both 2-GPU replacements; the per-target rule
	// still allows only one landing per cycle.
	decisions := admit(t, &Arbiter{}, scenario().Build(), config.Default(),
		cand("prod/a", "node1"), cand("prod/b", "node3"))
	if !decisions[0].Admitted || decisions[0].Target != "node2" {
		t.Fatalf("first landing on node2 must be admitted: %+v", decisions[0])
	}
	if decisions[1].Admitted || decisions[1].Reason != RejectTargetNodeBusy {
		t.Fatalf("second landing on node2 in one cycle must be rejected: %+v", decisions[1])
	}
}

func TestTerminatingInstanceExcluded(t *testing.T) {
	b := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].Terminating = true
	})
	d := admit(t, &Arbiter{}, b.Build(), config.Default(), cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectTerminating {
		t.Fatalf("terminating instance must never be acted on: %+v", d)
	}
}

func TestInstanceGone(t *testing.T) {
	missing := cand("prod/a", "node1")
	missing.Instance = 7
	d := admit(t, &Arbiter{}, scenario().Build(), config.Default(), missing)[0]
	if d.Admitted || d.Reason != RejectInstanceGone {
		t.Fatalf("candidate for a vanished instance: %+v", d)
	}
}

func TestClassAwareWorkloadCooldown(t *testing.T) {
	cfg := config.Default()
	migrated := func(age time.Duration) *snapshot.ClusterSnapshot {
		at := testNow.Add(-age)
		return scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
			w.LastMigration = &at
		}).Build()
	}

	d := admit(t, &Arbiter{}, migrated(10*time.Minute), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectCooldown {
		t.Fatalf("defrag inside the 30m window must wait: %+v", d)
	}

	d = admit(t, &Arbiter{}, migrated(10*time.Minute), cfg, health("prod/a", "node1"))[0]
	if !d.Admitted || !d.CooldownOverridden {
		t.Fatalf("health past the 5m floor must be admitted with the override audited: %+v", d)
	}

	d = admit(t, &Arbiter{}, migrated(3*time.Minute), cfg, health("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectCooldown {
		t.Fatalf("inside the floor even health waits: %+v", d)
	}

	d = admit(t, &Arbiter{}, migrated(31*time.Minute), cfg, cand("prod/a", "node1"))[0]
	if !d.Admitted || d.CooldownOverridden {
		t.Fatalf("defrag past the standard window is clean: %+v", d)
	}
}

func TestHealthWorkloadCooldownExactBoundaries(t *testing.T) {
	tests := []struct {
		name           string
		age            time.Duration
		wantAdmitted   bool
		wantReason     string
		wantOverridden bool
	}{
		{name: "just inside health floor", age: 5*time.Minute - time.Nanosecond, wantReason: RejectCooldown},
		{name: "at health floor", age: 5 * time.Minute, wantAdmitted: true, wantOverridden: true},
		{name: "just inside standard window", age: 30*time.Minute - time.Nanosecond, wantAdmitted: true, wantOverridden: true},
		{name: "at standard window", age: 30 * time.Minute, wantAdmitted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.Default()
			snap := nodeHealthScenario()
			at := testNow.Add(-tt.age)
			snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "model"}].LastMigration = &at
			candidate := actualHealthCandidate(t, snap, cfg)

			decision := admit(t, &Arbiter{}, snap, cfg, candidate)[0]
			if decision.Admitted != tt.wantAdmitted || decision.Reason != tt.wantReason ||
				decision.CooldownOverridden != tt.wantOverridden {
				t.Fatalf("decision = %+v, want admitted=%v reason=%q overridden=%v",
					decision, tt.wantAdmitted, tt.wantReason, tt.wantOverridden)
			}
		})
	}
}

func TestHealthPlacementCooldownExactBoundary(t *testing.T) {
	tests := []struct {
		name         string
		age          time.Duration
		wantAdmitted bool
		wantReason   string
	}{
		{name: "just inside health floor", age: 5*time.Minute - time.Nanosecond, wantReason: RejectPlacementCooldown},
		{name: "at health floor", age: 5 * time.Minute, wantAdmitted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.Default()
			snap := nodeHealthScenario()
			at := testNow.Add(-tt.age)
			inst := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "model"}].
				Components[v1beta1.EngineComponent].Instances[0]
			inst.Pods[0].StartTime = &at
			candidate := actualHealthCandidate(t, snap, cfg)

			decision := admit(t, &Arbiter{}, snap, cfg, candidate)[0]
			if decision.Admitted != tt.wantAdmitted || decision.Reason != tt.wantReason {
				t.Fatalf("decision = %+v, want admitted=%v reason=%q",
					decision, tt.wantAdmitted, tt.wantReason)
			}
		})
	}
}

func TestPlacementCooldownAuthorshipBlind(t *testing.T) {
	cfg := config.Default()
	placed := func(age time.Duration) *snapshot.ClusterSnapshot {
		at := testNow.Add(-age)
		return scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
			w.Components[v1beta1.EngineComponent].Instances[0].Pods[0].StartTime = &at
		}).Build()
	}

	d := admit(t, &Arbiter{}, placed(5*time.Minute), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectPlacementCooldown {
		t.Fatalf("a freshly placed instance must settle first: %+v", d)
	}
	d = admit(t, &Arbiter{}, placed(6*time.Minute), cfg, health("prod/a", "node1"))[0]
	if !d.Admitted {
		t.Fatalf("health waits only the floor on placement: %+v", d)
	}
	d = admit(t, &Arbiter{}, placed(2*time.Minute), cfg, health("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectPlacementCooldown {
		t.Fatalf("inside the floor even health waits on placement: %+v", d)
	}
}

func TestPerNodeCooldown(t *testing.T) {
	cfg := config.Default()
	snap := scenario().Build()

	// node1 was a landing target 5 minutes ago.
	ledger := NewLedger()
	ledger.RecordDispatch(DispatchRecord{
		Workload: types.NamespacedName{Namespace: "prod", Name: "x"},
		FromNode: "node9", Target: "node1", GPUs: 2, At: testNow.Add(-5 * time.Minute),
	})

	// Source side: a routine move may not pull from the cooling node.
	d := admit(t, &Arbiter{Ledger: ledger}, snap, cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectNodeCooldown {
		t.Fatalf("defrag from a cooling node must wait: %+v", d)
	}
	// Health evacuation is exempt as a source — draining is the point.
	d = admit(t, &Arbiter{Ledger: ledger}, snap, cfg, health("prod/a", "node1"))[0]
	if !d.Admitted {
		t.Fatalf("health evacuation must be exempt from source cooling: %+v", d)
	}

	// Target side: nothing lands on the cooling node.
	d = admit(t, &Arbiter{Ledger: ledger}, snap, cfg, cand("prod/b", "node3", "node1"))[0]
	if d.Admitted || d.Reason != RejectNodeCooldown {
		t.Fatalf("landing on a cooling node must be rejected: %+v", d)
	}
}

func TestGlobalCaps(t *testing.T) {
	cfg := config.Default()

	// In-flight cap: three running migrations saturate the default cap.
	b := scenario().WithNode("node4", "h100", 8)
	for i, w := range []string{"prod/m1", "prod/m2", "prod/m3"} {
		b.WithInstance(w, v1beta1.EngineComponent, constants.RawDeployment, "node4", 1).
			ConfigureWorkload(w, func(w *snapshot.Workload) {
				w.ActiveMigrations = []snapshot.InFlight{{UUID: fmt.Sprintf("u%d", i), RequestedAt: testNow.Add(-5 * time.Minute)}}
			})
	}
	d := admit(t, &Arbiter{}, b.Build(), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectInFlightCap {
		t.Fatalf("in-flight cap must bind: %+v", d)
	}

	// Hourly cap: ten ledger dispatches inside the hour saturate it; the
	// same ten aged past the hour do not.
	saturated, expired := NewLedger(), NewLedger()
	for i := 0; i < 10; i++ {
		rec := DispatchRecord{
			Workload: types.NamespacedName{Namespace: "prod", Name: fmt.Sprintf("w%d", i)},
			Target:   "node9", GPUs: 1,
		}
		rec.At = testNow.Add(-30 * time.Minute)
		saturated.RecordDispatch(rec)
		rec.At = testNow.Add(-61 * time.Minute)
		expired.RecordDispatch(rec)
	}
	d = admit(t, &Arbiter{Ledger: saturated}, scenario().Build(), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectHourlyCap {
		t.Fatalf("hourly cap must bind: %+v", d)
	}
	d = admit(t, &Arbiter{Ledger: expired}, scenario().Build(), cfg, cand("prod/a", "node1"))[0]
	if !d.Admitted {
		t.Fatalf("dispatches older than an hour must not count: %+v", d)
	}
}

func TestCircuitBreaker(t *testing.T) {
	ledger := NewLedger()
	for _, ok := range []bool{true, false, false, false} {
		ledger.RecordOutcome(ok, testNow.Add(-time.Minute))
	}
	if !ledger.BreakerOpen(testNow) {
		t.Fatal("3 failures in 4 outcomes must trip the breaker")
	}
	d := admit(t, &Arbiter{Ledger: ledger}, scenario().Build(), config.Default(), cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectCircuitBreakerOpen {
		t.Fatalf("open breaker must pause all execution: %+v", d)
	}
	if ledger.BreakerOpen(testNow.Add(61 * time.Minute)) {
		t.Fatal("breaker must release after the pause")
	}

	// The trip cleared the window: the first post-resume outcome must be
	// judged fresh, not against the stale failures that tripped it.
	resumed := testNow.Add(61 * time.Minute)
	ledger.RecordOutcome(true, resumed)
	if ledger.BreakerOpen(resumed.Add(time.Minute)) {
		t.Fatal("stale failures must not re-trip the breaker after the pause")
	}

	fresh := NewLedger()
	fresh.RecordOutcome(false, testNow)
	fresh.RecordOutcome(false, testNow)
	if fresh.BreakerOpen(testNow) {
		t.Fatal("two early failures must not freeze execution for an hour")
	}
}

func TestAutoscalerDefer(t *testing.T) {
	snap := scenario().Build()
	cfg := config.Default()
	for _, intent := range []AutoscalerIntent{IntentScaling, IntentUnknown} {
		a := &Arbiter{AutoscalerIntent: func(*snapshot.ClusterSnapshot, string) AutoscalerIntent {
			return intent
		}}
		d := admit(t, a, snap, cfg, cand("prod/a", "node1"))[0]
		if d.Admitted || d.Reason != RejectAutoscalerActive {
			t.Fatalf("intent %v must defer the workload: %+v", intent, d)
		}
	}
	idle := &Arbiter{AutoscalerIntent: func(*snapshot.ClusterSnapshot, string) AutoscalerIntent {
		return IntentIdle
	}}
	if d := admit(t, idle, snap, cfg, cand("prod/a", "node1"))[0]; !d.Admitted {
		t.Fatalf("idle autoscaler must not defer: %+v", d)
	}
}

func TestCapacityNetOfInFlightClaims(t *testing.T) {
	// prod/b's still-running migration claims 7 of node2's 8 free GPUs;
	// the record is old enough to be outside the node cooldown but well
	// inside the claim window, and the workload's migration is still
	// visible in the snapshot so the claim is not absorbed.
	b := scenario().ConfigureWorkload("prod/b", func(w *snapshot.Workload) {
		w.ActiveMigrations = []snapshot.InFlight{{UUID: "u1", RequestedAt: testNow.Add(-30 * time.Minute)}}
	})
	ledger := NewLedger()
	ledger.RecordDispatch(DispatchRecord{
		Workload: types.NamespacedName{Namespace: "prod", Name: "b"},
		Target:   "node2", GPUs: 7, At: testNow.Add(-30 * time.Minute),
	})
	d := admit(t, &Arbiter{Ledger: ledger}, b.Build(), config.Default(), cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectNoCapacity {
		t.Fatalf("claimed capacity must count as allocated: %+v", d)
	}
}

func TestArbiterEnforcesOptOutAndMalformedRequests(t *testing.T) {
	cfg := config.Default()

	optOut := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.Movable = false
	})
	d := admit(t, &Arbiter{}, optOut.Build(), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectNotMovable {
		t.Fatalf("an opted-out workload must be rejected regardless of policy: %+v", d)
	}

	malformed := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.MalformedRequests = map[string]string{"bad-1": "not json"}
	})
	d = admit(t, &Arbiter{}, malformed.Build(), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectMalformedRequest {
		t.Fatalf("a pending malformed request must hold the workload: %+v", d)
	}
}

func TestArbiterRejectsInvalidMigrationStateAfterMalformedGate(t *testing.T) {
	cfg := config.Default()

	invalid := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.MigrationStateValid = false
	})
	d := admit(t, &Arbiter{}, invalid.Build(), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != "MigrationStateInvalid" {
		t.Fatalf("invalid migration evidence must be rejected centrally: %+v", d)
	}

	malformed := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.MigrationStateValid = false
		w.MalformedRequests = map[string]string{"bad-1": "bounded"}
	})
	d = admit(t, &Arbiter{}, malformed.Build(), cfg, cand("prod/a", "node1"))[0]
	if d.Admitted || d.Reason != RejectMalformedRequest {
		t.Fatalf("malformed request must retain its specific rejection: %+v", d)
	}
}

// TestSurgeWithoutPodDetailStillClaims: a pluggable policy may declare a
// footprint without per-pod GPU detail; the capacity gate must still run and
// the admission must still claim its block.
func TestSurgeWithoutPodDetailStillClaims(t *testing.T) {
	b := scenario().
		WithInstance("prod/z", v1beta1.EngineComponent, constants.RawDeployment, "node1", 0)
	ghost := cand("prod/z", "node1")
	ghost.FootprintGPUs = 2

	decisions := admit(t, &Arbiter{}, b.Build(), config.Default(), ghost, cand("prod/b", "node3"))
	if !decisions[0].Admitted || decisions[0].Target != "node2" {
		t.Fatalf("declared footprint must pass the capacity gate and claim a target: %+v", decisions[0])
	}
	if decisions[1].Admitted || decisions[1].Reason != RejectTargetNodeBusy {
		t.Fatalf("the claim must be visible to the next candidate: %+v", decisions[1])
	}
}

func TestFreeBeforePlaceNeedsNoHeadroom(t *testing.T) {
	b := scenario()
	b.WithOtherOccupant("node2", 8) // every hint is full
	freeBeforePlace := cand("prod/a", "node1")
	freeBeforePlace.SurgeShaped = false
	d := admit(t, &Arbiter{}, b.Build(), config.Default(), freeBeforePlace)[0]
	if !d.Admitted || d.Target != "" {
		t.Fatalf("free-then-place cannot deadlock and needs no claim: %+v", d)
	}
}

func TestLedgerAbsorbAndClaims(t *testing.T) {
	ledger := NewLedger()
	ledger.RecordDispatch(DispatchRecord{
		Workload: types.NamespacedName{Namespace: "prod", Name: "a"},
		Target:   "node2", GPUs: 4, At: testNow.Add(-20 * time.Minute),
	})
	if got := ledger.ActiveClaims()["node2"]; got != 4 {
		t.Fatalf("claim = %d, want 4", got)
	}

	// The workload's migration completed after the dispatch: the claim is
	// absorbed into real occupancy, but the hourly ledger still counts it.
	done := testNow.Add(-10 * time.Minute)
	snap := scenario().ConfigureWorkload("prod/a", func(w *snapshot.Workload) {
		w.LastMigration = &done
	}).Build()
	ledger.AbsorbSnapshot(snap, testNow)
	if got := ledger.ActiveClaims()["node2"]; got != 0 {
		t.Fatalf("absorbed claim must release: %d", got)
	}
	if got := ledger.DispatchesWithinHour(testNow); got != 1 {
		t.Fatalf("absorbed dispatch must still count hourly: %d", got)
	}

	// Past retention the record disappears entirely.
	ledger.AbsorbSnapshot(snap, testNow.Add(2*time.Hour))
	if got := ledger.DispatchesWithinHour(testNow.Add(2 * time.Hour)); got != 0 {
		t.Fatalf("expired record must drop: %d", got)
	}
}

// TestLedgerReleasesClaimsOfDeletedWorkloads: a dispatch record whose
// workload vanished from the cluster stops claiming capacity (the migration
// is moot) but still counts toward the hourly ledger.
func TestLedgerReleasesClaimsOfDeletedWorkloads(t *testing.T) {
	ledger := NewLedger()
	ledger.RecordDispatch(DispatchRecord{
		Workload: types.NamespacedName{Namespace: "prod", Name: "ghost"},
		Target:   "node2", GPUs: 4, At: testNow.Add(-20 * time.Minute),
	})
	ledger.AbsorbSnapshot(scenario().Build(), testNow)
	if got := ledger.ActiveClaims()["node2"]; got != 0 {
		t.Fatalf("deleted workload's claim must release: %d", got)
	}
	if got := ledger.DispatchesWithinHour(testNow); got != 1 {
		t.Fatalf("the dispatch must still count hourly: %d", got)
	}
}

// TestNodeCoolingIgnoresEmptyName: free-before-place records carry an empty
// Target; querying an empty node name must not match them.
func TestNodeCoolingIgnoresEmptyName(t *testing.T) {
	ledger := NewLedger()
	ledger.RecordDispatch(DispatchRecord{
		Workload: types.NamespacedName{Namespace: "prod", Name: "a"},
		FromNode: "node1", Target: "", At: testNow.Add(-time.Minute),
	})
	if ledger.NodeCooling("", 10*time.Minute, testNow) {
		t.Fatal("an empty node name must never read as cooling")
	}
	if !ledger.NodeCooling("node1", 10*time.Minute, testNow) {
		t.Fatal("the defrag source must still cool")
	}
}

// settledDrain fences partition A for drain d1; hosts 0 and 1 held a slice
// when they were fenced.
func settledDrain(i int) []testutil.NodeOption {
	raw, _ := json.Marshal(tpudefrag.Fence{Drain: "d1", Unit: "2x2x4", Partition: "A",
		Deadline: fenceNow.Add(time.Hour), FencedAt: fenceNow.Add(-5 * time.Minute), FreeAtFence: i > 1})
	return []testutil.NodeOption{testutil.NodeCordoned(), func(n *snapshot.Node) { n.DefragmentationFence = string(raw) }}
}

func TestArbiterHoldsOffTPUDrainMovesAfterAFailedMove(t *testing.T) {
	// prod/a's replacement could not pull its image. Its per-workload
	// cooldown has passed, so the drain would move it again; prod/b shares
	// the drain and has not failed.
	failed := fenceNow.Add(-50 * time.Minute)
	b := newFenceCluster().partition("A", settledDrain).partition("E").full("C").
		instance("prod/a", "A-0").instance("prod/b", "A-1")
	b.b.ConfigureWorkload("prod/a", func(w *snapshot.Workload) { w.LastMigration = &failed })
	snap := b.build()
	cfg := fenceConfig(config.ModeExecute)
	cands := (&tpudefrag.Policy{}).Evaluate(snap, cfg)
	if len(cands) != 2 || !cands[0].Executable || !cands[1].Executable {
		t.Fatalf("fixture must emit two executable drain moves: %+v", cands)
	}
	ledger := NewLedger()
	prodA := types.NamespacedName{Namespace: "prod", Name: "a"}
	ledger.failedMoves = map[types.NamespacedName]map[types.UID]time.Time{prodA: {"a-uid": failed}}
	a := &Arbiter{Ledger: ledger}

	decisions := a.Admit(snap, cands, cfg, fenceNow)
	if d := decisionFor(t, decisions, "prod/a"); d.Admitted || d.Reason != RejectRecentMoveFailed {
		t.Fatalf("failed workload's drain move: %+v, want rejected %s", d, RejectRecentMoveFailed)
	}
	if d := decisionFor(t, decisions, "prod/b"); !d.Admitted {
		t.Fatalf("a held-off move must not hold up the rest of the drain: %+v", d)
	}

	// Evacuations keep retrying the failed workload.
	for _, reason := range []string{policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance} {
		evacuation := cands[0]
		if evacuation.Workload.Name != "a" {
			evacuation = cands[1]
		}
		evacuation.Policy, evacuation.Reason = "nodehealth", reason
		if d := a.Admit(snap, []policy.Candidate{evacuation}, cfg, fenceNow)[0]; !d.Admitted {
			t.Fatalf("%s move of the failed workload: %+v, want admitted", reason, d)
		}
	}

	// The holdoff ends a day after the failure.
	expired := failed.Add(failedMoveHoldoff)
	if !ledger.RecentMoveFailed(prodA, "a-uid", expired.Add(-time.Second)) || ledger.RecentMoveFailed(prodA, "a-uid", expired) {
		t.Fatalf("holdoff must last exactly %s after the failure", failedMoveHoldoff)
	}

	// The holdoff belongs to the object whose move failed. The snapshot
	// above carries no InferenceService UID, so it held prod/a off by name.
	for uid, held := range map[types.UID]bool{"a-uid": true, "recreated-uid": false} {
		snap.Workloads[prodA].ISVC = &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a", UID: uid}}
		d := decisionFor(t, a.Admit(snap, cands, cfg, fenceNow), "prod/a")
		if rejected := !d.Admitted && d.Reason == RejectRecentMoveFailed; rejected != held {
			t.Fatalf("InferenceService UID %s: %+v, want held off = %t", uid, d, held)
		}
	}
}

func TestArbiterHoldsOffADomainMoveAfterAFailedMove(t *testing.T) {
	failed := fenceNow.Add(-50 * time.Minute)
	b := newFenceCluster().partition("A", settledDrain).partition("E").full("C").
		instance("prod/a", "A-0").instance("prod/b", "A-1")
	snap := b.build()
	cfg := fenceConfig(config.ModeExecute)
	cands := (&tpudefrag.Policy{}).Evaluate(snap, cfg)
	if len(cands) != 2 {
		t.Fatalf("fixture must emit two moves: %+v", cands)
	}
	for i := range cands {
		cands[i].Policy, cands[i].Reason = "domaindefragmentation", policy.ReasonDomainFragmentation
	}
	ledger := NewLedger()
	prodA := types.NamespacedName{Namespace: "prod", Name: "a"}
	ledger.failedMoves = map[types.NamespacedName]map[types.UID]time.Time{prodA: {"a-uid": failed}}

	decisions := (&Arbiter{Ledger: ledger}).Admit(snap, cands, cfg, fenceNow)
	if d := decisionFor(t, decisions, "prod/a"); d.Admitted || d.Reason != RejectRecentMoveFailed {
		t.Fatalf("failed workload's domain move: %+v, want rejected %s", d, RejectRecentMoveFailed)
	}
	if d := decisionFor(t, decisions, "prod/b"); !d.Admitted {
		t.Fatalf("the other workload's domain move: %+v, want admitted", d)
	}
}

// TestArbiterRejectsAVersion2MoveUnlessTheMigrationAPIIsVersion2: a move that
// needs a version 2 request is rejected unless the configured migration API is
// version 2; a version 1 move is admitted either way.
func TestArbiterRejectsAVersion2MoveUnlessTheMigrationAPIIsVersion2(t *testing.T) {
	pinned := pinnedCandidate("prod/a", "node1")
	timeoutOnly := cand("prod/a", "node1")
	timeoutOnly.PlacementTimeout = 5 * time.Minute
	for _, version := range []string{"", "v1", "v2"} {
		snap := scenario().Build()
		snap.OMENativeExecutor.WireVersion = version
		for name, c := range map[string]policy.Candidate{"required target": pinned, "placement timeout": timeoutOnly} {
			d := admit(t, &Arbiter{}, snap, config.Default(), c)[0]
			if version == "v2" {
				if !d.Admitted {
					t.Fatalf("%s with migration API v2: %+v, want admitted", name, d)
				}
			} else if d.Admitted || d.Reason != RejectMigrationAPIVersion {
				t.Fatalf("%s with migration API %q: %+v, want rejected %s", name, version, d, RejectMigrationAPIVersion)
			}
		}
		if d := admit(t, &Arbiter{}, snap, config.Default(), cand("prod/a", "node1"))[0]; !d.Admitted {
			t.Fatalf("version 1 move with migration API %q: %+v, want admitted", version, d)
		}
	}
}

// pinnedDomain is a domain of four nodes, each held by a pod a replacement may
// preempt when occupied, and the nodes the moved Instance runs on.
func pinnedDomain(occupied bool, moverNodes ...string) *testutil.SnapshotBuilder {
	b := testutil.NewSnapshot()
	for i := 1; i <= 4; i++ {
		node := fmt.Sprintf("domain-%d", i)
		if b.WithNode(node, "h100", 8); occupied {
			b.WithOtherOccupant(node, 8)
		}
	}
	for _, node := range moverNodes {
		b.WithNode(node, "h100", 8)
	}
	return b.WithOMENativeExecutor(snapshot.OMENativeExecutorState{Available: true, WireVersion: "v2"})
}

// TestArbiterAdmitsAPinnedMoveWhoseDomainNodesHoldPreemptiblePods: the policy
// vouches for a pinned move's room, counting a node held by a pod the
// replacement may preempt as free. The arbiter claims no node for it, while
// the same move without a required target has no capacity.
func TestArbiterAdmitsAPinnedMoveWhoseDomainNodesHoldPreemptiblePods(t *testing.T) {
	snap := pinnedDomain(true, "source").WithInstance("prod/mover", v1beta1.EngineComponent, constants.OMENative, "source", 8).Build()
	pinned := pinnedCandidate("prod/mover", "source", "domain-1", "domain-2", "domain-3")
	pinned.FootprintGPUs = 8
	d := admit(t, &Arbiter{}, snap, config.Default(), pinned)[0]
	if !d.Admitted || d.Target != "" {
		t.Fatalf("pinned move into preemptible nodes: %+v, want admitted with no single target", d)
	}
	unpinned := pinned
	unpinned.RequiredTarget, unpinned.PlacementTimeout = nil, 0
	if d := admit(t, &Arbiter{}, snap, config.Default(), unpinned)[0]; d.Admitted || d.Reason != RejectNoCapacity {
		t.Fatalf("the same move without a required target: %+v, want rejected %s", d, RejectNoCapacity)
	}
}

// TestArbiterAdmitsAFourNodePinnedMoveWithThreeHints: a pinned gang of four
// pods needs no listed node per pod; the scheduler places it in the domain.
func TestArbiterAdmitsAFourNodePinnedMoveWithThreeHints(t *testing.T) {
	sources := []string{"s1", "s2", "s3", "s4"}
	snap := pinnedDomain(false, sources...).WithMultiPodInstance("prod/mover", v1beta1.EngineComponent, constants.OMENative, 8, sources...).Build()
	pinned := pinnedCandidate("prod/mover", "s1", "domain-1", "domain-2", "domain-3")
	pinned.FootprintGPUs = 32
	if d := admit(t, &Arbiter{}, snap, config.Default(), pinned)[0]; !d.Admitted {
		t.Fatalf("four-pod pinned move with three hints: %+v, want admitted", d)
	}
	unpinned := pinned
	unpinned.RequiredTarget, unpinned.PlacementTimeout = nil, 0
	if d := admit(t, &Arbiter{}, snap, config.Default(), unpinned)[0]; d.Admitted || d.Reason != RejectNoCapacity {
		t.Fatalf("the same move without a required target: %+v, want rejected %s", d, RejectNoCapacity)
	}
	unpinned.HintTargetNodes = append(unpinned.HintTargetNodes, "domain-4")
	if d := admit(t, &Arbiter{}, snap, config.Default(), unpinned)[0]; !d.Admitted {
		t.Fatalf("the move without a required target, with a hint per pod: %+v, want admitted", d)
	}
}

// TestArbiterKeepsTheSourceCooldownForAPinnedMove: a pinned move claims no
// target, but its source node still cools.
func TestArbiterKeepsTheSourceCooldownForAPinnedMove(t *testing.T) {
	snap := pinnedDomain(true, "source").WithInstance("prod/mover", v1beta1.EngineComponent, constants.OMENative, "source", 8).Build()
	ledger := NewLedger()
	ledger.RecordDispatch(DispatchRecord{Workload: types.NamespacedName{Namespace: "prod", Name: "earlier"}, FromNode: "source", At: testNow.Add(-time.Minute)})
	d := admit(t, &Arbiter{Ledger: ledger}, snap, config.Default(), pinnedCandidate("prod/mover", "source", "domain-1"))[0]
	if d.Admitted || d.Reason != RejectNodeCooldown {
		t.Fatalf("pinned move off a cooling source: %+v, want rejected %s", d, RejectNodeCooldown)
	}
}

// laneScenario has the workloads prod/w1..prod/w<n>, each with one 2-GPU
// Instance on its own node and an empty node beside it, and migration API v2.
func laneScenario(n int) *testutil.SnapshotBuilder {
	b := testutil.NewSnapshot().WithOMENativeExecutor(snapshot.OMENativeExecutorState{Available: true, WireVersion: "v2"})
	for i := 1; i <= n; i++ {
		b.WithNode(fmt.Sprintf("src%d", i), "h100", 8).WithNode(fmt.Sprintf("dst%d", i), "h100", 8).
			WithInstance(fmt.Sprintf("prod/w%d", i), v1beta1.EngineComponent, constants.OMENative, fmt.Sprintf("src%d", i), 2)
	}
	return b
}

// inFlight gives workload one migration in flight, requested by Alfred for a
// domain move (domain), for another move (other), or by someone else.
func inFlight(b *testutil.SnapshotBuilder, ledger *Ledger, workload, kind string) {
	id := workload + "-migration"
	b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		w.ActiveMigrations = append(w.ActiveMigrations, snapshot.InFlight{UUID: id, RequestedAt: testNow.Add(-5 * time.Minute)})
	})
	if kind != "foreign" {
		if ledger.requests == nil {
			ledger.requests = map[string]journaledRequest{}
		}
		ledger.requests[id] = journaledRequest{domain: kind == "domain", at: testNow.Add(-5 * time.Minute)}
	}
}

// completedWithinHour gives workload a terminal migration that ended 20
// minutes ago, requested by Alfred for a domain move or another move.
func completedWithinHour(b *testutil.SnapshotBuilder, ledger *Ledger, workload string, domain bool) {
	id, done := workload+"-done", metav1.NewTime(testNow.Add(-20*time.Minute))
	b.ConfigureWorkload(workload, func(w *snapshot.Workload) {
		w.Components[v1beta1.EngineComponent].IR = &v1beta1.InferenceReplica{Status: v1beta1.InferenceReplicaStatus{Migrations: []v1beta1.MigrationStatus{{
			RequestUUID: id, Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow.Add(-25 * time.Minute)), CompletedAt: &done}}}}
		w.LastMigration = &done.Time
	})
	if ledger.requests == nil {
		ledger.requests = map[string]journaledRequest{}
	}
	ledger.requests[id] = journaledRequest{domain: domain, at: testNow.Add(-25 * time.Minute)}
}

// TestArbiterDomainAdmissionsTakeNoSlotBeforePreflight: with nothing in
// flight, four domain moves and a GPU defragmentation move are all admitted.
// The domain admissions take no slot of their own cap of three, which the
// dispatcher checks on fresh reads, and none of the other moves' three.
func TestArbiterDomainAdmissionsTakeNoSlotBeforePreflight(t *testing.T) {
	var cands []policy.Candidate
	for i := 1; i <= 4; i++ {
		cands = append(cands, pinnedCandidate(fmt.Sprintf("prod/w%d", i), fmt.Sprintf("src%d", i), fmt.Sprintf("dst%d", i)))
	}
	cands = append(cands, cand("prod/w5", "src5", "dst5"))
	ds := admit(t, &Arbiter{}, laneScenario(5).Build(), config.Default(), cands...)
	if len(ds) != len(cands) {
		t.Fatalf("decisions = %d, want %d", len(ds), len(cands))
	}
	for _, c := range cands {
		d := decisionFor(t, ds, c.Workload.String())
		if !d.Admitted {
			t.Errorf("%s rejected: %s", c.Workload, d.Reason)
		}
	}
}

type arbiterLaneCase struct {
	name       string
	spend      func(*testutil.SnapshotBuilder, *Ledger)
	wantEvac   string // empty means admitted
	wantDomain string // empty means admitted
}

func runArbiterLaneCases(t *testing.T, cases []arbiterLaneCase) {
	t.Helper()
	assertAdmit := func(t *testing.T, label string, d Decision, want string) {
		t.Helper()
		if want == "" && !d.Admitted {
			t.Fatalf("%s: %+v, want admitted", label, d)
		}
		if want != "" && (d.Admitted || d.Reason != want) {
			t.Fatalf("%s: %+v, want rejected %q", label, d, want)
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, ledger := laneScenario(12), NewLedger()
			tc.spend(b, ledger)
			snap := b.Build()
			evac := admit(t, &Arbiter{Ledger: ledger}, snap, config.Default(), health("prod/w1", "src1", "dst1"))[0]
			assertAdmit(t, "health evacuation", evac, tc.wantEvac)
			dom := admit(t, &Arbiter{Ledger: ledger}, snap, config.Default(), pinnedCandidate("prod/w2", "src2", "dst2"))[0]
			assertAdmit(t, "domain move", dom, tc.wantDomain)
		})
	}
}

// TestArbiterAdmitsAnEvacuationWhileTheDomainBudgetIsSpent: domain moves fill
// their in-flight cap, their hourly cap, or open their breaker; a health
// evacuation is admitted all the same, while a domain move is not.
func TestArbiterAdmitsAnEvacuationWhileTheDomainBudgetIsSpent(t *testing.T) {
	runArbiterLaneCases(t, []arbiterLaneCase{
		{
			name: "in-flight cap",
			spend: func(b *testutil.SnapshotBuilder, l *Ledger) {
				for i := 3; i <= 5; i++ {
					inFlight(b, l, fmt.Sprintf("prod/w%d", i), "domain")
				}
			},
			wantDomain: RejectInFlightCap,
		},
		{
			name: "hourly cap",
			spend: func(_ *testutil.SnapshotBuilder, l *Ledger) {
				l.requests = map[string]journaledRequest{}
				for i := range 20 {
					l.requests[fmt.Sprintf("domain-%d", i)] = journaledRequest{domain: true, at: testNow.Add(-30 * time.Minute)}
				}
			},
			wantDomain: RejectHourlyCap,
		},
		{
			name: "ten domain moves completed within the hour",
			spend: func(b *testutil.SnapshotBuilder, l *Ledger) {
				for i := 3; i <= 12; i++ {
					completedWithinHour(b, l, fmt.Sprintf("prod/w%d", i), true)
				}
			},
		},
		{
			name: "breaker open",
			spend: func(_ *testutil.SnapshotBuilder, l *Ledger) {
				for range 4 {
					l.domainBreaker.record(false, testNow.Add(-time.Minute))
				}
			},
			wantDomain: RejectCircuitBreakerOpen,
		},
	})
}

// TestArbiterAdmitsADomainMoveWhileTheOtherBudgetIsSpent is the reverse:
// Alfred's other moves fill their in-flight cap or their hourly cap, or their
// breaker opens; a domain move is admitted all the same.
func TestArbiterAdmitsADomainMoveWhileTheOtherBudgetIsSpent(t *testing.T) {
	runArbiterLaneCases(t, []arbiterLaneCase{
		{
			name: "in-flight cap",
			spend: func(b *testutil.SnapshotBuilder, l *Ledger) {
				for i := 3; i <= 5; i++ {
					inFlight(b, l, fmt.Sprintf("prod/w%d", i), "other")
				}
			},
			wantEvac: RejectInFlightCap,
		},
		{
			name: "hourly cap",
			spend: func(b *testutil.SnapshotBuilder, l *Ledger) {
				for i := 3; i <= 12; i++ {
					completedWithinHour(b, l, fmt.Sprintf("prod/w%d", i), false)
				}
			},
			wantEvac: RejectHourlyCap,
		},
		{
			name: "breaker open",
			spend: func(_ *testutil.SnapshotBuilder, l *Ledger) {
				for range 4 {
					l.RecordOutcome(false, testNow.Add(-time.Minute))
				}
			},
			wantEvac: RejectCircuitBreakerOpen,
		},
	})
}

// TestArbiterCountsAnotherRequestersMigrationTowardTheDomainCap: a migration
// Alfred did not request counts toward the domain moves' in-flight cap, and
// keeps only its own workload busy.
func TestArbiterCountsAnotherRequestersMigrationTowardTheDomainCap(t *testing.T) {
	b, ledger := laneScenario(3), NewLedger()
	inFlight(b, ledger, "prod/w3", "foreign")
	snap := b.Build()
	cfg := config.Default()
	if d := admit(t, &Arbiter{Ledger: ledger}, snap, cfg, pinnedCandidate("prod/w1", "src1", "dst1"))[0]; !d.Admitted {
		t.Fatalf("domain move beside another requester's migration: %+v, want admitted", d)
	}
	if d := admit(t, &Arbiter{Ledger: ledger}, snap, cfg, pinnedCandidate("prod/w3", "src3", "dst3"))[0]; d.Admitted || d.Reason != RejectWorkloadBusy {
		t.Fatalf("domain move of the migrating workload: %+v, want rejected %s", d, RejectWorkloadBusy)
	}
	cfg.Policies.DomainDefragmentation.MaxInFlight = 1
	if d := admit(t, &Arbiter{Ledger: ledger}, snap, cfg, pinnedCandidate("prod/w1", "src1", "dst1"))[0]; d.Admitted || d.Reason != RejectInFlightCap {
		t.Fatalf("domain move with a cap of one: %+v, want rejected %s", d, RejectInFlightCap)
	}
}
