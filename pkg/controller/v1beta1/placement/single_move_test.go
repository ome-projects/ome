package placement

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement/allocation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestBoundedReplacementRace(t *testing.T) {
	for _, tt := range []struct {
		name             string
		edit             func(*v1beta1.InferenceService, *plan.Proposal, map[string]plannedMemberObservation)
		b, c             int32
		selected, reason string
	}{
		{name: "terminal replacement cannot win", b: 3, reason: "SurgeBudgetExhausted", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
			activeReplacement(p, o, "member-b", true)
			h := o["member-b"]
			h.Terminal = true
			o["member-b"] = h
		}},
		{name: "unverified policy cannot win", b: 3, reason: "SurgeBudgetExhausted", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
			activeReplacement(p, o, "member-b", true)
			a := p.Assignments["member-b"]
			a.HomeInputsPending = true
			p.Assignments["member-b"] = a
		}},
		{name: "changed probe policy drains before another grant", reason: "AwaitingMemberCleanup", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
			activeReplacement(p, o, "member-b", false)
			p.Assignments["member-b"].DesiredHome.InputDigest = "changed-intent"
		}},
		{name: "selection does not require growth from unknown peers", b: 3, selected: "member-b", reason: "ReplacementNotReady", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
			activeReplacement(p, o, "member-b", true)
			o["member-c"] = plannedMemberObservation{}
		}},
		{name: "whole member fits shared allowance", b: 3, reason: "SurgeBudgetExhausted"},
		{name: "rollout reservation consumes allowance", reason: "SurgeBudgetExhausted", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
			a := o["member-a"]
			a.RolloutReserved = 1
			o["member-a"] = a
		}},
		{name: "autoscaled occupancy consumes allowance", reason: "SurgeBudgetExhausted", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
			a := o["member-a"]
			a.MemberState.Occupied = 4
			o["member-a"] = a
		}},
		{name: "unknown empty ledger entry can still contain resources", reason: "ObservationUnknown", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
			o["member-c"] = plannedMemberObservation{}
		}},
		{name: "pause acknowledgement precedes growth", reason: "AwaitingSurgePause", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
			a := o["member-a"]
			a.PauseAcknowledged = false
			o["member-a"] = a
		}},
		{name: "admission selects before full readiness", b: 3, selected: "member-b", reason: "ReplacementNotReady", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
			activeReplacement(p, o, "member-b", true)
		}},
		{name: "simultaneous admissions use lexical order", b: 3, c: 3, selected: "member-b", reason: "ReplacementNotReady", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
			activeReplacement(p, o, "member-b", true)
			activeReplacement(p, o, "member-c", true)
		}},
		{name: "cursor advances to the next candidate", c: 3, reason: "SurgeBudgetExhausted", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, _ map[string]plannedMemberObservation) {
			p.SingleMove.Cursor = "member-b"
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, p, o := replacementRaceFixture()
			if tt.edit != nil {
				tt.edit(s, &p, o)
			}
			before := s.DeepCopy()
			got, err := advanceSingleRace(s, o, &p, time.Unix(100, 0))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(map[string]int32{"member-a": 3, "member-b": tt.b, "member-c": tt.c}, got.Targets); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.reason, got.Reason); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.selected, p.SingleMove.Selected); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff("member-a", p.Winner); diff != "" {
				t.Fatalf("probe selection changed serving winner: %s", diff)
			}
			if diff := cmp.Diff(before, s); diff != "" {
				t.Fatal(diff)
			}
			if tt.selected != "" && p.Assignments[tt.selected].RaceCandidate {
				t.Fatal("selected replacement retains race deletion permission")
			}
		})
	}
}

func TestReplacementTimeoutKeepsOccupancyCharged(t *testing.T) {
	start := time.Unix(100, 0).UTC()
	for _, tt := range []struct {
		name     string
		timeout  bool
		elapsed  time.Duration
		admitted bool
		want     int32
		drain    bool
	}{
		{name: "unset timeout retains pending probe", elapsed: time.Hour, want: 3},
		{name: "pending probe has time to admit", timeout: true, elapsed: 30 * time.Second, want: 3},
		{name: "expired pending probe rotates", timeout: true, elapsed: time.Minute, drain: true},
		{name: "admission takes precedence over expiry", timeout: true, elapsed: time.Minute, admitted: true, want: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, p, o := replacementRaceFixture()
			if tt.timeout {
				s.Spec.Placement.ReplacementTimeout = &metav1.Duration{Duration: time.Minute}
			}
			activeReplacement(&p, o, "member-b", tt.admitted)
			a := p.Assignments["member-b"]
			a.ReplacementStartedAt = ptr.To(metav1.NewMicroTime(start))
			p.Assignments["member-b"] = a
			p.SingleMove.Cursor = "member-b"
			step, err := advanceSingleRace(s, o, &p, start.Add(tt.elapsed))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(map[string]int32{"member-a": 3, "member-b": tt.want, "member-c": 0}, step.Targets); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.drain, len(step.Drain) > 0); diff != "" {
				t.Fatal(diff)
			}
			if !tt.drain {
				return
			}
			a = p.Assignments["member-b"]
			a.CurrentReplicas, a.DrainRequested = 0, true
			p.Assignments["member-b"] = a
			step, err = advanceSingleRace(s, o, &p, start.Add(2*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(int32(0), step.Targets["member-c"]); diff != "" {
				t.Fatalf("unreaped probe funded new growth: %s", diff)
			}
			o["member-b"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true, Eligible: true}}
			step, err = advanceSingleRace(s, o, &p, start.Add(2*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(int32(3), step.Targets["member-c"]); diff != "" {
				t.Fatalf("next candidate did not receive released allowance: %s", diff)
			}
		})
	}
}

func TestReplacementBudgetForDifferentFloors(t *testing.T) {
	for _, tt := range []struct {
		name           string
		original, b, c int32
		wantB, wantC   int32
	}{
		{name: "larger destination sets nominal floor", original: 2, b: 4, c: 4, wantB: 4},
		{name: "smaller winner cannot inherit a larger probes budget", original: 2, b: 4, c: 1, wantB: 4},
		{name: "small first probe bounds later nominations", original: 2, b: 1, c: 4, wantB: 1},
		{name: "original floor remains the larger baseline", original: 5, b: 2, c: 3, wantB: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, p, o := replacementRaceFixture()
			for name, floor := range map[string]int32{"member-a": tt.original, "member-b": tt.b, "member-c": tt.c} {
				a := p.Assignments[name]
				policy := &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: floor}}}
				if name == "member-a" {
					a.OriginalReplicas, a.CurrentReplicas, a.CurrentHome = floor, floor, policy
					h := o[name]
					h.MemberState.Ready, h.MemberState.Occupied = floor, floor
					o[name] = h
				} else {
					a.DesiredReplicas, a.DesiredHome = floor, policy
				}
				p.Assignments[name] = a
			}
			step, err := advanceSingleRace(s, o, &p, time.Unix(100, 0))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(map[string]int32{"member-a": tt.original, "member-b": tt.wantB, "member-c": tt.wantC}, step.Targets); diff != "" {
				t.Fatal(diff)
			}
			for _, floor := range []int32{tt.wantB, tt.wantC} {
				if floor > 0 && tt.original+tt.wantB+tt.wantC > max(tt.original, floor)+floor {
					t.Fatal("a nominated winner cannot cover the committed budget")
				}
			}
			for name, target := range step.Targets {
				if name != "member-a" && target > 0 {
					activeReplacement(&p, o, name, false)
				}
			}
			next, err := advanceSingleRace(s, o, &p, time.Unix(101, 0))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(step.Targets, next.Targets); diff != "" {
				t.Fatalf("another reconcile expanded the budget: %s", diff)
			}
		})
	}
}

func TestCancellationRetainsReplacementServingCredit(t *testing.T) {
	for _, tt := range []struct {
		name          string
		originalReady int32
		fullReady     bool
		drain         []string
	}{
		{name: "original lost readiness", originalReady: 0},
		{name: "partial original cannot replace whole member", originalReady: 2},
		{name: "router floor must also recover", originalReady: 3},
		{name: "recovered original permits replacement drain", originalReady: 3, fullReady: true, drain: []string{"member-b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source, p, observations := replacementRaceFixture()
			activeReplacement(&p, observations, "member-b", true)
			original := p.Assignments["member-a"]
			original.DesiredReplicas, original.DesiredHome = original.CurrentReplicas, original.CurrentHome.DeepCopy()
			p.Assignments["member-a"] = original
			for _, name := range []string{"member-b", "member-c"} {
				a := p.Assignments[name]
				a.DesiredReplicas, a.DesiredHome = 0, nil
				p.Assignments[name] = a
			}
			a := observations["member-a"]
			a.MemberState.Ready = tt.originalReady
			a.FullPolicyReady = tt.fullReady
			observations["member-a"] = a
			b := observations["member-b"]
			b.MemberState.Ready, b.MemberState.Routable = 3, true
			observations["member-b"] = b
			source.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: "member-a", PauseSurge: true, AssignedReplicas: 3, SingleMove: &v1beta1.PlacementSingleMoveStatus{Selected: "member-a"}}}
			for _, name := range []string{"member-a", "member-b", "member-c"} {
				a := p.Assignments[name]
				source.Status.Placement.Candidates = append(source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: a.DeepCopy()})
			}
			got, err := advanceSplitPlan(source, observations)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.drain, got.Drain); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(map[string]int32{"member-a": 3, "member-b": 3, "member-c": 0}, got.Targets); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestReplacementRaceReleasesOnlyAbsentOriginal(t *testing.T) {
	for _, tt := range []struct {
		name    string
		member  allocation.MemberState
		release bool
	}{
		{name: "verified absence releases current authority", member: allocation.MemberState{Known: true, Absent: true}, release: true},
		{name: "disconnected original retains authority"},
		{name: "remaining resources retain authority", member: allocation.MemberState{Known: true, Occupied: 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source, proposal, observations := replacementRaceFixture()
			observations["member-a"] = plannedMemberObservation{MemberState: tt.member}
			original := proposal.Assignments["member-a"].OriginalReplicas
			step, err := advanceSingleRace(source, observations, &proposal, time.Unix(100, 0))
			if err != nil {
				t.Fatal(err)
			}
			want := int32(3)
			if tt.release {
				want = 0
			}
			if diff := cmp.Diff(map[string]int32{"member-a": want, "member-b": 0, "member-c": 0}, step.Targets); diff != "" {
				t.Fatalf("absence release must precede growth: %s", diff)
			}
			if !tt.release {
				return
			}
			a := proposal.Assignments["member-a"]
			a.CurrentReplicas, a.CurrentHome = 0, nil
			proposal.Assignments["member-a"] = a
			step, err = advanceSingleRace(source, observations, &proposal, time.Unix(101, 0))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(map[string]int32{"member-a": 0, "member-b": 3, "member-c": 3}, step.Targets); diff != "" {
				t.Fatalf("released baseline plus one extra member must fund two complete probes: %s", diff)
			}
			if diff := cmp.Diff(original, proposal.Assignments["member-a"].OriginalReplicas); diff != "" {
				t.Fatalf("original budget changed: %s", diff)
			}
		})
	}
}

func TestSingleMoveProposal(t *testing.T) {
	for _, tt := range []struct {
		name               string
		edit               func(*v1beta1.InferenceService, *placementObservations, *[]v1beta1.WorkloadCluster, *[]string)
		selected           string
		desiredA, desiredB int32
		pending, wantErr   bool
	}{
		{name: "bounded race preserves original floor", desiredB: 3},
		{name: "new floor does not rewrite occupied probe", desiredB: 4, edit: func(s *v1beta1.InferenceService, _ *placementObservations, _ *[]v1beta1.WorkloadCluster, _ *[]string) {
			s.Spec.Engine.MinReplicas = ptr.To(4)
		}},
		{name: "unresolved candidate keeps its accepted goal", desiredB: 3, pending: true, edit: func(_ *v1beta1.InferenceService, _ *placementObservations, _ *[]v1beta1.WorkloadCluster, eligible *[]string) {
			*eligible = nil
		}},
		{name: "restored affinity cancels probes", selected: "member-a", desiredA: 3, edit: func(_ *v1beta1.InferenceService, o *placementObservations, _ *[]v1beta1.WorkloadCluster, _ *[]string) {
			o.matches["member-a"] = true
		}},
		{name: "unmatched selection restores original", selected: "member-a", desiredA: 3, edit: func(s *v1beta1.InferenceService, o *placementObservations, _ *[]v1beta1.WorkloadCluster, _ *[]string) {
			s.Status.Placement.Plan.SingleMove.Selected = "member-b"
			o.matches["member-b"] = false
		}},
		{name: "accepted handoff finishes cleanup", selected: "member-b", desiredB: 3, edit: func(s *v1beta1.InferenceService, _ *placementObservations, _ *[]v1beta1.WorkloadCluster, _ *[]string) {
			s.Status.Placement.Plan.Winner = "member-b"
			s.Status.Placement.Plan.SingleMove.Selected = "member-b"
			s.Status.Placement.Candidates[1].Allocation.RaceCandidate = false
		}},
		{name: "replaced registration holds", wantErr: true, edit: func(_ *v1beta1.InferenceService, _ *placementObservations, clusters *[]v1beta1.WorkloadCluster, _ *[]string) {
			(*clusters)[1].UID = "replacement-uid"
		}},
		{name: "unidentified registration holds", wantErr: true, edit: func(_ *v1beta1.InferenceService, _ *placementObservations, clusters *[]v1beta1.WorkloadCluster, _ *[]string) {
			(*clusters)[1].UID = ""
		}},
		{name: "missing authority holds", wantErr: true, edit: func(s *v1beta1.InferenceService, _ *placementObservations, _ *[]v1beta1.WorkloadCluster, _ *[]string) {
			s.Status.Placement.Candidates[1].Allocation = nil
		}},
		{name: "different source authority holds", wantErr: true, edit: func(s *v1beta1.InferenceService, _ *placementObservations, _ *[]v1beta1.WorkloadCluster, _ *[]string) {
			s.Status.Placement.Plan.SourceUID = "older-source"
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source, proposal, obs := replacementRaceFixture()
			source.Spec.Engine.MinReplicas = ptr.To(3)
			activeReplacement(&proposal, obs, "member-b", false)
			source.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: proposal.Winner, SourceUID: source.UID, SingleMove: proposal.SingleMove.DeepCopy()}}
			scheme := testScheme(t)
			connections := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}
			var clusters []v1beta1.WorkloadCluster
			var objects []client.Object
			for _, name := range []string{"member-a", "member-b", "member-c"} {
				a := proposal.Assignments[name]
				source.Status.Placement.Candidates = append(source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: a.DeepCopy()})
				cluster := readyWC(name, nil)
				clusters = append(clusters, *cluster)
				objects = append(objects, cluster)
				connections.m[name] = workloadcluster.NewNeverCachingClient(emptyWorker(scheme))
			}
			eligible := []string{"member-b", "member-c"}
			standing := &placementObservations{matches: map[string]bool{"member-b": true, "member-c": true}}
			if tt.edit != nil {
				tt.edit(source, standing, &clusters, &eligible)
			}
			before := source.DeepCopy()
			r, _ := newPlacer(scheme, connections, objects...)
			got, err := r.singleMoveProposal(t.Context(), source, clusters, eligible, standing)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error %v: %s", err, diff)
			}
			if tt.wantErr {
				return
			}
			if diff := cmp.Diff(tt.selected, got.SingleMove.Selected); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff([]int32{tt.desiredA, tt.desiredB}, []int32{got.Assignments["member-a"].DesiredReplicas, got.Assignments["member-b"].DesiredReplicas}); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.pending, got.Assignments["member-b"].HomeInputsPending); diff != "" {
				t.Fatal(diff)
			}
			for _, name := range []string{"member-a", "member-b"} {
				if diff := cmp.Diff(proposal.Assignments[name].CurrentHome, got.Assignments[name].CurrentHome); diff != "" {
					t.Fatalf("occupied member changed: %s", diff)
				}
				if diff := cmp.Diff(proposal.Assignments[name].OriginalReplicas, got.Assignments[name].OriginalReplicas); diff != "" {
					t.Fatalf("original budget changed: %s", diff)
				}
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatalf("source mutated: %s", diff)
			}
		})
	}
}

// singleMoveProposal plans one pass of a bounded replacement: the source
// keeps its chosen cluster and its original minimum while a replacement is
// probed on a matching cluster, and the replacement is selected only once
// it is admitted. One row per rule: what the pass refuses (registrations,
// the standing plan, a zero minimum, a drained replacement with resources
// left), which cluster is selected, and the target each registered cluster
// is given or denied.

// singleMoveFixture is the standing picture: the source placed on member-a
// with a minimum of 3 engines, member-b an active replacement with its copy
// up, member-c a candidate with nothing yet, member-b and member-c matching
// the selector and eligible.
type singleMoveFixture struct {
	source      *v1beta1.InferenceService
	clusters    []v1beta1.WorkloadCluster
	eligible    []string
	standing    *placementObservations
	connections fakeClusters
	scheme      *runtime.Scheme
	objects     []client.Object
}

func newSingleMoveFixture(t *testing.T) *singleMoveFixture {
	t.Helper()
	source, proposal, observations := replacementRaceFixture()
	source.Spec.Engine.MinReplicas = ptr.To(3)
	activeReplacement(&proposal, observations, "member-b", false)
	source.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{
		Mode: v1beta1.PlacementModeSingle, Winner: proposal.Winner, SourceUID: source.UID, SingleMove: proposal.SingleMove.DeepCopy(),
	}}
	f := &singleMoveFixture{source: source, scheme: testScheme(t), connections: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}}
	for _, name := range []string{"member-a", "member-b", "member-c"} {
		allocation := proposal.Assignments[name]
		source.Status.Placement.Candidates = append(source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: name, Allocation: allocation.DeepCopy()})
		f.register(name)
	}
	f.eligible = []string{"member-b", "member-c"}
	f.standing = &placementObservations{matches: map[string]bool{"member-b": true, "member-c": true}}
	return f
}

// register adds a Ready cluster with an empty worker behind it.
func (f *singleMoveFixture) register(name string) {
	cluster := readyWC(name, nil)
	f.clusters = append(f.clusters, *cluster)
	f.objects = append(f.objects, cluster)
	f.connections.m[name] = workloadcluster.NewNeverCachingClient(emptyWorker(f.scheme))
}

// allocation is the standing allocation of the named candidate.
func (f *singleMoveFixture) allocation(name string) *v1beta1.CandidateAllocationStatus {
	for i := range f.source.Status.Placement.Candidates {
		if f.source.Status.Placement.Candidates[i].Cluster == name {
			return f.source.Status.Placement.Candidates[i].Allocation
		}
	}
	return nil
}

// refusingMember puts a cluster whose client refuses every read behind the
// named cluster.
func (f *singleMoveFixture) refusingMember(name string) {
	refusing := fake.NewClientBuilder().WithScheme(f.scheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("the member refuses the read")
		},
	}).Build()
	f.connections.m[name] = workloadcluster.NewNeverCachingClient(refusing)
}

// standingMember puts a serving copy of the source on the named cluster.
func (f *singleMoveFixture) standingMember(t *testing.T, name string) {
	t.Helper()
	f.connections.m[name] = workloadcluster.NewNeverCachingClient(workerWithAdmittedDerived(t, f.scheme))
}

func (f *singleMoveFixture) propose(t *testing.T) (plan.Proposal, error) {
	t.Helper()
	r, _ := newPlacer(f.scheme, f.connections, f.objects...)
	return r.singleMoveProposal(t.Context(), f.source, f.clusters, f.eligible, f.standing)
}

// minimumOf is a placement policy asking for the given engines under the digest.
func minimumOf(digest string, engines int32) *v1beta1.PlacementHomePolicy {
	return &v1beta1.PlacementHomePolicy{InputDigest: digest, ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: engines}}}
}

// wantSingleMoveProposal is the proposal the standing picture yields: the
// chosen cluster keeps its placement and is given no target, the
// replacement and the candidate are given the target resolved from the
// source under the pass's digest.
func wantSingleMoveProposal(digest string) plan.Proposal {
	return plan.Proposal{
		Mode: v1beta1.PlacementModeSingle, Winner: "member-a", PauseSurge: true, InputDigest: digest,
		SingleMove: &v1beta1.PlacementSingleMoveStatus{},
		Assignments: map[string]v1beta1.CandidateAllocationStatus{
			"member-a": {ClusterUID: "member-a-uid", OriginalReplicas: 3, CurrentReplicas: 3, CurrentHome: minimumOf("intent", 3)},
			"member-b": {ClusterUID: "member-b-uid", CurrentReplicas: 3, CurrentHome: minimumOf("intent", 3), DesiredReplicas: 3, DesiredHome: minimumOf(digest, 3), RaceCandidate: true, Matched: true},
			"member-c": {ClusterUID: "member-c-uid", DesiredReplicas: 3, DesiredHome: minimumOf(digest, 3), RaceCandidate: true, Matched: true},
		},
	}
}

// member edits one cluster's assignment in the wanted proposal.
func member(want *plan.Proposal, name string, edit func(a *v1beta1.CandidateAllocationStatus)) {
	a := want.Assignments[name]
	edit(&a)
	want.Assignments[name] = a
}

// noTarget denies the cluster a target.
func noTarget(a *v1beta1.CandidateAllocationStatus) { a.DesiredHome, a.DesiredReplicas = nil, 0 }

// keepsPlacement gives the cluster its current placement as its target.
func keepsPlacement(a *v1beta1.CandidateAllocationStatus) {
	a.DesiredHome, a.DesiredReplicas = a.CurrentHome.DeepCopy(), a.CurrentReplicas
}

// singleMoveRow is one shape of source, clusters and observations.
type singleMoveRow struct {
	name string
	edit func(t *testing.T, f *singleMoveFixture)
	// wantErr is the named error the answer wraps; wantErrText the fragments
	// an error message carries, all of them.
	wantErr     error
	wantErrText []string
	// want edits the proposal the standing picture yields; nil keeps it.
	want func(f *singleMoveFixture, want *plan.Proposal)
}

var singleMoveRows = []singleMoveRow{
	{
		name: "the replacement and the candidate are given the target resolved from the source",
	},
	{
		name: "a cluster outside the eligible set keeps its accepted target and stays pending",
		edit: func(_ *testing.T, f *singleMoveFixture) { f.eligible = nil },
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			for _, name := range []string{"member-b", "member-c"} {
				member(want, name, func(a *v1beta1.CandidateAllocationStatus) {
					a.HomeInputsPending, a.DesiredHome = true, minimumOf("intent", 3)
				})
			}
		},
	},
	{
		name: "the chosen cluster matching the selector again cancels the replacement",
		edit: func(_ *testing.T, f *singleMoveFixture) { f.standing.matches["member-a"] = true },
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			want.SingleMove.Selected = "member-a"
			member(want, "member-a", func(a *v1beta1.CandidateAllocationStatus) { a.Matched = true; keepsPlacement(a) })
			member(want, "member-b", noTarget)
			member(want, "member-c", noTarget)
		},
	},
	{
		name: "a selected chosen cluster whose copy is gone is given a fresh target",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.standing.matches["member-a"] = true
			f.standing.members = map[string]memberObservation{"member-a": {state: memberAbsent}}
			f.eligible = append(f.eligible, "member-a")
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			want.SingleMove.Selected = "member-a"
			member(want, "member-a", func(a *v1beta1.CandidateAllocationStatus) {
				a.Matched = true
				a.CurrentReplicas, a.CurrentHome = 0, nil
				a.DesiredReplicas, a.DesiredHome = 3, minimumOf(want.InputDigest, 3)
			})
			member(want, "member-b", noTarget)
			member(want, "member-c", noTarget)
		},
	},
	{
		name: "a cluster whose resolution fails keeps its target and stays pending",
		edit: func(_ *testing.T, f *singleMoveFixture) { f.refusingMember("member-b") },
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			member(want, "member-b", func(a *v1beta1.CandidateAllocationStatus) {
				a.HomeInputsPending, a.DesiredHome = true, minimumOf("intent", 3)
			})
		},
	},
	{
		name: "a selected cluster that stopped matching gives the selection back to the chosen cluster",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.source.Status.Placement.Plan.SingleMove.Selected = "member-b"
			f.standing.matches["member-b"] = false
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			want.SingleMove.Selected = "member-a"
			member(want, "member-a", keepsPlacement)
			member(want, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.Matched = false; noTarget(a) })
			member(want, "member-c", noTarget)
		},
	},
	{
		name: "an accepted replacement keeps its selection and its placement",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.source.Status.Placement.Plan.Winner = "member-b"
			f.source.Status.Placement.Plan.SingleMove.Selected = "member-b"
			f.allocation("member-b").RaceCandidate = false
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			want.Winner, want.SingleMove.Selected = "member-b", "member-b"
			member(want, "member-a", noTarget)
			member(want, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.RaceCandidate = false; keepsPlacement(a) })
			member(want, "member-c", noTarget)
		},
	},
	{
		name: "a deleting cluster is not matched and is given no target",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.clusters[1].DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			member(want, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.Matched = false; noTarget(a) })
		},
	},
	{
		name: "a new registration joins as a candidate",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.register("member-d")
			f.standing.matches["member-d"] = true
			f.eligible = append(f.eligible, "member-d")
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			want.Assignments["member-d"] = v1beta1.CandidateAllocationStatus{
				ClusterUID: "member-d-uid", RaceCandidate: true, Matched: true, DesiredReplicas: 3, DesiredHome: minimumOf(want.InputDigest, 3),
			}
		},
	},
	{
		name: "a standing candidate whose cluster is not registered keeps its record without a target",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.source.Status.Placement.Candidates = append(f.source.Status.Placement.Candidates, v1beta1.CandidatePlacement{
				Cluster:    "member-d",
				Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "member-d-uid", RaceCandidate: true, DesiredReplicas: 3, DesiredHome: minimumOf("intent", 3)},
			})
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			want.Assignments["member-d"] = v1beta1.CandidateAllocationStatus{ClusterUID: "member-d-uid", RaceCandidate: true}
		},
	},
	{
		name: "a drained replacement with no resources left drops its placement record",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			a := f.allocation("member-c")
			a.CurrentReplicas, a.DrainRequested, a.CurrentHome = 0, true, minimumOf("intent", 0)
		},
		want: func(_ *singleMoveFixture, want *plan.Proposal) {
			member(want, "member-c", func(a *v1beta1.CandidateAllocationStatus) { a.DrainRequested = true; noTarget(a) })
		},
	},
	{
		name: "a drained replacement that still has resources is cleaned up first",
		edit: func(t *testing.T, f *singleMoveFixture) {
			a := f.allocation("member-c")
			a.CurrentReplicas, a.DrainRequested, a.CurrentHome = 0, true, minimumOf("intent", 0)
			f.standingMember(t, "member-c")
		},
		wantErrText: []string{`"member-c" still requires cleanup`},
	},
	{
		name:        "no retained chosen cluster is refused",
		edit:        func(_ *testing.T, f *singleMoveFixture) { f.source.Status.Placement.Plan.Winner = "" },
		wantErrText: []string{"bounded replacement requires a retained"},
	},
	{
		name:        "a registration without a UID is refused",
		edit:        func(_ *testing.T, f *singleMoveFixture) { f.clusters[1].UID = "" },
		wantErrText: []string{"requires distinct identified registrations"},
	},
	{
		name:        "two registrations of one name are refused",
		edit:        func(_ *testing.T, f *singleMoveFixture) { f.clusters = append(f.clusters, f.clusters[1]) },
		wantErrText: []string{"requires distinct identified registrations"},
	},
	{
		name: "a plan of another mode is refused",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.source.Status.Placement.Cluster = "member-a"
			f.source.Status.Placement.Plan.Mode = v1beta1.PlacementModeAll
		},
		wantErrText: []string{"requires accepted Single authority"},
	},
	{
		name:        "a plan of another source is refused",
		edit:        func(_ *testing.T, f *singleMoveFixture) { f.source.Status.Placement.Plan.SourceUID = "older-source" },
		wantErrText: []string{"requires accepted Single authority"},
	},
	{
		name:        "a standing candidate without an allocation is refused",
		edit:        func(_ *testing.T, f *singleMoveFixture) { f.source.Status.Placement.Candidates[1].Allocation = nil },
		wantErrText: []string{"lacks allocation authority"},
	},
	{
		name:        "a registration whose UID changed is refused",
		edit:        func(_ *testing.T, f *singleMoveFixture) { f.clusters[1].UID = "replacement-uid" },
		wantErrText: []string{`member "member-b"`, "changed"},
	},
	{
		name: "a zero minimum on the standing placement is refused",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.allocation("member-a").CurrentHome.ReplicaFloors[0].Replicas = 0
		},
		wantErr: errPositiveMovementFloor,
	},
	{
		name:    "a zero minimum on a resolved target is refused",
		edit:    func(_ *testing.T, f *singleMoveFixture) { f.source.Spec.Engine.MinReplicas = ptr.To(0) },
		wantErr: errPositiveMovementFloor,
	},
	{
		name: "a chosen cluster without a plan and without a standing copy is refused",
		edit: func(_ *testing.T, f *singleMoveFixture) {
			f.source.Status.Placement = &v1beta1.PlacementStatus{Cluster: "member-a"}
		},
		wantErrText: []string{"has no verified full"},
	},
	{
		name: "a chosen cluster without a plan adopts its standing copy",
		edit: func(t *testing.T, f *singleMoveFixture) {
			f.source.Status.Placement = &v1beta1.PlacementStatus{Cluster: "member-a"}
			f.standingMember(t, "member-a")
		},
		want: func(f *singleMoveFixture, want *plan.Proposal) {
			served := &v1beta1.InferenceService{}
			if err := f.connections.m["member-a"].Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, served); err != nil {
				panic(err)
			}
			adopted := minimumOf(string(served.UID)+"/"+served.ResourceVersion, 1)
			want.Assignments["member-a"] = v1beta1.CandidateAllocationStatus{ClusterUID: "member-a-uid", OriginalReplicas: 1, CurrentReplicas: 1, CurrentHome: adopted}
			member(want, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas, a.CurrentHome = 0, nil })
		},
	},
}

var digestShape = regexp.MustCompile(`^[0-9a-f]{64}$`)

func TestSingleMoveProposalRules(t *testing.T) {
	for _, row := range singleMoveRows {
		t.Run(row.name, func(t *testing.T) {
			f := newSingleMoveFixture(t)
			if row.edit != nil {
				row.edit(t, f)
			}
			before := f.source.DeepCopy()

			got, err := f.propose(t)

			if diff := cmp.Diff(before, f.source); diff != "" {
				t.Errorf("the source changed (-before +after):\n%s", diff)
			}
			if row.wantErr != nil || len(row.wantErrText) > 0 {
				requireRefusal(t, row, err)
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			requireProposal(t, f, row, before, got)
		})
	}
}

// requireRefusal checks that the answer is the refusal the row names.
func requireRefusal(t *testing.T, row singleMoveRow, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("no error, want %v %q", row.wantErr, row.wantErrText)
	}
	if row.wantErr != nil && !errors.Is(err, row.wantErr) {
		t.Errorf("error %q does not wrap %q", err, row.wantErr)
	}
	for _, text := range row.wantErrText {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("error %q does not carry %q", err, text)
		}
	}
}

// requireProposal checks that the proposal is the one the row wants, with a
// well-formed digest and a move record of its own.
func requireProposal(t *testing.T, f *singleMoveFixture, row singleMoveRow, before *v1beta1.InferenceService, got plan.Proposal) {
	t.Helper()
	if !digestShape.MatchString(got.InputDigest) {
		t.Errorf("digest %q is not 64 hex characters", got.InputDigest)
	}
	want := wantSingleMoveProposal(got.InputDigest)
	if row.want != nil {
		row.want(f, &want)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("proposal (-want +got):\n%s", diff)
	}
	// The proposal's move record is a copy of the plan's, not the same object.
	got.SingleMove.Selected = "changed"
	if diff := cmp.Diff(before, f.source); diff != "" {
		t.Errorf("the proposal shares the source's move record (-before +after):\n%s", diff)
	}
}

// TestSingleMoveProposalDigest holds what the pass's digest covers: the
// source spec, its labels, the annotations that carry placement intent and
// the matched clusters; the cleanup release request is not intent.
func TestSingleMoveProposalDigest(t *testing.T) {
	digestOf := func(t *testing.T, edit func(f *singleMoveFixture)) string {
		t.Helper()
		f := newSingleMoveFixture(t)
		if edit != nil {
			edit(f)
		}
		got, err := f.propose(t)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return got.InputDigest
	}
	same := digestOf(t, nil)
	for _, tc := range []struct {
		name    string
		edit    func(f *singleMoveFixture)
		changes bool
	}{
		{name: "the same picture gives the same digest"},
		{name: "a spec change moves the digest", changes: true, edit: func(f *singleMoveFixture) { f.source.Spec.Engine.MinReplicas = ptr.To(4) }},
		{name: "a label change moves the digest", changes: true, edit: func(f *singleMoveFixture) { f.source.Labels = map[string]string{"team": "a"} }},
		{name: "an annotation moves the digest", changes: true, edit: func(f *singleMoveFixture) { f.source.Annotations = map[string]string{"example.com/note": "a"} }},
		{name: "the cleanup release request does not move the digest", edit: func(f *singleMoveFixture) {
			f.source.Annotations = map[string]string{constants.PlacementReleaseCleanupWaitAnnotation: "1"}
		}},
		{name: "a change of the matched clusters moves the digest", changes: true, edit: func(f *singleMoveFixture) { f.standing.matches["member-c"] = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := digestOf(t, tc.edit)
			if (got != same) != tc.changes {
				t.Errorf("digest %s, baseline %s, want changed=%v", got, same, tc.changes)
			}
		})
	}
}

// raceNow is the instant every row runs at; a grant records it on the
// replacement it starts, truncated to the microsecond the status keeps.
var raceNow = time.Unix(1000, 0).UTC()

// raceStarted is the start time a grant writes on a replacement at raceNow.
func raceStarted() *metav1.MicroTime {
	return ptr.To(metav1.NewMicroTime(raceNow.Truncate(time.Microsecond)))
}

// raceWant is the whole result of one pass: the step handed back and the
// plan as the pass leaves it. Every row states all of it.
type raceWant struct {
	step        allocation.Step
	assignments map[string]v1beta1.CandidateAllocationStatus
	selected    string
	cursor      string
}

// raceRow is one rule of the bounded replacement race. edit shapes the
// fixture before the pass; want edits the expected result, which starts
// from the edited plan with no step written.
type raceRow struct {
	name string
	edit func(s *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation)
	want func(w *raceWant)
}

// raceTargets is the step's targets for the three members of the fixture.
func raceTargets(a, b, c int32) map[string]int32 {
	return map[string]int32{"member-a": a, "member-b": b, "member-c": c}
}

// raceAssign edits one member's expected allocation in place.
func raceAssign(w *raceWant, name string, edit func(a *v1beta1.CandidateAllocationStatus)) {
	a := w.assignments[name]
	edit(&a)
	w.assignments[name] = a
}

// raceGranted is the write a grant leaves on a replacement.
func raceGranted(a *v1beta1.CandidateAllocationStatus) { a.ReplacementStartedAt = raceStarted() }

// raceNoTarget is the write that takes a replacement's target away.
func raceNoTarget(a *v1beta1.CandidateAllocationStatus) { a.DesiredHome, a.DesiredReplicas = nil, 0 }

// raceDrained is a drained replacement: its target gone, its pods still counted.
func raceDrained(w *raceWant, name string) {
	w.step.Targets[name] = 0
	w.step.Drain = append(w.step.Drain, name)
	raceAssign(w, name, raceNoTarget)
}

// raceMinimums gives the chosen cluster and the two replacements the
// minimums the row names, the chosen cluster serving its own.
func raceMinimums(p *plan.Proposal, o map[string]plannedMemberObservation, original, b, c int32) {
	for name, minimum := range map[string]int32{"member-a": original, "member-b": b, "member-c": c} {
		a := p.Assignments[name]
		policy := &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: minimum}}}
		if name == "member-a" {
			a.OriginalReplicas, a.CurrentReplicas, a.CurrentHome = minimum, minimum, policy
			h := o[name]
			h.MemberState.Ready, h.MemberState.Occupied = minimum, minimum
			o[name] = h
		} else {
			a.DesiredReplicas, a.DesiredHome = minimum, policy
		}
		p.Assignments[name] = a
	}
}

var raceRows = []raceRow{
	{name: "the first replacement in name order is granted and the cursor moves to it", want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
		raceAssign(w, "member-b", raceGranted)
		w.cursor = "member-b"
	}},
	{name: "the grant order starts after the cursor", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, _ map[string]plannedMemberObservation) {
		p.SingleMove.Cursor = "member-b"
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 3), Reason: "SurgeBudgetExhausted"}
		raceAssign(w, "member-c", raceGranted)
		w.cursor = "member-c"
	}},
	{name: "an admitted replacement at its target is selected and the rest lose their targets", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", true)
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "ReplacementNotReady"}
		raceAssign(w, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.RaceCandidate = false })
		raceAssign(w, "member-c", raceNoTarget)
		w.selected = "member-b"
	}},
	{name: "two admitted replacements: the first in name order is selected", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", true)
		activeReplacement(p, o, "member-c", true)
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 3), Reason: "ReplacementNotReady"}
		raceAssign(w, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.RaceCandidate = false })
		raceAssign(w, "member-c", raceNoTarget)
		w.selected = "member-b"
	}},
	{name: "selection comes before the unknown-member check", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", true)
		o["member-c"] = plannedMemberObservation{}
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "ReplacementNotReady"}
		raceAssign(w, "member-b", func(a *v1beta1.CandidateAllocationStatus) { a.RaceCandidate = false })
		raceAssign(w, "member-c", raceNoTarget)
		w.selected = "member-b"
	}},
	{name: "an admitted replacement whose inputs are pending is not selected", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", true)
		a := p.Assignments["member-b"]
		a.HomeInputsPending = true
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "a terminal replacement is not selected", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", true)
		h := o["member-b"]
		h.Terminal = true
		o["member-b"] = h
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "a replacement still admitting is not selected and holds the budget", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", false)
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "an unknown member stops the pass", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		o["member-c"] = plannedMemberObservation{}
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 0), Reason: "ObservationUnknown"}
	}},
	{name: "a chosen cluster that served and is absent is scaled to zero first", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		o["member-a"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(0, 0, 0), Reason: "AwaitingMemberConvergence"}
	}},
	{name: "a chosen cluster at zero releases its budget to two replacements", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		o["member-a"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
		a := p.Assignments["member-a"]
		a.CurrentReplicas, a.CurrentHome = 0, nil
		p.Assignments["member-a"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(0, 3, 3), Reason: "AwaitingMemberConvergence"}
		raceAssign(w, "member-b", raceGranted)
		raceAssign(w, "member-c", raceGranted)
		w.cursor = "member-c"
	}},
	{name: "a member that has not acknowledged the pause blocks growth", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		h := o["member-a"]
		h.PauseAcknowledged = false
		o["member-a"] = h
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 0), Reason: "AwaitingSurgePause"}
	}},
	{name: "a replacement at zero and absent forgets its placement and may be granted again", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, _ map[string]plannedMemberObservation) {
		a := p.Assignments["member-b"]
		a.CurrentHome, a.DrainRequested = a.DesiredHome.DeepCopy(), true
		a.ReplacementStartedAt = ptr.To(metav1.NewMicroTime(raceNow.Add(-time.Hour)))
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
		raceAssign(w, "member-b", func(a *v1beta1.CandidateAllocationStatus) {
			a.CurrentHome, a.DrainRequested = nil, false
			raceGranted(a)
		})
		w.cursor = "member-b"
	}},
	{name: "a replacement past its timeout is drained", edit: func(s *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		s.Spec.Placement.ReplacementTimeout = &metav1.Duration{Duration: time.Minute}
		activeReplacement(p, o, "member-b", false)
		a := p.Assignments["member-b"]
		a.ReplacementStartedAt = ptr.To(metav1.NewMicroTime(raceNow.Add(-2 * time.Minute)))
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "AwaitingMemberCleanup"}
		raceDrained(w, "member-b")
	}},
	{name: "a replacement inside its timeout keeps its pods", edit: func(s *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		s.Spec.Placement.ReplacementTimeout = &metav1.Duration{Duration: time.Minute}
		activeReplacement(p, o, "member-b", false)
		a := p.Assignments["member-b"]
		a.ReplacementStartedAt = ptr.To(metav1.NewMicroTime(raceNow.Add(-30 * time.Second)))
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "a replacement without a target is drained", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", false)
		a := p.Assignments["member-b"]
		a.DesiredReplicas = 0
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "AwaitingMemberCleanup"}
		raceDrained(w, "member-b")
	}},
	{name: "a replacement whose target changed is drained before another grant", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", false)
		p.Assignments["member-b"].DesiredHome.InputDigest = "changed-intent"
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "AwaitingMemberCleanup"}
		raceDrained(w, "member-b")
	}},
	{name: "a changed target with inputs pending is kept", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		activeReplacement(p, o, "member-b", false)
		a := p.Assignments["member-b"]
		a.HomeInputsPending = true
		a.DesiredHome.InputDigest = "changed-intent"
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 3, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "a rollout reservation charges the budget", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		h := o["member-a"]
		h.RolloutReserved = 1
		o["member-a"] = h
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "occupancy above the planned count charges the budget", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		h := o["member-a"]
		h.MemberState.Occupied = 4
		o["member-a"] = h
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 0), Reason: "SurgeBudgetExhausted"}
	}},
	{name: "a smaller first replacement bounds the later ones", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		raceMinimums(p, o, 2, 1, 4)
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(2, 1, 0), Reason: "SurgeBudgetExhausted"}
		raceAssign(w, "member-b", raceGranted)
		w.cursor = "member-b"
	}},
	{name: "a larger replacement sets the budget it fits in", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, o map[string]plannedMemberObservation) {
		raceMinimums(p, o, 2, 4, 4)
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(2, 4, 0), Reason: "SurgeBudgetExhausted"}
		raceAssign(w, "member-b", raceGranted)
		w.cursor = "member-b"
	}},
	{name: "a replacement that is not eligible gets no grant", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		o["member-b"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 3), Reason: "AwaitingMemberConvergence"}
		raceAssign(w, "member-c", raceGranted)
		w.cursor = "member-c"
	}},
	{name: "a replacement whose cluster still holds something gets no grant", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		o["member-b"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Eligible: true}, PauseAcknowledged: true}
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 3), Reason: "AwaitingMemberConvergence"}
		raceAssign(w, "member-c", raceGranted)
		w.cursor = "member-c"
	}},
	{name: "a replacement without a resolved target gets no grant", edit: func(_ *v1beta1.InferenceService, p *plan.Proposal, _ map[string]plannedMemberObservation) {
		a := p.Assignments["member-b"]
		a.DesiredHome = nil
		p.Assignments["member-b"] = a
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 3), Reason: "AwaitingMemberConvergence"}
		raceAssign(w, "member-c", raceGranted)
		w.cursor = "member-c"
	}},
	{name: "with no replacement to grant the pass awaits admission", edit: func(_ *v1beta1.InferenceService, _ *plan.Proposal, o map[string]plannedMemberObservation) {
		o["member-b"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
		o["member-c"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
	}, want: func(w *raceWant) {
		w.step = allocation.Step{Targets: raceTargets(3, 0, 0), Reason: "AwaitingReplacementAdmission"}
	}},
}

// TestAdvanceSingleRaceRules holds every rule of one pass of the bounded
// replacement race: what the step says, which replacement is selected,
// where the cursor rests and what each member's allocation reads after
// the pass. The source is never written.
func TestAdvanceSingleRaceRules(t *testing.T) {
	for _, row := range raceRows {
		t.Run(row.name, func(t *testing.T) {
			s, p, o := replacementRaceFixture()
			if row.edit != nil {
				row.edit(s, &p, o)
			}
			want := raceWant{assignments: make(map[string]v1beta1.CandidateAllocationStatus, len(p.Assignments)), cursor: p.SingleMove.Cursor}
			for name, a := range p.Assignments {
				want.assignments[name] = *a.DeepCopy()
			}
			row.want(&want)
			before := s.DeepCopy()

			got, err := advanceSingleRace(s, o, &p, raceNow)
			if err != nil {
				t.Fatalf("advanceSingleRace: %v", err)
			}
			if diff := cmp.Diff(want.step, got); diff != "" {
				t.Errorf("step (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(want.assignments, p.Assignments); diff != "" {
				t.Errorf("assignments (-want +got):\n%s", diff)
			}
			if p.SingleMove.Selected != want.selected || p.SingleMove.Cursor != want.cursor {
				t.Errorf("selected %q cursor %q, want %q and %q", p.SingleMove.Selected, p.SingleMove.Cursor, want.selected, want.cursor)
			}
			if p.Winner != "member-a" {
				t.Errorf("chosen cluster %q, want member-a", p.Winner)
			}
			if diff := cmp.Diff(before, s); diff != "" {
				t.Errorf("the source was written (-before +after):\n%s", diff)
			}
		})
	}
}

func TestSingleRestorationRequiresPhysicalAbsence(t *testing.T) {
	for _, tt := range []struct {
		name      string
		edit      func(*plannedObservationFixture, *placementObservations, *[]string)
		resources bool
		restore   bool
		wantErr   bool
	}{
		{name: "absent original resolves fresh policy", restore: true},
		{name: "restart retains original budget after release", restore: true, edit: func(f *plannedObservationFixture, _ *placementObservations, _ *[]string) {
			a := f.source.Status.Placement.Candidates[0].Allocation
			a.CurrentReplicas, a.CurrentHome = 0, nil
		}},
		{name: "unknown original retains current policy", edit: func(_ *plannedObservationFixture, o *placementObservations, _ *[]string) {
			o.members["member-a"] = memberObservation{state: memberUnknown}
		}},
		{name: "member reappeared after initial observation", resources: true},
		{name: "terminating member retains authority", resources: true, edit: func(f *plannedObservationFixture, _ *placementObservations, _ *[]string) {
			f.member.Finalizers = []string{"example.com/cleanup"}
			f.member.DeletionTimestamp = ptr.To(metav1.Now())
		}},
		{name: "remaining components retain authority", resources: true, edit: func(f *plannedObservationFixture, _ *placementObservations, _ *[]string) {
			f.member = nil
		}},
		{name: "orphan pod cannot prove absence", resources: true, wantErr: true, edit: func(f *plannedObservationFixture, _ *placementObservations, _ *[]string) {
			f.member, f.resources.ir = nil, nil
		}},
		{name: "failed pod inventory holds restoration", wantErr: true, edit: func(f *plannedObservationFixture, _ *placementObservations, _ *[]string) {
			f.intercept.List = func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.PodList); ok {
					return fmt.Errorf("pod inventory unavailable")
				}
				return cl.List(ctx, list, opts...)
			}
		}},
		{name: "ineligible original cannot be recreated", wantErr: true, edit: func(_ *plannedObservationFixture, _ *placementObservations, eligible *[]string) {
			*eligible = nil
		}},
		{name: "unresolved new floor holds restoration", wantErr: true, edit: func(f *plannedObservationFixture, _ *placementObservations, _ *[]string) {
			f.source.Spec.Engine.MinReplicas = ptr.To(0)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := observationFixture(t)
			source := fixture.source
			source.Spec.Placement.Mode, source.Spec.Placement.Split = v1beta1.PlacementModeSingle, nil
			source.Spec.Engine.MinReplicas = ptr.To(2)
			source.Status.Placement.Plan.Mode, source.Status.Placement.Plan.Winner = v1beta1.PlacementModeSingle, "member-a"
			source.Status.Placement.Plan.SingleMove = &v1beta1.PlacementSingleMoveStatus{Selected: "member-b"}
			a := source.Status.Placement.Candidates[0].Allocation
			a.OriginalReplicas = 1
			a.CurrentHome = &v1beta1.PlacementHomePolicy{InputDigest: "accepted-intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 1}}}
			a.DesiredReplicas, a.DesiredHome = 0, nil
			b := a.DeepCopy()
			b.ClusterUID, b.OriginalReplicas = "member-b-uid", 0
			b.DesiredReplicas, b.DesiredHome = 1, b.CurrentHome.DeepCopy()
			source.Status.Placement.Candidates = append(source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: "member-b", Allocation: b})
			standing := &placementObservations{matches: map[string]bool{"member-a": true}, members: map[string]memberObservation{"member-a": {state: memberAbsent}}}
			eligible := []string{"member-a"}
			if tt.edit != nil {
				tt.edit(&fixture, standing, &eligible)
			}
			scheme := testScheme(t)
			worker := emptyWorker(scheme)
			if tt.resources {
				var objects []client.Object
				if fixture.member != nil {
					objects = append(objects, fixture.member)
				}
				if fixture.resources.ir != nil {
					objects = append(objects, fixture.resources.ir)
				}
				for i := range fixture.resources.pods {
					objects = append(objects, &fixture.resources.pods[i])
				}
				for _, object := range objects {
					if err := worker.Create(t.Context(), object); err != nil {
						t.Fatal(err)
					}
				}
			}
			connections := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
				"member-a": workloadcluster.NewNeverCachingClient(fakeclient.Wrap(t, worker, fakeclient.WithInterceptors(fixture.intercept))),
				"member-b": workloadcluster.NewNeverCachingClient(emptyWorker(scheme)),
			}}
			clusters := []v1beta1.WorkloadCluster{*readyWC("member-a", nil), *readyWC("member-b", nil)}
			r, _ := newPlacer(scheme, connections, &clusters[0], &clusters[1])
			before := source.DeepCopy()
			got, err := r.singleMoveProposal(t.Context(), source, clusters, eligible, standing)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error %v: %s", err, diff)
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatalf("source mutated: %s", diff)
			}
			if tt.wantErr {
				return
			}
			want := *before.Status.Placement.Candidates[0].Allocation.DeepCopy()
			want.Matched = true
			want.DesiredReplicas, want.DesiredHome = want.CurrentReplicas, want.CurrentHome.DeepCopy()
			if tt.restore {
				want.CurrentReplicas, want.CurrentHome = 0, nil
				want.DesiredReplicas = 2
				want.DesiredHome = &v1beta1.PlacementHomePolicy{InputDigest: got.InputDigest, ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 2}}}
			}
			if diff := cmp.Diff(want, got.Assignments["member-a"]); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff("member-a", got.SingleMove.Selected); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(int32(0), got.Assignments["member-b"].DesiredReplicas); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}
