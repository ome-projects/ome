package placement

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement/allocation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestAllPlanSurvivesMemberStatusUpdates(t *testing.T) {
	for _, tt := range []struct {
		name  string
		floor *int
	}{
		{name: "inherited runtime floor"},
		{name: "explicit service floor", floor: ptr.To(3)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeAll)
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
				t.Fatal(err)
			}
			f.source.Spec.Engine.MinReplicas = tt.floor
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			source := f.reconcile(t)
			want := source.Status.Placement.Plan.DeepCopy()
			for name, cl := range f.workers {
				reads := 0
				watched := fakeclient.Wrap(t, cl, fakeclient.EditedRead(func(member *v1beta1.InferenceService) {
					reads++
					member.ResourceVersion = strconv.Itoa(reads)
					member.Status.ObservedGeneration = int64(reads)
				}))
				f.connections.m[name] = workloadcluster.NewNeverCachingClient(watched)
			}
			for range 3 {
				proposal, _, err := f.reconciler.allProposal(t.Context(), source, f.clusters, []string{"member-a", "member-b"})
				if err != nil {
					t.Fatal(err)
				}
				for name, assignment := range proposal.Assignments {
					if diff := cmp.Diff(false, assignment.HomeInputsPending); diff != "" {
						t.Fatalf("%s member resolution (-want +got):\n%s", name, diff)
					}
				}
				source, err = (plan.Store{Client: f.reconciler.Client, Reader: f.reconciler.APIReader}).Persist(t.Context(), source, proposal)
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(want, source.Status.Placement.Plan); diff != "" {
					t.Fatalf("accepted plan changed (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestAllPlanInitialApplication(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*testing.T, *backendFixture)
		want map[string]int32
	}{
		{name: "full source policy on every member", want: map[string]int32{"member-a": 3, "member-b": 3}},
		{name: "zero floor retains every full-policy member", edit: func(_ *testing.T, f *backendFixture) {
			f.source.Spec.Engine.MinReplicas = ptr.To(0)
		}, want: map[string]int32{"member-a": 0, "member-b": 0}},
		{name: "zero floor progresses independently of an unreachable peer", edit: func(_ *testing.T, f *backendFixture) {
			f.source.Spec.Engine.MinReplicas = ptr.To(0)
			delete(f.connections.m, "member-b")
		}, want: map[string]int32{"member-a": 0}},
		{name: "mixed inherited floors retain the full per-member policy", edit: func(t *testing.T, f *backendFixture) {
			f.source.Spec.Engine.MinReplicas = nil
			for name, cl := range f.workers {
				rt := backendTestRuntime()
				if err := cl.Get(t.Context(), client.ObjectKeyFromObject(rt), rt); err != nil {
					t.Fatal(err)
				}
				floor := 0
				if name == "member-b" {
					floor = 3
				}
				rt.Spec.EngineConfig = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(floor)}}
				if err := cl.Update(t.Context(), rt); err != nil {
					t.Fatal(err)
				}
			}
		}, want: map[string]int32{"member-a": 0, "member-b": 3}},
		{name: "unreachable matched peer permits independent provisioning", edit: func(_ *testing.T, f *backendFixture) { delete(f.connections.m, "member-b") }, want: map[string]int32{"member-a": 3}},
		{name: "runtime floor remains inherited", edit: func(t *testing.T, f *backendFixture) {
			f.source.Spec.Engine.MinReplicas = nil
			for _, cl := range f.workers {
				rt := backendTestRuntime()
				if err := cl.Get(t.Context(), client.ObjectKeyFromObject(rt), rt); err != nil {
					t.Fatal(err)
				}
				rt.Spec.EngineConfig = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}}
				if err := cl.Update(t.Context(), rt); err != nil {
					t.Fatal(err)
				}
			}
		}, want: map[string]int32{"member-a": 3, "member-b": 3}},
		{name: "unresolved member floor holds only that member", edit: func(t *testing.T, f *backendFixture) {
			b := f.workers["member-b"]
			unresolved := backendTestRuntime()
			if err := b.Get(t.Context(), client.ObjectKeyFromObject(unresolved), unresolved); err != nil {
				t.Fatal(err)
			}
			unresolved.Spec.EngineConfig = nil
			if err := b.Update(t.Context(), unresolved); err != nil {
				t.Fatal(err)
			}

			f.source.Spec.Engine.MinReplicas = nil
			cl := f.workers["member-a"]
			rt := backendTestRuntime()
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(rt), rt); err != nil {
				t.Fatal(err)
			}
			rt.Spec.EngineConfig = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}}
			if err := cl.Update(t.Context(), rt); err != nil {
				t.Fatal(err)
			}
		}, want: map[string]int32{"member-a": 3}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeAll)
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
				t.Fatal(err)
			}
			f.source.Spec.Engine.MinReplicas = ptr.To(3)
			f.source.Spec.Engine.MaxReplicas = 9
			if tt.edit != nil {
				tt.edit(t, f)
			}
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			// A member Create must observe the complete accepted allocation first.
			for name, cl := range f.workers {
				if _, ok := f.connections.m[name]; !ok {
					continue
				}
				watched := fakeclient.Wrap(t, cl, fakeclient.WithInterceptors(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*v1beta1.InferenceService); ok {
						live := &v1beta1.InferenceService{}
						if err := f.reconciler.Get(ctx, client.ObjectKeyFromObject(f.source), live); err != nil {
							return err
						}
						if live.Status.Placement == nil || live.Status.Placement.Plan == nil {
							t.Fatal("member write preceded persisted authority")
						}
					}
					return c.Create(ctx, obj, opts...)
				}}))
				f.connections.m[name] = workloadcluster.NewNeverCachingClient(watched)
			}
			if _, err := f.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)}); err != nil {
				t.Fatal(err)
			}
			live := &v1beta1.InferenceService{}
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), live); err != nil {
				t.Fatal(err)
			}
			got := map[string]int32{}
			for name, cl := range f.workers {
				member := &v1beta1.InferenceService{}
				err := cl.Get(t.Context(), client.ObjectKeyFromObject(f.source), member)
				if apierrors.IsNotFound(err) {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				p, err := protocol.FromDerived(member)
				if err != nil || p == nil {
					t.Fatalf("missing full-policy authority: %v", err)
				}
				count, err := protocol.ValidateReplicaFloors(p.ReplicaFloors)
				if err != nil {
					t.Fatal(err)
				}
				got[name] = count
				if diff := cmp.Diff(f.source.Spec.Engine, member.Spec.Engine); diff != "" {
					t.Fatalf("full policy changed: %s", diff)
				}
				if diff := cmp.Diff(live.Status.Placement.Plan.ID, p.PlanID); diff != "" {
					t.Fatal(diff)
				}
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestAllPlanWholeMemberBudget(t *testing.T) {
	for _, tt := range []struct {
		name   string
		edit   func(*v1beta1.InferenceService, map[string]plannedMemberObservation)
		wantB  int32
		reason string
	}{
		{name: "complete member fits", wantB: 3, reason: "AwaitingMemberConvergence"},
		{name: "existing rollout shares allowance", edit: func(_ *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			h := o["a"]
			h.RolloutReserved = 1
			o["a"] = h
		}, reason: "SurgeBudgetExhausted"},
		{name: "pause required on standing member", edit: func(_ *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			h := o["a"]
			h.PauseAcknowledged = false
			o["a"] = h
		}, reason: "AwaitingSurgePause"},
		{name: "unknown inventory cannot fund movement", edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates[0].Allocation.InventoryPending = true
		}, reason: "AwaitingHomeInputs"},
		{name: "unreadable runtime retains authority but holds movement", edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates[1].Allocation.HomeInputsPending = true
		}, reason: "AwaitingHomeInputs"},
		{name: "unresolved target holds movement", edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates[1].Allocation.DesiredHome.InputDigest = "old-intent"
		}, reason: "AwaitingHomeInputs"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policy := &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 3}}}
			s := srcISVCMode(v1beta1.PlacementModeAll, "")
			s.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeAll, InputDigest: "intent", AssignedReplicas: 3, PauseSurge: true}, Candidates: []v1beta1.CandidatePlacement{
				{Cluster: "a", Allocation: &v1beta1.CandidateAllocationStatus{CurrentHome: policy.DeepCopy(), OriginalReplicas: 3, CurrentReplicas: 3}},
				{Cluster: "b", Allocation: &v1beta1.CandidateAllocationStatus{DesiredHome: policy.DeepCopy(), DesiredReplicas: 3, Matched: true}},
			}}
			o := map[string]plannedMemberObservation{
				"a": {MemberState: allocation.MemberState{Known: true, Applied: true, Routable: true, Ready: 3, Occupied: 3}, PauseAcknowledged: true},
				"b": {MemberState: allocation.MemberState{Known: true, Absent: true, Eligible: true}},
			}
			if tt.edit != nil {
				tt.edit(s, o)
			}
			got, err := advanceSplitPlan(s, o)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(map[string]int32{"a": 3, "b": tt.wantB}, got.Targets); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.reason, got.Reason); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestAllInventoryRecoveryAcceptsRetarget(t *testing.T) {
	for _, failure := range []string{"disconnected member", "unreadable member inventory"} {
		t.Run(failure, func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeAll)
			connected := f.connections.m["member-b"]
			if failure == "disconnected member" {
				delete(f.connections.m, "member-b")
			} else {
				unreadable := fakeclient.Wrap(t, f.workers["member-b"], fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("member inventory unavailable")).OnKind(&v1beta1.InferenceReplicaList{}))
				f.connections.m["member-b"] = workloadcluster.NewNeverCachingClient(unreadable)
			}
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
				t.Fatal(err)
			}
			f.source.Spec.Engine.MinReplicas = ptr.To(3)
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			initial := f.reconcile(t)
			original := initial.Status.Placement.Plan.AdoptionDigest
			if original == "" {
				t.Fatal("unknown member inventory was treated as complete")
			}
			if err := f.workers["member-a"].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); err != nil {
				t.Fatalf("independent member was not provisioned: %v", err)
			}
			wc := readyWC("member-c", nil)
			if err := f.reconciler.Create(t.Context(), wc); err != nil {
				t.Fatal(err)
			}
			worker := emptyWorker(f.reconciler.Scheme())
			f.connections.m[wc.Name] = workloadcluster.NewNeverCachingClient(worker)
			held := f.reconcile(t)
			if diff := cmp.Diff(original, held.Status.Placement.Plan.AdoptionDigest); diff != "" {
				t.Fatal(diff)
			}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
				t.Fatalf("retarget created a destination before inventory completed: %v", err)
			}

			f.connections.m["member-b"] = connected
			recovered := f.reconcile(t)
			if diff := cmp.Diff("", recovered.Status.Placement.Plan.AdoptionDigest); diff != "" {
				t.Fatalf("inventory hold survived recovery (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(int64(9), recovered.Status.Placement.Plan.AssignedReplicas); diff != "" {
				t.Fatal(diff)
			}
			got := map[string]v1beta1.CandidateAllocationStatus{}
			for _, candidate := range recovered.Status.Placement.Candidates {
				allocation := candidate.Allocation
				if allocation == nil || allocation.DesiredHome == nil {
					t.Fatalf("%s has no desired member policy", candidate.Cluster)
				}
				if diff := cmp.Diff(recovered.Status.Placement.Plan.InputDigest, allocation.DesiredHome.InputDigest); diff != "" {
					t.Fatal(diff)
				}
				got[candidate.Cluster] = v1beta1.CandidateAllocationStatus{
					OriginalReplicas: allocation.OriginalReplicas, CurrentReplicas: allocation.CurrentReplicas,
					DesiredReplicas: allocation.DesiredReplicas, InventoryPending: allocation.InventoryPending,
					HomeInputsPending: allocation.HomeInputsPending,
				}
			}
			want := map[string]v1beta1.CandidateAllocationStatus{
				"member-a": {CurrentReplicas: 3, DesiredReplicas: 3},
				"member-b": {DesiredReplicas: 3},
				"member-c": {DesiredReplicas: 3},
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Fatalf("recovered plan changed its original budget (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFullPolicyPausePreservesAcceptedFloor(t *testing.T) {
	for _, tt := range []struct {
		name    string
		pause   bool
		initial *int
		want    *int
	}{
		{name: "inherited floor frozen during pause", pause: true, want: ptr.To(2)},
		{name: "changed member floor frozen during pause", pause: true, initial: ptr.To(8), want: ptr.To(2)},
		{name: "release preserves inheritance", pause: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedTestSource()
			source.Status.Placement.Plan.PauseSurge = tt.pause
			a := source.Status.Placement.Candidates[0].Allocation
			a.CurrentHome = &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 2}}}
			member := DeriveISVC(source, "", "")
			member.UID = "member-uid"
			member.Spec.Engine.MinReplicas = tt.initial
			member.Spec.Engine.MaxReplicas = 9
			worker := emptyWorker(testScheme(t))
			if err := worker.Create(t.Context(), member); err != nil {
				t.Fatal(err)
			}
			connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, _ := newPlacer(testScheme(t), connections, source, plannedTestRegistration())
			if err := r.syncPlannedPolicy(t.Context(), source, source.Status.Placement.Candidates[0]); err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(member), got); err != nil {
				t.Fatal(err)
			}
			want := member.Spec.DeepCopy()
			want.Engine.MinReplicas = tt.want
			if diff := cmp.Diff(want, &got.Spec); diff != "" {
				t.Fatal(diff)
			}
			policy, err := protocol.FromDerived(got)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(a.CurrentHome.ReplicaFloors, policy.ReplicaFloors); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestAllUnknownRuntimeRetainsDesiredAuthority(t *testing.T) {
	f := newBackendFixture(t, v1beta1.PlacementModeAll)
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas = ptr.To(3)
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)}
	if _, err := f.reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler.Get(t.Context(), request.NamespacedName, f.source); err != nil {
		t.Fatal(err)
	}
	before := f.source.Status.Placement.Candidates[0].Allocation.DeepCopy()
	if err := f.workers["member-a"].Delete(t.Context(), backendTestRuntime()); err != nil {
		t.Fatal(err)
	}
	proposal, _, err := f.reconciler.allProposal(t.Context(), f.source, f.clusters, []string{"member-a", "member-b"})
	if err != nil {
		t.Fatal(err)
	}
	got := proposal.Assignments["member-a"]
	if !got.HomeInputsPending {
		t.Fatal("failed runtime read retained movement authority")
	}
	if diff := cmp.Diff(before.DesiredHome, got.DesiredHome); diff != "" {
		t.Fatalf("last desired authority lost: %s", diff)
	}
	if diff := cmp.Diff(before.OriginalReplicas, got.OriginalReplicas); diff != "" {
		t.Fatalf("migration baseline changed: %s", diff)
	}
}

// TestAllUnreadableObservationKeepsAcknowledgedCandidate settles two serving
// members, then fails one member's inventory read for a single pass. That pass
// reports the gap through the observation flag alone: the member keeps its
// acknowledged plan, endpoint and admission, every decision holds, and the
// next readable pass restores the known observation.
func TestAllUnreadableObservationKeepsAcknowledgedCandidate(t *testing.T) {
	const replicas = 3
	f, settled := settleAllServingMembers(t, replicas)
	before := candidateOf(t, settled, "member-a")
	if !before.ObservationKnown || before.AppliedPlanID != settled.Status.Placement.Plan.ID || before.ReadyReplicas != replicas || before.Endpoint == nil {
		t.Fatalf("settled member is not serving its acknowledged plan: %+v", before)
	}

	f.connections.m["member-a"] = unreadableAllMember(f, "member-a")
	unknown := f.reconcile(t)
	f.connections.m["member-a"] = workloadcluster.NewNeverCachingClient(f.workers["member-a"])
	if diff := cmp.Diff(settled.Status.Placement.Plan, unknown.Status.Placement.Plan); diff != "" {
		t.Fatalf("unreadable observation changed the accepted plan (-want +got):\n%s", diff)
	}
	type carried struct {
		Known         bool
		AppliedPlanID string
		Endpoint      string
		Phase         v1beta1.CandidatePlacementPhase
		Admitted      int32
		Ready         int32
	}
	report := func(candidate v1beta1.CandidatePlacement) carried {
		return carried{Known: candidate.ObservationKnown, AppliedPlanID: candidate.AppliedPlanID, Endpoint: candidate.Endpoint.String(), Phase: candidate.Phase, Admitted: candidate.AdmittedReplicas, Ready: candidate.ReadyReplicas}
	}
	// Unverified ready capacity is the routing weight and is withheld; every
	// other field the pass could not read stays as last known.
	want := report(before)
	want.Known, want.Ready = false, 0
	got := candidateOf(t, unknown, "member-a")
	if diff := cmp.Diff(want, report(got)); diff != "" {
		t.Fatalf("unreadable observation rewrote the candidate (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(before.Allocation, got.Allocation); diff != "" {
		t.Fatalf("unreadable observation changed the allocation (-want +got):\n%s", diff)
	}
	if condition := unknown.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionFalse || condition.Reason != "ObservationUnknown" {
		t.Fatalf("kept acknowledgement did not hold the allocation: %+v", condition)
	}
	if condition := unknown.Status.GetCondition(v1beta1.PlacementSatisfied); condition == nil || condition.Status == corev1.ConditionTrue {
		t.Fatalf("kept acknowledgement satisfied the plan: %+v", condition)
	}
	if _, present := allMemberOn(t, f, "member-a"); !present {
		t.Fatal("unreadable observation removed the serving member")
	}

	recovered := f.reconcile(t)
	if diff := cmp.Diff(report(before), report(candidateOf(t, recovered, "member-a"))); diff != "" {
		t.Fatalf("readable observation did not restore the candidate (-want +got):\n%s", diff)
	}
	if condition := recovered.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionTrue {
		t.Fatalf("readable observation did not reconverge: %+v", condition)
	}
}

// TestAllAbsentMemberWithUnreadableInventoryIsUnknown settles two serving
// members, then removes one member's placed copy while its component inventory
// cannot be listed. The standing read is conclusively absent and the planned
// read is unknown: the pass keeps the member's acknowledged plan behind an
// unknown observation instead of carrying the flag of the last readable pass.
func TestAllAbsentMemberWithUnreadableInventoryIsUnknown(t *testing.T) {
	f, settled := settleAllServingMembers(t, 3)
	before := candidateOf(t, settled, "member-a")
	if !before.ObservationKnown || before.AppliedPlanID != settled.Status.Placement.Plan.ID {
		t.Fatalf("settled member has not acknowledged the accepted plan: %+v", before)
	}
	member, present := allMemberOn(t, f, "member-a")
	if !present {
		t.Fatal("settled member has no placed copy")
	}
	if err := f.workers["member-a"].Delete(t.Context(), member); err != nil {
		t.Fatal(err)
	}
	f.connections.m["member-a"] = unreadableAllMember(f, "member-a")
	unknown := f.reconcile(t)
	if diff := cmp.Diff(settled.Status.Placement.Plan, unknown.Status.Placement.Plan); diff != "" {
		t.Fatalf("unknown pass changed the accepted plan (-want +got):\n%s", diff)
	}
	got := candidateOf(t, unknown, "member-a")
	if diff := cmp.Diff(before.AppliedPlanID, got.AppliedPlanID); diff != "" {
		t.Fatalf("unknown pass blanked the acknowledged plan (-want +got):\n%s", diff)
	}
	if got.ObservationKnown {
		t.Fatalf("absent member with unreadable inventory reported a current observation: %+v", got)
	}
	if condition := unknown.Status.GetCondition(v1beta1.PlacementSatisfied); condition == nil || condition.Status == corev1.ConditionTrue {
		t.Fatalf("retained evidence satisfied the plan: %+v", condition)
	}
}

// ratioAllSource gives the fixture source a decoder and a router whose
// minimums differ from the engine's.
func ratioAllSource(t *testing.T, f *backendFixture) {
	t.Helper()
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	runner := &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "img"}}
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(60), 60
	f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(40), MaxReplicas: 40}, Runner: runner.DeepCopy()}
	f.source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(8), MaxReplicas: 8}, Runner: runner.DeepCopy()}
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
}

func TestAllPlanPlacesRatioFloorsOnEveryMember(t *testing.T) {
	f := newBackendFixture(t, v1beta1.PlacementModeAll)
	ratioAllSource(t, f)
	live := f.reconcile(t)
	want := []v1beta1.PlacementComponentFloor{{Component: v1beta1.DecoderComponent, Replicas: 40}, {Component: v1beta1.EngineComponent, Replicas: 60}, {Component: v1beta1.RouterComponent, Replicas: 8}}
	if live.Status.Placement == nil || live.Status.Placement.Plan == nil {
		t.Fatalf("no accepted plan: %+v", live.Status)
	}
	// Every full-policy member requests its own 60 primary units.
	if diff := cmp.Diff(int64(60*len(live.Status.Placement.Candidates)), live.Status.Placement.Plan.RequestedReplicas); diff != "" {
		t.Errorf("requested primary units (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(2, len(live.Status.Placement.Candidates)); diff != "" {
		t.Errorf("planned members (-want +got):\n%s", diff)
	}
	if condition := live.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Reason == "AwaitingHomeInputs" {
		t.Errorf("ratio floors held as unresolved: %+v", condition)
	}
	for _, candidate := range live.Status.Placement.Candidates {
		a := candidate.Allocation
		if a == nil || a.HomeInputsPending || a.DesiredHome == nil {
			t.Fatalf("%s member is unresolved: %+v", candidate.Cluster, a)
		}
		if diff := cmp.Diff(want, a.DesiredHome.ReplicaFloors); diff != "" {
			t.Errorf("%s desired floors (-want +got):\n%s", candidate.Cluster, diff)
		}
		if diff := cmp.Diff(int32(60), a.DesiredReplicas); diff != "" {
			t.Errorf("%s desired primary units (-want +got):\n%s", candidate.Cluster, diff)
		}
		member, ok := allMemberOn(t, f, candidate.Cluster)
		if !ok {
			t.Fatalf("%s has no member", candidate.Cluster)
		}
		policy, err := protocol.FromDerived(member)
		if err != nil || policy == nil {
			t.Fatalf("%s full-policy authority: %v", candidate.Cluster, err)
		}
		if diff := cmp.Diff(want, policy.ReplicaFloors); diff != "" {
			t.Errorf("%s member floors (-want +got):\n%s", candidate.Cluster, diff)
		}
		if diff := cmp.Diff(f.source.Spec.Decoder.MinReplicas, member.Spec.Decoder.MinReplicas); diff != "" {
			t.Errorf("%s decoder policy changed (-want +got):\n%s", candidate.Cluster, diff)
		}
	}
}

// Placement status uses this word for a member where the service can run.
const memberAllocationTerm = "home"

func TestAllPlanReportsUnresolvedMemberPolicy(t *testing.T) {
	f := newBackendFixture(t, v1beta1.PlacementModeAll)
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas = nil
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	unresolved := backendTestRuntime()
	if err := f.workers["member-b"].Get(t.Context(), client.ObjectKeyFromObject(unresolved), unresolved); err != nil {
		t.Fatal(err)
	}
	unresolved.Spec.EngineConfig = nil
	if err := f.workers["member-b"].Update(t.Context(), unresolved); err != nil {
		t.Fatal(err)
	}
	live := f.reconcile(t)
	condition := live.Status.GetCondition(v1beta1.PlacementConverged)
	if condition == nil || condition.Reason != "AwaitingHomeInputs" {
		t.Fatalf("unresolved member did not hold inputs: %+v", condition)
	}
	if !strings.Contains(condition.Message, memberAllocationTerm+" policy is unresolved on member-b: ") {
		t.Fatalf("condition message does not name the unresolved member: %q", condition.Message)
	}
	for _, candidate := range live.Status.Placement.Candidates {
		if candidate.Cluster == "member-b" && !candidate.Allocation.HomeInputsPending {
			t.Fatalf("member-b inputs were not held: %+v", candidate.Allocation)
		}
	}
}

// TestAllLowerMinimumOnRetainedMembersIsLocalScaling authors lower minimums
// on an All-mode service whose members all stay: no cluster is added,
// released or drained, so no capacity moves between clusters. Each member
// takes the new minimums at once and the plan does not pause member growth;
// the members' autoscalers stay authoritative above them. A raised minimum
// on any component grows each member, so it keeps the surge pause, also when
// another component's minimum falls.
func TestAllLowerMinimumOnRetainedMembersIsLocalScaling(t *testing.T) {
	for _, tt := range []struct {
		name            string
		pd              bool
		engine, decoder int
		wantPause       bool
	}{
		{name: "lower engine minimum", engine: 1},
		{name: "lower prefill and decode minimums", pd: true, engine: 1, decoder: 1},
		{name: "raised engine minimum keeps the pause", engine: 5, wantPause: true},
		{name: "raised decode minimum keeps the pause beside a lower prefill minimum", pd: true, engine: 1, decoder: 5, wantPause: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, tt.pd)
			f.source.Spec.Placement.Mode = v1beta1.PlacementModeAll
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			f.reconcile(t)
			for name := range f.workers {
				seedSingleAdmission(t, f, name, declaredComponents(f.source)...)
				acknowledgeMemberAt(t, f, name, 3, false)
			}
			stored := f.reconcile(t)
			for pass := 0; stored.Status.Placement.Plan.PauseSurge && pass < 5; pass++ {
				for name := range f.workers {
					acknowledgeMemberAt(t, f, name, 3, true)
				}
				stored = f.reconcile(t)
			}
			if stored.Status.Placement.Plan.PauseSurge {
				t.Fatalf("the initial application never released its pause: %+v (%s)", stored.Status.Placement.Plan, stored.Status.GetCondition(v1beta1.PlacementConverged).Reason)
			}
			before := map[string]int32{}
			for _, candidate := range stored.Status.Placement.Candidates {
				before[candidate.Cluster] = candidate.Allocation.CurrentReplicas
			}

			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
				t.Fatal(err)
			}
			f.source.Spec.Engine.MinReplicas = ptr.To(tt.engine)
			if f.source.Spec.Decoder != nil {
				f.source.Spec.Decoder.MinReplicas = ptr.To(tt.decoder)
			}
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			got := f.reconcile(t)
			if tt.wantPause {
				if !got.Status.Placement.Plan.PauseSurge {
					t.Fatalf("a raised minimum must keep the surge pause: %+v", got.Status.Placement.Plan)
				}
				return
			}
			if got.Status.Placement.Plan.PauseSurge {
				t.Fatalf("a lower minimum on retained members paused member growth: %+v", got.Status.Placement.Plan)
			}
			for _, candidate := range got.Status.Placement.Candidates {
				a := candidate.Allocation
				if a.CurrentHome == nil || a.DesiredHome == nil || a.DrainRequested {
					t.Fatalf("member %s lost its retained policy: %+v", candidate.Cluster, a)
				}
				if a.CurrentReplicas != a.DesiredReplicas || a.OriginalReplicas != a.DesiredReplicas || a.CurrentReplicas == before[candidate.Cluster] {
					t.Fatalf("member %s did not take the new minimum at once: original %d, current %d, desired %d (before %d)", candidate.Cluster, a.OriginalReplicas, a.CurrentReplicas, a.DesiredReplicas, before[candidate.Cluster])
				}
			}
		})
	}
}

// acknowledgeMemberAt acknowledges the member's current policy at the given
// count the way its replicas do. With limit set, each paused component also
// persists a placement replica limit at its count, as a member does while
// placement pauses growth.
func acknowledgeMemberAt(t *testing.T, f *backendFixture, name string, replicas int32, limit bool) {
	t.Helper()
	worker := f.workers[name]
	member := &v1beta1.InferenceService{}
	if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), member); err != nil {
		t.Fatal(err)
	}
	p, err := protocol.FromDerived(member)
	if err != nil {
		t.Fatal(err)
	}
	for _, component := range declaredComponents(f.source) {
		ir := &v1beta1.InferenceReplica{}
		if err := worker.Get(t.Context(), client.ObjectKey{Namespace: member.Namespace, Name: member.Name + "-" + string(component)}, ir); err != nil {
			t.Fatal(err)
		}
		ir.Generation++
		ir.Spec.Replicas, ir.Spec.PlacementExecution = ptr.To(replicas), p.DeepCopy()
		if limit && p != nil && p.PauseSurge {
			ir.Spec.PlacementReplicaLimit = ptr.To(replicas)
		}
		ir.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: strconv.FormatInt(member.Generation, 10)}
		ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
		if err := worker.Update(t.Context(), ir); err != nil {
			t.Fatal(err)
		}
	}
}

// refusalRow is one unusable input and the error text it must fail with.
type refusalRow struct {
	name       string
	editSource func(*v1beta1.InferenceService)
	clusters   func() []v1beta1.WorkloadCluster
	wantErr    string
	check      func(*testing.T, plan.Proposal)
}

// runRefusalRows holds that every row fails with its cause and keeps whatever
// the earlier steps seeded.
func runRefusalRows(t *testing.T, rows []refusalRow) {
	t.Helper()
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			source := srcISVCMode(v1beta1.PlacementModeAll, "")
			clusters := twoMemberClusters()
			if row.clusters != nil {
				clusters = row.clusters()
			}
			if row.editSource != nil {
				row.editSource(source)
			}
			r, _ := newPlacer(testScheme(t), fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}})
			proposal, holds, err := r.allProposal(t.Context(), source, clusters, []string{"member-a", "member-b"})
			if err == nil || err.Error() != row.wantErr {
				t.Fatalf("error = %v, want %q", err, row.wantErr)
			}
			if len(holds) != 0 {
				t.Fatalf("a refused proposal holds members: %v", holds)
			}
			if proposal.Mode != v1beta1.PlacementModeAll {
				t.Fatalf("a refused proposal left All mode: %q", proposal.Mode)
			}
			row.check(t, proposal)
		})
	}
}

// twoMemberClusters is the inventory the refusal rows start from.
func twoMemberClusters() []v1beta1.WorkloadCluster {
	return []v1beta1.WorkloadCluster{*readyWC("member-a", nil), *readyWC("member-b", nil)}
}

// standingAllPlan is an accepted All-mode plan of the row's source.
func standingAllPlan() *v1beta1.PlacementPlanStatus {
	return &v1beta1.PlacementPlanStatus{SourceUID: "uid-1", Mode: v1beta1.PlacementModeAll}
}

// requireEmptyAssignments holds that a refused proposal seeded nothing.
func requireEmptyAssignments(t *testing.T, p plan.Proposal) {
	t.Helper()
	if len(p.Assignments) != 0 {
		t.Fatalf("a refused proposal seeded assignments: %+v", p.Assignments)
	}
}

// TestAllProposalRefusesBrokenInput holds that a rejected selector, a broken
// inventory or an underivable service fails the proposal with its cause.
func TestAllProposalRefusesBrokenInput(t *testing.T) {
	runRefusalRows(t, []refusalRow{
		{name: "a placement mode the validator rejects",
			editSource: func(s *v1beta1.InferenceService) { s.Spec.Placement.Mode = "bogus" },
			wantErr:    "spec.placement.mode must explicitly select Single, All, Split, or SplitByCapacity",
			check:      requireEmptyAssignments},
		{name: "a registration without a name",
			clusters: func() []v1beta1.WorkloadCluster {
				nameless := *readyWC("member-a", nil)
				nameless.Name = ""
				return []v1beta1.WorkloadCluster{nameless}
			},
			wantErr: memberAllocationTerm + " inventory requires distinct identified registrations",
			check:   requireEmptyAssignments},
		{name: "a registration without an identity",
			clusters: func() []v1beta1.WorkloadCluster {
				unidentified := *readyWC("member-a", nil)
				unidentified.UID = ""
				return []v1beta1.WorkloadCluster{unidentified}
			},
			wantErr: memberAllocationTerm + " inventory requires distinct identified registrations",
			check:   requireEmptyAssignments},
		{name: "a repeated registration name",
			clusters: func() []v1beta1.WorkloadCluster {
				return []v1beta1.WorkloadCluster{*readyWC("member-a", nil), *readyWC("member-a", nil)}
			},
			wantErr: memberAllocationTerm + " inventory requires distinct identified registrations",
			check:   requireEmptyAssignments},
		{name: "a rollout reference with no resolved body",
			editSource: func(s *v1beta1.InferenceService) {
				s.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{PolicyRef: &v1beta1.RolloutPolicyRef{Name: "missing"}}}}
			},
			wantErr: `derive prod/svc: rollout group 0 references RolloutPolicy "missing" with no resolved body staged; refusing to derive a half-inflated spec`,
			check: func(t *testing.T, p plan.Proposal) {
				t.Helper()
				if len(p.Assignments) != 2 {
					t.Fatalf("seeded assignments = %d, want both members", len(p.Assignments))
				}
			}},
	})
}

func TestAllProposalReturnsDigestErrorBeforeAssigningMembers(t *testing.T) {
	fixture := newBackendFixture(t, v1beta1.PlacementModeAll)
	// An integer-or-string value with neither type cannot be written as JSON.
	fixture.source.Spec.Engine.MinAvailable = &intstr.IntOrString{Type: intstr.String + 1}
	_, digestErr := allInputDigest(fixture.source, nil)
	if digestErr == nil {
		t.Fatal("expected the input digest to fail")
	}

	proposal, holds, err := fixture.reconciler.allProposal(t.Context(), fixture.source, fixture.clusters, []string{"member-a", "member-b"})
	if err == nil || err.Error() != digestErr.Error() {
		t.Fatalf("error = %v, want %v", err, digestErr)
	}
	want := plan.Proposal{Mode: v1beta1.PlacementModeAll, Assignments: map[string]v1beta1.CandidateAllocationStatus{}}
	if diff := cmp.Diff(want, proposal); diff != "" {
		t.Fatalf("refused proposal (-want +got):\n%s", diff)
	}
	if holds != nil {
		t.Fatalf("member errors = %v, want nil", holds)
	}
}

// TestAllProposalRefusesStandingFromAnotherModeOrSource holds that a standing plan from
// another mode or source, a member without authority or registration, or a
// changed registration identity fails the proposal with its cause.
func TestAllProposalRefusesStandingFromAnotherModeOrSource(t *testing.T) {
	runRefusalRows(t, []refusalRow{
		{name: "a standing plan accepted in another mode",
			editSource: func(s *v1beta1.InferenceService) {
				previous := standingAllPlan()
				previous.Mode = v1beta1.PlacementModeSingle
				s.Status.Placement = &v1beta1.PlacementStatus{Plan: previous}
			},
			wantErr: "standing allocation must be reconciled in its accepted placement mode",
			check:   requireEmptyAssignments},
		{name: "a standing plan accepted for another source",
			editSource: func(s *v1beta1.InferenceService) {
				previous := standingAllPlan()
				previous.SourceUID = "other"
				s.Status.Placement = &v1beta1.PlacementStatus{Plan: previous}
			},
			wantErr: "standing allocation must be reconciled in its accepted placement mode",
			check:   requireEmptyAssignments},
		{name: "a standing member without allocation authority",
			editSource: func(s *v1beta1.InferenceService) {
				previous := standingAllPlan()
				previous.AdoptionDigest, previous.PauseSurge = "kept", true
				s.Status.Placement = &v1beta1.PlacementStatus{Plan: previous, Candidates: []v1beta1.CandidatePlacement{{Cluster: "member-a"}}}
			},
			wantErr: "standing " + memberAllocationTerm + ` "member-a" has no allocation authority`,
			check: func(t *testing.T, p plan.Proposal) {
				t.Helper()
				if p.AdoptionDigest != "kept" || !p.PauseSurge {
					t.Fatalf("carried plan fields = %q/%t, want kept/true", p.AdoptionDigest, p.PauseSurge)
				}
				requireEmptyAssignments(t, p)
			}},
		{name: "a standing member with no identified registration",
			editSource: func(s *v1beta1.InferenceService) {
				s.Status.Placement = &v1beta1.PlacementStatus{Candidates: []v1beta1.CandidatePlacement{{Cluster: "member-z"}}}
			},
			wantErr: "standing " + memberAllocationTerm + ` "member-z" has no identified registration`,
			check: func(t *testing.T, p plan.Proposal) {
				t.Helper()
				if p.AdoptionDigest == "" || p.AdoptionDigest != p.InputDigest {
					t.Fatalf("adoption digest = %q, input digest = %q", p.AdoptionDigest, p.InputDigest)
				}
				requireEmptyAssignments(t, p)
			}},
		{name: "a matched member whose registration identity changed",
			editSource: func(s *v1beta1.InferenceService) {
				s.Status.Placement = &v1beta1.PlacementStatus{Plan: standingAllPlan(), Candidates: []v1beta1.CandidatePlacement{
					{Cluster: "member-a", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "old-uid"}},
				}}
			},
			wantErr: memberAllocationTerm + ` "member-a" registration identity changed`,
			check: func(t *testing.T, p plan.Proposal) {
				t.Helper()
				if got := p.Assignments["member-a"].ClusterUID; got != "old-uid" {
					t.Fatalf("carried member identity = %q, want the standing one", got)
				}
			}},
	})
}

// standingPolicy is a member policy that carries the given engine minimum.
func standingPolicy(replicas int32) *v1beta1.PlacementHomePolicy {
	return &v1beta1.PlacementHomePolicy{InputDigest: "standing", ReplicaFloors: []v1beta1.PlacementComponentFloor{
		{Component: v1beta1.EngineComponent, Replicas: replicas},
	}}
}

// resolveRow is one fleet shape and what the proposal must say about it.
type resolveRow struct {
	name     string
	eligible []string
	arrange  func(*testing.T, *backendFixture) *v1beta1.InferenceService
	check    func(*testing.T, *backendFixture, plan.Proposal, []string)
}

// runResolveRows proposes for every row's fleet and checks the result.
func runResolveRows(t *testing.T, rows []resolveRow) {
	t.Helper()
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeAll)
			source := f.source
			if row.arrange != nil {
				source = row.arrange(t, f)
			}
			eligible := []string{"member-a", "member-b"}
			if row.eligible != nil {
				eligible = row.eligible
			}
			proposal, holds, err := f.reconciler.allProposal(t.Context(), source, f.clusters, eligible)
			if err != nil {
				t.Fatal(err)
			}
			row.check(t, f, proposal, holds)
		})
	}
}

// requireResolvedMember holds that the member resolved at the plan's inputs
// with the wanted desired count.
func requireResolvedMember(t *testing.T, p plan.Proposal, name string, want int32) v1beta1.CandidateAllocationStatus {
	t.Helper()
	a := p.Assignments[name]
	if a.InventoryPending || a.HomeInputsPending || !a.Matched || a.DesiredHome == nil {
		t.Fatalf("%s did not resolve: %+v", name, a)
	}
	if a.DesiredHome.InputDigest != p.InputDigest {
		t.Fatalf("%s resolved behind the plan inputs: %q vs %q", name, a.DesiredHome.InputDigest, p.InputDigest)
	}
	if a.DesiredReplicas != want {
		t.Fatalf("%s desired = %d, want %d", name, a.DesiredReplicas, want)
	}
	return a
}

// requireAdoptedMember holds that the member resolved and was taken as current.
func requireAdoptedMember(t *testing.T, p plan.Proposal, name string, want int32) {
	t.Helper()
	a := requireResolvedMember(t, p, name, want)
	if a.CurrentHome == nil || a.CurrentReplicas != want {
		t.Fatalf("%s was not taken as current: %+v", name, a)
	}
}

// requireUnadoptedMember holds that the member resolved and kept waiting.
func requireUnadoptedMember(t *testing.T, p plan.Proposal, name string, want int32) {
	t.Helper()
	a := requireResolvedMember(t, p, name, want)
	if a.CurrentHome != nil || a.CurrentReplicas != 0 {
		t.Fatalf("%s was taken as current: %+v", name, a)
	}
}

// requireKeptAdoption holds that the plan still adopts its first members.
func requireKeptAdoption(t *testing.T, p plan.Proposal) {
	t.Helper()
	if p.AdoptionDigest == "" || p.AdoptionDigest != p.InputDigest {
		t.Fatalf("adoption digest = %q, input digest = %q", p.AdoptionDigest, p.InputDigest)
	}
}

// settleWithUnknownPeer settles two members at an engine minimum of 3 while a
// third member's inventory stays unknown, then rewrites the standing counts
// in memory: member-a runs the given count, member-b runs nothing.
func settleWithUnknownPeer(t *testing.T, f *backendFixture, runningA int32) *v1beta1.InferenceService {
	t.Helper()
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas = ptr.To(3)
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	cluster := readyWC("member-c", nil)
	if err := f.reconciler.Create(t.Context(), cluster); err != nil {
		t.Fatal(err)
	}
	f.clusters = append(f.clusters, *cluster)
	live := f.reconcile(t)
	if live.Status.Placement == nil || live.Status.Placement.Plan == nil {
		t.Fatal("no accepted plan")
	}
	if live.Status.Placement.Plan.AdoptionDigest == "" {
		t.Fatal("unknown peer inventory was treated as complete")
	}
	for i := range live.Status.Placement.Candidates {
		candidate := &live.Status.Placement.Candidates[i]
		switch candidate.Cluster {
		case "member-a":
			candidate.Allocation.CurrentHome = standingPolicy(runningA)
			candidate.Allocation.CurrentReplicas = runningA
		case "member-b":
			candidate.Allocation.CurrentHome = nil
			candidate.Allocation.CurrentReplicas = 0
		}
	}
	return live
}

// TestAllProposalResolvesMembers holds, for a service that runs on every
// member, which members resolve, which wait, and what each hold names.
func TestAllProposalResolvesMembers(t *testing.T) {
	runResolveRows(t, []resolveRow{
		{name: "every member resolves and clears the adoption digest",
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 0 {
					t.Fatalf("resolved members hold: %v", holds)
				}
				if p.AdoptionDigest != "" {
					t.Fatalf("adoption digest = %q, want it cleared", p.AdoptionDigest)
				}
				requireResolvedMember(t, p, "member-a", 1)
				requireResolvedMember(t, p, "member-b", 1)
			}},
		{name: "an unreachable member holds only itself and the resolved member is taken as current",
			arrange: func(_ *testing.T, f *backendFixture) *v1beta1.InferenceService {
				delete(f.connections.m, "member-b")
				return f.source
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 1 || !strings.Contains(holds[0], "policy is unresolved on member-b") {
					t.Fatalf("holds = %v", holds)
				}
				requireKeptAdoption(t, p)
				requireAdoptedMember(t, p, "member-a", 1)
				if b := p.Assignments["member-b"]; !b.InventoryPending || !b.HomeInputsPending {
					t.Fatalf("member-b did not wait: %+v", b)
				}
			}},
		{name: "an ineligible member waits without a hold",
			eligible: []string{"member-a"},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 0 {
					t.Fatalf("an ineligible member holds: %v", holds)
				}
				requireKeptAdoption(t, p)
				requireAdoptedMember(t, p, "member-a", 1)
				if b := p.Assignments["member-b"]; !b.Matched || !b.HomeInputsPending || b.DesiredHome != nil {
					t.Fatalf("member-b did not wait: %+v", b)
				}
			}},
		{name: "an unmatched member leaves its desired policy empty",
			arrange: func(_ *testing.T, f *backendFixture) *v1beta1.InferenceService {
				f.source.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-a")
				return f.source
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 0 {
					t.Fatalf("an unmatched member holds: %v", holds)
				}
				if p.AdoptionDigest != "" {
					t.Fatalf("adoption digest = %q, want it cleared", p.AdoptionDigest)
				}
				requireResolvedMember(t, p, "member-a", 1)
				if b := p.Assignments["member-b"]; b.Matched || b.HomeInputsPending || b.DesiredHome != nil || b.DesiredReplicas != 0 {
					t.Fatalf("member-b kept a desired policy: %+v", b)
				}
			}},
	})
}

func TestAllProposalReadsAndReportsMembersInNameOrder(t *testing.T) {
	fixture := newBackendFixture(t, v1beta1.PlacementModeAll)
	clear(fixture.connections.m)
	clusters := []v1beta1.WorkloadCluster{fixture.clusters[1], fixture.clusters[0]}

	var reads []string
	fixture.reconciler.APIReader = fakeclient.Wrap(t, fixture.reconciler.Client.(client.WithWatch),
		fakeclient.EditedRead(func(cluster *v1beta1.WorkloadCluster) {
			reads = append(reads, cluster.Name)
		}))
	_, holds, err := fixture.reconciler.allProposal(t.Context(), fixture.source, clusters, []string{"member-b", "member-a"})
	if err != nil {
		t.Fatal(err)
	}
	// Each member needs a registration read for its inventory and one for its policy.
	wantReads := []string{"member-a", "member-a", "member-b", "member-b"}
	if diff := cmp.Diff(wantReads, reads); diff != "" {
		t.Errorf("registration reads (-want +got):\n%s", diff)
	}
	wantCauses := []string{
		`policy is unresolved on member-a: cluster "member-a" has no connection for its accepted UID`,
		`policy is unresolved on member-b: cluster "member-b" has no connection for its accepted UID`,
	}
	if len(holds) != len(wantCauses) {
		t.Fatalf("member errors = %q, want one per member", holds)
	}
	for i, cause := range wantCauses {
		if !strings.HasSuffix(holds[i], cause) {
			t.Errorf("member error %d = %q, want suffix %q", i, holds[i], cause)
		}
	}
}

// TestAllProposalAdoptsResolvedPeers holds which resolved members a waiting
// first plan takes as current, and which vetoes keep them waiting.
func TestAllProposalAdoptsResolvedPeers(t *testing.T) {
	runResolveRows(t, []resolveRow{
		{name: "an unmatched member with unknown inventory keeps the resolved member waiting",
			arrange: func(_ *testing.T, f *backendFixture) *v1beta1.InferenceService {
				f.source.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-a")
				delete(f.connections.m, "member-b")
				return f.source
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 0 {
					t.Fatalf("an unmatched member holds: %v", holds)
				}
				requireKeptAdoption(t, p)
				requireUnadoptedMember(t, p, "member-a", 1)
				if b := p.Assignments["member-b"]; !b.InventoryPending {
					t.Fatalf("member-b did not wait: %+v", b)
				}
			}},
		{name: "a member running more than desired keeps the resolved peer waiting",
			eligible: []string{"member-a", "member-b", "member-c"},
			arrange: func(t *testing.T, f *backendFixture) *v1beta1.InferenceService {
				return settleWithUnknownPeer(t, f, 5)
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 1 || !strings.Contains(holds[0], "policy is unresolved on member-c") {
					t.Fatalf("holds = %v", holds)
				}
				requireKeptAdoption(t, p)
				if a := p.Assignments["member-a"]; a.DesiredReplicas != 3 || a.CurrentReplicas != 5 {
					t.Fatalf("member-a desired/current = %d/%d, want 3/5", a.DesiredReplicas, a.CurrentReplicas)
				}
				requireUnadoptedMember(t, p, "member-b", 3)
			}},
		{name: "a member at its desired count lets the resolved peer be taken as current",
			eligible: []string{"member-a", "member-b", "member-c"},
			arrange: func(t *testing.T, f *backendFixture) *v1beta1.InferenceService {
				return settleWithUnknownPeer(t, f, 3)
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 1 || !strings.Contains(holds[0], "policy is unresolved on member-c") {
					t.Fatalf("holds = %v", holds)
				}
				requireKeptAdoption(t, p)
				requireAdoptedMember(t, p, "member-b", 3)
			}},
	})
}

// TestAllProposalKeepsSettledAdoptionCleared holds that a settled plan keeps
// its cleared adoption digest while members join or wait.
func TestAllProposalKeepsSettledAdoptionCleared(t *testing.T) {
	runResolveRows(t, []resolveRow{
		{name: "a new member on a settled plan does not adopt standing resources as new inventory",
			eligible: []string{"member-a", "member-b", "member-c"},
			arrange: func(t *testing.T, f *backendFixture) *v1beta1.InferenceService {
				live := f.reconcile(t)
				cluster := readyWC("member-c", nil)
				if err := f.reconciler.Create(t.Context(), cluster); err != nil {
					t.Fatal(err)
				}
				f.clusters = append(f.clusters, *cluster)
				worker := emptyWorker(testScheme(t))
				derived := DeriveISVC(f.source, "", "")
				if err := worker.Create(t.Context(), derived); err != nil {
					t.Fatal(err)
				}
				f.connections.m["member-c"] = workloadcluster.NewNeverCachingClient(worker)
				return live
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 0 {
					t.Fatalf("a refused adoption holds: %v", holds)
				}
				if p.AdoptionDigest != "" {
					t.Fatalf("adoption digest = %q, want it kept cleared", p.AdoptionDigest)
				}
				if a := p.Assignments["member-a"]; a.CurrentHome == nil {
					t.Fatalf("member-a lost its standing policy: %+v", a)
				}
				c := p.Assignments["member-c"]
				if !c.InventoryPending || c.HomeInputsPending || c.DesiredHome == nil {
					t.Fatalf("member-c was inventoried or left unresolved: %+v", c)
				}
				if c.DesiredHome.InputDigest != p.InputDigest || c.DesiredReplicas != 1 {
					t.Fatalf("member-c resolved away from the plan inputs: %+v", c)
				}
			}},
		{name: "a settled plan keeps its cleared adoption digest while a member waits",
			arrange: func(t *testing.T, f *backendFixture) *v1beta1.InferenceService {
				live := f.reconcile(t)
				delete(f.connections.m, "member-b")
				return live
			},
			check: func(t *testing.T, _ *backendFixture, p plan.Proposal, holds []string) {
				if len(holds) != 1 || !strings.Contains(holds[0], "policy is unresolved on member-b") {
					t.Fatalf("holds = %v", holds)
				}
				if p.AdoptionDigest != "" {
					t.Fatalf("adoption digest = %q, want it kept cleared", p.AdoptionDigest)
				}
				if a := p.Assignments["member-a"]; a.CurrentHome == nil {
					t.Fatalf("member-a lost its standing policy: %+v", a)
				}
				if b := p.Assignments["member-b"]; !b.HomeInputsPending {
					t.Fatalf("member-b did not wait: %+v", b)
				}
			}},
	})
}

// additivePolicy is a member policy at the plan's inputs: an engine minimum
// and a decoder minimum.
func additivePolicy(engine, decoder int32) *v1beta1.PlacementHomePolicy {
	return &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{
		{Component: v1beta1.EngineComponent, Replicas: engine},
		{Component: v1beta1.DecoderComponent, Replicas: decoder},
	}}
}

// adoptableMember is a matched member that resolved its policy at the plan's
// inputs and still runs nothing: the shape additive provisioning takes.
func adoptableMember() v1beta1.CandidateAllocationStatus {
	return v1beta1.CandidateAllocationStatus{
		ClusterUID: "member-uid", Matched: true,
		DesiredHome: additivePolicy(3, 2), DesiredReplicas: 3,
	}
}

// adoptedMember is adoptableMember once the plan takes it as current.
func adoptedMember() v1beta1.CandidateAllocationStatus {
	a := adoptableMember()
	a.CurrentHome, a.CurrentReplicas = additivePolicy(3, 2), 3
	return a
}

// additiveProposal is a first plan whose members a and b both resolved at the
// plan's inputs; edit changes one thing about it or its matched set.
func additiveProposal(edit func(*plan.Proposal, map[string]types.UID)) (plan.Proposal, map[string]types.UID) {
	proposal := plan.Proposal{Mode: v1beta1.PlacementModeAll, InputDigest: "intent", AdoptionDigest: "intent", Assignments: map[string]v1beta1.CandidateAllocationStatus{
		"a": adoptableMember(), "b": adoptableMember(),
	}}
	matched := map[string]types.UID{"a": "a-uid", "b": "b-uid"}
	if edit != nil {
		edit(&proposal, matched)
	}
	return proposal, matched
}

// additiveMemberB edits member b of an additive proposal.
func additiveMemberB(change func(*v1beta1.CandidateAllocationStatus)) func(*plan.Proposal, map[string]types.UID) {
	return func(proposal *plan.Proposal, _ map[string]types.UID) {
		b := proposal.Assignments["b"]
		change(&b)
		proposal.Assignments["b"] = b
	}
}

// TestAcceptAdditiveProvisioningKeepsThePlanWhenAMemberShrinksOrMayServe holds
// that an unmatched member that may still serve, or any member running more
// than desired, keeps every member's current allocation.
func TestAcceptAdditiveProvisioningKeepsThePlanWhenAMemberShrinksOrMayServe(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*plan.Proposal, map[string]types.UID)
	}{
		{name: "an unmatched member with pending inventory blocks every adoption", edit: func(p *plan.Proposal, _ map[string]types.UID) {
			p.Assignments["c"] = v1beta1.CandidateAllocationStatus{ClusterUID: "c-uid", InventoryPending: true}
		}},
		{name: "an unmatched member holding a policy blocks every adoption", edit: func(p *plan.Proposal, _ map[string]types.UID) {
			p.Assignments["c"] = v1beta1.CandidateAllocationStatus{ClusterUID: "c-uid", CurrentHome: additivePolicy(3, 2), CurrentReplicas: 3}
		}},
		{name: "an unmatched member with zero engines and a decoder policy blocks every adoption", edit: func(p *plan.Proposal, _ map[string]types.UID) {
			p.Assignments["c"] = v1beta1.CandidateAllocationStatus{ClusterUID: "c-uid", CurrentHome: additivePolicy(0, 2)}
		}},
		{name: "a member running one replica more than desired blocks every adoption", edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.CurrentHome, a.CurrentReplicas = additivePolicy(3, 2), 4
		})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal, matched := additiveProposal(tt.edit)
			before, _ := additiveProposal(tt.edit)
			acceptAdditiveProvisioning(&proposal, matched)
			if diff := cmp.Diff(before, proposal); diff != "" {
				t.Fatalf("the plan changed (-before +after):\n%s", diff)
			}
		})
	}
}

// TestAcceptAdditiveProvisioningAdoptsResolvedMembers holds that every member
// that resolved at the plan's inputs takes its desired policy as current,
// while a member that waits, holds a policy, lacks one or sits behind the
// plan's inputs keeps its own.
func TestAcceptAdditiveProvisioningAdoptsResolvedMembers(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*plan.Proposal, map[string]types.UID)
		want map[string]v1beta1.CandidateAllocationStatus
	}{
		{name: "resolved members take their desired policy as current",
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": adoptedMember()}},
		{name: "a member waiting for inventory is passed over",
			edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) { a.InventoryPending = true }),
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": func() v1beta1.CandidateAllocationStatus {
				b := adoptableMember()
				b.InventoryPending = true
				return b
			}()}},
		{name: "a member waiting for inputs is passed over",
			edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) { a.HomeInputsPending = true }),
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": func() v1beta1.CandidateAllocationStatus {
				b := adoptableMember()
				b.HomeInputsPending = true
				return b
			}()}},
		{name: "a member that already holds a policy is passed over",
			edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) {
				a.CurrentHome, a.CurrentReplicas = additivePolicy(3, 2), 3
			}),
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": func() v1beta1.CandidateAllocationStatus {
				b := adoptableMember()
				b.CurrentHome, b.CurrentReplicas = additivePolicy(3, 2), 3
				return b
			}()}},
		{name: "a member without a resolved policy is passed over",
			edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) { a.DesiredHome, a.DesiredReplicas = nil, 0 }),
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": func() v1beta1.CandidateAllocationStatus {
				b := adoptableMember()
				b.DesiredHome, b.DesiredReplicas = nil, 0
				return b
			}()}},
		{name: "a member behind the plan inputs is passed over",
			edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) { a.DesiredHome.InputDigest = "older" }),
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": func() v1beta1.CandidateAllocationStatus {
				b := adoptableMember()
				b.DesiredHome.InputDigest = "older"
				return b
			}()}},
		{name: "an unmatched member with nothing left is passed over",
			edit: func(p *plan.Proposal, _ map[string]types.UID) {
				p.Assignments["c"] = v1beta1.CandidateAllocationStatus{ClusterUID: "c-uid"}
			},
			want: map[string]v1beta1.CandidateAllocationStatus{
				"a": adoptedMember(), "b": adoptedMember(),
				"c": {ClusterUID: "c-uid"},
			}},
		{name: "a member already at its desired count still takes the policy",
			edit: additiveMemberB(func(a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas = 3 }),
			want: map[string]v1beta1.CandidateAllocationStatus{"a": adoptedMember(), "b": adoptedMember()}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal, matched := additiveProposal(tt.edit)
			acceptAdditiveProvisioning(&proposal, matched)
			if diff := cmp.Diff(tt.want, proposal.Assignments); diff != "" {
				t.Fatalf("assignments (-want +got):\n%s", diff)
			}
			if proposal.InputDigest != "intent" || proposal.AdoptionDigest != "intent" {
				t.Fatalf("the plan's own fields changed: %+v", proposal)
			}
		})
	}
}

// TestAcceptAdditiveProvisioningCopiesTheAdoptedPolicy holds that the policy a
// member takes is its own copy: a later change to the resolved policy does
// not reach the accepted one.
func TestAcceptAdditiveProvisioningCopiesTheAdoptedPolicy(t *testing.T) {
	proposal, matched := additiveProposal(nil)
	acceptAdditiveProvisioning(&proposal, matched)
	a := proposal.Assignments["a"]
	a.DesiredHome.ReplicaFloors[0].Replicas = 9
	if diff := cmp.Diff(additivePolicy(3, 2), a.CurrentHome); diff != "" {
		t.Fatalf("the accepted policy follows the resolved one (-want +got):\n%s", diff)
	}
}

// minimumsAt is a complete member policy at the plan's inputs: an engine
// minimum and a decoder minimum.
func minimumsAt(engine, decoder int32) *v1beta1.PlacementHomePolicy {
	return &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{
		{Component: v1beta1.EngineComponent, Replicas: engine},
		{Component: v1beta1.DecoderComponent, Replicas: decoder},
	}}
}

// loweringMember is a matched member that holds an engine minimum of 6 and a
// decoder minimum of 4 and is asked for 3 and 2: the shape local scaling
// takes.
func loweringMember() v1beta1.CandidateAllocationStatus {
	return v1beta1.CandidateAllocationStatus{
		ClusterUID: "member-uid", Matched: true,
		CurrentHome: minimumsAt(6, 4), CurrentReplicas: 6, OriginalReplicas: 6,
		DesiredHome: minimumsAt(3, 2), DesiredReplicas: 3,
	}
}

// loweredMember is loweringMember once the plan takes its new minimums: the
// new policy, and the new count as what it runs and where its change began.
func loweredMember() v1beta1.CandidateAllocationStatus {
	a := loweringMember()
	a.CurrentHome = minimumsAt(3, 2)
	a.CurrentReplicas, a.OriginalReplicas = 3, 3
	return a
}

// twoLoweringMembers is an accepted All plan whose members a and b both
// lower their minimums; edit changes one thing about it.
func twoLoweringMembers(edit func(*plan.Proposal)) plan.Proposal {
	proposal := plan.Proposal{Mode: v1beta1.PlacementModeAll, InputDigest: "intent", Assignments: map[string]v1beta1.CandidateAllocationStatus{
		"a": loweringMember(), "b": loweringMember(),
	}}
	if edit != nil {
		edit(&proposal)
	}
	return proposal
}

// memberB edits member b of a proposal.
func memberB(change func(*v1beta1.CandidateAllocationStatus)) func(*plan.Proposal) {
	return func(proposal *plan.Proposal) {
		b := proposal.Assignments["b"]
		change(&b)
		proposal.Assignments["b"] = b
	}
}

// TestAcceptAllLocalMinimumsLeavesThePlanWhenAnyMemberMoves holds that one
// member that leaves, joins, drains, waits or grows keeps every member's
// current minimums, so growth keeps the surge pause.
func TestAcceptAllLocalMinimumsLeavesThePlanWhenAnyMemberMoves(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*plan.Proposal)
	}{
		{name: "growth is paused", edit: func(p *plan.Proposal) { p.PauseSurge = true }},
		{name: "a first plan is still adopting its members", edit: func(p *plan.Proposal) { p.AdoptionDigest = "intent" }},
		{name: "a single move is in flight", edit: func(p *plan.Proposal) { p.SingleMove = &v1beta1.PlacementSingleMoveStatus{} }},
		{name: "a member is still being inventoried", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) { a.InventoryPending = true })},
		{name: "a member waits for its inputs", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) { a.HomeInputsPending = true })},
		{name: "a member is asked to drain", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) { a.DrainRequested = true })},
		{name: "an unmatched member still holds a policy", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.Matched, a.CurrentReplicas, a.DesiredHome, a.DesiredReplicas = false, 0, nil, 0
		})},
		{name: "an unmatched member still runs replicas", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.Matched, a.CurrentHome, a.CurrentReplicas, a.DesiredHome, a.DesiredReplicas = false, nil, 2, nil, 0
		})},
		{name: "a member has no accepted policy", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) { a.CurrentHome = nil })},
		{name: "a member has no resolved policy", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) { a.DesiredHome = nil })},
		{name: "a member's policy is behind the plan's inputs", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.DesiredHome.InputDigest = "older"
		})},
		{name: "a member's engine minimum rises", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.DesiredHome, a.DesiredReplicas = minimumsAt(7, 2), 7
		})},
		{name: "a member's engine minimum rises by one", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.CurrentHome, a.CurrentReplicas, a.OriginalReplicas = minimumsAt(2, 4), 2, 2
		})},
		{name: "a member's decoder minimum rises while its engine minimum falls", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.DesiredHome = minimumsAt(3, 5)
		})},
		{name: "a member's decoder minimum rises by one", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.CurrentHome = minimumsAt(6, 1)
		})},
		{name: "a member's policy adds a component", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.DesiredHome.ReplicaFloors = append(a.DesiredHome.ReplicaFloors, v1beta1.PlacementComponentFloor{Component: v1beta1.RouterComponent, Replicas: 1})
		})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal := twoLoweringMembers(tt.edit)
			before := twoLoweringMembers(tt.edit)
			acceptAllLocalMinimums(&proposal)
			if diff := cmp.Diff(before, proposal); diff != "" {
				t.Fatalf("the plan changed (-before +after):\n%s", diff)
			}
		})
	}
}

// TestAcceptAllLocalMinimumsTakesLoweredMinimumsAtOnce holds that when every
// member stays and none grows, each member whose count falls takes its new
// policy and count at once, and the members that need nothing keep theirs.
func TestAcceptAllLocalMinimumsTakesLoweredMinimumsAtOnce(t *testing.T) {
	atItsMinimums := func(a *v1beta1.CandidateAllocationStatus) {
		a.CurrentHome, a.CurrentReplicas, a.OriginalReplicas = minimumsAt(3, 2), 3, 3
	}
	for _, tt := range []struct {
		name  string
		edit  func(*plan.Proposal)
		wantB v1beta1.CandidateAllocationStatus
	}{
		{name: "two members lower their minimums", wantB: loweredMember()},
		{name: "a member already at its minimums keeps them", edit: memberB(atItsMinimums), wantB: func() v1beta1.CandidateAllocationStatus {
			a := loweringMember()
			atItsMinimums(&a)
			return a
		}()},
		{name: "a member whose engine minimum is unchanged keeps its current policy", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.CurrentHome, a.CurrentReplicas, a.OriginalReplicas = minimumsAt(3, 4), 3, 3
		}), wantB: func() v1beta1.CandidateAllocationStatus {
			a := loweringMember()
			a.CurrentHome, a.CurrentReplicas, a.OriginalReplicas = minimumsAt(3, 4), 3, 3
			return a
		}()},
		{name: "a member whose policy drops a component", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			a.DesiredHome.ReplicaFloors = a.DesiredHome.ReplicaFloors[:1]
		}), wantB: func() v1beta1.CandidateAllocationStatus {
			a := loweredMember()
			a.CurrentHome.ReplicaFloors = a.CurrentHome.ReplicaFloors[:1]
			a.DesiredHome.ReplicaFloors = a.DesiredHome.ReplicaFloors[:1]
			return a
		}()},
		{name: "an unmatched member that left is passed over", edit: memberB(func(a *v1beta1.CandidateAllocationStatus) {
			*a = v1beta1.CandidateAllocationStatus{ClusterUID: a.ClusterUID}
		}), wantB: v1beta1.CandidateAllocationStatus{ClusterUID: "member-uid"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal := twoLoweringMembers(tt.edit)
			acceptAllLocalMinimums(&proposal)
			if diff := cmp.Diff(loweredMember(), proposal.Assignments["a"]); diff != "" {
				t.Fatalf("member a (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantB, proposal.Assignments["b"]); diff != "" {
				t.Fatalf("member b (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(twoLoweringMembers(tt.edit).InputDigest, proposal.InputDigest); diff != "" || proposal.PauseSurge || proposal.AdoptionDigest != "" {
				t.Fatalf("the plan's own fields changed: %+v", proposal)
			}
		})
	}
}

// TestAcceptAllLocalMinimumsCopiesTheTakenPolicy holds that the policy a
// member takes is its own copy: a later change to the resolved policy does
// not reach the accepted one.
func TestAcceptAllLocalMinimumsCopiesTheTakenPolicy(t *testing.T) {
	proposal := twoLoweringMembers(nil)
	acceptAllLocalMinimums(&proposal)
	a := proposal.Assignments["a"]
	a.DesiredHome.ReplicaFloors[0].Replicas = 9
	if diff := cmp.Diff(minimumsAt(3, 2), a.CurrentHome); diff != "" {
		t.Fatalf("the accepted policy follows the resolved one (-want +got):\n%s", diff)
	}
}

// TestAllResumedRetargetKeepsServingMemberUntilReplacementServes drives a full
// member that was provisioned on its own while a peer's initial inventory was
// unknown, retargets the service to that peer while the inventory is still
// pending, and then lets the inventory arrive. The resumed move must keep the
// serving member, even across an observation it cannot read, until the
// replacement serves its whole floor within the shared allowance. Each stage
// is one pass: what the fleet does before it, and what must hold after it.
func TestAllResumedRetargetKeepsServingMemberUntilReplacementServes(t *testing.T) {
	const replicas = 3
	f := newBackendFixture(t, v1beta1.PlacementModeAll)
	key := client.ObjectKeyFromObject(f.source)
	if err := f.reconciler.Get(t.Context(), key, f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas = ptr.To(replicas)
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	live := func() *v1beta1.InferenceService {
		t.Helper()
		out := &v1beta1.InferenceService{}
		if err := f.reconciler.Get(t.Context(), key, out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	allocationOf := func(source *v1beta1.InferenceService, name string) *v1beta1.CandidateAllocationStatus {
		t.Helper()
		for _, candidate := range source.Status.Placement.Candidates {
			if candidate.Cluster == name {
				return candidate.Allocation
			}
		}
		t.Fatalf("%s has no allocation", name)
		return nil
	}
	setReady := func(name string, ready bool) {
		t.Helper()
		cluster := &v1beta1.WorkloadCluster{}
		if err := f.reconciler.Get(t.Context(), client.ObjectKey{Name: name}, cluster); err != nil {
			t.Fatal(err)
		}
		status := metav1.ConditionFalse
		if ready {
			status = metav1.ConditionTrue
		}
		cluster.Status.Conditions[0].Status = status
		if err := f.reconciler.Update(t.Context(), cluster); err != nil {
			t.Fatal(err)
		}
	}
	var peak int32
	// reconcile runs one pass and records the largest floor the fleet carried.
	reconcile := func() *v1beta1.InferenceService {
		t.Helper()
		current := f.reconcile(t)
		var total int32
		for _, candidate := range current.Status.Placement.Candidates {
			total += candidate.Allocation.CurrentReplicas
		}
		peak = max(peak, total)
		return current
	}
	retained := func(stage string, current *v1beta1.InferenceService) {
		t.Helper()
		a := allocationOf(current, "member-a")
		_, present := allMemberOn(t, f, "member-a")
		if a.CurrentReplicas != replicas || a.DrainRequested || !present {
			t.Fatalf("%s: the serving member was trimmed before its replacement served (current=%d drain=%t member=%t)", stage, a.CurrentReplicas, a.DrainRequested, present)
		}
	}
	publish := func(weights map[string]int32) func() {
		return func() { publishAllRouting(t, f, weights) }
	}

	connected := f.connections.m["member-b"]
	var (
		adoption  string
		projected v1beta1.CandidatePlacement
	)
	stages := []struct {
		name     string
		arrange  func()                                  // what the fleet and the operator do before the pass
		retained bool                                    // the serving member keeps every replica through the pass
		check    func(current *v1beta1.InferenceService) // what else must hold after the pass
	}{
		{
			name: "independent member",
			arrange: func() {
				// The peer is unreachable, so the first member is provisioned on its own.
				delete(f.connections.m, "member-b")
				setReady("member-b", false)
			},
			check: func(initial *v1beta1.InferenceService) {
				adoption = initial.Status.Placement.Plan.AdoptionDigest
				if adoption == "" {
					t.Fatal("unknown member inventory was treated as complete")
				}
				if diff := cmp.Diff(int32(replicas), allocationOf(initial, "member-a").CurrentReplicas); diff != "" {
					t.Fatalf("independent member floor (-want +got):\n%s", diff)
				}
			},
		},
		{
			name: "serving independent member",
			arrange: func() {
				projectAllModeMember(t, f, "member-a", replicas)
				serveAllModeMember(t, f, "member-a", replicas)
				publishAllRouting(t, f, map[string]int32{"member-a": replicas})
			},
			retained: true,
		},
		{
			name: "inventory hold",
			arrange: func() {
				// A retarget to the unknown peer, with room for a whole member, holds.
				source := live()
				source.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-b")
				source.Generation++
				if err := f.reconciler.Update(t.Context(), source); err != nil {
					t.Fatal(err)
				}
			},
			retained: true,
			check: func(held *v1beta1.InferenceService) {
				if diff := cmp.Diff(adoption, held.Status.Placement.Plan.AdoptionDigest); diff != "" {
					t.Fatalf("retarget did not wait for the initial inventory (-want +got):\n%s", diff)
				}
				if condition := held.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Reason != "AwaitingHomeInputs" {
					t.Fatalf("hold condition = %+v", condition)
				}
				a := allocationOf(held, "member-a")
				if diff := cmp.Diff([]int32{replicas, 0}, []int32{a.CurrentReplicas, a.DesiredReplicas}); diff != "" {
					t.Fatalf("held floors (-want +got):\n%s", diff)
				}
			},
		},
		{
			name: "acknowledged hold",
			arrange: func() {
				projectAllModeMember(t, f, "member-a", replicas)
				publishAllRouting(t, f, map[string]int32{"member-a": replicas})
			},
			retained: true,
		},
		{
			name: "resume",
			arrange: func() {
				// The peer's inventory arrives: the move resumes and places the replacement.
				f.connections.m["member-b"] = connected
				setReady("member-b", true)
			},
			retained: true,
			check: func(resumed *v1beta1.InferenceService) {
				if diff := cmp.Diff("", resumed.Status.Placement.Plan.AdoptionDigest); diff != "" {
					t.Fatalf("inventory hold survived recovery (-want +got):\n%s", diff)
				}
			},
		},
		{
			name: "replacement placement",
			arrange: func() {
				projectAllModeMember(t, f, "member-a", replicas)
				publishAllRouting(t, f, map[string]int32{"member-a": replicas})
			},
			retained: true,
			check: func(placed *v1beta1.InferenceService) {
				if diff := cmp.Diff(int32(replicas), allocationOf(placed, "member-b").CurrentReplicas); diff != "" {
					t.Fatalf("replacement floor (-want +got):\n%s", diff)
				}
				if _, ok := allMemberOn(t, f, "member-b"); !ok {
					t.Fatal("replacement member was not created")
				}
			},
		},
		{
			name: "replacement projected",
			arrange: func() {
				projectAllModeMember(t, f, "member-a", replicas)
				projectAllModeMember(t, f, "member-b", replicas)
				publishAllRouting(t, f, map[string]int32{"member-a": replicas})
			},
			retained: true,
		},
		{
			name: "unreadable observation",
			arrange: func() {
				// One unreadable observation reports the serving member at zero readiness
				// while it stays addressable, so the publisher withdraws its weight. The
				// member keeps its acknowledged plan behind an unknown observation, and that
				// kept acknowledgement is not a fresh reading: an unknown member cannot
				// acknowledge the surge pause, so the move still holds.
				projected = candidateOf(t, live(), "member-a")
				if !projected.ObservationKnown || projected.AppliedPlanID == "" {
					t.Fatalf("serving member has no acknowledged plan before the unreadable pass: %+v", projected)
				}
				f.connections.m["member-a"] = unreadableAllMember(f, "member-a")
			},
			retained: true,
			check: func(unknown *v1beta1.InferenceService) {
				candidate := candidateOf(t, unknown, "member-a")
				if candidate.ObservationKnown || candidate.ReadyReplicas != 0 || candidate.Phase != v1beta1.CandidatePhaseAdmitted || candidate.Endpoint == nil {
					t.Fatalf("unreadable member reported as %+v", candidate)
				}
				if diff := cmp.Diff(projected.AppliedPlanID, candidate.AppliedPlanID); diff != "" {
					t.Fatalf("unreadable observation changed the acknowledged plan (-want +got):\n%s", diff)
				}
				if condition := unknown.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionFalse || condition.Reason != "AwaitingSurgePause" {
					t.Fatalf("kept acknowledgement advanced the move: %+v", condition)
				}
				if condition := unknown.Status.GetCondition(v1beta1.PlacementSatisfied); condition != nil && condition.Status == corev1.ConditionTrue {
					t.Fatalf("kept acknowledgement satisfied the plan: %+v", condition)
				}
			},
		},
		{
			name: "unrouted serving member",
			arrange: func() {
				f.connections.m["member-a"] = workloadcluster.NewNeverCachingClient(f.workers["member-a"])
				publishAllRouting(t, f, map[string]int32{"member-a": 0})
			},
			retained: true,
		},
		{
			name:     "routing restored",
			arrange:  publish(map[string]int32{"member-a": replicas}),
			retained: true,
		},
		{
			name: "replacement serving before publication",
			arrange: func() {
				// Only a replacement serving its whole floor releases the original member.
				serveAllModeMember(t, f, "member-b", replicas)
				projectAllModeMember(t, f, "member-b", replicas)
			},
			retained: true,
		},
		{
			name:    "serving replacement requests the drain",
			arrange: publish(map[string]int32{"member-a": replicas, "member-b": replicas}),
			check: func(draining *v1beta1.InferenceService) {
				if a := allocationOf(draining, "member-a"); !a.DrainRequested || a.CurrentReplicas != replicas {
					t.Fatalf("serving replacement did not request the original drain: %+v", a)
				}
			},
		},
		{
			name: "drained member",
			arrange: func() {
				projectAllModeMember(t, f, "member-a", replicas)
				projectAllModeMember(t, f, "member-b", replicas)
				publishAllRouting(t, f, map[string]int32{"member-a": 0, "member-b": replicas})
			},
			check: func(released *v1beta1.InferenceService) {
				if diff := cmp.Diff(int32(0), allocationOf(released, "member-a").CurrentReplicas); diff != "" {
					t.Fatalf("drained floor (-want +got):\n%s", diff)
				}
			},
		},
		{
			name: "original member removed",
			arrange: func() {
				projectAllModeMember(t, f, "member-b", replicas)
				publishAllRouting(t, f, map[string]int32{"member-a": 0, "member-b": replicas})
			},
			check: func(*v1beta1.InferenceService) {
				if _, ok := allMemberOn(t, f, "member-a"); ok {
					t.Fatal("drained original member remains")
				}
				if diff := cmp.Diff(int32(replicas), allocationOf(live(), "member-b").CurrentReplicas); diff != "" {
					t.Fatalf("replacement floor after the move (-want +got):\n%s", diff)
				}
			},
		},
	}
	for _, stage := range stages {
		if stage.arrange != nil {
			stage.arrange()
		}
		current := reconcile()
		if stage.retained {
			retained(stage.name, current)
		}
		if stage.check != nil {
			stage.check(current)
		}
	}
	if peak > 2*replicas {
		t.Fatalf("the move carried %d replicas, more than one whole member above the floor", peak)
	}
}
