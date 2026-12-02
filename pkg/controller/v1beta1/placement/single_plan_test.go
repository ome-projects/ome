package placement

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func singleFixture(t *testing.T, pd bool) *backendFixture {
	t.Helper()
	f := newBackendFixture(t, v1beta1.PlacementModeSingle)
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
		t.Fatal(err)
	}
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(3), 9
	if pd {
		f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3), MaxReplicas: 9}, Runner: f.source.Spec.Engine.Runner.DeepCopy()}
	}
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	return f
}

func seedSingleAdmission(t *testing.T, f *backendFixture, name string, components ...v1beta1.ComponentType) {
	t.Helper()
	member := &v1beta1.InferenceService{}
	if err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), member); err != nil {
		t.Fatal(err)
	}
	for _, component := range components {
		ir := irWithInstances(component, true, false, false)
		ir.Name, ir.Namespace = member.Name+"-"+string(component), member.Namespace
		objects := observedWorkerObjects(member.DeepCopy(), ir)
		for _, obj := range objects[2:] {
			if err := f.workers[name].Create(t.Context(), obj); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestSingleRacePersistsBeforeMemberWrites(t *testing.T) {
	for _, tt := range []struct {
		name   string
		pd     bool
		floor  *int
		a, b   []v1beta1.ComponentType
		winner string
	}{
		{name: "one admitted instance wins below the floor", a: []v1beta1.ComponentType{v1beta1.EngineComponent}, winner: "member-a"},
		{name: "lexical tie", a: []v1beta1.ComponentType{v1beta1.EngineComponent}, b: []v1beta1.ComponentType{v1beta1.EngineComponent}, winner: "member-a"},
		{name: "every declared component is required", pd: true, a: []v1beta1.ComponentType{v1beta1.EngineComponent}, b: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, winner: "member-b"},
		{name: "partial component admission keeps race open", pd: true, a: []v1beta1.ComponentType{v1beta1.EngineComponent}},
		{name: "zero nominees await external admission", floor: ptr.To(0)},
		{name: "zero floor winner retains its member", floor: ptr.To(0), a: []v1beta1.ComponentType{v1beta1.EngineComponent}, winner: "member-a"},
		{name: "zero floor disaggregated race", floor: ptr.To(0), pd: true, a: []v1beta1.ComponentType{v1beta1.EngineComponent}, b: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, winner: "member-b"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, tt.pd)
			floor := 3
			if tt.floor != nil {
				floor = *tt.floor
				f.source.Spec.Engine.MinReplicas = ptr.To(floor)
				if f.source.Spec.Decoder != nil {
					f.source.Spec.Decoder.MinReplicas = ptr.To(floor)
				}
				if err := f.reconciler.Update(t.Context(), f.source); err != nil {
					t.Fatal(err)
				}
			}
			created, deleted := []string{}, []string{}
			for name, worker := range f.workers {
				watched := fakeclient.Wrap(t, worker, fakeclient.WithInterceptors(interceptor.Funcs{
					Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if member, ok := obj.(*v1beta1.InferenceService); ok {
							live := &v1beta1.InferenceService{}
							if err := f.reconciler.Get(ctx, client.ObjectKeyFromObject(f.source), live); err != nil {
								return err
							}
							p, err := protocol.FromDerived(member)
							if err != nil || p == nil || live.Status.Placement == nil || live.Status.Placement.Plan == nil {
								t.Fatalf("creation lacks persisted authority: %v", err)
							}
							if diff := cmp.Diff(live.Status.Placement.Plan.ID, p.PlanID); diff != "" {
								t.Fatal(diff)
							}
							if diff := cmp.Diff("", live.Status.Placement.Plan.Winner); diff != "" {
								t.Fatal(diff)
							}
							created = append(created, name)
						}
						return cl.Create(ctx, obj, opts...)
					},
					Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						live := &v1beta1.InferenceService{}
						if err := f.reconciler.Get(ctx, client.ObjectKeyFromObject(f.source), live); err != nil {
							return err
						}
						if live.Status.Placement.Plan.Winner == "" {
							t.Fatal("cleanup preceded committed winner")
						}
						if diff := cmp.Diff(tt.winner, live.Status.Placement.Plan.Winner); diff != "" {
							t.Fatal(diff)
						}
						options := (&client.DeleteOptions{}).ApplyOptions(opts)
						if options.Preconditions == nil || options.Preconditions.UID == nil || options.Preconditions.ResourceVersion == nil {
							t.Fatal("cleanup lacks conditional identity")
						}
						deleted = append(deleted, name)
						return cl.Delete(ctx, obj, opts...)
					},
				}))
				f.connections.m[name] = workloadcluster.NewNeverCachingClient(watched)
			}
			race := f.reconcile(t)
			if diff := cmp.Diff([]string{"member-a", "member-b"}, created); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff("AwaitingSingleWinner", race.Status.GetCondition(v1beta1.PlacementSatisfied).Reason); diff != "" {
				t.Fatal(diff)
			}
			seedSingleAdmission(t, f, "member-a", tt.a...)
			seedSingleAdmission(t, f, "member-b", tt.b...)
			got := f.reconcile(t)
			if diff := cmp.Diff(tt.winner, got.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.winner, got.Status.Placement.Cluster); diff != "" {
				t.Fatal(diff)
			}
			wantDeleted := []string{}
			if tt.winner != "" {
				loser := "member-b"
				if tt.winner == loser {
					loser = "member-a"
				}
				wantDeleted = append(wantDeleted, loser)
				if diff := cmp.Diff(int64(floor), got.Status.Placement.Plan.AssignedReplicas); diff != "" {
					t.Fatal(diff)
				}
				if got.Status.Placement.Plan.ID == race.Status.Placement.Plan.ID {
					t.Fatal("winner reused race authority")
				}
			}
			if diff := cmp.Diff(wantDeleted, deleted); diff != "" {
				t.Fatal(diff)
			}
			for _, c := range got.Status.Placement.Candidates {
				if c.Cluster == tt.winner {
					if diff := cmp.Diff(int32(1), c.AdmittedReplicas); diff != "" {
						t.Fatal(diff)
					}
				}
			}
		})
	}
}

func TestSingleWinnerFailureCannotDeleteLosers(t *testing.T) {
	for _, tt := range []struct {
		name  string
		prune bool
	}{
		{name: "status update fails"}, {name: "winner field pruned", prune: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
			base := f.reconciler.Client
			f.reconciler.Client = fakeclient.Wrap(t, base.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				s := obj.(*v1beta1.InferenceService)
				if s.Status.Placement != nil && s.Status.Placement.Plan != nil && s.Status.Placement.Plan.Winner != "" {
					if !tt.prune {
						return errors.New("status unavailable")
					}
					s = s.DeepCopy()
					s.Status.Placement.Plan.Winner = ""
				}
				return cl.SubResource(sub).Update(ctx, s, opts...)
			}}))
			_, err := f.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)})
			if err != nil && !errors.Is(err, plan.ErrStaleSnapshot) {
				t.Fatal(err)
			}
			if !tt.prune {
				condition := readSingleSource(t, f).Status.GetCondition(v1beta1.PlacementConverged)
				if condition == nil || condition.Status != corev1.ConditionFalse || condition.Reason != "WinnerNotPersisted" {
					t.Fatalf("refused cluster selection reported %+v", condition)
				}
			}
			for _, worker := range f.workers {
				if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); err != nil {
					t.Fatalf("OME removed a member before saving the chosen cluster: %v", err)
				}
			}
			f.reconciler.Client = base
			got := f.reconcile(t)
			if diff := cmp.Diff("member-a", got.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestSingleRestartRetainsNominations(t *testing.T) {
	f := singleFixture(t, false)
	f.reconcile(t)
	seedSingleAdmission(t, f, "member-b", v1beta1.EngineComponent)
	f.reconciler.dispatcher = newIncrementalDispatcher(1, time.Hour)
	got := f.reconcile(t)
	if diff := cmp.Diff("member-b", got.Status.Placement.Plan.Winner); diff != "" {
		t.Fatal(diff)
	}
}

func TestSingleNominationsMustPersistBeforeCreation(t *testing.T) {
	for _, tt := range []struct {
		name  string
		prune bool
	}{
		{name: "status unavailable"}, {name: "plan pruned", prune: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			base := f.reconciler.Client
			f.reconciler.Client = fakeclient.Wrap(t, base.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				s := obj.(*v1beta1.InferenceService).DeepCopy()
				if s.Status.Placement != nil && s.Status.Placement.Plan != nil {
					if !tt.prune {
						return errors.New("status unavailable")
					}
					s.Status.Placement.Plan = nil
				}
				return cl.SubResource(sub).Update(ctx, s, opts...)
			}}))
			f.reconcile(t)
			for _, worker := range f.workers {
				if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
					t.Fatalf("unpersisted nominations created a member: %v", err)
				}
			}
			f.reconciler.Client = base
			got := f.reconcile(t)
			if got.Status.Placement.Plan == nil {
				t.Fatal("recovered API did not accept race")
			}
		})
	}
}

func TestSingleProposalRejectsUnverifiedAuthority(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*backendFixture, *v1beta1.InferenceService)
	}{
		{name: "unidentified registration", edit: func(f *backendFixture, _ *v1beta1.InferenceService) { f.clusters[0].UID = "" }},
		{name: "duplicate registration", edit: func(f *backendFixture, _ *v1beta1.InferenceService) { f.clusters = append(f.clusters, f.clusters[0]) }},
		{name: "replaced registration", edit: func(f *backendFixture, _ *v1beta1.InferenceService) { f.clusters[0].UID = "replacement" }},
		{name: "foreign source plan", edit: func(_ *backendFixture, s *v1beta1.InferenceService) {
			s.Status.Placement.Plan.SourceUID = "other-source"
		}},
		{name: "paused authority cannot start race", edit: func(_ *backendFixture, s *v1beta1.InferenceService) { s.Status.Placement.Plan.PauseSurge = true }},
		{name: "other mode cannot start race", edit: func(_ *backendFixture, s *v1beta1.InferenceService) {
			s.Status.Placement.Plan.Mode = v1beta1.PlacementModeAll
		}},
		{name: "incomplete accepted assignments", edit: func(_ *backendFixture, s *v1beta1.InferenceService) {
			s.Status.Placement.Candidates[0].Allocation = nil
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			s := f.reconcile(t)
			tt.edit(f, s)
			before := s.DeepCopy()
			_, err := f.reconciler.singleProposal(t.Context(), s, f.clusters, "", []string{"member-a", "member-b"})
			if err == nil {
				t.Fatal("unverified authority accepted")
			}
			if diff := cmp.Diff(before, s); diff != "" {
				t.Fatalf("proposal mutated accepted state: %s", diff)
			}
		})
	}
}

func TestSingleRetainedWinnerHolds(t *testing.T) {
	for _, tt := range []struct {
		name   string
		edit   func(*testing.T, *backendFixture, *v1beta1.InferenceService)
		reason string
	}{
		{name: "stale top level winner cannot reopen race", edit: func(t *testing.T, f *backendFixture, s *v1beta1.InferenceService) {
			s.Status.Placement.Cluster = "member-b"
			if err := f.reconciler.Status().Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "affinity change keeps the winner until routing is known", edit: func(t *testing.T, f *backendFixture, s *v1beta1.InferenceService) {
			s.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-b")
			s.Generation++
			if err := f.reconciler.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "no matching peers retains healthy winner", edit: func(t *testing.T, f *backendFixture, s *v1beta1.InferenceService) {
			s.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-c")
			s.Generation++
			if err := f.reconciler.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "unreachable winner is not failed", edit: func(_ *testing.T, f *backendFixture, _ *v1beta1.InferenceService) {
			delete(f.connections.m, "member-a")
		}},
		{name: "replacement registration cannot assume winner identity", edit: func(t *testing.T, f *backendFixture, _ *v1beta1.InferenceService) {
			c := readyWC("member-a", nil)
			if err := f.reconciler.Delete(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			c.UID = "replacement"
			if err := f.reconciler.Create(t.Context(), c); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
			f.reconcile(t)
			accepted := f.reconcile(t)
			tt.edit(t, f, accepted)
			got := f.reconcile(t)
			if diff := cmp.Diff("member-a", got.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff("member-a", got.Status.Placement.Cluster); diff != "" {
				t.Fatal(diff)
			}
			if tt.reason != "" {
				condition := got.Status.GetCondition(v1beta1.PlacementConverged)
				if condition == nil || condition.Status != corev1.ConditionFalse {
					t.Fatalf("missing hold: %v", condition)
				}
				if diff := cmp.Diff(tt.reason, condition.Reason); diff != "" {
					t.Fatal(diff)
				}
			}
			if err := f.workers["member-b"].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
				t.Fatalf("retained winner started new race: %v", err)
			}
		})
	}
}

func TestSingleModeChangeReportsOnlyWinnerHealth(t *testing.T) {
	for _, tt := range []struct {
		name  string
		state memberObservationState
		want  corev1.ConditionStatus
	}{
		{name: "unready winner cannot borrow loser readiness", state: memberPresent, want: corev1.ConditionFalse},
		{name: "unknown winner cannot borrow loser readiness", state: memberUnknown, want: corev1.ConditionUnknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
			s := f.reconcile(t)
			s.Spec.Placement.Mode = v1beta1.PlacementModeAll
			s.Generation++
			if err := f.reconciler.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			observations := newPlacementObservations(s, f.clusters)
			observations.members["member-a"] = memberObservation{state: tt.state, candidate: v1beta1.CandidatePlacement{Cluster: "member-a", Phase: v1beta1.CandidatePhaseAdmitted}}
			observations.members["member-b"] = memberObservation{state: memberPresent, serving: true, candidate: v1beta1.CandidatePlacement{Cluster: "member-b", Phase: v1beta1.CandidatePhaseAdmitted, AdmittedReplicas: 3, ReadyReplicas: 3, Endpoint: apis.HTTPS("member-b.example.com")}}
			if _, err := f.reconciler.writeSplitHold(t.Context(), s, observations, "PlacementModeChangeBlocked", errors.New("accepted mode held")); err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(s), got); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff("member-a", got.Status.Placement.Cluster); diff != "" {
				t.Fatal(diff)
			}
			if got.Status.URL != nil {
				t.Fatal("loser endpoint published")
			}
			if diff := cmp.Diff(tt.want, got.Status.GetCondition(apis.ConditionReady).Status); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

// TestSingleUnreadableWinnerKeepsAppliedPlan converges a Single winner, then
// makes one pass unable to read it: once through a lost connection, once with
// only its component inventory unreadable. The pass keeps the plan the winner
// last acknowledged and holds convergence instead of deciding on the kept
// value; the next readable pass reconverges.
func TestSingleUnreadableWinnerKeepsAppliedPlan(t *testing.T) {
	for _, tt := range []struct {
		name   string
		unread func(*backendFixture)
		known  bool
	}{
		{name: "lost connection", unread: func(f *backendFixture) { delete(f.connections.m, "member-a") }},
		{name: "unreadable component inventory", known: true, unread: func(f *backendFixture) { f.connections.m["member-a"] = unreadableAllMember(f, "member-a") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
			f.reconcile(t)
			f.reconcile(t)
			acknowledgeSingleFloor(t, f, "member-a", 3)
			settled := f.reconcile(t)
			if condition := settled.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionTrue {
				t.Fatalf("winner did not converge: %+v", condition)
			}
			before := candidateOf(t, settled, "member-a")
			if !before.ObservationKnown || before.AppliedPlanID != settled.Status.Placement.Plan.ID {
				t.Fatalf("winner has not acknowledged the accepted plan: %+v", before)
			}

			readable := f.connections.m["member-a"]
			tt.unread(f)
			unknown := f.reconcile(t)
			f.connections.m["member-a"] = readable
			if diff := cmp.Diff(settled.Status.Placement.Plan, unknown.Status.Placement.Plan); diff != "" {
				t.Fatalf("unreadable pass changed the accepted plan (-want +got):\n%s", diff)
			}
			got := candidateOf(t, unknown, "member-a")
			if diff := cmp.Diff(before.AppliedPlanID, got.AppliedPlanID); diff != "" {
				t.Fatalf("unreadable pass blanked the winner's acknowledged plan (-want +got):\n%s", diff)
			}
			// The observation flag follows the standing read; the kept
			// acknowledgement never satisfies the winner-applied decision.
			if diff := cmp.Diff(tt.known, got.ObservationKnown); diff != "" {
				t.Fatalf("observation flag (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff("AwaitingMemberConvergence", unknown.Status.GetCondition(v1beta1.PlacementConverged).Reason); diff != "" {
				t.Fatalf("unreadable pass decided on the kept acknowledgement (-want +got):\n%s", diff)
			}
			if err := f.workers["member-b"].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
				t.Fatalf("unreadable pass reopened the race: %v", err)
			}

			recovered := f.reconcile(t)
			if condition := recovered.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionTrue {
				t.Fatalf("readable pass did not reconverge: %+v", condition)
			}
			if diff := cmp.Diff(before, candidateOf(t, recovered, "member-a")); diff != "" {
				t.Fatalf("readable pass did not restore the candidate (-want +got):\n%s", diff)
			}
		})
	}
}

// TestRecordSingleMemberRules locks every rule recordSingleMember decides:
// which rows reach the published status, and which member sets the phase.
func TestRecordSingleMemberRules(t *testing.T) {
	endpoint := apis.HTTPS("member-a.example.com")
	allocated := &v1beta1.CandidateAllocationStatus{}
	admitting := v1beta1.CandidatePlacement{Cluster: "member-a", Phase: v1beta1.CandidatePhaseAdmitting, Endpoint: endpoint}
	admitted := v1beta1.CandidatePlacement{Cluster: "member-a", Phase: v1beta1.CandidatePhaseAdmitted, Endpoint: endpoint}
	other := v1beta1.CandidatePlacement{Cluster: "member-b", Phase: v1beta1.CandidatePhaseAdmitted}
	placed := &v1beta1.InferenceService{Status: v1beta1.InferenceServiceStatus{Placement: &v1beta1.PlacementStatus{
		Phase:   v1beta1.PlacementPhaseAdmitting,
		Cluster: "member-a",
		Plan:    &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: "member-a"},
	}}}
	pendingIdentity := &v1beta1.InferenceService{Status: v1beta1.InferenceServiceStatus{Placement: &v1beta1.PlacementStatus{
		Phase:   v1beta1.PlacementPhasePending,
		Cluster: "member-a",
	}}}
	for _, tt := range []struct {
		name                 string
		source               *v1beta1.InferenceService
		cluster              string
		chosen               string
		candidate            v1beta1.CandidatePlacement
		member               memberObservation
		flags                singleStatusFlags
		wantPhase            v1beta1.PlacementPhase
		wantRows             int
		wantReady            bool
		wantReadinessUnknown bool
		wantLost             bool
		wantEndpoint         bool
	}{
		{name: "allocated absent race member keeps its row", source: placed, cluster: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberAbsent}, wantPhase: v1beta1.PlacementPhasePending, wantRows: 1},
		{name: "unallocated absent race member leaves no row", source: placed, cluster: "member-a", candidate: admitting, member: memberObservation{state: memberAbsent}, wantPhase: v1beta1.PlacementPhasePending},
		{name: "unallocated present race member keeps its row and admits", source: placed, cluster: "member-a", candidate: admitting, member: memberObservation{state: memberPresent}, wantPhase: v1beta1.PlacementPhaseAdmitting, wantRows: 1},
		{name: "pending chosen identity hides the unallocated present row", source: pendingIdentity, cluster: "member-a", candidate: admitting, member: memberObservation{state: memberPresent}, wantPhase: v1beta1.PlacementPhaseAdmitting},
		{name: "unallocated unknown race member keeps its row and marks unknown", source: placed, cluster: "member-a", candidate: admitting, member: memberObservation{state: memberUnknown}, wantPhase: v1beta1.PlacementPhaseAdmitting, wantRows: 1, wantReadinessUnknown: true},
		{name: "another member never sets the phase", source: placed, cluster: "member-b", chosen: "member-a", candidate: withAllocation(other, allocated), member: memberObservation{state: memberPresent, serving: true}, wantPhase: v1beta1.PlacementPhasePending, wantRows: 1},
		{name: "another absent member keeps its row without setting the phase", source: placed, cluster: "member-b", chosen: "member-a", candidate: withAllocation(other, allocated), member: memberObservation{state: memberAbsent}, wantPhase: v1beta1.PlacementPhasePending, wantRows: 1},
		{name: "terminal chosen member fails the placement", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberPresent, terminal: true}, wantPhase: v1beta1.PlacementPhaseFailed, wantRows: 1},
		{name: "absent chosen member loses the placement", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberAbsent}, wantPhase: v1beta1.PlacementPhasePending, wantRows: 1, wantLost: true},
		{name: "absent chosen member without allocation loses it rowless", source: placed, cluster: "member-a", chosen: "member-a", candidate: admitting, member: memberObservation{state: memberAbsent}, wantPhase: v1beta1.PlacementPhasePending, wantLost: true},
		{name: "unknown chosen member keeps the stored phase and endpoint", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberUnknown}, wantPhase: v1beta1.PlacementPhaseAdmitting, wantRows: 1, wantReadinessUnknown: true, wantEndpoint: true},
		{name: "admitted serving chosen member is placed", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitted, allocated), member: memberObservation{state: memberPresent, serving: true}, wantPhase: v1beta1.PlacementPhasePlaced, wantRows: 1, wantReady: true, wantEndpoint: true},
		{name: "admitted chosen member without serving is placed but not ready", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitted, allocated), member: memberObservation{state: memberPresent}, wantPhase: v1beta1.PlacementPhasePlaced, wantRows: 1, wantEndpoint: true},
		{name: "idle chosen member is placed without admission", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberPresent}, flags: singleStatusFlags{chosenIdle: true}, wantPhase: v1beta1.PlacementPhasePlaced, wantRows: 1, wantEndpoint: true},
		{name: "kept chosen member is placed without admission", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberPresent, serving: true}, flags: singleStatusFlags{chosenKeptPlaced: true}, wantPhase: v1beta1.PlacementPhasePlaced, wantRows: 1, wantReady: true, wantEndpoint: true},
		{name: "admitting chosen member stays admitting", source: placed, cluster: "member-a", chosen: "member-a", candidate: withAllocation(admitting, allocated), member: memberObservation{state: memberPresent}, wantPhase: v1beta1.PlacementPhaseAdmitting, wantRows: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result := &placementResult{phase: v1beta1.PlacementPhasePending}
			recordSingleMember(result, tt.source, tt.cluster, tt.chosen, tt.candidate, tt.member, &tt.flags)
			if diff := cmp.Diff(tt.wantPhase, result.phase); diff != "" {
				t.Errorf("phase (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantRows, len(result.candidates)); diff != "" {
				t.Errorf("rows (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantReady, result.ready); diff != "" {
				t.Errorf("ready (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantReadinessUnknown, result.readinessUnknown); diff != "" {
				t.Errorf("readiness unknown (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantLost, result.placementLost); diff != "" {
				t.Errorf("placement lost (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantEndpoint, result.url != nil); diff != "" {
				t.Errorf("endpoint published (-want +got):\n%s", diff)
			}
		})
	}
}

func withAllocation(candidate v1beta1.CandidatePlacement, allocation *v1beta1.CandidateAllocationStatus) v1beta1.CandidatePlacement {
	candidate.Allocation = allocation
	return candidate
}

// TestReadChosenClusterRules locks every standing readChosenCluster returns:
// when the pass holds, when it moves, and when the race reopens.
func TestReadChosenClusterRules(t *testing.T) {
	const chosen = "member-a"
	chosenSource := func() *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{UID: "single-lock"},
			Status: v1beta1.InferenceServiceStatus{Placement: &v1beta1.PlacementStatus{
				Phase:   v1beta1.PlacementPhaseAdmitting,
				Cluster: chosen,
				Plan:    &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: chosen, SourceUID: "single-lock"},
			}},
		}
	}
	observations := func(member memberObservation, matches bool) *placementObservations {
		return &placementObservations{
			members: map[string]memberObservation{chosen: member},
			matches: map[string]bool{chosen: matches},
		}
	}
	present := func(phase v1beta1.CandidatePlacementPhase) memberObservation {
		return memberObservation{state: memberPresent, candidate: v1beta1.CandidatePlacement{Cluster: chosen, Phase: phase}}
	}
	for _, tt := range []struct {
		name     string
		source   func() *v1beta1.InferenceService
		member   memberObservation
		matches  bool
		eligible []string
		expired  bool
		want     singleStanding
		// wantHeldReason asks for a non-empty hold reason without restating
		// its bytes: TestSinglePlacementDeletedOnMemberIsRecreated checks them.
		wantHeldReason bool
	}{
		{name: "no chosen cluster reopens the race", source: func() *v1beta1.InferenceService {
			s := chosenSource()
			s.Status.Placement.Plan.Winner = ""
			return s
		}, member: present(v1beta1.CandidatePhaseAdmitted), matches: true, eligible: []string{chosen}},
		{name: "unknown chosen member holds without a reason", source: chosenSource, member: memberObservation{state: memberUnknown}, matches: true, eligible: []string{chosen}, want: singleStanding{held: true}},
		{name: "terminal chosen member holds without a reason", source: chosenSource, member: memberObservation{state: memberPresent, terminal: true}, matches: true, eligible: []string{chosen}, want: singleStanding{held: true}},
		{name: "absent chosen member holds while grace lasts", source: chosenSource, member: memberObservation{state: memberAbsent}, matches: true, eligible: []string{chosen}, want: singleStanding{held: true}, wantHeldReason: true},
		{name: "absent chosen member reopens after grace", source: chosenSource, member: memberObservation{state: memberAbsent}, matches: true, eligible: []string{chosen}, expired: true},
		{name: "absent chosen member holds with no eligible cluster", source: chosenSource, member: memberObservation{state: memberAbsent}, matches: true, expired: true, want: singleStanding{held: true}, wantHeldReason: true},
		{name: "unadmitted present member holds while grace lasts", source: chosenSource, member: present(v1beta1.CandidatePhaseAdmitting), matches: true, eligible: []string{chosen}, want: singleStanding{held: true}, wantHeldReason: true},
		{name: "unadmitted present member reopens after grace", source: chosenSource, member: present(v1beta1.CandidatePhaseAdmitting), matches: true, eligible: []string{chosen}, expired: true},
		{name: "chosen member that stopped matching moves", source: chosenSource, member: present(v1beta1.CandidatePhaseAdmitted), eligible: []string{chosen}, want: singleStanding{chosen: chosen, moves: true}},
		{name: "chosen member outside eligible holds for its inputs", source: chosenSource, member: present(v1beta1.CandidatePhaseAdmitted), matches: true, want: singleStanding{held: true, reason: "AwaitingHomeInputs"}},
		{name: "matching eligible chosen member stays", source: chosenSource, member: present(v1beta1.CandidatePhaseAdmitted), matches: true, eligible: []string{chosen}, want: singleStanding{chosen: chosen}},
		{name: "unreadable zero minimum observation holds for convergence", source: func() *v1beta1.InferenceService {
			s := chosenSource()
			s.Status.Placement.Candidates = []v1beta1.CandidatePlacement{{
				Cluster: chosen,
				Allocation: &v1beta1.CandidateAllocationStatus{CurrentHome: &v1beta1.PlacementHomePolicy{
					ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent}},
				}},
			}}
			return s
		}, member: present(v1beta1.CandidatePhaseAdmitted), matches: true, eligible: []string{chosen}, want: singleStanding{held: true, reason: reasonAwaitingMemberConvergence}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := &Reconciler{Log: logr.Discard()}
			source := tt.source()
			if tt.expired {
				r.winnerLostSince.Store(source.UID, time.Now().Add(-2*DefaultWinnerLostGrace))
			}
			got := r.readChosenCluster(t.Context(), source, tt.eligible, observations(tt.member, tt.matches))
			if tt.wantHeldReason {
				if got.reason == "" {
					t.Error("held standing carries no reason")
				}
				got.reason = ""
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(singleStanding{})); diff != "" {
				t.Errorf("standing (-want +got):\n%s", diff)
			}
		})
	}
}

// TestReconcileSinglePlannedHolds locks what reconcileSinglePlanned writes for
// each hold: a kept chosen cluster, a named reason, or an open race.
func TestReconcileSinglePlannedHolds(t *testing.T) {
	for _, tt := range []struct {
		name  string
		setup func(*testing.T, *backendFixture, *placementObservations)
		check func(*testing.T, *backendFixture, ctrl.Result, error)
	}{
		{name: "unreadable chosen cluster keeps its plan and starts no race", setup: setupUnreadableChosen, check: checkChosenKept},
		{name: "unidentified registration reports the unresolved policy", setup: setupUnidentifiedRegistration, check: checkPolicyUnresolved},
		{name: "refused plan write holds before any member write", setup: setupRefusedPlanWrite, check: checkPlanHeld},
		{name: "fresh race opens without a chosen cluster", setup: setupFreshRace, check: checkRaceOpen},
		{name: "retained chosen cluster stays committed", setup: setupRetainedChosen, check: checkChosenRetained},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeSingle)
			eligible := []string{"member-a", "member-b"}
			ctx, err := f.reconciler.preflightBackends(t.Context(), f.source, f.clusters, eligible)
			if err != nil {
				t.Fatal(err)
			}
			observations := newPlacementObservations(f.source, f.clusters)
			tt.setup(t, f, observations)
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), f.source); err != nil {
				t.Fatal(err)
			}
			result, err := f.reconciler.reconcileSinglePlanned(ctx, f.source, f.clusters, eligible, observations)
			tt.check(t, f, result, err)
		})
	}
}

func commitSingleChosen(t *testing.T, f *backendFixture) {
	t.Helper()
	f.source.Status.Placement = &v1beta1.PlacementStatus{
		Phase:   v1beta1.PlacementPhaseAdmitting,
		Cluster: "member-a",
		Plan:    &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: "member-a", SourceUID: f.source.UID, ID: "plan-1"},
		Candidates: []v1beta1.CandidatePlacement{
			{Cluster: "member-a", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: f.clusters[0].UID}},
			{Cluster: "member-b", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: f.clusters[1].UID}},
		},
	}
	if err := f.reconciler.Status().Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
}

func singleMemberOn(t *testing.T, f *backendFixture, name string) bool {
	t.Helper()
	err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("read service on %s: %v", name, err)
	}
	return err == nil
}

func readSingleSource(t *testing.T, f *backendFixture) *v1beta1.InferenceService {
	t.Helper()
	got := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), got); err != nil {
		t.Fatal(err)
	}
	return got
}

func setupUnreadableChosen(t *testing.T, f *backendFixture, observations *placementObservations) {
	t.Helper()
	commitSingleChosen(t, f)
	observations.members["member-a"] = memberObservation{state: memberUnknown}
}

func checkChosenKept(t *testing.T, f *backendFixture, _ ctrl.Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got := readSingleSource(t, f)
	if diff := cmp.Diff("member-a", got.Status.Placement.Plan.Winner); diff != "" {
		t.Fatal(diff)
	}
	if singleMemberOn(t, f, "member-b") {
		t.Fatal("held pass started a race on member-b")
	}
}

func setupUnidentifiedRegistration(_ *testing.T, f *backendFixture, _ *placementObservations) {
	f.clusters[0].UID = ""
}

func checkPolicyUnresolved(t *testing.T, f *backendFixture, _ ctrl.Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got := readSingleSource(t, f)
	condition := got.Status.GetCondition(v1beta1.PlacementConverged)
	if condition == nil {
		t.Fatal("missing placement condition")
	}
	if diff := cmp.Diff(reasonClusterPolicyUnresolved, condition.Reason); diff != "" {
		t.Fatal(diff)
	}
	if diff := cmp.Diff("Single placement requires distinct identified registrations", condition.Message); diff != "" {
		t.Fatal(diff)
	}
}

func setupRefusedPlanWrite(t *testing.T, f *backendFixture, _ *placementObservations) {
	t.Helper()
	base := f.reconciler.Client
	f.reconciler.Client = fakeclient.Wrap(t, base.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if s := obj.(*v1beta1.InferenceService); s.Status.Placement != nil && s.Status.Placement.Plan != nil {
				return errors.New("status unavailable")
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
	}))
	t.Cleanup(func() { f.reconciler.Client = base })
}

func checkPlanHeld(t *testing.T, f *backendFixture, _ ctrl.Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got := readSingleSource(t, f)
	if got.Status.Placement == nil || got.Status.Placement.Plan != nil {
		t.Fatalf("refused plan write persisted a plan: %+v", got.Status.Placement)
	}
	if diff := cmp.Diff(reasonPlanNotPersisted, got.Status.GetCondition(v1beta1.PlacementConverged).Reason); diff != "" {
		t.Fatal(diff)
	}
	for _, name := range []string{"member-a", "member-b"} {
		if singleMemberOn(t, f, name) {
			t.Fatalf("unpersisted plan wrote %s", name)
		}
	}
}

func setupFreshRace(_ *testing.T, _ *backendFixture, _ *placementObservations) {
}

func checkRaceOpen(t *testing.T, f *backendFixture, _ ctrl.Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got := readSingleSource(t, f)
	if diff := cmp.Diff("", got.Status.Placement.Plan.Winner); diff != "" {
		t.Fatal(diff)
	}
	for _, name := range []string{"member-a", "member-b"} {
		if !singleMemberOn(t, f, name) {
			t.Fatalf("open race wrote no member on %s", name)
		}
	}
	if diff := cmp.Diff(reasonAwaitingChosenCluster, got.Status.GetCondition(v1beta1.PlacementSatisfied).Reason); diff != "" {
		t.Fatal(diff)
	}
}

func setupRetainedChosen(t *testing.T, f *backendFixture, observations *placementObservations) {
	t.Helper()
	commitSingleChosen(t, f)
	if err := f.workers["member-a"].Create(t.Context(), DeriveISVC(f.source, "", "")); err != nil {
		t.Fatal(err)
	}
	observations.members["member-a"] = memberObservation{state: memberPresent,
		candidate: v1beta1.CandidatePlacement{Cluster: "member-a", Phase: v1beta1.CandidatePhaseAdmitted}}
	observations.matches["member-a"] = true
}

func checkChosenRetained(t *testing.T, f *backendFixture, _ ctrl.Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got := readSingleSource(t, f)
	if diff := cmp.Diff("member-a", got.Status.Placement.Plan.Winner); diff != "" {
		t.Fatal(diff)
	}
	if !singleMemberOn(t, f, "member-a") {
		t.Fatal("retained chosen cluster wrote no member")
	}
}

// Each newly chosen cluster gets the full recovery period if its copy disappears.
func TestChosenClusterRecoveryDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const first = "member-a"
		const next = "member-b"
		r := &Reconciler{WinnerLostGracePeriod: time.Minute}
		source := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{UID: "service"},
			Status: v1beta1.InferenceServiceStatus{Placement: &v1beta1.PlacementStatus{
				Plan: &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: first},
			}},
		}
		observed := &placementObservations{members: map[string]memberObservation{
			first: {state: memberAbsent},
			next:  {state: memberAbsent},
		}}
		read := func() singleStanding {
			return r.readChosenCluster(t.Context(), source, []string{next}, observed)
		}
		held := read()
		if !held.held {
			t.Fatalf("first loss returned %+v", held)
		}
		time.Sleep(r.WinnerLostGracePeriod - time.Nanosecond)
		if got := read(); got != held {
			t.Fatalf("before the recovery period ended, got %+v, want %+v", got, held)
		}
		time.Sleep(time.Nanosecond)
		if got := read(); got != (singleStanding{}) {
			t.Fatalf("at the end of the recovery period, got %+v", got)
		}
		source.Status.Placement.Plan.Winner = next
		if got := read(); got != held {
			t.Fatalf("second cluster's first loss returned %+v, want %+v", got, held)
		}
	})
}
