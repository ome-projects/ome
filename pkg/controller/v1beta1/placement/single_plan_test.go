package placement

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

// TestSingleProposalSettlesAssignments holds what one proposal records:
// only a nominee is matched, a member without a policy drains what it held,
// a nominee that cannot resolve waits, and the chosen failure refuses.
func TestSingleProposalSettlesAssignments(t *testing.T) {
	type want struct {
		matched, waiting, drain, hasDesired bool
		current, desired                    int32
	}
	resolved := want{matched: true, hasDesired: true, current: 3, desired: 3}
	for _, tt := range []struct {
		name      string
		setup     func(*testing.T, *backendFixture) *v1beta1.InferenceService
		chosen    string
		nominated []string
		wantErr   string
		want      map[string]want
	}{
		{
			name:      "a member left out drains the policy it held",
			setup:     func(t *testing.T, f *backendFixture) *v1beta1.InferenceService { return f.reconcile(t) },
			nominated: []string{"member-a"},
			want:      map[string]want{"member-a": resolved, "member-b": {drain: true}},
		},
		{
			name:      "a member left out with nothing held does not drain",
			setup:     func(_ *testing.T, f *backendFixture) *v1beta1.InferenceService { return f.source },
			nominated: []string{"member-a"},
			want:      map[string]want{"member-a": resolved, "member-b": {}},
		},
		{
			name: "a nominee that cannot resolve waits for its inputs",
			setup: func(_ *testing.T, f *backendFixture) *v1beta1.InferenceService {
				delete(f.connections.m, "member-b")
				return f.source
			},
			nominated: []string{"member-a", "member-b"},
			want:      map[string]want{"member-a": resolved, "member-b": {matched: true, waiting: true}},
		},
		{
			name: "the chosen member's failure refuses the plan",
			setup: func(_ *testing.T, f *backendFixture) *v1beta1.InferenceService {
				delete(f.connections.m, "member-a")
				return f.source
			},
			chosen:    "member-a",
			nominated: []string{"member-a", "member-b"},
			wantErr:   "policy is unresolved on member-a:",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			source := tt.setup(t, f)
			proposal, err := f.reconciler.singleProposal(t.Context(), source, f.clusters, tt.chosen, tt.nominated)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for name, want := range tt.want {
				got, ok := proposal.Assignments[name]
				if !ok {
					t.Fatalf("missing assignment for %s", name)
				}
				assertSingleAssignment(t, name, got, want.matched, want.waiting, want.drain, want.hasDesired, want.current, want.desired)
			}
		})
	}
}

func assertSingleAssignment(t *testing.T, name string, got v1beta1.CandidateAllocationStatus, matched, waiting, drain, hasDesired bool, current, desired int32) {
	t.Helper()
	if got.Matched != matched || got.HomeInputsPending != waiting || got.DrainRequested != drain {
		t.Errorf("%s matched=%v waiting=%v drain=%v, want %v/%v/%v",
			name, got.Matched, got.HomeInputsPending, got.DrainRequested, matched, waiting, drain)
	}
	if (got.DesiredHome != nil) != hasDesired || got.CurrentReplicas != current || got.DesiredReplicas != desired {
		t.Errorf("%s desired policy present=%v current=%d desired=%d, want %v/%d/%d",
			name, got.DesiredHome != nil, got.CurrentReplicas, got.DesiredReplicas, hasDesired, current, desired)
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

func TestStickyBackendRefreshRespectsMemberAbsence(t *testing.T) {
	for _, tt := range []struct {
		name    string
		present bool
		phase   v1beta1.PlacementPhase
	}{
		{name: "present winner refreshes", present: true, phase: v1beta1.PlacementPhasePlaced},
		{name: "absent winner enters grace", phase: v1beta1.PlacementPhasePending},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeSingle)
			candidate := v1beta1.CandidatePlacement{Cluster: "member-a", Phase: v1beta1.CandidatePhaseAdmitted}
			f.source.Status.Placement = &v1beta1.PlacementStatus{Cluster: "member-a", Phase: v1beta1.PlacementPhasePlaced, Candidates: []v1beta1.CandidatePlacement{candidate}}
			if err := f.reconciler.Status().Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			if tt.present {
				if err := f.workers["member-a"].Create(t.Context(), DeriveISVC(f.source, "", "")); err != nil {
					t.Fatal(err)
				}
				ir := irWithInstances(v1beta1.EngineComponent, true)
				ir.Namespace, ir.Name = f.source.Namespace, f.source.Name+"-engine"
				if err := f.workers["member-a"].Create(t.Context(), ir); err != nil {
					t.Fatal(err)
				}
			}
			ctx, err := f.reconciler.preflightBackends(t.Context(), f.source, f.clusters, []string{"member-a", "member-b"})
			if err != nil {
				t.Fatal(err)
			}
			observations := newPlacementObservations(f.source, f.clusters)
			observations.members["member-a"] = memberObservation{state: memberPresent, candidate: candidate}
			if _, err := f.reconciler.reconcileSinglePlanned(ctx, f.source, f.clusters, []string{"member-a", "member-b"}, observations); err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			key := client.ObjectKeyFromObject(f.source)
			if err := f.reconciler.Get(t.Context(), key, got); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.phase, got.Status.Placement.Phase); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff("member-a", got.Status.Placement.Cluster); diff != "" {
				t.Fatal(diff)
			}
			err = f.workers["member-a"].Get(t.Context(), key, &v1beta1.InferenceService{})
			if diff := cmp.Diff(!tt.present, apierrors.IsNotFound(err)); diff != "" {
				t.Fatalf("winner absence (-want +got):\n%s: %v", diff, err)
			}
			if !tt.present {
				for _, candidate := range got.Status.Placement.Candidates {
					if candidate.ReadyReplicas != 0 || candidate.AdmittedReplicas != 0 || candidate.Endpoint != nil {
						t.Fatal("absent winner retained admission evidence")
					}
				}
			}
		})
	}
}

func TestSingleRaceCleanupAuthority(t *testing.T) {
	for _, tt := range []struct {
		name                 string
		edit                 func(*v1beta1.InferenceService, *v1beta1.CandidatePlacement, *v1beta1.InferenceService)
		stale, race, wantErr bool
	}{
		{name: "committed race loser can be removed"},
		{name: "pending race cannot delete", wantErr: true, edit: func(s *v1beta1.InferenceService, _ *v1beta1.CandidatePlacement, _ *v1beta1.InferenceService) {
			s.Status.Placement.Plan.Winner = ""
		}},
		{name: "winner cannot be removed", wantErr: true, edit: func(s *v1beta1.InferenceService, _ *v1beta1.CandidatePlacement, _ *v1beta1.InferenceService) {
			s.Status.Placement.Plan.Winner = "member-a"
		}},
		{name: "retained member has no race exception", wantErr: true, edit: func(s *v1beta1.InferenceService, c *v1beta1.CandidatePlacement, _ *v1beta1.InferenceService) {
			c.Allocation.RaceCandidate = false
			s.Status.Placement.Candidates[0] = *c.DeepCopy()
		}},
		{name: "detached race permission cannot delete", wantErr: true, edit: func(s *v1beta1.InferenceService, _ *v1beta1.CandidatePlacement, _ *v1beta1.InferenceService) {
			s.Status.Placement.Candidates[0].Allocation.RaceCandidate = false
		}},
		{name: "desired member is retained", wantErr: true, edit: func(s *v1beta1.InferenceService, c *v1beta1.CandidatePlacement, _ *v1beta1.InferenceService) {
			c.Allocation.DesiredReplicas = 1
			s.Status.Placement.Candidates[0] = *c.DeepCopy()
		}},
		{name: "other mode cannot use race cleanup", wantErr: true, edit: func(s *v1beta1.InferenceService, _ *v1beta1.CandidatePlacement, _ *v1beta1.InferenceService) {
			s.Status.Placement.Plan.Mode = v1beta1.PlacementModeAll
		}},
		{name: "ordinary local collision is retained", wantErr: true, edit: func(_ *v1beta1.InferenceService, _ *v1beta1.CandidatePlacement, m *v1beta1.InferenceService) {
			m.Labels, m.Annotations = nil, nil
		}},
		{name: "new source authority fences old cleanup", stale: true, wantErr: true},
		{name: "concurrent member edit fences deletion", race: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := plannedTestSource()
			s.Spec.Placement.Mode = v1beta1.PlacementModeSingle
			s.Status.Placement.Plan.Mode = v1beta1.PlacementModeSingle
			s.Status.Placement.Plan.Winner = "member-b"
			a := s.Status.Placement.Candidates[0].Allocation
			a.CurrentReplicas, a.DesiredReplicas = 0, 0
			a.RaceCandidate, a.DrainRequested = true, true
			candidate := s.Status.Placement.Candidates[0].DeepCopy()
			member := DeriveISVC(s, "", "")
			member.UID = "member-service-uid"
			if tt.edit != nil {
				tt.edit(s, candidate, member)
			}
			worker := emptyWorker(testScheme(t))
			if err := worker.Create(t.Context(), member); err != nil {
				t.Fatal(err)
			}
			watched := fakeclient.Wrap(t, worker, fakeclient.WithInterceptors(interceptor.Funcs{Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if tt.race {
					changed := &v1beta1.InferenceService{}
					if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), changed); err != nil {
						return err
					}
					changed.Annotations["example.com/member-edit"] = "changed"
					if err := cl.Update(ctx, changed); err != nil {
						return err
					}
				}
				return cl.Delete(ctx, obj, opts...)
			}}))
			live := s.DeepCopy()
			if tt.stale {
				live.Status.Placement.Plan.Revision++
			}
			connections := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(watched)}}
			r, _ := newPlacer(testScheme(t), connections, live, plannedTestRegistration())
			err := r.deletePlannedRaceLoser(t.Context(), s, *candidate)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error %v: %s", err, diff)
			}
			err = worker.Get(t.Context(), client.ObjectKeyFromObject(member), &v1beta1.InferenceService{})
			if diff := cmp.Diff(!tt.wantErr, apierrors.IsNotFound(err)); diff != "" {
				t.Fatalf("member presence %v: %s", err, diff)
			}
		})
	}
}

// deleteMemberCopy removes the derived InferenceService on one member together
// with the InferenceReplicas and Pods it owned, as a delete on the member and
// the member's own garbage collection would.
func deleteMemberCopy(t *testing.T, f *backendFixture, name string) {
	t.Helper()
	worker := f.workers[name]
	member := &v1beta1.InferenceService{}
	if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), member); err != nil {
		t.Fatal(err)
	}
	if err := worker.Delete(t.Context(), member); err != nil {
		t.Fatal(err)
	}
	if err := worker.DeleteAllOf(t.Context(), &v1beta1.InferenceReplica{}, client.InNamespace(member.Namespace)); err != nil {
		t.Fatal(err)
	}
	if err := worker.DeleteAllOf(t.Context(), &corev1.Pod{}, client.InNamespace(member.Namespace)); err != nil {
		t.Fatal(err)
	}
}

// A Single source converged on member-a loses its derived copy to a delete on
// that member. The next pass stops reporting a converged placement, and once
// the loss grace has run out a pass places the service again.
func TestSinglePlacementDeletedOnMemberIsRecreated(t *testing.T) {
	f := singleFixture(t, false)
	f.reconcile(t)
	seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
	f.reconcile(t)
	f.reconcile(t)
	acknowledgeSingleFloor(t, f, "member-a", 3)
	f.reconcile(t)
	// The converged pass still asks for a re-read, so a copy that disappears
	// without any member event is noticed by the poll at the latest.
	result, err := f.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatalf("converged pass does not re-read the member: %+v", result)
	}
	settled := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), settled); err != nil {
		t.Fatal(err)
	}
	if condition := settled.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionTrue {
		t.Fatalf("placement did not converge: %+v", condition)
	}
	if diff := cmp.Diff(v1beta1.PlacementPhasePlaced, settled.Status.Placement.Phase); diff != "" {
		t.Fatalf("settled phase (-want +got):\n%s", diff)
	}
	f.reconciler.WinnerLostGracePeriod = time.Minute

	deleteMemberCopy(t, f, "member-a")

	lost := f.reconcile(t)
	condition := lost.Status.GetCondition(v1beta1.PlacementConverged)
	if condition == nil || condition.Status == corev1.ConditionTrue {
		t.Fatalf("source still reports a converged placement after its member copy was deleted: %+v", condition)
	}
	if diff := cmp.Diff("AwaitingWinnerRecovery", condition.Reason); diff != "" {
		t.Fatalf("hold reason (-want +got):\n%s", diff)
	}
	if lost.Status.Placement.Phase == v1beta1.PlacementPhasePlaced {
		t.Fatalf("source still reports phase Placed against a deleted member copy: %+v", lost.Status.Placement)
	}
	_, graceRunning := f.reconciler.winnerLostSince.Load(f.source.UID)
	if !graceRunning {
		t.Fatal("the loss grace did not start")
	}
	for _, name := range []string{"member-a", "member-b"} {
		if err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
			t.Fatalf("member %s holds a copy before the grace ran out: %v", name, err)
		}
	}

	f.reconciler.winnerLostSince.Store(f.source.UID, time.Now().Add(-2*f.reconciler.WinnerLostGracePeriod))
	var placedOn []string
	for pass := 0; pass < 6 && len(placedOn) == 0; pass++ {
		f.reconcile(t)
		for _, name := range []string{"member-a", "member-b"} {
			err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{})
			if err == nil {
				placedOn = append(placedOn, name)
			} else if !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
		}
	}
	// The fresh race offers the service to every eligible member, as the first
	// placement did; the first member to admit it wins and the other copy goes.
	if diff := cmp.Diff([]string{"member-a", "member-b"}, placedOn); diff != "" {
		got := &v1beta1.InferenceService{}
		if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), got); err != nil {
			t.Fatal(err)
		}
		t.Fatalf("members offered the service after the grace (-want +got):\n%s\nplacement status: %+v", diff, got.Status.Placement)
	}
	seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
	f.reconcile(t)
	f.reconcile(t)
	acknowledgeSingleFloor(t, f, "member-a", 3)
	var recovered *v1beta1.InferenceService
	for pass := 0; pass < 6; pass++ {
		recovered = f.reconcile(t)
		if condition := recovered.Status.GetCondition(v1beta1.PlacementConverged); condition != nil && condition.Status == corev1.ConditionTrue {
			break
		}
	}
	if condition := recovered.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status != corev1.ConditionTrue {
		t.Fatalf("placement did not converge again after the member admitted the new copy: %+v", condition)
	}
	if diff := cmp.Diff("member-a", recovered.Status.Placement.Plan.Winner); diff != "" {
		t.Fatalf("placed member after recovery (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(v1beta1.PlacementPhasePlaced, recovered.Status.Placement.Phase); diff != "" {
		t.Fatalf("phase after recovery (-want +got):\n%s", diff)
	}
	if err := f.workers["member-b"].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the losing member kept its copy after recovery: %v", err)
	}
}

func TestSingleAdmissionWaitHonorsStatusBackstop(t *testing.T) {
	for _, tt := range []struct {
		name            string
		safety          time.Duration
		round           time.Duration
		failCreate      bool
		failObservation bool
		staleStatus     bool
		want            time.Duration
	}{
		{name: "all nominees created", safety: 30 * time.Second, want: 30 * time.Second},
		{name: "injected legacy cadence", want: 500 * time.Millisecond},
		{name: "incremental round sooner than backstop", safety: 30 * time.Second, round: 2 * time.Second, want: 2 * time.Second},
		{name: "backstop sooner than incremental round", safety: time.Second, round: 2 * time.Second, want: time.Second},
		{name: "partial creation retries promptly", safety: 30 * time.Second, failCreate: true, want: 500 * time.Millisecond},
		{name: "unreadable member retries promptly", safety: 30 * time.Second, failObservation: true, want: 500 * time.Millisecond},
		{name: "concurrent source update retries promptly", safety: 30 * time.Second, staleStatus: true, want: 500 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			f.reconciler.Requeue = 500 * time.Millisecond
			if tt.safety > 0 {
				f.reconciler.converge = &convergeConfig{safetyRequeue: tt.safety}
			}
			if tt.round > 0 {
				f.reconciler.DispatcherMode = DispatcherModeIncremental
				f.reconciler.DispatcherStepSize = 1
				f.reconciler.DispatcherRoundTimeout = tt.round
			}
			var refusals []fakeclient.Option
			if tt.failObservation {
				refusals = append(refusals, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("member observation unavailable")).OnKind(&v1beta1.InferenceReplica{}))
			}
			if tt.failCreate {
				refusals = append(refusals, fakeclient.FailingVerb(fakeclient.Create, fakeclient.EveryCall, errors.New("member write unavailable")).OnKind(&v1beta1.InferenceService{}))
			}
			if len(refusals) > 0 {
				f.connections.m["member-b"] = workloadcluster.NewNeverCachingClient(fakeclient.Wrap(t, f.workers["member-b"], refusals...))
			}
			if tt.staleStatus {
				f.reconciler.Client = fakeclient.Wrap(t, f.reconciler.Client.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					service, ok := obj.(*v1beta1.InferenceService)
					if ok && subresource == "status" && service.Status.ObservedGeneration == service.Generation {
						live := &v1beta1.InferenceService{}
						if err := c.Get(ctx, client.ObjectKeyFromObject(service), live); err != nil {
							return err
						}
						live.Generation++
						if err := c.Update(ctx, live); err != nil {
							return err
						}
						return apierrors.NewConflict(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferenceservices"}, service.Name, errors.New("source changed"))
					}
					return c.SubResource(subresource).Update(ctx, obj, opts...)
				}}))
			}
			got, err := f.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)})
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(ctrl.Result{RequeueAfter: tt.want, Priority: ptr.To(retryPriority)}, got); diff != "" {
				t.Errorf("next reconcile (-want +got):\n%s", diff)
			}
			source := &v1beta1.InferenceService{}
			if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff("", source.Status.Placement.Plan.Winner); diff != "" {
				t.Errorf("winner before admission: %s", diff)
			}
		})
	}
}

func TestSingleAdmissionStatusStableAcrossReconciles(t *testing.T) {
	for _, tt := range []struct {
		name string
		pd   bool
	}{
		{name: "engine"},
		{name: "engine and decoder", pd: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, tt.pd)
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)}
			if _, err := f.reconciler.Reconcile(t.Context(), request); err != nil {
				t.Fatal(err)
			}
			before := &v1beta1.InferenceService{}
			if err := f.reconciler.Get(t.Context(), request.NamespacedName, before); err != nil {
				t.Fatal(err)
			}
			for i := range before.Status.Conditions {
				before.Status.Conditions[i].LastTransitionTime = apis.VolatileTime{Inner: metav1.NewTime(time.Unix(10, 0))}
			}
			if err := f.reconciler.Status().Update(t.Context(), before); err != nil {
				t.Fatal(err)
			}
			if _, err := f.reconciler.Reconcile(t.Context(), request); err != nil {
				t.Fatal(err)
			}
			after := &v1beta1.InferenceService{}
			if err := f.reconciler.Get(t.Context(), request.NamespacedName, after); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(before.Status, after.Status); diff != "" {
				t.Errorf("stable admission wait status (-want +got):\n%s", diff)
			}
		})
	}
}
