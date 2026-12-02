package placement

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestPlannedMemberAuthority(t *testing.T) {
	for _, tt := range []struct {
		name          string
		editSource    func(*v1beta1.InferenceService)
		editMember    func(*v1beta1.InferenceService)
		editSnapshot  func(*v1beta1.InferenceService)
		editCandidate func(*v1beta1.CandidatePlacement)
		clusterUID    types.UID
		legacy        bool
		noReader      bool
		disconnected  bool
		wantErr       bool
	}{
		{name: "current plan applies"},
		{name: "capacity plan needs persisted demand", editSnapshot: func(s *v1beta1.InferenceService) { s.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity }, wantErr: true},
		{name: "invalid persisted capacity cannot apply", editSnapshot: func(s *v1beta1.InferenceService) {
			attachCapacityContract(t, s)
			s.Status.Placement.Candidates[0].Allocation.Capacity.DemandContract = nil
		}, wantErr: true},
		{name: "detached current floor cannot apply", editCandidate: func(c *v1beta1.CandidatePlacement) { c.Allocation.CurrentReplicas++ }, wantErr: true},
		{name: "unplanned cluster cannot apply", editCandidate: func(c *v1beta1.CandidatePlacement) { c.Cluster = "member-b" }, wantErr: true},
		{name: "missing plan cannot apply", editSnapshot: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan = nil }, wantErr: true},
		{name: "wrong source plan cannot apply", editSnapshot: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.SourceUID = "other-source" }, wantErr: true},
		{name: "stale plan generation cannot apply", editSnapshot: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.ObservedGeneration-- }, wantErr: true},
		{name: "zero floor cannot create a member", editSnapshot: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.CurrentReplicas = 0 }, wantErr: true},
		{name: "unidentified cluster cannot apply", editSnapshot: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.ClusterUID = "" }, wantErr: true},
		{name: "direct source reader is required", noReader: true, wantErr: true},
		{name: "disconnected cluster cannot apply", disconnected: true, wantErr: true},
		{name: "malformed member policy cannot be overwritten", editMember: func(s *v1beta1.InferenceService) { s.Annotations[constants.PlacementExecution] = "invalid" }, wantErr: true},
		{name: "source generation changed", editSource: func(s *v1beta1.InferenceService) { s.Generation++ }, wantErr: true},
		{name: "source plan changed", editSource: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.Revision++ }, wantErr: true},
		{name: "registration replaced", clusterUID: "replacement-a", wantErr: true},
		{name: "name-only transport rejected", legacy: true, wantErr: true},
		{name: "ordinary local collision", editMember: func(s *v1beta1.InferenceService) { s.Labels = nil; s.Annotations = nil }, wantErr: true},
		{name: "newer member policy", editMember: func(s *v1beta1.InferenceService) {
			p := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-b", Revision: 3, SourceUID: "uid-1", ClusterUID: "member-a-uid", PauseSurge: true}
			raw, _ := protocol.Encode(p)
			s.Annotations[constants.PlacementExecution] = raw
		}, wantErr: true},
		{name: "same revision other authority", editMember: func(s *v1beta1.InferenceService) {
			p := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-b", Revision: 2, SourceUID: "uid-1", ClusterUID: "member-a-uid", PauseSurge: true}
			raw, _ := protocol.Encode(p)
			s.Annotations[constants.PlacementExecution] = raw
		}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			scheme := testScheme(t)
			source := plannedTestSource()
			if tt.editSnapshot != nil {
				tt.editSnapshot(source)
			}
			live := source.DeepCopy()
			if tt.editSource != nil {
				tt.editSource(live)
			}
			registration := plannedTestRegistration()
			if tt.clusterUID != "" {
				registration.UID = tt.clusterUID
			}
			member := DeriveISVC(source, "", "")
			member.UID = "member-service-a"
			member.Annotations["example.com/member-metadata"] = "retained"
			if tt.editMember != nil {
				tt.editMember(member)
			}
			worker := emptyWorker(scheme)
			if err := worker.Create(ctx, member); err != nil {
				t.Fatal(err)
			}
			before := member.DeepCopy()
			base := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}
			if tt.disconnected {
				base.m = nil
			}
			var clusters ClusterClients = identifiedTestClusters{fakeClusters: base, uid: "member-a-uid"}
			if tt.legacy {
				clusters = struct{ ClusterClients }{base}
			}
			r, _ := newPlacer(scheme, clusters, live, registration)
			if tt.noReader {
				r.APIReader = nil
			}
			candidate := source.Status.Placement.Candidates[0].DeepCopy()
			if tt.editCandidate != nil {
				tt.editCandidate(candidate)
			}
			err := r.placePlannedMember(ctx, source, *candidate, false, nil)
			if (err != nil) != tt.wantErr {
				t.Fatalf("apply error = %v, want error %t", err, tt.wantErr)
			}
			stored := &v1beta1.InferenceService{}
			if err := worker.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
				t.Fatal(err)
			}
			if tt.wantErr {
				if diff := cmp.Diff(before, stored); diff != "" {
					t.Errorf("rejected apply mutated member (-want +got):\n%s", diff)
				}
				return
			}
			got, err := protocol.FromDerived(stored)
			if err != nil {
				t.Fatal(err)
			}
			want := executionPolicy(source, source.Status.Placement.Candidates[0].Allocation)
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("policy (-want +got):\n%s", diff)
			}
			if stored.Spec.Placement != nil || stored.Spec.Engine.MinReplicas == nil || *stored.Spec.Engine.MinReplicas != 2 || stored.Annotations["example.com/member-metadata"] != "retained" {
				t.Fatalf("unexpected member projection: %+v", stored)
			}
		})
	}
}

func TestPlannedDeleteRequiresDrainAndConditionalIdentity(t *testing.T) {
	for _, tt := range []struct {
		name       string
		requested  bool
		drained    bool
		current    int32
		race       bool
		absent     bool
		detached   bool
		editMember func(*v1beta1.InferenceService)
		editSource func(*v1beta1.InferenceService)
		wantErr    bool
	}{
		{name: "zero alone cannot delete", wantErr: true},
		{name: "requested drain awaits publication", requested: true, wantErr: true},
		{name: "positive allocation retained", current: 1, requested: true, drained: true, wantErr: true},
		{name: "detached zero cannot delete a positive allocation", current: 1, requested: true, drained: true, detached: true, wantErr: true},
		{name: "drained zero can delete", requested: true, drained: true},
		{name: "already absent member is harmless", requested: true, drained: true, absent: true},
		{name: "local service cannot be deleted", requested: true, drained: true, editMember: func(s *v1beta1.InferenceService) { s.Annotations, s.Labels = nil, nil }, wantErr: true},
		{name: "unidentified service cannot be deleted", requested: true, drained: true, editMember: func(s *v1beta1.InferenceService) { s.UID = "" }, wantErr: true},
		{name: "malformed policy cannot authorize deletion", requested: true, drained: true, editMember: func(s *v1beta1.InferenceService) { s.Annotations[constants.PlacementExecution] = "invalid" }, wantErr: true},
		{name: "newer member policy cannot authorize deletion", requested: true, drained: true, editMember: func(s *v1beta1.InferenceService) {
			raw, _ := protocol.Encode(&v1beta1.PlacementExecutionPolicy{PlanID: "plan-b", Revision: 3, SourceUID: "uid-1", ClusterUID: "member-a-uid", PauseSurge: true})
			s.Annotations[constants.PlacementExecution] = raw
		}, wantErr: true},
		{name: "newer source plan blocks deletion", requested: true, drained: true, editSource: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.Revision++ }, wantErr: true},
		{name: "racing member edit cannot be deleted", requested: true, drained: true, race: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			source := plannedTestSource()
			candidate := &source.Status.Placement.Candidates[0]
			candidate.Allocation.CurrentReplicas = tt.current
			candidate.Allocation.DrainRequested = tt.requested
			member := DeriveISVC(source, "", "")
			member.UID = "member-service-a"
			if tt.editMember != nil {
				tt.editMember(member)
			}
			withoutUID := member.UID == ""
			worker := emptyWorker(testScheme(t))
			if err := worker.Create(ctx, member); err != nil {
				t.Fatal(err)
			}
			if withoutUID {
				worker = fakeclient.Wrap(t, worker, fakeclient.EditedRead(func(member *v1beta1.InferenceService) {
					member.SetUID("")
				}))
			}
			if tt.absent {
				if err := worker.Delete(ctx, member); err != nil {
					t.Fatal(err)
				}
			}
			base := worker
			worker = fakeclient.Wrap(t, base, fakeclient.WithInterceptors(interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if tt.race {
					live := &v1beta1.InferenceService{}
					if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
						return err
					}
					live.Annotations["example.com/member-edit"] = "changed"
					if err := c.Update(ctx, live); err != nil {
						return err
					}
				}
				return c.Delete(ctx, obj, opts...)
			}}))
			clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			liveSource := source.DeepCopy()
			if tt.editSource != nil {
				tt.editSource(liveSource)
			}
			r, _ := newPlacer(testScheme(t), clusters, liveSource, plannedTestRegistration())
			requested := candidate.DeepCopy()
			if tt.detached {
				requested.Allocation.CurrentReplicas = 0
			}
			err := r.deletePlannedOn(ctx, source, *requested, tt.drained)
			if (err != nil) != tt.wantErr {
				t.Fatalf("delete error = %v, want error %t", err, tt.wantErr)
			}
			stored := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{}}
			getErr := worker.Get(ctx, client.ObjectKeyFromObject(member), stored)
			if tt.wantErr && getErr != nil {
				t.Fatalf("held member disappeared: %v", getErr)
			}
			if !tt.wantErr && client.IgnoreNotFound(getErr) != nil {
				t.Fatal(getErr)
			}
			if !tt.wantErr && getErr == nil {
				t.Fatal("drained member remains")
			}
		})
	}
}

func TestPlannedPolicyPreservesMemberSpec(t *testing.T) {
	for _, tt := range []struct {
		name                             string
		editSource                       func(*v1beta1.InferenceService)
		editMember                       func(*v1beta1.InferenceService)
		stale, absent, detached, wantErr bool
	}{
		{name: "pause changes only authority"},
		{name: "absent member is not created", absent: true},
		{name: "release retains member spec", editSource: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.PauseSurge = false }},
		{name: "source changed before pause", stale: true, wantErr: true},
		{name: "detached assignment cannot pause", detached: true, wantErr: true},
		{name: "local member is untouched", editMember: func(s *v1beta1.InferenceService) { s.Labels, s.Annotations = nil, nil }, wantErr: true},
		{name: "malformed policy is retained", editMember: func(s *v1beta1.InferenceService) { s.Annotations[constants.PlacementExecution] = "invalid" }, wantErr: true},
		{name: "newer member policy is retained", editMember: func(s *v1beta1.InferenceService) {
			raw, _ := protocol.Encode(&v1beta1.PlacementExecutionPolicy{PlanID: "newer", Revision: 3, SourceUID: "uid-1", ClusterUID: "member-a-uid", PauseSurge: true})
			s.Annotations[constants.PlacementExecution] = raw
		}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedTestSource()
			source.Status.Placement.Plan.PauseSurge = true
			if tt.editSource != nil {
				tt.editSource(source)
			}
			member := DeriveISVC(source, "", "")
			member.UID = "member-uid"
			member.Spec.Engine.MinReplicas = ptr.To(7)
			member.Spec.Engine.MaxReplicas = 9
			member.Annotations["example.com/member-metadata"] = "retained"
			if tt.editMember != nil {
				tt.editMember(member)
			}
			worker := emptyWorker(testScheme(t))
			if !tt.absent {
				if err := worker.Create(t.Context(), member); err != nil {
					t.Fatal(err)
				}
			}
			before := member.DeepCopy()
			live := source.DeepCopy()
			if tt.stale {
				live.Generation++
			}
			connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, _ := newPlacer(testScheme(t), connections, live, plannedTestRegistration())
			candidate := *source.Status.Placement.Candidates[0].DeepCopy()
			if tt.detached {
				candidate.Allocation.CurrentReplicas++
			}
			err := r.syncPlannedPolicy(t.Context(), source, candidate)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("%s: %v", diff, err)
			}
			got := &v1beta1.InferenceService{}
			err = worker.Get(t.Context(), client.ObjectKeyFromObject(member), got)
			if tt.absent {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("absence changed: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tt.wantErr {
				if diff := cmp.Diff(before, got); diff != "" {
					t.Error(diff)
				}
				return
			}
			policy, err := protocol.FromDerived(got)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(executionPolicy(source, candidate.Allocation), policy); diff != "" {
				t.Error(diff)
			}
			got.ResourceVersion = before.ResourceVersion
			delete(got.Annotations, constants.PlacementExecution)
			if diff := cmp.Diff(before, got); diff != "" {
				t.Errorf("pause changed member content (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPlannedMutationsRecheckCompleteAuthority(t *testing.T) {
	for _, action := range []struct {
		name string
		run  func(*Reconciler, *v1beta1.InferenceService, v1beta1.CandidatePlacement) error
	}{
		{name: "apply", run: func(r *Reconciler, s *v1beta1.InferenceService, c v1beta1.CandidatePlacement) error {
			return r.placePlannedMember(t.Context(), s, c, false, nil)
		}},
		{name: "pause", run: func(r *Reconciler, s *v1beta1.InferenceService, c v1beta1.CandidatePlacement) error {
			return r.syncPlannedPolicy(t.Context(), s, c)
		}},
		{name: "delete", run: func(r *Reconciler, s *v1beta1.InferenceService, c v1beta1.CandidatePlacement) error {
			return r.deletePlannedOn(t.Context(), s, c, true)
		}},
	} {
		t.Run(action.name, func(t *testing.T) {
			for _, tt := range []struct {
				name string
				read int
				edit func(*v1beta1.InferenceService)
			}{
				{name: "contract pruned", read: 1, edit: func(s *v1beta1.InferenceService) {
					s.Status.Placement.Candidates[0].Allocation.Capacity.DemandContract = nil
				}},
				{name: "contract pruned before write", read: 2, edit: func(s *v1beta1.InferenceService) {
					s.Status.Placement.Candidates[0].Allocation.Capacity.DemandContract = nil
				}},
				{name: "rendering changed before write", read: 2, edit: func(s *v1beta1.InferenceService) {
					s.Status.Placement.Candidates[0].Allocation.Capacity.DemandContract.Components[0].RenderingHash = strings.Repeat("c", 64)
				}},
			} {
				t.Run(tt.name, func(t *testing.T) {
					source := plannedTestSource()
					attachCapacityContract(t, source)
					candidate := &source.Status.Placement.Candidates[0]
					if action.name == "delete" {
						candidate.Allocation.CurrentReplicas = 0
						candidate.Allocation.DesiredReplicas = 0
						candidate.Allocation.DrainRequested = true
					}
					member := DeriveISVC(source, "", "")
					member.UID = "member-service"
					worker := emptyWorker(testScheme(t))
					if err := worker.Create(t.Context(), member); err != nil {
						t.Fatal(err)
					}
					before := member.DeepCopy()
					var config *CapacityConfig
					if action.name == "apply" {
						config = configureContractApplication(t, source, worker)
					}
					connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: candidate.Allocation.ClusterUID}
					r, _ := newPlacer(testScheme(t), connections, source, plannedTestRegistration())
					r.Capacity = config
					r.MemberOperatorNamespace = "operator-system"
					reads := 0
					r.APIReader = fakeclient.New(t, fakeclient.WithObjects(source, plannedTestRegistration()), fakeclient.EditedRead(func(live *v1beta1.InferenceService) {
						reads++
						if reads >= tt.read {
							tt.edit(live)
						}
					}))
					err := action.run(r, source, *candidate)
					if !errors.Is(err, plan.ErrSchemaUnsupported) {
						t.Fatalf("want storage authority error, got %v", err)
					}
					stored := &v1beta1.InferenceService{}
					if err := worker.Get(t.Context(), client.ObjectKeyFromObject(member), stored); err != nil {
						t.Fatal(err)
					}
					if diff := cmp.Diff(before, stored); diff != "" {
						t.Fatalf("rejected mutation changed member: %s", diff)
					}
				})
			}
		})
	}
}

func TestPlannedContractTransport(t *testing.T) {
	for _, tt := range []struct {
		name     string
		outgoing bool
	}{{name: "matched member"}, {name: "outgoing member", outgoing: true}} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedTestSource()
			attachCapacityContract(t, source)
			candidate := source.Status.Placement.Candidates[0]
			member := DeriveISVC(source, "", "")
			member.UID = "member-service"
			if tt.outgoing {
				candidate.Allocation.DesiredReplicas = 0
				candidate.Allocation.Capacity.DemandContract.Components = append(candidate.Allocation.Capacity.DemandContract.Components, v1beta1.PlacementComponentDemand{Component: v1beta1.DecoderComponent, RenderingHash: strings.Repeat("c", 64)})
				member.Spec.Decoder = &v1beta1.DecoderSpec{}
			}
			worker := emptyWorker(testScheme(t))
			if err := worker.Create(t.Context(), member); err != nil {
				t.Fatal(err)
			}
			before := member.DeepCopy()
			var config *CapacityConfig
			if !tt.outgoing {
				config = configureContractApplication(t, source, worker)
			}
			connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: candidate.Allocation.ClusterUID}
			r, _ := newPlacer(testScheme(t), connections, source, plannedTestRegistration())
			r.Capacity = config
			r.MemberOperatorNamespace = "operator-system"
			var err error
			if tt.outgoing {
				err = r.syncPlannedPolicy(t.Context(), source, candidate)
			} else {
				err = r.placePlannedMember(t.Context(), source, candidate, false, nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			stored := &v1beta1.InferenceService{}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(member), stored); err != nil {
				t.Fatal(err)
			}
			got, err := protocol.FromDerived(stored)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(candidate.Allocation.Capacity.DemandContract, got.Demand); diff != "" {
				t.Fatal(diff)
			}
			if tt.outgoing {
				delete(stored.Annotations, constants.PlacementExecution)
				stored.ResourceVersion = before.ResourceVersion
				if diff := cmp.Diff(before, stored); diff != "" {
					t.Fatalf("outgoing content changed: %s", diff)
				}
			}
			policy := executionPolicy(source, candidate.Allocation)
			policy.Demand.Components[0].RenderingHash = "changed"
			if diff := cmp.Diff(candidate.Allocation.Capacity.DemandContract, got.Demand); diff != "" {
				t.Fatalf("policy aliases source: %s", diff)
			}
		})
	}
}

func TestReconcileSplitMemberKeepsConcreteReplicaPolicy(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	worker := emptyWorker(scheme)
	source := srcISVCSplit("accelerator=test", 4)
	source.Spec.Placement.Split.MaxPerCluster = engineCap(6)
	source.Spec.Engine.MinReplicas = ptr.To(8)
	source.Spec.Engine.MaxReplicas = 10
	source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
		MinReplicas: ptr.To(8), MaxReplicas: 10,
	}}
	source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
		MinReplicas: ptr.To(1), MaxReplicas: 2,
	}}
	before := source.DeepCopy()

	// An owned member written with placement intent must converge to a local
	// workload while retaining its identity and member-managed metadata.
	member := source.DeepCopy()
	member.UID = "member-uid"
	member.Labels = map[string]string{PlacementOriginLabel: string(source.UID), "member-label": "keep"}
	require.NoError(t, worker.Create(ctx, member))
	clusters := splitTestClusters{fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"cluster-a": workloadcluster.NewNeverCachingClient(worker),
	}}}
	source.Status.Placement = &v1beta1.PlacementStatus{
		Plan:       &v1beta1.PlacementPlanStatus{ID: "plan-a", Revision: 1, SourceUID: source.UID, ObservedGeneration: source.Generation},
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "cluster-a", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "cluster-a-uid", CurrentReplicas: 4, DesiredReplicas: 4}}},
	}
	r, cp := newPlacer(scheme, clusters, source, readyWC("cluster-a", map[string]string{"accelerator": "test"}))
	for range 2 {
		err := r.placePlannedMember(ctx, source, source.Status.Placement.Candidates[0], false, nil)
		require.NoError(t, err)
		got := &v1beta1.InferenceService{}
		require.NoError(t, worker.Get(ctx, req().NamespacedName, got))
		require.Nil(t, got.Spec.Placement)
		require.False(t, IsPlacementEligible(got))
		require.EqualValues(t, "member-uid", got.UID)
		require.Equal(t, "keep", got.Labels["member-label"])
		require.Equal(t, 4, *got.Spec.Engine.MinReplicas)
		require.Equal(t, 6, got.Spec.Engine.MaxReplicas)
		require.Equal(t, 4, *got.Spec.Decoder.MinReplicas)
		require.Equal(t, 6, got.Spec.Decoder.MaxReplicas)
		require.Equal(t, before.Spec.Router, got.Spec.Router)
	}
	liveSource := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(ctx, req().NamespacedName, liveSource))
	require.Equal(t, before.Spec, liveSource.Spec)
}

// drainedSource is a source whose plan drained member-a to zero.
func drainedSource() *v1beta1.InferenceService {
	source := plannedTestSource()
	a := source.Status.Placement.Candidates[0].Allocation
	a.CurrentReplicas, a.DesiredReplicas, a.DrainRequested = 0, 0, true
	return source
}

// removalMember is member-a's copy of the source, as placement created it.
func removalMember(source *v1beta1.InferenceService) *v1beta1.InferenceService {
	member := DeriveISVC(source, "", "")
	member.UID = "member-service-a"
	return member
}

// memberPolicy encodes a policy of this source's plan, edited by the caller.
func memberPolicy(t *testing.T, edit func(*v1beta1.PlacementExecutionPolicy)) string {
	t.Helper()
	policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 2, SourceUID: "uid-1", ClusterUID: "member-a-uid"}
	if edit != nil {
		edit(policy)
	}
	raw, err := protocol.Encode(policy)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// removalPlacer is a placer whose member-a transport is the worker, bound to
// the registration UID the transport answers for.
func removalPlacer(t *testing.T, worker client.WithWatch, source *v1beta1.InferenceService, uid types.UID) *Reconciler {
	t.Helper()
	clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: uid}
	r, _ := newPlacer(testScheme(t), clusters, source.DeepCopy(), plannedTestRegistration())
	return r
}

// storedMember reads member-a's copy back, or nil when it is gone.
func storedMember(t *testing.T, worker client.Client) *v1beta1.InferenceService {
	t.Helper()
	member := &v1beta1.InferenceService{}
	err := worker.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "svc"}, member)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return member
}

// TestPlannedRemovalRefusalsNameTheRule holds the words of the two refusals
// the removal gives on its own: an allocation that is not drained to zero,
// and a member whose identity cannot be verified.
func TestPlannedRemovalRefusalsNameTheRule(t *testing.T) {
	const allocationText = "member removal requires a drained zero allocation"
	const identityText = "member identity cannot authorize removal"
	for _, tt := range []struct {
		name       string
		drained    bool
		editSource func(*v1beta1.InferenceService)
		editMember func(*v1beta1.InferenceService)
		readMember func(*v1beta1.InferenceService)
		want       string
	}{
		{name: "the drain was not verified", want: allocationText},
		{name: "the plan did not ask for a drain", drained: true, editSource: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.DrainRequested = false }, want: allocationText},
		{name: "the member still runs a replica", drained: true, editSource: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.CurrentReplicas = 1 }, want: allocationText},
		{name: "the member is not this source's copy", drained: true, editMember: func(m *v1beta1.InferenceService) { m.Labels, m.Annotations = nil, nil }, want: identityText},
		{name: "the member has no UID", drained: true, readMember: func(m *v1beta1.InferenceService) { m.SetUID("") }, want: identityText},
		{name: "the member has no resource version", drained: true, readMember: func(m *v1beta1.InferenceService) { m.SetResourceVersion("") }, want: identityText},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			source := drainedSource()
			if tt.editSource != nil {
				tt.editSource(source)
			}
			member := removalMember(source)
			if tt.editMember != nil {
				tt.editMember(member)
			}
			stored := emptyWorker(testScheme(t))
			if err := stored.Create(ctx, member); err != nil {
				t.Fatal(err)
			}
			worker := stored
			if tt.readMember != nil {
				worker = fakeclient.Wrap(t, stored, fakeclient.EditedRead(tt.readMember))
			}
			r := removalPlacer(t, worker, source, "member-a-uid")
			err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], tt.drained)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("deletePlannedOn = %v, want %q", err, tt.want)
			}
			if storedMember(t, stored) == nil {
				t.Fatal("the refused member was deleted")
			}
		})
	}
}

// TestPlannedRemovalChecksTheAllocationBeforeTheTransport: an allocation that
// is not drained is refused before the member cluster is reached, so a
// cluster without a connection reports the allocation first.
func TestPlannedRemovalChecksTheAllocationBeforeTheTransport(t *testing.T) {
	ctx := context.Background()
	source := drainedSource()
	stored := emptyWorker(testScheme(t))
	if err := stored.Create(ctx, removalMember(source)); err != nil {
		t.Fatal(err)
	}
	r := removalPlacer(t, stored, source, "another-uid")
	candidate := source.Status.Placement.Candidates[0]
	if err := r.deletePlannedOn(ctx, source, candidate, false); err == nil || err.Error() != "member removal requires a drained zero allocation" {
		t.Fatalf("undrained removal = %v, want the allocation refusal", err)
	}
	if err := r.deletePlannedOn(ctx, source, candidate, true); err == nil || err.Error() != `cluster "member-a" has no connection for its accepted UID` {
		t.Fatalf("drained removal without a transport = %v, want the transport refusal", err)
	}
}

// TestPlannedRemovalAcceptsAPolicyThePlanMayFollow: a member whose policy is
// the plan's own, an older revision of it, or an older one that recorded
// replica minimums is deleted.
func TestPlannedRemovalAcceptsAPolicyThePlanMayFollow(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*v1beta1.PlacementExecutionPolicy)
	}{
		{name: "the plan's own policy"},
		{name: "an older revision", edit: func(p *v1beta1.PlacementExecutionPolicy) { p.Revision = 1 }},
		{name: "an older revision with replica minimums", edit: func(p *v1beta1.PlacementExecutionPolicy) {
			p.Revision = 1
			p.ReplicaFloors = []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 2}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			source := drainedSource()
			member := removalMember(source)
			member.Annotations[constants.PlacementExecution] = memberPolicy(t, tt.edit)
			stored := emptyWorker(testScheme(t))
			if err := stored.Create(ctx, member); err != nil {
				t.Fatal(err)
			}
			r := removalPlacer(t, stored, source, "member-a-uid")
			if err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true); err != nil {
				t.Fatalf("deletePlannedOn = %v, want nil", err)
			}
			if storedMember(t, stored) != nil {
				t.Fatal("the drained member remains")
			}
		})
	}
}

// TestPlannedRemovalRefusesAPolicyThePlanMayNotFollow holds the protocol's
// words for a member policy of another source, of another cluster, or of the
// plan's revision with other content; the member stays.
func TestPlannedRemovalRefusesAPolicyThePlanMayNotFollow(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*v1beta1.PlacementExecutionPolicy)
		want string
	}{
		{name: "another source", edit: func(p *v1beta1.PlacementExecutionPolicy) { p.SourceUID = "uid-2" }, want: "placement execution policy does not belong to the derived service's source"},
		{name: "another cluster", edit: func(p *v1beta1.PlacementExecutionPolicy) { p.ClusterUID = "member-b-uid" }, want: "placement execution identity changed"},
		{name: "the same revision with other content", edit: func(p *v1beta1.PlacementExecutionPolicy) { p.PauseSurge = true }, want: "placement execution revision is stale or conflicting"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			source := drainedSource()
			member := removalMember(source)
			member.Annotations[constants.PlacementExecution] = memberPolicy(t, tt.edit)
			stored := emptyWorker(testScheme(t))
			if err := stored.Create(ctx, member); err != nil {
				t.Fatal(err)
			}
			r := removalPlacer(t, stored, source, "member-a-uid")
			err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("deletePlannedOn = %v, want %q", err, tt.want)
			}
			if storedMember(t, stored) == nil {
				t.Fatal("the refused member was deleted")
			}
		})
	}
}

// deleteInterceptor wraps the stored worker with a Delete hook.
func deleteInterceptor(t *testing.T, stored client.WithWatch, hook func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error) client.WithWatch {
	t.Helper()
	return fakeclient.Wrap(t, stored, fakeclient.WithInterceptors(interceptor.Funcs{Delete: hook}))
}

// TestPlannedRemovalDeletesUnderTheMembersIdentityAndVersion: the delete
// names the UID and resource version the removal read, so it removes that
// object and no other.
func TestPlannedRemovalDeletesUnderTheMembersIdentityAndVersion(t *testing.T) {
	ctx := context.Background()
	source := drainedSource()
	stored := emptyWorker(testScheme(t))
	if err := stored.Create(ctx, removalMember(source)); err != nil {
		t.Fatal(err)
	}
	before := storedMember(t, stored)
	var seen *client.DeleteOptions
	worker := deleteInterceptor(t, stored, func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		seen = &client.DeleteOptions{}
		seen.ApplyOptions(opts)
		return c.Delete(ctx, obj, opts...)
	})
	r := removalPlacer(t, worker, source, "member-a-uid")
	if err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true); err != nil {
		t.Fatal(err)
	}
	if seen == nil || seen.Preconditions == nil || seen.Preconditions.UID == nil || seen.Preconditions.ResourceVersion == nil {
		t.Fatalf("delete options = %+v, want a UID and resource version precondition", seen)
	}
	if *seen.Preconditions.UID != before.UID || *seen.Preconditions.ResourceVersion != before.ResourceVersion {
		t.Fatalf("delete preconditions = %s/%s, want %s/%s", *seen.Preconditions.UID, *seen.Preconditions.ResourceVersion, before.UID, before.ResourceVersion)
	}
	if storedMember(t, stored) != nil {
		t.Fatal("the drained member remains")
	}
}

// TestPlannedRemovalLeavesAMemberReplacedUnderItsName: a copy recreated
// under the same name between the read and the delete is another object; the
// delete is refused and the new copy stays.
func TestPlannedRemovalLeavesAMemberReplacedUnderItsName(t *testing.T) {
	ctx := context.Background()
	source := drainedSource()
	stored := emptyWorker(testScheme(t))
	if err := stored.Create(ctx, removalMember(source)); err != nil {
		t.Fatal(err)
	}
	worker := deleteInterceptor(t, stored, func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		live := &v1beta1.InferenceService{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
			return err
		}
		if err := c.Delete(ctx, live); err != nil {
			return err
		}
		replacement := live.DeepCopy()
		replacement.ResourceVersion, replacement.UID = "", "member-service-b"
		if err := c.Create(ctx, replacement); err != nil {
			return err
		}
		replacement.Annotations["example.com/recreated"] = "yes"
		if err := c.Update(ctx, replacement); err != nil {
			return err
		}
		return c.Delete(ctx, obj, opts...)
	})
	r := removalPlacer(t, worker, source, "member-a-uid")
	err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true)
	if !apierrors.IsConflict(err) {
		t.Fatalf("deletePlannedOn = %v, want a conflict", err)
	}
	if after := storedMember(t, stored); after == nil || after.UID != "member-service-b" {
		t.Fatalf("the replacement is gone or changed: %+v", after)
	}
}

// TestPlannedRemovalTreatsAMemberGoneAtTheDeleteAsRemoved: a member that
// disappears between the read and the delete is removed, not an error.
func TestPlannedRemovalTreatsAMemberGoneAtTheDeleteAsRemoved(t *testing.T) {
	ctx := context.Background()
	source := drainedSource()
	stored := emptyWorker(testScheme(t))
	if err := stored.Create(ctx, removalMember(source)); err != nil {
		t.Fatal(err)
	}
	worker := deleteInterceptor(t, stored, func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		return apierrors.NewNotFound(schema.GroupResource{Group: "ome.io", Resource: "inferenceservices"}, obj.GetName())
	})
	r := removalPlacer(t, worker, source, "member-a-uid")
	if err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true); err != nil {
		t.Fatalf("deletePlannedOn = %v, want nil", err)
	}
}

// TestPlannedRemovalReturnsTheClustersRefusals: a read failure that is not
// absence, and a delete the member cluster refuses, come back as they are and
// the member stays.
func TestPlannedRemovalReturnsTheClustersRefusals(t *testing.T) {
	for _, tt := range []struct {
		name  string
		funcs interceptor.Funcs
		want  string
	}{
		{name: "a read failure", funcs: interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			return apierrors.NewInternalError(fmt.Errorf("member read failed"))
		}}, want: "Internal error occurred: member read failed"},
		{name: "a refused delete", funcs: interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Group: "ome.io", Resource: "inferenceservices"}, obj.GetName(), fmt.Errorf("denied"))
		}}, want: `inferenceservices.ome.io "svc" is forbidden: denied`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			source := drainedSource()
			stored := emptyWorker(testScheme(t))
			if err := stored.Create(ctx, removalMember(source)); err != nil {
				t.Fatal(err)
			}
			worker := fakeclient.Wrap(t, stored, fakeclient.WithInterceptors(tt.funcs))
			r := removalPlacer(t, worker, source, "member-a-uid")
			err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("deletePlannedOn = %v, want %q", err, tt.want)
			}
			if storedMember(t, stored) == nil {
				t.Fatal("the member was deleted")
			}
		})
	}
}

// TestPlannedRemovalChecksThePlanBeforeTheMember: a plan that moved on is
// refused before the member cluster is read, so a cluster that cannot be
// read reports the plan first.
func TestPlannedRemovalChecksThePlanBeforeTheMember(t *testing.T) {
	ctx := context.Background()
	source := drainedSource()
	stored := emptyWorker(testScheme(t))
	if err := stored.Create(ctx, removalMember(source)); err != nil {
		t.Fatal(err)
	}
	worker := fakeclient.Wrap(t, stored, fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		return apierrors.NewInternalError(fmt.Errorf("member read failed"))
	}}))
	moved := source.DeepCopy()
	moved.Status.Placement.Plan.Revision++
	clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
	r, _ := newPlacer(testScheme(t), clusters, moved, plannedTestRegistration())
	err := r.deletePlannedOn(ctx, source, source.Status.Placement.Candidates[0], true)
	if err == nil || err.Error() != "placement source or plan changed" {
		t.Fatalf("deletePlannedOn = %v, want the plan refusal", err)
	}
}
