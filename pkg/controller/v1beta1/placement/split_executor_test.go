package placement

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement/allocation"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReconcileSplitInitialAllocation(t *testing.T) {
	for _, tt := range []struct {
		name           string
		edit           func(*v1beta1.InferenceService, []*v1beta1.WorkloadCluster)
		wantDesired    map[string]int32
		wantCurrent    map[string]int32
		wantUnassigned int32
		wantReason     string
		wantNoPlan     bool
	}{
		{name: "exact remainder across matched members", wantDesired: map[string]int32{"a": 2, "b": 2, "c": 1}, wantCurrent: map[string]int32{"a": 2, "b": 2, "c": 1}, wantReason: "AwaitingMemberConvergence"},
		{name: "equal weights split fixed source bounds", edit: func(s *v1beta1.InferenceService, _ []*v1beta1.WorkloadCluster) {
			s.Spec.Engine.MinReplicas, s.Spec.Engine.MaxReplicas = ptr.To(20), 20
			s.Spec.Placement.Split = nil
			s.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{
				{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](10)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}}},
				{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](10)}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"b"}}}},
			}
		}, wantDesired: map[string]int32{"a": 10, "b": 10}, wantCurrent: map[string]int32{"a": 10, "b": 10}, wantReason: "AwaitingMemberConvergence"},
		{name: "not ready member retains assigned share", edit: func(_ *v1beta1.InferenceService, clusters []*v1beta1.WorkloadCluster) {
			clusters[1].Status.Conditions[0].Status = metav1.ConditionFalse
		}, wantDesired: map[string]int32{"a": 2, "b": 2, "c": 1}, wantCurrent: map[string]int32{"a": 2, "b": 0, "c": 1}, wantReason: "AwaitingMemberConvergence"},
		{name: "empty match leaves requested floor unassigned", edit: func(s *v1beta1.InferenceService, _ []*v1beta1.WorkloadCluster) {
			s.Spec.Placement.ClusterAffinity = testAffinity("location=unmatched")
		}, wantDesired: map[string]int32{}, wantCurrent: map[string]int32{}, wantUnassigned: 5, wantReason: "AllocationConverged"},
		{name: "ceiling overflow holds whole allocation", edit: func(s *v1beta1.InferenceService, _ []*v1beta1.WorkloadCluster) {
			s.Spec.Placement.Split.MaxPerCluster = engineCap(1)
		}, wantNoPlan: true, wantReason: "AllocationUnresolved"},
		{name: "omitted source maximum follows allocation", edit: func(s *v1beta1.InferenceService, _ []*v1beta1.WorkloadCluster) {
			s.Spec.Engine.MaxReplicas = 0
		}, wantDesired: map[string]int32{"a": 2, "b": 2, "c": 1}, wantCurrent: map[string]int32{"a": 2, "b": 2, "c": 1}, wantReason: "AwaitingMemberConvergence"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := testScheme(t)
			source := srcISVCSplit("", 5)
			registrations := []*v1beta1.WorkloadCluster{readyWC("a", nil), readyWC("b", nil), readyWC("c", nil)}
			if tt.edit != nil {
				tt.edit(source, registrations)
			}
			workers := map[string]client.WithWatch{}
			connections := splitTestClusters{fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}}
			objects := []client.Object{source}
			for _, registration := range registrations {
				worker := emptyWorker(scheme)
				workers[registration.Name] = worker
				connections.m[registration.Name] = workloadcluster.NewNeverCachingClient(worker)
				objects = append(objects, registration)
			}
			r, root := newPlacer(scheme, connections, objects...)
			if _, err := r.Reconcile(t.Context(), req()); err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			if err := root.Get(t.Context(), client.ObjectKeyFromObject(source), got); err != nil {
				t.Fatal(err)
			}
			if tt.wantNoPlan {
				if got.Status.Placement.Plan != nil {
					t.Fatal("rejected allocation acquired authority")
				}
			} else {
				if got.Status.Placement.Plan == nil {
					t.Fatal("missing persisted allocation")
				}
				desired, current := map[string]int32{}, map[string]int32{}
				for _, candidate := range got.Status.Placement.Candidates {
					desired[candidate.Cluster] = candidate.Allocation.DesiredReplicas
					current[candidate.Cluster] = candidate.Allocation.CurrentReplicas
				}
				if diff := cmp.Diff(tt.wantDesired, desired); diff != "" {
					t.Errorf("desired (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tt.wantCurrent, current); diff != "" {
					t.Errorf("current (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tt.wantUnassigned, got.Status.Placement.Plan.UnassignedReplicas); diff != "" {
					t.Error(diff)
				}
			}
			condition := got.Status.GetCondition(apis.ConditionType(v1beta1.PlacementConverged))
			if condition == nil {
				t.Fatal("missing execution condition")
			}
			if diff := cmp.Diff(tt.wantReason, condition.Reason); diff != "" {
				t.Error(diff)
			}
			for name, worker := range workers {
				member := &v1beta1.InferenceService{}
				err := worker.Get(t.Context(), client.ObjectKeyFromObject(source), member)
				floor := tt.wantCurrent[name]
				if floor == 0 {
					if err == nil {
						t.Errorf("zero-floor member %q created", name)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(ptr.To(int(floor)), member.Spec.Engine.MinReplicas); diff != "" {
					t.Error(diff)
				}
				if diff := cmp.Diff(int(floor), member.Spec.Engine.MaxReplicas); diff != "" {
					t.Error(diff)
				}
				if member.Spec.Placement != nil {
					t.Fatal("member retained source placement intent")
				}
				policy, err := protocol.FromDerived(member)
				if err != nil {
					t.Fatal(err)
				}
				if policy == nil || policy.PlanID != got.Status.Placement.Plan.ID || !policy.PauseSurge {
					t.Fatalf("member policy = %+v", policy)
				}
			}
		})
	}
}

func TestAdvanceSplitPlanPauseAndCleanup(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*v1beta1.InferenceService, map[string]plannedMemberObservation)
		want    allocation.Step
		wantErr bool
	}{
		{name: "new placement waits for every standing pause", edit: func(_ *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			o := obs["a"]
			o.PauseAcknowledged = false
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 0}, Reason: "AwaitingSurgePause"}},
		{name: "acknowledged pause allows one shared surge", want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 1}, Reason: "AwaitingMemberConvergence"}},
		{name: "existing rollout uses the allowance", edit: func(_ *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			o := obs["a"]
			o.RolloutReserved = 1
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 0}, Reason: "SurgeBudgetExhausted"}},
		{name: "decoders a member's copy keeps leave the allowance to the replacement", edit: func(_ *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			o := obs["a"]
			o.MemberState.Occupied, o.KeptOccupied = 3, 2
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 1}, Reason: "AwaitingMemberConvergence"}},
		{name: "rollout surge on decoders a member's copy keeps leaves the allowance to the replacement", edit: func(_ *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			o := obs["a"]
			o.RolloutReserved, o.KeptReserved = 1, 1
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 1}, Reason: "AwaitingMemberConvergence"}},
		{name: "unknown route cannot fund a reduction", edit: func(_ *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			o := obs["a"]
			o.MemberState.Known = false
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 0}, Reason: "ObservationUnknown"}},
		{name: "released floor still waits for physical cleanup", edit: func(s *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 1
			s.Status.Placement.Candidates[1].Allocation.DesiredReplicas = 0
			o := obs["a"]
			o.MemberState.Occupied = 2
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 0}, Reason: "AwaitingMemberCleanup"}},
		{name: "a finished move still waits for decoders a member's copy keeps", edit: func(s *v1beta1.InferenceService, obs map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 1
			s.Status.Placement.Candidates[1].Allocation.DesiredReplicas = 0
			o := obs["a"]
			o.MemberState.Occupied, o.KeptOccupied = 2, 1
			obs["a"] = o
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 0}, Reason: "AwaitingMemberCleanup"}},
		{name: "settled floor releases pause", edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 1
			s.Status.Placement.Candidates[1].Allocation.DesiredReplicas = 0
		}, want: allocation.Step{Targets: map[string]int32{"a": 1, "b": 0}, Complete: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedTestSource()
			source.Status.Placement.Plan.PauseSurge = true
			source.Status.Placement.Plan.AssignedReplicas = 1
			source.Status.Placement.Candidates = []v1beta1.CandidatePlacement{
				{Cluster: "a", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "a-uid", OriginalReplicas: 1, CurrentReplicas: 1}},
				{Cluster: "b", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "b-uid", DesiredReplicas: 1}},
			}
			observations := map[string]plannedMemberObservation{
				"a": {MemberState: allocation.MemberState{Known: true, Applied: true, Routable: true, Occupied: 1, Ready: 1}, PauseAcknowledged: true},
				"b": {MemberState: allocation.MemberState{Known: true, Absent: true, Eligible: true}},
			}
			if tt.edit != nil {
				tt.edit(source, observations)
			}
			got, err := advanceSplitPlan(source, observations)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("step (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReconcileMoveUsesRoutingIntent(t *testing.T) {
	for _, tt := range []struct {
		name           string
		mode           v1beta1.PlacementMode
		cancel, absent bool
	}{
		{name: "All", mode: v1beta1.PlacementModeAll},
		{name: "Split", mode: v1beta1.PlacementModeSplit},
		{name: "Single", mode: v1beta1.PlacementModeSingle},
		{name: "Single cancellation", mode: v1beta1.PlacementModeSingle, cancel: true},
		{name: "Single cancellation after original loss", mode: v1beta1.PlacementModeSingle, cancel: true, absent: true},
	} {
		for _, published := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/published=%t", tt.name, published), func(t *testing.T) { testMoveUsesRoutingIntent(t, tt.mode, tt.cancel, tt.absent, published, true) })
		}
		// Without OME routing the same move proceeds on member state alone.
		t.Run(tt.name+"/routing disabled", func(t *testing.T) { testMoveUsesRoutingIntent(t, tt.mode, tt.cancel, tt.absent, false, false) })
	}
}

func testMoveUsesRoutingIntent(t *testing.T, mode v1beta1.PlacementMode, cancelMove, absentOriginal, published, routed bool) {
	fixture := observationFixture(t)
	source := fixture.source
	source.Namespace = "prod"
	if !routed {
		source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
	}
	source.Spec.Placement.Split.Replicas = ptr.To[int32](1)
	source.Spec.Placement.ClusterAffinity = testAffinity("target=true")
	source.Status.Placement.Plan.PauseSurge = false
	source.Status.Placement.Candidates[0].Cluster = "a"
	source.Status.Placement.Candidates[0].Allocation.ClusterUID = "a-uid"
	source.Status.Placement.Candidates[0].Allocation.OriginalReplicas = 1
	if mode == v1beta1.PlacementModeAll {
		source.Spec.Placement.Mode, source.Spec.Placement.Split = mode, nil
		source.Spec.Engine.MinReplicas = ptr.To(1)
		source.Status.Placement.Plan.Mode = mode
		policy := &v1beta1.PlacementHomePolicy{InputDigest: "initial-intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 1}}}
		source.Status.Placement.Candidates[0].Allocation.CurrentHome = policy.DeepCopy()
		source.Status.Placement.Candidates[0].Allocation.DesiredHome = policy.DeepCopy()
	}
	if mode == v1beta1.PlacementModeSingle {
		source.Spec.Placement.Mode, source.Spec.Placement.Split = mode, nil
		source.Spec.Engine.MinReplicas = ptr.To(1)
		source.Status.Placement.Cluster = "a"
		source.Status.Placement.Plan.Mode, source.Status.Placement.Plan.Winner = mode, "a"
		policy := &v1beta1.PlacementHomePolicy{InputDigest: "initial-intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 1}}}
		source.Status.Placement.Candidates[0].Allocation.CurrentHome = policy.DeepCopy()
		source.Status.Placement.Candidates[0].Allocation.DesiredHome = policy.DeepCopy()
	}
	fixture.member.Namespace = source.Namespace
	fixture.member.Spec.Engine.MinReplicas = ptr.To(1)
	fixture.resources.ir.Namespace = source.Namespace
	fixture.resources.ir.Name = source.Name + "-engine"
	fixture.resources.pods[0].OwnerReferences[0].Name = fixture.resources.ir.Name
	fixture.resources.pods[0].Namespace = source.Namespace
	policy := executionPolicy(source, source.Status.Placement.Candidates[0].Allocation)
	raw, err := protocol.Encode(policy)
	if err != nil {
		t.Fatal(err)
	}
	fixture.member.Annotations[constants.PlacementExecution] = raw
	fixture.resources.ir.Spec.PlacementExecution = policy
	scheme := testScheme(t)
	workers := map[string]client.WithWatch{"a": emptyWorker(scheme), "b": emptyWorker(scheme)}
	for _, object := range []client.Object{fixture.member, fixture.resources.ir, &fixture.resources.pods[0]} {
		if err := workers["a"].Create(t.Context(), object); err != nil {
			t.Fatal(err)
		}
	}
	connections := splitTestClusters{fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}}
	for name, worker := range workers {
		connections.m[name] = workloadcluster.NewNeverCachingClient(worker)
	}
	r, root := newPlacer(scheme, connections, source, readyWC("a", nil), readyWC("b", map[string]string{"target": "true"}))
	readSource := func() *v1beta1.InferenceService {
		out := &v1beta1.InferenceService{}
		if err := root.Get(t.Context(), client.ObjectKeyFromObject(source), out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	acknowledge := func(name string, materialize bool) {
		worker := workers[name]
		member := &v1beta1.InferenceService{}
		if err := worker.Get(t.Context(), client.ObjectKeyFromObject(source), member); err != nil {
			t.Fatal(err)
		}
		if member.UID == "" {
			member.UID, member.Generation = types.UID("member-"+name), 1
			if err := worker.Update(t.Context(), member); err != nil {
				t.Fatal(err)
			}
		}
		ir := &v1beta1.InferenceReplica{}
		err := worker.Get(t.Context(), client.ObjectKeyFromObject(fixture.resources.ir), ir)
		if err != nil && !materialize {
			t.Fatal(err)
		}
		fresh := err != nil
		if fresh {
			ir = fixture.resources.ir.DeepCopy()
			ir.ResourceVersion = ""
			ir.UID = types.UID("engine-" + name)
			ir.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(member, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
		}
		ir.Generation++
		ir.Status.ObservedGeneration = ir.Generation
		ir.Status.PlacementObservedGeneration = ir.Generation
		ir.Spec.PlacementReplicaLimit = ptr.To[int32](1)
		ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(member.Generation, 10)
		ir.Spec.PlacementExecution, err = protocol.FromDerived(member)
		if err != nil {
			t.Fatal(err)
		}
		if fresh {
			err = worker.Create(t.Context(), ir)
		} else {
			err = worker.Update(t.Context(), ir)
		}
		if err != nil {
			t.Fatal(err)
		}
		if materialize {
			pod := fixture.resources.pods[0].DeepCopy()
			pod.ResourceVersion = ""
			pod.UID = types.UID("pod-" + name)
			pod.OwnerReferences[0].UID = ir.UID
			if err := worker.Create(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			member.Status = fixture.member.Status
			if err := worker.Status().Update(t.Context(), member); err != nil {
				t.Fatal(err)
			}
		}
	}
	publish := func(weights map[string]int32) {
		if !routed {
			return
		}
		live := readSource()
		tm := &v1beta1.TrafficMap{}
		err := root.Get(t.Context(), client.ObjectKeyFromObject(source), tm)
		fresh := err != nil
		if fresh {
			tm.ObjectMeta = metav1.ObjectMeta{Name: source.Name, Namespace: source.Namespace, UID: "traffic-map", OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(source, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}}
		}
		tm.Generation++
		tm.Spec.PlacementPlanID = live.Status.Placement.Plan.ID
		tm.Spec.ObservedISVCGeneration = source.Generation
		tm.Spec.Entries = nil
		for _, name := range []string{"a", "b"} {
			weight, exists := weights[name]
			if exists {
				tm.Spec.Entries = append(tm.Spec.Entries, v1beta1.TrafficMapEntry{Cluster: name, Weight: weight, Endpoint: fixture.member.Status.URL})
			}
		}
		tm.Status.Published, tm.Status.SourceUID = published, source.UID
		if published {
			tm.Status.ObservedTrafficMapGeneration = tm.Generation
		}
		if fresh {
			err = root.Create(t.Context(), tm)
		} else {
			err = root.Update(t.Context(), tm)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	type moveStage struct {
		name    string
		before  func()
		current map[string]int32
		drain   bool
		pause   bool
		memberA bool
	}
	stages := []moveStage{
		{name: "persist pause before replacement", current: map[string]int32{"a": 1, "b": 0}, pause: true, memberA: true},
		{name: "acknowledged pause permits replacement", before: func() { acknowledge("a", false); publish(map[string]int32{"a": 1}) }, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true},
		{name: "unready replacement retains original", before: func() { acknowledge("a", false); publish(map[string]int32{"a": 1}) }, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true},
		{name: "ready routable replacement requests drain", before: func() { acknowledge("b", true); publish(map[string]int32{"a": 1, "b": 1}) }, current: map[string]int32{"a": 1, "b": 1}, drain: true, pause: true, memberA: true},
		{name: "routing drain authorizes zero floor", before: func() { acknowledge("a", false); acknowledge("b", false); publish(map[string]int32{"a": 0, "b": 1}) }, current: map[string]int32{"a": 0, "b": 1}, drain: true, pause: true, memberA: true},
		{name: "failed delete retains the original member", before: func() {
			acknowledge("a", false)
			acknowledge("b", false)
			publish(map[string]int32{"a": 0, "b": 1})
			connections.m["a"] = workloadcluster.NewNeverCachingClient(fakeclient.Wrap(t, workers["a"], fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, fmt.Errorf("member delete unavailable"))))
		}, current: map[string]int32{"a": 0, "b": 1}, drain: true, pause: true, memberA: true},
		{name: "current zero routing plan permits deletion", before: func() {
			connections.m["a"] = workloadcluster.NewNeverCachingClient(workers["a"])
			acknowledge("a", false)
			acknowledge("b", false)
			publish(map[string]int32{"a": 0, "b": 1})
		}, current: map[string]int32{"a": 0, "b": 1}, drain: true, pause: true},
		{name: "orphan resources retain pause", current: map[string]int32{"a": 0, "b": 1}, drain: true, pause: true},
		{name: "physical cleanup releases pause", before: func() {
			if err := workers["a"].Delete(t.Context(), fixture.resources.ir); err != nil {
				t.Fatal(err)
			}
			if err := workers["a"].Delete(t.Context(), &fixture.resources.pods[0]); err != nil {
				t.Fatal(err)
			}
		}, current: map[string]int32{"a": 0, "b": 1}},
		{name: "released plan remains stable", before: func() { acknowledge("b", false); publish(map[string]int32{"b": 1}) }, current: map[string]int32{"a": 0, "b": 1}},
	}
	if mode == v1beta1.PlacementModeSingle {
		stages[len(stages)-1].drain = true
		selectReplacement := moveStage{name: "admission selects before serving handoff", before: func() { acknowledge("b", true); publish(map[string]int32{"a": 1, "b": 1}) }, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true}
		stages[3].before = func() { acknowledge("a", false); acknowledge("b", false); publish(map[string]int32{"a": 1, "b": 1}) }
		stages = append(stages[:3], append([]moveStage{selectReplacement}, stages[3:]...)...)
	}
	if cancelMove {
		stages = append(stages[:4], []moveStage{
			{name: "restored affinity drains selected replacement", before: func() {
				live := readSource()
				live.Spec.Placement.ClusterAffinity = testAffinity("target!=true")
				if err := root.Update(t.Context(), live); err != nil {
					t.Fatal(err)
				}
				acknowledge("a", false)
				acknowledge("b", false)
				publish(map[string]int32{"a": 1, "b": 1})
			}, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true},
			{name: "acknowledged cancellation requests replacement drain", before: func() { acknowledge("a", false); acknowledge("b", false); publish(map[string]int32{"a": 1, "b": 1}) }, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true},
			{name: "replacement drain must be in current routing intent", before: func() { acknowledge("a", false); acknowledge("b", false); publish(map[string]int32{"a": 1, "b": 0}) }, current: map[string]int32{"a": 1, "b": 0}, pause: true, memberA: true},
			{name: "replacement deletion retains pause", before: func() { acknowledge("a", false); acknowledge("b", false); publish(map[string]int32{"a": 1, "b": 0}) }, current: map[string]int32{"a": 1, "b": 0}, pause: true, memberA: true},
			{name: "replacement physical cleanup completes cancellation", before: func() {
				for _, obj := range []client.Object{&v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: fixture.resources.ir.Name, Namespace: source.Namespace}}, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fixture.resources.pods[0].Name, Namespace: source.Namespace}}} {
					if err := workers["b"].Delete(t.Context(), obj); err != nil {
						t.Fatal(err)
					}
				}
			}, current: map[string]int32{"a": 1, "b": 0}, memberA: true},
		}...)
		if absentOriginal {
			cancel := stages[4].before
			stages[4].before = func() {
				cancel()
				for _, obj := range []client.Object{fixture.member, fixture.resources.ir, &fixture.resources.pods[0]} {
					if err := workers["a"].Delete(t.Context(), obj); err != nil {
						t.Fatal(err)
					}
				}
			}
			stages[4].name = "absent original receives fresh restoration goal"
			stages[4].current, stages[4].memberA = map[string]int32{"a": 0, "b": 1}, false
			restore := []moveStage{
				{name: "replacement pause acknowledgement permits original recreation", before: func() { acknowledge("b", false); publish(map[string]int32{"b": 1}) }, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true},
				{name: "unready restoration retains serving replacement", before: func() { acknowledge("b", false); publish(map[string]int32{"b": 1}) }, current: map[string]int32{"a": 1, "b": 1}, pause: true, memberA: true},
			}
			stages[5].before = func() { acknowledge("a", true); acknowledge("b", false); publish(map[string]int32{"a": 1, "b": 1}) }
			stages = append(stages[:5], append(restore, stages[5:]...)...)
		}
	}
	for _, stage := range stages {
		if !t.Run(stage.name, func(t *testing.T) {
			if stage.before != nil {
				stage.before()
			}
			result, err := r.Reconcile(t.Context(), req())
			if err != nil {
				t.Fatal(err)
			}
			live := readSource()
			if stage.name == "physical cleanup releases pause" {
				if result.RequeueAfter <= 0 {
					t.Fatal("final policy must schedule an acknowledgement observation")
				}
				if c := live.Status.GetCondition(v1beta1.PlacementConverged); c == nil || c.Status == corev1.ConditionTrue {
					t.Fatalf("unobserved final policy reported convergence: %+v", c)
				}
			}
			if mode == v1beta1.PlacementModeSingle {
				winner := "a"
				if !cancelMove && (stage.drain || stage.current["a"] == 0) {
					winner = "b"
				}
				if diff := cmp.Diff(winner, live.Status.Placement.Plan.Winner); diff != "" {
					t.Errorf("serving winner: %s", diff)
				}
			}
			current := map[string]int32{}
			for _, candidate := range live.Status.Placement.Candidates {
				current[candidate.Cluster] = candidate.Allocation.CurrentReplicas
				if candidate.Cluster == "a" {
					if diff := cmp.Diff(stage.drain, candidate.Allocation.DrainRequested); diff != "" {
						t.Error(diff)
					}
					if absentOriginal {
						if diff := cmp.Diff(int32(1), candidate.Allocation.OriginalReplicas); diff != "" {
							t.Fatalf("restoration changed original budget: %s", diff)
						}
					}
				}
			}
			if diff := cmp.Diff(stage.current, current); diff != "" {
				t.Errorf("floor (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(stage.pause, live.Status.Placement.Plan.PauseSurge); diff != "" {
				t.Error(diff)
			}
			member := &v1beta1.InferenceService{}
			err = workers["a"].Get(t.Context(), client.ObjectKeyFromObject(source), member)
			if diff := cmp.Diff(stage.memberA, err == nil); diff != "" {
				t.Errorf("original member existence (-want +got):\n%s", diff)
			}
		}) {
			return
		}
	}
	if !cancelMove {
		for attempt := 0; attempt < 3; attempt++ {
			acknowledge("b", false)
			publish(map[string]int32{"b": 1})
			result, err := r.Reconcile(t.Context(), req())
			if err != nil {
				t.Fatal(err)
			}
			live := readSource()
			if c := live.Status.GetCondition(v1beta1.PlacementConverged); c != nil && c.Status == corev1.ConditionTrue {
				for _, c := range live.Status.Placement.Candidates {
					if c.Allocation.DesiredReplicas > 0 && c.AppliedPlanID != live.Status.Placement.Plan.ID {
						t.Fatal("final member acknowledgement is stale")
					}
				}
				if c := live.Status.GetCondition(v1beta1.PlacementSatisfied); c == nil || c.Status != corev1.ConditionTrue {
					t.Fatalf("final plan not satisfied: %+v", c)
				}
				return
			}
			if result.RequeueAfter <= 0 {
				t.Fatal("unacknowledged plan stopped reconciling")
			}
		}
		t.Fatal("final member policy did not converge")
	}

}

func TestAdoptSplitMembers(t *testing.T) {
	for _, tt := range []struct {
		name      string
		edit      func(*plannedObservationFixture)
		wantFloor int32
		wantErr   bool
	}{
		{name: "standing pending floor consumes capacity without increasing budget", edit: func(f *plannedObservationFixture) {
			f.member.Spec.Engine.MinReplicas = ptr.To(6)
		}, wantFloor: 6},
		{name: "zero floor with physical resources remains explicit", edit: func(f *plannedObservationFixture) {
			f.member.Spec.Engine.MinReplicas = ptr.To(0)
		}},
		{name: "unrecorded copy outside affinity remains accounted", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement = nil
			f.source.Spec.Placement.ClusterAffinity = testAffinity("region=unmatched")
			f.member.Spec.Engine.MinReplicas = ptr.To(1)
		}, wantFloor: 1},
		{name: "unresolved member floor holds adoption", edit: func(f *plannedObservationFixture) {
			f.member.Spec.Engine.MinReplicas = nil
		}, wantErr: true},
		{name: "engine floor leads a differently sized decoder", edit: func(f *plannedObservationFixture) {
			f.member.Spec.Engine.MinReplicas = ptr.To(1)
			f.member.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}}
		}, wantFloor: 1},
		{name: "unresolved decoder floor holds adoption", edit: func(f *plannedObservationFixture) {
			f.member.Spec.Engine.MinReplicas = ptr.To(1)
			f.member.Spec.Decoder = &v1beta1.DecoderSpec{}
		}, wantErr: true},
		{name: "missing registration cannot erase a standing member", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Candidates = append(f.source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: "removed"})
		}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := observationFixture(t)
			fixture.source.Status.Placement.Plan = nil
			fixture.source.Status.Placement.Candidates[0].Allocation = nil
			delete(fixture.member.Annotations, constants.PlacementExecution)
			fixture.resources.ir.Spec.PlacementExecution = nil
			if tt.edit != nil {
				tt.edit(&fixture)
			}
			scheme := testScheme(t)
			worker := emptyWorker(scheme)
			for _, object := range []client.Object{fixture.member, fixture.resources.ir, &fixture.resources.pods[0]} {
				if err := worker.Create(t.Context(), object); err != nil {
					t.Fatal(err)
				}
			}
			before := &v1beta1.InferenceService{}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(fixture.member), before); err != nil {
				t.Fatal(err)
			}
			registration := plannedTestRegistration()
			connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: registration.UID}
			r, _ := newPlacer(scheme, connections, fixture.source, registration)
			proposal, err := desiredSplitPlan(fixture.source, []v1beta1.WorkloadCluster{*registration}, nil)
			if err != nil {
				t.Fatal(err)
			}
			err = r.adoptSplitMembers(t.Context(), fixture.source, []v1beta1.WorkloadCluster{*registration}, &proposal)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("%s: %v", diff, err)
			}
			if !tt.wantErr {
				assignment := proposal.Assignments["member-a"]
				if diff := cmp.Diff(tt.wantFloor, assignment.CurrentReplicas); diff != "" {
					t.Error(diff)
				}
				if diff := cmp.Diff(int32(0), assignment.OriginalReplicas); diff != "" {
					t.Error(diff)
				}
				if diff := cmp.Diff(int32(2), proposal.OriginalUnassignedReplicas); diff != "" {
					t.Error(diff)
				}
				if !proposal.PauseSurge {
					t.Error("adopted member must acknowledge a pause")
				}
			}
			after := &v1beta1.InferenceService{}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(fixture.member), after); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(before, after); diff != "" {
				t.Errorf("adoption mutated member (-want +got):\n%s", diff)
			}
		})
	}
}

type recordingSink struct {
	infos  []string
	errors []string
}

func (s *recordingSink) Init(logr.RuntimeInfo)               {}
func (s *recordingSink) Enabled(int) bool                    { return true }
func (s *recordingSink) Info(_ int, msg string, _ ...any)    { s.infos = append(s.infos, msg) }
func (s *recordingSink) Error(_ error, msg string, _ ...any) { s.errors = append(s.errors, msg) }
func (s *recordingSink) WithValues(...any) logr.LogSink      { return s }
func (s *recordingSink) WithName(string) logr.LogSink        { return s }

func TestReconcileSplitApplyErrorsKeepServingHealth(t *testing.T) {
	conflict := apierrors.NewConflict(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferenceservices"}, "service", fmt.Errorf("concurrent member update"))
	for _, tt := range []struct {
		name       string
		failure    error
		wantReason string
		wantErrors []string
		wantInfos  []string
	}{
		{name: "write failure", failure: fmt.Errorf("member write unavailable"), wantReason: "MemberApplicationFailed", wantErrors: []string{"planned member application failed"}},
		{name: "concurrent create", failure: apierrors.NewAlreadyExists(schema.GroupResource{Group: "ome.io", Resource: "inferenceservices"}, "service-a"), wantReason: "MemberApplicationPending", wantInfos: []string{"planned member application conflicted; retrying"}},
		{name: "optimistic lock conflict", failure: conflict, wantReason: "MemberApplicationPending", wantInfos: []string{"planned member application conflicted; retrying"}},
		{name: "wrapped optimistic lock conflict", failure: fmt.Errorf("member apply: %w", conflict), wantReason: "MemberApplicationPending", wantInfos: []string{"planned member application conflicted; retrying"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := observationFixture(t)
			fixture.source.Spec.Placement.Split.Replicas = ptr.To[int32](1)
			fixture.member.Spec.Engine.MinReplicas = ptr.To(1)
			scheme := testScheme(t)
			base := emptyWorker(scheme)
			for _, object := range []client.Object{fixture.member, fixture.resources.ir, &fixture.resources.pods[0]} {
				if err := base.Create(t.Context(), object); err != nil {
					t.Fatal(err)
				}
			}
			updates := fakeclient.CountingVerb(fakeclient.Update)
			worker := fakeclient.Wrap(t, base, updates, fakeclient.FailingVerb(fakeclient.Update, fakeclient.EveryCall, tt.failure))
			connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, root := newPlacer(scheme, connections, fixture.source, plannedTestRegistration())
			sink := &recordingSink{}
			r.Log = logr.New(sink)
			result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fixture.source)})
			if err != nil {
				t.Fatal(err)
			}
			if updates.Count() == 0 {
				t.Fatal("member update was not attempted")
			}
			if diff := cmp.Diff(time.Second, result.RequeueAfter); diff != "" {
				t.Fatalf("retry interval (-want +got):\n%s", diff)
			}
			live := &v1beta1.InferenceService{}
			if err := root.Get(t.Context(), client.ObjectKeyFromObject(fixture.source), live); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(corev1.ConditionTrue, live.Status.GetCondition(apis.ConditionReady).Status); diff != "" {
				t.Error(diff)
			}
			if diff := cmp.Diff(tt.wantReason, live.Status.GetCondition(apis.ConditionType(v1beta1.PlacementConverged)).Reason); diff != "" {
				t.Error(diff)
			}
			if diff := cmp.Diff(tt.wantErrors, sink.errors); diff != "" {
				t.Errorf("error logs (-want +got):\n%s", diff)
			}
			var applicationLogs []string
			for _, message := range sink.infos {
				if strings.HasPrefix(message, "planned member application") {
					applicationLogs = append(applicationLogs, message)
				}
			}
			if diff := cmp.Diff(tt.wantInfos, applicationLogs); diff != "" {
				t.Errorf("retry logs (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReconcileSplitConflictDoesNotHideWriteFailure(t *testing.T) {
	for _, failureOn := range []string{"a", "b"} {
		t.Run("failure on "+failureOn, func(t *testing.T) {
			scheme := testScheme(t)
			source := srcISVCSplit("", 2)
			connections := splitTestClusters{fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}}
			attempts := fakeclient.CountingVerb(fakeclient.Create)
			for _, name := range []string{"a", "b"} {
				// One member refuses the write with an outage, the other with a conflict.
				var refusal error = apierrors.NewConflict(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferenceservices"}, source.Name, fmt.Errorf("concurrent member update"))
				if name == failureOn {
					refusal = fmt.Errorf("member write unavailable")
				}
				worker := fakeclient.Wrap(t, emptyWorker(scheme), attempts, fakeclient.FailingVerb(fakeclient.Create, fakeclient.EveryCall, refusal))
				connections.m[name] = workloadcluster.NewNeverCachingClient(worker)
			}
			r, root := newPlacer(scheme, connections, source, readyWC("a", nil), readyWC("b", nil))
			sink := &recordingSink{}
			r.Log = logr.New(sink)
			result, err := r.Reconcile(t.Context(), req())
			if err != nil {
				t.Fatal(err)
			}
			// Each member gets one write attempt per reconciliation.
			if diff := cmp.Diff(2, attempts.Count()); diff != "" {
				t.Fatalf("member attempts (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(time.Second, result.RequeueAfter); diff != "" {
				t.Fatalf("retry interval (-want +got):\n%s", diff)
			}
			live := &v1beta1.InferenceService{}
			if err := root.Get(t.Context(), client.ObjectKeyFromObject(source), live); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff("MemberApplicationFailed", live.Status.GetCondition(apis.ConditionType(v1beta1.PlacementConverged)).Reason); diff != "" {
				t.Errorf("execution reason (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff([]string{"planned member application failed"}, sink.errors); diff != "" {
				t.Errorf("error logs (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSplitPauseRequired(t *testing.T) {
	for _, tt := range []struct {
		name                   string
		settled                bool
		active, adoption, want bool
	}{
		{name: "move coordinates members", want: true},
		{name: "adopted move coordinates members", adoption: true, want: true},
		{name: "active move stays coordinated", active: true, want: true},
		{name: "settled plan leaves member execution available", settled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal := plan.Proposal{PauseSurge: tt.active || tt.adoption, Assignments: map[string]v1beta1.CandidateAllocationStatus{
				"a": {CurrentReplicas: 1}, "b": {DesiredReplicas: 1},
			}}
			if tt.settled {
				proposal.Assignments = map[string]v1beta1.CandidateAllocationStatus{"a": {CurrentReplicas: 1, DesiredReplicas: 1}}
			}
			if diff := cmp.Diff(tt.want, splitPauseRequired(proposal)); diff != "" {
				t.Error(diff)
			}
		})
	}
}

func TestSplitMemberUpdatesRequireEligibility(t *testing.T) {
	for _, tt := range []struct {
		name              string
		unready, outgoing bool
	}{
		{name: "eligible member receives source spec"},
		{name: "unready member retains serving spec", unready: true},
		{name: "outgoing member retains serving spec", outgoing: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := observationFixture(t)
			f.source.Spec.Placement.Split.Replicas = ptr.To[int32](1)
			f.source.Spec.Engine.MinReplicas = ptr.To(1)
			f.source.Spec.Engine.MaxReplicas = 9
			f.source.Status.Placement.Candidates[0].Allocation.OriginalReplicas = 1
			f.member.Spec.Engine.MinReplicas = ptr.To(1)
			f.member.Spec.Engine.MaxReplicas = 7
			before := f.member.Spec.DeepCopy()
			registration := plannedTestRegistration()
			if tt.unready {
				registration.Status.Conditions[0].Status = metav1.ConditionFalse
			}
			if tt.outgoing {
				f.source.Spec.Placement.ClusterAffinity = testAffinity("location=unmatched")
			}
			scheme := testScheme(t)
			worker := emptyWorker(scheme)
			for _, object := range []client.Object{f.member, f.resources.ir, &f.resources.pods[0]} {
				if err := worker.Create(t.Context(), object); err != nil {
					t.Fatal(err)
				}
			}
			connections := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, root := newPlacer(scheme, connections, f.source, registration)
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)}); err != nil {
				t.Fatal(err)
			}
			got, source := &v1beta1.InferenceService{}, &v1beta1.InferenceService{}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), got); err != nil {
				t.Fatal(err)
			}
			if err := root.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
				t.Fatal(err)
			}
			if tt.unready || tt.outgoing {
				if diff := cmp.Diff(*before, got.Spec); diff != "" {
					t.Errorf("ineligible member spec changed:\n%s", diff)
				}
			} else if diff := cmp.Diff(1, got.Spec.Engine.MaxReplicas); diff != "" {
				t.Error(diff)
			}
			policy, err := protocol.FromDerived(got)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(executionPolicy(source, source.Status.Placement.Candidates[0].Allocation), policy); diff != "" {
				t.Errorf("coordination policy did not advance:\n%s", diff)
			}
		})
	}
}

func TestSplitObservationWithoutPublication(t *testing.T) {
	for _, tt := range []struct {
		name            string
		edit            func(*plannedObservationFixture)
		known, complete bool
	}{
		{name: "settled positive floor releases its pause", known: true, complete: true},
		{name: "settled floor still requires member acknowledgement", edit: func(f *plannedObservationFixture) { f.resources.ir.Status.PlacementObservedGeneration = 0 }, known: true},
		{name: "a changed target waits for publication", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 2
		}},
		{name: "zero floor with remaining resources requires drain proof", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Candidates[0].Allocation.CurrentReplicas = 0
			f.source.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 0
		}},
		{name: "unverified inventory cannot release a pause", edit: func(f *plannedObservationFixture) { f.resources.pods[0].OwnerReferences = nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := observationFixture(t)
			f.source.Status.Placement.Plan.AssignedReplicas = 1
			f.source.Status.Placement.Plan.OriginalUnassignedReplicas = 1
			if tt.edit != nil {
				tt.edit(&f)
			}
			scheme := testScheme(t)
			worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(f.member, f.resources.ir, &f.resources.pods[0]))
			clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, _ := newPlacer(scheme, clusters, f.source, plannedTestRegistration())
			observations := r.observeSplitMembers(t.Context(), f.source, []string{"member-a"})
			if diff := cmp.Diff(tt.known, observations["member-a"].MemberState.Known); diff != "" {
				t.Error(diff)
			}
			step, err := advanceSplitPlan(f.source, observations)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.complete, step.Complete); diff != "" {
				t.Errorf("completion (-want +got):\n%s; reason: %s", diff, step.Reason)
			}
		})
	}
}

// TestSplitObservationWithoutRouting covers sources OME publishes no routing
// for. No routing intent can ever appear, so member state alone decides what a
// member serves, and a requested drain has no OME-managed traffic to wait for.
func TestSplitObservationWithoutRouting(t *testing.T) {
	type member struct {
		Known, Routable, Drained bool
	}
	for _, tt := range []struct {
		name   string
		edit   func(*plannedObservationFixture)
		want   member
		target int32
	}{
		{name: "a serving member is routable", want: member{Known: true, Routable: true}, target: 1},
		{name: "a changed target is not held for routing intent", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 2
		}, want: member{Known: true, Routable: true}, target: 2},
		{name: "a requested drain needs no routing intent", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Candidates[0].Allocation.CurrentReplicas = 0
			f.source.Status.Placement.Candidates[0].Allocation.DesiredReplicas = 0
			f.source.Status.Placement.Candidates[0].Allocation.DrainRequested = true
		}, want: member{Known: true, Drained: true}},
		{name: "unverified inventory stays unknown", edit: func(f *plannedObservationFixture) { f.resources.pods[0].OwnerReferences = nil }, target: 1},
	} {
		for _, disabled := range []string{"source", "installation"} {
			t.Run(fmt.Sprintf("%s/disabled by %s", tt.name, disabled), func(t *testing.T) {
				f := observationFixture(t)
				f.source.Status.Placement.Plan.AssignedReplicas = 1
				f.source.Status.Placement.Plan.OriginalUnassignedReplicas = 1
				if disabled == "source" {
					f.source.Spec.Routing = &v1beta1.RoutingSpec{Enabled: ptr.To(false)}
				}
				if tt.edit != nil {
					tt.edit(&f)
				}
				scheme := testScheme(t)
				worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(f.member, f.resources.ir, &f.resources.pods[0]))
				clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
				r, _ := newPlacer(scheme, clusters, f.source, plannedTestRegistration())
				r.RoutingDisabled = disabled == "installation"
				observations := r.observeSplitMembers(t.Context(), f.source, []string{"member-a"})
				observed := observations["member-a"].MemberState
				if diff := cmp.Diff(tt.want, member{observed.Known, observed.Routable, observed.Drained}); diff != "" {
					t.Errorf("member (-want +got):\n%s", diff)
				}
				step, err := advanceSplitPlan(f.source, observations)
				if err != nil {
					t.Fatal(err)
				}
				if tt.want.Known && step.Reason == "ObservationUnknown" {
					t.Errorf("observed member held for routing intent: %+v", step)
				}
				if diff := cmp.Diff(tt.target, step.Targets["member-a"]); diff != "" {
					t.Errorf("target (-want +got):\n%s; reason: %s", diff, step.Reason)
				}
			})
		}
	}
}

// TestSplitObservationOfBusyMembers observes members whose service and every
// component are rewritten between any two reads of them. Each member is observed
// from its fresh reads and acknowledges the accepted plan.
func TestSplitObservationOfBusyMembers(t *testing.T) {
	f := observationFixture(t)
	container := corev1.Container{Name: "ome-container", Image: "img"}
	f.source.Spec.Decoder = &v1beta1.DecoderSpec{PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{container}}}
	f.source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}, PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{container}}}
	members := []string{"member-a", "member-b", "member-c"}
	f.source.Status.Placement.Candidates = nil
	for _, name := range members {
		f.source.Status.Placement.Candidates = append(f.source.Status.Placement.Candidates, v1beta1.CandidatePlacement{
			Cluster: name, Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: types.UID(name + "-uid"), CurrentReplicas: 1, DesiredReplicas: 1},
		})
	}
	busy := func(obj client.Object) bool {
		switch obj.(type) {
		case *v1beta1.InferenceReplica, *v1beta1.InferenceService:
			return true
		}
		return false
	}
	scheme := testScheme(t)
	connections := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}
	controlPlane := []client.Object{f.source}
	for i, name := range members {
		policy := executionPolicy(f.source, f.source.Status.Placement.Candidates[i].Allocation)
		raw, err := protocol.Encode(policy)
		if err != nil {
			t.Fatal(err)
		}
		member := DeriveISVC(f.source, "", "")
		member.UID, member.Generation = types.UID(name+"-service"), 3
		member.Status.URL = &apis.URL{Scheme: "https", Host: name + ".example.com"}
		member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
		member.Annotations[constants.PlacementExecution] = raw
		objects := []client.Object{member}
		for _, component := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent} {
			ir := f.resources.ir.DeepCopy()
			ir.Name, ir.UID, ir.Spec.Component = fmt.Sprintf("service-%s", component), types.UID(fmt.Sprintf("%s-%s", name, component)), component
			ir.Spec.PlacementExecution = policy.DeepCopy()
			ir.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(member, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}
			pod := f.resources.pods[0].DeepCopy()
			pod.Name, pod.UID = fmt.Sprintf("%s-0", component), types.UID(fmt.Sprintf("%s-%s-pod", name, component))
			pod.OwnerReferences[0].Name, pod.OwnerReferences[0].UID = ir.Name, ir.UID
			objects = append(objects, ir, pod)
		}
		worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(objects...), fakeclient.WithInterceptors(busyReads(0, busy)))
		connections.m[name] = workloadcluster.NewNeverCachingClient(worker)
		controlPlane = append(controlPlane, readyWC(name, nil))
	}
	r, _ := newPlacer(scheme, connections, controlPlane...)
	observations := r.observeSplitMembers(t.Context(), f.source, members)
	for _, name := range members {
		type member struct {
			Known, ObservationKnown bool
			Applied                 string
			Occupied, Ready         int32
		}
		observed := observations[name]
		got := member{observed.MemberState.Known, observed.Candidate.ObservationKnown, observed.Candidate.AppliedPlanID, observed.MemberState.Occupied, observed.Candidate.ReadyReplicas}
		if diff := cmp.Diff(member{Known: true, ObservationKnown: true, Applied: "plan-a", Occupied: 1, Ready: 1}, got); diff != "" {
			t.Errorf("%s (-want +got):\n%s", name, diff)
		}
	}
}

// TestAllCleanupWaitFollowsMovesOnly completes paused All changes while members
// run above their minimums. A change that keeps every member and adds no engine
// replicas ends the pause; a change that moves replicas keeps the cleanup wait.
func TestAllCleanupWaitFollowsMovesOnly(t *testing.T) {
	type edit func(*v1beta1.InferenceService, map[string]plannedMemberObservation)
	policy := func(engine, decoder int32) *v1beta1.PlacementHomePolicy {
		return &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.DecoderComponent, Replicas: decoder}, {Component: v1beta1.EngineComponent, Replicas: engine}}}
	}
	chain := func(edits ...edit) edit {
		return func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			for _, apply := range edits {
				apply(s, o)
			}
		}
	}
	// assigned edits the named cluster's allocation, and observed edits what
	// placement observes on it.
	assigned := func(name string, change func(*v1beta1.CandidateAllocationStatus)) edit {
		return func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			for _, candidate := range s.Status.Placement.Candidates {
				if candidate.Cluster == name {
					change(candidate.Allocation)
				}
			}
		}
	}
	observed := func(name string, change func(*plannedMemberObservation)) edit {
		return func(_ *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			observation := o[name]
			change(&observation)
			o[name] = observation
		}
	}
	// outside adds cluster c, which the plan does not match and which is gone.
	// original is the engine minimum c had when the change began.
	outside := func(original int32) edit {
		return func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates = append(s.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: "c", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "c-uid", OriginalReplicas: original}})
			o["c"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
		}
	}
	atMinimum := func(o *plannedMemberObservation) { o.MemberState.Occupied = 3 }
	// fit runs each member at its minimum, so its replicas alone fit the plan.
	fit := chain(observed("a", atMinimum), observed("b", atMinimum))
	reserve := observed("a", func(o *plannedMemberObservation) { o.RolloutReserved = 1 })
	raiseDecoder := func(a *v1beta1.CandidateAllocationStatus) {
		a.CurrentHome, a.DesiredHome = policy(3, 6), policy(3, 6)
	}
	ends := allocation.Step{Targets: map[string]int32{"a": 3, "b": 3}, Complete: true}
	waiting := allocation.Step{Targets: map[string]int32{"a": 3, "b": 3}, Reason: "AwaitingMemberCleanup"}
	for _, tt := range []struct {
		name string
		edit edit
		want allocation.Step
	}{
		{name: "lowered minimums on members that all stay", want: ends},
		{name: "rollout surge in flight", want: ends, edit: reserve},
		// Only engine minimums are compared with where the change began.
		{name: "raised decoder minimum with a lowered engine minimum", want: ends, edit: chain(assigned("a", raiseDecoder), assigned("b", raiseDecoder))},
		{name: "cluster outside the plan", want: allocation.Step{Targets: map[string]int32{"a": 3, "b": 3, "c": 0}, Complete: true}, edit: outside(0)},
		{name: "engine minimum back where it began", want: allocation.Step{Targets: map[string]int32{"a": 6, "b": 3}, Complete: true}, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			s.Status.Placement.Plan.AssignedReplicas = 9
			assigned("a", func(a *v1beta1.CandidateAllocationStatus) {
				a.CurrentHome, a.CurrentReplicas, a.DesiredHome, a.DesiredReplicas = policy(6, 2), 6, policy(6, 2), 6
			})(s, o)
		}},
		{name: "raised engine minimum", want: waiting, edit: assigned("a", func(a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = 2 })},
		{name: "added member", want: waiting, edit: assigned("b", func(a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = 0 })},
		{name: "released member", want: allocation.Step{Targets: map[string]int32{"a": 3, "b": 3, "c": 0}, Reason: "AwaitingMemberCleanup"}, edit: outside(3)},
		// During a real move a rollout reservation still counts against the plan.
		{name: "released member with a rollout reservation", want: allocation.Step{Targets: map[string]int32{"a": 3, "b": 3, "c": 0}, Reason: "AwaitingMemberCleanup"}, edit: chain(fit, outside(3), reserve)},
		{name: "released member without a rollout reservation", want: allocation.Step{Targets: map[string]int32{"a": 3, "b": 3, "c": 0}, Complete: true}, edit: chain(fit, outside(3))},
		{name: "member asked to drain", want: waiting, edit: assigned("b", func(a *v1beta1.CandidateAllocationStatus) { a.DrainRequested = true })},
		{name: "new minimums not yet in the plan", want: waiting, edit: assigned("a", func(a *v1beta1.CandidateAllocationStatus) { a.CurrentHome = policy(3, 4) })},
		{name: "Split plan", want: waiting, edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Spec.Placement.Mode, s.Status.Placement.Plan.Mode = v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplit
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := srcISVCMode(v1beta1.PlacementModeAll, "")
			s.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeAll, InputDigest: "intent", AssignedReplicas: 6, PauseSurge: true}}
			o := map[string]plannedMemberObservation{}
			// Each member began the change at an engine minimum of 6, took 3, and
			// its autoscaler keeps more replicas than that.
			for _, m := range []struct {
				name     string
				occupied int32
			}{{"a", 6}, {"b", 5}} {
				s.Status.Placement.Candidates = append(s.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: m.name, Allocation: &v1beta1.CandidateAllocationStatus{
					ClusterUID: types.UID(m.name + "-uid"), Matched: true, OriginalReplicas: 6, CurrentHome: policy(3, 2), CurrentReplicas: 3, DesiredHome: policy(3, 2), DesiredReplicas: 3,
				}})
				o[m.name] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Eligible: true, Applied: true, Routable: true, Ready: 3, Occupied: m.occupied}, PauseAcknowledged: true}
			}
			if tt.edit != nil {
				tt.edit(s, o)
			}
			got, err := advanceSplitPlan(s, o)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatalf("step (-want +got):\n%s", diff)
			}
		})
	}
}

// TestAllLoweredMinimumsEndAnActivePause raises the engine minimum, which pauses
// growth, then lowers both minimums below where they began while members run
// above them. Nothing moved, so the pause ends once each member applies them.
func TestAllLoweredMinimumsEndAnActivePause(t *testing.T) {
	f := autoscaledAllFixture(t)
	setAutoscaledAll(t, f, 8, 4, "")
	if raised := f.reconcile(t); !raised.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the raised engine minimum did not pause growth: %s", describeAutoscaledAll(t, f, raised))
	}
	setAutoscaledAll(t, f, 3, 2, "")
	got := serveAutoscaledAll(t, f, autoscaledAllRunning, autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member growth stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
	for _, candidate := range got.Status.Placement.Candidates {
		a := candidate.Allocation
		if a.OriginalReplicas != 3 || a.CurrentReplicas != 3 || a.DesiredReplicas != 3 || !equality.Semantic.DeepEqual(a.CurrentHome, a.DesiredHome) {
			t.Fatalf("%s did not keep its lowered minimums: %+v", candidate.Cluster, a)
		}
		member, ok := allMemberOn(t, f, candidate.Cluster)
		if !ok {
			t.Fatalf("%s lost its member", candidate.Cluster)
		}
		if policy, err := protocol.FromDerived(member); err != nil || policy == nil || policy.PauseSurge {
			t.Fatalf("%s still defers autoscaler growth: %+v (%v)", candidate.Cluster, policy, err)
		}
	}
}

// TestAllRaisedEngineMinimumKeepsTheCleanupWait raises only the engine minimum
// while autoscalers run more engines than it. The raise grows every member, so
// the pause holds until the engines fall to the new minimum.
func TestAllRaisedEngineMinimumKeepsTheCleanupWait(t *testing.T) {
	f := autoscaledAllFixture(t)
	above := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 10, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2}
	if got := serveAutoscaledAll(t, f, above, above, autoscaledAllConverged); !autoscaledAllConverged(got) {
		t.Fatalf("the service did not stay converged while its autoscalers added engines: %s", describeAutoscaledAll(t, f, got))
	}
	setAutoscaledAll(t, f, 8, 4, "")
	got := serveAutoscaledAll(t, f, above, above, func(got *v1beta1.InferenceService) bool {
		if !got.Status.Placement.Plan.PauseSurge {
			t.Fatalf("the raised engine minimum released the pause: %s", describeAutoscaledAll(t, f, got))
		}
		return false
	})
	if condition := got.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Reason != "AwaitingMemberCleanup" {
		t.Fatalf("the raise did not end in the cleanup wait: %s", describeAutoscaledAll(t, f, got))
	}
	for _, candidate := range got.Status.Placement.Candidates {
		if a := candidate.Allocation; a.OriginalReplicas != 6 || a.CurrentReplicas != 8 || a.DesiredReplicas != 8 {
			t.Fatalf("%s did not take the raised engine minimum: %+v", candidate.Cluster, a)
		}
	}
	at := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 8, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2}
	if got := serveAutoscaledAll(t, f, at, at, autoscaledAllConverged); got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("engines at the raised minimum left growth paused: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestAllUndoneMemberChangeHoldsThePause lowers the minimums while releasing or
// adding a member, then undoes that member change. The pause holds until that
// member is gone or has applied its minimums, then ends with members above them.
func TestAllUndoneMemberChangeHoldsThePause(t *testing.T) {
	t.Run("member released then added back", func(t *testing.T) {
		f := autoscaledAllFixture(t)
		setAutoscaledAll(t, f, 3, 2, "metadata.name=member-a")
		drained, goneFor := false, 0
		// The pause holds while member-b drains, while it is deleted, and for a
		// pass after it is gone.
		gone := serveAutoscaledAll(t, f, autoscaledAllRunning, autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
			if !got.Status.Placement.Plan.PauseSurge {
				t.Fatalf("the release ended the pause: %s", describeAutoscaledAll(t, f, got))
			}
			a := candidateOf(t, got, "member-b").Allocation
			drained = drained || a.DrainRequested
			if _, present := allMemberOn(t, f, "member-b"); !present && a.CurrentHome == nil && a.CurrentReplicas == 0 {
				goneFor++
			}
			return goneFor == 2
		})
		if !drained || goneFor != 2 {
			t.Fatalf("member-b was not drained and deleted: %s", describeAutoscaledAll(t, f, gone))
		}
		if condition := gone.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Reason != "AwaitingMemberCleanup" {
			t.Fatalf("the release did not end in the cleanup wait: %s", describeAutoscaledAll(t, f, gone))
		}
		setAutoscaledAll(t, f, 3, 2, "")
		got := serveAutoscaledAll(t, f, autoscaledAllRunning, autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
			if !got.Status.Placement.Plan.PauseSurge && candidateOf(t, got, "member-b").AppliedPlanID == "" {
				t.Fatalf("the pause ended before member-b was created again and applied its minimums: %s", describeAutoscaledAll(t, f, got))
			}
			return autoscaledAllConverged(got)
		})
		if a := candidateOf(t, got, "member-b").Allocation; got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) || a.CurrentReplicas != 3 || a.OriginalReplicas != 3 {
			t.Fatalf("member-b came back but growth stayed paused: %s", describeAutoscaledAll(t, f, got))
		}
	})
	t.Run("member added then released", func(t *testing.T) {
		f := autoscaledAllFixture(t)
		registerAutoscaledAllMember(t, f, "member-c")
		setAutoscaledAll(t, f, 3, 2, "")
		joined := serveAutoscaledAll(t, f, autoscaledAllRunning, autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
			if !got.Status.Placement.Plan.PauseSurge {
				t.Fatalf("the added member ended the pause: %s", describeAutoscaledAll(t, f, got))
			}
			condition := got.Status.GetCondition(v1beta1.PlacementConverged)
			return candidateOf(t, got, "member-c").Allocation.CurrentReplicas == 3 && condition != nil && condition.Reason == "AwaitingMemberCleanup"
		})
		if condition := joined.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Reason != "AwaitingMemberCleanup" {
			t.Fatalf("member-c did not join under the cleanup wait: %s", describeAutoscaledAll(t, f, joined))
		}
		setAutoscaledAll(t, f, 3, 2, "metadata.name!=member-c")
		got := serveAutoscaledAll(t, f, autoscaledAllRunning, autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
			if !got.Status.Placement.Plan.PauseSurge {
				if _, present := allMemberOn(t, f, "member-c"); present || candidateOf(t, got, "member-c").Allocation.CurrentHome != nil {
					t.Fatalf("the pause ended before member-c was verified absent: %s", describeAutoscaledAll(t, f, got))
				}
			}
			return autoscaledAllConverged(got)
		})
		if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
			t.Fatalf("member-c is gone but growth stayed paused: %s", describeAutoscaledAll(t, f, got))
		}
	})
}

// registerAutoscaledAllMember registers an empty member cluster.
func registerAutoscaledAllMember(t *testing.T, f *backendFixture, name string) {
	t.Helper()
	if err := f.reconciler.Create(t.Context(), readyWC(name, nil)); err != nil {
		t.Fatal(err)
	}
	f.workers[name] = emptyWorker(f.reconciler.Scheme())
	f.connections.m[name] = workloadcluster.NewNeverCachingClient(f.workers[name])
}

func TestReconcileCapacityInitialPlacement(t *testing.T) {
	for _, tt := range []struct {
		name                   string
		unknown, local, static bool
	}{
		{name: "hardware proportional initial placement"},
		{name: "unknown capacity holds", unknown: true},
		{name: "local service ignores capacity configuration", local: true, unknown: true},
		{name: "static split ignores capacity configuration", static: true, unknown: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newCapacityProviderFixture(t)
			if tt.unknown {
				f.r.Capacity = nil
			}
			if tt.local {
				f.source.Spec.Placement = nil
			}
			if tt.static {
				f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
			}
			if err := f.r.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			before := f.source.DeepCopy()
			result, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.source)})
			if err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			if err := f.r.Get(t.Context(), client.ObjectKeyFromObject(f.source), got); err != nil {
				t.Fatal(err)
			}
			if tt.local {
				if diff := cmp.Diff(before, got); diff != "" {
					t.Fatalf("local changed: %s", diff)
				}
				return
			}
			if tt.unknown && !tt.static {
				if got.Status.Placement.Plan != nil {
					t.Fatal("unknown capacity committed a plan")
				}
			} else {
				if got.Status.Placement.Plan == nil {
					t.Fatalf("no plan: %+v", got.Status.Conditions)
				}
				targets := map[string]int32{}
				for _, candidate := range got.Status.Placement.Candidates {
					targets[candidate.Cluster] = candidate.Allocation.DesiredReplicas
				}
				want := map[string]int32{"member-a": 8, "member-b": 4, "member-c": 0}
				if tt.static {
					want = map[string]int32{"member-a": 4, "member-b": 4, "member-c": 4}
				}
				if diff := cmp.Diff(want, targets); diff != "" {
					t.Fatal(diff)
				}
				if !tt.static && result.RequeueAfter > providerConfig().RefreshInterval {
					t.Fatal("capacity demand refresh is unbounded")
				}
			}
			for name, worker := range f.workers {
				member := &v1beta1.InferenceService{}
				err := worker.Get(t.Context(), client.ObjectKeyFromObject(f.source), member)
				if (tt.unknown && !tt.static) || (name == "member-c" && !tt.static) {
					if !apierrors.IsNotFound(err) {
						t.Fatalf("unexpected member on %s: %v", name, err)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(*member.Spec.Engine.MinReplicas, member.Spec.Engine.MaxReplicas); diff != "" {
					t.Errorf("member %s bounds differ: %s", name, diff)
				}
				policy, err := protocol.FromDerived(member)
				if err != nil {
					t.Fatal(err)
				}
				if policy == nil || (!tt.static && policy.Demand == nil) {
					t.Fatalf("missing applied authority on %s", name)
				}
			}
		})
	}
}

func TestCapacityHoldPreservesAcceptedAllocation(t *testing.T) {
	for _, tt := range []struct {
		name       string
		hardware   bool
		wantReason string
	}{
		{name: "stale report", wantReason: "CapacityUnknown"},
		{name: "hardware waiting for stability", hardware: true, wantReason: "CapacityStabilizing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newCapacityProviderFixture(t)
			key := client.ObjectKeyFromObject(f.source)
			if _, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			before := &v1beta1.InferenceService{}
			if err := f.r.Get(t.Context(), key, before); err != nil {
				t.Fatal(err)
			}
			members := map[string]*v1beta1.InferenceService{}
			for _, name := range []string{"member-a", "member-b"} {
				member := &v1beta1.InferenceService{}
				if err := f.workers[name].Get(t.Context(), key, member); err != nil {
					t.Fatal(err)
				}
				members[name] = member
			}
			if tt.hardware {
				root := &v1beta1.AcceleratorQuota{}
				if err := f.workers["member-a"].Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
					t.Fatal(err)
				}
				root.Status.Capacity[0].Allocatable = resource.MustParse("20")
				if err := f.workers["member-a"].Update(t.Context(), root); err != nil {
					t.Fatal(err)
				}
				f.syncFleet(t)
			} else {
				f.clock.Step(providerConfig().MaxAge)
			}
			if _, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			if err := f.r.Get(t.Context(), key, got); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(before.Status.Placement.Plan, got.Status.Placement.Plan); diff != "" {
				t.Fatalf("plan changed while held: %s", diff)
			}
			allocations := func(source *v1beta1.InferenceService) map[string]*v1beta1.CandidateAllocationStatus {
				out := map[string]*v1beta1.CandidateAllocationStatus{}
				for _, candidate := range source.Status.Placement.Candidates {
					out[candidate.Cluster] = candidate.Allocation
				}
				return out
			}
			if diff := cmp.Diff(allocations(before), allocations(got)); diff != "" {
				t.Fatalf("allocation changed while held: %s", diff)
			}
			condition := got.Status.GetCondition(apis.ConditionType(v1beta1.PlacementCapacityFresh))
			if condition == nil {
				t.Fatal("capacity freshness condition missing")
			}
			if diff := cmp.Diff(tt.wantReason, condition.Reason); diff != "" {
				t.Fatal(diff)
			}
			for name, want := range members {
				member := &v1beta1.InferenceService{}
				if err := f.workers[name].Get(t.Context(), key, member); err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(want, member); diff != "" {
					t.Fatalf("member %s changed while held: %s", name, diff)
				}
			}
		})
	}
}

// TestCapacityHoldKeepsAcknowledgedPlan settles a capacity split whose members
// acknowledged the accepted plan, then holds that plan on passes that read no
// member: unknown capacity, then a plan write that fails. Every hold pass keeps
// each member's acknowledged plan behind an unknown observation, and the next
// readable pass reports the acknowledgement it observes.
func TestCapacityHoldKeepsAcknowledgedPlan(t *testing.T) {
	f := newCapacityProviderFixture(t)
	bf := &backendFixture{t: t, source: f.source, workers: f.workers, reconciler: f.r}
	floors := map[string]int32{"member-a": 8, "member-b": 4}
	settled := bf.reconcile(t)
	acknowledged := func(source *v1beta1.InferenceService) bool {
		for name := range floors {
			candidate := candidateOf(t, source, name)
			if !candidate.ObservationKnown || candidate.AppliedPlanID != source.Status.Placement.Plan.ID {
				return false
			}
		}
		return true
	}
	for pass := 0; pass < 8 && !acknowledged(settled); pass++ {
		for name, floor := range floors {
			projectAllModeMember(t, bf, name, floor)
		}
		settled = bf.reconcile(t)
	}
	if !acknowledged(settled) {
		t.Fatalf("members did not acknowledge the accepted plan: %+v", settled.Status.Placement.Candidates)
	}
	accepted := settled.Status.Placement.Plan.DeepCopy()

	assertHeld := func(t *testing.T, got *v1beta1.InferenceService, reason string) {
		t.Helper()
		if diff := cmp.Diff(reason, got.Status.GetCondition(v1beta1.PlacementConverged).Reason); diff != "" {
			t.Fatalf("hold reason (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(accepted, got.Status.Placement.Plan); diff != "" {
			t.Fatalf("%s changed the accepted plan (-want +got):\n%s", reason, diff)
		}
		for name := range floors {
			candidate := candidateOf(t, got, name)
			if diff := cmp.Diff(accepted.ID, candidate.AppliedPlanID); diff != "" {
				t.Fatalf("%s blanked the acknowledged plan on %s (-want +got):\n%s", reason, name, diff)
			}
			if candidate.ObservationKnown {
				t.Fatalf("%s reported a current observation of %s without reading it", reason, name)
			}
		}
	}

	f.clock.Step(providerConfig().MaxAge)
	assertHeld(t, bf.reconcile(t), "CapacityUnknown")

	// Fresh reports and a new demand produce a plan the store cannot write.
	for _, cluster := range f.clusters {
		root := &v1beta1.AcceleratorQuota{}
		if err := f.workers[cluster.Name].Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
			t.Fatal(err)
		}
		root.Status.Capacity[0].ObservedAt = &metav1.Time{Time: f.clock.Now()}
		if err := f.workers[cluster.Name].Update(t.Context(), root); err != nil {
			t.Fatal(err)
		}
	}
	f.syncFleet(t)
	source := &v1beta1.InferenceService{}
	if err := f.r.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	source.Spec.Placement.Split.Replicas = ptr.To[int32](14)
	source.Generation++
	if err := f.r.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	writer := f.r.Client
	f.r.Client = fakeclient.Wrap(t, writer.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
		if written, ok := obj.(*v1beta1.InferenceService); ok && written.Status.Placement != nil && written.Status.Placement.Plan != nil && written.Status.Placement.Plan.ID != accepted.ID {
			return errors.New("plan write rejected")
		}
		return c.SubResource(name).Update(ctx, obj, opts...)
	}}))
	assertHeld(t, bf.reconcile(t), "PlanNotPersisted")

	f.r.Client = writer
	readable := bf.reconcile(t)
	if readable.Status.Placement.Plan.ID == accepted.ID {
		t.Fatal("readable pass did not persist the new plan")
	}
	for name := range floors {
		candidate := candidateOf(t, readable, name)
		if !candidate.ObservationKnown || candidate.AppliedPlanID != "" {
			t.Fatalf("readable pass kept a stale acknowledgement on %s: %+v", name, candidate)
		}
	}
}

// TestSplitShrink_MembersAtTheirTarget_StartNoDecoder runs the autoscaled Split
// service on member-a, member-b and member-c with 4 engines, 2 decoders and 2
// routers each, from minimums of 12 engines and 6 decoders. The change lowers
// member-b's engine weight to 3 and the engine minimum to 11. No member starts
// an instance during the move. member-a and member-c keep a decoder minimum of
// 2 throughout, and member-b's engine target falls to 3.
func TestSplitShrink_MembersAtTheirTarget_StartNoDecoder(t *testing.T) {
	running := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 2}
	for _, tt := range []struct {
		name    string
		decoder map[string]int32
	}{
		{name: "decoders follow the engines"},
		{name: "decoder weights", decoder: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			registerAutoscaledAllMember(t, f, "member-c")
			changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
				s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(12), ptr.To(6)
				s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 4, "member-b": 4, "member-c": 4}, tt.decoder, nil)
			})
			settled := serveAutoscaledSplit(t, f, running, running, func(got *v1beta1.InferenceService) bool {
				return !got.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(got)
			})
			if settled.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(settled) {
				t.Fatalf("the service did not settle on three members: %s", describeWeightedSplit(t, f, settled))
			}
			changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
				s.Spec.Engine.MinReplicas = ptr.To(11)
				s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 4, "member-b": 3, "member-c": 4}, tt.decoder, nil)
			})
			raised := ""
			got := serveAutoscaledSplit(t, f, running, running, func(got *v1beta1.InferenceService) bool {
				for _, name := range []string{"member-a", "member-c"} {
					member, _ := allMemberOn(t, f, name)
					if decoders := memberMinimums(member)[v1beta1.DecoderComponent]; decoders != 2 && raised == "" {
						raised = describeWeightedSplit(t, f, got)
					}
				}
				return !got.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(got)
			})
			if raised != "" {
				t.Errorf("a member at its engine target got a decoder minimum other than 2 during the move: %s", raised)
			}
			for _, candidate := range got.Status.Placement.Candidates {
				if candidate.Cluster == "member-b" && candidate.Allocation.CurrentReplicas != 3 {
					t.Fatalf("member-b's engine target stayed at %d: %s", candidate.Allocation.CurrentReplicas, describeWeightedSplit(t, f, got))
				}
			}
			if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
				t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
			}
		})
	}
}

// TestSplitJoin_DecoderWeights_JoinerGetsItsEngines adds member-c to the
// autoscaled Split service with engine weights 2, 1 and 1 and decoder weights
// that favor member-c. The engines go from 6/6 to 6/3/3. member-a reaches its
// engine target at once and ends with fewer decoders, but it keeps the 4 it
// holds while member-c has no engines yet. Its running decoders therefore do
// not count as extra engines, and member-c receives its 3 engines.
func TestSplitJoin_DecoderWeights_JoinerGetsItsEngines(t *testing.T) {
	idle := map[v1beta1.ComponentType]int32{v1beta1.RouterComponent: 2}
	for _, tt := range []struct {
		name      string
		decoder   map[string]int32
		running   func(*backendFixture) func(string) map[v1beta1.ComponentType]int32
		requested map[v1beta1.ComponentType]int32
	}{
		// Every autoscaler runs and asks for 9 engines and 6 decoders.
		{name: "busy autoscalers", decoder: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 2},
			running: func(*backendFixture) func(string) map[v1beta1.ComponentType]int32 {
				return func(string) map[v1beta1.ComponentType]int32 { return autoscaledAllBusy }
			}, requested: autoscaledAllBusy},
		// Every member runs exactly its minimums.
		{name: "members run their minimums", decoder: map[string]int32{"member-a": 1, "member-b": 1, "member-c": 6},
			running: func(f *backendFixture) func(string) map[v1beta1.ComponentType]int32 {
				return func(name string) map[v1beta1.ComponentType]int32 {
					member, _ := allMemberOn(t, f, name)
					minimums := memberMinimums(member)
					return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: minimums[v1beta1.EngineComponent], v1beta1.DecoderComponent: minimums[v1beta1.DecoderComponent], v1beta1.RouterComponent: 2}
				}
			}, requested: idle},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			registerAutoscaledAllMember(t, f, "member-c")
			changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
				s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 2, "member-b": 1, "member-c": 1}, tt.decoder, nil)
			})
			var got *v1beta1.InferenceService
			for range 3 {
				got = serveSplitMembers(t, f, tt.running(f), tt.requested, func(got *v1beta1.InferenceService) bool {
					return !got.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(got)
				})
			}
			if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
				t.Fatalf("member-c never received its engines: %s", describeWeightedSplit(t, f, got))
			}
		})
	}
}

// TestSplitJoin_MembersReachTheirTargets_MoveFinishes adds member-c to the
// autoscaled Split service with engine weights 2, 1 and 1, so the engines go
// from 6/6 to 6/3/3.
//   - With the decoder minimum raised to 12 and decoder weights 1/1/4, member-a
//     and member-b run and ask for 9 engines and 9 decoders. Their decoders
//     still count against the shares the move planned, so member-c receives
//     its engines.
//   - With decoder weights 1/1/2, member-c reaches its 3 engines while
//     member-b still runs 6, and 15 engines in flight carry 10 decoders. member-c
//     takes its final 4 rather than 5 of them, so member-b's reduction does not
//     wait for a fifth decoder that member-c never starts.
func TestSplitJoin_MembersReachTheirTargets_MoveFinishes(t *testing.T) {
	busy := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 9, v1beta1.DecoderComponent: 9, v1beta1.RouterComponent: 2}
	for _, tt := range []struct {
		name     string
		decoders int
		weightC  int32
		// running returns what a member runs; busy members also ask for it.
		running func(name string, minimums map[v1beta1.ComponentType]int32) (running map[v1beta1.ComponentType]int32, busy bool)
	}{
		{name: "raised decoder minimum with busy autoscalers", decoders: 12, weightC: 4,
			running: func(name string, minimums map[v1beta1.ComponentType]int32) (map[v1beta1.ComponentType]int32, bool) {
				if name == "member-c" {
					return minimums, false
				}
				return busy, true
			}},
		{name: "member-c never starts more than 4 decoders", decoders: 8, weightC: 2,
			running: func(name string, minimums map[v1beta1.ComponentType]int32) (map[v1beta1.ComponentType]int32, bool) {
				running := maps.Clone(minimums)
				if name == "member-c" {
					running[v1beta1.DecoderComponent] = min(running[v1beta1.DecoderComponent], 4)
				}
				return running, false
			}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			registerAutoscaledAllMember(t, f, "member-c")
			changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
				s.Spec.Decoder.MinReplicas = ptr.To(tt.decoders)
				s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 2, "member-b": 1, "member-c": 1}, map[string]int32{"member-a": 1, "member-b": 1, "member-c": tt.weightC}, nil)
			})
			var got *v1beta1.InferenceService
			for range 24 {
				for _, name := range slices.Sorted(maps.Keys(f.workers)) {
					if member, ok := allMemberOn(t, f, name); ok {
						running, busy := tt.running(name, memberMinimums(member))
						var requested map[v1beta1.ComponentType]int32
						if busy {
							requested = running
						}
						runAutoscaledSplitMember(t, f, name, running, requested)
					}
				}
				routeAutoscaledAll(t, f)
				if got = f.reconcile(t); !got.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(got) {
					break
				}
			}
			if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
				t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
			}
		})
	}
}

// TestSplitShrink_InTwoSteps_MembersAtTheirTargetStartNoDecoder runs 3, 3 and
// 4 engines on member-a, member-b and member-c from minimums of 10 engines and
// 4 decoders, then lowers member-c's weight to 1 and the engine minimum to 7.
// member-b runs one engine short for the first two passes, so member-c's
// reduction lands in two steps. While member-c still holds extra engines,
// member-a and member-b get no decoder they did not hold, and member-a never
// starts one, so the move finishes.
func TestSplitShrink_InTwoSteps_MembersAtTheirTargetStartNoDecoder(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(10), ptr.To(4)
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 3, "member-b": 3, "member-c": 4}, nil, nil)
	})
	pass := func(run func(name string, minimums map[v1beta1.ComponentType]int32) map[v1beta1.ComponentType]int32) *v1beta1.InferenceService {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			if member, ok := allMemberOn(t, f, name); ok {
				runAutoscaledSplitMember(t, f, name, run(name, memberMinimums(member)), nil)
			}
		}
		routeAutoscaledAll(t, f)
		return f.reconcile(t)
	}
	done := func(source *v1beta1.InferenceService) bool {
		return !source.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(source)
	}
	var got *v1beta1.InferenceService
	for range 24 {
		if got = pass(func(_ string, minimums map[v1beta1.ComponentType]int32) map[v1beta1.ComponentType]int32 {
			minimums[v1beta1.RouterComponent] = 2
			return minimums
		}); done(got) {
			break
		}
	}
	if !done(got) {
		t.Fatalf("the service did not settle on three members: %s", describeWeightedSplit(t, f, got))
	}
	held, _ := allMemberOn(t, f, "member-a")
	heldDecoders := memberMinimums(held)[v1beta1.DecoderComponent]
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas = ptr.To(7)
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 3, "member-b": 3, "member-c": 1}, nil, nil)
	})
	for i := range 30 {
		got = pass(func(name string, minimums map[v1beta1.ComponentType]int32) map[v1beta1.ComponentType]int32 {
			running := maps.Clone(minimums)
			running[v1beta1.RouterComponent] = 2
			switch name {
			case "member-a":
				running[v1beta1.DecoderComponent] = min(running[v1beta1.DecoderComponent], heldDecoders)
			case "member-b":
				if i < 2 {
					running[v1beta1.EngineComponent]--
				}
			}
			return running
		})
		if done(got) {
			return
		}
	}
	t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
}

// TestSplitShrink_RatioChange_MembersStartNoDecoderOrRouter divides 4 routers
// 2/2 over the autoscaled Split service and raises the engine minimum from 12
// to 36, so each member runs 18 engines beside 4 decoders and 2 routers. The
// engine minimum then falls back to 12 with the decoder and router minimums
// unchanged. Each member ends with the 4 decoders and 2 routers it held, so
// OME must not ask either member for more of them while its engines fall.
func TestSplitShrink_RatioChange_MembersStartNoDecoderOrRouter(t *testing.T) {
	f := autoscaledSplitFixture(t)
	divideAutoscaledSplitRouters(t, f)
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) { s.Spec.Engine.MinReplicas = ptr.To(36) })
	got := serveSplitAtMinimums(t, f, func(int, *v1beta1.InferenceService) {})
	expectEveryMemberMinimums(t, f, got, map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 18, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2})
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) { s.Spec.Engine.MinReplicas = ptr.To(12) })
	got = serveSplitAtMinimums(t, f, func(pass int, got *v1beta1.InferenceService) {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			member, _ := allMemberOn(t, f, name)
			if minimums := memberMinimums(member); minimums[v1beta1.DecoderComponent] > 4 || minimums[v1beta1.RouterComponent] > 2 {
				t.Fatalf("pass %d: %s was asked for %d decoders and %d routers, more than the 4 and 2 it holds and keeps: %s", pass, name, minimums[v1beta1.DecoderComponent], minimums[v1beta1.RouterComponent], describeWeightedSplit(t, f, got))
			}
		}
	})
	expectEveryMemberMinimums(t, f, got, map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2})
}

// serveSplitAtMinimums runs every member at the minimums its copy holds and
// reconciles, up to 20 passes, until the move finishes and growth resumes.
// check sees the source after each pass.
func serveSplitAtMinimums(t *testing.T, f *backendFixture, check func(pass int, got *v1beta1.InferenceService)) *v1beta1.InferenceService {
	t.Helper()
	var got *v1beta1.InferenceService
	for pass := range 20 {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			if member, ok := allMemberOn(t, f, name); ok {
				runAutoscaledSplitMember(t, f, name, memberMinimums(member), nil)
			}
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
		check(pass, got)
		if !got.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(got) {
			break
		}
	}
	return got
}

// expectEveryMemberMinimums fails the test unless the move finished and every
// member's copy holds want.
func expectEveryMemberMinimums(t *testing.T, f *backendFixture, got *v1beta1.InferenceService, want map[v1beta1.ComponentType]int32) {
	t.Helper()
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
	}
	for _, name := range slices.Sorted(maps.Keys(f.workers)) {
		member, ok := allMemberOn(t, f, name)
		if !ok || !maps.Equal(memberMinimums(member), want) {
			t.Fatalf("%s does not hold %v: %s", name, want, describeWeightedSplit(t, f, got))
		}
	}
}

// ratioEventFixture is an engine-only ratio-form Split service over member-a
// and member-b with the given engine bounds and ratios, and a recorder.
func ratioEventFixture(t *testing.T, minimum, maximum int, ratios map[string]*v1beta1.ReplicaRatio) (*backendFixture, *record.FakeRecorder) {
	t.Helper()
	f := singleFixture(t, false)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	f.source.Spec.Placement.Split = nil
	f.source.Spec.Placement.ClusterAffinity = engineRatios(ratios)
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(minimum), maximum
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	recorder := record.NewFakeRecorder(64)
	f.reconciler.Recorder = recorder
	return f, recorder
}

// TestSplitCeilingRaisedEventOncePerPlan divides 8 engines by min ratios 3 and
// 1, giving member-a 6 and member-b 2, and the maximum of 8 by max ratios 1 and
// 3, giving 2 and 6. member-a's maximum is raised to its 6, so the members'
// maximums add up to 12. The warning appears once for that plan, and once more
// when a new maximum of 9 makes a new plan (6 and 7, adding up to 13).
func TestSplitCeilingRaisedEventOncePerPlan(t *testing.T) {
	f, recorder := ratioEventFixture(t, 8, 8, map[string]*v1beta1.ReplicaRatio{"member-a": ratio(3, 1), "member-b": ratio(1, 3)})
	f.reconcile(t)
	f.reconcile(t)
	want := []string{"Warning SplitCeilingRaised engine maxReplicas on cluster member-a raised from 2 to its minReplicas 6; the members' maxReplicas add up to 12, 4 more than the service's maxReplicas 8"}
	if diff := cmp.Diff(want, recordedEvents(recorder)); diff != "" {
		t.Fatalf("events (-want +got):\n%s", diff)
	}

	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) { s.Spec.Engine.MaxReplicas = 9 })
	f.reconcile(t)
	f.reconcile(t)
	want = []string{"Warning SplitCeilingRaised engine maxReplicas on cluster member-a raised from 2 to its minReplicas 6; the members' maxReplicas add up to 13, 4 more than the service's maxReplicas 9"}
	if diff := cmp.Diff(want, recordedEvents(recorder)); diff != "" {
		t.Fatalf("events after the new maximum (-want +got):\n%s", diff)
	}
}

// expectNoSplitCeilingWarning reconciles the service twice and fails when no
// plan was accepted or any event was recorded.
func expectNoSplitCeilingWarning(t *testing.T, f *backendFixture, recorder *record.FakeRecorder) {
	t.Helper()
	got := f.reconcile(t)
	f.reconcile(t)
	if got.Status.Placement == nil || got.Status.Placement.Plan == nil {
		t.Fatalf("no plan was accepted: %+v", got.Status.Conditions)
	}
	if events := recordedEvents(recorder); len(events) > 0 {
		t.Fatalf("unexpected events: %q", events)
	}
}

// TestSplitCeilingRaisedEventNotRaised divides 12 to 40 engines by ratios
// {2, 3} and {1, 1}: members get 8 to 30 and 4 to 10, and no maximum is raised.
func TestSplitCeilingRaisedEventNotRaised(t *testing.T) {
	f, recorder := ratioEventFixture(t, 12, 40, map[string]*v1beta1.ReplicaRatio{"member-a": ratio(2, 3), "member-b": ratio(1, 1)})
	expectNoSplitCeilingWarning(t, f, recorder)
}

// TestSplitCeilingRaisedEventOmittedMax divides 8 engines by ratios {min 3}
// and {}: an omitted min or max counts as 1, so the min ratios are 3 and 1
// (6 and 2 engines) and the max ratios are 1 and 1 (4 and 4). member-a's
// maximum of 4 is raised to its minimum of 6.
func TestSplitCeilingRaisedEventOmittedMax(t *testing.T) {
	f, recorder := ratioEventFixture(t, 8, 8, map[string]*v1beta1.ReplicaRatio{"member-a": {Min: ptr.To[int32](3)}, "member-b": {}})
	f.reconcile(t)
	f.reconcile(t)
	want := []string{"Warning SplitCeilingRaised engine maxReplicas on cluster member-a raised from 4 to its minReplicas 6; the members' maxReplicas add up to 10, 2 more than the service's maxReplicas 8"}
	if diff := cmp.Diff(want, recordedEvents(recorder)); diff != "" {
		t.Fatalf("events (-want +got):\n%s", diff)
	}
}

// TestSplitCeilingRaisedEventNoMaximumDeclared divides 8 engines by min ratios
// 3 and 1 (6 and 2) for a service that declares no maxReplicas: each member's
// maximum is its minimum and nothing is raised, so no warning is recorded.
func TestSplitCeilingRaisedEventNoMaximumDeclared(t *testing.T) {
	f, recorder := ratioEventFixture(t, 8, 0, map[string]*v1beta1.ReplicaRatio{"member-a": ratio(3, 1), "member-b": ratio(1, 3)})
	expectNoSplitCeilingWarning(t, f, recorder)
}

// twoRoutersEach gives every member two routers. Split divides the router
// minimum across the members, so the minimum is two times their count.
func twoRoutersEach(s *v1beta1.InferenceService, members int) {
	s.Spec.Router.MinReplicas = ptr.To(2 * members)
}

// TestSplitJoinEndsThePauseOnceTheMemberServes adds member-c to the autoscaled
// Split service while the autoscalers on member-a and member-b keep more
// replicas than their shares. The pause stays on while member-c serves
// nothing, and ends once it serves its share.
func TestSplitJoinEndsThePauseOnceTheMemberServes(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(18), ptr.To(12)
		s.Spec.Placement.ClusterAffinity = testAffinity("")
		twoRoutersEach(s, 3)
	})
	running := func(ready bool) func(string) map[v1beta1.ComponentType]int32 {
		return func(name string) map[v1beta1.ComponentType]int32 {
			if name == "member-c" && !ready {
				return map[v1beta1.ComponentType]int32{}
			}
			return autoscaledAllBusy
		}
	}
	held := serveSplitMembers(t, f, running(false), autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
		if !got.Status.Placement.Plan.PauseSurge {
			t.Fatalf("the pause ended while member-c serves nothing: %s", describeAutoscaledAll(t, f, got))
		}
		return false
	})
	if autoscaledAllConverged(held) {
		t.Fatalf("the join converged while member-c serves nothing: %s", describeAutoscaledAll(t, f, held))
	}
	got := serveSplitMembers(t, f, running(true), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-c serves its share but growth stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
	if a := candidateOf(t, got, "member-c").Allocation; a.CurrentReplicas != 6 || a.DesiredReplicas != 6 {
		t.Fatalf("member-c did not take its share: %+v", a)
	}
}

// TestSplitJoinWaitsForARecoveredMemberOnOldBounds adds member-c and raises
// the decoder minimum while member-a is not eligible, so its decoder share
// rises from 4 to 6 while its spec keeps 4. Once member-a is eligible again
// with 4 ready decoders, the pause stays on.
func TestSplitJoinWaitsForARecoveredMemberOnOldBounds(t *testing.T) {
	f := autoscaledSplitFixture(t)
	setClusterReady(t, f, "member-a", false)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(18), ptr.To(18)
		s.Spec.Placement.ClusterAffinity = testAffinity("")
		twoRoutersEach(s, 3)
	})
	running := func(name string) map[v1beta1.ComponentType]int32 {
		if name == "member-a" {
			return autoscaledAllRunning
		}
		return autoscaledAllBusy
	}
	held := serveSplitMembers(t, f, running, autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	if !held.Status.Placement.Plan.PauseSurge {
		t.Fatalf("growth resumed while member-a was not eligible: %s", describeAutoscaledAll(t, f, held))
	}
	observed := f.reconciler.observeSplitMembers(t.Context(), held, []string{"member-b", "member-c"})
	if old := observed["member-a"]; old.MemberState.Eligible || old.Member == nil || memberMinimums(old.Member)[v1beta1.DecoderComponent] != 4 || old.ComponentReady[v1beta1.DecoderComponent] != 4 {
		t.Fatalf("member-a is not an ineligible member on its old bounds: state=%+v ready=%v", old.MemberState, old.ComponentReady)
	}
	setClusterReady(t, f, "member-a", true)
	if got := f.reconcile(t); !got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the pause ended while member-a serves 4 decoders against its new share of 6: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitJoinEndsAtTheJoinersExactShare adds member-c while the autoscalers
// on member-a and member-b keep 9 engines and 6 decoders. member-c serves
// exactly its share of 6 engines and 4 decoders, and the pause ends.
func TestSplitJoinEndsAtTheJoinersExactShare(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(18), ptr.To(12)
		s.Spec.Placement.ClusterAffinity = testAffinity("")
		twoRoutersEach(s, 3)
	})
	running := func(name string) map[v1beta1.ComponentType]int32 {
		if name == "member-c" {
			return autoscaledAllRunning
		}
		return autoscaledAllBusy
	}
	got := serveSplitMembers(t, f, running, autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-c serves exactly its share but growth stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitJoinFundedByFallingSharesEndsThePause adds member-c without a new
// minimum, so the engine shares of member-a and member-b fall from 6 to 4.
// member-c needs 3 decoders while the move runs and keeps 2 after it, and the
// pause ends once it serves 4 engines and 3 decoders.
func TestSplitJoinFundedByFallingSharesEndsThePause(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Placement.ClusterAffinity = testAffinity("")
		twoRoutersEach(s, 3)
	})
	running := func(ready bool) func(string) map[v1beta1.ComponentType]int32 {
		return func(name string) map[v1beta1.ComponentType]int32 {
			switch {
			case name != "member-c":
				return autoscaledAllBusy
			case !ready:
				return map[v1beta1.ComponentType]int32{}
			}
			return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 2}
		}
	}
	held := serveSplitMembers(t, f, running(false), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	if !held.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the pause ended while member-c serves nothing: %s", describeAutoscaledAll(t, f, held))
	}
	got := serveSplitMembers(t, f, running(true), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-c serves its share but growth stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
	for _, candidate := range got.Status.Placement.Candidates {
		if a := candidate.Allocation; a.CurrentReplicas != 4 || a.DesiredReplicas != 4 {
			t.Fatalf("%s did not take an engine share of 4: %+v", candidate.Cluster, a)
		}
	}
	if member, _ := allMemberOn(t, f, "member-c"); *member.Spec.Decoder.MinReplicas != 2 {
		t.Fatalf("member-c kept a decoder minimum of %d after the move, not 2", *member.Spec.Decoder.MinReplicas)
	}
}

// TestSplitJoinWaitsForEveryRaisedDecoder adds member-c and raises the decoder
// minimum to 18, so the decoder share of every member is 6. The pause stays
// on while member-c serves 5 decoders, and ends at 6.
func TestSplitJoinWaitsForEveryRaisedDecoder(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(18), ptr.To(18)
		s.Spec.Placement.ClusterAffinity = testAffinity("")
		twoRoutersEach(s, 3)
	})
	running := func(decoders int32) func(string) map[v1beta1.ComponentType]int32 {
		return func(name string) map[v1beta1.ComponentType]int32 {
			if name == "member-c" {
				return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: decoders, v1beta1.RouterComponent: 2}
			}
			return autoscaledAllBusy
		}
	}
	held := serveSplitMembers(t, f, running(5), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	if !held.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the pause ended while member-c serves 5 decoders against a share of 6: %s", describeAutoscaledAll(t, f, held))
	}
	got := serveSplitMembers(t, f, running(6), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-c serves 6 decoders but growth stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitLeave_DecoderWeightsDuringAJoin_JoinerGetsItsEngines replaces
// member-b with member-c on the autoscaled Split service in one change, with
// decoder weights 1 and 2 on member-a and member-c. member-b no longer matches,
// so it has no decoder weight and its share falls to the one decoder every
// member with engines is guaranteed. Its running decoders are counted against
// the 4 its copy holds instead, so they do not count as 24 or more engines.
// member-c receives its 6 engines and member-b drains. With busy autoscalers the
// pause then waits for them to come down, because a member left.
func TestSplitLeave_DecoderWeightsDuringAJoin_JoinerGetsItsEngines(t *testing.T) {
	for _, tt := range []struct {
		name      string
		running   func(*backendFixture) func(string) map[v1beta1.ComponentType]int32
		requested map[v1beta1.ComponentType]int32
		converges bool
	}{
		{name: "members run their minimums", running: func(f *backendFixture) func(string) map[v1beta1.ComponentType]int32 {
			return func(name string) map[v1beta1.ComponentType]int32 {
				member, _ := allMemberOn(t, f, name)
				minimums := memberMinimums(member)
				return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: minimums[v1beta1.EngineComponent], v1beta1.DecoderComponent: minimums[v1beta1.DecoderComponent], v1beta1.RouterComponent: 2}
			}
		}, requested: map[v1beta1.ComponentType]int32{v1beta1.RouterComponent: 2}, converges: true},
		{name: "busy autoscalers", running: func(*backendFixture) func(string) map[v1beta1.ComponentType]int32 {
			return func(string) map[v1beta1.ComponentType]int32 { return autoscaledAllBusy }
		}, requested: autoscaledAllBusy},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			registerAutoscaledAllMember(t, f, "member-c")
			changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
				s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 1, "member-c": 1}, map[string]int32{"member-a": 1, "member-c": 2}, nil)
			})
			var got *v1beta1.InferenceService
			for range 3 {
				got = serveSplitMembers(t, f, tt.running(f), tt.requested, func(got *v1beta1.InferenceService) bool {
					return !got.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(got)
				})
			}
			for _, candidate := range got.Status.Placement.Candidates {
				want := map[string]int32{"member-a": 6, "member-b": 0, "member-c": 6}[candidate.Cluster]
				if candidate.Allocation.CurrentReplicas != want {
					t.Fatalf("%s ended with an engine target of %d, want %d: %s", candidate.Cluster, candidate.Allocation.CurrentReplicas, want, describeWeightedSplit(t, f, got))
				}
			}
			if tt.converges && (got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got)) {
				t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
			}
		})
	}
}

// TestSplitLeave_TwoMembersLeaveUnderLoad_MoveFinishes runs member-a, member-b
// and member-c with decoder weights 3, 1 and 1, then keeps only member-a while
// every autoscaler is busy. member-c's copy holds 1 decoder while its share
// that follows the engines is 2, so its running decoders are counted against 2,
// as before, and the move finishes.
func TestSplitLeave_TwoMembersLeaveUnderLoad_MoveFinishes(t *testing.T) {
	f := autoscaledSplitFixture(t)
	minimums := func(name string) map[v1beta1.ComponentType]int32 {
		member, _ := allMemberOn(t, f, name)
		return memberMinimums(member)
	}
	busy := func(name string) map[v1beta1.ComponentType]int32 {
		running := minimums(name)
		for component, count := range autoscaledAllBusy {
			running[component] = max(running[component], count)
		}
		return running
	}
	done := func(source *v1beta1.InferenceService) bool {
		return !source.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(source)
	}
	terms := func(engine, decoder map[string]int32) {
		changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
			s.Spec.Placement.ClusterAffinity = perMemberTerms(engine, decoder, nil)
		})
	}
	terms(map[string]int32{"member-a": 1, "member-b": 1}, map[string]int32{"member-a": 3, "member-b": 1})
	serveSplitMembers(t, f, minimums, nil, done)
	registerAutoscaledAllMember(t, f, "member-c")
	terms(map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1}, map[string]int32{"member-a": 3, "member-b": 1, "member-c": 1})
	serveSplitMembers(t, f, minimums, nil, done)
	terms(map[string]int32{"member-a": 1}, map[string]int32{"member-a": 3})
	var got *v1beta1.InferenceService
	for range 3 {
		got = serveSplitMembers(t, f, busy, autoscaledAllBusy, done)
	}
	if !done(got) {
		t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
	}
}

// TestSplitRaisedOrMovedSharesEndThePause changes an autoscaled Split service
// whose members all stay while each autoscaler keeps more engines than the new
// share. Each change raises or moves the shares, and the pause ends once every
// member serves its new share. At 16 engines per member for the raise, and 12
// for the weights, the replicas in use fill the move's surge allowance.
func TestSplitRaisedOrMovedSharesEndThePause(t *testing.T) {
	raise := func(s *v1beta1.InferenceService) { s.Spec.Engine.MinReplicas = ptr.To(16) }
	move := func(s *v1beta1.InferenceService) {
		s.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 2, "member-b": 1})
	}
	running := func(engines int32) map[v1beta1.ComponentType]int32 {
		return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: engines, v1beta1.DecoderComponent: 6, v1beta1.RouterComponent: 2}
	}
	engineCap := &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](18)}}
	for _, tt := range []struct {
		name   string
		split  *v1beta1.SplitSpec
		change func(*v1beta1.InferenceService)
		busy   map[v1beta1.ComponentType]int32
		shares map[string]int32
	}{
		{name: "raised engine minimum", change: raise, busy: autoscaledAllBusy, shares: map[string]int32{"member-a": 8, "member-b": 8}},
		{name: "raised engine minimum under an engine cap in split.maxPerCluster", split: engineCap, change: raise, busy: autoscaledAllBusy, shares: map[string]int32{"member-a": 8, "member-b": 8}},
		{name: "raised engine minimum with 16 engines per member", change: raise, busy: running(16), shares: map[string]int32{"member-a": 8, "member-b": 8}},
		{name: "raised split replicas", change: func(s *v1beta1.InferenceService) { s.Spec.Placement.Split.Replicas = ptr.To[int32](16) }, busy: autoscaledAllBusy, shares: map[string]int32{"member-a": 8, "member-b": 8}},
		{name: "moved weights", change: move, busy: autoscaledAllBusy, shares: map[string]int32{"member-a": 8, "member-b": 4}},
		{name: "moved weights with 12 engines per member", change: move, busy: running(12), shares: map[string]int32{"member-a": 8, "member-b": 4}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			if tt.split != nil {
				f = autoscaledSplitFixtureWith(t, tt.split)
			}
			changeAutoscaledSplit(t, f, tt.change)
			paused := false
			got := serveAutoscaledSplit(t, f, tt.busy, tt.busy, func(got *v1beta1.InferenceService) bool {
				paused = paused || got.Status.Placement.Plan.PauseSurge
				return autoscaledAllConverged(got)
			})
			if !paused {
				t.Fatalf("the change did not pause member growth: %s", describeAutoscaledAll(t, f, got))
			}
			if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
				t.Fatalf("member growth stayed paused: %s", describeAutoscaledAll(t, f, got))
			}
			for _, candidate := range got.Status.Placement.Candidates {
				want := tt.shares[candidate.Cluster]
				if a := candidate.Allocation; a.OriginalReplicas != want || a.CurrentReplicas != want || a.DesiredReplicas != want {
					t.Fatalf("%s did not keep its share of %d: %+v", candidate.Cluster, want, a)
				}
				member, _ := allMemberOn(t, f, candidate.Cluster)
				if policy, err := protocol.FromDerived(member); err != nil || policy == nil || policy.PauseSurge {
					t.Fatalf("%s still defers autoscaler growth: %+v (%v)", candidate.Cluster, policy, err)
				}
			}
		})
	}
}

// TestSplitUndoneRaiseEndsThePause raises the engine minimum of the autoscaled
// Split service and sets it back before the members apply it. Each share ends
// where it began while the autoscalers keep more replicas, and the pause ends.
func TestSplitUndoneRaiseEndsThePause(t *testing.T) {
	f := autoscaledSplitFixture(t)
	setAutoscaledAll(t, f, 16, 8, "")
	if raised := f.reconcile(t); !raised.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the raise did not pause member growth: %s", describeAutoscaledAll(t, f, raised))
	}
	setAutoscaledAll(t, f, 12, 8, "")
	got := serveAutoscaledSplit(t, f, autoscaledAllBusy, autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member growth stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
	for _, candidate := range got.Status.Placement.Candidates {
		if a := candidate.Allocation; a.OriginalReplicas != 6 || a.CurrentReplicas != 6 || a.DesiredReplicas != 6 {
			t.Fatalf("%s did not return to its share of 6: %+v", candidate.Cluster, a)
		}
	}
}

// TestSplitRaisedShareWaitsForNewReplicas raises the engine minimum from 12 to
// 16, so each share grows from 6 to 8. member-a's autoscaler already keeps 9
// engines, while member-b runs 6 until its two new engines serve. The pause
// holds until then and ends after it, with member-a still above its share.
func TestSplitRaisedShareWaitsForNewReplicas(t *testing.T) {
	f := autoscaledSplitFixture(t)
	setAutoscaledAll(t, f, 16, 8, "")
	serve := func(passes int, memberB map[v1beta1.ComponentType]int32) *v1beta1.InferenceService {
		var got *v1beta1.InferenceService
		for range passes {
			runAutoscaledSplitMember(t, f, "member-a", autoscaledAllBusy, autoscaledAllBusy)
			member, _ := allMemberOn(t, f, "member-b")
			runAutoscaledSplitMember(t, f, "member-b", memberB, memberMinimums(member))
			routeAutoscaledAll(t, f)
			got = f.reconcile(t)
		}
		return got
	}
	held := serve(4, autoscaledAllRunning)
	if condition := held.Status.GetCondition(v1beta1.PlacementConverged); !held.Status.Placement.Plan.PauseSurge || condition == nil || condition.Reason != "AwaitingMemberCleanup" {
		t.Fatalf("the move did not finish and wait for member-b's new engines: %s", describeAutoscaledAll(t, f, held))
	}
	got := serve(6, map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 8, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2})
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("the served engines did not end the pause: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitPauseWaitsForAStaleDecoderMinimum starts at weights 2:1 with 6
// engines and 30 decoders. While member-a is not eligible, the owner sets 8
// engines, 48 decoders and equal weights. member-a keeps 4 engines, but its
// decoder share rises from 20 to 24, and OME cannot place it, so its spec keeps
// 20. Once it is eligible again with 20 ready decoders, the pause holds until it
// serves 24.
func TestSplitPauseWaitsForAStaleDecoderMinimum(t *testing.T) {
	f := singleFixture(t, true)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	f.source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 2, "member-b": 1})
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(6), 36
	f.source.Spec.Decoder.MinReplicas, f.source.Spec.Decoder.MaxReplicas = ptr.To(30), 180
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	var got *v1beta1.InferenceService
	for range 8 {
		for _, name := range []string{"member-a", "member-b"} {
			member, present := allMemberOn(t, f, name)
			if !present {
				t.Fatalf("%s lost its member", name)
			}
			counts := memberMinimums(member)
			runAutoscaledSplitMember(t, f, name, counts, counts)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
	}
	if !autoscaledAllConverged(got) || got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on its first shares: %s", describeAutoscaledAll(t, f, got))
	}
	setClusterReady(t, f, "member-a", false)
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(8), ptr.To(48)
		s.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 1, "member-b": 1})
	})
	serve := func(passes int, decodersA int32) {
		for range passes {
			// member-a asks for 6 engines and 30 decoders; member-b runs its new share.
			runAutoscaledSplitMember(t, f, "member-a",
				map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: decodersA},
				map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 30})
			runAutoscaledSplitMember(t, f, "member-b",
				map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 24},
				map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 24})
			routeAutoscaledAll(t, f)
			got = f.reconcile(t)
		}
	}
	serve(10, 20)
	if !got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the pause ended while member-a was not eligible: %s", describeAutoscaledAll(t, f, got))
	}
	setClusterReady(t, f, "member-a", true)
	member, _ := allMemberOn(t, f, "member-a")
	if memberMinimums(member)[v1beta1.DecoderComponent] != 20 {
		t.Fatalf("member-a's spec does not keep its old decoder minimum: %v", memberMinimums(member))
	}
	serve(1, 20)
	if !got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the pause ended while member-a served 20 of its 24 decoders: %s", describeAutoscaledAll(t, f, got))
	}
	serve(6, 24)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("the pause did not end once member-a served its decoder share: %s", describeAutoscaledAll(t, f, got))
	}
}

// setClusterReady marks a member cluster ready, or clears its conditions so
// placement treats it as not eligible.
func setClusterReady(t *testing.T, f *backendFixture, name string, ready bool) {
	t.Helper()
	cluster := &v1beta1.WorkloadCluster{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKey{Name: name}, cluster); err != nil {
		t.Fatal(err)
	}
	cluster.Status.Conditions = nil
	if ready {
		cluster.Status.Conditions = []metav1.Condition{{Type: v1beta1.WorkloadClusterReady, Status: metav1.ConditionTrue, Reason: "Reachable", LastTransitionTime: metav1.Now()}}
	}
	if err := f.reconciler.Update(t.Context(), cluster); err != nil {
		t.Fatal(err)
	}
}

// TestSplitSharesInPlaceNeedAPrimaryCap: a share change stays in place only
// under a cap on the primary component. A source that declares neither an
// engine nor a decoder has no primary, so it has no such cap.
func TestSplitSharesInPlaceNeedAPrimaryCap(t *testing.T) {
	source := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{
			Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSplit,
			Split: &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Default: ptr.To[int32](18)}},
		}},
		Status: v1beta1.InferenceServiceStatus{Placement: &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{}}},
	}
	if splitSharesChangedInPlace(source, nil) {
		t.Fatal("a source without a primary component changed its shares in place")
	}
}

// TestSplitRatioChange_FallingMemberCannotStartDecoders_MoveFinishes runs the
// autoscaled Split service with engine weights 6/6 and decoder weights 6/2, so
// member-b runs 6 engines with 2 decoders. The change raises the minimums to 15
// engines and 10 decoders, with engine weights 12/3 and decoder weights 8/2.
// Each decoder weight is now 2/3 of its engine weight, so the decoders follow
// the engine shares. member-a's engine target rises from 6 to 12, member-b's
// falls from 6 to 3, and member-b's decoder share stays 2. While the move runs,
// OME asks member-b for 4 decoders, but member-b cannot start more than its 2,
// for example because its accelerator quota is full. member-a's 6 new engines
// stay not ready for the first 6 passes, and member-b must keep its 6 engines
// until member-a serves all 12. The engines member-b has no decoders for count
// for nothing, and the move must still finish.
func TestSplitRatioChange_FallingMemberCannotStartDecoders_MoveFinishes(t *testing.T) {
	const newEnginesReadyAt = 6
	f := autoscaledSplitFixture(t)
	runMinimums := func(minimums map[v1beta1.ComponentType]int32) map[v1beta1.ComponentType]int32 {
		running := maps.Clone(minimums)
		running[v1beta1.RouterComponent] = 2
		return running
	}
	done := func(source *v1beta1.InferenceService) bool {
		return !source.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(source)
	}
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 6, "member-b": 6}, map[string]int32{"member-a": 6, "member-b": 2}, nil)
	})
	var got *v1beta1.InferenceService
	for range 24 {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			if member, ok := allMemberOn(t, f, name); ok {
				runAutoscaledSplitMember(t, f, name, runMinimums(memberMinimums(member)), nil)
			}
		}
		routeAutoscaledAll(t, f)
		if got = f.reconcile(t); done(got) {
			break
		}
	}
	if !done(got) {
		t.Fatalf("the service did not settle on decoder weights 6/2: %s", describeWeightedSplit(t, f, got))
	}
	before, _ := allMemberOn(t, f, "member-b")
	decodersB := memberMinimums(before)[v1beta1.DecoderComponent]
	if decodersB != 2 {
		t.Fatalf("member-b runs %d decoders, want 2: %s", decodersB, describeWeightedSplit(t, f, got))
	}
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(15), ptr.To(10)
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 12, "member-b": 3}, map[string]int32{"member-a": 8, "member-b": 2}, nil)
	})
	for pass := range 40 {
		var readyA int32
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			member, ok := allMemberOn(t, f, name)
			if !ok {
				continue
			}
			running := runMinimums(memberMinimums(member))
			if name == "member-b" {
				running[v1beta1.DecoderComponent] = min(running[v1beta1.DecoderComponent], decodersB)
			}
			ready := maps.Clone(running)
			if name == "member-a" {
				if pass < newEnginesReadyAt {
					ready[v1beta1.EngineComponent] = min(ready[v1beta1.EngineComponent], 6)
				}
				readyA = ready[v1beta1.EngineComponent]
			}
			runSplitMemberWithAnUpdate(t, f, name, running, ready, 0)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
		if engines := candidateOf(t, got, "member-b").Allocation.CurrentReplicas; readyA < 12 && engines < 6 {
			t.Fatalf("pass %d: member-b fell to %d engines while member-a served %d of its 12: %s", pass, engines, readyA, describeWeightedSplit(t, f, got))
		}
		if done(got) {
			break
		}
	}
	if !done(got) {
		t.Fatalf("the move did not finish: %s", describeWeightedSplit(t, f, got))
	}
	for _, candidate := range got.Status.Placement.Candidates {
		want := map[string]int32{"member-a": 12, "member-b": 3}[candidate.Cluster]
		if a := candidate.Allocation; a.CurrentReplicas != want || a.DesiredReplicas != want {
			t.Fatalf("%s did not end at its engine target of %d: %s", candidate.Cluster, want, describeWeightedSplit(t, f, got))
		}
	}
}

// TestSplitRatioChange_EngineMidUpdate_ShrinkingMemberWaitsForReplacements runs
// the autoscaled Split service with 6 engines on each member. One of member-b's
// engines has an update in progress: its old copy serves, but OME does not
// count an engine with an update in progress as ready. member-b keeps that
// engine whatever its engine count, so a lower count removes a ready engine.
// The change raises the engine minimum to 13 with engine weights 10/3, so
// member-a's target rises to 10 and member-b's falls to 3. member-a's 4 new
// engines stay not ready for the first 8 passes. member-b must keep its 6
// engines, and the move must not finish, until member-a serves all 10. Then
// member-b drops to 3 while the update still runs, and the move finishes once
// the update ends.
func TestSplitRatioChange_EngineMidUpdate_ShrinkingMemberWaitsForReplacements(t *testing.T) {
	const newEnginesReadyAt, updateEndsAt = 8, 16
	f := autoscaledSplitFixture(t)
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas = ptr.To(13)
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 10, "member-b": 3}, nil, nil)
	})
	engines := func(source *v1beta1.InferenceService, name string) int32 {
		for _, candidate := range source.Status.Placement.Candidates {
			if candidate.Cluster == name {
				return candidate.Allocation.CurrentReplicas
			}
		}
		return 0
	}
	done := func(source *v1beta1.InferenceService) bool {
		return !source.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(source)
	}
	var got *v1beta1.InferenceService
	for pass := range 40 {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			member, ok := allMemberOn(t, f, name)
			if !ok {
				continue
			}
			running := memberMinimums(member)
			running[v1beta1.RouterComponent] = 2
			ready := maps.Clone(running)
			var updating int32
			switch {
			case name == "member-a" && pass < newEnginesReadyAt:
				ready[v1beta1.EngineComponent] = min(ready[v1beta1.EngineComponent], 6)
			case name == "member-b" && pass < updateEndsAt:
				updating = 1
			}
			runSplitMemberWithAnUpdate(t, f, name, running, ready, updating)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
		switch {
		case pass < newEnginesReadyAt && (engines(got, "member-b") < 6 || autoscaledAllConverged(got)):
			t.Fatalf("pass %d: member-b gave up engines, or the move finished, before member-a's new engines were ready: %s", pass, describeWeightedSplit(t, f, got))
		case pass == updateEndsAt-1 && engines(got, "member-b") != 3:
			t.Fatalf("member-a serves all 10 engines, but member-b did not reach its target of 3 while its update runs: %s", describeWeightedSplit(t, f, got))
		case pass >= updateEndsAt && done(got):
			if a, b := engines(got, "member-a"), engines(got, "member-b"); a != 10 || b != 3 {
				t.Fatalf("the move finished with member-a at %d and member-b at %d engines, want 10 and 3: %s", a, b, describeWeightedSplit(t, f, got))
			}
			return
		}
	}
	t.Fatalf("the move did not finish after the update ended: %s", describeWeightedSplit(t, f, got))
}

// TestSplitRatioChange_MemberWithRoutersDown_ShrinkingMemberKeepsEngines runs
// the autoscaled Split service with 6 engines on each of three members. The
// change raises the engine minimum from 18 to 19 with engine weights 10/3/6.
// member-a grows from 6 to 10, member-b falls from 6 to 3, and member-c keeps
// 6. One of member-b's engines has an update in progress. Its old copy serves,
// but OME does not count it as ready, and member-b keeps it at any engine
// count. member-c's routers are down for the first 10 passes, so member-c
// serves nothing. member-a's 4 new engines are ready at once, but member-b must
// keep its 6 engines while member-c serves nothing. The move finishes once
// member-c's routers are back and member-b's update ends.
func TestSplitRatioChange_MemberWithRoutersDown_ShrinkingMemberKeepsEngines(t *testing.T) {
	const routersBackAt, updateEndsAt = 10, 14
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(18), ptr.To(12)
		s.Spec.Placement.ClusterAffinity = testAffinity("")
		twoRoutersEach(s, 3)
	})
	if got := serveAutoscaledSplit(t, f, autoscaledAllRunning, autoscaledAllRunning, autoscaledAllConverged); !autoscaledAllConverged(got) {
		t.Fatalf("three members did not settle: %s", describeWeightedSplit(t, f, got))
	}
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas = ptr.To(19)
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 10, "member-b": 3, "member-c": 6}, nil, nil)
	})
	done := func(source *v1beta1.InferenceService) bool {
		return !source.Status.Placement.Plan.PauseSurge && autoscaledAllConverged(source)
	}
	var got *v1beta1.InferenceService
	for pass := range 40 {
		for _, name := range slices.Sorted(maps.Keys(f.workers)) {
			member, ok := allMemberOn(t, f, name)
			if !ok {
				continue
			}
			running := memberMinimums(member)
			running[v1beta1.RouterComponent] = 2
			ready := maps.Clone(running)
			var updating int32
			switch {
			case name == "member-b" && pass < updateEndsAt:
				updating = 1
			case name == "member-c" && pass < routersBackAt:
				ready[v1beta1.RouterComponent] = 0
			}
			runSplitMemberWithAnUpdate(t, f, name, running, ready, updating)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
		if engines := candidateOf(t, got, "member-b").Allocation.CurrentReplicas; pass < routersBackAt && engines < 6 {
			t.Fatalf("pass %d: member-b fell to %d engines while member-c served nothing: %s", pass, engines, describeWeightedSplit(t, f, got))
		}
		if pass >= updateEndsAt && done(got) {
			for _, candidate := range got.Status.Placement.Candidates {
				want := map[string]int32{"member-a": 10, "member-b": 3, "member-c": 6}[candidate.Cluster]
				if a := candidate.Allocation; a.CurrentReplicas != want || a.DesiredReplicas != want {
					t.Fatalf("%s did not end at its engine target of %d: %s", candidate.Cluster, want, describeWeightedSplit(t, f, got))
				}
			}
			return
		}
	}
	t.Fatalf("the move did not finish after member-c's routers came back and member-b's update ended: %s", describeWeightedSplit(t, f, got))
}

// runSplitMemberWithAnUpdate is runAutoscaledSplitMember for a member whose
// components run running[c] instances, of which the first ready[c] are ready.
// The first updating of its ready engines have an update in progress.
func runSplitMemberWithAnUpdate(t *testing.T, f *backendFixture, name string, running, ready map[v1beta1.ComponentType]int32, updating int32) {
	t.Helper()
	worker := f.workers[name]
	member, _ := allMemberOn(t, f, name)
	policy, err := protocol.FromDerived(member)
	if err != nil || policy == nil {
		t.Fatalf("%s has no member execution policy: %v", name, err)
	}
	minimums := memberMinimums(member)
	for _, component := range declaredComponents(f.source) {
		var inUpdate int32
		if component == v1beta1.EngineComponent {
			inUpdate = updating
		}
		ir := sizeComponentWithAnUpdate(t, worker, member, component, running[component], ready[component], inUpdate)
		ir.Generation++
		ir.Spec.Replicas, ir.Spec.PlacementExecution, ir.Spec.PlacementReplicaLimit = ptr.To(minimums[component]), policy.DeepCopy(), nil
		if policy.PauseSurge {
			ir.Spec.PlacementReplicaLimit = ptr.To(minimums[component])
		}
		if ir.Annotations == nil {
			ir.Annotations = map[string]string{}
		}
		ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = strconv.FormatInt(member.Generation, 10)
		ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
		if err := worker.Update(t.Context(), ir); err != nil {
			t.Fatal(err)
		}
	}
	member.Status.URL = &apis.URL{Scheme: "https", Host: name + ".example.com"}
	member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	if err := worker.Status().Update(t.Context(), member); err != nil {
		t.Fatal(err)
	}
}

// sizeComponentWithAnUpdate is sizeAutoscaledAllComponent with only the first
// ready instances ready, and an update in progress on the first updating of
// them. An instance in an update keeps serving from its old copy while the new
// copy waits to start.
func sizeComponentWithAnUpdate(t *testing.T, worker client.Client, member *v1beta1.InferenceService, component v1beta1.ComponentType, count, ready, updating int32) *v1beta1.InferenceReplica {
	t.Helper()
	key := client.ObjectKey{Namespace: member.Namespace, Name: member.Name + "-" + string(component)}
	ir := &v1beta1.InferenceReplica{}
	err := worker.Get(t.Context(), key, ir)
	fresh := apierrors.IsNotFound(err)
	if err != nil && !fresh {
		t.Fatal(err)
	}
	var inUpdate int32
	for _, row := range ir.Status.InstanceStatuses {
		if row.Operation != nil {
			inUpdate++
		}
	}
	if !fresh && int32(len(ir.Status.InstanceStatuses)) == count && ir.Status.ReadyReplicas == ready && inUpdate == updating {
		return ir
	}
	sized := irWithInstances(component, slices.Repeat([]bool{true}, int(count))...)
	sized.Name, sized.Namespace, sized.Status.ReadyReplicas = key.Name, key.Namespace, ready
	objects := observedWorkerObjects(member.DeepCopy(), sized)[2:]
	for i := range min(updating, ready) {
		row := &sized.Status.InstanceStatuses[i]
		row.Phase = v1beta1.OMENativeInstanceUpdating
		row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: key.Name + "-b"}
	}
	if !fresh {
		// Each instance's Pod is named after the component and the instance index.
		for _, row := range ir.Status.InstanceStatuses {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: fmt.Sprintf("%s-%d", key.Name, row.Index)}}
			if err := worker.Delete(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
		}
		ir.Status.InstanceStatuses, ir.Status.ReadyReplicas = sized.Status.InstanceStatuses, ready
		objects = objects[:len(objects)-1]
	}
	for _, obj := range objects {
		if err := worker.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	if fresh {
		if err := worker.Get(t.Context(), key, ir); err != nil {
			t.Fatal(err)
		}
	}
	return ir
}

// TestSplitPause_WeightsBlockWhileMembersServe_Ends gives the autoscaled Split
// service terms with a weights block and engine weights 2:1, which move the
// engine shares from 6/6 to 8/4. In the decoder weights case, decoder weights
// 1:3 move the decoder shares from 4/4 to 2/6. In the default weights case,
// weights.default 2:1 replaces weight, and the decoders follow the engines to
// 5/3. Each autoscaler keeps 9 engines and 6 decoders, more than every new
// share, so the pause ends.
func TestSplitPause_WeightsBlockWhileMembersServe_Ends(t *testing.T) {
	engines := map[string]int32{"member-a": 8, "member-b": 4}
	for _, tt := range []struct {
		name     string
		terms    []v1beta1.ClusterAffinityTerm
		decoders map[string]int32
	}{
		{name: "decoder weights", terms: perMemberTerms(map[string]int32{"member-a": 2, "member-b": 1}, map[string]int32{"member-a": 1, "member-b": 3}, nil),
			decoders: map[string]int32{"member-a": 2, "member-b": 6}},
		{name: "default weights", terms: defaultWeightsTerms(map[string]int32{"member-a": 2, "member-b": 1}),
			decoders: map[string]int32{"member-a": 5, "member-b": 3}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) { s.Spec.Placement.ClusterAffinity = tt.terms })
			paused := false
			got := serveAutoscaledSplit(t, f, autoscaledAllBusy, autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
				paused = paused || got.Status.Placement.Plan.PauseSurge
				return autoscaledAllConverged(got)
			})
			if !paused {
				t.Fatalf("the change did not pause member growth: %s", describeWeightedSplit(t, f, got))
			}
			if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
				t.Fatalf("every member serves its new shares but growth stayed paused: %s", describeWeightedSplit(t, f, got))
			}
			for _, candidate := range got.Status.Placement.Candidates {
				if a := candidate.Allocation; a.CurrentReplicas != engines[candidate.Cluster] || a.DesiredReplicas != engines[candidate.Cluster] {
					t.Fatalf("%s did not take an engine share of %d: %+v", candidate.Cluster, engines[candidate.Cluster], a)
				}
				member, _ := allMemberOn(t, f, candidate.Cluster)
				if decoders := memberMinimums(member)[v1beta1.DecoderComponent]; decoders != tt.decoders[candidate.Cluster] {
					t.Fatalf("%s has a decoder minimum of %d, not its share of %d", candidate.Cluster, decoders, tt.decoders[candidate.Cluster])
				}
			}
		})
	}
}

// TestSplitPause_MemberBelowWeightedDecoderShare_Waits sets engine weights 2:1
// and decoder weights 1:3 on the autoscaled Split service, so member-b's decoder
// share rises from 4 to 6. The pause stays on while member-b serves 5
// decoders, and ends once it serves 6.
func TestSplitPause_MemberBelowWeightedDecoderShare_Waits(t *testing.T) {
	f := autoscaledSplitFixture(t)
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 2, "member-b": 1}, map[string]int32{"member-a": 1, "member-b": 3}, nil)
	})
	running := func(decoders int32) func(string) map[v1beta1.ComponentType]int32 {
		return func(name string) map[v1beta1.ComponentType]int32 {
			if name == "member-b" {
				return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 9, v1beta1.DecoderComponent: decoders, v1beta1.RouterComponent: 2}
			}
			return autoscaledAllBusy
		}
	}
	held := serveSplitMembers(t, f, running(5), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	expectCleanupWait(t, f, held, "member-b's sixth decoder")
	expectNoReplacementHolds(t, f, held)
	got := serveSplitMembers(t, f, running(6), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-b serves its decoder share of 6 but growth stayed paused: %s", describeWeightedSplit(t, f, got))
	}
}

// TestSplitPause_DecoderWeightsDuringAJoin_EndsOnceAllServe adds member-c to
// the autoscaled Split service with engine weights 2, 2 and 1 for member-a,
// member-b and member-c, and minimums of 15 engines and 10 decoders. The
// engines split 6/6/3 and the decoders 4/4/2. While member-c serves nothing and
// the join keeps the pause on, decoder weights of 1 on every term split the
// decoders 4/3/3. The pause stays on while member-c serves its old 2 decoders,
// and ends once it serves 3. The autoscalers on member-a and member-b keep 9
// engines and 6 decoders throughout.
func TestSplitPause_DecoderWeightsDuringAJoin_EndsOnceAllServe(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	engineWeights := map[string]int32{"member-a": 2, "member-b": 2, "member-c": 1}
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(15), ptr.To(10)
		s.Spec.Placement.ClusterAffinity = perMemberTerms(engineWeights, nil, nil)
	})
	running := func(joiner map[v1beta1.ComponentType]int32) func(string) map[v1beta1.ComponentType]int32 {
		return func(name string) map[v1beta1.ComponentType]int32 {
			if name == "member-c" {
				return joiner
			}
			return autoscaledAllBusy
		}
	}
	joining := serveSplitMembers(t, f, running(map[v1beta1.ComponentType]int32{}), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	if !joining.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the join did not keep the pause on while member-c serves nothing: %s", describeWeightedSplit(t, f, joining))
	}
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Placement.ClusterAffinity = perMemberTerms(engineWeights, map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1}, nil)
	})
	held := serveSplitMembers(t, f, running(map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 2}), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	expectCleanupWait(t, f, held, "member-c's third decoder")
	expectNoReplacementHolds(t, f, held)
	got := serveSplitMembers(t, f, running(map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 2}), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("every member serves its new shares but growth stayed paused: %s", describeWeightedSplit(t, f, got))
	}
	for name, want := range map[string][2]int32{"member-a": {6, 4}, "member-b": {6, 3}, "member-c": {3, 3}} {
		member, _ := allMemberOn(t, f, name)
		if minimums := memberMinimums(member); minimums[v1beta1.EngineComponent] != want[0] || minimums[v1beta1.DecoderComponent] != want[1] {
			t.Fatalf("%s has minimums %v, not %d engines and %d decoders", name, minimums, want[0], want[1])
		}
	}
}

// TestSplitPause_MemberBelowDividedRouterShare_Waits divides 4 routers 2/2
// over the autoscaled Split service, then sets engine weights 2:1 and router
// weights 3:1, so the router shares move to 3/1. member-b runs 3 routers
// throughout, so it keeps none for member-a. The pause stays on while member-a
// serves 2 routers, and ends once it serves 3.
func TestSplitPause_MemberBelowDividedRouterShare_Waits(t *testing.T) {
	f := autoscaledSplitFixture(t)
	divideAutoscaledSplitRouters(t, f)
	moveRoutersToMemberA(t, f)
	requested := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 9, v1beta1.DecoderComponent: 6, v1beta1.RouterComponent: 3}
	held := serveSplitMembers(t, f, memberARuns(2, requested), requested, func(*v1beta1.InferenceService) bool { return false })
	expectCleanupWait(t, f, held, "member-a's third router")
	expectNoReplacementHolds(t, f, held)
	got := serveSplitMembers(t, f, memberARuns(3, requested), requested, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-a serves its router share of 3 but growth stayed paused: %s", describeWeightedSplit(t, f, got))
	}
}

// TestSplitPause_MemberKeepsRoutersForReplacement_Waits divides 4 routers 2/2
// over the autoscaled Split service, then sets engine weights 2:1 and router
// weights 3:1, so the router shares move to 3/1. Both members run 2 routers,
// so member-b keeps its second router and the pause stays on. Once member-a
// serves 3, the pause ends and member-b's router minimum falls to 1.
func TestSplitPause_MemberKeepsRoutersForReplacement_Waits(t *testing.T) {
	f := autoscaledSplitFixture(t)
	divideAutoscaledSplitRouters(t, f)
	moveRoutersToMemberA(t, f)
	held := serveSplitMembers(t, f, memberARuns(2, autoscaledAllBusy), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	expectCleanupWait(t, f, held, "member-a's third router")
	observed := f.reconciler.observeSplitMembers(t.Context(), held, slices.Sorted(maps.Keys(f.workers)))
	holds, err := splitSecondaryHolds(held, observed)
	if diff := cmp.Diff(map[string]map[v1beta1.ComponentType]int32{"member-b": {v1beta1.RouterComponent: 2}}, holds); err != nil || diff != "" {
		t.Fatalf("member-b does not keep its second router for member-a: %v; holds (-want +got):\n%s\n%s", err, diff, describeWeightedSplit(t, f, held))
	}
	got := serveSplitMembers(t, f, memberARuns(3, autoscaledAllBusy), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-a serves its router share of 3 but growth stayed paused: %s", describeWeightedSplit(t, f, got))
	}
	if member, _ := allMemberOn(t, f, "member-b"); memberMinimums(member)[v1beta1.RouterComponent] != 1 {
		t.Fatalf("member-b kept a router minimum of %d after member-a served 3, not its share of 1", memberMinimums(member)[v1beta1.RouterComponent])
	}
}

// TestSplitPause_JoiningMemberBelowRouterShare_Waits adds member-c to the
// autoscaled Split service with engine weights 2, 2 and 1, minimums of 15
// engines and 10 decoders, and 6 routers divided by router weights of 1 on
// every term. The engines split 6/6/3, the decoders 4/4/2 and the routers
// 2/2/2. The pause stays on while member-c serves 1 router, and ends once it
// serves 2. The autoscalers on member-a and member-b keep 9 engines and 6
// decoders throughout.
func TestSplitPause_JoiningMemberBelowRouterShare_Waits(t *testing.T) {
	f := autoscaledSplitFixture(t)
	registerAutoscaledAllMember(t, f, "member-c")
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Engine.MinReplicas, s.Spec.Decoder.MinReplicas = ptr.To(15), ptr.To(10)
		s.Spec.Router.MinReplicas, s.Spec.Router.MaxReplicas = ptr.To(6), 12
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 2, "member-b": 2, "member-c": 1}, nil, map[string]int32{"member-a": 1, "member-b": 1, "member-c": 1})
	})
	running := func(routers int32) func(string) map[v1beta1.ComponentType]int32 {
		return func(name string) map[v1beta1.ComponentType]int32 {
			if name == "member-c" {
				return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: routers}
			}
			return autoscaledAllBusy
		}
	}
	held := serveSplitMembers(t, f, running(1), autoscaledAllBusy, func(*v1beta1.InferenceService) bool { return false })
	expectCleanupWait(t, f, held, "member-c's second router")
	expectNoReplacementHolds(t, f, held)
	got := serveSplitMembers(t, f, running(2), autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("member-c serves its router share of 2 but growth stayed paused: %s", describeWeightedSplit(t, f, got))
	}
	for _, name := range []string{"member-a", "member-b", "member-c"} {
		if member, _ := allMemberOn(t, f, name); memberMinimums(member)[v1beta1.RouterComponent] != 2 {
			t.Fatalf("%s has a router minimum of %d, not its share of 2", name, memberMinimums(member)[v1beta1.RouterComponent])
		}
	}
}

// divideAutoscaledSplitRouters raises the autoscaled Split service to 4 routers
// and divides them by router weights of 1 on both terms, then waits until each
// member settles on 2.
func divideAutoscaledSplitRouters(t *testing.T, f *backendFixture) {
	t.Helper()
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Router.MinReplicas, s.Spec.Router.MaxReplicas = ptr.To(4), 8
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 1, "member-b": 1}, nil, map[string]int32{"member-a": 1, "member-b": 1})
	})
	if divided := serveAutoscaledSplit(t, f, autoscaledAllRunning, autoscaledAllRunning, autoscaledAllConverged); !autoscaledAllConverged(divided) || divided.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on 2 routers per member: %s", describeWeightedSplit(t, f, divided))
	}
}

// moveRoutersToMemberA sets engine weights 2:1 and router weights 3:1, which
// move the engine shares to 8/4 and the router shares to 3/1.
func moveRoutersToMemberA(t *testing.T, f *backendFixture) {
	t.Helper()
	changeAutoscaledSplit(t, f, func(s *v1beta1.InferenceService) {
		s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"member-a": 2, "member-b": 1}, nil, map[string]int32{"member-a": 3, "member-b": 1})
	})
}

// memberARuns has member-a run 9 engines, 6 decoders and the given number of
// routers, and every other member run others.
func memberARuns(routers int32, others map[v1beta1.ComponentType]int32) func(string) map[v1beta1.ComponentType]int32 {
	return func(name string) map[v1beta1.ComponentType]int32 {
		if name == "member-a" {
			return map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 9, v1beta1.DecoderComponent: 6, v1beta1.RouterComponent: routers}
		}
		return others
	}
}

// perMemberTerms gives each member one term with its engine weight in
// weights.engine. A member named in decoder or router also gets those weights.
func perMemberTerms(engine, decoder, router map[string]int32) []v1beta1.ClusterAffinityTerm {
	var out []v1beta1.ClusterAffinityTerm
	for _, name := range slices.Sorted(maps.Keys(engine)) {
		term := v1beta1.ClusterAffinityTerm{Weights: &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{Min: ptr.To(engine[name])}}, MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}}}
		d, hasDecoder := decoder[name]
		r, hasRouter := router[name]
		if hasDecoder {
			term.Weights.Decoder = &v1beta1.ReplicaRatio{Min: ptr.To(d)}
		}
		if hasRouter {
			term.Weights.Router = &v1beta1.ReplicaRatio{Min: ptr.To(r)}
		}
		out = append(out, term)
	}
	return out
}

// defaultWeightsTerms gives each member one term whose weights block sets
// weights.default, which means the same as weight.
func defaultWeightsTerms(weights map[string]int32) []v1beta1.ClusterAffinityTerm {
	var out []v1beta1.ClusterAffinityTerm
	for _, name := range slices.Sorted(maps.Keys(weights)) {
		out = append(out, v1beta1.ClusterAffinityTerm{
			Weights:     &v1beta1.ClusterAffinityWeights{Default: &v1beta1.ReplicaRatio{Min: ptr.To(weights[name])}},
			MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}},
		})
	}
	return out
}

// expectCleanupWait fails the test unless the move finished and growth stays
// paused with reason AwaitingMemberCleanup. want names what the pause waits for.
func expectCleanupWait(t *testing.T, f *backendFixture, held *v1beta1.InferenceService, want string) {
	t.Helper()
	if condition := held.Status.GetCondition(v1beta1.PlacementConverged); !held.Status.Placement.Plan.PauseSurge || condition == nil || condition.Reason != "AwaitingMemberCleanup" {
		t.Fatalf("the move did not finish and wait for %s: %s", want, describeWeightedSplit(t, f, held))
	}
}

// expectNoReplacementHolds fails the test when a member keeps decoders or
// routers for a replacement on another member, so that only a member below its
// own share can explain a pause that stays on.
func expectNoReplacementHolds(t *testing.T, f *backendFixture, source *v1beta1.InferenceService) {
	t.Helper()
	observed := f.reconciler.observeSplitMembers(t.Context(), source, slices.Sorted(maps.Keys(f.workers)))
	if holds, err := splitSecondaryHolds(source, observed); err != nil || len(holds) > 0 {
		t.Fatalf("a member keeps replicas for a replacement elsewhere: %v (%v); %s", holds, err, describeWeightedSplit(t, f, source))
	}
}

// describeWeightedSplit adds each member's minimums and ready counts per
// component to describeAutoscaledAll.
func describeWeightedSplit(t *testing.T, f *backendFixture, source *v1beta1.InferenceService) string {
	t.Helper()
	out := describeAutoscaledAll(t, f, source)
	names := slices.Sorted(maps.Keys(f.workers))
	observed := f.reconciler.observeSplitMembers(t.Context(), source, names)
	for _, name := range names {
		if member, ok := allMemberOn(t, f, name); ok {
			out += fmt.Sprintf("; %s minimums=%v ready=%v", name, memberMinimums(member), observed[name].ComponentReady)
		}
	}
	return out
}

// TestSplitCleanupWaitFollowsMovesOnly: a complete Split step with a local
// ceiling ends the pause while autoscalers keep replicas above the new shares.
// That applies whether the shares fell, rose, moved or stayed, when a member
// joins, and when the terms set component weights or divide the routers. The
// wait stays for a plan without a positive ceiling, a member below its new
// engine or router share or not eligible, and a member that leaves or drains.
// It also stays while a member keeps routers until their replacements take
// traffic, for unassigned replicas and for a capacity split.
func TestSplitCleanupWaitFollowsMovesOnly(t *testing.T) {
	type edit func(*v1beta1.InferenceService, map[string]plannedMemberObservation)
	assigned := func(name string, change func(*v1beta1.CandidateAllocationStatus)) edit {
		return func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			for _, candidate := range s.Status.Placement.Candidates {
				if candidate.Cluster == name {
					change(candidate.Allocation)
				}
			}
		}
	}
	// dividedRouters divides 4 routers by router weights 1 and 3, which give a
	// and b router shares of 1 and 3. Each member's spec sets its router minimum
	// from minimums, and it runs the routers in ready.
	dividedRouters := func(minimums, ready map[string]int32) edit {
		return func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			routerWeights := map[string]int32{"a": 1, "b": 3}
			s.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(4), MaxReplicas: 8}}
			s.Spec.Placement.ClusterAffinity = perMemberTerms(map[string]int32{"a": 1, "b": 1}, nil, routerWeights)
			withRatioHeadroom(s)
			for _, candidate := range s.Status.Placement.Candidates {
				candidate.Allocation.Weight = ptr.To[int64](1)
				candidate.Allocation.ComponentMatches = []v1beta1.ComponentAffinityMatch{{Component: v1beta1.RouterComponent, Weight: ptr.To(int64(routerWeights[candidate.Cluster]))}}
			}
			for name, observation := range o {
				observation.Member.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(int(minimums[name])), MaxReplicas: 8}}
				observation.ComponentReady[v1beta1.RouterComponent] = ready[name]
				o[name] = observation
			}
		}
	}
	ends := allocation.Step{Targets: map[string]int32{"a": 3, "b": 3}, Complete: true}
	waiting := allocation.Step{Targets: map[string]int32{"a": 3, "b": 3}, Reason: "AwaitingMemberCleanup"}
	for _, tt := range []struct {
		name string
		edit edit
		want allocation.Step
	}{
		{name: "lower shares on members that all stay", want: ends},
		{name: "rollout surge in flight", want: ends, edit: func(_ *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			observation := o["a"]
			observation.RolloutReserved = 1
			o["a"] = observation
		}},
		{name: "unchanged shares", want: allocation.Step{Targets: map[string]int32{"a": 6, "b": 6}, Complete: true}, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			s.Status.Placement.Plan.AssignedReplicas = 12
			for _, candidate := range s.Status.Placement.Candidates {
				candidate.Allocation.CurrentReplicas, candidate.Allocation.DesiredReplicas = 6, 6
			}
			for name, observation := range o {
				observation.Member.Spec.Engine.MinReplicas = ptr.To(6)
				observation.ComponentReady = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6}
				observation.MemberState.Ready, observation.MemberState.Occupied = 6, 9
				o[name] = observation
			}
		}},
		{name: "no local ceiling", want: waiting, edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Spec.Placement.Split = nil
		}},
		{name: "zero local ceiling", want: waiting, edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Spec.Placement.Split.MaxPerCluster = engineCap(0)
		}},
		{name: "member below its new minimum", want: waiting, edit: func(_ *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			observation := o["b"]
			observation.ComponentReady = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}
			o["b"] = observation
		}},
		{name: "member not eligible", want: waiting, edit: func(_ *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			observation := o["b"]
			observation.MemberState.Eligible = false
			o["b"] = observation
		}},
		{name: "one share rose and another fell", want: ends, edit: assigned("a", func(a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = 2 })},
		{name: "raised shares", want: ends, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			for _, candidate := range s.Status.Placement.Candidates {
				candidate.Allocation.OriginalReplicas = 2
			}
		}},
		{name: "member spec behind its raised share", want: waiting, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			assigned("a", func(a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = 2 })(s, o)
			observation := o["a"]
			observation.Member.Spec.Engine.MinReplicas = ptr.To(2)
			observation.ComponentReady = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}
			o["a"] = observation
		}},
		{name: "added member that serves", want: ends, edit: assigned("b", func(a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = 0 })},
		{name: "added member not ready", want: waiting, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			assigned("b", func(a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = 0 })(s, o)
			observation := o["b"]
			observation.ComponentReady = map[v1beta1.ComponentType]int32{}
			o["b"] = observation
		}},
		{name: "released member", want: allocation.Step{Targets: map[string]int32{"a": 3, "b": 3, "c": 0}, Reason: "AwaitingMemberCleanup"}, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			s.Status.Placement.Candidates = append(s.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: "c", Allocation: &v1beta1.CandidateAllocationStatus{ClusterUID: "c-uid", OriginalReplicas: 3}})
			o["c"] = plannedMemberObservation{MemberState: allocation.MemberState{Known: true, Absent: true}}
		}},
		{name: "member asked to drain", want: waiting, edit: assigned("b", func(a *v1beta1.CandidateAllocationStatus) { a.DrainRequested = true })},
		{name: "component weights", want: ends, edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{{
				Weights:     &v1beta1.ClusterAffinityWeights{Default: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)}},
				MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b"}}},
			}}
			withRatioHeadroom(s)
		}},
		{name: "divided routers at their shares", want: ends, edit: dividedRouters(map[string]int32{"a": 1, "b": 3}, map[string]int32{"a": 1, "b": 3})},
		{name: "member below its router share", want: waiting, edit: dividedRouters(map[string]int32{"a": 1, "b": 3}, map[string]int32{"a": 1, "b": 2})},
		{name: "member keeps routers for a replacement", want: waiting, edit: func(s *v1beta1.InferenceService, o map[string]plannedMemberObservation) {
			// Every member runs at least its router share, but b takes no
			// traffic yet, so a keeps 2 routers until it does.
			dividedRouters(map[string]int32{"a": 2, "b": 3}, map[string]int32{"a": 2, "b": 3})(s, o)
			observation := o["b"]
			observation.MemberState.Routable = false
			o["b"] = observation
		}},
		{name: "unassigned replicas", want: waiting, edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Status.Placement.Plan.OriginalUnassignedReplicas = 1
		}},
		{name: "capacity split", want: waiting, edit: func(s *v1beta1.InferenceService, _ map[string]plannedMemberObservation) {
			s.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := srcISVCMode(v1beta1.PlacementModeSplit, "")
			s.Spec.Engine.MinReplicas, s.Spec.Placement.Split = ptr.To(6), &v1beta1.SplitSpec{MaxPerCluster: engineCap(18)}
			s.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{InputDigest: "intent", AssignedReplicas: 6, PauseSurge: true}}
			o := map[string]plannedMemberObservation{}
			// Each member began the change at a share of 6, took 3, and its
			// autoscaler keeps more replicas than that.
			for _, m := range []struct {
				name     string
				occupied int32
			}{{"a", 6}, {"b", 5}} {
				s.Status.Placement.Candidates = append(s.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: m.name, Allocation: &v1beta1.CandidateAllocationStatus{
					ClusterUID: types.UID(m.name + "-uid"), OriginalReplicas: 6, CurrentReplicas: 3, DesiredReplicas: 3,
				}})
				member := s.DeepCopy()
				member.Spec.Engine.MinReplicas = ptr.To(3)
				o[m.name] = plannedMemberObservation{
					Member: member, ComponentReady: map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3},
					MemberState: allocation.MemberState{Known: true, Eligible: true, Applied: true, Routable: true, Ready: 3, Occupied: m.occupied}, PauseAcknowledged: true,
				}
			}
			if tt.edit != nil {
				tt.edit(s, o)
			}
			got, err := advanceSplitPlan(s, o)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatalf("step (-want +got):\n%s", diff)
			}
		})
	}
}

// TestSplitLowerMinimumsEndThePause lowers the minimums of an autoscaled Split
// service whose members all stay while their autoscalers keep more replicas
// than the new shares. The pause ends once each member has applied its lower
// share. A member that leaves keeps the cleanup wait.
func TestSplitLowerMinimumsEndThePause(t *testing.T) {
	t.Run("lower minimums on members that all stay", func(t *testing.T) {
		f := autoscaledSplitFixture(t)
		setAutoscaledAll(t, f, 6, 4, "")
		got := serveAutoscaledSplit(t, f, autoscaledAllRunning, autoscaledAllBusy, autoscaledAllConverged)
		if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
			t.Fatalf("member growth stayed paused: %s", describeAutoscaledAll(t, f, got))
		}
		for _, candidate := range got.Status.Placement.Candidates {
			if a := candidate.Allocation; a.OriginalReplicas != 3 || a.CurrentReplicas != 3 || a.DesiredReplicas != 3 {
				t.Fatalf("%s did not keep its lower share: %+v", candidate.Cluster, a)
			}
			member, ok := allMemberOn(t, f, candidate.Cluster)
			if !ok {
				t.Fatalf("%s lost its member", candidate.Cluster)
			}
			if policy, err := protocol.FromDerived(member); err != nil || policy == nil || policy.PauseSurge {
				t.Fatalf("%s still defers autoscaler growth: %+v (%v)", candidate.Cluster, policy, err)
			}
		}
	})
	for _, tt := range []struct {
		name            string
		engine, decoder int
		selector        string
	}{
		{name: "member that leaves keeps the wait", engine: 6, decoder: 4, selector: "metadata.name=member-a"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := autoscaledSplitFixture(t)
			setAutoscaledAll(t, f, tt.engine, tt.decoder, tt.selector)
			got := serveAutoscaledSplit(t, f, autoscaledAllBusy, autoscaledAllBusy, func(got *v1beta1.InferenceService) bool {
				if !got.Status.Placement.Plan.PauseSurge {
					t.Fatalf("the change released the pause: %s", describeAutoscaledAll(t, f, got))
				}
				return false
			})
			if condition := got.Status.GetCondition(v1beta1.PlacementConverged); condition == nil || condition.Status == corev1.ConditionTrue {
				t.Fatalf("the change converged without the cleanup wait: %s", describeAutoscaledAll(t, f, got))
			}
		})
	}
}

// TestSplitLowerMinimumsEndAnAcceptedPause starts from a lower minimum that the
// plan already accepted with a pause. Each member has applied its lower share
// and its autoscaler keeps more replicas than that, so the pause ends.
func TestSplitLowerMinimumsEndAnAcceptedPause(t *testing.T) {
	f := autoscaledSplitFixture(t)
	setAutoscaledAll(t, f, 6, 4, "")
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	proposal, err := desiredSplitPlan(source, f.clusters, nil)
	if err != nil {
		t.Fatal(err)
	}
	if proposal.PauseSurge = splitPauseRequired(proposal); !proposal.PauseSurge {
		t.Fatal("the lower minimum did not pause growth")
	}
	store := plan.Store{Client: f.reconciler.Client, Reader: f.reconciler.APIReader}
	if _, err := store.Persist(t.Context(), source, proposal); err != nil {
		t.Fatal(err)
	}
	got := serveAutoscaledSplit(t, f, autoscaledAllRunning, autoscaledAllBusy, autoscaledAllConverged)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("the accepted lower minimum stayed paused: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitPauseWaitsForADecoderReplacement lowers the engine minimum while new
// weights move a decoder from member-b to member-a. member-b keeps its 6
// engines and its old decoder until member-a's new one serves, so the pause
// holds until then and ends after it, with the autoscalers still above the
// shares. member-b is never asked for a decoder it does not hold.
func TestSplitPauseWaitsForADecoderReplacement(t *testing.T) {
	f := autoscaledSplitFixture(t)
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	source.Spec.Engine.MinReplicas = ptr.To(10)
	source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 3, "member-b": 2})
	source.Spec.Placement.Split = nil
	if err := f.reconciler.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	serve := func(decoders map[string]int32, busy bool) *v1beta1.InferenceService {
		var got *v1beta1.InferenceService
		for range 8 {
			for _, name := range []string{"member-a", "member-b"} {
				member, present := allMemberOn(t, f, name)
				if !present {
					t.Fatalf("%s lost its member", name)
				}
				requested := memberMinimums(member)
				if busy {
					requested = autoscaledAllBusy
				}
				running := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: int32(*member.Spec.Engine.MinReplicas), v1beta1.DecoderComponent: decoders[name], v1beta1.RouterComponent: 2}
				runAutoscaledSplitMember(t, f, name, running, requested)
			}
			routeAutoscaledAll(t, f)
			got = f.reconcile(t)
			if member, _ := allMemberOn(t, f, "member-b"); memberMinimums(member)[v1beta1.DecoderComponent] > 4 {
				t.Fatalf("member-b was asked for %d decoders, more than the 4 it holds: %s", memberMinimums(member)[v1beta1.DecoderComponent], describeAutoscaledAll(t, f, got))
			}
		}
		return got
	}
	held := serve(map[string]int32{"member-a": 4, "member-b": 4}, false)
	memberB, _ := allMemberOn(t, f, "member-b")
	if got := memberMinimums(memberB); got[v1beta1.EngineComponent] != 6 || got[v1beta1.DecoderComponent] != 4 {
		t.Fatalf("member-b does not keep its 6 engines and 4 decoders for the replacement: %v; %s", got, describeAutoscaledAll(t, f, held))
	}
	if !held.Status.Placement.Plan.PauseSurge {
		t.Fatalf("growth resumed while member-b keeps an old decoder for member-a's replacement: %s", describeAutoscaledAll(t, f, held))
	}
	got := serve(map[string]int32{"member-a": 5, "member-b": 4}, true)
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("the served replacement did not end the pause: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitPauseWaitsForUnequalDecoderShares: at weights 2:1, lowering the
// fleet minimums from 6 engines and 30 decoders to 4 and 29 lowers the engine
// shares from 4/2 to 3/1, but member-a's decoder share rises while
// member-b's falls. member-b keeps its old decoders until member-a's new ones
// serve, so the pause holds until then and ends after it.
func TestSplitPauseWaitsForUnequalDecoderShares(t *testing.T) {
	f := singleFixture(t, true)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	f.source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 2, "member-b": 1})
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(6), 36
	f.source.Spec.Decoder.MinReplicas, f.source.Spec.Decoder.MaxReplicas = ptr.To(30), 180
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	serve := func(decoders map[string]int32) *v1beta1.InferenceService {
		var got *v1beta1.InferenceService
		for range 8 {
			for _, name := range []string{"member-a", "member-b"} {
				member, present := allMemberOn(t, f, name)
				if !present {
					t.Fatalf("%s lost its member", name)
				}
				requested := memberMinimums(member)
				running := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: requested[v1beta1.EngineComponent], v1beta1.DecoderComponent: requested[v1beta1.DecoderComponent]}
				if n, ok := decoders[name]; ok {
					running[v1beta1.DecoderComponent] = n
					requested[v1beta1.DecoderComponent] = max(requested[v1beta1.DecoderComponent], n)
				}
				runAutoscaledSplitMember(t, f, name, running, requested)
			}
			routeAutoscaledAll(t, f)
			got = f.reconcile(t)
		}
		return got
	}
	if settled := serve(nil); !autoscaledAllConverged(settled) || settled.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on its first shares: %s", describeAutoscaledAll(t, f, settled))
	}
	before := map[string]int32{}
	for _, name := range []string{"member-a", "member-b"} {
		member, _ := allMemberOn(t, f, name)
		before[name] = memberMinimums(member)[v1beta1.DecoderComponent]
	}
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	source.Spec.Engine.MinReplicas, source.Spec.Decoder.MinReplicas = ptr.To(4), ptr.To(29)
	if err := f.reconciler.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	held := serve(before)
	a, _ := allMemberOn(t, f, "member-a")
	b, _ := allMemberOn(t, f, "member-b")
	gained := memberMinimums(a)[v1beta1.DecoderComponent]
	if gained <= before["member-a"] || memberMinimums(b)[v1beta1.DecoderComponent] >= before["member-b"] {
		t.Fatalf("the decoder shares did not move from member-b to member-a: before %v, now %d/%d", before, gained, memberMinimums(b)[v1beta1.DecoderComponent])
	}
	if !held.Status.Placement.Plan.PauseSurge {
		t.Fatalf("growth resumed before member-a's new decoders served: %s", describeAutoscaledAll(t, f, held))
	}
	got := serve(map[string]int32{"member-a": gained, "member-b": before["member-b"]})
	if got.Status.Placement.Plan.PauseSurge || !autoscaledAllConverged(got) {
		t.Fatalf("the served decoders did not end the pause: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitPauseWaitsForAnIneligibleMember repeats the unequal-weight change
// while member-a's cluster is not ready. member-a keeps its old bounds, so its
// spec cannot show that it serves its new decoder minimum, and the pause holds.
func TestSplitPauseWaitsForAnIneligibleMember(t *testing.T) {
	f := singleFixture(t, true)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	f.source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 2, "member-b": 1})
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(6), 36
	f.source.Spec.Decoder.MinReplicas, f.source.Spec.Decoder.MaxReplicas = ptr.To(30), 180
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	var got *v1beta1.InferenceService
	for range 8 {
		for _, name := range []string{"member-a", "member-b"} {
			member, present := allMemberOn(t, f, name)
			if !present {
				t.Fatalf("%s lost its member", name)
			}
			counts := memberMinimums(member)
			runAutoscaledSplitMember(t, f, name, counts, counts)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
	}
	if !autoscaledAllConverged(got) || got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on its first shares: %s", describeAutoscaledAll(t, f, got))
	}
	cluster := &v1beta1.WorkloadCluster{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKey{Name: "member-a"}, cluster); err != nil {
		t.Fatal(err)
	}
	cluster.Status.Conditions = nil
	if err := f.reconciler.Update(t.Context(), cluster); err != nil {
		t.Fatal(err)
	}
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	source.Spec.Engine.MinReplicas, source.Spec.Decoder.MinReplicas = ptr.To(4), ptr.To(29)
	if err := f.reconciler.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	for range 12 {
		for _, name := range []string{"member-a", "member-b"} {
			running := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 20}
			requested := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6, v1beta1.DecoderComponent: 30}
			if name == "member-b" {
				running = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 10}
				requested = map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 15}
			}
			runAutoscaledSplitMember(t, f, name, running, requested)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
	}
	observed := f.reconciler.observeSplitMembers(t.Context(), got, []string{"member-b"})
	if a := observed["member-a"]; a.MemberState.Eligible || memberMinimums(a.Member)[v1beta1.DecoderComponent] != 20 || a.ComponentReady[v1beta1.DecoderComponent] != 20 {
		t.Fatalf("member-a is not an ineligible member on its old bounds: eligible=%t minimums=%v ready=%v", a.MemberState.Eligible, memberMinimums(a.Member), a.ComponentReady)
	}
	if !got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the pause ended while member-a, not eligible, keeps its old decoder minimum: %s", describeAutoscaledAll(t, f, got))
	}
}

// TestSplitLowerMinimumKeepsServingCapacity lowers the minimum of a fixed-count
// Split service while one member serves nothing. The move keeps the healthy
// member at its old share until the other one serves, so the service never
// runs below the new minimum.
func TestSplitLowerMinimumKeepsServingCapacity(t *testing.T) {
	f := singleFixture(t, false)
	f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	f.source.Spec.Placement.Split = &v1beta1.SplitSpec{}
	f.source.Spec.Engine.MinReplicas, f.source.Spec.Engine.MaxReplicas = ptr.To(12), 12
	if err := f.reconciler.Update(t.Context(), f.source); err != nil {
		t.Fatal(err)
	}
	f.reconcile(t)
	six := map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 6}
	if got := serveAutoscaledSplit(t, f, six, six, autoscaledAllConverged); !autoscaledAllConverged(got) || got.Status.Placement.Plan.PauseSurge {
		t.Fatalf("the service did not settle on its first shares: %s", describeAutoscaledAll(t, f, got))
	}
	source := &v1beta1.InferenceService{}
	if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), source); err != nil {
		t.Fatal(err)
	}
	source.Spec.Engine.MinReplicas = ptr.To(6)
	if err := f.reconciler.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	var got *v1beta1.InferenceService
	for range 4 {
		for _, name := range []string{"member-a", "member-b"} {
			member, present := allMemberOn(t, f, name)
			if !present {
				t.Fatalf("%s lost its member", name)
			}
			requested := memberMinimums(member)
			running := requested
			if name == "member-b" {
				running = map[v1beta1.ComponentType]int32{}
			}
			runAutoscaledSplitMember(t, f, name, running, requested)
		}
		routeAutoscaledAll(t, f)
		got = f.reconcile(t)
	}
	healthy, _ := allMemberOn(t, f, "member-a")
	if *healthy.Spec.Engine.MinReplicas < 6 {
		t.Fatalf("the healthy member fell to %d while the other member serves nothing: %s", *healthy.Spec.Engine.MinReplicas, describeAutoscaledAll(t, f, got))
	}
}

// withRatioHeadroom drops the split block, which weights replace, and gives
// the engine a maxReplicas of 36, so each of two members may run up to 18
// engines, the per-member headroom engineCap(18) gives an unweighted source.
func withRatioHeadroom(s *v1beta1.InferenceService) {
	s.Spec.Placement.Split = nil
	s.Spec.Engine.MaxReplicas = 36
}
