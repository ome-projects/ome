package placement

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func zeroFloorObservationFixture(t *testing.T) plannedObservationFixture {
	t.Helper()
	f := observationFixture(t)
	f.source.Spec.Placement.Mode, f.source.Spec.Placement.Split = v1beta1.PlacementModeSingle, nil
	f.source.Spec.Engine.MinReplicas = ptr.To(0)
	f.source.Status.Placement.Plan.Mode, f.source.Status.Placement.Plan.Winner = v1beta1.PlacementModeSingle, "member-a"
	f.source.Status.Placement.Plan.PauseSurge = false
	a := f.source.Status.Placement.Candidates[0].Allocation
	a.CurrentReplicas, a.DesiredReplicas = 0, 0
	a.CurrentHome = &v1beta1.PlacementHomePolicy{InputDigest: "source-intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent}}}
	a.DesiredHome = a.CurrentHome.DeepCopy()
	p := executionPolicy(f.source, a)
	raw, err := protocol.Encode(p)
	if err != nil {
		t.Fatal(err)
	}
	f.member.Annotations[constants.PlacementExecution] = raw
	f.resources.ir.Spec.PlacementExecution = p.DeepCopy()
	f.resources.ir.Spec.PlacementReplicaLimit = nil
	f.resources.ir.Spec.Replicas = ptr.To[int32](0)
	f.resources.ir.Status.InstanceStatuses, f.resources.ir.Status.ReadyReplicas = nil, 0
	f.resources.pods = nil
	return f
}

// TestSingleMoveSkipsMinimumRefresh checks when the caller can continue directly with placement.
func TestSingleMoveSkipsMinimumRefresh(t *testing.T) {
	for _, scenario := range []struct {
		name string
		edit func(*v1beta1.PlacementStatus)
	}{
		{"no placement", nil},
		{"no plan", func(placement *v1beta1.PlacementStatus) { placement.Plan = nil }},
		{"move in progress", func(placement *v1beta1.PlacementStatus) {
			placement.Plan.SingleMove = &v1beta1.PlacementSingleMoveStatus{}
		}},
		{"no candidates", func(placement *v1beta1.PlacementStatus) { placement.Candidates = nil }},
		{"only another member has a zero minimum", func(placement *v1beta1.PlacementStatus) { placement.Plan.Winner = "other" }},
		{"chosen member lacks an allocation", func(placement *v1beta1.PlacementStatus) { placement.Candidates[0].Allocation = nil }},
		{"only the desired policy exists", func(placement *v1beta1.PlacementStatus) { placement.Candidates[0].Allocation.CurrentHome = nil }},
		{"only the desired minimum is zero", func(placement *v1beta1.PlacementStatus) {
			placement.Candidates[0].Allocation.CurrentHome.ReplicaFloors[0].Replicas = 1
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			source := zeroFloorObservationFixture(t).source
			if scenario.edit == nil {
				source.Status.Placement = nil
			} else {
				scenario.edit(source.Status.Placement)
			}
			handled, result, err := (&Reconciler{}).refreshSingleMovementFloor(t.Context(), source, nil, nil)
			require.NoError(t, err)
			require.False(t, handled)
			require.Equal(t, ctrl.Result{}, result)
		})
	}
}

// serviceAwaitingMinimum keeps the second member serving and leaves the first member for cleanup.
func serviceAwaitingMinimum(t *testing.T, minimum int) *backendFixture {
	t.Helper()
	fixture := singleFixture(t, true)
	other, chosen := fixture.clusters[0].Name, fixture.clusters[1].Name
	fixture.source.Spec.Engine.MinReplicas = ptr.To(0)
	require.NoError(t, fixture.reconciler.Update(t.Context(), fixture.source))
	fixture.reconcile(t)
	seedSingleAdmission(t, fixture, chosen, declaredComponents(fixture.source)...)
	connection := fixture.connections.m[other]
	fixture.connections.m[other] = workloadcluster.NewNeverCachingClient(fakeclient.Wrap(t, fixture.workers[other],
		fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, errors.New("cleanup unavailable"))))
	fixture.source = fixture.reconcile(t)
	fixture.connections.m[other] = connection
	require.Equal(t, chosen, fixture.source.Status.Placement.Plan.Winner)
	fixture.source.Spec.Engine.MinReplicas = ptr.To(minimum)
	fixture.source.Generation++
	require.NoError(t, fixture.reconciler.Update(t.Context(), fixture.source))
	return fixture
}

type minimumRefreshWrites struct {
	order         []string
	refuse        string
	refuseStatus  bool
	reason        string
	message       string
	memberContext context.Context
}

// attempt records the order of writes, including a write the API refuses.
func (writes *minimumRefreshWrites) attempt(operation string) error {
	writes.order = append(writes.order, operation)
	if operation == writes.refuse || (operation == "status" && writes.refuseStatus) {
		return fmt.Errorf("%s refused", operation)
	}
	return nil
}

// watchMembers checks that cleanup follows the bounded update and precedes the new observation.
func (writes *minimumRefreshWrites) watchMembers(t *testing.T, fixture *backendFixture, standing *placementObservations) {
	t.Helper()
	other, chosen := fixture.clusters[0].Name, fixture.clusters[1].Name
	started := time.Now()
	fixture.connections.m[chosen] = workloadcluster.NewNeverCachingClient(fakeclient.Wrap(t, fixture.workers[chosen],
		fakeclient.WithInterceptors(interceptor.Funcs{Update: func(ctx context.Context, next client.WithWatch, object client.Object, options ...client.UpdateOption) error {
			writes.memberContext = ctx
			deadline, bounded := ctx.Deadline()
			require.True(t, bounded)
			require.WithinRange(t, deadline.Add(-fixture.reconciler.PlaceTimeout), started, time.Now())
			if err := writes.attempt("apply"); err != nil {
				return err
			}
			return next.Update(ctx, object, options...)
		}})))
	fixture.connections.m[other] = workloadcluster.NewNeverCachingClient(fakeclient.Wrap(t, fixture.workers[other],
		fakeclient.WithInterceptors(interceptor.Funcs{Delete: func(ctx context.Context, next client.WithWatch, object client.Object, options ...client.DeleteOption) error {
			require.NoError(t, ctx.Err())
			member, _ := standing.get(chosen)
			require.Equal(t, memberAbsent, member.state)
			require.NotNil(t, writes.memberContext)
			require.ErrorIs(t, writes.memberContext.Err(), context.Canceled)
			if err := writes.attempt("cleanup"); err != nil {
				return err
			}
			return next.Delete(ctx, object, options...)
		}})))
}

// watchStatus distinguishes saving the plan from reporting the result for the new generation.
func (writes *minimumRefreshWrites) watchStatus(t *testing.T, fixture *backendFixture, standing *placementObservations) {
	t.Helper()
	chosen := fixture.clusters[1].Name
	fixture.reconciler.Client = fakeclient.Wrap(t, fixture.reconciler.Client.(client.WithWatch),
		fakeclient.WithInterceptors(interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, next client.Client, name string, object client.Object, options ...client.SubResourceUpdateOption) error {
			require.NoError(t, ctx.Err())
			source := object.(*v1beta1.InferenceService)
			operation := "save"
			if source.Status.ObservedGeneration == source.Generation {
				operation = "status"
				condition := source.Status.GetCondition(v1beta1.PlacementConverged)
				writes.reason, writes.message = condition.Reason, condition.Message
				member, _ := standing.get(chosen)
				require.Equal(t, condition.Reason == reasonAwaitingMemberConvergence, member.state == memberPresent)
				if writes.memberContext != nil {
					require.ErrorIs(t, writes.memberContext.Err(), context.Canceled)
				}
			}
			if err := writes.attempt(operation); err != nil {
				return err
			}
			return next.SubResource(name).Update(ctx, object, options...)
		}}))
}

// A member update must finish within the caller's deadline, even when placement allows more time.
func TestSingleMoveMemberUpdateKeepsCallerDeadline(t *testing.T) {
	fixture := serviceAwaitingMinimum(t, 2)
	fixture.reconciler.PlaceTimeout = 3 * time.Minute
	parent, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	callerDeadline, _ := parent.Deadline()
	chosen := fixture.clusters[1].Name
	var memberDeadline time.Time
	member := fakeclient.Wrap(t, fixture.workers[chosen], fakeclient.WithInterceptors(interceptor.Funcs{
		Update: func(request context.Context, next client.WithWatch, object client.Object, options ...client.UpdateOption) error {
			memberDeadline, _ = request.Deadline()
			return next.Update(request, object, options...)
		},
	}))
	fixture.connections.m[chosen] = workloadcluster.NewNeverCachingClient(member)
	observations := newPlacementObservations(fixture.source, fixture.clusters)
	handled, _, err := fixture.reconciler.refreshSingleMovementFloor(parent, fixture.source, fixture.clusters, observations)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, callerDeadline, memberDeadline)
}

type minimumRefreshCase struct {
	name    string
	minimum int
	prepare func(*testing.T, *backendFixture) string
	refuse  string
	reason  string
	message string
	order   []string
}

// refuseMinimumResolution returns the cause the policy reader supplies for a wrapped minimum error.
func refuseMinimumResolution(t *testing.T, fixture *backendFixture) string {
	t.Helper()
	chosen := fixture.clusters[1].Name
	fixture.workers[chosen] = fakeclient.Wrap(t, fixture.workers[chosen], fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errPositiveMovementFloor).OnKind(&v1beta1.InferenceService{}))
	fixture.connections.m[chosen] = workloadcluster.NewNeverCachingClient(fixture.workers[chosen])
	_, err := fixture.reconciler.singleProposal(t.Context(), fixture.source, fixture.clusters, chosen, []string{chosen})
	require.ErrorIs(t, err, errPositiveMovementFloor)
	return err.Error()
}

// checkWritesAndResult verifies the write order, status and caller's result when the status write succeeds or fails.
func (scenario minimumRefreshCase) checkWritesAndResult(t *testing.T, refuseStatus bool) {
	t.Helper()
	fixture := serviceAwaitingMinimum(t, scenario.minimum)
	fixture.reconciler.PlaceTimeout = 3 * time.Minute
	message := scenario.message
	if scenario.prepare != nil {
		message = scenario.prepare(t, fixture)
	}
	standing := newPlacementObservations(fixture.source, fixture.clusters)
	standing.members[fixture.clusters[1].Name] = memberObservation{state: memberAbsent}
	writes := minimumRefreshWrites{refuse: scenario.refuse, refuseStatus: refuseStatus}
	writes.watchMembers(t, fixture, standing)
	writes.watchStatus(t, fixture, standing)
	handled, result, err := fixture.reconciler.refreshSingleMovementFloor(t.Context(), fixture.source, fixture.clusters, standing)
	require.True(t, handled)
	require.Equal(t, scenario.order, writes.order)
	require.Equal(t, scenario.reason, writes.reason)
	require.Equal(t, message, writes.message)
	if refuseStatus {
		require.EqualError(t, err, "status refused")
		require.Equal(t, ctrl.Result{}, result)
	} else {
		require.NoError(t, err)
		require.Equal(t, ctrl.Result{RequeueAfter: fixture.reconciler.Requeue}, result)
	}
}

// TestSingleMoveRefreshesMinimum checks which writes each outcome allows and which error the caller receives.
func TestSingleMoveRefreshesMinimum(t *testing.T) {
	const waiting = "Waiting for member execution and routing to converge on the accepted allocation"
	complete := []string{"save", "apply", "cleanup", "status"}
	for _, scenario := range []minimumRefreshCase{
		{name: "invalid registration holds the original plan", minimum: 2, reason: reasonClusterPolicyUnresolved, order: []string{"status"}, prepare: func(_ *testing.T, fixture *backendFixture) string {
			fixture.clusters = append(fixture.clusters, v1beta1.WorkloadCluster{})
			return "Single placement requires distinct identified registrations"
		}},
		{name: "a new registration under the same name cannot receive the minimum", minimum: 2, reason: reasonClusterPolicyUnresolved, order: []string{"status"}, prepare: func(t *testing.T, fixture *backendFixture) string {
			t.Helper()
			fixture.clusters[1].UID += "-replacement"
			_, err := fixture.reconciler.singleProposal(t.Context(), fixture.source, fixture.clusters, fixture.clusters[1].Name, []string{fixture.clusters[1].Name})
			require.Error(t, err)
			return err.Error()
		}},
		{name: "wrapped minimum error while resolving the policy holds the original plan", minimum: 2, prepare: refuseMinimumResolution, reason: reasonPositiveMinimumRequired, order: []string{"status"}},
		{name: "zero requested minimum holds the original plan", reason: reasonPositiveMinimumRequired, order: []string{"status"}, prepare: func(t *testing.T, fixture *backendFixture) string {
			return positiveMovementFloor(candidateOf(t, fixture.source, fixture.clusters[1].Name).Allocation.CurrentHome).Error()
		}},
		{name: "refused plan write prevents member changes", minimum: 2, refuse: "save", reason: reasonPlanNotPersisted, message: "save refused", order: []string{"save", "status"}},
		{name: "missing member is never recreated", minimum: 2, reason: reasonMemberApplicationFailed, order: []string{"save", "status"}, prepare: func(t *testing.T, fixture *backendFixture) string {
			require.NoError(t, fixture.workers[fixture.clusters[1].Name].Delete(t.Context(), fixture.source.DeepCopy()))
			return errMemberAbsent.Error()
		}},
		{name: "refused member update preserves the accepted plan", minimum: 2, refuse: "apply", reason: reasonMemberApplicationFailed, message: "apply refused", order: []string{"save", "apply", "status"}},
		{name: "accepted minimum is applied before cleanup", minimum: 2, reason: reasonAwaitingMemberConvergence, message: waiting, order: complete},
		{name: "cache still returns the plan from before the minimum changed", minimum: 2, reason: reasonAwaitingMemberConvergence, order: complete, prepare: func(t *testing.T, fixture *backendFixture) string {
			fixture.reconciler.Client = fakeclient.Wrap(t, fixture.reconciler.Client.(client.WithWatch), fakeclient.StaleRead(fixture.source.DeepCopy()))
			return waiting
		}},
		{name: "failed cleanup still publishes progress", minimum: 2, refuse: "cleanup", reason: reasonAwaitingMemberConvergence, message: waiting, order: complete},
	} {
		for _, refuse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/status refused=%t", scenario.name, refuse), func(t *testing.T) { scenario.checkWritesAndResult(t, refuse) })
		}
	}
}

// A zero decoder minimum requires an update before a move even when the engine minimum is positive.
func TestSingleMoveRaisesDecoderMinimumBeforeMoving(t *testing.T) {
	fixture := singleFixture(t, true)
	request := t.Context()
	fixture.source.Spec.Decoder.MinReplicas = ptr.To(0)
	require.NoError(t, fixture.reconciler.Update(request, fixture.source))
	fixture.reconcile(t)
	chosen, other := fixture.clusters[0].Name, fixture.clusters[1].Name
	seedSingleAdmission(t, fixture, chosen, declaredComponents(fixture.source)...)
	source := fixture.reconcile(t)
	require.Equal(t, chosen, source.Status.Placement.Plan.Winner)
	require.Equal(t, int32(3), candidateOf(t, source, chosen).Allocation.CurrentReplicas)
	acknowledgeSingleFloor(t, fixture, chosen, 3)

	source.Spec.Decoder.MinReplicas = ptr.To(2)
	source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{{MatchFields: []v1beta1.ClusterSelectorRequirement{
		{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{other}},
	}}}
	source.Generation++
	require.NoError(t, fixture.reconciler.Update(request, source))
	source = fixture.reconcile(t)
	require.Nil(t, source.Status.Placement.Plan.SingleMove)
	member := &v1beta1.InferenceService{}
	require.NoError(t, fixture.workers[chosen].Get(request, client.ObjectKeyFromObject(source), member))
	require.NotNil(t, member.Spec.Decoder.MinReplicas)
	require.Equal(t, 2, *member.Spec.Decoder.MinReplicas)
}

func TestZeroFloorMemberObservation(t *testing.T) {
	type result struct {
		Idle, ScalingDown, Applied bool
		Occupied, Ready, Admitted  int32
	}
	for _, tt := range []struct {
		name string
		edit func(*plannedObservationFixture)
		want result
	}{
		{name: "idle member is applied without admission", want: result{Idle: true, Applied: true}},
		{name: "pending autoscaler demand needs admission", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.Replicas = ptr.To[int32](2) }, want: result{Applied: true, Occupied: 2}},
		{name: "physical cleanup retains the winner", edit: func(f *plannedObservationFixture) {
			f.resources.pods = observationFixture(t).resources.pods
		}, want: result{ScalingDown: true, Applied: true, Occupied: 1}},
		{name: "unmaterialized rollout reservation prevents idle credit", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Status.InstanceStatuses = resourceFixture().ir.Status.InstanceStatuses
			f.resources.addSurge()
		}, want: result{ScalingDown: true, Applied: true}},
		{name: "missing component cannot acknowledge zero", edit: func(f *plannedObservationFixture) { f.resources.ir = nil }},
		{name: "missing decoder cannot acknowledge zero", edit: func(f *plannedObservationFixture) { f.components = append(f.components, v1beta1.DecoderComponent) }},
		{name: "unacknowledged execution policy cannot establish idle member", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.PlacementExecution = nil }},
		{name: "stale guard acknowledgement cannot establish idle member", edit: func(f *plannedObservationFixture) { f.resources.ir.Status.PlacementObservedGeneration-- }},
		{name: "stale parent projection cannot establish idle member", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "2"
		}},
		{name: "terminating service cannot establish idle member", edit: func(f *plannedObservationFixture) {
			f.member.Finalizers = []string{"example.com/cleanup"}
			f.member.DeletionTimestamp = ptr.To(metav1.Now())
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := zeroFloorObservationFixture(t)
			if tt.edit != nil {
				tt.edit(&f)
			}
			objects := []client.Object{f.member}
			if f.resources.ir != nil {
				objects = append(objects, f.resources.ir)
			}
			for i := range f.resources.pods {
				objects = append(objects, &f.resources.pods[i])
			}
			scheme := testScheme(t)
			worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(objects...))
			clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, _ := newPlacer(scheme, clusters, f.source, plannedTestRegistration())
			observed, err := r.observePlannedMember(t.Context(), f.source, f.source.Status.Placement.Candidates[0], f.components)
			if err != nil {
				t.Fatal(err)
			}
			got := result{observed.IdleZeroFloor, observed.ScalingToZero, observed.MemberState.Applied, observed.MemberState.Occupied, observed.Candidate.ReadyReplicas, observed.Candidate.AdmittedReplicas}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func acknowledgeSingleFloor(t *testing.T, f *backendFixture, name string, replicas int32) {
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
		ir.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: strconv.FormatInt(member.Generation, 10)}
		ir.Status.ObservedGeneration, ir.Status.PlacementObservedGeneration = ir.Generation, ir.Generation
		if replicas == 0 {
			ir.Status.InstanceStatuses, ir.Status.ReadyReplicas = nil, 0
		}
		if err := worker.Update(t.Context(), ir); err != nil {
			t.Fatal(err)
		}
	}
	if replicas == 0 {
		pods := &corev1.PodList{}
		if err := worker.List(t.Context(), pods, client.InNamespace(member.Namespace)); err != nil {
			t.Fatal(err)
		}
		for i := range pods.Items {
			if err := worker.Delete(t.Context(), &pods.Items[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// unreadablePodInventory returns a connection to the named member whose Pod
// inventory cannot be listed while its component inventory stays readable, so
// only the planned observation of that member fails.
func unreadablePodInventory(f *backendFixture, name string) workloadcluster.SelectivelyCachingClient {
	unreadable := fakeclient.Wrap(f.t, f.workers[name], fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, fmt.Errorf("inventory unavailable")).OnKind(&corev1.PodList{}))
	return workloadcluster.NewNeverCachingClient(unreadable)
}

func TestSingleZeroFloorWinnerRetention(t *testing.T) {
	for _, tt := range []struct {
		name       string
		pd         bool
		restart    bool
		verified   bool
		edit       func(*testing.T, *backendFixture)
		wantReason string
		wantPhase  v1beta1.PlacementPhase
	}{
		{name: "idle engine retains the committed winner"},
		{name: "idle disaggregated service retains the committed winner", pd: true},
		{name: "restart retains an idle winner", restart: true},
		{name: "unknown inventory after an idle proof keeps the winner Placed", verified: true, wantReason: "AwaitingMemberConvergence", edit: func(_ *testing.T, f *backendFixture) {
			f.connections.m["member-a"] = unreadablePodInventory(f, "member-a")
		}},
		{name: "unknown inventory before any idle proof holds the winner", wantReason: "AwaitingMemberConvergence", wantPhase: v1beta1.PlacementPhaseAdmitting, edit: func(_ *testing.T, f *backendFixture) {
			f.connections.m["member-a"] = unreadablePodInventory(f, "member-a")
		}},
		{name: "stale placement acknowledgement holds the winner", wantReason: "AwaitingMemberConvergence", wantPhase: v1beta1.PlacementPhaseAdmitting, edit: func(t *testing.T, f *backendFixture) {
			ir := &v1beta1.InferenceReplica{}
			key := client.ObjectKey{Namespace: f.source.Namespace, Name: f.source.Name + "-engine"}
			if err := f.workers["member-a"].Get(t.Context(), key, ir); err != nil {
				t.Fatal(err)
			}
			ir.Status.PlacementObservedGeneration--
			if err := f.workers["member-a"].Update(t.Context(), ir); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, tt.pd)
			f.source.Spec.Engine.MinReplicas = ptr.To(0)
			if tt.pd {
				f.source.Spec.Decoder.MinReplicas = ptr.To(0)
			}
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", declaredComponents(f.source)...)
			winner := f.reconcile(t)
			if diff := cmp.Diff("member-a", winner.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			f.reconcile(t)
			acknowledgeSingleFloor(t, f, "member-a", 0)
			if tt.verified {
				if diff := cmp.Diff(v1beta1.PlacementPhasePlaced, f.reconcile(t).Status.Placement.Phase); diff != "" {
					t.Fatalf("idle winner was not proven before the edit (-want +got):\n%s", diff)
				}
			}
			if tt.restart {
				stored := f.reconcile(t)
				f.reconciler, _ = newPlacer(testScheme(t), f.connections, stored, &f.clusters[0], &f.clusters[1])
			}
			if tt.edit != nil {
				tt.edit(t, f)
			}
			f.reconciler.WinnerLostGracePeriod = time.Nanosecond
			for range 3 {
				got := f.reconcile(t)
				if diff := cmp.Diff("member-a", got.Status.Placement.Plan.Winner); diff != "" {
					t.Fatal(diff)
				}
				if tt.wantReason != "" {
					if diff := cmp.Diff(tt.wantReason, got.Status.GetCondition(v1beta1.PlacementConverged).Reason); diff != "" {
						t.Fatal(diff)
					}
				}
				wantPhase := tt.wantPhase
				if wantPhase == "" {
					wantPhase = v1beta1.PlacementPhasePlaced
				}
				if diff := cmp.Diff(wantPhase, got.Status.Placement.Phase); diff != "" {
					t.Fatalf("retained winner phase (-want +got):\n%s", diff)
				}
				loser := &v1beta1.InferenceServiceList{}
				if err := f.workers["member-b"].List(t.Context(), loser); err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(0, len(loser.Items)); diff != "" {
					t.Fatalf("idle winner reopened the race: %s", diff)
				}
			}
		})
	}
}

// TestSingleZeroFloorUnreadableWinnerKeepsPlaced converges an idle Single
// winner, then makes one pass unable to verify its inventory while its
// standing read still succeeds. The pass keeps the Placed phase, the endpoint,
// the readiness verdict and the acknowledged plan, holds convergence on the
// reason, and the next readable pass reconverges. A lost connection is the
// control: its standing read is unknown and keeps the phase on its own.
func TestSingleZeroFloorUnreadableWinnerKeepsPlaced(t *testing.T) {
	for _, tt := range []struct {
		name   string
		unread func(*backendFixture)
		known  bool
	}{
		{name: "unreadable pod inventory", known: true, unread: func(f *backendFixture) { f.connections.m["member-a"] = unreadablePodInventory(f, "member-a") }},
		{name: "unreadable component inventory", known: true, unread: func(f *backendFixture) { f.connections.m["member-a"] = unreadableAllMember(f, "member-a") }},
		{name: "lost connection", unread: func(f *backendFixture) { delete(f.connections.m, "member-a") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := singleFixture(t, false)
			f.source.Spec.Engine.MinReplicas = ptr.To(0)
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", v1beta1.EngineComponent)
			f.reconcile(t)
			f.reconcile(t)
			acknowledgeSingleFloor(t, f, "member-a", 0)
			settled := f.reconcile(t)
			if diff := cmp.Diff(v1beta1.PlacementPhasePlaced, settled.Status.Placement.Phase); diff != "" {
				t.Fatalf("idle winner did not settle as Placed (-want +got):\n%s", diff)
			}
			before := candidateOf(t, settled, "member-a")
			if !before.ObservationKnown || before.AppliedPlanID != settled.Status.Placement.Plan.ID {
				t.Fatalf("idle winner has not acknowledged the accepted plan: %+v", before)
			}
			readyBefore := settled.Status.GetCondition(apis.ConditionReady)

			readable := f.connections.m["member-a"]
			tt.unread(f)
			unknown := f.reconcile(t)
			f.connections.m["member-a"] = readable

			if diff := cmp.Diff(settled.Status.Placement.Plan, unknown.Status.Placement.Plan); diff != "" {
				t.Fatalf("unreadable pass changed the accepted plan (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(v1beta1.PlacementPhasePlaced, unknown.Status.Placement.Phase); diff != "" {
				t.Fatalf("unreadable pass demoted the idle winner (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(settled.Status.URL, unknown.Status.URL); diff != "" {
				t.Fatalf("unreadable pass changed the endpoint (-want +got):\n%s", diff)
			}
			got := candidateOf(t, unknown, "member-a")
			if diff := cmp.Diff(before.AppliedPlanID, got.AppliedPlanID); diff != "" {
				t.Fatalf("unreadable pass blanked the acknowledged plan (-want +got):\n%s", diff)
			}
			// The observation flag follows the standing read; the kept phase never
			// satisfies the winner-applied decision.
			if diff := cmp.Diff(tt.known, got.ObservationKnown); diff != "" {
				t.Fatalf("observation flag (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff("AwaitingMemberConvergence", unknown.Status.GetCondition(v1beta1.PlacementConverged).Reason); diff != "" {
				t.Fatalf("unreadable pass decided on the kept phase (-want +got):\n%s", diff)
			}
			if tt.known {
				ready := unknown.Status.GetCondition(apis.ConditionReady)
				if diff := cmp.Diff([]string{string(readyBefore.Status), readyBefore.Reason}, []string{string(ready.Status), ready.Reason}); diff != "" {
					t.Fatalf("unreadable pass changed the readiness verdict (-want +got):\n%s", diff)
				}
			}
			if err := f.workers["member-b"].Get(t.Context(), client.ObjectKeyFromObject(f.source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
				t.Fatalf("unreadable pass reopened the race: %v", err)
			}

			recovered := f.reconcile(t)
			if diff := cmp.Diff(v1beta1.PlacementPhasePlaced, recovered.Status.Placement.Phase); diff != "" {
				t.Fatalf("readable pass did not keep the idle winner Placed (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(before, candidateOf(t, recovered, "member-a")); diff != "" {
				t.Fatalf("readable pass did not restore the candidate (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSingleZeroFloorMovementRequiresPositiveFloor(t *testing.T) {
	for _, pd := range []bool{false, true} {
		t.Run(fmt.Sprintf("disaggregated=%t", pd), func(t *testing.T) {
			f := singleFixture(t, pd)
			f.source.Spec.Engine.MinReplicas = ptr.To(0)
			if pd {
				f.source.Spec.Decoder.MinReplicas = ptr.To(0)
			}
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			f.reconcile(t)
			seedSingleAdmission(t, f, "member-a", declaredComponents(f.source)...)
			f.reconcile(t)
			source := f.reconcile(t)
			acknowledgeSingleFloor(t, f, "member-a", 3)
			accepted := source.Status.Placement.Plan.DeepCopy()
			source.Spec.Placement.ClusterAffinity = []v1beta1.ClusterAffinityTerm{{MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"member-b"}}}}}
			source.Generation++
			if err := f.reconciler.Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				source = f.reconcile(t)
				if diff := cmp.Diff("PositiveFloorRequired", source.Status.GetCondition(v1beta1.PlacementConverged).Reason); diff != "" {
					t.Fatal(diff)
				}
				if diff := cmp.Diff(accepted, source.Status.Placement.Plan); diff != "" {
					t.Fatalf("blocked move changed authority: %s", diff)
				}
				members := &v1beta1.InferenceServiceList{}
				if err := f.workers["member-b"].List(t.Context(), members); err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(0, len(members.Items)); diff != "" {
					t.Fatal(diff)
				}
			}
			source.Spec.Engine.MinReplicas = ptr.To(2)
			if pd {
				source.Spec.Decoder.MinReplicas = ptr.To(2)
			}
			source.Generation++
			if err := f.reconciler.Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
			source = f.reconcile(t)
			if diff := cmp.Diff("member-a", source.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			if source.Status.Placement.Plan.SingleMove != nil || source.Status.Placement.Plan.PauseSurge {
				t.Fatal("move began before the retained member received its positive floor")
			}
			member := &v1beta1.InferenceService{}
			if err := f.workers["member-a"].Get(t.Context(), client.ObjectKeyFromObject(source), member); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(ptr.To(2), member.Spec.Engine.MinReplicas); diff != "" {
				t.Fatal(diff)
			}
			acknowledgeSingleFloor(t, f, "member-a", 3)
			source = f.reconcile(t)
			if source.Status.Placement.Plan.SingleMove == nil || !source.Status.Placement.Plan.PauseSurge {
				t.Fatal("positive floor did not permit bounded movement")
			}
			if diff := cmp.Diff(int32(2), source.Status.Placement.Candidates[0].Allocation.OriginalReplicas); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}
