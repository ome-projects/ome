package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	isvcadmission "sigs.k8s.io/ome/pkg/webhook/admission/isvc"
)

func workerWithAdmittedURL(t *testing.T, s *runtime.Scheme, host string) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent, true)
	derived.UID = "member-uid"
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	derived.Status.URL = &apis.URL{Scheme: "https", Host: host}
	engineIR := irWithInstances(v1beta1.EngineComponent, true)
	w := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(observedWorkerObjects(derived, engineIR)...).Build()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, cur))
	if cur.Status.URL == nil {
		cur.Status = derived.Status
		require.NoError(t, w.Status().Update(context.Background(), cur))
	}
	return w
}

func workerWithReadyURL(t *testing.T, s *runtime.Scheme, host string, ready int32) client.WithWatch {
	return workerWithReplicaCounts(t, s, host, ready, ready)
}

func workerWithPDReplicaCounts(
	t *testing.T,
	s *runtime.Scheme,
	host string,
	engineAdmitted, engineReady, decoderAdmitted, decoderReady int32,
) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent, true)
	derived.UID = "member-uid"
	declareComponent(derived, v1beta1.DecoderComponent)
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	derived.Status.URL = &apis.URL{Scheme: "https", Host: host}
	if min(engineReady, decoderReady) > 0 && host != "" {
		derived.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	}

	engineInstances := make([]bool, engineAdmitted)
	for i := range engineInstances {
		engineInstances[i] = true
	}
	engineIR := irWithInstances(v1beta1.EngineComponent, engineInstances...)
	engineIR.Status.ReadyReplicas = engineReady

	decoderInstances := make([]bool, decoderAdmitted)
	for i := range decoderInstances {
		decoderInstances[i] = true
	}
	decoderIR := irWithInstances(v1beta1.DecoderComponent, decoderInstances...)
	decoderIR.Status.ReadyReplicas = decoderReady

	return fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		WithObjects(observedWorkerObjects(derived, engineIR, decoderIR)...).Build()
}

func cpReadyCondition(t *testing.T, cp client.Client) *apis.Condition {
	t.Helper()
	o := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, o))
	ready := o.Status.GetCondition(apis.ConditionReady)
	require.NotNil(t, ready)
	return ready
}

func TestWritePlacementProjectsSourceReady(t *testing.T) {
	stableAt := metav1.NewTime(time.Unix(123, 0).UTC())
	servingCandidate := v1beta1.CandidatePlacement{
		Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
		ReadyReplicas: 1, Endpoint: &apis.URL{Scheme: "https", Host: "svc.a.example"},
	}
	tests := []struct {
		name            string
		result          placementResult
		wantStatus      corev1.ConditionStatus
		wantReason      string
		wantMessage     string
		stableReadyTime bool
	}{
		{
			name:       "pending",
			result:     placementResult{phase: v1beta1.PlacementPhasePending},
			wantStatus: corev1.ConditionUnknown, wantReason: placementReadyReasonPending,
			wantMessage: placementReadyMessagePending,
		},
		{
			name: "confirmed placement loss",
			result: placementResult{
				phase: v1beta1.PlacementPhasePending, placementLost: true,
			},
			wantStatus: corev1.ConditionUnknown, wantReason: PlacementReadyReasonLost,
			wantMessage: placementReadyMessageLost,
		},
		{
			name: "admitting",
			result: placementResult{
				phase:      v1beta1.PlacementPhaseAdmitting,
				candidates: []v1beta1.CandidatePlacement{{Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitting}},
			},
			wantStatus: corev1.ConditionUnknown, wantReason: placementReadyReasonAdmitting,
			wantMessage: placementReadyMessageAdmitting,
		},
		{
			name: "placed without a ready endpoint",
			result: placementResult{
				phase: v1beta1.PlacementPhasePlaced,
				candidates: []v1beta1.CandidatePlacement{{
					Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
					ReadyReplicas: 1,
				}},
			},
			wantStatus: corev1.ConditionFalse, wantReason: placementReadyReasonNotReady,
			wantMessage: placementReadyMessageNotReady,
		},
		{
			name: "placed with an unreadable member",
			result: placementResult{
				phase:            v1beta1.PlacementPhasePlaced,
				candidates:       []v1beta1.CandidatePlacement{servingCandidate},
				readinessUnknown: true,
			},
			wantStatus: corev1.ConditionUnknown, wantReason: PlacementReadyReasonUnknown,
			wantMessage: placementReadyMessageUnknown,
		},
		{
			name: "placed and serving",
			result: placementResult{
				phase:      v1beta1.PlacementPhasePlaced,
				candidates: []v1beta1.CandidatePlacement{servingCandidate},
				ready:      true,
			},
			wantStatus: corev1.ConditionTrue, wantReason: placementReadyReasonReady,
			wantMessage: placementReadyMessageReady, stableReadyTime: true,
		},
		{
			name: "failed",
			result: placementResult{
				phase:      v1beta1.PlacementPhaseFailed,
				candidates: []v1beta1.CandidatePlacement{servingCandidate},
			},
			wantStatus: corev1.ConditionFalse, wantReason: placementReadyReasonFailed,
			wantMessage: placementReadyMessageFailed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testScheme(t)
			source := srcISVC("gpu=gb300")
			source.Generation = 7
			unrelated := apis.Condition{
				Type: "ExternalHealth", Status: corev1.ConditionTrue,
				Reason: "PolicyResolved", Message: "policy is usable",
				LastTransitionTime: apis.VolatileTime{Inner: stableAt},
			}
			conditions := apis.Conditions{unrelated}
			if tt.stableReadyTime {
				conditions = append(conditions, apis.Condition{
					Type: apis.ConditionReady, Status: tt.wantStatus,
					Reason: tt.wantReason, Message: tt.wantMessage,
					LastTransitionTime: apis.VolatileTime{Inner: stableAt},
				})
			}
			source.Status.SetConditions(conditions)

			r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, source)
			seeded := &v1beta1.InferenceService{}
			require.NoError(t, cp.Get(context.Background(), client.ObjectKeyFromObject(source), seeded))
			seeded.Status.SetConditions(conditions)
			require.NoError(t, cp.Status().Update(context.Background(), seeded))
			_, err := r.writePlacement(context.Background(), seeded, tt.result)
			require.NoError(t, err)

			got := &v1beta1.InferenceService{}
			require.NoError(t, cp.Get(context.Background(), client.ObjectKeyFromObject(source), got))
			ready := got.Status.GetCondition(apis.ConditionReady)
			require.NotNil(t, ready)
			assert.Equal(t, tt.wantStatus, ready.Status)
			assert.Equal(t, tt.wantReason, ready.Reason)
			assert.Equal(t, tt.wantMessage, ready.Message)
			assert.Equal(t, int64(7), got.Status.ObservedGeneration)

			preserved := got.Status.GetCondition(unrelated.Type)
			require.NotNil(t, preserved)
			assert.Equal(t, unrelated.Type, preserved.Type)
			assert.Equal(t, unrelated.Status, preserved.Status)
			assert.Equal(t, unrelated.Reason, preserved.Reason)
			assert.Equal(t, unrelated.Message, preserved.Message)
			assert.True(t, preserved.LastTransitionTime.Inner.Equal(&stableAt),
				"an unrelated condition must be preserved")
			if tt.stableReadyTime {
				assert.True(t, ready.LastTransitionTime.Inner.Equal(&stableAt),
					"an unchanged Ready verdict must preserve LastTransitionTime")
			}
		})
	}
}

func TestPlacementCandidateServingRequiresReadyIngress(t *testing.T) {
	derived := srcISVC("gpu=gb300")
	candidate := v1beta1.CandidatePlacement{
		Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
		ReadyReplicas: 1, Endpoint: &apis.URL{Scheme: "https", Host: "svc.a.example"},
	}
	assert.False(t, placementCandidateServing(derived, candidate),
		"a rendered URL and ready replicas do not prove that ingress is programmed")

	derived.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionTrue})
	assert.True(t, placementCandidateServing(derived, candidate))
}

func TestReconcile_NoCandidate(t *testing.T) {
	s := testScheme(t)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"), readyWC("cloud-a", map[string]string{"gpu": "h100"}))
	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
}

func TestReconcile_FansOutToAllCandidates(t *testing.T) {
	s := testScheme(t)
	wa, wb := emptyWorker(s), emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.True(t, hasDerived(t, wa), "derived on a")
	assert.True(t, hasDerived(t, wb), "derived on b")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	assert.Empty(t, p.Cluster)
	assert.Len(t, p.Candidates, 2)
	for _, candidate := range p.Candidates {
		assert.Equal(t, v1beta1.CandidatePhaseAdmitting, candidate.Phase)
	}
}

// TestReconcile_AdmittingRequeuesAtPollCadence guards the convergence bug where an
// race in progress requeued at the long steady-state safety backstop
// (DefaultStatusSafetyRequeue, 10m) instead of the fast poll cadence. With the
// status funnel off (the default), that backstop is the only re-trigger, so the
// winner is not observed until it fires — admission appears stuck. Admitting must
// re-poll at r.requeue() (the harness's 1s).
func TestReconcile_AdmittingRequeuesAtPollCadence(t *testing.T) {
	s := testScheme(t)
	wa, wb := emptyWorker(s), emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	require.Equal(t, v1beta1.PlacementPhaseAdmitting, cpPlacement(t, cp).Phase)
	assert.Equal(t, time.Second, res.RequeueAfter,
		"admitting must requeue at the poll cadence, not the steady-state backstop")
	assert.Less(t, res.RequeueAfter, DefaultStatusSafetyRequeue)
}

func TestReconcile_FirstAdmittedWinsAndDeletesLosers(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithAdmittedDerived(t, s) // b already admitted -> winner
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "b", p.Cluster)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.False(t, hasDerived(t, wa), "loser a's derived deleted")
	assert.True(t, hasDerived(t, wb), "winner b's derived kept")
}

func TestReconcile_SinglePublishesWinnerReplicaCounts(t *testing.T) {
	s := testScheme(t)
	worker := workerWithReplicaCounts(t, s, "svc.a.example", 4, 2)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	placement := cpPlacement(t, cp)
	require.NotNil(t, placement)
	require.Len(t, placement.Candidates, 1)
	assert.Equal(t, int32(4), placement.Candidates[0].AdmittedReplicas)
	assert.Equal(t, int32(2), placement.Candidates[0].ReadyReplicas)
}

func TestReconcile_SinglePublishesPDReplicaMinimum(t *testing.T) {
	s := testScheme(t)
	worker := workerWithPDReplicaCounts(t, s, "svc.a.example", 4, 3, 2, 1)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	r, cp := newPlacer(s, clusters, isvc, readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	placement := cpPlacement(t, cp)
	require.NotNil(t, placement)
	require.Len(t, placement.Candidates, 1)
	assert.Equal(t, int32(2), placement.Candidates[0].AdmittedReplicas)
	assert.Equal(t, int32(1), placement.Candidates[0].ReadyReplicas)
}

func TestReconcile_StickyWinner(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithAdmittedDerived(t, s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "b", p.Cluster)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.False(t, hasDerived(t, wa), "sticky winner must NOT fan out to a")
	assert.True(t, hasDerived(t, wb))
}

func TestReconcile_SingleRefreshesStickyWinnerReplicaCounts(t *testing.T) {
	s := testScheme(t)
	worker := workerWithReplicaCounts(t, s, "svc.a.example", 5, 3)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a",
		Phase:   v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	r, cp := newPlacer(s, clusters, isvc, readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	placement := cpPlacement(t, cp)
	require.NotNil(t, placement)
	require.Len(t, placement.Candidates, 1)
	assert.Equal(t, int32(5), placement.Candidates[0].AdmittedReplicas)
	assert.Equal(t, int32(3), placement.Candidates[0].ReadyReplicas)
}

// A confirmed gap retains only the winner identity during grace. Routing
// evidence is cleared immediately while re-racing remains held.
func TestReconcile_WinnerLostWithinGraceHolds(t *testing.T) {
	s := testScheme(t)
	wa, wb := emptyWorker(s), emptyWorker(s) // b's derived is GONE (winner lost)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute // non-trivial: first pass is within grace

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "requeues to re-check after grace")

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "b", p.Cluster, "winner held during grace")
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
	assert.Empty(t, p.Candidates, "an absent derived is not an active candidate")
	ready := cpReadyCondition(t, cp)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonLost, ready.Reason)
	assert.False(t, hasDerived(t, wa), "must NOT re-fan-out to a within grace")
}

func TestReconcile_RemovedWinnerClusterRetainsOnlyIdentityDuringGrace(t *testing.T) {
	s := testScheme(t)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced, Endpoint: apis.HTTPS("stale.example.com"),
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("stale.example.com"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	isvc.Status.URL = apis.HTTPS("stale.example.com")
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc)
	r.WinnerLostGracePeriod = time.Minute

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "a", p.Cluster)
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
	assert.Empty(t, p.Candidates, "a removed WorkloadCluster has no active candidate")
	assert.Nil(t, cpStatusURL(t, cp))
	ready := cpReadyCondition(t, cp)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonLost, ready.Reason)
}

func TestReconcile_RemovedWinnerClusterRetainsLossProvenanceAfterGrace(t *testing.T) {
	s := testScheme(t)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("stale.example.com"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc)
	r.WinnerLostGracePeriod = time.Minute
	r.winnerLostSince.Store(isvc.UID, time.Now().Add(-2*time.Minute))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "a", p.Cluster, "the last-winner identity preserves loss provenance")
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
	assert.Empty(t, p.Candidates)
	assert.Nil(t, p.Endpoint)
	ready := cpReadyCondition(t, cp)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonLost, ready.Reason)
}

func TestReconcile_LostWinnerBecomesUnknownWhenMemberReadFails(t *testing.T) {
	s := testScheme(t)
	workers := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(emptyWorker(s)),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("stale.example.com"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	r, cp := newPlacer(s, workers, isvc, readyWC("a", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Equal(t, PlacementReadyReasonLost, cpReadyCondition(t, cp).Reason)

	workers.m["a"] = workloadcluster.NewNeverCachingClient(getFailClient{WithWatch: emptyWorker(s)})
	for range 2 {
		_, err = r.Reconcile(context.Background(), req())
		require.NoError(t, err)
		p := cpPlacement(t, cp)
		require.NotNil(t, p)
		assert.Equal(t, "a", p.Cluster)
		assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
		assert.Empty(t, p.Candidates)
		assert.Equal(t, PlacementReadyReasonUnknown, cpReadyCondition(t, cp).Reason)
	}
}

// Once the winner-lost grace window has elapsed (the derived stayed gone), the
// controller gives up on the winner and re-races: it
// clears the winner and re-fans-out to every candidate.
func TestReconcile_ReplaceOnWinnerLostAfterGrace(t *testing.T) {
	s := testScheme(t)
	wa, wb := emptyWorker(s), emptyWorker(s) // b's derived is GONE (winner lost)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute
	// Pre-seed the grace clock so the window is already elapsed on this pass.
	r.winnerLostSince.Store(isvc.UID, time.Now().Add(-2*time.Minute))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Empty(t, p.Cluster, "lost winner cleared after grace")
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	assert.True(t, hasDerived(t, wa), "re-fanned out to a")
	assert.True(t, hasDerived(t, wb), "re-fanned out to b")
	// Marker cleared once re-raced.
	_, ok := r.winnerLostSince.Load(isvc.UID)
	assert.False(t, ok, "grace marker cleared after re-race")
}

// workerWithUnadmittedDerived returns a worker whose derived ISVC exists but
// whose engine IR reports NO admitted instance — the shape of a winner that
// Kueue preempted (pods evicted back behind the admission gate).
func workerWithUnadmittedDerived(t *testing.T, s *runtime.Scheme) client.WithWatch {
	t.Helper()
	derived := isvcWithInstances(v1beta1.EngineComponent)
	derived.UID = "member-uid"
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	engineIR := irWithInstances(v1beta1.EngineComponent, false) // present, NOT admitted
	return fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(observedWorkerObjects(derived, engineIR)...).Build()
}

func TestReconcile_WinnerLostAdmissionWithinGraceHolds(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithUnadmittedDerived(t, s) // b's derived present but de-admitted (preempted)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute // first pass arms the clock, within window

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "requeues to re-check after grace")

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "b", p.Cluster, "winner held during grace")
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	require.Len(t, p.Candidates, 1)
	assert.Nil(t, p.Candidates[0].Endpoint)
	assert.Zero(t, p.Candidates[0].ReadyReplicas)
	assert.False(t, hasDerived(t, wa), "must NOT re-fan-out to a while within grace")
}

func TestReconcile_WinnerLostAdmissionReRacesAfterGrace(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithUnadmittedDerived(t, s) // b's derived present but de-admitted (preempted)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute
	// Pre-seed the grace clock so the window is already elapsed on this pass.
	r.winnerLostSince.Store(isvc.UID, time.Now().Add(-2*time.Minute))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Empty(t, p.Cluster, "de-admitted winner cleared after grace")
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	assert.True(t, hasDerived(t, wa), "re-fanned out to a after grace")
	_, ok := r.winnerLostSince.Load(isvc.UID)
	assert.False(t, ok, "grace marker cleared after re-race")
}

func TestReconcile_WinnerFailedSurfacesFailed(t *testing.T) {
	s := testScheme(t)
	// b's derived ISVC reports an engine instance Phase=Failed.
	derivedFailed := isvcWithPhases(v1beta1.EngineComponent, v1beta1.OMENativeInstanceFailed)
	derivedFailed.Namespace = "prod"
	derivedFailed.Name = "svc"
	derivedFailed.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	// The reconcile reads the Failed phase from the authoritative IR on the
	// worker cluster; seed it alongside the derived ISVC.
	failedIR := irWithPhases(v1beta1.EngineComponent, v1beta1.OMENativeInstanceFailed)
	wb := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		WithObjects(derivedFailed, failedIR).Build()
	// Ensure the failed status is persisted.
	cur := &v1beta1.InferenceService{}
	require.NoError(t, wb.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, cur))
	cur.Status = derivedFailed.Status
	require.NoError(t, wb.Status().Update(context.Background(), cur))

	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc, readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseFailed, p.Phase, "placement escalated to Failed")
	assert.Equal(t, "b", p.Cluster, "failed cluster recorded")
	assert.True(t, hasDerived(t, wb), "failed derived kept (not deleted)")
}

func TestReconcile_StickyWinnerSweepsStrayLoser(t *testing.T) {
	s := testScheme(t)
	// a is connected and carries a STRAY derived (origin-labeled), not in status.
	wa := fake.NewClientBuilder().WithScheme(s).WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod", UID: "stray-uid", Labels: map[string]string{PlacementOriginLabel: "uid-1"}},
	}).Build()
	wb := workerWithAdmittedDerived(t, s) // winner b, admitted
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}}, // a is NOT listed
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.False(t, hasDerived(t, wa), "stray derived on non-winner cluster a must be swept even though it's not in status.Candidates")
	assert.True(t, hasDerived(t, wb), "winner b kept")
	p := cpPlacement(t, cp)
	assert.Equal(t, "b", p.Cluster)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
}

func TestReconcile_DeleteRemovesDerivedEverywhere(t *testing.T) {
	s := testScheme(t)
	wa := fake.NewClientBuilder().WithScheme(s).WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod", UID: "stray-uid", Labels: map[string]string{PlacementOriginLabel: "uid-1"}},
	}).Build()
	wb := fake.NewClientBuilder().WithScheme(s).WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod", UID: "stray-uid", Labels: map[string]string{PlacementOriginLabel: "uid-1"}},
	}).Build()
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b",
		Candidates: []v1beta1.CandidatePlacement{
			{Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitting}, {Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted},
		},
	}
	r, cp := newPlacer(s, clusters, isvc)

	require.NoError(t, cp.Delete(context.Background(), isvc)) // finalizer -> DeletionTimestamp

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.False(t, hasDerived(t, wa), "derived removed from a")
	assert.False(t, hasDerived(t, wb), "derived removed from b")
	got := &v1beta1.InferenceService{}
	err = cp.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got)
	assert.True(t, apierrors.IsNotFound(err), "CP ISVC gone after finalizer cleared")
}

// createFailClient wraps a fake client but fails every Create (simulates a
// cluster that rejects the derived ISVC).
type createFailClient struct {
	client.WithWatch
}

func (c createFailClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return apierrors.NewInternalError(errors.New("create rejected"))
}

func TestReconcile_FanOutPartialFailureStillRaces(t *testing.T) {
	s := testScheme(t)
	// a rejects Create; b accepts.
	wa := createFailClient{WithWatch: fake.NewClientBuilder().WithScheme(s).Build()}
	wb := emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err, "one bad cluster must not fail the whole reconcile")

	assert.True(t, hasDerived(t, wb), "healthy cluster b still got the derived")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
}

func TestReconcile_PublishesEndpointWhenAdmitted(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithAdmittedURL(t, s, "svc.prod.b.example")
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Equal(t, "b", p.Cluster)
	require.NotNil(t, p.Endpoint)
	assert.Equal(t, "svc.prod.b.example", p.Endpoint.Host)
	u := cpStatusURL(t, cp)
	require.NotNil(t, u)
	assert.Equal(t, "svc.prod.b.example", u.Host)

	// The winner's per-candidate Endpoint is populated too (the per-member model
	// All/Split build on; in Single the top-level Endpoint stays authoritative).
	winner := candidatesByCluster(p.Candidates)["b"]
	require.NotNil(t, winner.Allocation)
	assert.Positive(t, winner.Allocation.DesiredReplicas)
	require.NotNil(t, winner.Endpoint)
	assert.Equal(t, "svc.prod.b.example", winner.Endpoint.Host)
	for _, candidate := range p.Candidates {
		if candidate.Cluster != "b" {
			assert.Zero(t, candidate.Allocation.DesiredReplicas)
		}
	}
}

func TestReconcile_PlacedButNoEndpointYet(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithAdmittedDerived(t, s) // admitted, but NO status.url
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Nil(t, p.Endpoint)
	assert.Nil(t, cpStatusURL(t, cp))
}

func TestReconcile_ClearsEndpointOnWinnerLost(t *testing.T) {
	s := testScheme(t)
	wa, wb := emptyWorker(s), emptyWorker(s) // b's derived GONE
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	oldURL := &apis.URL{Scheme: "https", Host: "old.example"}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced, Endpoint: oldURL,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	isvc.Status.URL = oldURL
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute
	// Expire grace so this pass also exercises the re-race path after clearing
	// the missing winner's endpoint.
	r.winnerLostSince.Store(isvc.UID, time.Now().Add(-2*time.Minute))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	assert.Nil(t, p.Endpoint)
	assert.Nil(t, cpStatusURL(t, cp))
}

func TestReconcile_ConfirmedWinnerGapClearsRoutingWithinGrace(t *testing.T) {
	s := testScheme(t)
	wb := emptyWorker(s) // b's derived GONE this pass (transient)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	oldURL := &apis.URL{Scheme: "https", Host: "svc.prod.b.example"}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced, Endpoint: oldURL,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	isvc.Status.URL = oldURL
	r, cp := newPlacer(s, clusters, isvc, readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Minute // within grace on first pass

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
	assert.Equal(t, "b", p.Cluster, "grace retains the winner identity")
	assert.Empty(t, p.Candidates, "a confirmed absence is not an active candidate")
	assert.Nil(t, p.Endpoint)
	assert.Nil(t, cpStatusURL(t, cp))
	ready := cpReadyCondition(t, cp)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonLost, ready.Reason)
}

func TestReconcile_ObservedEndpointRemovalClearsSourceURL(t *testing.T) {
	s := testScheme(t)
	wb := workerWithAdmittedDerived(t, s) // admitted, NO status.url this pass
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	prior := &apis.URL{Scheme: "https", Host: "svc.prod.b.example"}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced, Endpoint: prior,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	isvc.Status.URL = prior
	r, cp := newPlacer(s, clusters, isvc, readyWC("b", map[string]string{"gpu": "gb300"}))

	// The newPlacer fake client should persist the initial status, but ensure it:
	got := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got))
	if got.Status.URL == nil || got.Status.Placement == nil {
		got.Status = isvc.Status
		require.NoError(t, cp.Status().Update(context.Background(), got))
	}

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Nil(t, p.Endpoint)
	assert.Nil(t, cpStatusURL(t, cp))
}

func TestReconcile_TerminalWinnerClearsRouting(t *testing.T) {
	s := testScheme(t)
	// derived: engine instance Failed, but a status.url is present.
	derived := isvcWithPhases(v1beta1.EngineComponent, v1beta1.OMENativeInstanceFailed)
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	derived.Status.URL = &apis.URL{Scheme: "https", Host: "svc.prod.b.example"}
	failedIR := irWithPhases(v1beta1.EngineComponent, v1beta1.OMENativeInstanceFailed)
	wb := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).WithObjects(derived, failedIR).Build()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, wb.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, cur))
	if cur.Status.URL == nil {
		cur.Status = derived.Status
		require.NoError(t, wb.Status().Update(context.Background(), cur))
	}
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc, readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseFailed, p.Phase)
	assert.Nil(t, p.Endpoint)
	assert.Nil(t, cpStatusURL(t, cp))
}

func TestEndpointFor_NilSafe(t *testing.T) {
	assert.Nil(t, endpointFor(nil))
	assert.Nil(t, endpointFor(&v1beta1.InferenceService{}))
}

// deleteFailClient fails every Delete (simulates a cluster that errors on
// loser cleanup).
type deleteFailClient struct {
	client.WithWatch
}

func (c deleteFailClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return apierrors.NewInternalError(errors.New("delete rejected"))
}

// getFailClient fails every Get (simulates a transient remote read error).
type getFailClient struct {
	client.WithWatch
}

func (c getFailClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return apierrors.NewInternalError(errors.New("get rejected"))
}

type hangingGetClient struct {
	client.WithWatch
}

func (c hangingGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	<-ctx.Done()
	return ctx.Err()
}

// failIRGetAfterClient allows a fixed number of authoritative IR reads, then
// fails later reads while recording successful remote updates.
type failIRGetAfterClient struct {
	client.WithWatch
	successfulIRGets int
	irGets           int
	updates          int
}

func (c *failIRGetAfterClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.InferenceReplica); ok {
		c.irGets++
		if c.irGets > c.successfulIRGets {
			return apierrors.NewInternalError(errors.New("IR get rejected"))
		}
	}
	return c.WithWatch.Get(ctx, key, obj, opts...)
}

func (c *failIRGetAfterClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	c.updates++
	return c.WithWatch.Update(ctx, obj, opts...)
}

type mutationCountingClient struct {
	client.WithWatch
	mutations *int
}

func (c mutationCountingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	(*c.mutations)++
	return c.WithWatch.Create(ctx, obj, opts...)
}

func (c mutationCountingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	(*c.mutations)++
	return c.WithWatch.Update(ctx, obj, opts...)
}

func (c mutationCountingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	(*c.mutations)++
	return c.WithWatch.Patch(ctx, obj, patch, opts...)
}

func (c mutationCountingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	(*c.mutations)++
	return c.WithWatch.Delete(ctx, obj, opts...)
}

// foreignDerived builds a same-named ISVC NOT created by this control plane (no
// origin label, or an origin label for a different source UID).
func foreignDerived(originUID string) *v1beta1.InferenceService {
	o := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "prod"}}
	if originUID != "" {
		o.Labels = map[string]string{PlacementOriginLabel: originUID}
	}
	return o
}

// Cross-tenant data-loss guard: the loser sweep must NOT delete a same-named
// ISVC on a connected NON-candidate cluster that this control plane did not
// derive. deleteLosers sweeps only candidate clusters and deleteDerivedOn is
// origin-guarded, so a user's same-named ISVC on an unrelated connected
// cluster survives.
func TestReconcile_LoserSweepDoesNotTouchForeignISVCOnNonCandidate(t *testing.T) {
	s := testScheme(t)
	// "other" is connected but NOT a candidate (label does not match the
	// selector) and carries a user-created same-named ISVC with no origin label.
	wOther := fake.NewClientBuilder().WithScheme(s).WithObjects(foreignDerived("")).Build()
	wb := workerWithAdmittedDerived(t, s) // winner (candidate)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"other": workloadcluster.NewNeverCachingClient(wOther),
		"b":     workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("other", map[string]string{"gpu": "h100"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.True(t, hasDerived(t, wOther), "foreign same-named ISVC on non-candidate connected cluster must NOT be deleted")
	assert.True(t, hasDerived(t, wb), "winner kept")
	assert.Equal(t, "b", cpPlacement(t, cp).Cluster)
}

// Even on a candidate (loser) cluster, an object derived from a
// DIFFERENT source UID must survive the origin-guarded sweep.
func TestReconcile_LoserSweepDoesNotDeleteOtherSourceDerived(t *testing.T) {
	s := testScheme(t)
	// a is a candidate and holds an ISVC derived from a different source.
	wa := fake.NewClientBuilder().WithScheme(s).WithObjects(foreignDerived("some-other-uid")).Build()
	wb := workerWithAdmittedDerived(t, s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	// Make this a sticky-winner pass so a's foreign object is only ever subject
	// to the loser sweep (not adopted by a fan-out CreateOrUpdate).
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, _ := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.True(t, hasDerived(t, wa), "derived owned by a different source UID must NOT be deleted")
}

// Bug: deleteLosers must tolerate a per-cluster delete failure instead of
// aborting the whole reconcile on the first error.
func TestReconcile_LoserCleanupToleratesPerClusterError(t *testing.T) {
	s := testScheme(t)
	// a holds OUR stray derived but errors on Delete; the reconcile must still
	// succeed (place the winner) rather than abort.
	wa := deleteFailClient{WithWatch: fake.NewClientBuilder().WithScheme(s).
		WithObjects(&v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod", Labels: map[string]string{PlacementOriginLabel: "uid-1"}}}).Build()}
	wb := workerWithAdmittedDerived(t, s) // winner
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err, "a single loser-cluster delete error must not abort the reconcile")
	assert.Equal(t, v1beta1.PlacementPhasePlaced, cpPlacement(t, cp).Phase)
	assert.Equal(t, "b", cpPlacement(t, cp).Cluster)
}

// Bug: a transient remote GET error in the sticky-winner path must hold the
// existing placement and requeue, not abort and not re-race.
func TestReconcile_StickyWinnerTransientGetHoldsPlacement(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := getFailClient{WithWatch: emptyWorker(s)} // winner's GET fails transiently
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err, "transient remote GET error must not abort the reconcile")
	assert.Positive(t, res.RequeueAfter, "should requeue to retry")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "b", p.Cluster, "existing placement held")
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.False(t, hasDerived(t, wa), "must NOT re-race / fan out to a on a transient read error")
}

// Bug: placeOn must merge control-plane-owned metadata onto the derived rather
// than clobbering worker-added labels/annotations every poll.
func TestPlaceOn_PreservesWorkerMetadata(t *testing.T) {
	s := testScheme(t)
	// Pre-existing derived that IS ours (carries the origin marker) plus a
	// worker-added label + annotation the worker reconciler stamped on it.
	existing := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "svc", Namespace: "prod", UID: "member-uid",
		Labels:      map[string]string{"worker.io/managed": "yes", PlacementOriginLabel: "uid-1"},
		Annotations: map[string]string{"worker.io/state": "bookkeeping"},
	}}
	w := fake.NewClientBuilder().WithScheme(s).WithObjects(existing, backendTestRuntime()).Build()
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(w),
	}}
	r, _ := newPlacer(s, clusters, srcISVC(""), readyWC("a", nil))

	require.NoError(t, r.placeOn(context.Background(), "a", srcISVC(""), false))

	got := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got))
	assert.Equal(t, "yes", got.Labels["worker.io/managed"], "worker label preserved")
	assert.Equal(t, "bookkeeping", got.Annotations["worker.io/state"], "worker annotation preserved")
	assert.Equal(t, "uid-1", got.Labels[PlacementOriginLabel], "control-plane origin label set")
}

// Bug (cross-tenant data loss): placeOn must NOT overwrite a same-named ISVC on
// the candidate cluster that is NOT a derived of this control plane (a user's
// own ISVC, or another control plane's object). The apply must abort — leaving
// the foreign object's Spec untouched and unstamped — mirroring the origin guard
// already on the delete path.
func TestPlaceOn_RefusesToClobberForeignISVC(t *testing.T) {
	s := testScheme(t)
	// A foreign object: same name/namespace, NO origin markers, a distinct Spec.
	foreign := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod", UID: "member-uid",
			Labels:      map[string]string{"owner": "some-user"},
			Annotations: map[string]string{"note": "hand-rolled"},
		},
		Spec: v1beta1.InferenceServiceSpec{
			Router: &v1beta1.RouterSpec{Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "user-container", Image: "user-img"}}},
		},
	}
	w := fake.NewClientBuilder().WithScheme(s).WithObjects(foreign, backendTestRuntime()).Build()
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(w),
	}}
	r, _ := newPlacer(s, clusters, srcISVC(""), readyWC("a", nil))

	err := r.placeOn(context.Background(), "a", srcISVC(""), false)
	require.Error(t, err, "placeOn must refuse to clobber a foreign same-named ISVC")

	got := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got))
	// Foreign Spec is unchanged: still the user's router, no engine stamped in.
	assert.NotNil(t, got.Spec.Router, "foreign Spec preserved (router intact)")
	assert.Nil(t, got.Spec.Engine, "foreign Spec preserved (no engine grafted on)")
	// No origin markers stamped onto the foreign object.
	assert.Empty(t, got.Labels[PlacementOriginLabel], "origin label not stamped on foreign object")
	assert.Empty(t, got.Annotations[PlacementOriginUIDAnnotation], "origin annotation not stamped on foreign object")
	assert.Equal(t, "some-user", got.Labels["owner"], "foreign label untouched")
}

// placeOn must update OUR OWN existing derived (origin marker present) normally,
// without erroring — the guard distinguishes our derived from a foreign object.
func TestPlaceOn_UpdatesOwnDerived(t *testing.T) {
	s := testScheme(t)
	existing := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "svc", Namespace: "prod", UID: "member-uid",
		Labels: map[string]string{PlacementOriginLabel: "uid-1"},
	}}
	w := fake.NewClientBuilder().WithScheme(s).WithObjects(existing, backendTestRuntime()).Build()
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(w),
	}}
	r, _ := newPlacer(s, clusters, srcISVC(""), readyWC("a", nil))

	require.NoError(t, r.placeOn(context.Background(), "a", srcISVC(""), false), "re-apply of our own derived must succeed")

	got := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got))
	assert.NotNil(t, got.Spec.Engine, "desired Spec applied to our derived")
	assert.Equal(t, "uid-1", got.Labels[PlacementOriginLabel], "origin label retained")
}

// placeOn must create the derived when no object exists on the candidate.
func TestPlaceOn_CreatesWhenAbsent(t *testing.T) {
	s := testScheme(t)
	w := emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(w),
	}}
	r, _ := newPlacer(s, clusters, srcISVC(""), readyWC("a", nil))

	require.NoError(t, r.placeOn(context.Background(), "a", srcISVC(""), false), "first-time create must succeed")

	got := &v1beta1.InferenceService{}
	require.NoError(t, w.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got))
	assert.NotNil(t, got.Spec.Engine, "derived created with desired Spec")
	assert.Equal(t, "uid-1", got.Labels[PlacementOriginLabel], "origin label stamped on created derived")
}

// Bug: reconcileDelete must NOT remove the finalizer while a connected cluster
// still holds our derived because its delete errored (would orphan it). It
// requeues instead.
func TestReconcileDelete_HoldsFinalizerWhenConnectedDeleteFails(t *testing.T) {
	s := testScheme(t)
	wa := deleteFailClient{WithWatch: fake.NewClientBuilder().WithScheme(s).
		WithObjects(&v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod", Labels: map[string]string{PlacementOriginLabel: "uid-1"}}}).Build()}
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	r, cp := newPlacer(s, clusters, isvc, readyWC("a", map[string]string{"gpu": "gb300"}))
	require.NoError(t, cp.Delete(context.Background(), isvc)) // -> DeletionTimestamp (finalizer present)

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "should requeue to retry teardown")

	got := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "svc"}, got))
	assert.Contains(t, got.Finalizers, PlacementFinalizer, "finalizer held while connected cluster still holds derived")
}

// An unreadable winner is unknown rather than lost. It does not arm the grace
// clock, which tracks confirmed absence or loss of admission, and it cannot
// trigger a re-race or loser sweep even with a near-zero grace.
func TestReconcile_StickyWinnerDisconnectedHoldsWithoutArmingGrace(t *testing.T) {
	s := testScheme(t)
	// Winner "b" is a Ready candidate WorkloadCluster but is NOT in the connected
	// client set (transport flap): ClientFor("b") -> (nil, false).
	wa := emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced, Endpoint: apis.HTTPS("svc.b.example"),
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("svc.b.example"), AdmittedReplicas: 3, ReadyReplicas: 3,
		}},
	}
	isvc.Status.URL = apis.HTTPS("svc.b.example")
	isvc.Status.SetCondition(apis.ConditionReady, &apis.Condition{
		Status: corev1.ConditionTrue, Reason: placementReadyReasonReady,
	})
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	r.WinnerLostGracePeriod = time.Nanosecond // even a ~zero grace must not re-race a disconnected winner

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "disconnected winner: hold and requeue")

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "b", p.Cluster, "disconnected winner held, not cleared")
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	require.Len(t, p.Candidates, 1)
	assert.Zero(t, p.Candidates[0].ReadyReplicas)
	assert.Equal(t, int32(3), p.Candidates[0].AdmittedReplicas)
	require.NotNil(t, p.Candidates[0].Endpoint)
	got := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), req().NamespacedName, got))
	ready := got.Status.GetCondition(apis.ConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonUnknown, ready.Reason)
	assert.False(t, hasDerived(t, wa), "must NOT re-race / fan out to a on a disconnected winner")
	_, armed := r.winnerLostSince.Load(isvc.UID)
	assert.False(t, armed, "grace clock must NOT be armed for a disconnected winner")
}

func TestReconcile_DisconnectedLegacySingleSynthesizesZeroReadyCandidate(t *testing.T) {
	s := testScheme(t)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced, Endpoint: apis.HTTPS("svc.a.example"),
	}
	isvc.Status.URL = apis.HTTPS("svc.a.example")
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, "a", p.Candidates[0].Cluster)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, p.Candidates[0].Phase)
	assert.Zero(t, p.Candidates[0].ReadyReplicas)
	require.NotNil(t, p.Candidates[0].Endpoint)
}

func TestReconcile_DisconnectedLegacyCandidateInheritsTopLevelEndpoint(t *testing.T) {
	s := testScheme(t)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Endpoint: apis.HTTPS("svc.a.example"),
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			AdmittedReplicas: 2, ReadyReplicas: 1,
		}},
	}
	isvc.Status.URL = apis.HTTPS("svc.a.example")
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	require.Len(t, p.Candidates, 1)
	require.NotNil(t, p.Candidates[0].Endpoint)
	assert.Equal(t, "svc.a.example", p.Candidates[0].Endpoint.Host)
	assert.Equal(t, int32(2), p.Candidates[0].AdmittedReplicas)
	assert.Zero(t, p.Candidates[0].ReadyReplicas)
	require.NotNil(t, p.Endpoint)
	assert.Equal(t, "svc.a.example", p.Endpoint.Host)
}

func TestReconcile_StandingObservationHasPerMemberDeadline(t *testing.T) {
	s := testScheme(t)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("svc.a.example"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	worker := hangingGetClient{WithWatch: emptyWorker(s)}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}, isvc, readyWC("a", map[string]string{"gpu": "gb300"}))
	r.PlaceTimeout = 25 * time.Millisecond

	started := time.Now()
	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Less(t, time.Since(started), time.Second)
	assert.Positive(t, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	require.Len(t, p.Candidates, 1)
	assert.Zero(t, p.Candidates[0].ReadyReplicas)
	ready := cpReadyCondition(t, cp)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonUnknown, ready.Reason)
}

// Once the winner reappears, its pending grace marker is cleared so another
// disappearance starts a fresh window.
func TestReconcile_StickyWinnerPresentClearsGraceMarker(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	wb := workerWithAdmittedDerived(t, s) // present + admitted
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	// Pre-seed a stale grace marker (as if the derived had briefly vanished).
	r.winnerLostSince.Store(isvc.UID, time.Now())

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.Equal(t, v1beta1.PlacementPhasePlaced, cpPlacement(t, cp).Phase)
	_, ok := r.winnerLostSince.Load(isvc.UID)
	assert.False(t, ok, "grace marker cleared once derived is present again")
}

// Fault isolation: a candidate that is NOT in the connected snapshot is
// skipped during fan-out — its absence must not block placing on the connected
// candidates, and the placement still proceeds to Admitting.
func TestReconcile_FanOutSkipsDisconnectedCandidate(t *testing.T) {
	s := testScheme(t)
	// Both "a" and "b" are Ready candidates, but only "a" is connected.
	wa := emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err, "a disconnected candidate must not fail the reconcile")

	assert.True(t, hasDerived(t, wa), "connected candidate a got the derived")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
}

// Fleet readiness is sampled, so an established placement must survive a pass
// that observes zero Ready clusters: publishing Pending there would clear the
// winner, candidates and endpoint and deroute still-serving traffic.
func TestReconcile_NoReadyClustersPreservesLastKnownPlacement(t *testing.T) {
	s := testScheme(t)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced, Endpoint: apis.HTTPS("svc.a.example"),
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted, Endpoint: apis.HTTPS("svc.a.example")}},
	}
	isvc.Status.URL = apis.HTTPS("svc.a.example")
	wc := readyWC("a", map[string]string{"gpu": "gb300"})
	wc.Status.Conditions[0].Status = metav1.ConditionFalse
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc, wc)

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Equal(t, "a", p.Cluster)
	require.NotNil(t, cpStatusURL(t, cp))
	assert.Equal(t, "svc.a.example", cpStatusURL(t, cp).Host)
}

func TestReconcile_NoReadyClustersRefreshesStandingMember(t *testing.T) {
	s := testScheme(t)
	worker := workerWithReplicaCounts(t, s, "fresh.example.com", 4, 2)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced, Endpoint: apis.HTTPS("stale.example.com"),
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("stale.example.com"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	isvc.Status.URL = apis.HTTPS("stale.example.com")
	wc := readyWC("a", map[string]string{"gpu": "gb300"})
	wc.Status.Conditions[0].Status = metav1.ConditionFalse
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}, isvc, wc)

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, int32(4), p.Candidates[0].AdmittedReplicas)
	assert.Equal(t, int32(2), p.Candidates[0].ReadyReplicas)
	assert.Equal(t, "fresh.example.com", p.Candidates[0].Endpoint.Host)
	assert.Equal(t, "fresh.example.com", p.Endpoint.Host)
}

func TestReconcile_StandingMemberObservedWhenOnlyUnrelatedClusterIsReady(t *testing.T) {
	s := testScheme(t)
	worker := workerWithReplicaCounts(t, s, "fresh.example.com", 3, 2)
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	wcB := readyWC("b", map[string]string{"gpu": "gb300"})
	wcB.Status.Conditions[0].Status = metav1.ConditionFalse
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"b": workloadcluster.NewNeverCachingClient(worker),
	}}, isvc, readyWC("a", map[string]string{"gpu": "h100"}), wcB)

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Equal(t, "b", p.Cluster)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, int32(3), p.Candidates[0].AdmittedReplicas)
	assert.Equal(t, int32(2), p.Candidates[0].ReadyReplicas)
	assert.Equal(t, "fresh.example.com", p.Candidates[0].Endpoint.Host)
}

func TestReconcile_MalformedSelectorHoldsActuationButRefreshesStandingMember(t *testing.T) {
	s := testScheme(t)
	worker := workerWithReplicaCounts(t, s, "fresh.example.com", 3, 2)
	isvc := srcISVC("!!!")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}, isvc, readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, "a", p.Cluster)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, int32(3), p.Candidates[0].AdmittedReplicas)
	assert.Equal(t, int32(2), p.Candidates[0].ReadyReplicas)
	assert.Equal(t, "fresh.example.com", p.Candidates[0].Endpoint.Host)
}

// Single-mode race: one candidate whose authoritative IR read fails must not
// abort the race — the healthy candidate still wins.
func TestReconcile_SingleModeRemoteIRFailureDoesNotBlockRace(t *testing.T) {
	s := testScheme(t)
	bad := irGetFailClient{WithWatch: workerWithAdmittedURL(t, s, "svc.a.example")}
	good := workerWithAdmittedURL(t, s, "svc.b.example")
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(bad),
		"b": workloadcluster.NewNeverCachingClient(good),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Equal(t, "b", p.Cluster)
}

// Index: isvcsForClusterChange enqueues an ISVC only when the changed
// cluster is (or could become) one of its candidates — its requirement selector
// matches the cluster's labels — and skips ISVCs the cluster cannot affect.
func TestIsvcsForClusterChange_EnqueuesOnlyMatchingCandidates(t *testing.T) {
	s := testScheme(t)
	// match: selector gpu=gb300 matches the changed cluster.
	match := srcISVCNamed("match", "gpu=gb300")
	// noMatch: requires a different accelerator; the changed cluster is not a candidate.
	noMatch := srcISVCNamed("nomatch", "gpu=h100")
	// nameMatch: selects the changed cluster through its immutable object name.
	nameMatch := srcISVCNamed("name-match")
	nameMatch.Spec.Placement = &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSingle, ClusterAffinity: testAffinity("metadata.name=b")}
	// nameNoMatch: selects a different cluster name.
	nameNoMatch := srcISVCNamed("name-nomatch")
	nameNoMatch.Spec.Placement = &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSingle, ClusterAffinity: testAffinity("metadata.name=c")}
	// noReq: declares no placement requirement; never fanned out, must be excluded
	// (and is not even in the index).
	noReq := srcISVCNamed("noreq")

	c := indexedPlacementClient(t, s, match, noMatch, nameMatch, nameNoMatch, noReq)
	r := &Reconciler{Client: c, Log: log.Log}

	changed := readyWC("b", map[string]string{"gpu": "gb300", "metadata.name": "spoofed"})
	reqs := r.isvcsForClusterChange(context.Background(), changed)

	got := requestNames(reqs)
	assert.Contains(t, got, "match", "ISVC whose selector matches the changed cluster is enqueued")
	assert.NotContains(t, got, "nomatch", "ISVC whose selector does not match is skipped")
	assert.Contains(t, got, "name-match", "ISVC whose name selector matches the changed cluster is enqueued")
	assert.NotContains(t, got, "name-nomatch", "ISVC whose name selector does not match is skipped")
	assert.NotContains(t, got, "noreq", "ISVC with no placement requirement is skipped")
}

// Index: an ISVC whose status references the changed cluster (it is
// placed/racing there) is enqueued even when the post-change labels no longer
// match its selector — this is the "cluster leaving the candidate set" case the
// event's post-change object alone would miss.
func TestIsvcsForClusterChange_EnqueuesStatusReferencedClusterOnLabelLoss(t *testing.T) {
	s := testScheme(t)
	// Selector requires gpu=gb300, but the changed cluster has LOST that label.
	// The ISVC is currently placed on "b", so it must be re-evaluated.
	placed := srcISVCNamed("placed", "gpu=gb300")
	placed.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "b", Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted}},
	}
	c := indexedPlacementClient(t, s, placed)
	r := &Reconciler{Client: c, Log: log.Log}

	// Changed cluster "b" no longer carries gpu=gb300 (label removed).
	changed := readyWC("b", map[string]string{"gpu": "h100"})
	reqs := r.isvcsForClusterChange(context.Background(), changed)

	assert.Contains(t, requestNames(reqs), "placed",
		"ISVC placed on the cluster is re-enqueued even when the cluster's new labels no longer match its selector")
}

// Index: the field-index extractor marks exactly the requirement-
// declaring ISVCs (and leaves the rest unindexed).
func TestPlacementEligibleIndexExtractor(t *testing.T) {
	withAccel := srcISVCNamed("a", "gpu=gb300")
	withSelector := srcISVCNamed("b", "provider=cloud-a")
	withNone := srcISVCNamed("c")

	assert.Equal(t, []string{placementEligibleIndexValue}, placementEligibleIndexExtractor(withAccel))
	assert.Equal(t, []string{placementEligibleIndexValue}, placementEligibleIndexExtractor(withSelector))
	assert.Nil(t, placementEligibleIndexExtractor(withNone))
	// Wrong type yields no index entry.
	assert.Nil(t, placementEligibleIndexExtractor(&v1beta1.WorkloadCluster{}))
}

func TestModeOnlyPlacementClusterEvents(t *testing.T) {
	for _, tt := range []struct {
		name   string
		policy v1beta1.PlacementPolicy
		mode   v1beta1.PlacementMode
		want   bool
	}{
		{name: "single", policy: v1beta1.PlacementPolicyClusterAffinity, mode: v1beta1.PlacementModeSingle, want: true},
		{name: "all", policy: v1beta1.PlacementPolicyClusterAffinity, mode: v1beta1.PlacementModeAll, want: true},
		{name: "split", policy: v1beta1.PlacementPolicyClusterAffinity, mode: v1beta1.PlacementModeSplit, want: true},
		{name: "capacity", policy: v1beta1.PlacementPolicyClusterAffinity, mode: v1beta1.PlacementModeSplitByCapacity, want: true},
		{name: "retired policy requeues for validation", policy: v1beta1.PlacementPolicy("Legacy"), mode: v1beta1.PlacementModeAll, want: true},
		{name: "omitted policy requeues for validation", mode: v1beta1.PlacementModeSingle, want: true},
		{name: "local"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVCNamed("source")
			source.Namespace = "team-a"
			if tt.mode != "" {
				source.Spec.Placement = &v1beta1.PlacementSpec{Policy: tt.policy, Mode: tt.mode}
			}
			var wantIndex []string
			wantRequests := []ctrl.Request{}
			if source.Spec.Placement != nil {
				wantIndex = []string{placementEligibleIndexValue}
			}
			if tt.want {
				wantRequests = append(wantRequests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(source)})
			}
			if diff := cmp.Diff(wantIndex, placementEligibleIndexExtractor(source)); diff != "" {
				t.Fatalf("index (-want +got):\n%s", diff)
			}
			scheme := testScheme(t)
			r := &Reconciler{Client: indexedPlacementClient(t, scheme, source), Log: log.Log}
			for _, cluster := range []*v1beta1.WorkloadCluster{
				readyWC("member-a", map[string]string{"region": "east"}),
				{ObjectMeta: metav1.ObjectMeta{Name: "member-b"}},
			} {
				t.Run(cluster.Name, func(t *testing.T) {
					got := r.isvcsForClusterChange(t.Context(), cluster)
					if diff := cmp.Diff(wantRequests, got); diff != "" {
						t.Fatalf("cluster event requests (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}

// srcISVCNamed builds a named source; omitted selectors produce a local service.
func srcISVCNamed(name string, selectors ...string) *v1beta1.InferenceService {
	source := srcISVC("")
	source.Name = name
	source.UID = types.UID("uid-" + name)
	if len(selectors) == 0 {
		source.Spec.Placement = nil
	} else {
		source.Spec.Placement.ClusterAffinity = testAffinity(selectors...)
	}
	return source
}

func requestNames(reqs []ctrl.Request) []string {
	out := make([]string, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, r.Name)
	}
	return out
}

// wedgedCreateClient is a member whose create never answers: it fails exactly
// as its bounded context would and keeps the deadline it was handed, so the
// bound is checked without waiting on a real clock.
type wedgedCreateClient struct {
	client.WithWatch
	creates int
	bounded bool
	budget  time.Duration
}

func (c *wedgedCreateClient) Create(ctx context.Context, _ client.Object, _ ...client.CreateOption) error {
	c.creates++
	var deadline time.Time
	deadline, c.bounded = ctx.Deadline()
	c.budget = time.Until(deadline)
	return context.DeadlineExceeded
}

// Fault isolation: a member whose apply never answers is bounded by the
// per-member PlaceTimeout and skipped; the healthy peer still gets the derived
// and the reconcile completes (Admitting) instead of stalling.
func TestReconcile_FanOutBoundsStuckClusterAndProceeds(t *testing.T) {
	s := testScheme(t)
	wa := &wedgedCreateClient{WithWatch: emptyWorker(s)} // wedged apply on a valid backend
	wb := emptyWorker(s)                                 // healthy
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVC("gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))
	// The bound under test. It caps every call of the healthy member too, so it
	// stays far above what a loaded test host can stretch those calls to.
	r.PlaceTimeout = time.Minute

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err, "a wedged cluster must not fail the whole reconcile")

	assert.Equal(t, 1, wa.creates, "the wedged apply is attempted once per pass, not retried against the peer's turn")
	assert.True(t, wa.bounded, "the wedged apply carried a deadline")
	assert.LessOrEqual(t, wa.budget, r.PlaceTimeout, "the wedged apply was bounded by PlaceTimeout")
	assert.True(t, hasDerived(t, wb), "healthy cluster b still got the derived despite the wedged peer")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
}

func placedAllISVC() *v1beta1.InferenceService {
	i := srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300")
	i.Finalizers = []string{PlacementFinalizer}
	i.Status.Placement = &v1beta1.PlacementStatus{
		Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{
			{Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted, Endpoint: apis.HTTPS("svc.a.example")},
			{Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted, Endpoint: apis.HTTPS("svc.b.example")},
		},
	}
	return i
}

// TestReconcile_AllModeKeepsEveryAdmittedMember: mode All places on every candidate
// that admits, keeps them all (no sweep, no single winner), and records each
// member's own endpoint.
func TestReconcile_AllModeKeepsEveryAdmittedMember(t *testing.T) {
	s := testScheme(t)
	wa := workerWithReadyURL(t, s, "svc.a.example", 2)
	wb := workerWithReadyURL(t, s, "svc.b.example", 1)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.True(t, hasDerived(t, wa), "member a kept (no sweep)")
	assert.True(t, hasDerived(t, wb), "member b kept (no sweep)")

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	assert.Empty(t, p.Cluster, "All has no single winner cluster")
	require.Len(t, p.Candidates, 2)
	by := candidatesByCluster(p.Candidates)
	require.Contains(t, by, "a")
	require.Contains(t, by, "b")
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["a"].Phase)
	assert.Equal(t, int32(2), by["a"].AdmittedReplicas)
	assert.Equal(t, int32(2), by["a"].ReadyReplicas)
	require.NotNil(t, by["a"].Endpoint)
	assert.Equal(t, "svc.a.example", by["a"].Endpoint.Host)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["b"].Phase)
	assert.Equal(t, int32(1), by["b"].AdmittedReplicas)
	assert.Equal(t, int32(1), by["b"].ReadyReplicas)
	require.NotNil(t, by["b"].Endpoint)
	assert.Equal(t, "svc.b.example", by["b"].Endpoint.Host)
}

// All mode keeps its published members while the remote-client registry is
// rebuilding. WorkloadCluster readiness survives a controller restart, but the
// process-local clients do not, so an empty registry is not evidence that the
// serving members disappeared.
func TestReconcile_AllModeDisconnectedStartupPreservesLastKnownMembers(t *testing.T) {
	s := testScheme(t)
	isvc := placedAllISVC()
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Equal(t, time.Second, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	require.Len(t, p.Candidates, 2)
	by := candidatesByCluster(p.Candidates)
	require.Contains(t, by, "a")
	require.Contains(t, by, "b")
	assert.Equal(t, "svc.a.example", by["a"].Endpoint.Host)
	assert.Equal(t, "svc.b.example", by["b"].Endpoint.Host)
}

func TestReconcile_AllModeNormalizesCarriedLegacyCandidatePhase(t *testing.T) {
	s := testScheme(t)
	isvc := placedAllISVC()
	isvc.Status.Placement.Candidates = []v1beta1.CandidatePlacement{{
		Cluster: "a", Phase: v1beta1.CandidatePhasePlaced, //nolint:staticcheck // Seed legacy status.
	}}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitting, p.Candidates[0].Phase)
}

func TestReconcile_AllModeDisconnectedNewSourceRetriesFast(t *testing.T) {
	s := testScheme(t)
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}},
		srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Equal(t, time.Second, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
	assert.Empty(t, p.Candidates)
}

// A disconnected member remains published while connected members continue to be
// observed normally. One transport gap must not remove only that backend from
// an otherwise healthy All placement.
func TestReconcile_AllModePartialDisconnectPreservesLastKnownMember(t *testing.T) {
	s := testScheme(t)
	wa := workerWithAdmittedURL(t, s, "svc.a.example")
	isvc := placedAllISVC()
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
	}}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Equal(t, time.Second, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	require.Len(t, p.Candidates, 2)
	by := candidatesByCluster(p.Candidates)
	require.Contains(t, by, "a")
	require.Contains(t, by, "b")
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["a"].Phase)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["b"].Phase)
	assert.Equal(t, "svc.b.example", by["b"].Endpoint.Host)
}

func TestReconcile_AllModeObservesStandingMemberAcrossReadinessGate(t *testing.T) {
	s := testScheme(t)
	wa := workerWithReadyURL(t, s, "fresh.a.example", 2)
	wb := workerWithReadyURL(t, s, "fresh.b.example", 4)
	isvc := placedAllISVC()
	wcB := readyWC("b", map[string]string{"gpu": "gb300"})
	wcB.Status.Conditions[0].Status = metav1.ConditionFalse
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}, isvc, readyWC("a", map[string]string{"gpu": "gb300"}), wcB)

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	by := candidatesByCluster(p.Candidates)
	require.Contains(t, by, "a")
	require.Contains(t, by, "b")
	assert.Equal(t, int32(2), by["a"].ReadyReplicas)
	assert.Equal(t, int32(4), by["b"].ReadyReplicas)
	assert.Equal(t, "fresh.b.example", by["b"].Endpoint.Host)
}

// An aggregate Ready condition not written by this controller carries no
// per-candidate ingress attribution, so it must not be assigned to an
// unreadable member whose carried ReadyReplicas may have come from pods alone.
func TestReconcile_AllModeUnreadableMemberDoesNotBorrowLegacyReady(t *testing.T) {
	s := testScheme(t)
	wa := workerWithAdmittedURL(t, s, "svc.a.example")
	isvc := placedAllISVC()
	for i := range isvc.Status.Placement.Candidates {
		isvc.Status.Placement.Candidates[i].ReadyReplicas = 1
	}
	isvc.Status.SetCondition(apis.ConditionReady, &apis.Condition{
		Status: corev1.ConditionTrue,
		Reason: "LegacyAggregateReady",
	})
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
	}}
	r, cp := newPlacer(s, clusters, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	got := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), req().NamespacedName, got))
	ready := got.Status.GetCondition(apis.ConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonUnknown, ready.Reason)
	by := candidatesByCluster(got.Status.Placement.Candidates)
	require.Contains(t, by, "b")
	assert.Zero(t, by["b"].ReadyReplicas,
		"an unproven carried count must not become routing weight")
}

func TestReconcile_AllModeBackendHoldRetainsOutgoingMember(t *testing.T) {
	s := testScheme(t)
	isvc := placedAllISVC()
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, isvc,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "h100"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Equal(t, time.Second, res.RequeueAfter)

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	got := map[string]string{}
	for _, candidate := range p.Candidates {
		got[candidate.Cluster] = candidate.Endpoint.Host
	}
	if diff := cmp.Diff(map[string]string{"a": "svc.a.example", "b": "svc.b.example"}, got); diff != "" {
		t.Fatalf("held members (-want +got):\n%s", diff)
	}
}

// TestReconcile_AllModePartialAdmitStaysPlaced: one member admitted, one still
// gated -> Placed (>=1 admitted), neither swept, gated member has no endpoint yet.
func TestReconcile_AllModePartialAdmitStaysPlaced(t *testing.T) {
	s := testScheme(t)
	wa := workerWithAdmittedURL(t, s, "svc.a.example") // admitted
	wb := workerWithGatedDerived(t, s)                 // present but gated
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.True(t, hasDerived(t, wa))
	assert.True(t, hasDerived(t, wb), "gated member is NOT swept")
	// A member still gated must keep the placement re-polling (not fall to the long
	// steady-state backstop) so a member that admits later is observed promptly.
	assert.Positive(t, res.RequeueAfter, "re-polls while a member is still gated")

	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase, ">=1 admitted -> Placed")
	by := candidatesByCluster(p.Candidates)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["a"].Phase)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitting, by["b"].Phase)
	assert.Nil(t, by["b"].Endpoint, "gated member has no endpoint yet")
}

// All mode keeps every member independent. A failed IR read retains identity and
// the freshly observed endpoint, but publishes zero ready capacity.
func TestReconcile_AllModeRemoteIRFailureDoesNotHideHealthyMember(t *testing.T) {
	s := testScheme(t)
	bad := irGetFailClient{WithWatch: workerWithAdmittedURL(t, s, "svc.a.example")}
	good := workerWithAdmittedURL(t, s, "svc.b.example")
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(bad),
		"b": workloadcluster.NewNeverCachingClient(good),
	}}
	r, cp := newPlacer(s, clusters, srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	by := candidatesByCluster(p.Candidates)
	require.Contains(t, by, "a")
	assert.Zero(t, by["a"].ReadyReplicas)
	require.NotNil(t, by["a"].Endpoint)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["b"].Phase)
}

func TestReconcile_AllModeRepeatedIRFailureKeepsFreshObservation(t *testing.T) {
	s := testScheme(t)
	worker := &failIRGetAfterClient{
		WithWatch:        workerWithReplicaCounts(t, s, "fresh.a.example", 3, 2),
		successfulIRGets: 1,
	}
	src := srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300")
	src.Finalizers = []string{PlacementFinalizer}
	src.Status.Placement = &v1beta1.PlacementStatus{
		Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("stale.a.example"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}, src, readyWC("a", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Equal(t, time.Second, res.RequeueAfter)
	assert.Greater(t, worker.irGets, worker.successfulIRGets, "the later authoritative inventory must fail")
	assert.Zero(t, worker.updates, "unknown physical inventory cannot authorize a member refresh")

	got := &v1beta1.InferenceService{}
	require.NoError(t, cp.Get(context.Background(), req().NamespacedName, got))
	p := got.Status.Placement
	require.NotNil(t, p)
	require.Len(t, p.Candidates, 1)
	candidate := p.Candidates[0]
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, candidate.Phase)
	require.NotNil(t, candidate.Endpoint)
	assert.Equal(t, "fresh.a.example", candidate.Endpoint.Host)
	assert.Equal(t, int32(3), candidate.AdmittedReplicas)
	assert.Zero(t, candidate.ReadyReplicas, "an unknown post-apply read cannot publish ready capacity")
	ready := got.Status.GetCondition(apis.ConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, corev1.ConditionUnknown, ready.Status)
	assert.Equal(t, PlacementReadyReasonUnknown, ready.Reason)
}

// TestReconcile_AllModeAdmittingWhileAllGated: no member admitted yet -> Admitting, both
// kept, fast requeue.
func TestReconcile_AllModeAdmittingWhileAllGated(t *testing.T) {
	s := testScheme(t)
	wa, wb := emptyWorker(s), emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
		"b": workloadcluster.NewNeverCachingClient(wb),
	}}
	r, cp := newPlacer(s, clusters, srcISVCMode(v1beta1.PlacementModeAll, "gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("b", map[string]string{"gpu": "gb300"}))

	res, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.True(t, hasDerived(t, wa))
	assert.True(t, hasDerived(t, wb))
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	assert.Empty(t, p.Cluster)
	assert.Len(t, p.Candidates, 2)
	assert.Positive(t, res.RequeueAfter, "admitting re-polls fast")
}

// A Split placement with no desired replicas remains Pending and does not fan out.
func TestReconcile_SplitWithNoDesiredReplicasHoldsPending(t *testing.T) {
	s := testScheme(t)
	wa := emptyWorker(s)
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(wa),
	}}
	r, cp := newPlacer(s, clusters, srcISVCMode(v1beta1.PlacementModeSplit, "gpu=gb300"),
		readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)

	assert.False(t, hasDerived(t, wa), "a zero target fans out to nothing")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePending, p.Phase)
}

func TestSplitDesiredReplicas(t *testing.T) {
	// spec.placement.split.replicas wins.
	assert.Equal(t, int32(4), splitDesiredReplicas(srcISVCSplit("gpu=gb300", 4)))
	// Falls back to the engine floor when split.replicas is unset.
	i := srcISVCMode(v1beta1.PlacementModeSplit, "gpu=gb300")
	i.Spec.Engine.MinReplicas = ptr.To(3)
	assert.Equal(t, int32(3), splitDesiredReplicas(i))
	// Zero when neither is declared.
	assert.Equal(t, int32(0), splitDesiredReplicas(srcISVCMode(v1beta1.PlacementModeSplit, "gpu=gb300")))
}

// Split observes each member independently: one member's failed authoritative IR
// read must not abort the pass and strand the healthy member unobserved.
func TestReconcile_SplitRemoteIRFailureDoesNotAbortHealthyMember(t *testing.T) {
	s := testScheme(t)
	good := workerWithReplicas(t, s, "svc.a.example", 1, 1)
	bad := irGetFailClient{WithWatch: workerWithReplicas(t, s, "svc.z.example", 1, 1)}
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(good),
		"z": workloadcluster.NewNeverCachingClient(bad),
	}}
	r, cp := newPlacer(s, clusters, srcISVCSplit("gpu=gb300", 1),
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("z", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhasePlaced, p.Phase)
	by := candidatesByCluster(p.Candidates)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, by["a"].Phase)
}

// An unreadable member must not read as free capacity. Its last published
// admitted count carries into apportionment, so a transient read error cannot
// flip the pass out of its current regime and provision a duplicate elsewhere,
// and the member keeps its published candidate entry so the endpoint publisher
// does not drop its backend.
func TestReconcile_SplitUnreadableMemberKeepsItsShare(t *testing.T) {
	s := testScheme(t)
	good := workerWithReplicas(t, s, "svc.a.example", 1, 1)
	bad := irGetFailClient{WithWatch: workerWithReplicas(t, s, "svc.z.example", 1, 1)}
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(good),
		"z": workloadcluster.NewNeverCachingClient(bad),
	}}
	src := srcISVCSplit("gpu=gb300", 2)
	// z was admitted with one replica on a previous pass.
	src.Status.Placement = &v1beta1.PlacementStatus{
		Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{
			{Cluster: "z", Phase: v1beta1.CandidatePhaseAdmitted, AdmittedReplicas: 1, ReadyReplicas: 1},
		},
	}
	r, cp := newPlacer(s, clusters, src,
		readyWC("a", map[string]string{"gpu": "gb300"}), readyWC("z", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	by := candidatesByCluster(p.Candidates)
	zc, ok := by["z"]
	require.True(t, ok, "unreadable member dropped from candidates; the publisher would delete its backend")
	assert.Equal(t, v1beta1.CandidatePhaseAdmitted, zc.Phase)
	assert.Equal(t, int32(1), zc.AdmittedReplicas, "unreadable member lost its published replica count")
	assert.Zero(t, zc.ReadyReplicas, "unknown health must not remain routable")
}

func TestReconcile_SplitTerminalMemberIsObservedWithoutReapply(t *testing.T) {
	s := testScheme(t)
	derived := isvcWithPhases(v1beta1.EngineComponent, v1beta1.OMENativeInstanceFailed)
	derived.Namespace, derived.Name = "prod", "svc"
	derived.Labels = map[string]string{PlacementOriginLabel: "uid-1"}
	failedIR := irWithPhases(v1beta1.EngineComponent, v1beta1.OMENativeInstanceFailed)
	worker := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		WithObjects(derived, failedIR).Build()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, worker.Get(context.Background(), req().NamespacedName, cur))
	cur.Status = derived.Status
	require.NoError(t, worker.Status().Update(context.Background(), cur))
	mutations := 0
	counting := mutationCountingClient{WithWatch: worker, mutations: &mutations}

	src := srcISVCSplit("gpu=gb300", 1)
	src.Status.Placement = &v1beta1.PlacementStatus{
		Phase: v1beta1.PlacementPhasePlaced,
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted,
			Endpoint: apis.HTTPS("stale.a.example"), AdmittedReplicas: 1, ReadyReplicas: 1,
		}},
	}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(counting),
	}}, src, readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Zero(t, mutations, "a terminal member must not be applied or swept")
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitting, p.Candidates[0].Phase)
	assert.Nil(t, p.Candidates[0].Endpoint)
	assert.Zero(t, p.Candidates[0].ReadyReplicas)
}

func TestReconcile_SplitNormalizesCarriedLegacyCandidatePhase(t *testing.T) {
	s := testScheme(t)
	src := srcISVCSplit("gpu=gb300", 1)
	src.Status.Placement = &v1beta1.PlacementStatus{
		Phase: v1beta1.PlacementPhaseRacing, //nolint:staticcheck // Seed legacy status.
		Candidates: []v1beta1.CandidatePlacement{{
			Cluster: "a", Phase: v1beta1.CandidatePhasePlaced, //nolint:staticcheck // Seed legacy status.
		}},
	}
	r, cp := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}, src,
		readyWC("a", map[string]string{"gpu": "gb300"}))

	_, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	p := cpPlacement(t, cp)
	require.NotNil(t, p)
	assert.Equal(t, v1beta1.PlacementPhaseAdmitting, p.Phase)
	require.Len(t, p.Candidates, 1)
	assert.Equal(t, v1beta1.CandidatePhaseAdmitting, p.Candidates[0].Phase)
}

func TestSplitScaleComponentsAndAccounting(t *testing.T) {
	// Engine-only ISVC -> just the engine.
	eng := srcISVCSplit("gpu=gb300", 3)
	assert.Equal(t, []v1beta1.ComponentType{v1beta1.EngineComponent}, placementScaleComponents(eng))

	// PD ISVC (engine + decoder) -> both are scaled components.
	pd := srcISVCSplit("gpu=gb300", 3)
	pd.Spec.Decoder = &v1beta1.DecoderSpec{}
	assert.Equal(t, []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, placementScaleComponents(pd))

	// A PD replica is admitted only when BOTH components admit that instance, so
	// the count is the MIN across components: 3 engine + 2 decoder = 2 pairs.
	es := irWithInstances(v1beta1.EngineComponent, true, true, true).Status
	es.ReadyReplicas = 3
	ds := irWithInstances(v1beta1.DecoderComponent, true, true).Status
	ds.ReadyReplicas = 1
	statuses := map[v1beta1.ComponentType]*v1beta1.InferenceReplicaStatus{
		v1beta1.EngineComponent:  &es,
		v1beta1.DecoderComponent: &ds,
	}
	comps := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	assert.Equal(t, int32(2), placementAdmittedReplicas(comps, statuses, nil), "min admitted = complete pairs")
	assert.Equal(t, int32(1), placementReadyReplicas(comps, statuses, nil), "min ready across components")

	// Engine-only accounting is just the engine's counts.
	assert.Equal(t, int32(3), placementAdmittedReplicas([]v1beta1.ComponentType{v1beta1.EngineComponent}, statuses, nil))
}

func TestLocalServicesIgnoreSourceBackendPreflight(t *testing.T) {
	for _, mode := range []constants.DeploymentModeType{constants.OMENative, constants.RawDeployment, constants.MultiNode, constants.PDDisaggregated, constants.VirtualDeployment} {
		t.Run(string(mode), func(t *testing.T) {
			f := newBackendFixture(t, v1beta1.PlacementModeSingle)
			f.source.Spec.Placement = nil
			f.source.Spec.DeploymentMode = ptr.To(mode)
			f.source.Spec.Runtime.Name = "missing-runtime"
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			before := f.source.DeepCopy()
			f.reconciler.Clusters = nil
			got := f.reconcile(t)
			if diff := cmp.Diff(before, got); diff != "" {
				t.Fatalf("local service mutated (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBackendHoldUsesCommittedWinner(t *testing.T) {
	scheme := testScheme(t)
	source := srcISVC("")
	source.Status.Placement = &v1beta1.PlacementStatus{Cluster: "a", Phase: v1beta1.PlacementPhasePlaced, Candidates: []v1beta1.CandidatePlacement{{Cluster: "a", Phase: v1beta1.CandidatePhaseAdmitted}}}
	winner := workerWithAdmittedDerived(t, scheme)
	runtime := backendTestRuntime()
	if err := winner.Get(t.Context(), client.ObjectKeyFromObject(runtime), runtime); err != nil {
		t.Fatal(err)
	}
	runtime.Spec.EngineConfig = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Annotations: map[string]string{constants.DeploymentMode: string(constants.RawDeployment)}}}
	if err := winner.Update(t.Context(), runtime); err != nil {
		t.Fatal(err)
	}
	other := emptyWorker(scheme)
	connections := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"a": workloadcluster.NewNeverCachingClient(winner), "b": workloadcluster.NewNeverCachingClient(other)}}
	r, root := newPlacer(scheme, connections, source, readyWC("a", nil), readyWC("b", nil))
	r.Client = fakeclient.Wrap(t, root.(client.WithWatch), fakeclient.EditedRead(func(service *v1beta1.InferenceService) {
		service.Status.Placement = nil
	}))
	if _, err := r.Reconcile(t.Context(), req()); err != nil {
		t.Fatal(err)
	}
	got := &v1beta1.InferenceService{}
	if err := root.Get(t.Context(), client.ObjectKeyFromObject(source), got); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff("a", got.Status.Placement.Cluster); diff != "" {
		t.Fatalf("committed winner (-want +got):\n%s", diff)
	}
	if err := winner.Get(t.Context(), client.ObjectKeyFromObject(source), &v1beta1.InferenceService{}); err != nil {
		t.Fatal(err)
	}
	if err := other.Get(t.Context(), client.ObjectKeyFromObject(source), &v1beta1.InferenceService{}); !apierrors.IsNotFound(err) {
		t.Fatalf("winner hold started another race: %v", err)
	}
}

// The placement pass reads one source and ends at the first step that decides
// for it: a source that is gone or local, a deleting source, the direct read,
// an outdated cleanup release request, invalid intent, a mode change against
// the accepted plan, the candidate match, the two policy preflights, the
// backend preflight, and the mode's own reconcile. One row per ending: the
// source and fleet it starts from, the result, and what the pass left behind.

// passRow is one shape of source and fleet and what the pass does with it.
type passRow struct {
	name string
	// source seeds the control-plane InferenceService; nil seeds none.
	source func() *v1beta1.InferenceService
	// clusters are the registered WorkloadClusters.
	clusters []*v1beta1.WorkloadCluster
	// objects are other control-plane objects: policies.
	objects []client.Object
	// workers are the connected member clusters by name.
	workers func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch
	// reader replaces the direct reader of the source when set.
	reader func(t *testing.T, s *runtime.Scheme) client.Reader
	// edit changes the reconciler before the pass.
	edit func(r *Reconciler)
	// wantErr is a fragment of the error the pass returns; empty means none.
	wantErr    string
	wantResult ctrl.Result
	// check reads what the pass left behind.
	check func(t *testing.T, p passOutcome)
}

// passOutcome is what a row can read after the pass.
type passOutcome struct {
	reconciler *Reconciler
	control    client.Client
	workers    map[string]client.WithWatch
}

// source reads the control-plane InferenceService after the pass.
func (p passOutcome) source(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	got := &v1beta1.InferenceService{}
	require.NoError(t, p.control.Get(context.Background(), req().NamespacedName, got))
	return got
}

// conditionReason is the reason of one condition of the source, or "" when
// the condition is not written.
func conditionReason(isvc *v1beta1.InferenceService, conditionType string) string {
	condition := isvc.Status.GetCondition(apis.ConditionType(conditionType))
	if condition == nil {
		return ""
	}
	return condition.Reason
}

// conditionMessage is the message of one condition of the source, or "".
func conditionMessage(isvc *v1beta1.InferenceService, conditionType string) string {
	condition := isvc.Status.GetCondition(apis.ConditionType(conditionType))
	if condition == nil {
		return ""
	}
	return condition.Message
}

// matchingCluster is a Ready cluster the test source's affinity matches.
func matchingCluster(name string, extra map[string]string) *v1beta1.WorkloadCluster {
	labels := map[string]string{"gpu": "gb300"}
	for key, value := range extra {
		labels[key] = value
	}
	return readyWC(name, labels)
}

// notReadyCluster is a matching cluster whose Ready condition is False.
func notReadyCluster(name string) *v1beta1.WorkloadCluster {
	cluster := matchingCluster(name, nil)
	cluster.Status.Conditions[0].Status = metav1.ConditionFalse
	cluster.Status.Conditions[0].Reason = "Unreachable"
	return cluster
}

// bothLabels carries the autoscaler and the rollout capability labels.
func bothLabels() map[string]string {
	labels := capabilityLabels()
	for key, value := range rolloutCapabilityLabels() {
		labels[key] = value
	}
	return labels
}

// withRolloutRef adds a ref-only rollout group to a source.
func withRolloutRef(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	isvc.Spec.Rollout = srcISVCWithRolloutRef("gpu=gb300").Spec.Rollout
	return isvc
}

// deletingSource is the test source with a deletion timestamp and finalizers.
func deletingSource(finalizers ...string) *v1beta1.InferenceService {
	isvc := srcISVC("gpu=gb300")
	isvc.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	isvc.Finalizers = finalizers
	return isvc
}

// admittingSource is the test source recorded as racing on cluster "a".
func admittingSource() *v1beta1.InferenceService {
	return admittingSourceOn("a")()
}

// admittingSourceOn is the test source recorded as racing on one cluster.
func admittingSourceOn(cluster string) func() *v1beta1.InferenceService {
	return func() *v1beta1.InferenceService {
		isvc := srcISVC("gpu=gb300")
		isvc.Finalizers = []string{PlacementFinalizer}
		isvc.Status.Placement = &v1beta1.PlacementStatus{
			Phase:      v1beta1.PlacementPhaseAdmitting,
			Candidates: []v1beta1.CandidatePlacement{{Cluster: cluster, Phase: v1beta1.CandidatePhaseAdmitting}},
		}
		return isvc
	}
}

// singlePlanSource is the test source whose accepted plan is Single on "a"
// while its spec now asks for All.
func singlePlanSource() *v1beta1.InferenceService {
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	isvc.Spec.Placement.Mode = v1beta1.PlacementModeAll
	isvc.Status.Placement = &v1beta1.PlacementStatus{
		Cluster: "a", Phase: v1beta1.PlacementPhasePlaced,
		Plan: &v1beta1.PlacementPlanStatus{ID: "plan-1", Mode: v1beta1.PlacementModeSingle, Winner: "a", SourceUID: "uid-1", Revision: 1},
	}
	return isvc
}

// splitSourceWithRef is the autoscaler-referencing source in Split mode.
func splitSourceWithRef() *v1beta1.InferenceService {
	isvc := srcISVCWithRef("gpu=gb300")
	isvc.Spec.Placement.Mode = v1beta1.PlacementModeSplit
	isvc.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](2)}
	return isvc
}

// emptyWorkers returns one empty member per name.
func emptyWorkers(names ...string) func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
	return func(_ *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
		workers := map[string]client.WithWatch{}
		for _, name := range names {
			workers[name] = emptyWorker(s)
		}
		return workers
	}
}

// workerWithPolicy is an empty member that carries the autoscaler policy copy.
func workerWithPolicy(t *testing.T, s *runtime.Scheme) client.WithWatch {
	t.Helper()
	worker := emptyWorker(s)
	require.NoError(t, worker.Create(context.Background(), hpaPolicy(testPolicyName)))
	return worker
}

// workerWithoutRuntime is a member with no ClusterServingRuntime.
func workerWithoutRuntime(s *runtime.Scheme) client.WithWatch {
	return fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
}

// pollCadence is the result of a pass that wrote status: the poll cadence of
// the test reconciler.
var pollCadence = ctrl.Result{RequeueAfter: time.Second}

// placementPassRows are the rows of TestPlacementPass.
var placementPassRows = []passRow{
	{
		name: "a source that is gone ends the pass",
	},
	{
		name: "a source with no placement intent is left alone",
		source: func() *v1beta1.InferenceService {
			isvc := srcISVC("gpu=gb300")
			isvc.Spec.Placement = nil
			return isvc
		},
		clusters: []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:  emptyWorkers("a"),
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Empty(t, got.Finalizers)
			assert.Nil(t, got.Status.Placement)
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name: "a derived copy is left alone",
		source: func() *v1beta1.InferenceService {
			isvc := srcISVC("gpu=gb300")
			isvc.Labels = map[string]string{PlacementOriginLabel: "another-uid"}
			return isvc
		},
		clusters: []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:  emptyWorkers("a"),
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Empty(t, got.Finalizers)
			assert.Nil(t, got.Status.Placement)
		},
	},
	{
		name:   "a deleting source without the placement finalizer ends the pass",
		source: func() *v1beta1.InferenceService { return deletingSource("ome.io/another") },
		check: func(t *testing.T, p passOutcome) {
			assert.Nil(t, p.source(t).Status.Placement)
		},
	},
	{
		name:       "a deleting source waits for the endpoint finalizer",
		source:     func() *v1beta1.InferenceService { return deletingSource(PlacementFinalizer, EndpointFinalizer) },
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			assert.ElementsMatch(t, []string{PlacementFinalizer, EndpointFinalizer}, p.source(t).Finalizers)
		},
	},
	{
		name:    "the pass needs a direct reader",
		source:  func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		edit:    func(r *Reconciler) { r.APIReader = nil },
		wantErr: "placement requires a direct source reader",
	},
	{
		name:   "the direct read decides that the source is gone",
		source: func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		reader: func(_ *testing.T, s *runtime.Scheme) client.Reader {
			return fake.NewClientBuilder().WithScheme(s).Build()
		},
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Empty(t, got.Finalizers)
			assert.Nil(t, got.Status.Placement)
		},
	},
	{
		name:   "the direct read decides that the intent is gone",
		source: func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		reader: func(_ *testing.T, s *runtime.Scheme) client.Reader {
			local := srcISVC("gpu=gb300")
			local.Spec.Placement = nil
			return fake.NewClientBuilder().WithScheme(s).WithObjects(local).Build()
		},
		clusters: []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:  emptyWorkers("a"),
		check: func(t *testing.T, p passOutcome) {
			assert.Empty(t, p.source(t).Finalizers)
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name: "an outdated cleanup release request is removed and ends the pass",
		source: func() *v1beta1.InferenceService {
			isvc := srcISVC("gpu=gb300")
			isvc.Annotations[constants.PlacementReleaseCleanupWaitAnnotation] = "seven"
			return isvc
		},
		clusters:   []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.NotContains(t, got.Annotations, constants.PlacementReleaseCleanupWaitAnnotation)
			assert.Empty(t, got.Finalizers)
			assert.Nil(t, got.Status.Placement)
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name: "invalid intent is written as Pending before any finalizer",
		source: func() *v1beta1.InferenceService {
			isvc := srcISVC("gpu=gb300")
			isvc.Annotations[ClusterSelectorAnnotation] = "gpu=gb300"
			return isvc
		},
		clusters:   []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Empty(t, got.Finalizers)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePending, got.Status.Placement.Phase)
			assert.Equal(t, placementReadyReasonPending, conditionReason(got, string(apis.ConditionReady)))
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name:       "a mode change against the accepted plan holds",
		source:     singlePlanSource,
		clusters:   []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Equal(t, "PlacementModeChangeBlocked", conditionReason(got, v1beta1.PlacementConverged))
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name:       "a source without a candidate gets the finalizer and Pending",
		source:     func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		clusters:   []*v1beta1.WorkloadCluster{readyWC("a", map[string]string{"gpu": "h100"})},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Contains(t, got.Finalizers, PlacementFinalizer)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePending, got.Status.Placement.Phase)
			assert.Empty(t, got.Status.Placement.Candidates)
		},
	},
	{
		name:       "one candidate is enough to fan out",
		source:     func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		clusters:   []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhaseAdmitting, got.Status.Placement.Phase)
			assert.Len(t, got.Status.Placement.Candidates, 1)
			assert.True(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name:     "no Ready cluster keeps observing the standing member",
		source:   admittingSource,
		clusters: []*v1beta1.WorkloadCluster{notReadyCluster("a")},
		workers: func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithAdmittedDerived(t, s)}
		},
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePlaced, got.Status.Placement.Phase)
			assert.Equal(t, "a", got.Status.Placement.Cluster)
		},
	},
	{
		name:       "the autoscaler preflight hold observes instead of fanning out",
		source:     func() *v1beta1.InferenceService { return srcISVCWithRef("gpu=gb300") },
		clusters:   []*v1beta1.WorkloadCluster{readyWC("a", capabilityLabels())},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePending, got.Status.Placement.Phase)
			assert.Equal(t, v1beta1.PlacementPolicyPreflightReasonPolicyMissing, conditionReason(got, v1beta1.PlacementPolicyPreflightCondition))
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name:       "while the autoscaler preflight holds the rollout preflight does not run",
		source:     func() *v1beta1.InferenceService { return withRolloutRef(srcISVCWithRef("gpu=gb300")) },
		clusters:   []*v1beta1.WorkloadCluster{readyWC("a", bothLabels())},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Equal(t, v1beta1.PlacementPolicyPreflightReasonPolicyMissing, conditionReason(got, v1beta1.PlacementPolicyPreflightCondition))
			_, staged := p.reconciler.rolloutState().preflightFor(got.UID)
			assert.False(t, staged, "the rollout preflight staged a condition")
		},
	},
	{
		name:     "the rollout preflight gates the candidates the autoscaler preflight left",
		source:   func() *v1beta1.InferenceService { return withRolloutRef(srcISVCWithRef("gpu=gb300")) },
		clusters: []*v1beta1.WorkloadCluster{readyWC("a", bothLabels()), readyWC("b", rolloutCapabilityLabels())},
		objects:  []client.Object{hpaPolicy(testPolicyName), canaryRolloutPolicy(testRolloutPolicyName)},
		workers: func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithPolicy(t, s), "b": emptyWorker(s)}
		},
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			message := conditionMessage(got, v1beta1.PlacementPolicyPreflightCondition)
			assert.Contains(t, message, "rollout policy: 1 of 1 candidates eligible")
			assert.True(t, hasDerived(t, p.workers["a"]))
			assert.False(t, hasDerived(t, p.workers["b"]))
		},
	},
	{
		name:     "a transient anchor read keeps the standing placement as it is",
		source:   func() *v1beta1.InferenceService { return placedSrcISVCWithRef("gpu=gb300") },
		clusters: []*v1beta1.WorkloadCluster{readyWC("a", capabilityLabels())},
		objects:  []client.Object{hpaPolicy(testPolicyName)},
		workers: func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithAdmittedDerived(t, s)}
		},
		edit: func(r *Reconciler) {
			fail := true
			r.APIReader = flakyAnchorReader{Reader: r.APIReader, fail: &fail}
		},
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePlaced, got.Status.Placement.Phase)
			assert.Equal(t, "a", got.Status.Placement.Cluster)
			assert.Equal(t, "BackendNotObserved", conditionReason(got, v1beta1.PlacementBackendReady), "the pass went on to the backend preflight")
		},
	},
	{
		name:     "Split observes every matched member before the gates",
		source:   splitSourceWithRef,
		clusters: []*v1beta1.WorkloadCluster{readyWC("a", capabilityLabels())},
		workers: func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithAdmittedDerived(t, s)}
		},
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPolicyPreflightReasonPolicyMissing, conditionReason(got, v1beta1.PlacementPolicyPreflightCondition))
			require.Len(t, got.Status.Placement.Candidates, 1)
			assert.Equal(t, "a", got.Status.Placement.Candidates[0].Cluster)
			assert.Equal(t, v1beta1.PlacementPhasePlaced, got.Status.Placement.Phase)
		},
	},
	{
		name:     "a failed backend preflight holds and observes",
		source:   func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		clusters: []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers: func(_ *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithoutRuntime(s)}
		},
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Equal(t, "BackendUnknown", conditionReason(got, v1beta1.PlacementBackendReady))
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePending, got.Status.Placement.Phase)
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name:     "a failed backend preflight keeps observing a standing member off the match",
		source:   admittingSourceOn("b"),
		clusters: []*v1beta1.WorkloadCluster{matchingCluster("a", nil), readyWC("b", map[string]string{"gpu": "h100"})},
		workers: func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithoutRuntime(s), "b": workerWithAdmittedDerived(t, s)}
		},
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			assert.Equal(t, "BackendUnknown", conditionReason(got, v1beta1.PlacementBackendReady))
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhasePlaced, got.Status.Placement.Phase)
			assert.Equal(t, "b", got.Status.Placement.Cluster)
			assert.Nil(t, got.Status.Placement.Plan, "the pass went on to the mode's reconcile")
			assert.False(t, hasDerived(t, p.workers["a"]))
		},
	},
	{
		name:     "a transient member read re-checks an admission wait at the poll cadence",
		source:   func() *v1beta1.InferenceService { return srcISVCWithRef("gpu=gb300") },
		clusters: []*v1beta1.WorkloadCluster{readyWC("a", capabilityLabels()), readyWC("b", capabilityLabels())},
		objects:  []client.Object{hpaPolicy(testPolicyName)},
		workers: func(t *testing.T, s *runtime.Scheme) map[string]client.WithWatch {
			return map[string]client.WithWatch{"a": workerWithPolicy(t, s), "b": unreadablePolicyWorker(t, s)}
		},
		edit:       longBackstop,
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhaseAdmitting, got.Status.Placement.Phase)
			assert.True(t, hasDerived(t, p.workers["a"]), "the readable member is a nominee")
			assert.False(t, hasDerived(t, p.workers["b"]), "the unreadable member waits for the next read")
		},
	},
	{
		name:       "any mode but split-by-capacity drops the pending hardware record",
		source:     func() *v1beta1.InferenceService { return srcISVC("gpu=gb300") },
		clusters:   []*v1beta1.WorkloadCluster{matchingCluster("a", nil)},
		workers:    emptyWorkers("a"),
		edit:       pendingHardware,
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			assert.False(t, p.hardwarePending(), "the stability window of another mode is dropped")
		},
	},
}

// unreadablePolicyWorker is an empty member whose autoscaler policy reads fail
// with an error that can clear by itself.
func unreadablePolicyWorker(t *testing.T, s *runtime.Scheme) client.WithWatch {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1beta1.InferenceService{}).
		WithObjects(backendTestRuntime()).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.AutoscalerPolicy); ok {
				return errors.New("connection reset by peer")
			}
			return cl.Get(ctx, key, obj, opts...)
		}}).Build()
}

// longBackstop sets the steady-state re-read backstop well above the poll
// cadence, so a shortened re-check is visible in the result.
func longBackstop(r *Reconciler) {
	r.converge = &convergeConfig{safetyRequeue: 30 * time.Second}
}

// pendingHardware seeds a hardware change that waits for its stability window.
func pendingHardware(r *Reconciler) {
	r.capacityPending = map[types.NamespacedName]capacityPending{
		req().NamespacedName: {uid: "uid-1", digest: "digest-1", since: time.Now()},
	}
}

// hardwarePending reports that the source's hardware change still waits.
func (p passOutcome) hardwarePending() bool {
	_, pending := p.reconciler.capacityPending[req().NamespacedName]
	return pending
}

func TestPlacementPass(t *testing.T) {
	for _, row := range placementPassRows {
		t.Run(row.name, func(t *testing.T) {
			runPassRow(t, row)
		})
	}
}

// runPassRow runs one placement pass from the row's source and fleet and
// checks the result and what the pass left behind.
func runPassRow(t *testing.T, row passRow) {
	t.Helper()
	s := testScheme(t)
	workers := map[string]client.WithWatch{}
	if row.workers != nil {
		workers = row.workers(t, s)
	}
	connections := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{}}
	for name, worker := range workers {
		connections.m[name] = workloadcluster.NewNeverCachingClient(worker)
	}
	objects := append([]client.Object{}, row.objects...)
	if row.source != nil {
		objects = append(objects, row.source())
	}
	for _, cluster := range row.clusters {
		objects = append(objects, cluster)
	}
	reconciler, control := newPlacer(s, connections, objects...)
	if row.reader != nil {
		reconciler.APIReader = row.reader(t, s)
	}
	if row.edit != nil {
		row.edit(reconciler)
	}

	result, err := reconciler.reconcile(context.Background(), req())

	if row.wantErr != "" {
		require.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), row.wantErr), "error %q lacks %q", err, row.wantErr)
	} else {
		require.NoError(t, err)
	}
	assert.Equal(t, row.wantResult, result)
	if row.check != nil {
		row.check(t, passOutcome{reconciler: reconciler, control: control, workers: workers})
	}
}

// A stored source can reach placement after bypassing admission. Its member
// copy carries the queue on both declared components.
func TestPlacementPass_MemberCopyLabelsTheEncoderWithTheQueue(t *testing.T) {
	runPassRow(t, passRow{
		source: func() *v1beta1.InferenceService {
			isvc := srcISVC("metadata.name=a")
			isvc.Annotations[LocalQueueAnnotation] = "serving-lq"
			isvc.Spec.Encoder = &v1beta1.EncoderSpec{Runner: isvc.Spec.Engine.Runner.DeepCopy()}
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.EncoderComponent},
				BlueGreen:  &v1beta1.GroupBlueGreen{},
			}}}
			return isvc
		},
		clusters:   []*v1beta1.WorkloadCluster{readyWC("a", nil)},
		workers:    emptyWorkers("a"),
		wantResult: pollCadence,
		check: func(t *testing.T, p passOutcome) {
			got := p.source(t)
			require.NotNil(t, got.Status.Placement)
			assert.Equal(t, v1beta1.PlacementPhaseAdmitting, got.Status.Placement.Phase)
			derived := &v1beta1.InferenceService{}
			worker := p.workers["a"]
			require.NoError(t, worker.Get(t.Context(), req().NamespacedName, derived))
			validator := isvcadmission.InferenceServiceValidator{
				Client: worker, Reader: worker, RuntimeSelector: runtimeselector.New(worker),
			}
			_, err := validator.ValidateCreate(t.Context(), derived)
			require.NoError(t, err)
			require.NotNil(t, derived.Spec.Encoder)
			for name, labels := range map[string]map[string]string{
				"engine":  derived.Spec.Engine.Labels,
				"encoder": derived.Spec.Encoder.Labels,
			} {
				assert.Equalf(t, "serving-lq", labels[constants.KueueQueueLabelKey], "%s misses the queue label", name)
			}
		},
	})
}

func TestReconcileDelete_WaitsForEndpointCleanupBeforeDerived(t *testing.T) {
	scheme := testScheme(t)
	worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc",
			Namespace: "prod",
			Labels:    map[string]string{PlacementOriginLabel: "uid-1"},
		},
	}))
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer, EndpointFinalizer}
	r, controlPlane := newPlacer(scheme, clusters, isvc)
	require.NoError(t, controlPlane.Delete(context.Background(), isvc))

	result, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, result.RequeueAfter)
	assert.True(t, hasDerived(t, worker), "backend must remain while endpoint cleanup is pending")
	liveISVC := &v1beta1.InferenceService{}
	require.NoError(t, controlPlane.Get(context.Background(), req().NamespacedName, liveISVC))
	assert.Contains(t, liveISVC.Finalizers, PlacementFinalizer)
	assert.Contains(t, liveISVC.Finalizers, EndpointFinalizer)

	// The endpoint controller owns and releases its finalizer independently.
	liveISVC.Finalizers = slices.DeleteFunc(liveISVC.Finalizers, func(finalizer string) bool {
		return finalizer == EndpointFinalizer
	})
	require.NoError(t, controlPlane.Update(context.Background(), liveISVC))

	_, err = r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.False(t, hasDerived(t, worker), "backend teardown may proceed after endpoint cleanup")
	err = controlPlane.Get(context.Background(), req().NamespacedName, &v1beta1.InferenceService{})
	assert.True(t, apierrors.IsNotFound(err), "source may disappear after both finalizers are released")
}

func TestReconcileDelete_WaitsForOrphanedTrafficMapBeforeDerived(t *testing.T) {
	scheme := testScheme(t)
	worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc",
			Namespace: "prod",
			Labels:    map[string]string{PlacementOriginLabel: "uid-1"},
		},
	}))
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	claims := []string{"v1:httproute:prod/svc-global"}
	tm := &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:       isvc.Name,
			Namespace:  isvc.Namespace,
			UID:        "traffic-map-uid",
			Finalizers: []string{TrafficMapPublisherFinalizer},
		},
		Status: v1beta1.TrafficMapStatus{
			SourceUID: isvc.UID,
			Publisher: &v1beta1.TrafficMapPublisherStatus{
				PublisherName:  "gatewayapi",
				ClaimedTargets: claims,
			},
		},
	}
	r, controlPlane := newPlacer(scheme, clusters, isvc, tm)
	require.NoError(t, controlPlane.Delete(context.Background(), isvc))
	require.NoError(t, controlPlane.Delete(context.Background(), tm))

	result, err := r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.Positive(t, result.RequeueAfter)
	assert.True(t, hasDerived(t, worker), "backend must remain while the orphaned TrafficMap is terminating")
	liveISVC := &v1beta1.InferenceService{}
	require.NoError(t, controlPlane.Get(context.Background(), req().NamespacedName, liveISVC))
	assert.Contains(t, liveISVC.Finalizers, PlacementFinalizer)
	liveMap := &v1beta1.TrafficMap{}
	require.NoError(t, controlPlane.Get(context.Background(), req().NamespacedName, liveMap))
	require.NotNil(t, liveMap.DeletionTimestamp)
	require.NotNil(t, liveMap.Status.Publisher)
	assert.Equal(t, claims, liveMap.Status.Publisher.ClaimedTargets)

	liveMap.Finalizers = nil
	require.NoError(t, controlPlane.Update(context.Background(), liveMap))
	if err := controlPlane.Get(context.Background(), req().NamespacedName, &v1beta1.TrafficMap{}); err == nil {
		require.NoError(t, controlPlane.Delete(context.Background(), liveMap))
	} else {
		require.True(t, apierrors.IsNotFound(err))
	}

	_, err = r.Reconcile(context.Background(), req())
	require.NoError(t, err)
	assert.False(t, hasDerived(t, worker), "backend teardown may proceed after the owned TrafficMap disappears")
	err = controlPlane.Get(context.Background(), req().NamespacedName, &v1beta1.InferenceService{})
	assert.True(t, apierrors.IsNotFound(err), "source may disappear after the placement finalizer is released")
}

func TestTrafficMapBlocksSourceTeardownIdentityMatrix(t *testing.T) {
	source := srcISVC("gpu=gb300")
	exactOwner := func() metav1.OwnerReference {
		return *metav1.NewControllerRef(source, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
	}
	conflictingOwner := func() metav1.OwnerReference {
		owner := exactOwner()
		owner.UID = "other-source-uid"
		return owner
	}
	tests := []struct {
		name      string
		configure func(*v1beta1.TrafficMap)
		wantBlock bool
	}{
		{
			name: "exact owner with legacy empty provenance",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{exactOwner()}
			},
			wantBlock: true,
		},
		{
			name: "exact owner with matching provenance",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{exactOwner()}
				tm.Status.SourceUID = source.UID
			},
			wantBlock: true,
		},
		{
			name: "exact owner with mismatched provenance is conflict",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{exactOwner()}
				tm.Status.SourceUID = "other-source-uid"
			},
			wantBlock: true,
		},
		{
			name: "ownerless matching provenance",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.SourceUID = source.UID
			},
			wantBlock: true,
		},
		{
			name: "non-controller owner with matching provenance",
			configure: func(tm *v1beta1.TrafficMap) {
				owner := conflictingOwner()
				owner.Controller = nil
				tm.OwnerReferences = []metav1.OwnerReference{owner}
				tm.Status.SourceUID = source.UID
			},
			wantBlock: true,
		},
		{
			name: "conflicting controller with matching provenance is conflict",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{conflictingOwner()}
				tm.Status.SourceUID = source.UID
			},
			wantBlock: true,
		},
		{
			name: "hidden conflicting controller prevents exact ownership",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{exactOwner(), conflictingOwner()}
			},
		},
		{
			name: "ownerless empty provenance with publisher finalizer",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Finalizers = []string{TrafficMapPublisherFinalizer}
			},
			wantBlock: true,
		},
		{
			name: "ownerless empty provenance with publisher status",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.Publisher = &v1beta1.TrafficMapPublisherStatus{PublisherName: "gatewayapi"}
			},
			wantBlock: true,
		},
		{
			name: "ownerless empty provenance with claims",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.Publisher = &v1beta1.TrafficMapPublisherStatus{
					PublisherName: "gatewayapi", ClaimedTargets: []string{"target"},
				}
			},
			wantBlock: true,
		},
		{
			name: "ownerless empty provenance with published bit",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.Published = true
			},
			wantBlock: true,
		},
		{
			name: "ownerless empty provenance with gateway reference",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.GatewayRef = &v1beta1.TrafficMapGatewayRef{Name: "route"}
			},
			wantBlock: true,
		},
		{
			name: "ownerless empty provenance with observed generation",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.ObservedTrafficMapGeneration = 1
			},
			wantBlock: true,
		},
		{
			name: "ownerless empty provenance with published condition",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.Conditions = []metav1.Condition{{
					Type: v1beta1.TrafficMapPublished, Status: metav1.ConditionFalse,
					Reason: "Pending", LastTransitionTime: metav1.Now(),
				}}
			},
			wantBlock: true,
		},
		{
			name:      "ownerless empty provenance without publication evidence",
			configure: func(*v1beta1.TrafficMap) {},
		},
		{
			name: "ownerless mismatched provenance with publication evidence is foreign",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.Status.SourceUID = "other-source-uid"
				tm.Finalizers = []string{TrafficMapPublisherFinalizer}
				tm.Status.Published = true
			},
		},
		{
			name: "conflicting controller with empty provenance is foreign",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{conflictingOwner()}
				tm.Finalizers = []string{TrafficMapPublisherFinalizer}
			},
		},
		{
			name: "conflicting controller with mismatched provenance is foreign",
			configure: func(tm *v1beta1.TrafficMap) {
				tm.OwnerReferences = []metav1.OwnerReference{conflictingOwner()}
				tm.Status.SourceUID = "third-source-uid"
				tm.Status.Published = true
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tm := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
				Name: source.Name, Namespace: source.Namespace,
			}}
			tc.configure(tm)
			assert.Equal(t, tc.wantBlock, trafficMapBlocksSourceTeardown(tm, source))
		})
	}
}

func TestReconcileDelete_TrafficMapIdentityControlsBackendTeardown(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*v1beta1.TrafficMap, *v1beta1.InferenceService)
		wantBlock bool
	}{
		{
			name: "ambiguous stateless publication",
			configure: func(tm *v1beta1.TrafficMap, _ *v1beta1.InferenceService) {
				tm.Status.Published = true
				tm.Status.Conditions = []metav1.Condition{{
					Type: v1beta1.TrafficMapPublished, Status: metav1.ConditionTrue,
					Reason: "Published", LastTransitionTime: metav1.Now(),
				}}
			},
			wantBlock: true,
		},
		{
			name: "conflicting controller with matching provenance",
			configure: func(tm *v1beta1.TrafficMap, source *v1beta1.InferenceService) {
				owner := *metav1.NewControllerRef(source,
					v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
				owner.UID = "other-source-uid"
				tm.OwnerReferences = []metav1.OwnerReference{owner}
				tm.Status.SourceUID = source.UID
			},
			wantBlock: true,
		},
		{
			name: "ownerless mismatched provenance is foreign despite publication evidence",
			configure: func(tm *v1beta1.TrafficMap, _ *v1beta1.InferenceService) {
				tm.Status.SourceUID = "other-source-uid"
				tm.Status.Published = true
				tm.Finalizers = []string{TrafficMapPublisherFinalizer}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scheme := testScheme(t)
			worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name: "svc", Namespace: "prod",
					Labels: map[string]string{PlacementOriginLabel: "uid-1"},
				},
			}))
			clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
				"a": workloadcluster.NewNeverCachingClient(worker),
			}}
			source := srcISVC("gpu=gb300")
			source.Finalizers = []string{PlacementFinalizer}
			tm := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
				Name: source.Name, Namespace: source.Namespace, UID: "traffic-map-uid",
			}}
			tc.configure(tm, source)
			r, controlPlane := newPlacer(scheme, clusters, source, tm)
			require.NoError(t, controlPlane.Delete(context.Background(), source))

			result, err := r.Reconcile(context.Background(), req())

			require.NoError(t, err)
			assert.Equal(t, tc.wantBlock, result.RequeueAfter > 0)
			assert.Equal(t, tc.wantBlock, hasDerived(t, worker))
			liveSource := &v1beta1.InferenceService{}
			err = controlPlane.Get(context.Background(), req().NamespacedName, liveSource)
			if tc.wantBlock {
				require.NoError(t, err)
				assert.Contains(t, liveSource.Finalizers, PlacementFinalizer)
			} else {
				assert.True(t, apierrors.IsNotFound(err))
			}
		})
	}
}

type trafficMapGetErrorReader struct {
	client.Reader
	err error
}

func (r trafficMapGetErrorReader) Get(
	ctx context.Context,
	key client.ObjectKey,
	object client.Object,
	opts ...client.GetOption,
) error {
	if _, ok := object.(*v1beta1.TrafficMap); ok {
		return r.err
	}
	return r.Reader.Get(ctx, key, object, opts...)
}

func TestReconcileDelete_TrafficMapReadFailureKeepsDerived(t *testing.T) {
	scheme := testScheme(t)
	worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc",
			Namespace: "prod",
			Labels:    map[string]string{PlacementOriginLabel: "uid-1"},
		},
	}))
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	isvc := srcISVC("gpu=gb300")
	isvc.Finalizers = []string{PlacementFinalizer}
	r, controlPlane := newPlacer(scheme, clusters, isvc)
	require.NoError(t, controlPlane.Delete(context.Background(), isvc))
	r.APIReader = trafficMapGetErrorReader{
		Reader: controlPlane,
		err:    apierrors.NewInternalError(errors.New("TrafficMap read failed")),
	}

	_, err := r.Reconcile(context.Background(), req())

	require.ErrorContains(t, err, "check TrafficMap teardown barrier")
	assert.True(t, hasDerived(t, worker), "an uncertain barrier must fail closed before backend teardown")
	liveISVC := &v1beta1.InferenceService{}
	require.NoError(t, controlPlane.Get(context.Background(), req().NamespacedName, liveISVC))
	assert.Contains(t, liveISVC.Finalizers, PlacementFinalizer)
}

func TestReconcileDelete_UsesAuthoritativeReaderForOrphanBarrier(t *testing.T) {
	scheme := testScheme(t)
	worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod",
			Labels: map[string]string{PlacementOriginLabel: "uid-1"},
		},
	}))
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	source := srcISVC("gpu=gb300")
	source.Finalizers = []string{PlacementFinalizer}
	r, cacheClient := newPlacer(scheme, clusters, source)
	liveMap := &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: source.Name, Namespace: source.Namespace, UID: "traffic-map-uid",
		},
		Status: v1beta1.TrafficMapStatus{SourceUID: source.UID},
	}
	r.APIReader = fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(liveMap))
	require.NoError(t, cacheClient.Delete(context.Background(), source))
	require.True(t, apierrors.IsNotFound(cacheClient.Get(
		context.Background(), req().NamespacedName, &v1beta1.TrafficMap{},
	)), "the cached client intentionally does not contain the live TrafficMap")

	result, err := r.Reconcile(context.Background(), req())

	require.NoError(t, err)
	assert.Positive(t, result.RequeueAfter)
	assert.True(t, hasDerived(t, worker))
	liveSource := &v1beta1.InferenceService{}
	require.NoError(t, cacheClient.Get(context.Background(), req().NamespacedName, liveSource))
	assert.Contains(t, liveSource.Finalizers, PlacementFinalizer)
}

func TestReconcileDelete_MissingAPIReaderKeepsDerived(t *testing.T) {
	scheme := testScheme(t)
	worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod",
			Labels: map[string]string{PlacementOriginLabel: "uid-1"},
		},
	}))
	clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
		"a": workloadcluster.NewNeverCachingClient(worker),
	}}
	source := srcISVC("gpu=gb300")
	source.Finalizers = []string{PlacementFinalizer}
	r, controlPlane := newPlacer(scheme, clusters, source)
	r.APIReader = nil
	require.NoError(t, controlPlane.Delete(context.Background(), source))

	_, err := r.Reconcile(context.Background(), req())

	require.ErrorContains(t, err, "API reader is not configured")
	assert.True(t, hasDerived(t, worker))
	liveSource := &v1beta1.InferenceService{}
	require.NoError(t, controlPlane.Get(context.Background(), req().NamespacedName, liveSource))
	assert.Contains(t, liveSource.Finalizers, PlacementFinalizer)
}

func TestReconcileDelete_ForeignOrMalformedTrafficMapDoesNotBlock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*metav1.OwnerReference)
	}{
		{name: "different UID", mutate: func(owner *metav1.OwnerReference) { owner.UID = "other-source-uid" }},
		{name: "different API version", mutate: func(owner *metav1.OwnerReference) { owner.APIVersion = "other.example/v1" }},
		{name: "different kind", mutate: func(owner *metav1.OwnerReference) { owner.Kind = "Other" }},
		{name: "different name", mutate: func(owner *metav1.OwnerReference) { owner.Name = "other" }},
		{name: "not controller", mutate: func(owner *metav1.OwnerReference) { owner.Controller = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := testScheme(t)
			worker := fakeclient.New(t, fakeclient.WithScheme(scheme), fakeclient.WithObjects(&v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "svc",
					Namespace: "prod",
					Labels:    map[string]string{PlacementOriginLabel: "uid-1"},
				},
			}))
			clusters := fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{
				"a": workloadcluster.NewNeverCachingClient(worker),
			}}
			isvc := srcISVC("gpu=gb300")
			isvc.Finalizers = []string{PlacementFinalizer}
			owner := metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))
			tc.mutate(owner)
			foreign := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
				Name:            isvc.Name,
				Namespace:       isvc.Namespace,
				UID:             "foreign-map-uid",
				OwnerReferences: []metav1.OwnerReference{*owner},
			}}
			r, controlPlane := newPlacer(scheme, clusters, isvc, foreign)
			require.NoError(t, controlPlane.Delete(context.Background(), isvc))

			_, err := r.Reconcile(context.Background(), req())

			require.NoError(t, err)
			assert.False(t, hasDerived(t, worker))
			preserved := &v1beta1.TrafficMap{}
			require.NoError(t, controlPlane.Get(context.Background(), req().NamespacedName, preserved))
			assert.Equal(t, types.UID("foreign-map-uid"), preserved.UID)
		})
	}
}

func TestInvalidPlacementCannotAcquireFinalizer(t *testing.T) {
	for _, tt := range []struct {
		name, placement  string
		legacyAnnotation bool
		router           bool
		wantMessage      string
	}{
		{name: "missing explicit mode", placement: `{}`},
		{name: "null affinity", placement: `{"mode":"Single","clusterAffinity":null}`},
		{name: "empty affinity", placement: `{"mode":"Single","clusterAffinity":[]}`},
		{name: "unsupported mode", placement: `{"mode":"Unexpected"}`},
		{name: "obsolete annotation beside typed intent", placement: `{"mode":"Single"}`, legacyAnnotation: true},
		{name: "a Split router weight needs a router minimum", placement: `{"mode":"Split","clusterAffinity":[{"weights":{"router":{"min":2}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}`,
			router: true, wantMessage: "set a positive router.minReplicas"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := srcISVC("")
			if err := json.Unmarshal([]byte(tt.placement), &source.Spec.Placement); err != nil {
				t.Fatal(err)
			}
			if source.Spec.Placement != nil {
				source.Spec.Placement.Policy = v1beta1.PlacementPolicyClusterAffinity
			}
			if tt.legacyAnnotation {
				source.Annotations[ClusterSelectorAnnotation] = ""
			}
			if tt.router {
				source.Spec.Router = &v1beta1.RouterSpec{}
			}
			before := source.DeepCopy()
			r, cp := newPlacer(testScheme(t), fakeClusters{}, source)
			if _, err := r.Reconcile(t.Context(), req()); err != nil {
				t.Fatal(err)
			}
			got := &v1beta1.InferenceService{}
			if err := cp.Get(t.Context(), client.ObjectKeyFromObject(source), got); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(before.Spec, got.Spec); diff != "" {
				t.Fatalf("invalid intent was normalized:\n%s", diff)
			}
			if diff := cmp.Diff(before.Finalizers, got.Finalizers); diff != "" {
				t.Fatalf("invalid source acquired ownership:\n%s", diff)
			}
			condition := got.Status.GetCondition(apis.ConditionType(v1beta1.PlacementInputValid))
			if condition == nil {
				t.Fatal("missing actionable input condition")
			}
			if diff := cmp.Diff(corev1.ConditionFalse, condition.Status); diff != "" {
				t.Fatal(diff)
			}
			if condition.Message == "" {
				t.Fatal("missing validation message")
			}
			if tt.wantMessage != "" && !strings.Contains(condition.Message, tt.wantMessage) {
				t.Fatalf("message %q does not contain %q", condition.Message, tt.wantMessage)
			}
		})
	}
}

func TestPlacementReconcileLeavesNonparticipantsUntouched(t *testing.T) {
	for _, tt := range []struct {
		name      string
		configure func(*v1beta1.InferenceService)
	}{
		{name: "local service"},
		{name: "local finalizer", configure: func(s *v1beta1.InferenceService) { s.Finalizers = []string{"example.com/local-controller"} }},
		{name: "placement finalizer without current intent", configure: func(s *v1beta1.InferenceService) { s.Finalizers = []string{PlacementFinalizer} }},
		{name: "retained placement status without intent", configure: func(s *v1beta1.InferenceService) {
			s.Status.Placement = &v1beta1.PlacementStatus{Cluster: "member-a", Phase: v1beta1.PlacementPhasePlaced}
		}},
		{name: "derived label with copied typed intent", configure: func(s *v1beta1.InferenceService) {
			s.Labels = map[string]string{PlacementOriginLabel: "source-uid"}
			s.Spec.Placement = &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSingle}
		}},
		{name: "derived annotation with copied legacy intent", configure: func(s *v1beta1.InferenceService) {
			s.Annotations = map[string]string{PlacementOriginUIDAnnotation: "source-uid", ClusterSelectorAnnotation: "region=west"}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "model-service", Namespace: "team-a", UID: "local-uid"}}
			source.Status.Conditions = append(source.Status.Conditions, apis.Condition{Type: apis.ConditionReady, Status: corev1.ConditionTrue, Reason: "Serving"})
			if tt.configure != nil {
				tt.configure(source)
			}
			r, cl := newPlacer(testScheme(t), nil, source)
			r.Client = fakeclient.Wrap(t, cl.(client.WithWatch), fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("nonparticipant listed placement resources")))
			key := client.ObjectKeyFromObject(source)
			var want v1beta1.InferenceService
			if err := cl.Get(context.Background(), key, &want); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(ctrl.Result{}, result); diff != "" {
					t.Fatalf("result (-want +got):\n%s", diff)
				}
			}
			var got v1beta1.InferenceService
			if err := cl.Get(context.Background(), key, &got); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Fatalf("nonparticipant changed (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPlacementParticipationRequiresSourceIntent(t *testing.T) {
	for _, tt := range []struct {
		name    string
		service *v1beta1.InferenceService
		want    bool
	}{
		{name: "nil service"},
		{name: "local service", service: &v1beta1.InferenceService{}},
		{name: "explicit placement", service: &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}}}, want: true},
		{name: "legacy selector", service: &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{ClusterSelectorAnnotation: "region=west"}}}, want: true},
		{name: "derived label", service: &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{PlacementOriginLabel: "source-uid"}, Annotations: map[string]string{ClusterSelectorAnnotation: "region=west"}}}},
		{name: "derived annotation", service: &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{PlacementOriginUIDAnnotation: "source-uid", ClusterSelectorAnnotation: "region=west"}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var wantIndex []string
			if tt.want {
				wantIndex = []string{placementEligibleIndexValue}
			}
			if diff := cmp.Diff(wantIndex, placementEligibleIndexExtractor(tt.service)); diff != "" {
				t.Fatalf("participation index (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.want, IsPlacementEligible(tt.service)); diff != "" {
				t.Fatalf("participation (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPlacementDeletionReleasesFormerParticipant(t *testing.T) {
	source := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "model-service", Namespace: "team-a", UID: "source-uid",
		Finalizers: []string{PlacementFinalizer}, DeletionTimestamp: &metav1.Time{Time: metav1.Now().Time},
	}}
	r, cl := newPlacer(testScheme(t), fakeClusters{}, source)
	key := client.ObjectKeyFromObject(source)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var got v1beta1.InferenceService
	err := cl.Get(context.Background(), key, &got)
	if diff := cmp.Diff(true, apierrors.IsNotFound(err)); diff != "" {
		t.Fatalf("former participant deleted (-want +got):\n%s; error: %v", diff, err)
	}
}

// ownedMember is a standing derived of srcISVC with a worker-added label.
func ownedMember() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: memberKey.Name, Namespace: memberKey.Namespace, UID: "member-uid",
		Labels: map[string]string{"worker.io/managed": "yes", PlacementOriginLabel: "uid-1"},
	}}
}

// foreignMember is a same-named service no placement source derived.
func foreignMember(uid types.UID) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: memberKey.Name, Namespace: memberKey.Namespace, UID: uid,
			Labels: map[string]string{"owner": "some-user"},
		},
		Spec: v1beta1.InferenceServiceSpec{
			Router: &v1beta1.RouterSpec{Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "user-container", Image: "user-img"}}},
		},
	}
}

// bumpMemberStatus models the member reconciler's status write: it advances
// the resourceVersion without touching spec or metadata.
func bumpMemberStatus(ctx context.Context, t *testing.T, c client.Client) {
	t.Helper()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(ctx, memberKey, cur))
	cur.Status.ObservedGeneration++
	require.NoError(t, c.Status().Update(ctx, cur))
}

func placerFor(t *testing.T, s *runtime.Scheme, member workloadcluster.SelectivelyCachingClient) *Reconciler {
	t.Helper()
	r, _ := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"a": member}}, srcISVC(""), readyWC("a", nil))
	return r
}

func liveMember(t *testing.T, c client.Client) *v1beta1.InferenceService {
	t.Helper()
	got := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(context.Background(), memberKey, got))
	return got
}

// A member whose status is rewritten while the placer verifies remote inputs
// must still accept the placer's write.
func TestPlaceOnWritesThroughMemberStatusChurn(t *testing.T) {
	s := testScheme(t)
	worker := memberWorker(t, s, fakeclient.WithObjects(ownedMember()), fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if _, runtimeRead := obj.(*v1beta1.ClusterServingRuntime); runtimeRead {
			bumpMemberStatus(ctx, t, c)
		}
		return nil
	}}))
	r := placerFor(t, s, workloadcluster.NewNeverCachingClient(worker))

	require.NoError(t, r.placeOn(t.Context(), "a", srcISVC(""), false))

	got := liveMember(t, worker)
	assert.NotNil(t, got.Spec.Engine, "desired spec applied")
	assert.Equal(t, "uid-1", got.Labels[PlacementOriginLabel])
	assert.Equal(t, "yes", got.Labels["worker.io/managed"], "worker label preserved")
}

// A conflict returns to reconciliation before attempting another member write.
func TestPlaceOnRetriesMemberConflictOnNextReconcile(t *testing.T) {
	s := testScheme(t)
	updates := fakeclient.CountingVerb(fakeclient.Update)
	worker := memberWorker(t, s, fakeclient.WithObjects(ownedMember()), updates, fakeclient.WithInterceptors(interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if updates.Count() == 1 {
			bumpMemberStatus(ctx, t, c)
		}
		return c.Update(ctx, obj, opts...)
	}}))
	r := placerFor(t, s, workloadcluster.NewNeverCachingClient(worker))

	require.True(t, apierrors.IsConflict(r.placeOn(t.Context(), "a", srcISVC(""), false)))
	assert.Equal(t, 1, updates.Count(), "a conflict must not loop over the same cached state")
	require.NoError(t, r.placeOn(t.Context(), "a", srcISVC(""), false))

	assert.Equal(t, 2, updates.Count(), "one conflicted write and one subsequent reconcile")
	got := liveMember(t, worker)
	assert.NotNil(t, got.Spec.Engine, "desired spec applied")
	assert.Equal(t, "uid-1", got.Labels[PlacementOriginLabel])
	assert.Equal(t, "yes", got.Labels["worker.io/managed"], "worker label preserved")
	assert.Equal(t, int64(1), got.Status.ObservedGeneration, "concurrent status write preserved")
}

// Each reconciliation checks ownership before replacing a member.
func TestPlaceOnRetryRechecksMemberOwnership(t *testing.T) {
	for _, tt := range []struct {
		name    string
		initial []client.Object
		race    func(context.Context, *testing.T, client.WithWatch)
		wantErr string
		want    func(*testing.T, *v1beta1.InferenceService)
	}{
		{
			name:    "origin markers removed",
			initial: []client.Object{ownedMember()},
			race: func(ctx context.Context, t *testing.T, c client.WithWatch) {
				cur := &v1beta1.InferenceService{}
				require.NoError(t, c.Get(ctx, memberKey, cur))
				delete(cur.Labels, PlacementOriginLabel)
				require.NoError(t, c.Update(ctx, cur))
			},
			wantErr: "refusing to overwrite non-derived InferenceService",
			want: func(t *testing.T, got *v1beta1.InferenceService) {
				assert.Empty(t, got.Labels[PlacementOriginLabel], "origin label not restamped")
				assert.Nil(t, got.Spec.Engine, "spec not replaced")
			},
		},
		{
			name:    "replaced by a foreign service",
			initial: []client.Object{ownedMember()},
			race: func(ctx context.Context, t *testing.T, c client.WithWatch) {
				require.NoError(t, c.Delete(ctx, ownedMember()))
				require.NoError(t, c.Create(ctx, foreignMember("foreign-uid")))
			},
			wantErr: "refusing to overwrite non-derived InferenceService",
			want: func(t *testing.T, got *v1beta1.InferenceService) {
				assert.Equal(t, types.UID("foreign-uid"), got.UID)
				assert.Empty(t, got.Labels[PlacementOriginLabel], "origin label not stamped")
				assert.NotNil(t, got.Spec.Router, "foreign spec preserved")
				assert.Nil(t, got.Spec.Engine, "foreign spec preserved")
			},
		},
		{
			name:    "replaced by another derived instance",
			initial: []client.Object{ownedMember()},
			race: func(ctx context.Context, t *testing.T, c client.WithWatch) {
				require.NoError(t, c.Delete(ctx, ownedMember()))
				replacement := ownedMember()
				replacement.UID = "replacement-uid"
				require.NoError(t, c.Create(ctx, replacement))
			},
			wantErr: "replaced after backend verification",
			want: func(t *testing.T, got *v1beta1.InferenceService) {
				assert.Equal(t, types.UID("replacement-uid"), got.UID)
				assert.Nil(t, got.Spec.Engine, "unverified instance not written")
			},
		},
		{
			name: "foreign service created concurrently",
			race: func(ctx context.Context, t *testing.T, c client.WithWatch) {
				require.NoError(t, c.Create(ctx, foreignMember("foreign-uid")))
			},
			wantErr: "refusing to overwrite non-derived InferenceService",
			want: func(t *testing.T, got *v1beta1.InferenceService) {
				assert.Equal(t, types.UID("foreign-uid"), got.UID)
				assert.Nil(t, got.Spec.Engine, "foreign spec preserved")
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := testScheme(t)
			raced := false
			race := func(ctx context.Context, c client.WithWatch) {
				if !raced {
					raced = true
					tt.race(ctx, t, c)
				}
			}
			worker := memberWorker(t, s, fakeclient.WithObjects(tt.initial...), fakeclient.WithInterceptors(interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					race(ctx, c)
					return c.Update(ctx, obj, opts...)
				},
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, member := obj.(*v1beta1.InferenceService); member {
						race(ctx, c)
					}
					return c.Create(ctx, obj, opts...)
				},
			}))
			r := placerFor(t, s, workloadcluster.NewNeverCachingClient(worker))

			err := r.placeOn(t.Context(), "a", srcISVC(""), false)
			require.True(t, isMemberWriteRace(err), "the API must reject the concurrent replacement: %v", err)
			if tt.name != "replaced by another derived instance" {
				require.ErrorContains(t, r.placeOn(t.Context(), "a", srcISVC(""), false), tt.wantErr)
			}
			require.True(t, raced, "the write raced the ownership change")
			tt.want(t, liveMember(t, worker))
		})
	}
}

// Stale observations may reject a write, but cannot overwrite newer member state.
func TestPlaceOnWaitsForMemberCacheAfterConflict(t *testing.T) {
	s := testScheme(t)
	worker := memberWorker(t, s, fakeclient.WithObjects(ownedMember()))
	cached := &staleCacheClient{WithWatch: worker, stale: liveMember(t, worker)}
	bumpMemberStatus(t.Context(), t, worker)
	r := placerFor(t, s, cached)

	require.True(t, apierrors.IsConflict(r.placeOn(t.Context(), "a", srcISVC(""), false)))
	assert.Nil(t, liveMember(t, worker).Spec.Engine)
	cached.stale = liveMember(t, worker)
	require.NoError(t, r.placeOn(t.Context(), "a", srcISVC(""), false))
	assert.NotNil(t, liveMember(t, worker).Spec.Engine)
}

func TestPolicyPruningUsesSuccessfulWriteResponse(t *testing.T) {
	for _, pruned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pruned=%t", pruned), func(t *testing.T) {
			s := testScheme(t)
			worker := memberWorker(t, s, fakeclient.WithObjects(ownedMember()), fakeclient.WithInterceptors(interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if pruned {
					obj.(*v1beta1.InferenceService).Spec.Engine.AutoscalerPolicyRef = nil
				}
				return c.Update(ctx, obj, opts...)
			}}))
			cached := &staleCacheClient{WithWatch: worker, stale: liveMember(t, worker)}
			src := srcISVCWithRef("")
			r, _ := newPlacer(s, fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"a": cached}}, src, readyWC("a", nil))
			require.NoError(t, r.placeOn(t.Context(), "a", src, false))
			for range policyPruneRevertThreshold {
				require.True(t, apierrors.IsConflict(r.placeOn(t.Context(), "a", src, false)))
			}
			require.Empty(t, r.policyState().prunedMembers(src.UID), "stale cache retries cannot establish repeated pruning")
			for range policyPruneRevertThreshold {
				cached.stale = liveMember(t, worker)
				require.NoError(t, r.placeOn(t.Context(), "a", src, false))
			}
			if pruned {
				require.Equal(t, []string{"a"}, r.policyState().prunedMembers(src.UID))
			} else {
				require.Empty(t, r.policyState().prunedMembers(src.UID))
			}
		})
	}
}

func wcWithReady(status metav1.ConditionStatus, labels map[string]string) *v1beta1.WorkloadCluster {
	return &v1beta1.WorkloadCluster{
		ObjectMeta: metav1.ObjectMeta{Labels: labels},
		Status: v1beta1.WorkloadClusterStatus{
			Conditions: []metav1.Condition{{Type: v1beta1.WorkloadClusterReady, Status: status}},
		},
	}
}

// Routine status heartbeats (Ready unchanged, labels unchanged) must NOT
// re-enqueue ISVCs — this is the fan-out the predicate exists to suppress.
func TestPlacementRelevantClusterChange_DropsHeartbeat(t *testing.T) {
	wc := wcWithReady(metav1.ConditionTrue, map[string]string{"region": "region-a"})
	// Same readiness + labels, a fresh re-stamp of the Ready condition (new
	// LastTransitionTime / resourceVersion the heartbeat would carry).
	updated := wcWithReady(metav1.ConditionTrue, map[string]string{"region": "region-a"})
	assert.False(t, placementRelevantClusterChange.Update(event.UpdateEvent{ObjectOld: wc, ObjectNew: updated}))
}

// A readiness flip changes placement candidacy and MUST re-enqueue.
func TestPlacementRelevantClusterChange_ReadyFlip(t *testing.T) {
	old := wcWithReady(metav1.ConditionTrue, nil)
	updated := wcWithReady(metav1.ConditionFalse, nil)
	assert.True(t, placementRelevantClusterChange.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: updated}))
	assert.True(t, placementRelevantClusterChange.Update(event.UpdateEvent{ObjectOld: updated, ObjectNew: old}))
}

// A label change can change which clusters a selector matches and MUST re-enqueue.
func TestPlacementRelevantClusterChange_LabelChange(t *testing.T) {
	old := wcWithReady(metav1.ConditionTrue, map[string]string{"region": "region-a"})
	updated := wcWithReady(metav1.ConditionTrue, map[string]string{"region": "region-b"})
	assert.True(t, placementRelevantClusterChange.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: updated}))
}

// Create/Delete (capacity appears/disappears) always re-enqueue.
func TestPlacementRelevantClusterChange_CreateDelete(t *testing.T) {
	wc := wcWithReady(metav1.ConditionTrue, nil)
	assert.True(t, placementRelevantClusterChange.Create(event.CreateEvent{Object: wc}))
	assert.True(t, placementRelevantClusterChange.Delete(event.DeleteEvent{Object: wc}))
}

// A result that re-enqueues the request carries the normal queue priority
// unless the pass set one; a result that ends the pass carries none.
func TestNormalizeRetryPriority(t *testing.T) {
	for _, tc := range []struct {
		name string
		res  ctrl.Result
		err  error
		want *int
	}{
		{name: "done", res: ctrl.Result{}, want: nil},
		{name: "retry after a delay", res: ctrl.Result{RequeueAfter: time.Minute}, want: ptr.To(retryPriority)},
		{name: "immediate requeue", res: ctrl.Result{Requeue: true}, want: ptr.To(retryPriority)}, //nolint:staticcheck // the conflict path still uses Requeue
		{name: "error", res: ctrl.Result{}, err: errors.New("member unreachable"), want: ptr.To(retryPriority)},
		{name: "priority chosen by the pass", res: ctrl.Result{RequeueAfter: time.Minute, Priority: ptr.To(5)}, want: ptr.To(5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeRetryPriority(tc.res, tc.err).Priority
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("priority = %v, want %v", deref(got), deref(tc.want))
			}
		})
	}
}

func deref(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

// A source delivered by the informer's initial list enters the priority queue
// at the low priority. If its retry keeps that priority, continuously present
// normal-priority work starves it for good; with the normalized priority it is
// served within a bounded number of turns.
func TestRetryPriority_InitialListSourceIsServedBehindLiveWork(t *testing.T) {
	q := priorityqueue.New[reconcile.Request]("placement-retry-priority")
	defer q.ShutDown()
	request := func(name string) reconcile.Request {
		return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "team", Name: name}}
	}
	// Len flushes the queue's add buffer before it counts the ready items,
	// so an item added without a delay is counted as soon as Add returns.
	requireLength := func(n int) {
		t.Helper()
		if got := q.Len(); got != n {
			t.Fatalf("queue length %d, want %d", got, n)
		}
	}
	h := &handler.EnqueueRequestForObject{}
	cold := map[string]bool{"cold-a": true, "cold-b": true}
	for name := range cold {
		h.Create(context.Background(), event.CreateEvent{
			Object:          &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team"}},
			IsInInitialList: true,
		}, q)
	}
	requireLength(2)
	// The first pass of each cold source fails transiently; the retry keeps the
	// priority the request entered with, as the controller does when the
	// result names none. It re-enters at once: the queue orders its ready
	// items by priority and then by arrival, so a retry that waited out a
	// delay first would take the same place.
	for range 2 {
		item, priority, _ := q.GetWithPriority()
		if priority != handler.LowPriority {
			t.Fatalf("initial-list item entered at priority %d, want %d", priority, handler.LowPriority)
		}
		q.Done(item)
		q.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(priority)}, item)
	}
	requireLength(2)
	for _, name := range []string{"busy-a", "busy-b", "busy-c"} {
		q.Add(request(name))
	}
	requireLength(5)
	coldRuns := 0
	for range 100 {
		item, priority, _ := q.GetWithPriority()
		if cold[item.Name] {
			coldRuns++
		}
		q.Done(item)
		q.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(priority)}, item)
		requireLength(5)
	}
	if coldRuns != 0 {
		t.Fatalf("a preserved low priority let the cold sources run %d times behind live work; this test expects zero", coldRuns)
	}
	// With the controller's normalized retry result, the cold sources rejoin
	// the normal-priority rotation and are served within a few turns while
	// the live work keeps coming back.
	retry := normalizeRetryPriority(ctrl.Result{RequeueAfter: time.Minute}, nil)
	q.AddWithOpts(priorityqueue.AddOpts{Priority: retry.Priority}, request("cold-a"), request("cold-b"))
	served := map[string]bool{}
	for range 5 {
		item, priority, _ := q.GetWithPriority()
		q.Done(item)
		if cold[item.Name] {
			served[item.Name] = true
			continue
		}
		q.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(priority)}, item)
	}
	if len(served) != 2 {
		t.Fatalf("cold sources served within five turns: %v, want both", served)
	}
}

// validateWiring is the composition-root guard: production setup must
// fail fast when the authoritative reader is missing instead of
// silently degrading every live read to the lagging cache.

func TestValidateWiring(t *testing.T) {
	r := &Reconciler{}
	if err := r.validateWiring(); err == nil {
		t.Fatal("nil APIReader must be rejected at setup")
	}
	r.APIReader = fakeclient.New(t)
	if err := r.validateWiring(); err != nil {
		t.Fatalf("wired APIReader must pass: %v", err)
	}
}
