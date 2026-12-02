package routing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	k8sptr "k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	placementendpoint "sigs.k8s.io/ome/pkg/controller/v1beta1/placement/endpoint"
	"sigs.k8s.io/ome/pkg/trafficdrain"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/validation"
)

// trafficMapReadsFail makes every TrafficMap read through a view fail with
// err while other kinds read from the store: a cache that has not seen the
// map yet, or an authoritative reader that cannot be reached.
func trafficMapReadsFail(err error) fakeclient.Option {
	return fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, err).OnKind(&v1beta1.TrafficMap{})
}

// trafficMapNotFound is the answer of a cache that has not seen the test's
// TrafficMap.
func trafficMapNotFound() error {
	return apierrors.NewNotFound(schema.GroupResource{
		Group: v1beta1.SchemeGroupVersion.Group, Resource: "trafficmaps",
	}, testName)
}

func testCapacityState(t *testing.T) (*CapacityPoller, ResolvedCapacityPolicy) {
	t.Helper()
	config := controllerTestCapacityConfig()
	digest, err := capacityPolicyDigest(config)
	require.NoError(t, err)
	return &CapacityPoller{
			Clock: clocktesting.NewFakeClock(capacityTestNow),
			state: map[capacityKey]*capacityState{},
		}, ResolvedCapacityPolicy{
			Enabled:      true,
			Capacity:     config,
			PolicyDigest: digest,
		}
}

func recordCapacity(
	t *testing.T,
	capacity *CapacityPoller,
	policy ResolvedCapacityPolicy,
	isvc *v1beta1.InferenceService,
	candidate int,
	reported *int32,
	reason string,
) {
	t.Helper()
	target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[candidate], "")
	var value *float64
	if reported != nil {
		v := float64(*reported)
		value = &v
	}
	require.True(t, capacity.record(target, policy, value, reason))
}

func failingProbeState(
	t *testing.T,
	isvc *v1beta1.InferenceService,
	policy AllFailedPolicy,
	clusters ...string,
) (*Prober, ResolvedProbePolicy) {
	t.Helper()
	config := testProbeConfig()
	config.AllFailedPolicy = policy
	resolved := testProbePolicy(t, config)
	prober := &Prober{state: map[probeIdentity]*targetProbeState{}}
	wanted := make(map[string]struct{}, len(clusters))
	for _, cluster := range clusters {
		wanted[cluster] = struct{}{}
	}
	for _, candidate := range isvc.Status.Placement.Candidates {
		if _, ok := wanted[candidate.Cluster]; !ok {
			continue
		}
		target := targetForCandidate(isvc, &candidate, resolved.PolicyDigest)
		endpoint, err := CanonicalEndpoint(target.URL)
		require.NoError(t, err)
		identity := identityForTarget(target)
		identity.Endpoint = endpoint
		prober.state[identity] = &targetProbeState{
			identity:            identity,
			gated:               true,
			hasConclusiveResult: true,
			lastResult:          v1beta1.ProbeResultFailing,
			observed:            true,
		}
	}
	return prober, resolved
}

func controllerProbeSpec(config ProbeConfig) *v1beta1.RoutingProbeSpec {
	acceptStatuses := make([]int32, len(config.AcceptStatuses))
	for i, status := range config.AcceptStatuses {
		acceptStatuses[i] = int32(status)
	}
	gateStatuses := make([]int32, len(config.GateStatuses))
	for i, status := range config.GateStatuses {
		gateStatuses[i] = int32(status)
	}
	return &v1beta1.RoutingProbeSpec{
		Path:             config.Path,
		Method:           config.Method,
		AcceptStatuses:   acceptStatuses,
		GateStatuses:     gateStatuses,
		Period:           &metav1.Duration{Duration: config.Period},
		Timeout:          &metav1.Duration{Duration: config.Timeout},
		FailureThreshold: int32(config.FailureThreshold),
		SuccessThreshold: int32(config.SuccessThreshold),
		AllFailedPolicy:  v1beta1.RoutingAllFailedPolicy(config.AllFailedPolicy),
	}
}

func controllerTestCapacityConfig() CapacityConfig {
	return CapacityConfig{
		Path:    "/capacity",
		Method:  http.MethodGet,
		Format:  FormatReport,
		Period:  2 * time.Second,
		Timeout: time.Second,
		Samples: 1,
		Quorum:  1,
		MaxAge:  10 * time.Second,
	}
}

func newControllerCapacityPoller(
	t *testing.T,
	client *http.Client,
	clk *clocktesting.FakeClock,
) *CapacityPoller {
	t.Helper()
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	poller, err := NewCapacityPoller(executor, client, clk, 1<<10)
	require.NoError(t, err)
	return poller
}

// routableCond returns the Routable condition, or nil when absent.
func routableCond(tm *v1beta1.TrafficMap) *metav1.Condition {
	return apimeta.FindStatusCondition(tm.Status.Conditions, v1beta1.TrafficMapRoutable)
}

func capacityFallbackCond(tm *v1beta1.TrafficMap) *metav1.Condition {
	return apimeta.FindStatusCondition(tm.Status.Conditions, v1beta1.TrafficMapCapacityFallback)
}

// reconcileScenario is one row of TestReconcile: what the pass finds, how the
// reconciler is wired, what the pass must return, and the checks after it.
type reconcileScenario struct {
	config  Config
	objects []client.Object
	// clientOptions are the behaviours the fake client is built with, for
	// rows whose delete fails.
	clientOptions []fakeclient.Option
	// wire adjusts the built reconciler before the pass: it swaps a client
	// or reader, or attaches a prober or a capacity poller.
	wire func(r *Reconciler, c client.WithWatch)
	// wantErr is text the pass's error must contain; empty means the pass
	// must succeed.
	wantErr string
	check   func(t *testing.T, pass reconcilePass)
}

// reconcilePass is what a row checks after the pass: the reconciler for
// further passes, the client the TrafficMap is read from, and the result.
type reconcilePass struct {
	reconciler *Reconciler
	client     client.Client
	result     ctrl.Result
}

// reconcileVariant is one input of a row whose variants share their checks.
type reconcileVariant struct {
	name     string
	scenario func(t *testing.T) reconcileScenario
}

// reconcileRow is one situation and its outcome: a scenario, or the named
// variants of one scenario. Each is built fresh when it runs.
type reconcileRow struct {
	name     string
	scenario func(t *testing.T) reconcileScenario
	variants []reconcileVariant
}

// runReconcileScenario builds the client and the reconciler, runs one pass on
// the test key, checks the pass's error, and hands the rest to the row.
func runReconcileScenario(t *testing.T, s reconcileScenario) {
	t.Helper()
	c := newRoutingClient(t, s.objects, s.clientOptions...)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: s.config}
	if s.wire != nil {
		s.wire(r, c)
	}
	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: testName, Namespace: testNS},
	})
	if s.wantErr == "" {
		require.NoError(t, err)
	} else {
		require.ErrorContains(t, err, s.wantErr)
	}
	s.check(t, reconcilePass{reconciler: r, client: c, result: result})
}

// ownedTrafficMap is a TrafficMap controlled by the InferenceService, with the
// identity the fake client needs for a fenced delete.
func ownedTrafficMap(isvc *v1beta1.InferenceService) *v1beta1.TrafficMap {
	return &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            testName,
			Namespace:       testNS,
			UID:             "traffic-map-uid",
			ResourceVersion: "1",
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
			},
		},
	}
}

// deletingISVC is a Placed InferenceService whose deletion waits on a
// finalizer, so the pass sees it on its way out.
func deletingISVC() *v1beta1.InferenceService {
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	now := metav1.Now()
	isvc.DeletionTimestamp = &now
	isvc.Finalizers = []string{"example.com/hold-source"}
	return isvc
}

// conflictOnDelete is the error the fake client returns when a fenced delete
// finds the object changed.
func conflictOnDelete(object client.Object) error {
	return apierrors.NewConflict(
		schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "trafficmaps"},
		object.GetName(),
		apierrors.NewBadRequest("delete preconditions no longer match"),
	)
}

// endpointServer serves the handler for one row and closes with it.
func endpointServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func TestReconcile(t *testing.T) {
	rows := []reconcileRow{
		// Weights follow the placement mode, the ready replicas and the
		// capacity factors.
		{
			name: "SplitGeneratesWeightedTrafficMap",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"b", "a"}, []int32{2, 5}, []int32{2, 5})
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok, "TrafficMap should be generated")
						assert.Equal(t, isvc.UID, tm.Status.SourceUID)
						assert.Equal(t, testName, tm.Spec.Service)
						assert.Equal(t, v1beta1.PlacementModeSplit, tm.Spec.Mode)
						assert.Equal(t, int64(7), tm.Spec.ObservedISVCGeneration)

						require.Len(t, tm.Spec.Entries, 2)
						// Entries are cluster-sorted: "a" (5 replicas) then "b" (2 replicas) -> 5:2.
						assert.Equal(t, "a", tm.Spec.Entries[0].Cluster)
						assert.Equal(t, int32(5), tm.Spec.Entries[0].Weight)
						assert.True(t, tm.Spec.Entries[0].Healthy)
						require.NotNil(t, tm.Spec.Entries[0].Capacity)
						assert.Equal(t, int32(5), tm.Spec.Entries[0].Capacity.Allocated)
						assert.Equal(t, int32(5), tm.Spec.Entries[0].Capacity.Ready)
						require.NotNil(t, tm.Spec.Entries[0].Endpoint)
						assert.Equal(t, "a.example", tm.Spec.Entries[0].Endpoint.Host)

						assert.Equal(t, "b", tm.Spec.Entries[1].Cluster)
						assert.Equal(t, int32(2), tm.Spec.Entries[1].Weight)

						// Owner-ref'd to the ISVC for garbage collection.
						require.True(t, metav1.IsControlledBy(tm, isvc), "TrafficMap should be controlled by its ISVC")
					},
				}
			},
		},
		{
			name: "UnhealthyClusterGatedToZero",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a", "b"}, []int32{6, 4}, []int32{6, 0})
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 2)
						assert.Equal(t, int32(1), tm.Spec.Entries[0].Weight, "healthy cluster keeps weight")
						assert.True(t, tm.Spec.Entries[0].Healthy)
						assert.Equal(t, int32(0), tm.Spec.Entries[1].Weight, "unhealthy cluster gated to 0")
						assert.False(t, tm.Spec.Entries[1].Healthy)
					},
				}
			},
		},
		{
			name: "AllModeWeightsFollowReadyReplicas",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a", "b"}, []int32{9, 1}, []int32{9, 1})
				isvc.Spec.Placement.Mode = v1beta1.PlacementModeAll
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 2)
						assert.Equal(t, int32(9), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)
						assert.Equal(t, int32(9), tm.Spec.Entries[0].Capacity.Allocated)
						assert.Equal(t, int32(1), tm.Spec.Entries[1].Capacity.Allocated)
					},
				}
			},
		},
		{
			name: "SingleModeUsesReadyReplicasAndReadinessGate",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{9}, []int32{9})
				isvc.Spec.Placement.Mode = v1beta1.PlacementModeSingle
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 1)
						assert.Equal(t, int32(1), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(9), tm.Spec.Entries[0].Capacity.Allocated)
						assert.True(t, tm.Spec.Entries[0].Healthy)

						isvc.Status.Placement.Candidates[0].ReadyReplicas = 0
						require.NoError(t, pass.client.Status().Update(context.Background(), isvc))
						reconcile(t, pass.reconciler)
						tm, ok = getTrafficMap(t, pass.client)
						require.True(t, ok)
						assert.False(t, tm.Spec.Entries[0].Healthy)
					},
				}
			},
		},
		{
			name: "SplitWeightsFollowReadyReplicas",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a", "b"}, []int32{9, 9}, []int32{4, 2})
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 2)
						assert.Equal(t, int32(2), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)
						assert.Equal(t, int32(9), tm.Spec.Entries[0].Capacity.Allocated)
						assert.Equal(t, int32(9), tm.Spec.Entries[1].Capacity.Allocated)
					},
				}
			},
		},
		{
			name: "UpdatesExistingTrafficMapOnReadyReplicaChange",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a", "b"}, []int32{5, 5}, []int32{5, 5})
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						assert.Equal(t, int32(1), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)

						// Cluster "a" becomes ready at 8 vs 2 -> 4:1.
						cur := &v1beta1.InferenceService{}
						require.NoError(t, pass.client.Get(context.Background(), types.NamespacedName{Name: testName, Namespace: testNS}, cur))
						cur.Status.Placement.Candidates[0].AdmittedReplicas = 8
						cur.Status.Placement.Candidates[0].ReadyReplicas = 8
						cur.Status.Placement.Candidates[1].AdmittedReplicas = 2
						cur.Status.Placement.Candidates[1].ReadyReplicas = 2
						require.NoError(t, pass.client.Status().Update(context.Background(), cur))

						reconcile(t, pass.reconciler)
						tm, ok = getTrafficMap(t, pass.client)
						require.True(t, ok)
						assert.Equal(t, int32(4), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)
					},
				}
			},
		},
		{
			name: "RoutingCapacityFactorWeightsClusters",
			scenario: func(t *testing.T) reconcileScenario {
				// The routing-level factor is the canonical field.
				isvc := splitISVC([]string{"a", "b"}, []int32{5, 5}, []int32{5, 5})
				isvc.Spec.Routing = &v1beta1.RoutingSpec{
					CapacityFactors: map[string]resource.Quantity{
						"a": resource.MustParse("2"),
					},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 2)
						assert.Equal(t, int32(2), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)
						require.NotNil(t, tm.Spec.Entries[0].Capacity)
						require.NotNil(t, tm.Spec.Entries[0].Capacity.Factor)
						assert.Equal(t, "2", tm.Spec.Entries[0].Capacity.Factor.String())
					},
				}
			},
		},
		{
			name: "FractionalCapacityFactor",
			scenario: func(t *testing.T) reconcileScenario {
				// "500m" halves a cluster's per-replica capacity: a(4 replicas)*0.5 vs b(4)*1
				// -> 2:4 -> reduced 1:2.
				isvc := splitISVC([]string{"a", "b"}, []int32{4, 4}, []int32{4, 4})
				isvc.Spec.Routing = &v1beta1.RoutingSpec{CapacityFactors: map[string]resource.Quantity{
					"a": resource.MustParse("500m"),
				}}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 2)
						assert.Equal(t, int32(1), tm.Spec.Entries[0].Weight)
						assert.Equal(t, int32(2), tm.Spec.Entries[1].Weight)
					},
				}
			},
		},
		{
			name: "NonPlacementISVCDoesNotCreateTrafficMap",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Spec.Placement = nil
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						_, exists := getTrafficMap(t, pass.client)
						assert.False(t, exists)
					},
				}
			},
		},
		{
			name: "PolicyAndModeVariants_WritesMapOnlyForClusterAffinity",
			variants: []reconcileVariant{
				{name: "single", scenario: clusterAffinityWritesMap(v1beta1.PlacementPolicyClusterAffinity, v1beta1.PlacementModeSingle, true)},
				{name: "all", scenario: clusterAffinityWritesMap(v1beta1.PlacementPolicyClusterAffinity, v1beta1.PlacementModeAll, true)},
				{name: "split", scenario: clusterAffinityWritesMap(v1beta1.PlacementPolicyClusterAffinity, v1beta1.PlacementModeSplit, true)},
				{name: "capacity", scenario: clusterAffinityWritesMap(v1beta1.PlacementPolicyClusterAffinity, v1beta1.PlacementModeSplitByCapacity, true)},
				{name: "legacy", scenario: clusterAffinityWritesMap(v1beta1.PlacementPolicy("Legacy"), v1beta1.PlacementModeAll, false)},
				{name: "omitted policy", scenario: clusterAffinityWritesMap("", v1beta1.PlacementModeSingle, false)},
				{name: "local", scenario: clusterAffinityWritesMap("", "", false)},
			},
		},

		// Reaping, ownership and the source identity of an existing map.
		{
			name: "ObsoletePlacementIntentPreservesTrafficMap",
			variants: []reconcileVariant{
				{name: "legacy annotation", scenario: obsoleteIntentKeepsMap(func(source *v1beta1.InferenceService) {
					source.Annotations = map[string]string{"ome.io/accelerator-requirements": "accelerator=gpu"}
				})},
				{name: "empty legacy annotation", scenario: obsoleteIntentKeepsMap(func(source *v1beta1.InferenceService) {
					source.Annotations = map[string]string{"ome.io/cluster-selector": ""}
				})},
			},
		},
		{
			name: "DisabledReapsExistingTrafficMap",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				// Pre-existing owned TrafficMap that should be reaped when the feature is off.
				return reconcileScenario{
					config:  Config{Enabled: false},
					objects: []client.Object{isvc, ownedTrafficMap(isvc)},
					check: func(t *testing.T, pass reconcilePass) {
						_, ok := getTrafficMap(t, pass.client)
						assert.False(t, ok, "disabled controller should reap the TrafficMap it owns")
					},
				}
			},
		},
		{
			name: "PlacementRemovedFromSpec_DeletesMapWithoutSettingSourceUID",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Spec.Placement = nil
				existing := ownedTrafficMap(isvc)
				existing.Finalizers = []string{"example.com/hold"}
				existing.Spec = v1beta1.TrafficMapSpec{
					Service:                isvc.Name,
					ObservedISVCGeneration: isvc.Generation,
					Entries: []v1beta1.TrafficMapEntry{{
						Cluster: "stale", Endpoint: apis.HTTPS("stale.example"), Weight: 1,
					}},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc, existing},
					check: func(t *testing.T, pass reconcilePass) {
						terminating, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.NotNil(t, terminating.DeletionTimestamp)
						assert.Empty(t, terminating.Status.SourceUID,
							"reap must not authorize a stale spec for publication before deletion")
					},
				}
			},
		},
		{
			name: "DisabledWithClaimedOwnerlessMap_DeletesOnlyAfterFinalizerFix",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				existing := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:            testName,
						Namespace:       testNS,
						UID:             "traffic-map-uid",
						ResourceVersion: "1",
					},
					Status: v1beta1.TrafficMapStatus{
						SourceUID: isvc.UID,
						Publisher: &v1beta1.TrafficMapPublisherStatus{
							PublisherName:  "gatewayapi",
							ClaimedTargets: []string{"v1:httproute:prod/svc-global"},
						},
					},
				}
				return reconcileScenario{
					config:  Config{Enabled: false},
					objects: []client.Object{isvc, existing},
					wire: func(r *Reconciler, apiClient client.WithWatch) {
						r.Client = fakeclient.Wrap(t, apiClient, trafficMapReadsFail(trafficMapNotFound()))
					},
					check: func(t *testing.T, pass reconcilePass) {
						deferred, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.Empty(t, deferred.OwnerReferences)
						assert.Equal(t, isvc.UID, deferred.Status.SourceUID)
						assert.True(t, deferred.DeletionTimestamp.IsZero(), "a claimed map cannot be deleted before finalizer repair")
						assert.Equal(t, existing.Status.Publisher.ClaimedTargets, deferred.Status.Publisher.ClaimedTargets)

						deferred.Finalizers = append(deferred.Finalizers, placementendpoint.TrafficMapPublisherFinalizer)
						require.NoError(t, pass.client.Update(context.Background(), deferred))
						requests := enqueueTrafficMapSource(context.Background(), deferred)
						require.Len(t, requests, 1, "the ownerless finalizer repair must enqueue its same-key source")
						_, err := pass.reconciler.Reconcile(context.Background(), requests[0])
						require.NoError(t, err)

						terminating, exists := getTrafficMap(t, pass.client)
						require.True(t, exists, "the repaired finalizer retains the map for publisher cleanup")
						assert.False(t, terminating.DeletionTimestamp.IsZero())
						require.NotNil(t, terminating.Status.Publisher)
						assert.Equal(t, existing.Status.Publisher.ClaimedTargets, terminating.Status.Publisher.ClaimedTargets)
					},
				}
			},
		},
		{
			name: "DisabledReapsPublisherStatusWithoutClaims",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				existing := ownedTrafficMap(isvc)
				existing.Status = v1beta1.TrafficMapStatus{
					Publisher:                    &v1beta1.TrafficMapPublisherStatus{PublisherName: "stateless"},
					Published:                    true,
					ObservedTrafficMapGeneration: 7,
					GatewayRef: &v1beta1.TrafficMapGatewayRef{
						Group: "gateway.networking.k8s.io", Kind: "HTTPRoute", Name: "svc-global",
					},
				}
				return reconcileScenario{
					config:  Config{Enabled: false},
					objects: []client.Object{isvc, existing},
					check: func(t *testing.T, pass reconcilePass) {
						_, exists := getTrafficMap(t, pass.client)
						assert.False(t, exists, "status without target claims must not require finalizer repair")
					},
				}
			},
		},
		{
			name: "RejectsMismatchedTrafficMapSourceUID",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testName,
						Namespace: testNS,
						OwnerReferences: []metav1.OwnerReference{
							*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
						},
					},
					Spec:   v1beta1.TrafficMapSpec{Service: "existing-service"},
					Status: v1beta1.TrafficMapStatus{SourceUID: "other-source-uid"},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc, tm},
					wantErr: "source UID",
					check: func(t *testing.T, pass reconcilePass) {
						current, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.Equal(t, "existing-service", current.Spec.Service)
						assert.Equal(t, types.UID("other-source-uid"), current.Status.SourceUID)
					},
				}
			},
		},
		{
			name: "DisabledRejectsMismatchedTrafficMapSourceUID",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:       testName,
						Namespace:  testNS,
						Finalizers: []string{"example.com/hold"},
						OwnerReferences: []metav1.OwnerReference{
							*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
						},
					},
					Status: v1beta1.TrafficMapStatus{SourceUID: "other-source-uid"},
				}
				return reconcileScenario{
					config:  Config{Enabled: false},
					objects: []client.Object{isvc, tm},
					wantErr: "source UID",
					check: func(t *testing.T, pass reconcilePass) {
						current, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.True(t, current.DeletionTimestamp.IsZero())
						assert.Equal(t, types.UID("other-source-uid"), current.Status.SourceUID)
					},
				}
			},
		},
		{
			name: "DeletingISVCReapsTrafficMapAndPreservesJournal",
			variants: []reconcileVariant{
				{name: "enabled", scenario: deletingISVCKeepsJournal(controllerTestConfig(), false)},
				{name: "globally disabled", scenario: deletingISVCKeepsJournal(Config{Enabled: false}, false)},
				{name: "ISVC opted out", scenario: deletingISVCKeepsJournal(controllerTestConfig(), true)},
			},
		},
		{
			name: "DeletingISVCReapConflictRequeuesWithoutError",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := deletingISVC()
				tm := ownedTrafficMap(isvc)
				tm.Status = v1beta1.TrafficMapStatus{SourceUID: isvc.UID}
				deletes := fakeclient.CountingVerb(fakeclient.Delete)
				return reconcileScenario{
					config:        controllerTestConfig(),
					objects:       []client.Object{isvc, tm},
					clientOptions: []fakeclient.Option{deletes, fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, conflictOnDelete(tm))},
					// A fenced delete that lost a race is retried, not reported.
					check: func(t *testing.T, pass reconcilePass) {
						assert.True(t, pass.result.Requeue)
						assert.Equal(t, 1, deletes.Count())
						current, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.True(t, current.DeletionTimestamp.IsZero())
					},
				}
			},
		},
		{
			name: "DeletingISVCWithClaimedMap_DeletesMapKeepingPublisherRecord",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := deletingISVC()
				claims := []string{"v1:httproute:prod/svc-global"}
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:            testName,
						Namespace:       testNS,
						UID:             "traffic-map-uid",
						ResourceVersion: "1",
						Finalizers:      []string{placementendpoint.TrafficMapPublisherFinalizer},
					},
					Status: v1beta1.TrafficMapStatus{
						SourceUID: isvc.UID,
						Publisher: &v1beta1.TrafficMapPublisherStatus{
							PublisherName:  "gatewayapi",
							ClaimedTargets: claims,
						},
					},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc, tm},
					check: func(t *testing.T, pass reconcilePass) {
						terminating, exists := getTrafficMap(t, pass.client)
						require.True(t, exists, "publisher finalizer retains the orphaned map's cleanup journal")
						require.NotNil(t, terminating.DeletionTimestamp)
						assert.Empty(t, terminating.OwnerReferences)
						assert.Equal(t, isvc.UID, terminating.Status.SourceUID)
						require.NotNil(t, terminating.Status.Publisher)
						assert.Equal(t, claims, terminating.Status.Publisher.ClaimedTargets)
					},
				}
			},
		},
		{
			name: "DeletingISVCDoesNotReapConflictingController",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := deletingISVC()
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:            testName,
						Namespace:       testNS,
						UID:             "traffic-map-uid",
						ResourceVersion: "1",
						Finalizers:      []string{"example.com/hold-map"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: v1beta1.SchemeGroupVersion.String(),
							Kind:       "InferenceService",
							Name:       "other-service",
							UID:        "other-source-uid",
							Controller: k8sptr.To(true),
						}},
					},
					Status: v1beta1.TrafficMapStatus{SourceUID: isvc.UID},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc, tm},
					check: func(t *testing.T, pass reconcilePass) {
						current, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.True(t, current.DeletionTimestamp.IsZero())
						assert.Equal(t, isvc.UID, current.Status.SourceUID)
					},
				}
			},
		},
		{
			name: "UnownedTrafficMapIsNeverMutated",
			variants: []reconcileVariant{
				{name: "enabled routing refuses to overwrite", scenario: func(t *testing.T) reconcileScenario {
					isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
					return reconcileScenario{
						config:  controllerTestConfig(),
						objects: []client.Object{isvc, unownedTrafficMap()},
						wantErr: "is not controlled by InferenceService",
						check: func(t *testing.T, pass reconcilePass) {
							tm, exists := getTrafficMap(t, pass.client)
							require.True(t, exists)
							assert.Equal(t, "foreign-service", tm.Spec.Service)
							assert.Empty(t, tm.OwnerReferences)
						},
					}
				}},
				{name: "matching provenance alone does not authorize active mutation", scenario: func(t *testing.T) reconcileScenario {
					isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
					tm := unownedTrafficMap()
					tm.Status.SourceUID = isvc.UID
					return reconcileScenario{
						config:  controllerTestConfig(),
						objects: []client.Object{isvc, tm},
						wantErr: "is not controlled by InferenceService",
						check: func(t *testing.T, pass reconcilePass) {
							current, exists := getTrafficMap(t, pass.client)
							require.True(t, exists)
							assert.Equal(t, "foreign-service", current.Spec.Service)
							assert.Equal(t, isvc.UID, current.Status.SourceUID)
							assert.Empty(t, current.OwnerReferences)
						},
					}
				}},
				{name: "disabled routing refuses to delete", scenario: func(t *testing.T) reconcileScenario {
					isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
					cfg := controllerTestConfig()
					cfg.Enabled = false
					return reconcileScenario{
						config:  cfg,
						objects: []client.Object{isvc, unownedTrafficMap()},
						check: func(t *testing.T, pass reconcilePass) {
							tm, exists := getTrafficMap(t, pass.client)
							require.True(t, exists)
							assert.Equal(t, "foreign-service", tm.Spec.Service)
							assert.Empty(t, tm.OwnerReferences)
						},
					}
				}},
			},
		},
		{
			name: "ConfirmsInferenceServiceCacheMissWithAPIReader",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				return reconcileScenario{
					config: controllerTestConfig(),
					// The cache holds nothing; only the authoritative reader has the InferenceService.
					wire: func(r *Reconciler, _ client.WithWatch) {
						r.APIReader = fakeclient.New(t, fakeclient.WithObjects(isvc))
					},
					check: func(t *testing.T, pass reconcilePass) {
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists, "the authoritative read found the live InferenceService")
						assert.Equal(t, testName, tm.Spec.Service)
						assert.True(t, metav1.IsControlledBy(tm, isvc))
					},
				}
			},
		},
		{
			name: "BackfillsSourceUIDAfterNormalizingExistingTrafficMap",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				existing := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testName,
						Namespace: testNS,
						OwnerReferences: []metav1.OwnerReference{
							*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
						},
					},
					Spec: v1beta1.TrafficMapSpec{
						Service: "stale-service",
						Entries: []v1beta1.TrafficMapEntry{{
							Cluster: "stale", Endpoint: apis.HTTPS("stale.example"), Weight: 1,
						}},
					},
					Status: v1beta1.TrafficMapStatus{Publisher: &v1beta1.TrafficMapPublisherStatus{
						PublisherName: "stateless",
					}},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc, existing},
					check: func(t *testing.T, pass reconcilePass) {
						current, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.Equal(t, isvc.Name, current.Spec.Service)
						assert.Equal(t, isvc.Generation, current.Spec.ObservedISVCGeneration)
						require.Len(t, current.Spec.Entries, 1)
						assert.Equal(t, "a", current.Spec.Entries[0].Cluster)
						assert.Equal(t, isvc.UID, current.Status.SourceUID)
						require.NotNil(t, current.Status.Publisher)
						assert.Equal(t, "stateless", current.Status.Publisher.PublisherName,
							"routing status ownership must preserve publisher state while backfilling")
					},
				}
			},
		},

		// No InferenceService exists for the map.
		{
			name: "SourceAbsentReapsOwnerlessProvenancedTrafficMap",
			scenario: func(t *testing.T) reconcileScenario {
				claims := []string{"v1:httproute:prod/svc-global"}
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:            testName,
						Namespace:       testNS,
						UID:             "traffic-map-uid",
						ResourceVersion: "1",
						Finalizers:      []string{placementendpoint.TrafficMapPublisherFinalizer},
					},
					Spec: v1beta1.TrafficMapSpec{Service: testName},
					Status: v1beta1.TrafficMapStatus{
						SourceUID: "deleted-source-uid",
						Publisher: &v1beta1.TrafficMapPublisherStatus{
							PublisherName:  "gatewayapi",
							ClaimedTargets: claims,
						},
					},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{tm},
					check: func(t *testing.T, pass reconcilePass) {
						terminating, exists := getTrafficMap(t, pass.client)
						require.True(t, exists, "the publisher finalizer must retain the cleanup journal")
						require.NotNil(t, terminating.DeletionTimestamp)
						assert.Empty(t, terminating.OwnerReferences)
						assert.Equal(t, types.UID("deleted-source-uid"), terminating.Status.SourceUID)
						require.NotNil(t, terminating.Status.Publisher)
						assert.Equal(t, claims, terminating.Status.Publisher.ClaimedTargets)
					},
				}
			},
		},
		{
			name: "SourceAbsentLeavesUnattributedOrControlledTrafficMap",
			variants: []reconcileVariant{
				{name: "ambiguous legacy map without source provenance", scenario: sourceAbsentKeepsMap(nil)},
				{name: "map with an existing controller", scenario: sourceAbsentKeepsMap(func(tm *v1beta1.TrafficMap) {
					tm.Status.SourceUID = "deleted-source-uid"
					tm.OwnerReferences = []metav1.OwnerReference{{
						APIVersion: v1beta1.SchemeGroupVersion.String(),
						Kind:       "InferenceService",
						Name:       testName,
						UID:        "deleted-source-uid",
						Controller: k8sptr.To(true),
					}}
				})},
				{name: "map identifying another service", scenario: sourceAbsentKeepsMap(func(tm *v1beta1.TrafficMap) {
					tm.Status.SourceUID = "deleted-source-uid"
					tm.Spec.Service = "other-service"
				})},
			},
		},
		{
			name: "SourceAbsentDefersClaimedMapUntilPublisherFinalizerRepair",
			scenario: func(t *testing.T) reconcileScenario {
				claims := []string{"v1:httproute:prod/svc-global"}
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: testName, Namespace: testNS, UID: "traffic-map-uid", ResourceVersion: "1",
					},
					Spec: v1beta1.TrafficMapSpec{Service: testName},
					Status: v1beta1.TrafficMapStatus{
						SourceUID: "deleted-source-uid",
						Publisher: &v1beta1.TrafficMapPublisherStatus{
							PublisherName: "gatewayapi", ClaimedTargets: claims,
						},
					},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{tm},
					check: func(t *testing.T, pass reconcilePass) {
						deferred, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.True(t, deferred.DeletionTimestamp.IsZero(),
							"a claimed map cannot be deleted before publisher finalizer repair")

						deferred.Finalizers = append(deferred.Finalizers, placementendpoint.TrafficMapPublisherFinalizer)
						require.NoError(t, pass.client.Update(context.Background(), deferred))
						reconcile(t, pass.reconciler)

						terminating, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.NotNil(t, terminating.DeletionTimestamp)
						require.NotNil(t, terminating.Status.Publisher)
						assert.Equal(t, claims, terminating.Status.Publisher.ClaimedTargets)
					},
				}
			},
		},
		{
			name: "SourceAbsentTrafficMapReadFailureDoesNotDelete",
			scenario: func(t *testing.T) reconcileScenario {
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: testName, Namespace: testNS, UID: "traffic-map-uid", ResourceVersion: "1",
					},
					Spec:   v1beta1.TrafficMapSpec{Service: testName},
					Status: v1beta1.TrafficMapStatus{SourceUID: "deleted-source-uid"},
				}
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{tm},
					wire: func(r *Reconciler, c client.WithWatch) {
						r.APIReader = fakeclient.Wrap(t, c, trafficMapReadsFail(errors.New("authoritative TrafficMap read failed")))
					},
					wantErr: "authoritative TrafficMap read failed",
					check: func(t *testing.T, pass reconcilePass) {
						current, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.True(t, current.DeletionTimestamp.IsZero())
					},
				}
			},
		},
		{
			name: "SourceAbsentTrafficMapDeleteFencesReplacement",
			scenario: func(t *testing.T) reconcileScenario {
				tm := &v1beta1.TrafficMap{
					ObjectMeta: metav1.ObjectMeta{
						Name: testName, Namespace: testNS, UID: "orphan-map-uid", ResourceVersion: "1",
					},
					Spec:   v1beta1.TrafficMapSpec{Service: testName},
					Status: v1beta1.TrafficMapStatus{SourceUID: "deleted-source-uid"},
				}
				key := client.ObjectKeyFromObject(tm)
				deletes := fakeclient.CountingVerb(fakeclient.Delete)
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{tm},
					// The delete finds a replacement map under the same name: a
					// raw hook writes it into the store and answers a conflict.
					clientOptions: []fakeclient.Option{deletes, fakeclient.WithInterceptors(interceptor.Funcs{
						Delete: func(ctx context.Context, cl client.WithWatch, object client.Object, opts ...client.DeleteOption) error {
							deleteOptions := (&client.DeleteOptions{}).ApplyOptions(opts)
							require.NotNil(t, deleteOptions.Preconditions)
							require.NotNil(t, deleteOptions.Preconditions.UID)
							require.NotNil(t, deleteOptions.Preconditions.ResourceVersion)
							assert.Equal(t, object.GetUID(), *deleteOptions.Preconditions.UID)
							assert.Equal(t, object.GetResourceVersion(), *deleteOptions.Preconditions.ResourceVersion)

							replacement := &v1beta1.TrafficMap{}
							require.NoError(t, cl.Get(ctx, key, replacement))
							replacement.UID = "replacement-map-uid"
							replacement.Spec.Service = "other-service"
							replacement.Status.SourceUID = "replacement-source-uid"
							require.NoError(t, cl.Update(ctx, replacement))
							return conflictOnDelete(object)
						},
					})},
					// A fenced delete that lost a race is retried, not reported.
					check: func(t *testing.T, pass reconcilePass) {
						assert.True(t, pass.result.Requeue)
						assert.Equal(t, 1, deletes.Count())
						replacement := &v1beta1.TrafficMap{}
						require.NoError(t, pass.client.Get(context.Background(), key, replacement))
						assert.Equal(t, types.UID("replacement-map-uid"), replacement.UID)
						assert.Equal(t, "other-service", replacement.Spec.Service)
						assert.True(t, replacement.DeletionTimestamp.IsZero())
					},
				}
			},
		},

		// The Routable condition and its reasons.
		{
			// An ISVC that is not Placed keeps its map, emptied, with the reason. Deleting
			// it would make "not placed yet" indistinguishable from a controller that
			// stopped running.
			name: "NotPlacedKeepsEmptyTrafficMap",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Phase = v1beta1.PlacementPhaseAdmitting
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok, "an unroutable ISVC must still have a TrafficMap")
						assert.Empty(t, tm.Spec.Entries)
						assert.Equal(t, testName, tm.Spec.Service, "identity is populated even with no entries")
						cond := routableCond(tm)
						require.NotNil(t, cond)
						assert.Equal(t, metav1.ConditionFalse, cond.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonNotPlaced, cond.Reason)
					},
				}
			},
		},
		{
			// Placed, but no candidate publishes an endpoint: empty table, distinct reason.
			// The reason is what separates this from NotPlaced, since both tables are empty.
			name: "PlacedWithoutAnyEndpoint_EmptyMapReasonNoAddressableHome",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = nil
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						assert.Empty(t, tm.Spec.Entries)
						cond := routableCond(tm)
						require.NotNil(t, cond)
						assert.Equal(t, metav1.ConditionFalse, cond.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonNoAddressableHome, cond.Reason)
					},
				}
			},
		},
		{
			name: "EveryClusterUnready_ZeroWeightsReasonAllHomesUnready",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a", "b"}, []int32{3, 3}, []int32{0, 0})
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						require.Len(t, tm.Spec.Entries, 2)
						for _, e := range tm.Spec.Entries {
							assert.False(t, e.Healthy)
							assert.Equal(t, int32(0), e.Weight, "an unready cluster must not receive traffic")
						}
						cond := routableCond(tm)
						require.NotNil(t, cond)
						assert.Equal(t, metav1.ConditionFalse, cond.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonAllHomesUnready, cond.Reason)
					},
				}
			},
		},
		{
			name: "ServingClusterReportsRoutable",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				return reconcileScenario{
					config:  controllerTestConfig(),
					objects: []client.Object{isvc},
					check: func(t *testing.T, pass reconcilePass) {
						tm, ok := getTrafficMap(t, pass.client)
						require.True(t, ok)
						cond := routableCond(tm)
						require.NotNil(t, cond)
						assert.Equal(t, metav1.ConditionTrue, cond.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonRoutable, cond.Reason)
					},
				}
			},
		},

		// Probes and capacity polls drive the entries and the requeue.
		{
			name: "InlineProbePolicyDrivesObservationAndRequeue",
			scenario: func(t *testing.T) reconcileScenario {
				requests := make(chan string, 1)
				server := endpointServer(t, func(w http.ResponseWriter, request *http.Request) {
					requests <- request.URL.Path
					w.WriteHeader(http.StatusServiceUnavailable)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)

				inline := testProbeConfig()
				inline.Path = "/inline-ready"
				inline.Period = 3 * time.Second
				inline.Timeout = time.Second
				inline.FailureThreshold = 1
				inline.SuccessThreshold = 1
				inline.AllFailedPolicy = AllFailedPolicyDrain
				isvc.Spec.Routing = &v1beta1.RoutingSpec{Probe: controllerProbeSpec(inline)}

				cfg := controllerTestConfig()
				cfg.Probe = testProbeConfig()
				clk := clocktesting.NewFakeClock(testProbeNow)
				prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Prober = prober },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Equal(t, inline.Period, pass.result.RequeueAfter)
						select {
						case path := <-requests:
							assert.Equal(t, inline.Path, path)
						default:
							t.Fatal("inline probe request was not issued")
						}
						resolved, err := ResolveProbePolicy(cfg, &isvc.Spec)
						require.NoError(t, err)
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 1)
						entry := tm.Spec.Entries[0]
						assert.Equal(t, int32(0), entry.Weight)
						assert.False(t, entry.Healthy)
						require.NotNil(t, entry.Probe)
						assert.Equal(t, resolved.PolicyDigest, entry.Probe.PolicyDigest)
						assert.Equal(t, v1beta1.ProbeResultFailing, entry.Probe.Result)
						assert.True(t, entry.Probe.Gated)
						require.NotNil(t, entry.Probe.LastProbeTime)
						assert.True(t, entry.Probe.LastProbeTime.Time.Equal(testProbeNow))
					},
				}
			},
		},
		{
			name: "InvalidProbeEndpointDoesNotBlockValidTarget",
			scenario: func(t *testing.T) reconcileScenario {
				requests := make(chan string, 1)
				server := endpointServer(t, func(w http.ResponseWriter, request *http.Request) {
					requests <- request.URL.Path
					w.WriteHeader(http.StatusOK)
				})

				isvc := splitISVC([]string{"invalid", "valid"}, []int32{3, 3}, []int32{3, 3})
				isvc.Status.Placement.Candidates[0].Endpoint = &apis.URL{Host: "invalid.example"}
				isvc.Status.Placement.Candidates[1].Endpoint = mustAPISURL(t, server.URL)
				cfg := controllerTestConfig()
				cfg.Probe = testProbeConfig()
				clk := clocktesting.NewFakeClock(testProbeNow)
				prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Prober = prober },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Equal(t, cfg.Probe.Period, pass.result.RequeueAfter)
						select {
						case path := <-requests:
							assert.Equal(t, cfg.Probe.Path, path)
						default:
							t.Fatal("valid endpoint was not probed")
						}
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 2)
						assert.Equal(t, "invalid", tm.Spec.Entries[0].Cluster)
						assert.Nil(t, tm.Spec.Entries[0].Probe)
						assert.True(t, tm.Spec.Entries[0].Healthy)
						assert.Positive(t, tm.Spec.Entries[0].Weight)
						assert.Equal(t, "valid", tm.Spec.Entries[1].Cluster)
						require.NotNil(t, tm.Spec.Entries[1].Probe)
						assert.Equal(t, v1beta1.ProbeResultPassing, tm.Spec.Entries[1].Probe.Result)
						assert.False(t, tm.Spec.Entries[1].Probe.Gated)
						assert.True(t, tm.Spec.Entries[1].Healthy)
						assert.Positive(t, tm.Spec.Entries[1].Weight)
						require.NotNil(t, routableCond(tm))
						assert.Equal(t, metav1.ConditionTrue, routableCond(tm).Status)
					},
				}
			},
		},
		{
			name: "InlineProbeDisableSkipsGlobalProbe",
			scenario: func(t *testing.T) reconcileScenario {
				requests := make(chan struct{}, 1)
				server := endpointServer(t, func(w http.ResponseWriter, _ *http.Request) {
					requests <- struct{}{}
					w.WriteHeader(http.StatusOK)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				isvc.Spec.Routing = &v1beta1.RoutingSpec{
					Probe: &v1beta1.RoutingProbeSpec{Disabled: true},
				}
				cfg := controllerTestConfig()
				cfg.Probe = testProbeConfig()
				clk := clocktesting.NewFakeClock(testProbeNow)
				prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Prober = prober },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Zero(t, pass.result.RequeueAfter)
						assert.Empty(t, requests, "an explicit inline disable must suppress the inherited probe")
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 1)
						assert.Nil(t, tm.Spec.Entries[0].Probe)
						assert.True(t, tm.Spec.Entries[0].Healthy)
					},
				}
			},
		},
		{
			name: "InlineCapacityPolicyDrivesObservationAndRequeue",
			scenario: func(t *testing.T) reconcileScenario {
				requests := make(chan string, 1)
				now := testProbeNow
				body, err := json.Marshal(CapacityReport{Servable: k8sptr.To(int32(1)), ObservedAt: now})
				require.NoError(t, err)
				server := endpointServer(t, func(w http.ResponseWriter, request *http.Request) {
					requests <- request.URL.Path
					_, _ = w.Write(body)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				inline := controllerTestCapacityConfig()
				inline.Path = "/inline-capacity"
				inline.Period = 3 * time.Second
				isvc.Spec.Routing = &v1beta1.RoutingSpec{Capacity: controllerCapacitySpec(inline)}

				cfg := controllerTestConfig()
				clk := clocktesting.NewFakeClock(now)
				capacity := newControllerCapacityPoller(t, NewObserverClient(), clk)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Capacity = capacity },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Equal(t, inline.Period, pass.result.RequeueAfter)
						select {
						case path := <-requests:
							assert.Equal(t, inline.Path, path)
						default:
							t.Fatal("inline capacity request was not issued")
						}
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 1)
						require.NotNil(t, tm.Spec.Entries[0].Capacity)
						assert.Equal(t, int32(1), tm.Spec.Entries[0].Capacity.Allocated)
						require.NotNil(t, tm.Spec.Entries[0].Capacity.Reported)
						assert.Equal(t, int32(1), *tm.Spec.Entries[0].Capacity.Reported)
						assert.Equal(t, v1beta1.CapacitySourceEndpoint, tm.Spec.Entries[0].Capacity.Source)
						assert.Empty(t, tm.Spec.Entries[0].Capacity.FallbackReason)
						condition := capacityFallbackCond(tm)
						require.NotNil(t, condition)
						assert.Equal(t, metav1.ConditionFalse, condition.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonEndpointCapacityAvailable, condition.Reason)
					},
				}
			},
		},
		{
			name: "CapacityExpiryReprojectsWithoutPollingEarly",
			scenario: func(t *testing.T) reconcileScenario {
				now := testProbeNow
				body, err := json.Marshal(CapacityReport{
					Servable:   k8sptr.To(int32(1)),
					ObservedAt: now.Add(-25 * time.Second),
				})
				require.NoError(t, err)
				var requests atomic.Int32
				server := endpointServer(t, func(w http.ResponseWriter, _ *http.Request) {
					requests.Add(1)
					_, _ = w.Write(body)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				cfg := controllerTestConfig()
				cfg.Capacity = controllerTestCapacityConfig()
				cfg.Capacity.Period = 10 * time.Second
				cfg.Capacity.Timeout = time.Second
				cfg.Capacity.MaxAge = 30 * time.Second
				clk := clocktesting.NewFakeClock(now)
				capacity := newControllerCapacityPoller(t, NewObserverClient(), clk)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Capacity = capacity },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Equal(t, 5*time.Second, pass.result.RequeueAfter)
						assert.Equal(t, int32(1), requests.Load())
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 1)
						require.NotNil(t, tm.Spec.Entries[0].Capacity.Reported)
						assert.Equal(t, int32(1), *tm.Spec.Entries[0].Capacity.Reported)

						clk.Step(5 * time.Second)
						result := reconcile(t, pass.reconciler)
						assert.False(t, result.Requeue)
						assert.Equal(t, 5*time.Second, result.RequeueAfter)
						assert.Equal(t, int32(1), requests.Load(), "expiry must not move the regular poll deadline")
						tm, exists = getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 1)
						require.NotNil(t, tm.Spec.Entries[0].Capacity)
						assert.Equal(t, int32(3), tm.Spec.Entries[0].Capacity.Allocated)
						assert.Nil(t, tm.Spec.Entries[0].Capacity.Reported)
						assert.Equal(t, v1beta1.CapacitySourceControlPlane, tm.Spec.Entries[0].Capacity.Source)
						assert.Contains(t, tm.Spec.Entries[0].Capacity.FallbackReason, "stale")
						condition := capacityFallbackCond(tm)
						require.NotNil(t, condition)
						assert.Equal(t, metav1.ConditionTrue, condition.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonEndpointCapacityFallback, condition.Reason)
					},
				}
			},
		},
		{
			name: "InvalidCapacityEndpointDoesNotBlockValidTarget",
			scenario: func(t *testing.T) reconcileScenario {
				now := testProbeNow
				body, err := json.Marshal(CapacityReport{Servable: k8sptr.To(int32(1)), ObservedAt: now})
				require.NoError(t, err)
				requests := make(chan string, 1)
				server := endpointServer(t, func(w http.ResponseWriter, request *http.Request) {
					requests <- request.URL.Path
					_, _ = w.Write(body)
				})

				isvc := splitISVC([]string{"invalid", "valid"}, []int32{3, 3}, []int32{3, 3})
				isvc.Status.Placement.Candidates[0].Endpoint = &apis.URL{Host: "invalid.example"}
				isvc.Status.Placement.Candidates[1].Endpoint = mustAPISURL(t, server.URL)
				cfg := controllerTestConfig()
				cfg.Capacity = controllerTestCapacityConfig()
				capacity := newControllerCapacityPoller(t, NewObserverClient(), clocktesting.NewFakeClock(now))
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Capacity = capacity },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Equal(t, cfg.Capacity.Period, pass.result.RequeueAfter)
						select {
						case path := <-requests:
							assert.Equal(t, cfg.Capacity.Path, path)
						default:
							t.Fatal("valid endpoint was not capacity-polled")
						}
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 2)
						require.NotNil(t, tm.Spec.Entries[0].Capacity)
						assert.Nil(t, tm.Spec.Entries[0].Capacity.Reported)
						assert.NotEmpty(t, tm.Spec.Entries[0].Capacity.FallbackReason)
						require.NotNil(t, tm.Spec.Entries[1].Capacity)
						require.NotNil(t, tm.Spec.Entries[1].Capacity.Reported)
						assert.Equal(t, int32(1), *tm.Spec.Entries[1].Capacity.Reported)
					},
				}
			},
		},
		{
			name: "InlineCapacityDisableSkipsGlobalCapacity",
			scenario: func(t *testing.T) reconcileScenario {
				requests := make(chan struct{}, 1)
				server := endpointServer(t, func(w http.ResponseWriter, _ *http.Request) {
					requests <- struct{}{}
					w.WriteHeader(http.StatusOK)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				isvc.Spec.Routing = &v1beta1.RoutingSpec{
					Capacity: &v1beta1.RoutingCapacitySpec{Disabled: true},
				}
				cfg := controllerTestConfig()
				cfg.Capacity = controllerTestCapacityConfig()
				capacity := newControllerCapacityPoller(t, NewObserverClient(), clocktesting.NewFakeClock(testProbeNow))
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Capacity = capacity },
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Zero(t, pass.result.RequeueAfter)
						assert.Empty(t, requests, "an explicit inline disable must suppress inherited capacity polling")
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						require.Len(t, tm.Spec.Entries, 1)
						require.NotNil(t, tm.Spec.Entries[0].Capacity)
						assert.Nil(t, tm.Spec.Entries[0].Capacity.Reported)
						assert.Equal(t, int32(3), tm.Spec.Entries[0].Capacity.Allocated)
						assert.Equal(t, v1beta1.CapacitySourceControlPlane, tm.Spec.Entries[0].Capacity.Source)
						assert.Empty(t, tm.Spec.Entries[0].Capacity.FallbackReason)
						condition := capacityFallbackCond(tm)
						require.NotNil(t, condition)
						assert.Equal(t, metav1.ConditionFalse, condition.Status)
						assert.Equal(t, v1beta1.TrafficMapReasonCapacityPollingDisabled, condition.Reason)
					},
				}
			},
		},
		{
			name: "UsesEarliestObservationDeadline",
			scenario: func(t *testing.T) reconcileScenario {
				now := testProbeNow
				clk := clocktesting.NewFakeClock(now)
				capacityBody, err := json.Marshal(CapacityReport{Servable: k8sptr.To(int32(3)), ObservedAt: now})
				require.NoError(t, err)
				requests := make(chan string, 2)
				server := endpointServer(t, func(w http.ResponseWriter, request *http.Request) {
					requests <- request.URL.Path
					if request.URL.Path == "/capacity" {
						clk.Step(3 * time.Second)
						_, _ = w.Write(capacityBody)
						return
					}
					w.WriteHeader(http.StatusOK)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				cfg := controllerTestConfig()
				cfg.Probe = testProbeConfig()
				cfg.Probe.Period = 5 * time.Second
				cfg.Capacity = controllerTestCapacityConfig()
				cfg.Capacity.Period = 8 * time.Second
				executor, _, _ := startTestObserverExecutor(t, 1, 1)
				prober, err := NewProber(executor, NewObserverClient(), clk, 1<<10)
				require.NoError(t, err)
				capacity, err := NewCapacityPoller(executor, NewObserverClient(), clk, 1<<10)
				require.NoError(t, err)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire: func(r *Reconciler, _ client.WithWatch) {
						r.Prober = prober
						r.Capacity = capacity
					},
					check: func(t *testing.T, pass reconcilePass) {
						assert.False(t, pass.result.Requeue)
						assert.Equal(t, 2*time.Second, pass.result.RequeueAfter,
							"capacity work elapsed after the probe must be subtracted from the probe deadline")
						assert.Len(t, requests, 2)
					},
				}
			},
		},
		{
			name: "EnabledCapacityRequiresPoller",
			scenario: func(t *testing.T) reconcileScenario {
				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				cfg := controllerTestConfig()
				cfg.Capacity = controllerTestCapacityConfig()
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wantErr: "capacity polling is enabled but no poller is configured",
					check: func(t *testing.T, pass reconcilePass) {
						_, exists := getTrafficMap(t, pass.client)
						assert.False(t, exists)
					},
				}
			},
		},
		{
			name: "ValidatesCompleteRoutingPolicyBeforeObservation",
			variants: []reconcileVariant{
				{name: "non-positive routing capacity factor", scenario: func(t *testing.T) reconcileScenario {
					isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
					isvc.Spec.Routing = &v1beta1.RoutingSpec{
						CapacityFactors: map[string]resource.Quantity{"a": resource.MustParse("0")},
					}
					return reconcileScenario{
						config:  controllerTestConfig(),
						objects: []client.Object{isvc},
						wantErr: "must be positive",
						check: func(t *testing.T, pass reconcilePass) {
							_, exists := getTrafficMap(t, pass.client)
							assert.False(t, exists)
						},
					}
				}},
			},
		},
		{
			name: "NotPlacedForgetsStaleCapacityTargets",
			scenario: func(t *testing.T) reconcileScenario {
				now := testProbeNow
				body, err := json.Marshal(CapacityReport{Servable: k8sptr.To(int32(1)), ObservedAt: now})
				require.NoError(t, err)
				requests := make(chan struct{}, 2)
				server := endpointServer(t, func(w http.ResponseWriter, _ *http.Request) {
					requests <- struct{}{}
					_, _ = w.Write(body)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				cfg := controllerTestConfig()
				cfg.Capacity = controllerTestCapacityConfig()
				policy, err := ResolveCapacityPolicy(cfg, &isvc.Spec)
				require.NoError(t, err)
				target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[0], "")
				clk := clocktesting.NewFakeClock(now)
				capacity := newControllerCapacityPoller(t, NewObserverClient(), clk)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Capacity = capacity },
					check: func(t *testing.T, pass reconcilePass) {
						assert.Equal(t, cfg.Capacity.Period, pass.result.RequeueAfter)
						select {
						case <-requests:
						default:
							t.Fatal("initial capacity request was not issued")
						}
						require.NotNil(t, capacity.Reported(target, policy))
						other := splitISVC([]string{"other-cluster"}, []int32{4}, []int32{4})
						other.Name = "other-service"
						other.UID = "other-uid"
						otherTarget := targetForCandidate(other, &other.Status.Placement.Candidates[0], "")
						otherReported := float64(2)
						require.True(t, capacity.record(otherTarget, policy, &otherReported, ""))

						current := &v1beta1.InferenceService{}
						require.NoError(t, pass.client.Get(context.Background(), client.ObjectKeyFromObject(isvc), current))
						current.Status.Placement.Phase = v1beta1.PlacementPhaseAdmitting
						require.NotEmpty(t, current.Status.Placement.Candidates)
						require.NoError(t, pass.client.Status().Update(context.Background(), current))
						clk.Step(cfg.Capacity.Period)

						result := reconcile(t, pass.reconciler)

						assert.False(t, result.Requeue)
						assert.Zero(t, result.RequeueAfter)
						select {
						case <-requests:
							t.Fatal("a non-Placed InferenceService must not be capacity-polled")
						default:
						}
						assert.Nil(t, capacity.Reported(target, policy), "stale capacity state must be forgotten after placement demotion")
						require.NotNil(t, capacity.Reported(otherTarget, policy), "reconciling one service must not reset another service's state")
					},
				}
			},
		},
		{
			name: "NotPlacedForgetsStaleProbeTargets",
			scenario: func(t *testing.T) reconcileScenario {
				requests := make(chan struct{}, 2)
				server := endpointServer(t, func(w http.ResponseWriter, _ *http.Request) {
					requests <- struct{}{}
					w.WriteHeader(http.StatusOK)
				})

				isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
				isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
				cfg := controllerTestConfig()
				cfg.Probe = testProbeConfig()
				resolved, err := ResolveProbePolicy(cfg, &isvc.Spec)
				require.NoError(t, err)
				target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[0], resolved.PolicyDigest)
				clk := clocktesting.NewFakeClock(testProbeNow)
				prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
				return reconcileScenario{
					config:  cfg,
					objects: []client.Object{isvc},
					wire:    func(r *Reconciler, _ client.WithWatch) { r.Prober = prober },
					check: func(t *testing.T, pass reconcilePass) {
						assert.Equal(t, cfg.Probe.Period, pass.result.RequeueAfter)
						select {
						case <-requests:
						default:
							t.Fatal("initial probe request was not issued")
						}
						require.NotNil(t, prober.Provenance(target))

						current := &v1beta1.InferenceService{}
						require.NoError(t, pass.client.Get(context.Background(), client.ObjectKeyFromObject(isvc), current))
						current.Status.Placement.Phase = v1beta1.PlacementPhaseAdmitting
						require.NotEmpty(t, current.Status.Placement.Candidates, "the demoted status retains a stale admitted candidate")
						require.NoError(t, pass.client.Status().Update(context.Background(), current))
						clk.Step(cfg.Probe.Period)

						result := reconcile(t, pass.reconciler)

						assert.False(t, result.Requeue)
						assert.Zero(t, result.RequeueAfter)
						select {
						case <-requests:
							t.Fatal("a non-Placed InferenceService must not be probed")
						default:
						}
						tm, exists := getTrafficMap(t, pass.client)
						require.True(t, exists)
						assert.Empty(t, tm.Spec.Entries)
						require.NotNil(t, routableCond(tm))
						assert.Equal(t, v1beta1.TrafficMapReasonNotPlaced, routableCond(tm).Reason)
						assert.Nil(t, prober.Provenance(target), "stale probe state must be forgotten after placement demotion")
					},
				}
			},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if row.scenario != nil {
				runReconcileScenario(t, row.scenario(t))
				return
			}
			if len(row.variants) == 0 {
				t.Fatal("the row has neither a scenario nor variants")
			}
			for _, variant := range row.variants {
				t.Run(variant.name, func(t *testing.T) {
					runReconcileScenario(t, variant.scenario(t))
				})
			}
		})
	}
}

// clusterAffinityWritesMap places one cluster under the policy and mode. A map
// exists only when want says so, and its entry follows the ready count through
// a ready and an unready pass.
func clusterAffinityWritesMap(policy v1beta1.PlacementPolicy, mode v1beta1.PlacementMode, want bool) func(*testing.T) reconcileScenario {
	return func(t *testing.T) reconcileScenario {
		source := splitISVC([]string{"member-a"}, []int32{3}, []int32{3})
		source.Spec.Placement = nil
		if mode != "" {
			source.Spec.Placement = &v1beta1.PlacementSpec{Policy: policy, Mode: mode}
		}
		var wantErr string
		if source.Spec.Placement != nil && !want {
			wantErr = "ClusterAffinity"
		}
		return reconcileScenario{
			config:  controllerTestConfig(),
			objects: []client.Object{source},
			wantErr: wantErr,
			check: func(t *testing.T, pass reconcilePass) {
				expect := func(stage string, ready, weight int32, healthy bool) {
					t.Helper()
					tm, exists := getTrafficMap(t, pass.client)
					if diff := cmp.Diff(want, exists); diff != "" {
						t.Fatalf("%s: TrafficMap existence (-want +got):\n%s", stage, diff)
					}
					if !exists {
						return
					}
					wantSpec := v1beta1.TrafficMapSpec{
						Service: source.Name, Mode: mode, ObservedISVCGeneration: source.Generation,
						Entries: []v1beta1.TrafficMapEntry{{
							Cluster: "member-a", Endpoint: apis.HTTPS("member-a.example"),
							Weight: weight, Healthy: healthy,
							Capacity: &v1beta1.TrafficMapCapacity{Allocated: 3, Ready: ready, Source: v1beta1.CapacitySourceControlPlane},
						}},
					}
					if diff := cmp.Diff(wantSpec, tm.Spec); diff != "" {
						t.Fatalf("%s: TrafficMap spec (-want +got):\n%s", stage, diff)
					}
					if diff := cmp.Diff(source.UID, tm.Status.SourceUID); diff != "" {
						t.Fatalf("%s: source identity (-want +got):\n%s", stage, diff)
					}
				}
				expect("ready", 3, 1, true)

				source.Status.Placement.Candidates[0].ReadyReplicas = 0
				if err := pass.client.Status().Update(t.Context(), source); err != nil {
					t.Fatal(err)
				}
				_, err := pass.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(source)})
				if wantErr != "" {
					require.ErrorContains(t, err, wantErr)
				} else {
					require.NoError(t, err)
				}
				expect("unready", 0, 0, false)
			},
		}
	}
}

// obsoleteIntentKeepsMap writes a map, then applies an edit the controller
// refuses. The refusal leaves the map as it was.
func obsoleteIntentKeepsMap(edit func(*v1beta1.InferenceService)) func(*testing.T) reconcileScenario {
	return func(t *testing.T) reconcileScenario {
		source := splitISVC([]string{"a"}, []int32{3}, []int32{3})
		return reconcileScenario{
			config:  controllerTestConfig(),
			objects: []client.Object{source},
			check: func(t *testing.T, pass reconcilePass) {
				before, exists := getTrafficMap(t, pass.client)
				if !exists {
					t.Fatal("expected standing traffic map")
				}
				edit(source)
				if err := pass.client.Update(t.Context(), source); err != nil {
					t.Fatal(err)
				}
				if _, err := pass.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(source)}); err == nil {
					t.Fatal("obsolete intent was accepted")
				}
				after, exists := getTrafficMap(t, pass.client)
				if !exists {
					t.Fatal("invalid intent removed standing traffic")
				}
				if diff := cmp.Diff(before, after); diff != "" {
					t.Errorf("traffic changed (-want +got):\n%s", diff)
				}
			},
		}
	}
}

// deletingISVCKeepsJournal reaps the map of a deleting InferenceService under
// the configuration; the publisher finalizer keeps the cleanup journal.
func deletingISVCKeepsJournal(config Config, optOut bool) func(*testing.T) reconcileScenario {
	return func(t *testing.T) reconcileScenario {
		isvc := deletingISVC()
		if optOut {
			disabled := false
			isvc.Spec.Routing = &v1beta1.RoutingSpec{Enabled: &disabled}
		}
		claims := []string{"v1:httproute:prod/svc-global"}
		tm := ownedTrafficMap(isvc)
		tm.Finalizers = []string{placementendpoint.TrafficMapPublisherFinalizer}
		tm.Status = v1beta1.TrafficMapStatus{Publisher: &v1beta1.TrafficMapPublisherStatus{
			PublisherName:  "gatewayapi",
			ClaimedTargets: claims,
		}}
		return reconcileScenario{
			config:  config,
			objects: []client.Object{isvc, tm},
			check: func(t *testing.T, pass reconcilePass) {
				terminating, exists := getTrafficMap(t, pass.client)
				require.True(t, exists, "publisher finalizer retains the cleanup journal")
				require.NotNil(t, terminating.DeletionTimestamp)
				require.NotNil(t, terminating.Status.Publisher)
				assert.Equal(t, claims, terminating.Status.Publisher.ClaimedTargets)
			},
		}
	}
}

// sourceAbsentKeepsMap finds a map under the test key with no InferenceService
// behind it; the map, shaped by configure, is not deleted.
func sourceAbsentKeepsMap(configure func(*v1beta1.TrafficMap)) func(*testing.T) reconcileScenario {
	return func(t *testing.T) reconcileScenario {
		tm := &v1beta1.TrafficMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:            testName,
				Namespace:       testNS,
				UID:             "traffic-map-uid",
				ResourceVersion: "1",
				Finalizers:      []string{"example.com/hold"},
			},
			Spec: v1beta1.TrafficMapSpec{Service: testName},
		}
		if configure != nil {
			configure(tm)
		}
		return reconcileScenario{
			config:  controllerTestConfig(),
			objects: []client.Object{tm},
			check: func(t *testing.T, pass reconcilePass) {
				current, exists := getTrafficMap(t, pass.client)
				require.True(t, exists)
				assert.True(t, current.DeletionTimestamp.IsZero())
			},
		}
	}
}

// unownedTrafficMap is a map under the test key that routing did not create.
func unownedTrafficMap() *v1beta1.TrafficMap {
	return &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{Name: testName, Namespace: testNS},
		Spec:       v1beta1.TrafficMapSpec{Service: "foreign-service"},
	}
}

func TestReap_MapReplacedBeforeDelete_ReturnsConflictLeavingReplacement(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	tm := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
		Name:            testName,
		Namespace:       testNS,
		UID:             "owned-map-uid",
		ResourceVersion: "1",
	}, Status: v1beta1.TrafficMapStatus{SourceUID: isvc.UID}}
	key := client.ObjectKeyFromObject(tm)
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	// The delete finds a replacement map under the same name: a raw hook
	// writes it into the store and answers a conflict.
	c := fakeclient.New(t, fakeclient.WithObjects(tm), deletes, fakeclient.WithInterceptors(interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, object client.Object, opts ...client.DeleteOption) error {
			deleteOptions := (&client.DeleteOptions{}).ApplyOptions(opts)
			require.NotNil(t, deleteOptions.Preconditions)
			require.NotNil(t, deleteOptions.Preconditions.UID)
			require.NotNil(t, deleteOptions.Preconditions.ResourceVersion)
			assert.Equal(t, object.GetUID(), *deleteOptions.Preconditions.UID)
			assert.Equal(t, object.GetResourceVersion(), *deleteOptions.Preconditions.ResourceVersion)

			replacement := &v1beta1.TrafficMap{}
			require.NoError(t, cl.Get(ctx, key, replacement))
			replacement.UID = "replacement-map-uid"
			replacement.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceService",
				Name:       "other",
				UID:        "other-uid",
				Controller: k8sptr.To(true),
			}}
			require.NoError(t, cl.Update(ctx, replacement))
			return apierrors.NewConflict(
				schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "trafficmaps"},
				object.GetName(),
				apierrors.NewBadRequest("delete preconditions no longer match"),
			)
		},
	}))
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log}

	err := r.reap(context.Background(), isvc)

	require.Error(t, err)
	assert.True(t, apierrors.IsConflict(err))
	assert.Equal(t, 1, deletes.Count())
	replacement := &v1beta1.TrafficMap{}
	require.NoError(t, c.Get(context.Background(), key, replacement))
	assert.Equal(t, types.UID("replacement-map-uid"), replacement.UID)
	assert.Equal(t, "other", metav1.GetControllerOf(replacement).Name)
}

func TestReap_LiveReadFails_ReturnsErrorWithoutDelete(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	tm := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
		Name: testName, Namespace: testNS, UID: "traffic-map-uid", ResourceVersion: "1",
	}}
	tm.Status.SourceUID = isvc.UID
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	c := fakeclient.New(t, fakeclient.WithObjects(tm), deletes)
	r := &Reconciler{
		Client:    c,
		APIReader: fakeclient.Wrap(t, c, trafficMapReadsFail(errors.New("authoritative TrafficMap read failed"))),
		Log:       log.Log,
	}

	err := r.reap(context.Background(), isvc)

	require.ErrorContains(t, err, "authoritative TrafficMap read failed")
	assert.Zero(t, deletes.Count())
}

func TestReap_MapUIDOrResourceVersionMissing_FailsWithoutDelete(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		clearUID             bool
		clearResourceVersion bool
		wantErr              string
	}{
		{name: "missing UID", clearUID: true, wantErr: "UID is empty"},
		{name: "missing resource version", clearResourceVersion: true, wantErr: "resourceVersion is empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
			tm := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
				Name:            testName,
				Namespace:       testNS,
				UID:             "traffic-map-uid",
				ResourceVersion: "1",
				OwnerReferences: []metav1.OwnerReference{
					*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
				},
			}}
			deletes := fakeclient.CountingVerb(fakeclient.Delete)
			c := fakeclient.New(t, fakeclient.WithObjects(tm), deletes)
			// The authoritative reader answers the map without the identity
			// field the row clears.
			r := &Reconciler{
				Client: c,
				APIReader: fakeclient.Wrap(t, c, fakeclient.EditedRead[*v1beta1.TrafficMap](func(live *v1beta1.TrafficMap) {
					if tc.clearUID {
						live.SetUID("")
					}
					if tc.clearResourceVersion {
						live.SetResourceVersion("")
					}
				})),
				Log: log.Log,
			}

			err := r.reap(context.Background(), isvc)

			require.ErrorContains(t, err, tc.wantErr)
			assert.Zero(t, deletes.Count())
		})
	}
}

func TestReap_ISVCUIDEmpty_FailsWithoutDelete(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	isvc.UID = ""
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	c := fakeclient.New(t, deletes)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log}

	err := r.reap(context.Background(), isvc)

	require.ErrorContains(t, err, "InferenceService UID is empty")
	assert.Zero(t, deletes.Count())
}

func TestApply_RechecksUnownedTrafficMapBeforeMutation(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	foreign := &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            testName,
			Namespace:       testNS,
			UID:             "foreign-map-uid",
			ResourceVersion: "42",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "ConfigMap",
				Name:       "foreign-owner",
				UID:        "foreign-owner-uid",
			}},
		},
		Spec: v1beta1.TrafficMapSpec{Service: "foreign-service"},
	}
	original := foreign.DeepCopy()
	r, c := newReconciler(t, controllerTestConfig(), isvc, foreign)

	err := r.apply(context.Background(), isvc, v1beta1.TrafficMapSpec{
		Service: testName,
		Mode:    v1beta1.PlacementModeSplit,
	})
	require.ErrorContains(t, err, "is not controlled by InferenceService")

	got, exists := getTrafficMap(t, c)
	require.True(t, exists)
	assert.Equal(t, original.Spec, got.Spec)
	assert.Equal(t, original.OwnerReferences, got.OwnerReferences)
}

func TestBuildSpec_NoRoutableCapacityIsReportedPrecisely(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	zero := int32(0)
	capacity, capacityPolicy := testCapacityState(t)
	recordCapacity(t, capacity, capacityPolicy, isvc, 0, &zero, "")
	recordCapacity(t, capacity, capacityPolicy, isvc, 1, &zero, "")

	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, capacityPolicy, nil, capacity)
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, int32(0), spec.Entries[0].Weight)
	assert.Equal(t, int32(0), spec.Entries[1].Weight)
	assert.True(t, spec.Entries[0].Healthy)
	assert.True(t, spec.Entries[1].Healthy)
	assert.Equal(t, metav1.ConditionFalse, status)
	assert.Equal(t, v1beta1.TrafficMapReasonNoRoutableCapacity, reason)
}

func TestBuildSpec_RecordsCapacityFallbackReason(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{7}, []int32{7})
	capacity, capacityPolicy := testCapacityState(t)
	recordCapacity(t, capacity, capacityPolicy, isvc, 0, nil, "capacity request timed out")

	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, capacityPolicy, nil, capacity)

	require.Len(t, spec.Entries, 1)
	require.NotNil(t, spec.Entries[0].Capacity)
	assert.Equal(t, int32(7), spec.Entries[0].Capacity.Allocated)
	assert.Equal(t, v1beta1.CapacitySourceControlPlane, spec.Entries[0].Capacity.Source)
	assert.Equal(t, "capacity request timed out", spec.Entries[0].Capacity.FallbackReason)
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, reason)
}

func TestBuildSpec_ExpiresCapacityBeforeProjection(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{7}, []int32{7})
	capacity, capacityPolicy := testCapacityState(t)
	target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[0], "")
	reported := int32(2)
	observedAt := capacityTestNow.Add(-capacityPolicy.Capacity.MaxAge + time.Second)
	require.True(t, capacity.recordAt(target, capacityPolicy, k8sptr.To(float64(reported)), observedAt, ""))

	spec, _, _ := buildSpec(isvc, ResolvedProbePolicy{}, capacityPolicy, nil, capacity)
	require.Len(t, spec.Entries, 1)
	require.NotNil(t, spec.Entries[0].Capacity)
	assert.Equal(t, int32(2), spec.Entries[0].Capacity.Allocated)
	assert.Equal(t, v1beta1.CapacitySourceEndpoint, spec.Entries[0].Capacity.Source)
	assert.Empty(t, spec.Entries[0].Capacity.FallbackReason)

	capacity.Clock.(*clocktesting.FakeClock).Step(time.Second)
	spec, _, _ = buildSpec(isvc, ResolvedProbePolicy{}, capacityPolicy, nil, capacity)
	require.Len(t, spec.Entries, 1)
	require.NotNil(t, spec.Entries[0].Capacity)
	assert.Equal(t, int32(7), spec.Entries[0].Capacity.Allocated)
	assert.Equal(t, v1beta1.CapacitySourceControlPlane, spec.Entries[0].Capacity.Source)
	assert.Nil(t, spec.Entries[0].Capacity.Reported)
	assert.Contains(t, spec.Entries[0].Capacity.FallbackReason, "stale")
}

func TestBuildSpec_ProbeFailureCannotMaskZeroCapacity(t *testing.T) {
	for _, policy := range []AllFailedPolicy{AllFailedPolicyPreserveTraffic, AllFailedPolicyDrain} {
		t.Run(string(policy), func(t *testing.T) {
			isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
			zero := int32(0)
			capacity, capacityPolicy := testCapacityState(t)
			recordCapacity(t, capacity, capacityPolicy, isvc, 0, &zero, "")
			recordCapacity(t, capacity, capacityPolicy, isvc, 1, &zero, "")
			probe, resolved := failingProbeState(t, isvc, policy, "a", "b")

			spec, status, reason := buildSpec(isvc, resolved, capacityPolicy, probe, capacity)
			require.Len(t, spec.Entries, 2)
			assert.Equal(t, int32(0), spec.Entries[0].Weight)
			assert.Equal(t, int32(0), spec.Entries[1].Weight)
			assert.Equal(t, metav1.ConditionFalse, status)
			assert.Equal(t, v1beta1.TrafficMapReasonNoRoutableCapacity, reason)
		})
	}
}

func TestBuildSpec_PreserveTrafficKeepsReadyCapacityOnFleetWideProbeFailure(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	p, resolved := failingProbeState(t, isvc, AllFailedPolicyPreserveTraffic, "a", "b")

	spec, status, reason := buildSpec(isvc, resolved, ResolvedCapacityPolicy{}, p, nil)
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, int32(7), spec.Entries[0].Weight)
	assert.Equal(t, int32(3), spec.Entries[1].Weight)
	assert.False(t, spec.Entries[0].Healthy)
	assert.False(t, spec.Entries[1].Healthy)
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonAllHomesProbeFailed, reason)
}

func TestBuildSpec_AllProbeFailuresCanDrainEveryCluster(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	p, resolved := failingProbeState(t, isvc, AllFailedPolicyDrain, "a", "b")

	spec, status, reason := buildSpec(isvc, resolved, ResolvedCapacityPolicy{}, p, nil)
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, int32(0), spec.Entries[0].Weight)
	assert.Equal(t, int32(0), spec.Entries[1].Weight)
	assert.Equal(t, metav1.ConditionFalse, status)
	assert.Equal(t, v1beta1.TrafficMapReasonAllHomesProbeFailed, reason)
}

func TestBuildSpec_PreserveTrafficRequiresEveryProbeToFail(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 0})
	p, resolved := failingProbeState(t, isvc, AllFailedPolicyPreserveTraffic, "a")

	spec, status, reason := buildSpec(isvc, resolved, ResolvedCapacityPolicy{}, p, nil)
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, int32(0), spec.Entries[0].Weight)
	assert.Equal(t, int32(0), spec.Entries[1].Weight)
	assert.Equal(t, metav1.ConditionFalse, status)
	assert.Equal(t, v1beta1.TrafficMapReasonNoRoutableCapacity, reason)
}

func TestTrafficMapRoutingStatusApply_Rendered_CarriesOnlyRoutingOwnedFields(t *testing.T) {
	tm := &v1beta1.TrafficMap{ObjectMeta: metav1.ObjectMeta{
		Name: testName, Namespace: testNS, ResourceVersion: "17",
	}}
	tm.Status.SourceUID = "source-uid"
	tm.Status.Conditions = []metav1.Condition{
		{Type: v1beta1.TrafficMapRoutable, Status: metav1.ConditionTrue, Reason: "Routable"},
		{Type: v1beta1.TrafficMapCapacityFallback, Status: metav1.ConditionTrue, Reason: "EndpointCapacityUnavailable"},
		{Type: v1beta1.TrafficMapOverrideActive, Status: metav1.ConditionTrue, Reason: "OverridesApplied"},
		{Type: v1beta1.TrafficMapPublished, Status: metav1.ConditionTrue, Reason: "Published"},
	}

	apply, ok := trafficMapRoutingStatusApply(tm).(interface{ UnstructuredContent() map[string]any })
	require.True(t, ok)
	content := apply.UnstructuredContent()
	metadata := content["metadata"].(map[string]any)
	assert.Equal(t, "17", metadata["resourceVersion"])
	status := content["status"].(map[string]any)
	assert.Equal(t, "source-uid", status["sourceUID"])
	_, found := status["publisher"]
	assert.False(t, found, "routing SSA must not own publisher status")
	conditions := status["conditions"].([]any)
	require.Len(t, conditions, 3)
	assert.Equal(t, v1beta1.TrafficMapRoutable, conditions[0].(map[string]any)["type"])
	assert.Equal(t, v1beta1.TrafficMapCapacityFallback, conditions[1].(map[string]any)["type"])
	assert.Equal(t, v1beta1.TrafficMapOverrideActive, conditions[2].(map[string]any)["type"])
}

func TestEnqueueTrafficMapSource_MapWithoutOwnerReference_EnqueuesSameKey(t *testing.T) {
	tm := &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{Name: testName, Namespace: testNS},
		Status:     v1beta1.TrafficMapStatus{SourceUID: "source-uid"},
	}

	requests := enqueueTrafficMapSource(context.Background(), tm)

	require.Len(t, requests, 1)
	assert.Equal(t, client.ObjectKeyFromObject(tm), requests[0].NamespacedName)
}

func TestSetupWithManager_NoAPIReader_ReturnsError(t *testing.T) {
	err := (&Reconciler{}).SetupWithManager(nil)
	require.ErrorContains(t, err, "API reader is not configured")
}

func TestBuildSpec_CapacityStateIsIsolatedByPolicy(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{7}, []int32{7})
	capacity, originalPolicy := testCapacityState(t)
	zero := int32(0)
	recordCapacity(t, capacity, originalPolicy, isvc, 0, &zero, "")

	changedConfig := originalPolicy.Capacity
	changedConfig.Period += time.Second
	changedDigest, err := capacityPolicyDigest(changedConfig)
	require.NoError(t, err)
	changedPolicy := ResolvedCapacityPolicy{
		Enabled:      true,
		Capacity:     changedConfig,
		PolicyDigest: changedDigest,
	}

	spec, status, reason := buildSpec(
		isvc, ResolvedProbePolicy{}, changedPolicy, nil, capacity,
	)

	require.Len(t, spec.Entries, 1)
	require.NotNil(t, spec.Entries[0].Capacity)
	assert.Equal(t, int32(7), spec.Entries[0].Capacity.Allocated)
	assert.Nil(t, spec.Entries[0].Capacity.Reported)
	assert.Equal(t, "no capacity report yet", spec.Entries[0].Capacity.FallbackReason)
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, reason)
}

func TestRoutingTableChange_RelevantISVCChanges_PassUnrelatedDrop(t *testing.T) {
	base := splitISVC([]string{"a", "b"}, []int32{5, 5}, []int32{5, 5})

	t.Run("no relevant change is dropped", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Annotations = map[string]string{"unrelated": "x"}
		assert.False(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("capacity change is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Status.Placement.Candidates[0].ReadyReplicas = 1
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("routable-ness change is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Status.Placement.Phase = v1beta1.PlacementPhaseAdmitting
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("deletion transition is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		now := metav1.Now()
		nw.DeletionTimestamp = &now
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("routing capacity factor change is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Spec.Routing = &v1beta1.RoutingSpec{
			CapacityFactors: map[string]resource.Quantity{"a": resource.MustParse("2")},
		}
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("routing opt-out is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		disabled := false
		nw.Spec.Routing = &v1beta1.RoutingSpec{Enabled: &disabled}
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("inline probe change is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Spec.Routing = &v1beta1.RoutingSpec{Probe: controllerProbeSpec(testProbeConfig())}
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("inline capacity change is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Spec.Routing = &v1beta1.RoutingSpec{Capacity: controllerCapacitySpec(controllerTestCapacityConfig())}
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("inline publisher change is admitted", func(t *testing.T) {
		nw := base.DeepCopy()
		nw.Spec.Routing = &v1beta1.RoutingSpec{Publisher: &v1beta1.RoutingPublisherSpec{
			Options: map[string]string{"target": "edge"},
		}}
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: nw}))
	})

	t.Run("placement eligibility removal is admitted", func(t *testing.T) {
		old := base.DeepCopy()
		old.Spec.Placement.Mode = v1beta1.PlacementModeSingle
		nw := old.DeepCopy()
		nw.Spec.Placement = nil
		assert.True(t, routingTableChange.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: nw}))
	})
}

// The controller updates the traffic map and observations for each source state.

// Reconcile is one pass of the routing controller over an InferenceService.
// A service that is gone, on its way out, switched off or outside placement
// is forgotten by the prober and the capacity poller, its metric series are
// removed, and its map is reaped. An accepted plan without ClusterAffinity,
// an obsolete placement annotation, a bad routing policy, an unreadable
// drain annotation, an operator block that fails validation, a map the
// service does not control, and an enabled observer with nothing to run it
// each stop the pass with their own error. Otherwise the observers run in
// order, the table is written, the routing conditions follow, the fallback
// series is recorded and the earliest observation deadline requeues the
// pass. One row per rule: the world the pass finds and everything it left.

var (
	ruleKey = types.NamespacedName{Name: testName, Namespace: testNS}

	errReadRefused   = errors.New("read refused")
	errWriteRefused  = errors.New("write refused")
	errStatusRefused = errors.New("status write refused")

	// staleProbeIdentity and staleCapacityKey are state of this map the
	// observers hold before the pass, for a target the service does not have.
	staleProbeIdentity = probeIdentity{OwnerUID: "uid-1", Map: ruleKey, Cluster: "stale", Endpoint: "https://stale.example", PolicyDigest: "stale"}
	staleCapacityKey   = capacityKey{ownerUID: "uid-1", mapKey: ruleKey, cluster: "stale", url: "https://stale.example", policyDigest: "stale"}
)

// reconcileRuleWorld is what one pass finds: the operator's config, the
// objects in the cluster, the client's behaviours and the observers wired.
type reconcileRuleWorld struct {
	config  Config
	objects []client.Object
	options []fakeclient.Option
	prober  *Prober
	poller  *CapacityPoller
}

// reconcileOutcome is everything one pass leaves behind.
type reconcileOutcome struct {
	Result ctrl.Result
	Err    string
	// Map is the map at the key: absent, or its entries and source.
	Map            string
	Routable       string
	OverrideActive string
	// ProbeForgotten and PollerForgotten report whether the stale state the
	// observers held for this map is gone; false with no such observer.
	ProbeForgotten  bool
	PollerForgotten bool
	// FallbackSeries and EntrySeries count the metric series after the pass;
	// one of each is seeded for the map before it.
	FallbackSeries int
	EntrySeries    int
}

type reconcileRule struct {
	name     string
	world    func(t *testing.T) reconcileRuleWorld
	want     reconcileOutcome
	checkMap func(*testing.T, *v1beta1.TrafficMap)
}

func placedService() *v1beta1.InferenceService {
	return splitISVC([]string{"a"}, []int32{3}, []int32{3})
}

// sourceAbsentMap is a generated map whose source is gone: no owner, the
// source's UID recorded, no publisher claim.
func sourceAbsentMap() *v1beta1.TrafficMap {
	return &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{Name: testName, Namespace: testNS, UID: "traffic-map-uid", ResourceVersion: "1"},
		Spec:       v1beta1.TrafficMapSpec{Service: testName},
		Status:     v1beta1.TrafficMapStatus{SourceUID: "deleted-source-uid"},
	}
}

// anotherSourcesMap is a map at the key that records another source and no controller.
func anotherSourcesMap() *v1beta1.TrafficMap {
	tm := sourceAbsentMap()
	tm.Status.SourceUID = "another-source-uid"
	return tm
}

func bareProber() *Prober {
	return &Prober{state: map[probeIdentity]*targetProbeState{}}
}

func barePoller() *CapacityPoller {
	return &CapacityPoller{Clock: clocktesting.NewFakeClock(capacityTestNow), state: map[capacityKey]*capacityState{}}
}

func seedObservers(prober *Prober, poller *CapacityPoller) {
	if prober != nil {
		prober.mu.Lock()
		if prober.state == nil {
			prober.state = map[probeIdentity]*targetProbeState{}
		}
		prober.state[staleProbeIdentity] = &targetProbeState{identity: staleProbeIdentity}
		prober.mu.Unlock()
	}
	if poller != nil {
		poller.mu.Lock()
		if poller.state == nil {
			poller.state = map[capacityKey]*capacityState{}
		}
		poller.state[staleCapacityKey] = &capacityState{}
		poller.mu.Unlock()
	}
}

func probeStateHeld(prober *Prober) bool {
	prober.mu.RLock()
	defer prober.mu.RUnlock()
	_, held := prober.state[staleProbeIdentity]
	return held
}

func capacityStateHeld(poller *CapacityPoller) bool {
	poller.mu.RLock()
	defer poller.mu.RUnlock()
	_, held := poller.state[staleCapacityKey]
	return held
}

func resetRoutingSeries() {
	capacityFallbackClusters.Reset()
	trafficMapEntryWeight.Reset()
	trafficMapEntryHealthy.Reset()
}

func describeMap(tm *v1beta1.TrafficMap) string {
	entries := make([]string, 0, len(tm.Spec.Entries))
	for _, entry := range tm.Spec.Entries {
		entries = append(entries, fmt.Sprintf("%s:%d", entry.Cluster, entry.Weight))
	}
	listed := "none"
	if len(entries) > 0 {
		listed = strings.Join(entries, " ")
	}
	return fmt.Sprintf("entries %s, source %q", listed, tm.Status.SourceUID)
}

func describeCondition(tm *v1beta1.TrafficMap, conditionType string) string {
	condition := apimeta.FindStatusCondition(tm.Status.Conditions, conditionType)
	if condition == nil {
		return "none"
	}
	return string(condition.Status) + "/" + condition.Reason
}

// runReconcileRule seeds the observers and the series, runs one pass and
// reads what it left.
func runReconcileRule(t *testing.T, rule reconcileRule) reconcileOutcome {
	t.Helper()
	w := rule.world(t)
	resetRoutingSeries()
	t.Cleanup(resetRoutingSeries)
	capacityFallbackClusters.WithLabelValues(testNS, testName).Set(1)
	trafficMapEntryWeight.WithLabelValues(testNS, testName, "stale").Set(1)
	trafficMapEntryHealthy.WithLabelValues(testNS, testName, "stale").Set(1)
	seedObservers(w.prober, w.poller)
	c := newRoutingClient(t, w.objects, w.options...)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: w.config, Prober: w.prober, Capacity: w.poller}
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: ruleKey})
	out := reconcileOutcome{Result: result, Map: "absent", Routable: "none", OverrideActive: "none"}
	if err != nil {
		out.Err = err.Error()
	}
	if tm, ok := getTrafficMap(t, c); ok {
		out.Map = describeMap(tm)
		out.Routable = describeCondition(tm, v1beta1.TrafficMapRoutable)
		out.OverrideActive = describeCondition(tm, v1beta1.TrafficMapOverrideActive)
		if rule.checkMap != nil {
			rule.checkMap(t, tm)
		}
	}
	out.ProbeForgotten = w.prober != nil && !probeStateHeld(w.prober)
	out.PollerForgotten = w.poller != nil && !capacityStateHeld(w.poller)
	out.FallbackSeries = testutil.CollectAndCount(capacityFallbackClusters)
	out.EntrySeries = testutil.CollectAndCount(trafficMapEntryWeight)
	return out
}

// leftAlone is a pass that stopped with err before it forgot or wrote anything.
func leftAlone(err string) reconcileOutcome {
	return reconcileOutcome{Err: err, Map: "absent", Routable: "none", OverrideActive: "none", FallbackSeries: 1, EntrySeries: 1}
}

// forgotten is a pass that forgot the service and reaped its map.
func forgotten() reconcileOutcome {
	return reconcileOutcome{Map: "absent", Routable: "none", OverrideActive: "none", ProbeForgotten: true, PollerForgotten: true}
}

func outcome(base reconcileOutcome, edit func(*reconcileOutcome)) reconcileOutcome {
	edit(&base)
	return base
}

// earlyWorld is a placed service with bare observers holding stale state,
// for the rows that end before the observers run.
func earlyWorld(isvc *v1beta1.InferenceService, objects ...client.Object) reconcileRuleWorld {
	return reconcileRuleWorld{
		config:  controllerTestConfig(),
		objects: append([]client.Object{isvc}, objects...),
		prober:  bareProber(),
		poller:  barePoller(),
	}
}

// observedWorld is a placed service whose endpoint answers probes with 503
// and capacity polls with a report of one servable replica, under the
// operator blocks given, the observers wired with fake clocks.
func observedWorld(t *testing.T, probe ProbeConfig, capacity CapacityConfig, withProber, withPoller bool) reconcileRuleWorld {
	t.Helper()
	report, err := json.Marshal(CapacityReport{Servable: k8sptr.To(int32(1)), ObservedAt: capacityTestNow})
	require.NoError(t, err)
	server := endpointServer(t, func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path == capacity.Path {
			_, _ = w.Write(report)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	isvc := placedService()
	isvc.Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, server.URL)
	cfg := controllerTestConfig()
	cfg.Probe = probe
	cfg.Capacity = capacity
	world := reconcileRuleWorld{config: cfg, objects: []client.Object{isvc}}
	if withProber {
		world.prober = newTestProber(t, NewObserverClient(), clocktesting.NewFakeClock(testProbeNow), 1, 1, testProbeResponseBytes)
	}
	if withPoller {
		world.poller = newControllerCapacityPoller(t, NewObserverClient(), clocktesting.NewFakeClock(capacityTestNow))
	}
	return world
}

// unreadableDrain is how the pass names an annotation it cannot parse.
var unreadableDrain = "parse " + constants.TrafficDrainAnnotation + ": "

var reconcileRules = []reconcileRule{
	{
		name: "a source read that fails is returned as it is and forgets nothing",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.options = []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errReadRefused).OnKind(&v1beta1.InferenceService{})}
			return w
		},
		want: leftAlone("read refused"),
	},
	{
		name: "a source the cache and the reader both miss is forgotten and its ownerless map removed",
		world: func(t *testing.T) reconcileRuleWorld {
			return reconcileRuleWorld{config: controllerTestConfig(), objects: []client.Object{sourceAbsentMap()}, prober: bareProber(), poller: barePoller()}
		},
		want: forgotten(),
	},
	{
		name: "a removal that loses the race is retried without an error",
		world: func(t *testing.T) reconcileRuleWorld {
			tm := sourceAbsentMap()
			return reconcileRuleWorld{
				config:  controllerTestConfig(),
				objects: []client.Object{tm},
				options: []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, conflictOnDelete(tm))},
				prober:  bareProber(),
				poller:  barePoller(),
			}
		},
		want: outcome(forgotten(), func(o *reconcileOutcome) {
			o.Result = ctrl.Result{Requeue: true}
			o.Map = `entries none, source "deleted-source-uid"`
		}),
	},
	{
		name: "a source on its way out is forgotten and its map removed",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := deletingISVC()
			return earlyWorld(isvc, ownedTrafficMap(isvc))
		},
		want: forgotten(),
	},
	{
		name: "an accepted plan without ClusterAffinity is refused before anything is forgotten",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{}
			isvc.Spec.Placement.Policy = ""
			w := earlyWorld(isvc, ownedTrafficMap(isvc))
			w.config.Enabled = false
			return w
		},
		want: outcome(leftAlone(validation.ErrAcceptedPlanRequiresClusterAffinity.Error()), func(o *reconcileOutcome) {
			o.Map = `entries none, source ""`
		}),
	},
	{
		name: "routing switched off forgets the service and removes its map",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			w := earlyWorld(isvc, ownedTrafficMap(isvc))
			w.config.Enabled = false
			return w
		},
		want: forgotten(),
	},
	{
		name: "a service that opted out of routing is forgotten",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Spec.Routing = &v1beta1.RoutingSpec{Enabled: k8sptr.To(false)}
			return earlyWorld(isvc, ownedTrafficMap(isvc))
		},
		want: forgotten(),
	},
	{
		name: "a service outside placement is forgotten",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Spec.Placement = nil
			return earlyWorld(isvc, ownedTrafficMap(isvc))
		},
		want: forgotten(),
	},
	{
		name: "an obsolete placement annotation is refused",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Annotations = map[string]string{constants.AcceleratorRequirements: "gpu"}
			return earlyWorld(isvc)
		},
		want: leftAlone("validate placement intent: annotation " + constants.AcceleratorRequirements + " is unsupported; declare spec.placement.mode and migrate restrictions to clusterAffinity"),
	},
	{
		name: "a routing policy with a non-positive capacity factor is refused",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Spec.Routing = &v1beta1.RoutingSpec{CapacityFactors: map[string]resource.Quantity{"a": resource.MustParse("0")}}
			return earlyWorld(isvc)
		},
		want: leftAlone(`validate routing policy: spec.routing.capacityFactors["a"] must be positive, got "0"`),
	},
	{
		name: "an unreadable drain annotation keeps the last map and reports it there",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: "{"}
			return earlyWorld(isvc, ownedTrafficMap(isvc))
		},
		want: outcome(leftAlone(unreadableDrain+"close top-level object: EOF"), func(o *reconcileOutcome) {
			o.Map = `entries none, source "uid-1"`
			o.OverrideActive = "Unknown/" + v1beta1.TrafficMapReasonOverridesInvalid
		}),
	},
	{
		name: "the report of an unreadable drain annotation failing to write is joined to the parse error",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: "{"}
			w := earlyWorld(isvc, ownedTrafficMap(isvc))
			w.options = []fakeclient.Option{fakeclient.FailingVerb(fakeclient.StatusApply, fakeclient.EveryCall, errStatusRefused)}
			return w
		},
		want: outcome(leftAlone(unreadableDrain+"close top-level object: EOF\nstatus write refused"), func(o *reconcileOutcome) {
			o.Map = `entries none, source ""`
		}),
	},
	{
		name: "an unreadable drain annotation without a map is only an error",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: "{"}
			return earlyWorld(isvc)
		},
		want: leftAlone(unreadableDrain + "close top-level object: EOF"),
	},
	{
		name: "an operator probe block that fails validation is refused",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.config.Probe = ProbeConfig{Path: "healthz"}
			return w
		},
		want: leftAlone(`resolve probe policy: routing.probe.path "healthz" must begin with "/"`),
	},
	{
		name: "an operator capacity block that fails validation is refused",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.config.Capacity = CapacityConfig{Mode: "Bogus"}
			return w
		},
		want: leftAlone(`resolve capacity policy: routing.capacity.mode "Bogus" must be Ceiling, Reported, or StaticWeights`),
	},
	{
		name: "a map at the key the service does not control is refused before the observers run",
		world: func(t *testing.T) reconcileRuleWorld {
			return earlyWorld(placedService(), anotherSourcesMap())
		},
		want: outcome(leftAlone(fmt.Sprintf("TrafficMap %s exists but is not controlled by InferenceService UID %q", ruleKey, "uid-1")), func(o *reconcileOutcome) {
			o.Map = `entries none, source "another-source-uid"`
		}),
	},
	{
		name: "an enabled probe policy without a prober is refused",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.config.Probe = testProbeConfig()
			w.prober = nil
			return w
		},
		want: leftAlone("endpoint probing is enabled but no prober is configured"),
	},
	{
		name: "an enabled capacity policy without a poller is refused",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.config.Capacity = controllerTestCapacityConfig()
			w.poller = nil
			return w
		},
		want: leftAlone("capacity polling is enabled but no poller is configured"),
	},
	{
		name: "a prober that refuses the request stops the pass before the poller runs",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.UID = ""
			return earlyWorld(isvc)
		},
		want: leftAlone("reconcile endpoint probes: probe reconcile owner UID is empty"),
	},
	{
		name: "a poller that refuses the request stops the pass",
		world: func(t *testing.T) reconcileRuleWorld {
			isvc := placedService()
			isvc.UID = ""
			w := earlyWorld(isvc)
			w.prober = nil
			return w
		},
		want: leftAlone("reconcile endpoint capacity: capacity reconcile owner UID is empty"),
	},
	{
		name: "a map write that fails stops the pass before the conditions",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.options = []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Create, fakeclient.EveryCall, errWriteRefused).OnKind(&v1beta1.TrafficMap{})}
			return w
		},
		want: outcome(leftAlone("write refused"), func(o *reconcileOutcome) {
			o.ProbeForgotten = true
			o.PollerForgotten = true
		}),
	},
	{
		name: "a condition write that fails returns the error after the map is written",
		world: func(t *testing.T) reconcileRuleWorld {
			w := earlyWorld(placedService())
			w.options = []fakeclient.Option{fakeclient.FailingVerb(fakeclient.StatusApply, fakeclient.EveryCall, errStatusRefused)}
			return w
		},
		want: outcome(leftAlone("status write refused"), func(o *reconcileOutcome) {
			o.Map = `entries a:1, source ""`
			o.ProbeForgotten = true
			o.PollerForgotten = true
		}),
	},
	{
		name: "a placed service gets its table and its conditions, the observers forget it with their policies off, and nothing requeues",
		world: func(t *testing.T) reconcileRuleWorld {
			return earlyWorld(placedService())
		},
		want: reconcileOutcome{
			Map: `entries a:1, source "uid-1"`, Routable: "True/Routable", OverrideActive: "False/NoOverrides",
			ProbeForgotten: true, PollerForgotten: true, FallbackSeries: 0, EntrySeries: 1,
		},
	},
	{
		name: "an enabled probe schedules the next pass at its period",
		world: func(t *testing.T) reconcileRuleWorld {
			return observedWorld(t, testProbeConfig(), CapacityConfig{}, true, false)
		},
		want: reconcileOutcome{
			Result: ctrl.Result{RequeueAfter: testProbeConfig().Period},
			Map:    `entries a:1, source "uid-1"`, Routable: "True/Routable", OverrideActive: "False/NoOverrides",
			ProbeForgotten: true, FallbackSeries: 0, EntrySeries: 1,
		},
	},
	{
		name: "a probe that expires against a slow server is a failed probe, not a failed pass",
		world: func(t *testing.T) reconcileRuleWorld {
			probe := testProbeConfig()
			probe.Timeout = 100 * time.Millisecond
			w := observedWorld(t, probe, CapacityConfig{}, true, false)
			slow := endpointServer(t, func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(600 * time.Millisecond)
				w.WriteHeader(http.StatusOK)
			})
			w.objects[0].(*v1beta1.InferenceService).Status.Placement.Candidates[0].Endpoint = mustAPISURL(t, slow.URL)
			return w
		},
		want: reconcileOutcome{
			Result: ctrl.Result{RequeueAfter: testProbeConfig().Period},
			Map:    `entries a:1, source "uid-1"`, Routable: "True/Routable", OverrideActive: "False/NoOverrides",
			ProbeForgotten: true, FallbackSeries: 0, EntrySeries: 1,
		},
		checkMap: func(t *testing.T, tm *v1beta1.TrafficMap) {
			require.Len(t, tm.Spec.Entries, 1)
			probe := tm.Spec.Entries[0].Probe
			require.NotNil(t, probe)
			require.Equal(t, v1beta1.ProbeResultFailing, probe.Result)
			require.Equal(t, int32(1), probe.ConsecutiveFailures)
			require.False(t, probe.Gated)
			require.Contains(t, probe.Message, context.DeadlineExceeded.Error())
		},
	},
	{
		name: "an enabled capacity poll schedules the next pass at its period and records the fallback series",
		world: func(t *testing.T) reconcileRuleWorld {
			return observedWorld(t, ProbeConfig{}, controllerTestCapacityConfig(), false, true)
		},
		want: reconcileOutcome{
			Result: ctrl.Result{RequeueAfter: controllerTestCapacityConfig().Period},
			Map:    `entries a:1, source "uid-1"`, Routable: "True/Routable", OverrideActive: "False/NoOverrides",
			PollerForgotten: true, FallbackSeries: 1, EntrySeries: 1,
		},
	},
	{
		name: "with both observers the earlier deadline requeues the pass",
		world: func(t *testing.T) reconcileRuleWorld {
			return observedWorld(t, testProbeConfig(), controllerTestCapacityConfig(), true, true)
		},
		want: reconcileOutcome{
			Result: ctrl.Result{RequeueAfter: testProbeConfig().Period},
			Map:    `entries a:1, source "uid-1"`, Routable: "True/Routable", OverrideActive: "False/NoOverrides",
			ProbeForgotten: true, PollerForgotten: true, FallbackSeries: 1, EntrySeries: 1,
		},
	},
	{
		name: "a probe policy with no target to probe schedules nothing",
		world: func(t *testing.T) reconcileRuleWorld {
			w := observedWorld(t, testProbeConfig(), CapacityConfig{}, true, false)
			w.objects[0].(*v1beta1.InferenceService).Status.Placement.Candidates[0].Endpoint = nil
			return w
		},
		want: reconcileOutcome{
			Map: `entries none, source "uid-1"`, Routable: "False/NoAddressableHome", OverrideActive: "False/NoOverrides",
			ProbeForgotten: true, FallbackSeries: 0, EntrySeries: 0,
		},
	},
}

func TestReconcileRules(t *testing.T) {
	for _, rule := range reconcileRules {
		t.Run(rule.name, func(t *testing.T) {
			got := runReconcileRule(t, rule)
			if diff := cmp.Diff(rule.want, got); diff != "" {
				t.Fatalf("what the pass left (-want +got):\n%s", diff)
			}
		})
	}
}

// The controller reports invalid drain requests and retries failed status writes.

const validDrain = `{"drain":{"cluster":"a","reason":"mitigation"}}`

// parseError is the error a pass returns for raw when its status write succeeds.
func parseError(t *testing.T, raw string) string {
	t.Helper()
	_, err := trafficdrain.Parse(raw)
	require.Error(t, err)
	return "parse " + constants.TrafficDrainAnnotation + ": " + err.Error()
}

func reconcileOnce(r *Reconciler) error {
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: testName, Namespace: testNS},
	})
	return err
}

// heldSplitReconciler builds a two-cluster Split source holding cluster a, runs
// one valid pass, and counts the status applies made after it.
func heldSplitReconciler(t *testing.T) (*Reconciler, client.WithWatch, *fakeclient.Calls) {
	t.Helper()
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: validDrain}
	applies := fakeclient.CountingVerb(fakeclient.StatusApply)
	c := newRoutingClient(t, []client.Object{isvc}, applies)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: controllerTestConfig()}
	reconcile(t, r)
	return r, c, applies
}

func TestReconcile_InvalidTrafficDrain_ReportsOverridesInvalid(t *testing.T) {
	r, c, _ := heldSplitReconciler(t)
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	generation := tm.Generation
	routable := routableCond(tm).DeepCopy()
	capacity := capacityFallbackCond(tm).DeepCopy()

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "missing reason", raw: `{"drain":{"cluster":"a"}}`},
		{name: "unknown field", raw: `{"drain":{"cluster":"a","reason":"mitigation","weight":"0"}}`},
		{name: "trailing space", raw: `{"drain":{"cluster":"a ","reason":"mitigation"}}`},
		{name: "list instead of object", raw: `[{"cluster":"a","reason":"mitigation"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updateDrainAnnotation(t, c, tc.raw)
			err := reconcileOnce(r)
			require.EqualError(t, err, parseError(t, tc.raw))

			tm, ok := getTrafficMap(t, c)
			require.True(t, ok)
			assert.Equal(t, generation, tm.Generation, "the last valid table is kept")
			assert.Equal(t, []string{"drain"}, tm.Spec.Entries[0].DrainRefs)
			override := overrideActiveCond(tm)
			require.NotNil(t, override)
			assert.Equal(t, metav1.ConditionUnknown, override.Status)
			assert.Equal(t, v1beta1.TrafficMapReasonOverridesInvalid, override.Reason)
			assert.Contains(t, override.Message, err.Error())
			assert.Equal(t, generation, override.ObservedGeneration)
			gotRoutable := routableCond(tm)
			require.NotNil(t, gotRoutable)
			assert.Equal(t, routable.Status, gotRoutable.Status, "Routable still describes the kept table")
			assert.Equal(t, routable.Reason, gotRoutable.Reason)
			gotCapacity := capacityFallbackCond(tm)
			require.NotNil(t, gotCapacity)
			assert.Equal(t, capacity.Reason, gotCapacity.Reason)
		})
	}
}

func TestReconcile_TrafficDrainFixedAfterInvalid_ReportsOverridesApplied(t *testing.T) {
	r, c, _ := heldSplitReconciler(t)

	updateDrainAnnotation(t, c, `{"drain":{"cluster":"b"}}`)
	require.Error(t, reconcileOnce(r))
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	require.NotNil(t, overrideActiveCond(tm))
	require.Equal(t, v1beta1.TrafficMapReasonOverridesInvalid, overrideActiveCond(tm).Reason)

	updateDrainAnnotation(t, c, `{"drain":{"cluster":"b","reason":"mitigation"}}`)
	reconcile(t, r)

	tm, ok = getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, int32(7), tm.Spec.Entries[0].Weight)
	assert.Equal(t, int32(0), tm.Spec.Entries[1].Weight)
	assert.Equal(t, []string{"drain"}, tm.Spec.Entries[1].DrainRefs)
	override := overrideActiveCond(tm)
	require.NotNil(t, override)
	assert.Equal(t, metav1.ConditionTrue, override.Status)
	assert.Equal(t, v1beta1.TrafficMapReasonOverridesApplied, override.Reason)
}

func TestReconcile_InvalidTrafficDrainUnchanged_WritesStatusOnce(t *testing.T) {
	r, c, applies := heldSplitReconciler(t)
	before := applies.Count()

	first := `{"drain":{"cluster":"a"}}`
	updateDrainAnnotation(t, c, first)
	for range 3 {
		require.EqualError(t, reconcileOnce(r), parseError(t, first))
	}
	assert.Equal(t, before+1, applies.Count(), "repeated passes over the same value write once")

	second := `{"drain":{"cluster":"a","reason":"mitigation","weight":"0"}}`
	updateDrainAnnotation(t, c, second)
	require.EqualError(t, reconcileOnce(r), parseError(t, second))
	assert.Equal(t, before+2, applies.Count(), "a different error is written again")
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	assert.Contains(t, overrideActiveCond(tm).Message, parseError(t, second))
}

func TestReconcile_OversizedInvalidTrafficDrain_BoundsMessage(t *testing.T) {
	r, c, _ := heldSplitReconciler(t)

	raw := `{"` + strings.Repeat("é", 20000) + `":{"cluster":"a"}}`
	updateDrainAnnotation(t, c, raw)
	require.Error(t, reconcileOnce(r))

	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	override := overrideActiveCond(tm)
	require.NotNil(t, override)
	assert.Equal(t, v1beta1.TrafficMapReasonOverridesInvalid, override.Reason)
	assert.LessOrEqual(t, len(override.Message), maxConditionMessageBytes)
	assert.True(t, strings.HasPrefix(override.Message, "parse "+constants.TrafficDrainAnnotation))
	assert.Contains(t, override.Message, "...; the last valid route table is kept")
	assert.NotContains(t, override.Message, "�", "the cut keeps whole characters")
}

func TestReconcile_InvalidTrafficDrainBeforeFirstMap_CreatesNoTrafficMap(t *testing.T) {
	raw := `{"drain":{"cluster":"a"}}`
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: raw}
	applies := fakeclient.CountingVerb(fakeclient.StatusApply)
	c := newRoutingClient(t, []client.Object{isvc}, applies)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: controllerTestConfig()}

	require.EqualError(t, reconcileOnce(r), parseError(t, raw))
	_, exists := getTrafficMap(t, c)
	assert.False(t, exists)
	assert.Zero(t, applies.Count())
}

func TestReconcile_InvalidTrafficDrainOnUnownedMap_LeavesMapUntouched(t *testing.T) {
	raw := `{"drain":{"cluster":"a"}}`
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: raw}
	applies := fakeclient.CountingVerb(fakeclient.StatusApply)
	c := newRoutingClient(t, []client.Object{isvc, unownedTrafficMap()}, applies)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: controllerTestConfig()}

	require.EqualError(t, reconcileOnce(r), parseError(t, raw))
	tm, exists := getTrafficMap(t, c)
	require.True(t, exists)
	assert.Empty(t, tm.Status.Conditions)
	assert.Empty(t, tm.Status.SourceUID)
	assert.Zero(t, applies.Count())
}

func TestReconcile_InvalidTrafficDrainWithMismatchedSourceUID_ReturnsSourceUIDError(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{3}, []int32{3})
	isvc.Annotations = map[string]string{constants.TrafficDrainAnnotation: `{"drain":{"cluster":"a"}}`}
	tm := &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testName,
			Namespace: testNS,
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")),
			},
		},
		Spec:   v1beta1.TrafficMapSpec{Service: "existing-service"},
		Status: v1beta1.TrafficMapStatus{SourceUID: "other-source-uid"},
	}
	applies := fakeclient.CountingVerb(fakeclient.StatusApply)
	c := newRoutingClient(t, []client.Object{isvc, tm}, applies)
	r := &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: controllerTestConfig()}

	err := reconcileOnce(r)
	require.Error(t, err)
	assert.ErrorContains(t, err, "source UID")
	current, exists := getTrafficMap(t, c)
	require.True(t, exists)
	assert.Equal(t, types.UID("other-source-uid"), current.Status.SourceUID)
	assert.Empty(t, current.Status.Conditions)
	assert.Zero(t, applies.Count())
}

func TestReconcile_InvalidTrafficDrainStatusConflict_RetriesWrite(t *testing.T) {
	r, c, _ := heldSplitReconciler(t)
	raw := `{"drain":{"cluster":"a"}}`
	updateDrainAnnotation(t, c, raw)
	r.Client = fakeclient.Wrap(t, c, fakeclient.FailingVerb(fakeclient.StatusApply, 1, conflictOnDelete(unownedTrafficMap())))

	require.EqualError(t, reconcileOnce(r), parseError(t, raw), "a conflict is retried, not reported")
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, v1beta1.TrafficMapReasonOverridesInvalid, overrideActiveCond(tm).Reason)
}

func TestReconcile_InvalidTrafficDrainStatusRefused_ReturnsBothErrors(t *testing.T) {
	r, c, _ := heldSplitReconciler(t)
	raw := `{"drain":{"cluster":"a"}}`
	updateDrainAnnotation(t, c, raw)
	refused := apierrors.NewForbidden(v1beta1.Resource("trafficmaps"), testName, errors.New("status writes refused"))
	r.Client = fakeclient.Wrap(t, c, fakeclient.FailingVerb(fakeclient.StatusApply, fakeclient.EveryCall, refused))

	err := reconcileOnce(r)
	require.Error(t, err)
	assert.ErrorIs(t, err, refused)
	assert.ErrorContains(t, err, parseError(t, raw))
}

// A drain annotation changes the weights of individual clusters.

func overrideActiveCond(tm *v1beta1.TrafficMap) *metav1.Condition {
	return apimeta.FindStatusCondition(tm.Status.Conditions, v1beta1.TrafficMapOverrideActive)
}

func TestRoutingTableChange_ManualDrainAnnotation(t *testing.T) {
	first := `{"drain":{"cluster":"a","reason":"maintenance"}}`
	second := `{"drain":{"cluster":"b","reason":"maintenance"}}`
	for _, tc := range []struct {
		name   string
		before map[string]string
		after  map[string]string
		want   bool
	}{
		{name: "add", after: map[string]string{constants.TrafficDrainAnnotation: first}, want: true},
		{name: "change", before: map[string]string{constants.TrafficDrainAnnotation: first}, after: map[string]string{constants.TrafficDrainAnnotation: second}, want: true},
		{name: "remove", before: map[string]string{constants.TrafficDrainAnnotation: first}, want: true},
		{name: "add empty value", after: map[string]string{constants.TrafficDrainAnnotation: ""}, want: true},
		{name: "unchanged", before: map[string]string{constants.TrafficDrainAnnotation: first}, after: map[string]string{constants.TrafficDrainAnnotation: first}},
		{name: "unrelated", after: map[string]string{"unrelated": "value"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := splitISVC([]string{"a", "b"}, []int32{5, 5}, []int32{5, 5})
			after := before.DeepCopy()
			before.Annotations = tc.before
			after.Annotations = tc.after
			assert.Equal(t, before.Generation, after.Generation)
			assert.Equal(t, tc.want, routingTableChange.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}))
		})
	}
}

func TestReconcile_TrafficDrainAnnotationComposesAndRemovalRestoresComputedWeight(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	isvc.Annotations = map[string]string{
		constants.TrafficDrainAnnotation: `{
			"drain-b":{"cluster":"a","reason":"second operator hold"},
			"drain-a":{"cluster":"a","reason":"first operator hold"}
		}`,
	}
	r, c := newReconciler(t, controllerTestConfig(), isvc)

	reconcile(t, r)
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	require.Len(t, tm.Spec.Entries, 2)
	assert.Equal(t, int32(0), tm.Spec.Entries[0].Weight)
	assert.True(t, tm.Spec.Entries[0].Healthy, "manual drain must not rewrite automatic health")
	assert.Equal(t, []string{"drain-a", "drain-b"}, tm.Spec.Entries[0].DrainRefs)
	assert.Equal(t, int32(3), tm.Spec.Entries[1].Weight)
	override := overrideActiveCond(tm)
	require.NotNil(t, override)
	assert.Equal(t, metav1.ConditionTrue, override.Status)
	assert.Equal(t, v1beta1.TrafficMapReasonOverridesApplied, override.Reason)
	assert.Contains(t, override.Message, "2 of 2")

	updateDrainAnnotation(t, c, `{"drain-b":{"cluster":"a","reason":"second operator hold"}}`)
	reconcile(t, r)
	tm, ok = getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, int32(0), tm.Spec.Entries[0].Weight,
		"one remaining override must keep the arm drained")
	assert.Equal(t, []string{"drain-b"}, tm.Spec.Entries[0].DrainRefs)

	cur := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: testName, Namespace: testNS}, cur))
	cur.Status.Placement.Candidates[0].AdmittedReplicas = 8
	cur.Status.Placement.Candidates[0].ReadyReplicas = 8
	cur.Status.Placement.Candidates[1].AdmittedReplicas = 2
	cur.Status.Placement.Candidates[1].ReadyReplicas = 2
	require.NoError(t, c.Status().Update(context.Background(), cur))
	reconcile(t, r)
	tm, ok = getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, int32(0), tm.Spec.Entries[0].Weight,
		"capacity changes cannot raise a manually drained arm")
	assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)

	updateDrainAnnotation(t, c, "")
	reconcile(t, r)
	tm, ok = getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, int32(4), tm.Spec.Entries[0].Weight,
		"removing the final override recomputes the current automatic weight")
	assert.Empty(t, tm.Spec.Entries[0].DrainRefs)
	assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)
	override = overrideActiveCond(tm)
	require.NotNil(t, override)
	assert.Equal(t, metav1.ConditionFalse, override.Status)
	assert.Equal(t, v1beta1.TrafficMapReasonNoOverrides, override.Reason)
}

func updateDrainAnnotation(t *testing.T, c client.Client, raw string) {
	t.Helper()
	cur := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: testName, Namespace: testNS}, cur))
	if raw == "" {
		delete(cur.Annotations, constants.TrafficDrainAnnotation)
	} else {
		if cur.Annotations == nil {
			cur.Annotations = make(map[string]string)
		}
		cur.Annotations[constants.TrafficDrainAnnotation] = raw
	}
	require.NoError(t, c.Update(context.Background(), cur))
}

func TestReconcile_DrainAnnotationNamesEveryCluster_ZeroWeightsReasonTrafficDrain(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	isvc.Annotations = map[string]string{
		constants.TrafficDrainAnnotation: `{
			"drain-a":{"cluster":"a","reason":"regional mitigation"},
			"drain-b":{"cluster":"b","reason":"regional mitigation"}
		}`,
	}
	r, c := newReconciler(t, controllerTestConfig(), isvc)

	reconcile(t, r)
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	require.Len(t, tm.Spec.Entries, 2)
	assert.Equal(t, int32(0), tm.Spec.Entries[0].Weight)
	assert.Equal(t, []string{"drain-a"}, tm.Spec.Entries[0].DrainRefs)
	assert.Equal(t, int32(0), tm.Spec.Entries[1].Weight)
	assert.Equal(t, []string{"drain-b"}, tm.Spec.Entries[1].DrainRefs)
	cond := routableCond(tm)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, v1beta1.TrafficMapReasonTrafficDrain, cond.Reason)
}

func TestReconcile_DrainNamesAClusterNotYetPlaced_AppliesWhenItJoins(t *testing.T) {
	isvc := splitISVC([]string{"a"}, []int32{7}, []int32{7})
	isvc.Annotations = map[string]string{
		constants.TrafficDrainAnnotation: `{"turnup-hold":{"cluster":"b","reason":"hold new cluster until verified"}}`,
	}
	r, c := newReconciler(t, controllerTestConfig(), isvc)

	reconcile(t, r)
	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	require.Len(t, tm.Spec.Entries, 1)
	assert.Equal(t, int32(1), tm.Spec.Entries[0].Weight)
	pending := overrideActiveCond(tm)
	require.NotNil(t, pending)
	assert.Equal(t, metav1.ConditionFalse, pending.Status)
	assert.Equal(t, v1beta1.TrafficMapReasonOverridesPending, pending.Reason)

	cur := &v1beta1.InferenceService{}
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: testName, Namespace: testNS}, cur))
	cur.Status.Placement.Candidates = append(cur.Status.Placement.Candidates, v1beta1.CandidatePlacement{
		Cluster: "b", Phase: v1beta1.CandidatePhaseAdmitted, Endpoint: apis.HTTPS("b.example"),
		AdmittedReplicas: 3, ReadyReplicas: 3,
	})
	require.NoError(t, c.Status().Update(context.Background(), cur))

	reconcile(t, r)
	tm, ok = getTrafficMap(t, c)
	require.True(t, ok)
	require.Len(t, tm.Spec.Entries, 2)
	assert.Equal(t, "b", tm.Spec.Entries[1].Cluster)
	assert.Equal(t, int32(0), tm.Spec.Entries[1].Weight,
		"a pre-armed cluster must enter its first TrafficMap at zero")
	assert.Equal(t, []string{"turnup-hold"}, tm.Spec.Entries[1].DrainRefs)
	active := overrideActiveCond(tm)
	require.NotNil(t, active)
	assert.Equal(t, metav1.ConditionTrue, active.Status)
	assert.Equal(t, v1beta1.TrafficMapReasonOverridesApplied, active.Reason)
}

func TestReconcile_InvalidTrafficDrainPreservesLastValidTrafficMap(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
	isvc.Annotations = map[string]string{
		constants.TrafficDrainAnnotation: `{"drain":{"cluster":"a","reason":"mitigation"}}`,
	}
	r, c := newReconciler(t, controllerTestConfig(), isvc)
	reconcile(t, r)

	tm, ok := getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, int32(0), tm.Spec.Entries[0].Weight)
	oldGeneration := tm.Generation

	updateDrainAnnotation(t, c, `{"drain":`)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: testName, Namespace: testNS},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), constants.TrafficDrainAnnotation)

	tm, ok = getTrafficMap(t, c)
	require.True(t, ok)
	assert.Equal(t, oldGeneration, tm.Generation)
	assert.Equal(t, int32(0), tm.Spec.Entries[0].Weight,
		"malformed intent must never be treated as an absent drain")
	assert.Equal(t, []string{"drain"}, tm.Spec.Entries[0].DrainRefs)
}

func TestBuildSpec_ManualDrainsComposeWithProbePolicy(t *testing.T) {
	for _, tt := range []struct {
		name            string
		failing         [2]bool
		allFailedPolicy AllFailedPolicy
		manualHold      bool
		weights         [2]int32
		status          metav1.ConditionStatus
		reason          string
	}{
		{
			name:    "all-failed PreserveTraffic cannot clear a manual hold",
			failing: [2]bool{true, true}, allFailedPolicy: AllFailedPolicyPreserveTraffic, manualHold: true,
			weights: [2]int32{7, 0}, status: metav1.ConditionTrue, reason: v1beta1.TrafficMapReasonAllHomesProbeFailed,
		},
		{
			name:    "all probes failing remains the cause while a manual hold is active",
			failing: [2]bool{true, true}, manualHold: true,
			weights: [2]int32{0, 0}, status: metav1.ConditionFalse,
			reason: v1beta1.TrafficMapReasonAllHomesProbeFailed,
		},
		{
			name:       "probe recovery cannot clear a manual hold",
			manualHold: true, weights: [2]int32{7, 0}, status: metav1.ConditionTrue,
			reason: v1beta1.TrafficMapReasonRoutable,
		},
		{
			name:    "removing a manual hold cannot restore probe-failed clusters",
			failing: [2]bool{true, true}, weights: [2]int32{0, 0}, status: metav1.ConditionFalse,
			reason: v1beta1.TrafficMapReasonAllHomesProbeFailed,
		},
		{
			name:    "recovered clusters without manual holds use current capacity",
			weights: [2]int32{7, 3}, status: metav1.ConditionTrue,
			reason: v1beta1.TrafficMapReasonRoutable,
		},
		{
			name:    "a manual hold drains the only probe-healthy cluster",
			failing: [2]bool{true, false}, manualHold: true,
			weights: [2]int32{0, 0}, status: metav1.ConditionFalse,
			reason: v1beta1.TrafficMapReasonTrafficDrain,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			isvc := splitISVC([]string{"a", "b"}, []int32{7, 3}, []int32{7, 3})
			var failing []string
			for i, cluster := range []string{"a", "b"} {
				if tt.failing[i] {
					failing = append(failing, cluster)
				}
			}
			allFailedPolicy := tt.allFailedPolicy
			if allFailedPolicy == "" {
				allFailedPolicy = AllFailedPolicyDrain
			}
			p, policy := failingProbeState(t, isvc, allFailedPolicy, failing...)
			var overrides []trafficdrain.Override
			if tt.manualHold {
				overrides = []trafficdrain.Override{{ID: "hold-b", Cluster: "b", Reason: "maintenance"}}
			}

			spec, status, reason := buildSpec(isvc, policy, ResolvedCapacityPolicy{}, p, nil, overrides...)
			require.Len(t, spec.Entries, 2)
			assert.Equal(t, tt.status, status)
			assert.Equal(t, tt.reason, reason)
			for i := range spec.Entries {
				assert.Equal(t, tt.weights[i], spec.Entries[i].Weight)
				assert.Equal(t, !tt.failing[i], spec.Entries[i].Healthy)
			}
			assert.Empty(t, spec.Entries[0].DrainRefs)
			if tt.manualHold {
				assert.Equal(t, []string{"hold-b"}, spec.Entries[1].DrainRefs)
			} else {
				assert.Empty(t, spec.Entries[1].DrainRefs)
			}
		})
	}
}

// A committed placement plan controls which targets can receive traffic.

func plannedRoutingSource() *v1beta1.InferenceService {
	source := splitISVC([]string{"a", "b"}, []int32{3, 3}, []int32{3, 3})
	source.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{ID: "plan-a", Revision: 1, SourceUID: source.UID, ObservedGeneration: source.Generation}
	for i := range source.Status.Placement.Candidates {
		source.Status.Placement.Candidates[i].Allocation = &v1beta1.CandidateAllocationStatus{CurrentReplicas: 3, DesiredReplicas: 3}
	}
	return source
}

func TestBuildSpec_DrainRequestedOnCandidates_ZerosThemAndSetsRoutable(t *testing.T) {
	for _, tt := range []struct {
		name   string
		drain  []bool
		want   []int32
		status metav1.ConditionStatus
	}{
		{name: "both standing clusters retain traffic", drain: []bool{false, false}, want: []int32{1, 1}, status: metav1.ConditionTrue},
		{name: "retiring cluster withdraws before deletion", drain: []bool{true, false}, want: []int32{0, 1}, status: metav1.ConditionTrue},
		{name: "whole placement can publish empty capacity", drain: []bool{true, true}, want: []int32{0, 0}, status: metav1.ConditionFalse},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedRoutingSource()
			for i, drain := range tt.drain {
				source.Status.Placement.Candidates[i].Allocation.DrainRequested = drain
			}
			spec, status, _ := buildSpec(source, ResolvedProbePolicy{}, ResolvedCapacityPolicy{}, nil, nil)
			got := make([]int32, len(spec.Entries))
			for i := range spec.Entries {
				got[i] = spec.Entries[i].Weight
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("weights (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.status, status); diff != "" {
				t.Errorf("routable status (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(source.Status.Placement.Plan.ID, spec.PlacementPlanID); diff != "" {
				t.Errorf("allocation identity (-want +got):\n%s", diff)
			}
		})
	}
}

func TestApply_SourceMovedOnOrNoLiveReader_WritesNoMap(t *testing.T) {
	for _, tt := range []struct {
		name     string
		edit     func(*v1beta1.InferenceService)
		noReader bool
		wantErr  bool
	}{
		{name: "current plan can publish"},
		{name: "newer plan blocks stale routing", edit: func(s *v1beta1.InferenceService) {
			s.Status.Placement.Plan.ID = "plan-b"
			s.Status.Placement.Plan.Revision++
		}, wantErr: true},
		{name: "same digest newer revision blocks stale routing", edit: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.Revision++ }, wantErr: true},
		{name: "newer intent blocks stale routing", edit: func(s *v1beta1.InferenceService) { s.Generation++ }, wantErr: true},
		{name: "new source incarnation blocks stale routing", edit: func(s *v1beta1.InferenceService) { s.UID = "replacement-source" }, wantErr: true},
		{name: "direct reader is required", noReader: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedRoutingSource()
			live := source.DeepCopy()
			if tt.edit != nil {
				tt.edit(live)
			}
			r, cl := newReconciler(t, controllerTestConfig(), live)
			if tt.noReader {
				r.APIReader = nil
			}
			spec, _, _ := buildSpec(source, ResolvedProbePolicy{}, ResolvedCapacityPolicy{}, nil, nil)
			err := r.apply(t.Context(), source, spec)
			if (err != nil) != tt.wantErr {
				t.Fatalf("apply error = %v, want error %t", err, tt.wantErr)
			}
			stored := &v1beta1.TrafficMap{}
			found := cl.Get(t.Context(), client.ObjectKeyFromObject(source), stored) == nil
			if diff := cmp.Diff(!tt.wantErr, found); diff != "" {
				t.Errorf("traffic map existence (-want +got):\n%s", diff)
			}
		})
	}
}

// Capacity reports determine routing weights while the reports are fresh.

func TestBuildSpec_ReportedCapacityMode_WeightsByReportNotReplicas(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []float64
		want   []int32
	}{
		{"equal bottleneck", []float64{30, 30}, []int32{1, 1}},
		{"fractional capacities", []float64{0.25, 0.75}, []int32{1, 3}},
		{"zero capacity", []float64{0, 30}, []int32{0, 1}},
		{"all zero", []float64{0, 0}, []int32{0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// One ready replica on a lets its report apply without capping it.
			isvc := splitISVC([]string{"a", "b"}, []int32{60, 80}, []int32{1, 80})
			isvc.Spec.Routing = &v1beta1.RoutingSpec{CapacityFactors: map[string]resource.Quantity{
				"a": resource.MustParse("100"), "b": resource.MustParse("0.01"),
			}}
			poller := newTestPoller(t)
			policy := reportedCapacityPolicy(t)
			for i := range tc.values {
				target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[i], "")
				require.True(t, poller.record(target, policy, &tc.values[i], ""))
			}
			spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
			require.Len(t, spec.Entries, 2)
			for i, entry := range spec.Entries {
				assert.Equal(t, tc.want[i], entry.Weight)
				assert.Equal(t, v1beta1.RoutingCapacityModeReported, spec.CapacityMode)
				require.NotNil(t, entry.Capacity.ReportedWeight)
				assert.InDelta(t, tc.values[i], entry.Capacity.ReportedWeight.AsApproximateFloat64(), 1e-9)
				assert.Nil(t, entry.Capacity.Reported)
				assert.Nil(t, entry.Capacity.Factor, "the report already weights the hardware")
				assert.Equal(t, v1beta1.CapacitySourceEndpoint, entry.Capacity.Source)
			}
			if tc.want[0] == 0 && tc.want[1] == 0 {
				assert.Equal(t, metav1.ConditionFalse, status)
				assert.Equal(t, v1beta1.TrafficMapReasonNoRoutableCapacity, reason)
			} else {
				assert.Equal(t, metav1.ConditionTrue, status)
			}
		})
	}
}

func TestBuildSpec_SomeClustersWithoutReports_FallBackPerCluster(t *testing.T) {
	// a reports more than its replicas; b and c have no report, and c has no
	// ready replicas either.
	isvc := splitISVC([]string{"a", "b", "c"}, []int32{60, 80, 40}, []int32{60, 50, 0})
	isvc.Spec.Routing = &v1beta1.RoutingSpec{CapacityFactors: map[string]resource.Quantity{
		"a": resource.MustParse("3"), "b": resource.MustParse("2"),
	}}
	poller := newTestPoller(t)
	policy := reportedCapacityPolicy(t)
	target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[0], "")
	require.True(t, poller.record(target, policy, k8sptr.To(90.0), ""))

	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	require.Len(t, spec.Entries, 3)
	// a weighs its report, neither capped by its replicas nor scaled by its
	// factor; b weighs min(80, 50) * 2 = 100; c weighs zero.
	assert.Equal(t, int32(9), spec.Entries[0].Weight)
	assert.Equal(t, int32(10), spec.Entries[1].Weight)
	assert.Zero(t, spec.Entries[2].Weight)
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, reason)

	reported := spec.Entries[0].Capacity
	assert.Equal(t, v1beta1.CapacitySourceEndpoint, reported.Source)
	require.NotNil(t, reported.ReportedWeight)
	assert.Nil(t, reported.Factor)
	assert.Empty(t, reported.FallbackReason)
	assert.True(t, spec.Entries[0].Healthy)
	for i, healthy := range []bool{true, false} {
		fallback := spec.Entries[i+1].Capacity
		assert.Equal(t, v1beta1.CapacitySourceControlPlane, fallback.Source)
		assert.Nil(t, fallback.ReportedWeight)
		assert.NotEmpty(t, fallback.FallbackReason)
		assert.Equal(t, healthy, spec.Entries[i+1].Healthy)
	}
	require.NotNil(t, spec.Entries[1].Capacity.Factor)
	assert.Equal(t, "2", spec.Entries[1].Capacity.Factor.String())
	assert.Equal(t, 2, capacityFallbackCount(spec))
}

func TestBuildSpec_ReportedModeNoReportsNoReadyReplicas_AllHomesUnready(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{60, 80}, []int32{0, 0})
	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, reportedCapacityPolicy(t), nil, newTestPoller(t))
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, metav1.ConditionFalse, status)
	assert.Equal(t, v1beta1.TrafficMapReasonAllHomesUnready, reason)
}

func TestBuildSpec_ReportedModeWithProbeAndDrainGates_ZerosGatedClusters(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{60, 60}, []int32{60, 60})
	poller := newTestPoller(t)
	policy := reportedCapacityPolicy(t)
	for i := range isvc.Status.Placement.Candidates {
		target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[i], "")
		require.True(t, poller.record(target, policy, k8sptr.To(30.0), ""))
	}
	prober, probePolicy := failingProbeState(t, isvc, AllFailedPolicyDrain, "a")
	spec, _, _ := buildSpec(isvc, probePolicy, policy, prober, poller)
	assert.Zero(t, spec.Entries[0].Weight)
	assert.Positive(t, spec.Entries[1].Weight)

	isvc.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSplit}
	isvc.Status.Placement.Candidates[1].Allocation = &v1beta1.CandidateAllocationStatus{CurrentReplicas: 60, DrainRequested: true}
	spec, _, _ = buildSpec(isvc, probePolicy, policy, prober, poller)
	assert.Zero(t, spec.Entries[0].Weight)
	assert.Zero(t, spec.Entries[1].Weight)
}

func TestBuildSpec_ReportedModeSourceNotPlacedOrNoEndpoint_EmptyWithReason(t *testing.T) {
	for _, missingPlacement := range []bool{false, true} {
		isvc := splitISVC([]string{"a"}, []int32{60}, []int32{60})
		wantReason := v1beta1.TrafficMapReasonNoAddressableHome
		if missingPlacement {
			isvc.Status.Placement = nil
			wantReason = v1beta1.TrafficMapReasonNotPlaced
		} else {
			isvc.Status.Placement.Candidates[0].Endpoint = nil
		}
		spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, reportedCapacityPolicy(t), nil, nil)
		assert.Empty(t, spec.Entries)
		assert.Equal(t, v1beta1.RoutingCapacityModeReported, spec.CapacityMode)
		assert.Equal(t, metav1.ConditionFalse, status)
		assert.Equal(t, wantReason, reason)
	}
}

func TestBuildSpec_ReportedModeZeroReplicas_AdmittedPhaseDecidesNotCounts(t *testing.T) {
	// A ready replica lets the report apply, and a zero admitted count does not cap it.
	isvc := splitISVC([]string{"a"}, []int32{0}, []int32{1})
	poller := newTestPoller(t)
	policy := reportedCapacityPolicy(t)
	candidate := &isvc.Status.Placement.Candidates[0]
	target := targetForCandidate(isvc, candidate, "")
	require.True(t, poller.record(target, policy, k8sptr.To(30.0), ""))
	spec, _, _ := buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	require.Len(t, spec.Entries, 1)
	assert.Positive(t, spec.Entries[0].Weight, "replica counts do not override the router's capacity")

	candidate.Phase = v1beta1.CandidatePhaseAdmitting
	spec, _, _ = buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	assert.Empty(t, spec.Entries, "only admitted candidates can receive traffic")

	candidate.Phase = v1beta1.CandidatePhaseAdmitted
	isvc.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSplit}
	candidate.Allocation = &v1beta1.CandidateAllocationStatus{}
	spec, _, _ = buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	assert.Empty(t, spec.Entries, "retired allocations cannot reuse an old report")
}

func TestReconcile_ReportedCapacityOverHTTP_WeightsFollowReportsThenExpire(t *testing.T) {
	var unavailable [2]atomic.Bool
	var zeroFirst atomic.Bool
	clk := clocktesting.NewFakeClock(capacityTestNow)
	isvc := splitISVC([]string{"a", "b"}, []int32{60, 80}, []int32{0, 80})
	for i := range isvc.Status.Placement.Candidates {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if unavailable[i].Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			weight := 30.5
			if i == 1 {
				weight = 15.25
			} else if zeroFirst.Load() {
				weight = 0
			}
			_ = json.NewEncoder(w).Encode(CapacityReport{Weight: &weight, ObservedAt: clk.Now()})
		}))
		t.Cleanup(server.Close)
		endpoint, err := apis.ParseURL(server.URL)
		require.NoError(t, err)
		isvc.Status.Placement.Candidates[i].Endpoint = endpoint
	}
	config := controllerTestCapacityConfig()
	config.Mode = v1beta1.RoutingCapacityModeReported
	isvc.Spec.Routing = &v1beta1.RoutingSpec{Capacity: controllerCapacitySpec(config)}
	r, client := newReconciler(t, controllerTestConfig(), isvc)
	r.Capacity = newControllerCapacityPoller(t, NewObserverClient(), clk)
	setUnavailable := func(v bool) {
		for i := range unavailable {
			unavailable[i].Store(v)
		}
	}
	routableReason := func(tm *v1beta1.TrafficMap) string {
		for _, condition := range tm.Status.Conditions {
			if condition.Type == v1beta1.TrafficMapRoutable {
				return condition.Reason
			}
		}
		return ""
	}

	setUnavailable(true)
	reconcile(t, r)
	tm, exists := getTrafficMap(t, client)
	require.True(t, exists)
	require.Len(t, tm.Spec.Entries, 2)
	assert.Zero(t, tm.Spec.Entries[0].Weight, "no report and no ready replicas")
	assert.Positive(t, tm.Spec.Entries[1].Weight, "a cluster without a report keeps its replica count")
	assert.Nil(t, tm.Spec.Entries[1].Capacity.ReportedWeight)
	assert.Equal(t, v1beta1.CapacitySourceControlPlane, tm.Spec.Entries[1].Capacity.Source)

	setUnavailable(false)
	clk.Step(config.Period)
	reconcile(t, r)
	tm, exists = getTrafficMap(t, client)
	require.True(t, exists)
	require.Len(t, tm.Spec.Entries, 2)
	unready := tm.Spec.Entries[0]
	assert.Zero(t, unready.Weight, "a report cannot route to a cluster without ready replicas")
	assert.False(t, unready.Healthy)
	assert.Nil(t, unready.Capacity.ReportedWeight)
	assert.Equal(t, v1beta1.CapacitySourceControlPlane, unready.Capacity.Source)
	assert.Equal(t, reportedCapacityNotReadyReason, unready.Capacity.FallbackReason)
	assert.Positive(t, tm.Spec.Entries[1].Weight)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, routableReason(tm))

	// One ready replica applies a's accepted report at once, uncapped by that count.
	setCandidateReady(t, r, 0, 1)
	reconcile(t, r)
	tm, _ = getTrafficMap(t, client)
	assert.Equal(t, int32(2), tm.Spec.Entries[0].Weight)
	assert.Equal(t, int32(1), tm.Spec.Entries[1].Weight)
	assert.True(t, tm.Spec.Entries[0].Healthy)
	assert.Equal(t, v1beta1.CapacitySourceEndpoint, tm.Spec.Entries[0].Capacity.Source)

	zeroFirst.Store(true)
	clk.Step(config.Period)
	reconcile(t, r)
	tm, _ = getTrafficMap(t, client)
	assert.Zero(t, tm.Spec.Entries[0].Weight)
	require.NotNil(t, tm.Spec.Entries[0].Capacity.ReportedWeight, "a ready cluster's zero report applies")
	assert.True(t, tm.Spec.Entries[0].Capacity.ReportedWeight.IsZero())
	assert.False(t, tm.Spec.Entries[0].Healthy)
	assert.Positive(t, tm.Spec.Entries[1].Weight)

	setCandidateReady(t, r, 0, 0)
	setUnavailable(true)
	clk.Step(config.Period)
	reconcile(t, r)
	tm, _ = getTrafficMap(t, client)
	assert.Zero(t, tm.Spec.Entries[0].Weight)
	require.NotNil(t, tm.Spec.Entries[0].Capacity.ReportedWeight, "a zero report applies without a ready replica")
	assert.True(t, tm.Spec.Entries[0].Capacity.ReportedWeight.IsZero())
	assert.Positive(t, tm.Spec.Entries[1].Weight)
	assert.NotNil(t, tm.Spec.Entries[1].Capacity.ReportedWeight, "a fresh report survives a failed poll")
	assert.NotEmpty(t, tm.Spec.Entries[1].Capacity.FallbackReason)

	clk.Step(config.MaxAge)
	reconcile(t, r)
	tm, _ = getTrafficMap(t, client)
	for _, entry := range tm.Spec.Entries {
		assert.Nil(t, entry.Capacity.ReportedWeight)
	}
	assert.Zero(t, tm.Spec.Entries[0].Weight)
	assert.Positive(t, tm.Spec.Entries[1].Weight, "expired reports fall back to the replica count")
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, routableReason(tm))

	// a reports again with one ready replica; b still cannot report.
	zeroFirst.Store(false)
	unavailable[0].Store(false)
	setCandidateReady(t, r, 0, 1)
	clk.Step(config.Period)
	reconcile(t, r)
	tm, _ = getTrafficMap(t, client)
	// 30.5 reported against 80 replicas.
	assert.Equal(t, int32(61), tm.Spec.Entries[0].Weight)
	assert.Equal(t, int32(160), tm.Spec.Entries[1].Weight)
	assert.Equal(t, v1beta1.CapacitySourceEndpoint, tm.Spec.Entries[0].Capacity.Source)
	assert.Equal(t, v1beta1.CapacitySourceControlPlane, tm.Spec.Entries[1].Capacity.Source)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, routableReason(tm))
}

// setCandidateReady stores one candidate's ready count in the source status.
func setCandidateReady(t *testing.T, r *Reconciler, index int, ready int32) {
	t.Helper()
	isvc := &v1beta1.InferenceService{}
	key := types.NamespacedName{Name: testName, Namespace: testNS}
	require.NoError(t, r.Get(context.Background(), key, isvc))
	isvc.Status.Placement.Candidates[index].ReadyReplicas = ready
	require.NoError(t, r.Status().Update(context.Background(), isvc))
}

// entryWeights lists the table's weights in entry order.
func entryWeights(spec v1beta1.TrafficMapSpec) []int32 {
	weights := make([]int32, len(spec.Entries))
	for i := range spec.Entries {
		weights[i] = spec.Entries[i].Weight
	}
	return weights
}

// A gateway can forward the capacity poll to routers that are not ready, so a
// report alone cannot make a cluster without ready replicas routable.
func TestBuildSpec_PositiveReportWithoutReadyReplica_DoesNotApply(t *testing.T) {
	isvc := splitISVC([]string{"a", "b", "c"}, []int32{9, 9, 6}, []int32{9, 9, 0})
	poller := newTestPoller(t)
	policy := reportedCapacityPolicy(t)
	for i, value := range []float64{9, 9, 6} {
		target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[i], "")
		require.True(t, poller.record(target, policy, k8sptr.To(value), ""))
	}
	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	require.Len(t, spec.Entries, 3)
	assert.Equal(t, []int32{1, 1, 0}, entryWeights(spec))
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonRoutable, reason)
	unready := spec.Entries[2]
	assert.False(t, unready.Healthy)
	assert.Nil(t, unready.Capacity.ReportedWeight, "a report that does not apply is not published")
	assert.Equal(t, v1beta1.CapacitySourceControlPlane, unready.Capacity.Source)
	assert.Equal(t, reportedCapacityNotReadyReason, unready.Capacity.FallbackReason)
	assert.Equal(t, int32(6), unready.Capacity.Allocated)
	assert.Zero(t, unready.Capacity.Ready)
	assert.Zero(t, capacityFallbackCount(spec), "a current report that waits for a ready replica is not a fallback")
	for _, entry := range spec.Entries[:2] {
		assert.True(t, entry.Healthy)
		assert.Equal(t, v1beta1.CapacitySourceEndpoint, entry.Capacity.Source)
	}

	// PreserveTraffic ignores only failed probes, so it cannot route to c either.
	prober, probePolicy := failingProbeState(t, isvc, AllFailedPolicyPreserveTraffic, "a", "b", "c")
	spec, status, reason = buildSpec(isvc, probePolicy, policy, prober, poller)
	assert.Equal(t, []int32{1, 1, 0}, entryWeights(spec))
	assert.Equal(t, metav1.ConditionTrue, status)
	assert.Equal(t, v1beta1.TrafficMapReasonAllHomesProbeFailed, reason)

	// One ready replica applies the full report, not a weight capped at one replica.
	isvc.Status.Placement.Candidates[2].ReadyReplicas = 1
	spec, _, _ = buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	assert.Equal(t, []int32{3, 3, 2}, entryWeights(spec))
	assert.True(t, spec.Entries[2].Healthy)
	require.NotNil(t, spec.Entries[2].Capacity.ReportedWeight)
	assert.Equal(t, v1beta1.CapacitySourceEndpoint, spec.Entries[2].Capacity.Source)
	assert.Empty(t, spec.Entries[2].Capacity.FallbackReason)

	// After a failed poll c keeps its cached report and the poll's reason. Without
	// a ready replica the report waits, and the fallback count includes c.
	isvc.Status.Placement.Candidates[2].ReadyReplicas = 0
	target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[2], "")
	require.True(t, poller.record(target, policy, nil, "capacity report unavailable"))
	spec, _, _ = buildSpec(isvc, ResolvedProbePolicy{}, policy, nil, poller)
	assert.Equal(t, []int32{1, 1, 0}, entryWeights(spec))
	assert.Nil(t, spec.Entries[2].Capacity.ReportedWeight)
	assert.Equal(t, "capacity report unavailable", spec.Entries[2].Capacity.FallbackReason)
	assert.Equal(t, 1, capacityFallbackCount(spec))
}

// With no ready replica on any cluster every positive report waits, so the table
// carries no report. It gets the Ceiling table's weights and Routable reason, and
// both tables keep positive allocations, so a publisher may replay either one.
func TestBuildSpec_NoClusterReadyWithPositiveReports_MatchesCeiling(t *testing.T) {
	isvc := splitISVC([]string{"a", "b"}, []int32{9, 6}, []int32{0, 0})
	poller := newTestPoller(t)
	reported := reportedCapacityPolicy(t)
	ceiling := testCapacityPolicy(t, singleSampleConfig())
	for i := range isvc.Status.Placement.Candidates {
		target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[i], "")
		require.True(t, poller.record(target, reported, k8sptr.To(6.0), ""))
		require.True(t, poller.record(target, ceiling, k8sptr.To(6.0), ""))
	}
	spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, reported, nil, poller)
	require.Len(t, spec.Entries, 2)
	assert.Equal(t, metav1.ConditionFalse, status)
	assert.Equal(t, v1beta1.TrafficMapReasonAllHomesUnready, reason)
	for i, entry := range spec.Entries {
		assert.Zero(t, entry.Weight)
		assert.False(t, entry.Healthy)
		assert.Nil(t, entry.Capacity.ReportedWeight)
		assert.Equal(t, reportedCapacityNotReadyReason, entry.Capacity.FallbackReason)
		assert.Equal(t, isvc.Status.Placement.Candidates[i].AdmittedReplicas, entry.Capacity.Allocated)
	}

	want, wantStatus, wantReason := buildSpec(isvc, ResolvedProbePolicy{}, ceiling, nil, poller)
	assert.Equal(t, wantStatus, status)
	assert.Equal(t, wantReason, reason)
	assert.Equal(t, entryWeights(want), entryWeights(spec))
	for i := range want.Entries {
		assert.Equal(t, want.Entries[i].Healthy, spec.Entries[i].Healthy)
		assert.Positive(t, want.Entries[i].Capacity.Allocated)
	}
}

// A zero report adds no weight or health, so it applies without a ready replica.
// The table carries it and is published at once. The Ceiling table for the same
// reports allocates zero to that cluster, so no publisher replays it either.
func TestBuildSpec_ZeroReportWithoutReadyReplica_StillApplies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reports []float64
	}{
		{"every cluster reports zero", []float64{0, 0}},
		{"one cluster reports zero and one waits", []float64{0, 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := splitISVC([]string{"a", "b"}, []int32{9, 6}, []int32{0, 0})
			poller := newTestPoller(t)
			reported := reportedCapacityPolicy(t)
			ceiling := testCapacityPolicy(t, singleSampleConfig())
			for i, value := range tc.reports {
				target := targetForCandidate(isvc, &isvc.Status.Placement.Candidates[i], "")
				require.True(t, poller.record(target, reported, k8sptr.To(value), ""))
				require.True(t, poller.record(target, ceiling, k8sptr.To(value), ""))
			}
			spec, status, reason := buildSpec(isvc, ResolvedProbePolicy{}, reported, nil, poller)
			require.Len(t, spec.Entries, 2)
			assert.Equal(t, metav1.ConditionFalse, status)
			assert.Equal(t, v1beta1.TrafficMapReasonNoRoutableCapacity, reason)
			assert.Equal(t, []int32{0, 0}, entryWeights(spec))
			for i, value := range tc.reports {
				capacity := spec.Entries[i].Capacity
				assert.False(t, spec.Entries[i].Healthy)
				if value > 0 {
					assert.Nil(t, capacity.ReportedWeight)
					assert.Equal(t, reportedCapacityNotReadyReason, capacity.FallbackReason)
					continue
				}
				require.NotNil(t, capacity.ReportedWeight)
				assert.True(t, capacity.ReportedWeight.IsZero())
				assert.Equal(t, v1beta1.CapacitySourceEndpoint, capacity.Source)
				assert.Empty(t, capacity.FallbackReason)
			}
			assert.Zero(t, capacityFallbackCount(spec))

			want, _, _ := buildSpec(isvc, ResolvedProbePolicy{}, ceiling, nil, poller)
			assert.Equal(t, entryWeights(want), entryWeights(spec))
			assert.Zero(t, want.Entries[0].Capacity.Allocated)
			for i := range want.Entries {
				assert.Equal(t, want.Entries[i].Healthy, spec.Entries[i].Healthy)
			}
		})
	}
}

// A drained cluster can receive traffic only when it can scale.

func TestBuildSpec_DrainedToZeroButStillAdmitted_ExcludedUnlessAutoscalable(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit} {
		t.Run(string(mode), func(t *testing.T) {
			source := splitISVC([]string{"member-a", "member-b"}, []int32{1, 1}, []int32{1, 1})
			source.Spec.Placement.Mode = mode
			source.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{Mode: mode}
			a := &source.Status.Placement.Candidates[0]
			a.Allocation = &v1beta1.CandidateAllocationStatus{CurrentReplicas: 0, DesiredReplicas: 0, DrainRequested: true}
			source.Status.Placement.Candidates[1].Allocation = &v1beta1.CandidateAllocationStatus{CurrentReplicas: 1, DesiredReplicas: 1}

			// Completion clears drain intent before the member observation is refreshed.
			a.Allocation.DrainRequested = false
			spec, _, _ := buildSpec(source, ResolvedProbePolicy{}, ResolvedCapacityPolicy{}, nil, nil)
			require.Len(t, spec.Entries, 1)
			require.Equal(t, "member-b", spec.Entries[0].Cluster)
			require.Positive(t, spec.Entries[0].Weight)

			// A retained cluster can autoscale above a zero floor and must stay addressable.
			a.Allocation.CurrentHome = &v1beta1.PlacementHomePolicy{ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent}}}
			spec, _, _ = buildSpec(source, ResolvedProbePolicy{}, ResolvedCapacityPolicy{}, nil, nil)
			require.Len(t, spec.Entries, 2)
			require.Positive(t, spec.Entries[0].Weight)
		})
	}
}

// Single-cluster placement serves the committed cluster during a move.

func TestServingCandidates_SingleModeMoves_PublishOnlyCommittedClusters(t *testing.T) {
	for _, tt := range []struct {
		name   string
		winner string
		move   *v1beta1.PlacementSingleMoveStatus
		want   []string
	}{
		{name: "race candidates are not published"},
		{name: "selection without serving authority is held", move: &v1beta1.PlacementSingleMoveStatus{Selected: "member-b"}},
		{name: "bounded probes stay unpublished", winner: "member-a", move: &v1beta1.PlacementSingleMoveStatus{}, want: []string{"member-a"}},
		{name: "selected replacement can serve alongside winner", winner: "member-a", move: &v1beta1.PlacementSingleMoveStatus{Selected: "member-b"}, want: []string{"member-a", "member-b"}},
		{name: "committed handoff excludes original", winner: "member-b", move: &v1beta1.PlacementSingleMoveStatus{Selected: "member-b"}, want: []string{"member-b"}},
		{name: "cancelled selection excludes replacement", winner: "member-a", move: &v1beta1.PlacementSingleMoveStatus{Selected: "member-a"}, want: []string{"member-a"}},
		{name: "only retained cluster is published", winner: "member-b", want: []string{"member-b"}},
		{name: "absent winner does not publish loser", winner: "member-c"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := splitISVC([]string{"member-a", "member-b"}, []int32{3, 1}, []int32{3, 1})
			source.Spec.Placement.Mode = v1beta1.PlacementModeSingle
			source.Status.Placement.Cluster = "member-a"
			source.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: tt.winner, SingleMove: tt.move}
			var got []string
			for _, c := range servingCandidates(source) {
				got = append(got, c.Cluster)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestServingCandidates_SingleModeMinimumZero_RoutesOnlyTheChosenWithReplicas(t *testing.T) {
	for _, tt := range []struct {
		name     string
		winner   string
		admitted int32
		want     []string
	}{
		{name: "idle nominees have no route"},
		{name: "uncommitted admitted nominee has no route", admitted: 1},
		{name: "idle winner has no route", winner: "member-a"},
		{name: "autoscaled winner can serve above its zero floor", winner: "member-a", admitted: 2, want: []string{"member-a"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := splitISVC([]string{"member-a", "member-b"}, []int32{tt.admitted, tt.admitted}, []int32{tt.admitted, tt.admitted})
			source.Spec.Placement.Mode = v1beta1.PlacementModeSingle
			source.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: tt.winner}
			for i := range source.Status.Placement.Candidates {
				c := &source.Status.Placement.Candidates[i]
				c.Allocation = &v1beta1.CandidateAllocationStatus{CurrentHome: &v1beta1.PlacementHomePolicy{ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent}}}}
				if tt.admitted == 0 {
					c.Phase = v1beta1.CandidatePhaseAdmitting
				}
			}
			var got []string
			for _, c := range servingCandidates(source) {
				got = append(got, c.Cluster)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestServingCandidates_SingleMoveCancelled_OldSelectionServesUntilDrained(t *testing.T) {
	for _, tt := range []struct {
		name       string
		pending    bool
		allocation v1beta1.CandidateAllocationStatus
		want       []string
	}{
		{name: "selected cluster can still back the floor", allocation: v1beta1.CandidateAllocationStatus{CurrentReplicas: 1}, want: []string{"member-a", "member-b"}},
		{name: "allocator authorizes retiring selected cluster", allocation: v1beta1.CandidateAllocationStatus{CurrentReplicas: 1, DrainRequested: true}, want: []string{"member-a"}},
		{name: "unselected race probe never receives traffic", allocation: v1beta1.CandidateAllocationStatus{CurrentReplicas: 1, RaceCandidate: true}, want: []string{"member-a"}},
		{name: "missing selection cannot publish a retained copy", pending: true, allocation: v1beta1.CandidateAllocationStatus{CurrentReplicas: 1}, want: []string{"member-a"}},
		{name: "retired selection has no positive authority", want: []string{"member-a"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := splitISVC([]string{"member-a", "member-b"}, []int32{1, 1}, []int32{1, 1})
			source.Spec.Placement.Mode = v1beta1.PlacementModeSingle
			source.Status.Placement.Plan = &v1beta1.PlacementPlanStatus{Mode: v1beta1.PlacementModeSingle, Winner: "member-a", SingleMove: &v1beta1.PlacementSingleMoveStatus{Selected: "member-a"}}
			if tt.pending {
				source.Status.Placement.Plan.SingleMove.Selected = ""
			}
			source.Status.Placement.Candidates[1].Allocation = tt.allocation.DeepCopy()
			var got []string
			for _, c := range servingCandidates(source) {
				got = append(got, c.Cluster)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}
