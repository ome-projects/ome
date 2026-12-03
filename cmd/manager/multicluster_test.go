package main

import (
	"errors"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement"
	placementendpoint "sigs.k8s.io/ome/pkg/controller/v1beta1/placement/endpoint"
	placementrouting "sigs.k8s.io/ome/pkg/controller/v1beta1/placement/routing"
	workloadcluster "sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

type managerTestTrafficMapPublisher struct {
	placementendpoint.TrafficMapPublisher
}

func (*managerTestTrafficMapPublisher) Name() string { return "test-publisher" }

// mcWiringFromJSON exercises the production config path: it seeds the
// inferenceservice-config ConfigMap with the given "multicluster" block, loads
// it via controllerconfig.NewMultiClusterConfig (as cmd/manager does), and
// resolves the wiring. An empty mcJSON omits the block entirely.
func mcWiringFromJSON(t *testing.T, mcJSON string) mcWiring {
	t.Helper()
	data := map[string]string{}
	if mcJSON != "" {
		data[controllerconfig.MultiClusterConfigName] = mcJSON
	}
	clientset := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      constants.InferenceServiceConfigMapName,
			Namespace: constants.OMENamespace,
		},
		Data: data,
	})
	mc, err := controllerconfig.NewMultiClusterConfig(clientset)
	require.NoError(t, err)
	return resolveMCWiring(mc)
}

// TestResolveMCWiring_FullBlock_EveryFieldLandsOnItsWiringField asserts every ConfigMap field lands on the right
// wiring field — the mapping that would otherwise only exist (untested) in the
// cmd/manager wiring block, where a cross-wire would silently mis-tune the
// control plane.
func TestResolveMCWiring_FullBlock_EveryFieldLandsOnItsWiringField(t *testing.T) {
	w := mcWiringFromJSON(t, `{
		"workloadCluster": {
			"clientQPS": 50, "clientBurst": 100, "perCallTimeout": "15s", "cacheEnabled": true,
			"healthInterval": "30s", "connectionGrace": "90s", "eventsBatchPeriod": "200ms",
			"establishInitial": "2m", "establishMax": "20m", "reconnectRetryMax": "5m",
			"funnelResyncInterval": "250ms", "funnelBufferSize": 64
		},
		"placement": {
			"requeueInterval": "45s", "gcInterval": "10m", "maxConcurrentReconciles": 8,
			"fanoutTimeout": "20s", "winnerLostGrace": "2m", "statusBatchPeriod": "500ms",
			"observationGrace": "3m",
			"memberReadRetry": {"maxAttempts": 3, "initialBackoff": "200ms", "maxBackoff": "1s"},
			"statusSafetyRequeue": "7m", "dispatcherMode": "Incremental", "dispatcherStepSize": 4,
			"dispatcherRoundTimeout": "30s"
		},
		"endpoint": {
			"globalHostTemplate": "{{.Name}}.global", "globalGateway": "ome/gw",
			"routeNamespace": "ome-routes", "backendPort": 443,
			"gatewayBackend": {
				"rewriteHostname": true,
				"tls": {"enabled": true, "wellKnownCACertificates": "System"},
				"endpointSlices": {"enabled": true, "addressRefreshInterval": "1m"}
			}
		},
		"routing": {
			"enabled": true,
			"observer": {
				"maxConcurrentReconciles": 8,
				"maxConcurrentRequests": 16,
				"maxResponseBytes": 65536,
				"minPeriod": "1s",
				"maxSamples": 100
			},
			"probe": {
				"path": "/v1/models", "method": "GET",
				"acceptStatuses": [200], "gateStatuses": [503],
				"period": "10s", "timeout": "3s",
				"failureThreshold": 3, "successThreshold": 2,
				"allFailedPolicy": "Drain"
			},
			"capacity": {
				"mode": "Reported",
				"path": "/capacity", "method": "GET", "format": "Report",
				"samples": 20, "quorum": 3,
				"period": "5s", "timeout": "2s", "maxAge": "30s"
			},
			"publisher": {
				"name": "test-publisher",
				"resyncInterval": "2m",
				"options": {"key": "value"}
			}
		}
	}`)

	// WorkloadCluster transport.
	assert.Equal(t, float32(50), w.clientTuning.QPS)
	assert.Equal(t, 100, w.clientTuning.Burst)
	assert.Equal(t, 15*time.Second, w.clientTuning.PerCallTimeout)
	assert.True(t, w.cacheEnabled)
	assert.Equal(t, 30*time.Second, w.healthInterval)
	assert.Equal(t, 90*time.Second, w.connectionGrace)
	assert.Equal(t, 200*time.Millisecond, w.eventsBatchPeriod)
	assert.Equal(t, 2*time.Minute, w.reconnectBackoff.EstablishInitial)
	assert.Equal(t, 20*time.Minute, w.reconnectBackoff.EstablishMax)
	assert.Equal(t, 5*time.Minute, w.reconnectBackoff.RetryMax)
	assert.Equal(t, 250*time.Millisecond, w.funnelResyncInterval)
	assert.Equal(t, 64, w.funnelBufferSize)

	// Placement.
	assert.Equal(t, 45*time.Second, w.requeue)
	assert.Equal(t, 10*time.Minute, w.gcInterval)
	assert.Equal(t, 8, w.maxConcurrent)
	assert.Equal(t, 20*time.Second, w.placeTimeout)
	assert.Equal(t, 2*time.Minute, w.winnerLostGrace)
	assert.Equal(t, 3*time.Minute, w.observationGrace)
	assert.Equal(t, placement.MemberReadRetry{MaxAttempts: 3, InitialBackoff: 200 * time.Millisecond, MaxBackoff: time.Second}, w.memberReadRetry)
	assert.Equal(t, 500*time.Millisecond, w.statusBatchPeriod)
	assert.Equal(t, 7*time.Minute, w.statusSafetyRequeue) // cache on => configured backstop
	assert.Equal(t, placement.DispatcherMode("Incremental"), w.dispatcherMode)
	assert.Equal(t, 4, w.dispatcherStepSize)
	assert.Equal(t, 30*time.Second, w.dispatcherRoundTimeout)

	// Endpoint.
	assert.Equal(t, "{{.Name}}.global", w.endpoint.GlobalHostTemplate)
	assert.Equal(t, "ome/gw", w.endpoint.GlobalGateway)
	assert.Equal(t, "ome-routes", w.endpoint.RouteNamespace)
	assert.Equal(t, int32(443), w.endpoint.BackendPort)
	assert.True(t, w.endpoint.GatewayBackend.RewriteHostname)
	assert.True(t, w.endpoint.GatewayBackend.TLS.Enabled)
	assert.Equal(t, "System", w.endpoint.GatewayBackend.TLS.WellKnownCACertificates)
	assert.True(t, w.endpoint.GatewayBackend.EndpointSlices.Enabled)
	assert.Equal(t, time.Minute, w.endpoint.GatewayBackend.EndpointSlices.AddressRefreshInterval)

	// Routing.
	assert.True(t, w.routing.Enabled)
	assert.Equal(t, 8, w.routing.Observer.MaxConcurrentReconciles)
	assert.Equal(t, 16, w.routing.Observer.MaxConcurrentRequests)
	assert.Equal(t, int64(65536), w.routing.Observer.MaxResponseBytes)
	assert.Equal(t, time.Second, w.routing.Observer.MinPeriod)
	assert.Equal(t, 100, w.routing.Observer.MaxSamples)
	assert.Equal(t, placementrouting.AllFailedPolicyDrain, w.routing.Probe.AllFailedPolicy)
	assert.Equal(t, v1beta1.RoutingCapacityModeReported, w.routing.Capacity.Mode)
	assert.Equal(t, "/capacity", w.routing.Capacity.Path)
	assert.Equal(t, "GET", w.routing.Capacity.Method)
	assert.Equal(t, placementrouting.FormatReport, w.routing.Capacity.Format)
	assert.Equal(t, 20, w.routing.Capacity.Samples)
	assert.Equal(t, 3, w.routing.Capacity.Quorum)
	assert.Equal(t, 5*time.Second, w.routing.Capacity.Period)
	assert.Equal(t, 2*time.Second, w.routing.Capacity.Timeout)
	assert.Equal(t, 30*time.Second, w.routing.Capacity.MaxAge)
	assert.Equal(t, "test-publisher", w.routing.Publisher.Name)
	assert.Equal(t, 2*time.Minute, w.routing.Publisher.ResyncInterval)
	assert.Equal(t, map[string]string{"key": "value"}, w.routing.Publisher.Options)
	require.NoError(t, w.routing.Validate())
}

// TestResolveMCWiring_StatusSafetyRequeue_ConfiguredWithCacheElsePollCadence pins the one non-trivial bit of
// logic in the mapping: the status-convergence backstop is the configured
// statusSafetyRequeue when the cache/funnel is on (events drive freshness), but
// folds to the poll cadence (requeueInterval) when it's off (no event source).
func TestResolveMCWiring_StatusSafetyRequeue_ConfiguredWithCacheElsePollCadence(t *testing.T) {
	off := mcWiringFromJSON(t, `{"placement": {"requeueInterval": "30s", "statusSafetyRequeue": "10m"}}`)
	assert.False(t, off.cacheEnabled)
	assert.Equal(t, 30*time.Second, off.statusSafetyRequeue, "cache off => backstop is the poll cadence")

	on := mcWiringFromJSON(t, `{
		"workloadCluster": {"cacheEnabled": true},
		"placement": {"requeueInterval": "30s", "statusSafetyRequeue": "10m"}
	}`)
	assert.True(t, on.cacheEnabled)
	assert.Equal(t, 10*time.Minute, on.statusSafetyRequeue, "cache on => backstop is the configured statusSafetyRequeue")
}

// TestResolveMCWiring_AbsentBlock_AllZeroWiring confirms an omitted "multicluster" block
// yields an all-zero wiring, so every consuming option applies its own
// in-package default (no magic literals in cmd/manager).
func TestResolveMCWiring_AbsentBlock_AllZeroWiring(t *testing.T) {
	w := mcWiringFromJSON(t, "")

	assert.Equal(t, float32(0), w.clientTuning.QPS)
	assert.Equal(t, 0, w.clientTuning.Burst)
	assert.Equal(t, time.Duration(0), w.clientTuning.PerCallTimeout)
	assert.False(t, w.cacheEnabled)
	assert.Equal(t, time.Duration(0), w.healthInterval)
	assert.Equal(t, time.Duration(0), w.connectionGrace)
	assert.Equal(t, workloadcluster.ReconnectBackoffConfig{}, w.reconnectBackoff)
	assert.Equal(t, time.Duration(0), w.requeue)
	assert.Equal(t, time.Duration(0), w.gcInterval)
	assert.Equal(t, time.Duration(0), w.statusSafetyRequeue)
	assert.Equal(t, 0, w.maxConcurrent)
	assert.Equal(t, time.Duration(0), w.observationGrace)
	assert.Equal(t, placement.MemberReadRetry{}, w.memberReadRetry)
	assert.Equal(t, 0, w.funnelBufferSize)
	assert.Equal(t, placement.DispatcherMode(""), w.dispatcherMode)
	assert.Equal(t, placementendpoint.Config{}, w.endpoint)
	assert.Equal(t, placementrouting.Config{}, w.routing)
}

// TestNewMultiClusterConfig_MissingConfigMap_LoadErrors confirms the loader (and thus
// cmd/manager startup) fails fast when the ConfigMap is absent, rather than
// silently running with an empty config.
func TestNewMultiClusterConfig_MissingConfigMap_LoadErrors(t *testing.T) {
	_, err := controllerconfig.NewMultiClusterConfig(fake.NewSimpleClientset())
	assert.Error(t, err)
}

// The operator-configured LocalQueue must reach the placement reconciler; if it
// stops being mapped, deriveds carry no queue label and Kueue never admits them
// on a fleet that gates admission on a LocalQueue.
func TestResolveMCWiring_LocalQueue_ReachesTheWiringAbsentStaysEmpty(t *testing.T) {
	w := mcWiringFromJSON(t, `{"placement":{"localQueue":"gpu-queue"}}`)
	assert.Equal(t, "gpu-queue", w.localQueue)

	assert.Empty(t, mcWiringFromJSON(t, `{"placement":{}}`).localQueue,
		"absent knob stays empty so the per-ISVC annotation is the only queue source")
}

// The dispatcher falls back to AllAtOnce for anything it does not recognize, so
// a mis-cased mode would silently select a different fan-out breadth than the
// operator asked for. Startup must reject it instead.
func TestValidateDispatcherMode_KnownOrEmpty_AcceptedMisCasedRejected(t *testing.T) {
	for _, ok := range []placement.DispatcherMode{"", placement.DispatcherModeAllAtOnce, placement.DispatcherModeIncremental} {
		assert.NoError(t, validateDispatcherMode(ok), "mode %q must be accepted", ok)
	}
	for _, bad := range []placement.DispatcherMode{"incremental", "allatonce", "Bogus"} {
		err := validateDispatcherMode(bad)
		require.Error(t, err, "mode %q must be rejected", bad)
		assert.Contains(t, err.Error(), "dispatcherMode")
	}
}

func TestResolveTrafficMapPublisherMode_NameAndEnabled_ActiveOrLegacyFlags(t *testing.T) {
	tests := []struct {
		name     string
		routing  placementrouting.Config
		expected trafficMapPublisherMode
	}{
		{
			name:    "built-in active",
			routing: placementrouting.Config{Enabled: true},
			expected: trafficMapPublisherMode{
				useBuiltInGateway: true,
				trafficMapActive:  true,
			},
		},
		{
			name:    "built-in inactive keeps legacy endpoint publication",
			routing: placementrouting.Config{},
			expected: trafficMapPublisherMode{
				useBuiltInGateway: true,
				useLegacyGateway:  true,
			},
		},
		{
			name: "explicit built-in active",
			routing: placementrouting.Config{
				Enabled: true,
				Publisher: placementrouting.PublisherConfig{
					Name: placementendpoint.GatewayAPITrafficMapPublisherName,
				},
			},
			expected: trafficMapPublisherMode{
				useBuiltInGateway: true,
				trafficMapActive:  true,
			},
		},
		{
			name: "explicit built-in inactive keeps legacy endpoint publication",
			routing: placementrouting.Config{
				Publisher: placementrouting.PublisherConfig{
					Name: placementendpoint.GatewayAPITrafficMapPublisherName,
				},
			},
			expected: trafficMapPublisherMode{
				useBuiltInGateway: true,
				useLegacyGateway:  true,
			},
		},
		{
			name: "custom active",
			routing: placementrouting.Config{
				Enabled:   true,
				Publisher: placementrouting.PublisherConfig{Name: "custom"},
			},
			expected: trafficMapPublisherMode{trafficMapActive: true},
		},
		{
			name: "custom inactive has cleanup only",
			routing: placementrouting.Config{
				Publisher: placementrouting.PublisherConfig{Name: "custom"},
			},
			expected: trafficMapPublisherMode{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, resolveTrafficMapPublisherMode(tt.routing))
		})
	}
}

func TestGatewayTrafficMapResyncInterval_SlicesOnOrOff_EarlierActiveCadenceWins(t *testing.T) {
	tests := []struct {
		name            string
		publisherResync time.Duration
		endpointSlices  placementendpoint.GatewayBackendEndpointSliceConfig
		expected        time.Duration
	}{
		{
			name:            "EndpointSlices disabled",
			publisherResync: 2 * time.Minute,
			endpointSlices: placementendpoint.GatewayBackendEndpointSliceConfig{
				AddressRefreshInterval: time.Minute,
			},
			expected: 2 * time.Minute,
		},
		{
			name:            "address refresh is earlier",
			publisherResync: 2 * time.Minute,
			endpointSlices: placementendpoint.GatewayBackendEndpointSliceConfig{
				Enabled:                true,
				AddressRefreshInterval: time.Minute,
			},
			expected: time.Minute,
		},
		{
			name:            "publisher resync is earlier",
			publisherResync: 30 * time.Second,
			endpointSlices: placementendpoint.GatewayBackendEndpointSliceConfig{
				Enabled:                true,
				AddressRefreshInterval: time.Minute,
			},
			expected: 30 * time.Second,
		},
		{
			name: "configured address refresh is the only positive cadence",
			endpointSlices: placementendpoint.GatewayBackendEndpointSliceConfig{
				Enabled:                true,
				AddressRefreshInterval: time.Minute,
			},
			expected: time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := placementendpoint.Config{
				GatewayBackend: placementendpoint.GatewayBackendConfig{EndpointSlices: tt.endpointSlices},
			}
			assert.Equal(t, tt.expected, gatewayTrafficMapResyncInterval(tt.publisherResync, cfg))
		})
	}
}

func TestNewGatewayTrafficMapPublisher_GlobalOptions_RejectedOtherwiseBuilt(t *testing.T) {
	kubeClient := fakeclient.New(t)
	apiReader := fakeclient.New(t)
	endpointConfig := placementendpoint.Config{
		GatewayBackend: placementendpoint.GatewayBackendConfig{
			EndpointSlices: placementendpoint.GatewayBackendEndpointSliceConfig{
				Enabled:                true,
				AddressRefreshInterval: time.Minute,
			},
		},
	}
	publisherConfig := placementrouting.PublisherConfig{
		Name:           placementendpoint.GatewayAPITrafficMapPublisherName,
		ResyncInterval: 2 * time.Minute,
	}

	got, err := newGatewayTrafficMapPublisher(
		kubeClient,
		apiReader,
		publisherConfig,
		endpointConfig,
	)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, placementendpoint.GatewayAPITrafficMapPublisherName, got.Publisher.Name())
	assert.Empty(t, got.GlobalOptions)
	assert.Equal(t, time.Minute, got.ResyncInterval)

	publisherConfig.Options = map[string]string{"unsupported": "value"}
	_, err = newGatewayTrafficMapPublisher(
		kubeClient,
		apiReader,
		publisherConfig,
		endpointConfig,
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not accept global options")
}

func TestNewTrafficMapPublisherReconciler_ActiveOrNot_RequeueOnlyWhileActive(t *testing.T) {
	kubeClient := fakeclient.New(t)
	apiReader := fakeclient.New(t)
	publisher := &managerTestTrafficMapPublisher{}
	globalOptions := map[string]string{"safeOption": "value"}
	selected := &placementrouting.TrafficMapPublisher{
		Publisher:      publisher,
		GlobalOptions:  globalOptions,
		ResyncInterval: 2 * time.Minute,
	}

	got := newTrafficMapPublisherReconciler(kubeClient, apiReader, selected, true, true)

	assert.Same(t, kubeClient, got.Client)
	assert.Same(t, apiReader, got.APIReader)
	assert.Same(t, publisher, got.Publisher)
	assert.Equal(t, globalOptions, got.GlobalOptions)
	assert.Equal(t, 2*time.Minute, got.RequeueAfter)
	assert.True(t, got.Active)
	assert.True(t, got.LeaderElectionEnabled)

	inactive := newTrafficMapPublisherReconciler(kubeClient, apiReader, selected, false, true)
	assert.Zero(t, inactive.RequeueAfter)
	assert.False(t, inactive.Active)
	assert.True(t, inactive.LeaderElectionEnabled)
}

func TestRunMultiClusterSteps_StopsAtTheFirstStepThatFails(t *testing.T) {
	var ran []string
	step := func(name string, err error) multiClusterStep {
		return func() error {
			ran = append(ran, name)
			return err
		}
	}
	run := func(steps ...multiClusterStep) (string, error) {
		ran = nil
		err := runMultiClusterSteps(steps)
		return strings.Join(ran, ","), err
	}

	order, err := run(step("first", nil), step("second", nil))
	require.NoError(t, err, "every step passed")
	assert.Equal(t, "first,second", order)

	failure := errors.New("create WorkloadCluster controller: refused")
	order, err = run(step("first", nil), step("fails", failure), step("never", nil))
	assert.Same(t, failure, err, "the first failure is returned as is")
	assert.Equal(t, "first,fails", order, "the steps after the failure do not run")

	order, err = run()
	require.NoError(t, err)
	assert.Empty(t, order)
}

// stepNames reads the method name of every step, so a test can state the
// order of the wiring without running it.
func stepNames(steps []multiClusterStep) []string {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		full := runtime.FuncForPC(reflect.ValueOf(step).Pointer()).Name()
		name := full[strings.LastIndex(full, ".")+1:]
		names = append(names, strings.TrimSuffix(name, "-fm"))
	}
	return names
}

// Every manager that enables multi-cluster reads the configuration and runs
// the WorkloadCluster transport, in that order. The control plane then adds
// the placement controller and its GC, the TrafficMap and endpoint
// publishers and the routing controller, after the transport they read
// member clusters through.
func TestMultiClusterSteps_TheControlPlaneAddsItsControllersAfterTheTransport(t *testing.T) {
	transport := []string{
		"loadConfiguration",
		"validateResolvedWiring",
		"addClusterManager",
		"setupWorkloadClusterController",
	}
	controlPlane := []string{
		"selectTrafficMapPublisher",
		"setupPlacementController",
		"addPlacementGC",
		"setupTrafficMapPublisherController",
		"setupPlacementEndpointController",
		"buildRoutingObservers",
		"setupPlacementRoutingController",
	}

	member := &multiClusterSetup{isControlPlane: false}
	assert.Equal(t, transport, stepNames(member.steps()))

	plane := &multiClusterSetup{isControlPlane: true}
	assert.Equal(t, append(append([]string{}, transport...), controlPlane...), stepNames(plane.steps()))
}

// A missing or malformed multicluster block stops the set-up before any step
// touches the manager: the manager here is nil, so a step that reached it
// would panic.
func TestSetupMultiCluster_AMalformedBlockStopsItBeforeTheManagerIsTouched(t *testing.T) {
	configMap := func(mcJSON string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
			Data:       map[string]string{controllerconfig.MultiClusterConfigName: mcJSON},
		}
	}
	for _, role := range []bool{false, true} {
		err := setupMultiCluster(nil, fake.NewSimpleClientset(), Options{}, role, irstatus.Decoder{})
		require.ErrorContains(t, err, "load multi-cluster configuration", "no ConfigMap, control plane %v", role)

		err = setupMultiCluster(nil, fake.NewSimpleClientset(configMap(`{"placement":{"requeueInterval":"soon"}}`)), Options{}, role, irstatus.Decoder{})
		require.ErrorContains(t, err, "invalid multi-cluster configuration", "a malformed duration, control plane %v", role)

		err = setupMultiCluster(nil, fake.NewSimpleClientset(configMap(`{"placement":{"dispatcherMode":"incremental"}}`)), Options{}, role, irstatus.Decoder{})
		require.ErrorContains(t, err, "dispatcherMode", "a mis-cased dispatcher mode, control plane %v", role)

		err = setupMultiCluster(nil, fake.NewSimpleClientset(configMap(`{"routing":{"publisher":{"resyncInterval":"-1s"}}}`)), Options{}, role, irstatus.Decoder{})
		require.ErrorContains(t, err, "invalid multi-cluster configuration: ", "a negative publisher resync, control plane %v", role)
		assert.ErrorContains(t, err, "resyncInterval")
	}
	err := setupMultiCluster(nil, fake.NewSimpleClientset(configMap(`{}`)), Options{}, true, irstatus.Decoder{})
	require.ErrorContains(t, err, "placement.memberOperatorNamespace is required on the control plane", "a control plane without the member namespace")
}

// Placement uses the configured capacity settings.

func TestResolveMCWiring_PlacementCapacity_BlockLandsOnTheWiring(t *testing.T) {
	for _, tt := range []struct {
		name, config  string
		want          *placement.CapacityConfig
		wantNamespace string
	}{
		{name: "absent"},
		{name: "runtime resolution only", config: `{"placement":{"memberOperatorNamespace":"operator-system"}}`, wantNamespace: "operator-system"},
		{name: "explicit", config: `{"placement":{"memberOperatorNamespace":"operator-system","capacity":{"rootName":"capacity-root","maxAge":"5m","stabilityWindow":"1m","refreshInterval":"10s"}}}`, want: &placement.CapacityConfig{RootName: "capacity-root", MaxAge: 5 * time.Minute, StabilityWindow: time.Minute, RefreshInterval: 10 * time.Second}, wantNamespace: "operator-system"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := mcWiringFromJSON(t, tt.config)
			if diff := cmp.Diff(tt.wantNamespace, got.memberOperatorNamespace); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.want, got.capacity); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}
