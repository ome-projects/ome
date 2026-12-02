package routing

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Capacity tests share reports and poller fixtures.

const testCapacityMaxResponseBytes int64 = 1 << 20

var (
	capacityTestMap = types.NamespacedName{Name: "model-service", Namespace: "team-a"}
	capacityTestNow = time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC)
)

func testCapacityConfig() CapacityConfig {
	return CapacityConfig{
		Path:    "/capacity",
		Method:  http.MethodGet,
		Format:  FormatReport,
		Period:  time.Second,
		Timeout: 500 * time.Millisecond,
		Samples: 10,
		Quorum:  2,
		MaxAge:  30 * time.Second,
	}
}

// singleSampleConfig applies each reading immediately (window of one, quorum of
// one), isolating tests that are about plumbing rather than aggregation.
func singleSampleConfig() CapacityConfig {
	c := testCapacityConfig()
	c.Samples, c.Quorum = 1, 1
	return c
}

func testCapacityPolicy(t *testing.T, config CapacityConfig) ResolvedCapacityPolicy {
	t.Helper()
	digest, err := capacityPolicyDigest(config)
	if err != nil {
		t.Fatalf("capacityPolicyDigest() error = %v", err)
	}
	return ResolvedCapacityPolicy{Enabled: true, Capacity: config, PolicyDigest: digest}
}

func newTestPoller(t *testing.T) *CapacityPoller {
	t.Helper()
	executor, _, _ := startTestObserverExecutor(t, 2, 2)
	return newTestPollerWithRuntime(
		t,
		executor,
		NewObserverClient(),
		clocktesting.NewFakeClock(capacityTestNow),
		testCapacityMaxResponseBytes,
	)
}

func newTestPollerWithRuntime(
	t *testing.T,
	executor *ObserverExecutor,
	client *http.Client,
	clk clock.Clock,
	maxResponseBytes int64,
) *CapacityPoller {
	t.Helper()
	poller, err := NewCapacityPoller(executor, client, clk, maxResponseBytes)
	if err != nil {
		t.Fatalf("NewCapacityPoller() error = %v", err)
	}
	return poller
}

// Routing tests share placement sources, traffic maps and reconciliation helpers.

// splitISVC builds a Placed, Split-mode ISVC with the given per-cluster admitted
// and ready replica counts. clusters, admitted, and ready are index-aligned.
func splitISVC(clusters []string, admitted, ready []int32) *v1beta1.InferenceService {
	cands := make([]v1beta1.CandidatePlacement, len(clusters))
	for i, c := range clusters {
		cands[i] = v1beta1.CandidatePlacement{
			Cluster:          c,
			Phase:            v1beta1.CandidatePhaseAdmitted,
			Endpoint:         apis.HTTPS(c + ".example"),
			AdmittedReplicas: admitted[i],
			ReadyReplicas:    ready[i],
		}
	}
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: testName, Namespace: testNS, UID: "uid-1", Generation: 7},
		Spec: v1beta1.InferenceServiceSpec{
			Placement: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity,
				Mode: v1beta1.PlacementModeSplit,
			},
		},
		Status: v1beta1.InferenceServiceStatus{
			Placement: &v1beta1.PlacementStatus{
				Phase:      v1beta1.PlacementPhasePlaced,
				Candidates: cands,
			},
		},
	}
}

func controllerTestConfig() Config {
	return Config{
		Enabled:  true,
		Observer: validObserverConfig(),
	}
}

// newRoutingClient is the fake client every routing test reconciles against:
// the ome.io and core schemes, the status subresources the controller writes,
// the row's objects, and the behaviours a row asks of the client.
func newRoutingClient(t *testing.T, objs []client.Object, opts ...fakeclient.Option) client.WithWatch {
	t.Helper()
	all := append([]fakeclient.Option{
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.TrafficMap{}),
		fakeclient.WithObjects(objs...),
	}, opts...)
	return fakeclient.New(t, all...)
}

func newReconciler(t *testing.T, cfg Config, objs ...client.Object) (*Reconciler, client.WithWatch) {
	t.Helper()
	c := newRoutingClient(t, objs)
	return &Reconciler{Client: c, APIReader: c, Log: log.Log, Config: cfg}, c
}

func reconcile(t *testing.T, r *Reconciler) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: testName, Namespace: testNS},
	})
	require.NoError(t, err)
	return result
}

func controllerCapacitySpec(config CapacityConfig) *v1beta1.RoutingCapacitySpec {
	return &v1beta1.RoutingCapacitySpec{
		Mode:    config.Mode,
		Path:    config.Path,
		Method:  config.Method,
		Format:  string(config.Format),
		Options: config.Options,
		Period:  &metav1.Duration{Duration: config.Period},
		Timeout: &metav1.Duration{Duration: config.Timeout},
		Samples: int32(config.Samples),
		Quorum:  int32(config.Quorum),
		MaxAge:  &metav1.Duration{Duration: config.MaxAge},
	}
}

func getTrafficMap(t *testing.T, c client.Client) (*v1beta1.TrafficMap, bool) {
	t.Helper()
	tm := &v1beta1.TrafficMap{}
	err := c.Get(context.Background(), types.NamespacedName{Name: testName, Namespace: testNS}, tm)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	require.NoError(t, err)
	return tm, true
}

const (
	testName = "svc"
	testNS   = "prod"
)

// Observer limits bound probe and capacity requests.

func validObserverConfig() ObserverConfig {
	return ObserverConfig{
		MaxConcurrentReconciles: 8,
		MaxConcurrentRequests:   16,
		MaxResponseBytes:        64 * 1024,
		MinPeriod:               time.Second,
		MaxSamples:              100,
	}
}

// Routing tests share the observer and its request fixtures.

const observerTestTimeout = 5 * time.Second

func startTestObserverExecutor(t *testing.T, workers, queueCapacity int) (*ObserverExecutor, context.CancelFunc, <-chan error) {
	t.Helper()
	executor, err := NewObserverExecutor(workers, queueCapacity)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- executor.Start(ctx)
	}()

	// Only a worker finishes a task, and Start creates the workers after it has
	// moved the executor to running, so a probe handed straight to the queue
	// comes back only from a running executor.
	probe := &observerTask{
		ctx:     ctx,
		timeout: observerTestTimeout,
		run:     func(context.Context) error { return nil },
		done:    make(chan struct{}),
	}
	deadline := time.NewTimer(observerTestTimeout)
	defer deadline.Stop()
	select {
	case executor.queue <- probe:
	case err := <-done:
		t.Fatalf("ObserverExecutor.Start() returned before startup: %v", err)
	case <-deadline.C:
		t.Fatal("ObserverExecutor.Start() did not take a queued task")
	}
	select {
	case <-probe.done:
		if probe.err != nil {
			t.Fatalf("startup probe error = %v", probe.err)
		}
	case err := <-done:
		t.Fatalf("ObserverExecutor.Start() returned before startup: %v", err)
	case <-deadline.C:
		t.Fatal("ObserverExecutor.Start() did not enter running state")
	}

	t.Cleanup(func() {
		cancel()
		executor.mu.Lock()
		stopped := executor.state == observerExecutorStopped
		executor.mu.Unlock()
		if stopped {
			return
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ObserverExecutor.Start() error = %v", err)
			}
		case <-time.After(observerTestTimeout):
			t.Error("ObserverExecutor.Start() did not shut down")
		}
	})
	return executor, cancel, done
}

func waitFuture(t *testing.T, future *ObserverFuture) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), observerTestTimeout)
	defer cancel()
	return future.Wait(ctx)
}

// Routing tests share probe observations.

const testProbeResponseBytes int64 = 64

var (
	testMap      = types.NamespacedName{Name: "model-service", Namespace: "team-a"}
	testOwnerUID = types.UID("isvc-uid")
	testProbeNow = time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC)
)

// testProbeConfig is fully specified because enabled probes have no implicit
// behavioral defaults.
func testProbeConfig() ProbeConfig {
	return ProbeConfig{
		Path:             "/healthz/deep",
		Method:           http.MethodGet,
		AcceptStatuses:   []int{200},
		GateStatuses:     []int{500, 502, 503},
		Period:           time.Second,
		Timeout:          500 * time.Millisecond,
		FailureThreshold: 3,
		SuccessThreshold: 2,
		AllFailedPolicy:  AllFailedPolicyPreserveTraffic,
	}
}

func testProbePolicy(t *testing.T, config ProbeConfig) ResolvedProbePolicy {
	t.Helper()
	digest, err := probePolicyDigest(config)
	if err != nil {
		t.Fatalf("probePolicyDigest() error = %v", err)
	}
	return ResolvedProbePolicy{Enabled: true, Probe: config, PolicyDigest: digest}
}

func newTestProber(
	t *testing.T,
	client *http.Client,
	clk *clocktesting.FakeClock,
	workers int,
	queueCapacity int,
	maxResponseBytes int64,
) *Prober {
	t.Helper()
	executor, _, _ := startTestObserverExecutor(t, workers, queueCapacity)
	prober, err := NewProber(executor, client, clk, maxResponseBytes)
	if err != nil {
		t.Fatalf("NewProber() error = %v", err)
	}
	return prober
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func mustAPISURL(t *testing.T, raw string) *apis.URL {
	t.Helper()
	parsed, err := apis.ParseURL(raw)
	if err != nil {
		t.Fatalf("ParseURL(%q) error = %v", raw, err)
	}
	return parsed
}

// Capacity reports determine routing weights while the reports are fresh.

func reportedCapacityPolicy(t *testing.T) ResolvedCapacityPolicy {
	t.Helper()
	cfg := singleSampleConfig()
	cfg.Mode = v1beta1.RoutingCapacityModeReported
	return testCapacityPolicy(t, cfg)
}

// Routing fixtures use pointers for optional values.

// ptr is a small helper for the optional observed inputs, whose nil/set
// distinction is the point of the tests below.
func ptr[T any](v T) *T { return &v }
