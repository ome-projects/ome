package routing

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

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

func testProbeTarget(rawURL, digest string) Target {
	return Target{
		OwnerUID:     testOwnerUID,
		Map:          testMap,
		Cluster:      "cluster-a",
		URL:          rawURL,
		PolicyDigest: digest,
	}
}

func testProbeRequest(policy ResolvedProbePolicy, target Target) ProbeReconcileRequest {
	return ProbeReconcileRequest{
		OwnerUID: testOwnerUID,
		Map:      testMap,
		Policy:   policy,
		Targets:  []Target{target},
	}
}

func TestProbeConfig_ClassifyStatus(t *testing.T) {
	config := testProbeConfig()
	tests := []struct {
		name string
		code int
		want ProbeOutcome
	}{
		{name: "accepted status passes", code: 200, want: ProbeOutcomePass},
		{name: "listed 5xx gates", code: 503, want: ProbeOutcomeFail},
		{name: "overload is inconclusive", code: 429, want: ProbeOutcomeInconclusive},
		{name: "unauthorized is inconclusive", code: 401, want: ProbeOutcomeInconclusive},
		{name: "forbidden is inconclusive", code: 403, want: ProbeOutcomeInconclusive},
		{name: "unlisted status is inconclusive", code: 302, want: ProbeOutcomeInconclusive},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := config.ClassifyStatus(tt.code); got != tt.want {
				t.Fatalf("ClassifyStatus(%d) = %v, want %v", tt.code, got, tt.want)
			}
		})
	}
}

func TestProbePolicyDigest_TestConfig_MatchesTheRecordedValue(t *testing.T) {
	policy := testProbePolicy(t, testProbeConfig())
	const want = "sha256:0727917987fccf0698041a81bab6747de022a8646a172535143fc83540b7b210"
	if policy.PolicyDigest != want {
		t.Fatalf("PolicyDigest = %q, want %q", policy.PolicyDigest, want)
	}
}

func TestNewProber_NilDependencyOrNonPositiveBound_ReturnsError(t *testing.T) {
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	client := NewObserverClient()
	clk := clocktesting.NewFakeClock(testProbeNow)

	tests := []struct {
		name     string
		executor *ObserverExecutor
		client   *http.Client
		clock    clock.Clock
		bound    int64
	}{
		{name: "nil executor", client: client, clock: clk, bound: 1},
		{name: "nil client", executor: executor, clock: clk, bound: 1},
		{name: "nil clock", executor: executor, client: client, bound: 1},
		{name: "zero response bound", executor: executor, client: client, clock: clk},
		{name: "negative response bound", executor: executor, client: client, clock: clk, bound: -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewProber(tt.executor, tt.client, tt.clock, tt.bound); err == nil {
				t.Fatal("NewProber() error = nil")
			}
		})
	}
}

func TestCanonicalEndpoint_ValidAndInvalidURLs_NormalizesOrRejects(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "normalizes authority and root", raw: "HTTPS://SERVICE.EXAMPLE.COM/", want: "https://service.example.com"},
		{name: "cleans path", raw: "https://service.example.com/team/../model/", want: "https://service.example.com/model"},
		{name: "retains query", raw: "https://service.example.com/model/?token=a", want: "https://service.example.com/model?token=a"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CanonicalEndpoint(tt.raw)
			if err != nil {
				t.Fatalf("CanonicalEndpoint() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("CanonicalEndpoint(%q) = %q, want %q", tt.raw, got, tt.want)
			}
		})
	}
	for _, raw := range []string{"", "/relative", "://broken", "ftp://service.example.com"} {
		if _, err := CanonicalEndpoint(raw); err == nil {
			t.Fatalf("CanonicalEndpoint(%q) error = nil", raw)
		}
	}
}

func TestProberReconcile_CalledEarlyLateOrOverdue_ProbesOnlyWhenDue(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
	policy := testProbePolicy(t, testProbeConfig())
	target := testProbeTarget(server.URL, policy.PolicyDigest)
	request := testProbeRequest(policy, target)

	delay, err := prober.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if delay != policy.Probe.Period {
		t.Fatalf("first delay = %s, want %s", delay, policy.Probe.Period)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("requests after first reconcile = %d, want 1", got)
	}

	delay, err = prober.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("early Reconcile() error = %v", err)
	}
	if delay != policy.Probe.Period {
		t.Fatalf("early delay = %s, want %s", delay, policy.Probe.Period)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("requests before deadline = %d, want 1", got)
	}

	clk.Step(policy.Probe.Period - time.Millisecond)
	delay, err = prober.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("near-deadline Reconcile() error = %v", err)
	}
	if delay != time.Millisecond {
		t.Fatalf("near-deadline delay = %s, want %s", delay, time.Millisecond)
	}

	clk.Step(time.Millisecond)
	delay, err = prober.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("due Reconcile() error = %v", err)
	}
	if delay != policy.Probe.Period {
		t.Fatalf("due delay = %s, want %s", delay, policy.Probe.Period)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests after deadline = %d, want 2", got)
	}

	clk.Step(5 * policy.Probe.Period / 2)
	delay, err = prober.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("overdue Reconcile() error = %v", err)
	}
	if delay != policy.Probe.Period/2 {
		t.Fatalf("overdue delay = %s, want next absolute boundary in %s", delay, policy.Probe.Period/2)
	}
	if got := requests.Load(); got != 3 {
		t.Fatalf("requests after overdue reconcile = %d, want 3", got)
	}
	provenance := prober.Provenance(target)
	if provenance == nil || provenance.PolicyDigest != policy.PolicyDigest ||
		provenance.LastProbeTime == nil || !provenance.LastProbeTime.Time.Equal(clk.Now()) {
		t.Fatalf("provenance after overdue reconcile = %+v", provenance)
	}
}

func TestProberReconcile_InconclusiveBetweenPasses_KeepsGateUntilTwoSuccesses(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusServiceUnavailable)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()

	config := testProbeConfig()
	config.FailureThreshold = 2
	config.SuccessThreshold = 2
	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
	policy := testProbePolicy(t, config)
	target := testProbeTarget(server.URL, policy.PolicyDigest)
	request := testProbeRequest(policy, target)

	reconcileAtNextPeriod := func() {
		t.Helper()
		if _, err := prober.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		clk.Step(config.Period)
	}

	reconcileAtNextPeriod()
	if reachable := prober.Reachable(target); reachable == nil || !*reachable {
		t.Fatalf("Reachable() after one failure = %v, want true", reachable)
	}
	reconcileAtNextPeriod()
	if reachable := prober.Reachable(target); reachable == nil || *reachable {
		t.Fatalf("Reachable() at failure threshold = %v, want false", reachable)
	}

	status.Store(http.StatusTooManyRequests)
	reconcileAtNextPeriod()
	provenance := prober.Provenance(target)
	if provenance == nil || provenance.Result != v1beta1.ProbeResultUnknown || !provenance.Gated || provenance.ConsecutiveFailures != 2 {
		t.Fatalf("provenance after inconclusive result = %+v", provenance)
	}
	if reachable := prober.Reachable(target); reachable == nil || *reachable {
		t.Fatalf("Reachable() after inconclusive result = %v, want preserved false gate", reachable)
	}

	status.Store(http.StatusOK)
	reconcileAtNextPeriod()
	if reachable := prober.Reachable(target); reachable == nil || *reachable {
		t.Fatalf("Reachable() after first recovery pass = %v, want false", reachable)
	}
	status.Store(http.StatusTooManyRequests)
	reconcileAtNextPeriod()
	status.Store(http.StatusOK)
	reconcileAtNextPeriod()
	if reachable := prober.Reachable(target); reachable == nil || !*reachable {
		t.Fatalf("Reachable() after second recovery pass = %v, want true", reachable)
	}

	provenance = prober.Provenance(target)
	if provenance == nil || provenance.PolicyDigest != policy.PolicyDigest || provenance.Gated || provenance.Result != v1beta1.ProbeResultPassing {
		t.Fatalf("final provenance = %+v", provenance)
	}
}

func TestProberReconcile_TwoServicesWithOwnPolicies_KeepsStateAndPeriodsApart(t *testing.T) {
	const (
		pathA        = "/models/a/ready"
		changedPathA = "/models/a/live"
		pathB        = "/models/b/health"
	)
	var (
		requestsMu sync.Mutex
		requests   = map[string]int{}
	)
	client := &http.Client{Transport: roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		requestsMu.Lock()
		requests[request.URL.Path]++
		requestsMu.Unlock()
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Body:       io.NopCloser(strings.NewReader("unavailable")),
			Header:     make(http.Header),
		}, nil
	})}
	requestCount := func(path string) int {
		t.Helper()
		requestsMu.Lock()
		defer requestsMu.Unlock()
		return requests[path]
	}

	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, client, clk, 1, 1, testProbeResponseBytes)

	// Service A probes every second and gates after one failure; service B
	// probes every four seconds and gates after three.
	configA := testProbeConfig()
	configA.Path = "/ready"
	configA.Period = time.Second
	configA.FailureThreshold = 1
	policyA := testProbePolicy(t, configA)
	mapA := types.NamespacedName{Namespace: "team-a", Name: "service-a"}
	targetA := Target{
		OwnerUID:     types.UID("service-a-uid"),
		Map:          mapA,
		Cluster:      "cluster-a",
		URL:          "https://gateway.example.com/models/a",
		PolicyDigest: policyA.PolicyDigest,
	}
	requestA := ProbeReconcileRequest{
		OwnerUID: targetA.OwnerUID,
		Map:      mapA,
		Policy:   policyA,
		Targets:  []Target{targetA},
	}

	configB := testProbeConfig()
	configB.Path = "/health"
	configB.Period = 4 * time.Second
	configB.FailureThreshold = 3
	policyB := testProbePolicy(t, configB)
	mapB := types.NamespacedName{Namespace: "team-b", Name: "service-b"}
	targetB := Target{
		OwnerUID:     types.UID("service-b-uid"),
		Map:          mapB,
		Cluster:      "cluster-a",
		URL:          "https://gateway.example.com/models/b",
		PolicyDigest: policyB.PolicyDigest,
	}
	requestB := ProbeReconcileRequest{
		OwnerUID: targetB.OwnerUID,
		Map:      mapB,
		Policy:   policyB,
		Targets:  []Target{targetB},
	}

	// Service A's policy then changes: another path, a two-second period and
	// a threshold of two failures.
	changedConfigA := configA
	changedConfigA.Path = "/live"
	changedConfigA.Period = 2 * time.Second
	changedConfigA.FailureThreshold = 2
	changedPolicyA := testProbePolicy(t, changedConfigA)
	changedTargetA := targetA
	changedTargetA.PolicyDigest = changedPolicyA.PolicyDigest
	changedRequestA := requestA
	changedRequestA.Policy = changedPolicyA
	changedRequestA.Targets = []Target{changedTargetA}

	type provenance struct {
		failures int32
		gated    bool
		probed   time.Time
	}
	steps := []struct {
		name            string
		advance         time.Duration          // how far the clock moves before the step acts
		reconcile       *ProbeReconcileRequest // the request the step reconciles, when set
		forget          *types.NamespacedName  // the map the step forgets, when set
		wantDelay       time.Duration          // the requeue delay Reconcile returns, when checked
		wantGone        []Target               // targets that must have no provenance
		wantFresh       []Target               // targets reset to one failure and no gate
		wantReachable   []Target
		wantUnreachable []Target
		wantB           *provenance    // service B's provenance, under its own digest
		wantRequests    map[string]int // probes sent per path so far
	}{
		{
			name:            "service A fails once and gates at its threshold",
			reconcile:       &requestA,
			wantDelay:       configA.Period,
			wantUnreachable: []Target{targetA},
		},
		{
			name:         "service B fails once, below its threshold",
			reconcile:    &requestB,
			wantDelay:    configB.Period,
			wantB:        &provenance{failures: 1, probed: testProbeNow},
			wantRequests: map[string]int{pathA: 1, pathB: 1},
		},
		{
			name:      "a policy change on A resets A and leaves B alone",
			reconcile: &changedRequestA,
			wantGone:  []Target{targetA},
			wantFresh: []Target{changedTargetA},
			wantB:     &provenance{failures: 1, probed: testProbeNow},
		},
		{
			name:         "B keeps its period after the change on A",
			reconcile:    &requestB,
			wantDelay:    configB.Period,
			wantRequests: map[string]int{pathB: 1},
		},
		{
			name:     "forgetting A drops A and leaves B alone",
			forget:   &mapA,
			wantGone: []Target{changedTargetA},
			wantB:    &provenance{failures: 1, probed: testProbeNow},
		},
		{
			name:      "B keeps its period after A was forgotten",
			reconcile: &requestB,
			wantDelay: configB.Period,
		},
		{
			name:         "A starts over with one fresh failure",
			reconcile:    &changedRequestA,
			wantFresh:    []Target{changedTargetA},
			wantB:        &provenance{failures: 1, probed: testProbeNow},
			wantRequests: map[string]int{changedPathA: 2},
		},
		{
			name:            "A fails a second time and gates at its new threshold",
			advance:         changedConfigA.Period,
			reconcile:       &changedRequestA,
			wantUnreachable: []Target{changedTargetA},
			wantB:           &provenance{failures: 1, probed: testProbeNow},
		},
		{
			name:         "B is early and waits out the rest of its period",
			reconcile:    &requestB,
			wantDelay:    configB.Period - changedConfigA.Period,
			wantRequests: map[string]int{pathB: 1},
		},
		{
			name:          "B fails a second time and stays reachable",
			advance:       configB.Period - changedConfigA.Period,
			reconcile:     &requestB,
			wantB:         &provenance{failures: 2, probed: testProbeNow.Add(configB.Period)},
			wantReachable: []Target{targetB},
		},
		{
			name:            "B fails a third time and gates",
			advance:         configB.Period,
			reconcile:       &requestB,
			wantB:           &provenance{failures: 3, gated: true, probed: testProbeNow.Add(2 * configB.Period)},
			wantUnreachable: []Target{targetB},
			wantRequests:    map[string]int{pathB: configB.FailureThreshold},
		},
	}

	for _, step := range steps {
		if step.advance > 0 {
			clk.Step(step.advance)
		}
		if step.reconcile != nil {
			delay, err := prober.Reconcile(context.Background(), *step.reconcile)
			if err != nil {
				t.Fatalf("%s: Reconcile() error = %v", step.name, err)
			}
			if step.wantDelay != 0 && delay != step.wantDelay {
				t.Fatalf("%s: delay = %s, want %s", step.name, delay, step.wantDelay)
			}
		}
		if step.forget != nil {
			prober.Forget(*step.forget)
		}
		for _, target := range step.wantGone {
			if probe := prober.Provenance(target); probe != nil {
				t.Fatalf("%s: provenance of %s = %+v, want nil", step.name, target.URL, probe)
			}
		}
		for _, target := range step.wantFresh {
			if probe := prober.Provenance(target); probe == nil || probe.ConsecutiveFailures != 1 || probe.Gated {
				t.Fatalf("%s: provenance of %s = %+v, want one fresh failure", step.name, target.URL, probe)
			}
		}
		for _, target := range step.wantReachable {
			if reachable := prober.Reachable(target); reachable == nil || !*reachable {
				t.Fatalf("%s: Reachable(%s) = %v, want true", step.name, target.URL, reachable)
			}
		}
		for _, target := range step.wantUnreachable {
			if reachable := prober.Reachable(target); reachable == nil || *reachable {
				t.Fatalf("%s: Reachable(%s) = %v, want false", step.name, target.URL, reachable)
			}
		}
		if want := step.wantB; want != nil {
			probe := prober.Provenance(targetB)
			if probe == nil || probe.PolicyDigest != policyB.PolicyDigest ||
				probe.ConsecutiveFailures != want.failures || probe.Gated != want.gated ||
				probe.LastProbeTime == nil || !probe.LastProbeTime.Time.Equal(want.probed) {
				t.Fatalf("%s: service B provenance = %+v, want failures=%d gated=%t time=%s",
					step.name, probe, want.failures, want.gated, want.probed)
			}
		}
		for path, want := range step.wantRequests {
			if got := requestCount(path); got != want {
				t.Fatalf("%s: requests to %q = %d, want %d", step.name, path, got, want)
			}
		}
	}
}

func TestProberReconcile_PersistedProbeState_ResumesOnlyOnExactIdentity(t *testing.T) {
	config := testProbeConfig()
	policy := testProbePolicy(t, config)
	base := newPersistedProbeMap(t, policy.PolicyDigest)
	probe := base.Spec.Entries[0].Probe
	probe.Result = v1beta1.ProbeResultPassing
	probe.ConsecutiveFailures = 0
	probe.Message = "partial recovery"
	target := testProbeTarget("https://SERVICE.example.com/root", policy.PolicyDigest)

	t.Run("exact identity resumes deadline and resets unpersisted success count", func(t *testing.T) {
		var requests atomic.Int32
		client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			requests.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("ok")),
				Header:     make(http.Header),
			}, nil
		})}
		clk := clocktesting.NewFakeClock(testProbeNow.Add(config.Period / 2))
		prober := newTestProber(t, client, clk, 1, 1, testProbeResponseBytes)
		request := testProbeRequest(policy, target)
		request.Persisted = base.DeepCopy()

		delay, err := prober.Reconcile(context.Background(), request)
		if err != nil {
			t.Fatalf("hydrate Reconcile() error = %v", err)
		}
		if delay != config.Period/2 || requests.Load() != 0 {
			t.Fatalf("hydrate delay/requests = %s/%d, want %s/0", delay, requests.Load(), config.Period/2)
		}
		if provenance := prober.Provenance(target); provenance == nil || !provenance.Gated || provenance.PolicyDigest != policy.PolicyDigest {
			t.Fatalf("hydrated provenance = %+v", provenance)
		}

		clk.Step(config.Period / 2)
		if _, err := prober.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("first post-hydration Reconcile() error = %v", err)
		}
		if reachable := prober.Reachable(target); reachable == nil || *reachable {
			t.Fatalf("Reachable() after one post-restart pass = %v, want false", reachable)
		}
		clk.Step(config.Period)
		if _, err := prober.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("second post-hydration Reconcile() error = %v", err)
		}
		if reachable := prober.Reachable(target); reachable == nil || !*reachable {
			t.Fatalf("Reachable() after two post-restart passes = %v, want true", reachable)
		}
	})

	t.Run("future persisted timestamp probes immediately", func(t *testing.T) {
		persisted := base.DeepCopy()
		future := metav1.NewTime(testProbeNow.Add(24 * time.Hour))
		persisted.Spec.Entries[0].Probe.LastProbeTime = &future
		var requests atomic.Int32
		client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			requests.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("ok")),
				Header:     make(http.Header),
			}, nil
		})}
		prober := newTestProber(t, client, clocktesting.NewFakeClock(testProbeNow), 1, 1, testProbeResponseBytes)
		request := testProbeRequest(policy, target)
		request.Persisted = persisted

		if _, err := prober.Reconcile(context.Background(), request); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if got := requests.Load(); got != 1 {
			t.Fatalf("requests = %d, want immediate probe for a future persisted timestamp", got)
		}
	})

	tests := []struct {
		name   string
		mutate func(*v1beta1.TrafficMap)
	}{
		{name: "owner UID mismatch", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].UID = "other-owner" }},
		{name: "not controller owned", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].Controller = nil }},
		{name: "map mismatch", mutate: func(tm *v1beta1.TrafficMap) { tm.Name = "other-map" }},
		{name: "cluster mismatch", mutate: func(tm *v1beta1.TrafficMap) { tm.Spec.Entries[0].Cluster = "cluster-b" }},
		{name: "endpoint mismatch", mutate: func(storedMap *v1beta1.TrafficMap) {
			storedMap.Spec.Entries[0].Endpoint = mustAPISURL(t, "https://other.example.com")
		}},
		{name: "policy digest mismatch", mutate: func(tm *v1beta1.TrafficMap) {
			tm.Spec.Entries[0].Probe.PolicyDigest = "sha256:" + strings.Repeat("0", 64)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			persisted := base.DeepCopy()
			tt.mutate(persisted)
			var requests atomic.Int32
			client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
				requests.Add(1)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("ok")),
					Header:     make(http.Header),
				}, nil
			})}
			clk := clocktesting.NewFakeClock(testProbeNow.Add(config.Period / 2))
			prober := newTestProber(t, client, clk, 1, 1, testProbeResponseBytes)
			request := testProbeRequest(policy, target)
			request.Persisted = persisted

			if _, err := prober.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if got := requests.Load(); got != 1 {
				t.Fatalf("requests = %d, want fresh probe", got)
			}
			provenance := prober.Provenance(target)
			if provenance == nil || provenance.Gated || provenance.Result != v1beta1.ProbeResultPassing {
				t.Fatalf("fresh provenance = %+v", provenance)
			}
		})
	}
}

func TestProber_ForgottenProbeFinishesLate_ResultIsIgnored(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var requests atomic.Int32
	client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		if requests.Add(1) == 1 {
			close(firstStarted)
			<-releaseFirst
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(strings.NewReader("old")),
				Header:     make(http.Header),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("new")),
			Header:     make(http.Header),
		}, nil
	})}

	config := testProbeConfig()
	config.FailureThreshold = 1
	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, client, clk, 2, 2, testProbeResponseBytes)
	policy := testProbePolicy(t, config)
	target := testProbeTarget("https://service.example.com", policy.PolicyDigest)
	request := testProbeRequest(policy, target)

	firstDone := make(chan error, 1)
	go func() {
		_, err := prober.Reconcile(context.Background(), request)
		firstDone <- err
	}()
	select {
	case <-firstStarted:
	case <-time.After(observerTestTimeout):
		t.Fatal("first probe did not start")
	}

	prober.Forget(testMap)
	if _, err := prober.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("replacement Reconcile() error = %v", err)
	}
	if reachable := prober.Reachable(target); reachable == nil || !*reachable {
		t.Fatalf("replacement Reachable() = %v, want true", reachable)
	}

	close(releaseFirst)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("predecessor Reconcile() error = %v", err)
		}
	case <-time.After(observerTestTimeout):
		t.Fatal("predecessor Reconcile() did not return")
	}
	if reachable := prober.Reachable(target); reachable == nil || !*reachable {
		t.Fatalf("Reachable() after late failure = %v, want retained true", reachable)
	}
}

// Only the outstanding probe for this exact target and generation may change its record.
func TestProberRecordRejectsUnscheduledResults(t *testing.T) {
	identity := identityForTarget(testProbeTarget("https://service.example.com", "policy"))
	other := identity
	other.OwnerUID = "another-owner"
	for _, row := range []struct {
		name       string
		identity   probeIdentity
		inFlight   bool
		generation uint64
	}{
		{"another owner has a probe in progress", other, true, 2},
		{"the same probe has already finished", identity, false, 2},
		{"an earlier probe finishes during the next probe", identity, true, 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			before := targetProbeState{identity: identity, inFlight: row.inFlight, generation: 2, lastMessage: "waiting"}
			state := before
			prober := Prober{state: map[probeIdentity]*targetProbeState{identity: &state}}
			if prober.record(row.identity, row.generation, ProbeOutcomeFail, "late result", testProbeNow) {
				t.Fatal("record accepted this result")
			}
			if len(prober.state) != 1 || prober.state[identity] == nil || *prober.state[identity] != before {
				t.Fatalf("record changed the stored probe, got %+v, want %+v", prober.state[identity], before)
			}
		})
	}
}

// A canceled submission may reach the target after its replacement probe starts.
func TestProberCancellationKeepsTheNextProbe(t *testing.T) {
	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
	policy := testProbePolicy(t, testProbeConfig())
	target := testProbeTarget("https://service.example.com", policy.PolicyDigest)
	request := testProbeRequest(policy, target)
	first := prober.prepare(request, request.Targets)
	prober.Forget(request.Map)
	next := prober.prepare(request, request.Targets)
	if len(first) != 1 || len(next) != 1 {
		t.Fatalf("scheduled %d probes before forgetting the target and %d after, want one each", len(first), len(next))
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := prober.submitProbes(ctx, request, first); err == nil {
		t.Fatal("the canceled submission succeeded")
	}
	if !prober.record(next[0].identity, next[0].generation, ProbeOutcomePass, "reachable", clk.Now()) {
		t.Fatal("the earlier cancellation prevented the next probe from recording its result")
	}
	if delay := prober.nextDelay(request.OwnerUID, request.Map, request.Targets, clk.Now()); delay != policy.Probe.Period {
		t.Fatalf("next probe in %s, want %s", delay, policy.Probe.Period)
	}
}

type probeRecordCase struct {
	name   string
	before targetProbeState
	result ProbeOutcome
	want   targetProbeState
}

// Both sides of a probe observation use the same target, schedule and policy.
func probeStateForRecord(history targetProbeState, successThreshold int) targetProbeState {
	history.identity = identityForTarget(testProbeTarget("https://service.example.com", "policy"))
	history.generation = 2
	history.nextProbeTime = testProbeNow.Add(time.Minute)
	history.failureThreshold = 2
	history.successThreshold = successThreshold
	return history
}

// Each accepted outcome finishes one observation and leaves the next probe its expected history.
func (row probeRecordCase) check(t *testing.T, successThreshold int) {
	t.Helper()
	t.Run(row.name, func(t *testing.T) {
		state := probeStateForRecord(row.before, successThreshold)
		state.inFlight = true
		state.observed = state.hasConclusiveResult
		if state.observed {
			state.lastMessage = "earlier observation"
			state.lastProbeTime = testProbeNow.Add(-time.Second)
		}
		prober := Prober{state: map[probeIdentity]*targetProbeState{state.identity: &state}}
		want := probeStateForRecord(row.want, successThreshold)
		want.observed = true
		want.lastMessage = "latest observation"
		want.lastProbeTime = testProbeNow
		if !prober.record(state.identity, state.generation, row.result, want.lastMessage, want.lastProbeTime) {
			t.Fatal("record refused the current probe")
		}
		if got := prober.state[want.identity]; got == nil || *got != want {
			t.Fatalf("record stored %+v, want %+v", got, want)
		}
	})
}

// A conclusive failure counts toward stopping traffic, even when the target is already gated.
func failedProbeHistory(failures int, gated bool) targetProbeState {
	return targetProbeState{
		lastResult: v1beta1.ProbeResultFailing, hasConclusiveResult: true,
		consecutiveFailures: failures, gated: gated,
	}
}

// A conclusive pass counts toward restoring traffic while the target is gated.
func passingProbeHistory(passes int, gated bool) targetProbeState {
	return targetProbeState{
		lastResult: v1beta1.ProbeResultPassing, hasConclusiveResult: true,
		consecutivePasses: passes, gated: gated,
	}
}

// Each outcome determines what the next probe knows about reachability.
func TestProberRecordUpdatesProbeHistory(t *testing.T) {
	first := targetProbeState{lastResult: v1beta1.ProbeResultUnknown}
	passing := passingProbeHistory(0, false)
	failing := failedProbeHistory(1, false)
	gated := failedProbeHistory(2, true)
	recovering := passingProbeHistory(1, true)
	uncertain := recovering
	uncertain.lastResult = v1beta1.ProbeResultUnknown
	uncertainFailure := failing
	uncertainFailure.lastResult = v1beta1.ProbeResultUnknown
	for _, row := range []probeRecordCase{
		{"first probe is inconclusive", first, ProbeOutcomeInconclusive, first},
		{"first failure allows traffic", first, ProbeOutcomeFail, failing},
		{"first pass allows traffic", first, ProbeOutcomePass, passing},
		{"second failure stops traffic", failing, ProbeOutcomeFail, gated},
		{"failures above the threshold stop traffic", failedProbeHistory(2, false), ProbeOutcomeFail, failedProbeHistory(3, true)},
		{"a failure interrupts recovery", recovering, ProbeOutcomeFail, failedProbeHistory(1, true)},
		{"a pass clears the failures", failing, ProbeOutcomePass, passing},
		{"a repeated pass keeps traffic flowing", passing, ProbeOutcomePass, passing},
		{"a reachable target clears its pass count", passingProbeHistory(1, false), ProbeOutcomePass, passing},
		{"one pass starts recovery", gated, ProbeOutcomePass, recovering},
		{"the second pass restores traffic", recovering, ProbeOutcomePass, passing},
		{"passes above the threshold restore traffic", passingProbeHistory(2, true), ProbeOutcomePass, passing},
		{"an inconclusive result preserves recovery", recovering, ProbeOutcomeInconclusive, uncertain},
		{"an inconclusive result preserves failures", failing, ProbeOutcomeInconclusive, uncertainFailure},
		{"an unrecognized outcome preserves the last result", recovering, ProbeOutcome(-1), recovering},
	} {
		row.check(t, 2)
	}
}

// The published failure count fits in a signed 32-bit integer, and both counts stop at that limit.
func TestProberRecordLimitsProbeCounts(t *testing.T) {
	const limit = math.MaxInt32
	for _, row := range []probeRecordCase{
		{"failures can reach the limit", failedProbeHistory(limit-1, true), ProbeOutcomeFail, failedProbeHistory(limit, true)},
		{"failures stay at the limit", failedProbeHistory(limit, true), ProbeOutcomeFail, failedProbeHistory(limit, true)},
		{"passes can reach the recovery threshold at the limit", passingProbeHistory(limit-1, true), ProbeOutcomePass, passingProbeHistory(0, false)},
	} {
		row.check(t, limit)
	}
	if math.MaxInt > limit {
		atLimit := passingProbeHistory(limit, true)
		probeRecordCase{"passes stay at the limit below a larger threshold", atLimit, ProbeOutcomePass, atLimit}.check(t, math.MaxInt)
	}
}

func TestProber_OwnerOrPolicyChanges_DropsOldStateAndStartsFresh(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusServiceUnavailable)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()

	config := testProbeConfig()
	config.FailureThreshold = 1
	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
	policy := testProbePolicy(t, config)
	oldTarget := testProbeTarget(server.URL, policy.PolicyDigest)
	if _, err := prober.Reconcile(context.Background(), testProbeRequest(policy, oldTarget)); err != nil {
		t.Fatalf("initial Reconcile() error = %v", err)
	}
	if reachable := prober.Reachable(oldTarget); reachable == nil || *reachable {
		t.Fatalf("initial Reachable() = %v, want false", reachable)
	}
	identityMismatches := []struct {
		name   string
		mutate func(*Target)
	}{
		{name: "owner", mutate: func(target *Target) { target.OwnerUID = "other-owner" }},
		{name: "map", mutate: func(target *Target) { target.Map.Name = "other-map" }},
		{name: "cluster", mutate: func(target *Target) { target.Cluster = "cluster-b" }},
		{name: "endpoint", mutate: func(target *Target) { target.URL += "/other" }},
		{name: "policy", mutate: func(target *Target) { target.PolicyDigest = "sha256:" + strings.Repeat("0", 64) }},
	}
	for _, tt := range identityMismatches {
		t.Run("read rejects "+tt.name+" mismatch", func(t *testing.T) {
			mismatch := oldTarget
			tt.mutate(&mismatch)
			if reachable := prober.Reachable(mismatch); reachable != nil {
				t.Fatalf("Reachable() = %v, want nil", reachable)
			}
			if provenance := prober.Provenance(mismatch); provenance != nil {
				t.Fatalf("Provenance() = %+v, want nil", provenance)
			}
		})
	}

	newTarget := oldTarget
	newTarget.OwnerUID = "replacement-uid"
	if reachable := prober.Reachable(newTarget); reachable != nil {
		t.Fatalf("Reachable() for replacement owner = %v, want nil", reachable)
	}
	status.Store(http.StatusOK)
	request := testProbeRequest(policy, newTarget)
	request.OwnerUID = newTarget.OwnerUID
	if _, err := prober.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("replacement-owner Reconcile() error = %v", err)
	}
	if reachable := prober.Reachable(newTarget); reachable == nil || !*reachable {
		t.Fatalf("replacement-owner Reachable() = %v, want true", reachable)
	}
	if reachable := prober.Reachable(oldTarget); reachable != nil {
		t.Fatalf("Reachable() for pruned owner = %v, want nil", reachable)
	}
	changedConfig := config
	changedConfig.SuccessThreshold++
	changedPolicy := testProbePolicy(t, changedConfig)
	changedTarget := newTarget
	changedTarget.PolicyDigest = changedPolicy.PolicyDigest
	request.Policy = changedPolicy
	request.Targets = []Target{changedTarget}
	if _, err := prober.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("changed-policy Reconcile() error = %v", err)
	}
	if reachable := prober.Reachable(newTarget); reachable != nil {
		t.Fatalf("Reachable() for pruned policy = %v, want nil", reachable)
	}
	if reachable := prober.Reachable(changedTarget); reachable == nil || !*reachable {
		t.Fatalf("changed-policy Reachable() = %v, want true", reachable)
	}

	disabled := request
	disabled.Policy = ResolvedProbePolicy{}
	disabled.Targets = nil
	if _, err := prober.Reconcile(context.Background(), disabled); err != nil {
		t.Fatalf("disabled Reconcile() error = %v", err)
	}
	if provenance := prober.Provenance(changedTarget); provenance != nil {
		t.Fatalf("Provenance() after disable = %+v, want nil", provenance)
	}
}

func TestProberReconcile_RequestMissingAnIdentityField_ReturnsError(t *testing.T) {
	policy := testProbePolicy(t, testProbeConfig())
	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
	validTarget := testProbeTarget("https://service.example.com", policy.PolicyDigest)

	tests := []struct {
		name   string
		mutate func(*ProbeReconcileRequest)
		// wantErr is the text of the refusal, which names the missing field.
		wantErr string
	}{
		{name: "empty request owner UID", mutate: func(request *ProbeReconcileRequest) { request.OwnerUID = "" }, wantErr: "probe reconcile owner UID is empty"},
		{name: "empty request map name", mutate: func(request *ProbeReconcileRequest) { request.Map.Name = "" }, wantErr: "probe reconcile TrafficMap namespace and name are required"},
		{name: "empty request map namespace", mutate: func(request *ProbeReconcileRequest) { request.Map.Namespace = "" }, wantErr: "probe reconcile TrafficMap namespace and name are required"},
		{name: "empty target owner UID", mutate: func(request *ProbeReconcileRequest) { request.Targets[0].OwnerUID = "" }, wantErr: `probe target cluster "cluster-a" has an empty owner UID`},
		{name: "empty target map", mutate: func(request *ProbeReconcileRequest) { request.Targets[0].Map = types.NamespacedName{} }, wantErr: `probe target cluster "cluster-a" has an empty TrafficMap identity`},
		{name: "empty target digest", mutate: func(request *ProbeReconcileRequest) { request.Targets[0].PolicyDigest = "" }, wantErr: `probe target cluster "cluster-a" has an empty policy digest`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := testProbeRequest(policy, validTarget)
			tt.mutate(&request)
			delay, err := prober.Reconcile(context.Background(), request)
			if err == nil || err.Error() != tt.wantErr || delay != 0 {
				t.Fatalf("Reconcile() = (%s, %v), want (0, %q)", delay, err, tt.wantErr)
			}
		})
	}
}

func TestProber_RequestWaitsForAWorker_TimeoutStartsWhenItRuns(t *testing.T) {
	for _, tt := range []struct {
		name          string
		queueTimeouts int
	}{
		{name: "immediate release"},
		{name: "queue wait exceeds request timeout", queueTimeouts: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				executor, _, _ := startTestObserverExecutor(t, 1, 1)
				firstStarted := make(chan struct{})
				releaseFirst := make(chan struct{})
				first, err := executor.Submit(context.Background(), observerTestTimeout, func(ctx context.Context) error {
					close(firstStarted)
					select {
					case <-releaseFirst:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				if err != nil {
					t.Fatalf("Submit(first) error = %v", err)
				}
				<-firstStarted

				config := testProbeConfig()
				var requests atomic.Int32
				client := &http.Client{Transport: roundTripperFunc(func(request *http.Request) (*http.Response, error) {
					requests.Add(1)
					deadline, ok := request.Context().Deadline()
					if !ok {
						t.Error("probe request has no deadline")
					} else if diff := cmp.Diff(config.Timeout, time.Until(deadline)); diff != "" {
						t.Errorf("execution budget (-want +got):\n%s", diff)
					}
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: make(http.Header)}, nil
				})}
				prober, err := NewProber(executor, client, clocktesting.NewFakeClock(testProbeNow), testProbeResponseBytes)
				if err != nil {
					t.Fatalf("NewProber() error = %v", err)
				}
				policy := testProbePolicy(t, config)
				target := testProbeTarget("https://service.example.com", policy.PolicyDigest)
				done := make(chan error, 1)
				go func() {
					_, reconcileErr := prober.Reconcile(context.Background(), testProbeRequest(policy, target))
					done <- reconcileErr
				}()
				synctest.Wait()
				time.Sleep(time.Duration(tt.queueTimeouts) * config.Timeout)
				if diff := cmp.Diff(int32(0), requests.Load()); diff != "" {
					t.Fatalf("requests while queued (-want +got):\n%s", diff)
				}
				close(releaseFirst)
				if err := waitFuture(t, first); err != nil {
					t.Fatalf("first future error = %v", err)
				}
				if err := <-done; err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				if diff := cmp.Diff(int32(1), requests.Load()); diff != "" {
					t.Fatalf("requests after worker release (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestObserverClient_EndpointRedirects_ProbeIsInconclusiveNoFollow(t *testing.T) {
	var redirectedRequests atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		redirectedRequests.Add(1)
	}))
	defer destination.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusFound)
	}))
	defer source.Close()

	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	prober, err := NewProber(executor, NewObserverClient(), clocktesting.NewFakeClock(testProbeNow), testProbeResponseBytes)
	if err != nil {
		t.Fatalf("NewProber() error = %v", err)
	}
	outcome, _ := prober.probeOne(context.Background(), Target{URL: source.URL}, testProbeConfig())
	if outcome != ProbeOutcomeInconclusive {
		t.Fatalf("redirect outcome = %v, want %v", outcome, ProbeOutcomeInconclusive)
	}
	if got := redirectedRequests.Load(); got != 0 {
		t.Fatalf("redirect destination requests = %d, want 0", got)
	}
}

func TestProbeOne_BodyNeverArrives_FailsWithDeadlineExceeded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-request.Context().Done()
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	prober := &Prober{Client: NewObserverClient(), MaxResponseBytes: testProbeResponseBytes}
	outcome, message := prober.probeOne(ctx, Target{URL: server.URL}, testProbeConfig())

	if outcome != ProbeOutcomeFail {
		t.Fatalf("response body timeout outcome = %v, want %v", outcome, ProbeOutcomeFail)
	}
	if !strings.Contains(message, "context deadline exceeded") {
		t.Fatalf("response body timeout message = %q, want deadline error", message)
	}
}

func TestProbeOne_EndpointWithPathThenClosed_JoinsPathThenFails(t *testing.T) {
	paths := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		paths <- request.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	prober, err := NewProber(executor, NewObserverClient(), clocktesting.NewFakeClock(testProbeNow), testProbeResponseBytes)
	if err != nil {
		t.Fatalf("NewProber() error = %v", err)
	}
	outcome, message := prober.probeOne(context.Background(), Target{URL: server.URL + "/team/model/"}, testProbeConfig())
	if outcome != ProbeOutcomePass {
		t.Fatalf("probeOne() = %v (%s), want %v", outcome, message, ProbeOutcomePass)
	}
	if got := <-paths; got != "/team/model/healthz/deep" {
		t.Fatalf("request path = %q, want %q", got, "/team/model/healthz/deep")
	}
	endpoint := server.URL
	server.Close()

	outcome, message = prober.probeOne(context.Background(), Target{URL: endpoint}, testProbeConfig())
	if outcome != ProbeOutcomeFail || !strings.Contains(message, "transport error") {
		t.Fatalf("closed-endpoint probe = %v (%s), want transport failure", outcome, message)
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type trackingBody struct {
	reader io.Reader
	read   int
	closed bool
}

func (b *trackingBody) Read(buffer []byte) (int, error) {
	n, err := b.reader.Read(buffer)
	b.read += n
	return n, err
}

func (b *trackingBody) Close() error {
	b.closed = true
	return nil
}

func TestProbeOne_LongResponseBody_ReadsOnlyTheBoundAndCloses(t *testing.T) {
	const responseBound int64 = 7
	body := &trackingBody{reader: strings.NewReader(strings.Repeat("x", 100))}
	client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       body,
			Header:     make(http.Header),
		}, nil
	})}
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	prober, err := NewProber(executor, client, clocktesting.NewFakeClock(testProbeNow), responseBound)
	if err != nil {
		t.Fatalf("NewProber() error = %v", err)
	}
	outcome, _ := prober.probeOne(context.Background(), Target{URL: "https://service.example.com"}, testProbeConfig())
	if outcome != ProbeOutcomePass {
		t.Fatalf("probeOne() = %v, want %v", outcome, ProbeOutcomePass)
	}
	if body.read != int(responseBound) {
		t.Fatalf("response bytes read = %d, want %d", body.read, responseBound)
	}
	if !body.closed {
		t.Fatal("response body was not closed")
	}
}

// A TrafficMap belongs to the routing observers only when its controller owner
// is the InferenceService of the same name and the map names that service.
func TestTrafficMapOwnerUID_RefusesAMapAnotherOwnerWrote(t *testing.T) {
	controller := true
	valid := v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testMap.Name,
			Namespace: testMap.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceService",
				Name:       testMap.Name,
				UID:        testOwnerUID,
				Controller: &controller,
			}},
		},
		Spec: v1beta1.TrafficMapSpec{
			Service: testMap.Name,
			Entries: []v1beta1.TrafficMapEntry{{
				Cluster:  "cluster-a",
				Endpoint: mustAPISURL(t, "https://service.example.com"),
			}},
		},
	}
	if uid, owned := trafficMapOwnerUID(&valid); !owned || uid != testOwnerUID {
		t.Fatalf("trafficMapOwnerUID(valid) = %q, %v, want %q, true", uid, owned, testOwnerUID)
	}
	tests := []struct {
		name   string
		mutate func(*v1beta1.TrafficMap)
	}{
		{name: "wrong API version", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].APIVersion = "other.example/v1" }},
		{name: "wrong kind", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].Kind = "Other" }},
		{name: "wrong owner name", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].Name = "other" }},
		{name: "service mismatch", mutate: func(tm *v1beta1.TrafficMap) { tm.Spec.Service = "other" }},
		{name: "map name mismatch", mutate: func(tm *v1beta1.TrafficMap) { tm.Name = "other" }},
		{name: "missing UID", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].UID = "" }},
		{name: "not controller", mutate: func(tm *v1beta1.TrafficMap) { tm.OwnerReferences[0].Controller = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trafficMap := valid.DeepCopy()
			tt.mutate(trafficMap)
			if uid, owned := trafficMapOwnerUID(trafficMap); owned || uid != "" {
				t.Fatalf("trafficMapOwnerUID() = %q, %v, want refused", uid, owned)
			}
		})
	}
}

func mustAPISURL(t *testing.T, raw string) *apis.URL {
	t.Helper()
	parsed, err := apis.ParseURL(raw)
	if err != nil {
		t.Fatalf("ParseURL(%q) error = %v", raw, err)
	}
	return parsed
}

// The pass refuses, before any probe runs, a nil context, a policy whose
// recorded digest is not the digest of its configuration, and a configuration
// the probe rules refuse; each refusal names its cause.
func TestProberReconcile_NilContextWrongDigestOrInvalidConfiguration_RefusesThePass(t *testing.T) {
	var noContext context.Context
	policy := testProbePolicy(t, testProbeConfig())
	wrongDigest := policy
	wrongDigest.PolicyDigest = "sha256:" + strings.Repeat("0", 64)
	invalid := testProbeConfig()
	invalid.FailureThreshold = 0
	invalidPolicy := testProbePolicy(t, invalid)
	tests := []struct {
		name    string
		ctx     context.Context
		policy  ResolvedProbePolicy
		wantErr string
	}{
		{name: "nil context", ctx: noContext, policy: policy, wantErr: "probe reconcile context is nil"},
		{name: "digest of another configuration", ctx: context.Background(), policy: wrongDigest, wantErr: fmt.Sprintf("probe policy digest %q does not match effective policy", wrongDigest.PolicyDigest)},
		{name: "invalid configuration", ctx: context.Background(), policy: invalidPolicy, wantErr: "routing.probe.failureThreshold must be positive when routing.probe.path is set"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prober := newTestProber(t, NewObserverClient(), clocktesting.NewFakeClock(testProbeNow), 1, 1, testProbeResponseBytes)
			request := testProbeRequest(tt.policy, testProbeTarget("https://service.example.com", tt.policy.PolicyDigest))
			delay, err := prober.Reconcile(tt.ctx, request)
			if err == nil || err.Error() != tt.wantErr || delay != 0 {
				t.Fatalf("Reconcile() = (%s, %v), want (0, %q)", delay, err, tt.wantErr)
			}
		})
	}
}

// A pass whose executor refuses the first probe reports the refusal and leaves
// no probe recorded as in flight, so the next pass probes every target.
func TestProberReconcile_ExecutorRefusesTheProbes_NextPassProbesEveryTarget(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	idle, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	clk := clocktesting.NewFakeClock(testProbeNow)
	prober, err := NewProber(idle, NewObserverClient(), clk, testProbeResponseBytes)
	if err != nil {
		t.Fatalf("NewProber() error = %v", err)
	}
	policy := testProbePolicy(t, testProbeConfig())
	targets := []Target{testProbeTarget(server.URL, policy.PolicyDigest), testProbeTarget(server.URL+"/b", policy.PolicyDigest)}
	targets[1].Cluster = "cluster-b"
	request := ProbeReconcileRequest{OwnerUID: testOwnerUID, Map: testMap, Policy: policy, Targets: targets}

	delay, err := prober.Reconcile(context.Background(), request)
	want := `submit probe for cluster "cluster-a": observer executor is not running`
	if err == nil || err.Error() != want || delay != 0 {
		t.Fatalf("refused Reconcile() = %s, %v; want 0, %q", delay, err, want)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("requests after the refused pass = %d, want 0", got)
	}

	started, _, _ := startTestObserverExecutor(t, 1, 2)
	prober.Executor = started
	delay, err = prober.Reconcile(context.Background(), request)
	if err != nil || delay != policy.Probe.Period {
		t.Fatalf("next Reconcile() = %s, %v; want %s, nil", delay, err, policy.Probe.Period)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests after the next pass = %d, want 2", got)
	}
	for _, target := range targets {
		if prober.Provenance(target) == nil {
			t.Fatalf("Provenance(%s) = nil after the next pass", target.Cluster)
		}
	}
}

// A pass whose context ends while a probe is still queued reports the wait and
// releases that probe, so the next pass probes its target again.
func TestProberReconcile_ContextEndsWhileAProbeIsQueued_NextPassProbesItAgain(t *testing.T) {
	firstStarted := make(chan struct{})
	release := make(chan struct{})
	var requestsB atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/b/") {
			requestsB.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case firstStarted <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	defer close(release)

	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)
	policy := testProbePolicy(t, testProbeConfig())
	targets := []Target{testProbeTarget(server.URL, policy.PolicyDigest), testProbeTarget(server.URL+"/b", policy.PolicyDigest)}
	targets[1].Cluster = "cluster-b"
	request := ProbeReconcileRequest{OwnerUID: testOwnerUID, Map: testMap, Policy: policy, Targets: targets}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := prober.Reconcile(ctx, request)
		done <- err
	}()
	select {
	case <-firstStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("the first probe never reached the server")
	}
	cancel()
	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Reconcile() did not return after its context ended")
	}
	if err == nil || !strings.Contains(err.Error(), `wait for probe of cluster "cluster-b": context canceled`) {
		t.Fatalf("cancelled Reconcile() error = %v, want the wait for cluster-b reported", err)
	}

	release <- struct{}{}
	clk.Step(policy.Probe.Period)
	if _, err := prober.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("next Reconcile() error = %v", err)
	}
	if got := requestsB.Load(); got != 1 {
		t.Fatalf("requests to cluster-b after the next pass = %d, want 1", got)
	}
	if prober.Provenance(targets[1]) == nil {
		t.Fatal("Provenance(cluster-b) = nil after the next pass")
	}
}

// A request that expires against a slow server is a failed probe, not a
// pass error: the pass records it toward the failure threshold, reports
// nothing, and comes back at the probe period.
func TestProberReconcile_RequestExpiresAgainstASlowServer_CountsTowardTheFailureThreshold(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		time.Sleep(600 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	config := testProbeConfig()
	config.Timeout = 100 * time.Millisecond
	policy := testProbePolicy(t, config)
	target := testProbeTarget(server.URL, policy.PolicyDigest)
	request := testProbeRequest(policy, target)

	clk := clocktesting.NewFakeClock(testProbeNow)
	prober := newTestProber(t, NewObserverClient(), clk, 1, 1, testProbeResponseBytes)

	for want := 1; want <= config.FailureThreshold; want++ {
		delay, err := prober.Reconcile(context.Background(), request)
		if err != nil {
			t.Fatalf("pass %d Reconcile() error = %v, want nil", want, err)
		}
		if delay != config.Period {
			t.Fatalf("pass %d Reconcile() delay = %s, want %s", want, delay, config.Period)
		}
		probe := prober.Provenance(target)
		if probe == nil {
			t.Fatalf("pass %d Provenance() = nil, want the recorded failure", want)
		}
		if probe.Result != v1beta1.ProbeResultFailing || probe.ConsecutiveFailures != int32(want) {
			t.Fatalf("pass %d probe = %s with %d failures, want failing with %d", want, probe.Result, probe.ConsecutiveFailures, want)
		}
		if !strings.Contains(probe.Message, "context deadline exceeded") {
			t.Fatalf("pass %d probe message = %q, want the expired request", want, probe.Message)
		}
		wantReachable := want < config.FailureThreshold
		if diff := cmp.Diff(&wantReachable, prober.Reachable(target)); diff != "" {
			t.Fatalf("pass %d Reachable() (-want +got):\n%s", want, diff)
		}
		clk.Step(config.Period)
	}
	if got := requests.Load(); got != int32(config.FailureThreshold) {
		t.Fatalf("server requests = %d, want %d", got, config.FailureThreshold)
	}
}

type persistedProbeCase struct {
	name           string
	nilMap         bool
	mutateMap      func(*v1beta1.TrafficMap)
	mutateIdentity func(*probeIdentity)
	wantIndex      int
}

func newPersistedProbeMap(t *testing.T, digest string) *v1beta1.TrafficMap {
	t.Helper()
	controller := true
	lastProbe := metav1.NewTime(testProbeNow)
	return &v1beta1.TrafficMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testMap.Name,
			Namespace: testMap.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceService",
				Name:       testMap.Name,
				UID:        testOwnerUID,
				Controller: &controller,
			}},
		},
		Spec: v1beta1.TrafficMapSpec{
			Service: testMap.Name,
			Entries: []v1beta1.TrafficMapEntry{{
				Cluster:  "cluster-a",
				Endpoint: mustAPISURL(t, "https://service.example.com/root/"),
				Probe: &v1beta1.TrafficMapProbe{
					PolicyDigest:        digest,
					Result:              v1beta1.ProbeResultFailing,
					Gated:               true,
					ConsecutiveFailures: 2,
					Message:             "HTTP 503",
					LastProbeTime:       &lastProbe,
				},
			}},
		},
	}
}

func newPersistedProbeIdentity(digest string) probeIdentity {
	return probeIdentity{
		OwnerUID:     testOwnerUID,
		Map:          testMap,
		Cluster:      "cluster-a",
		Endpoint:     "https://service.example.com/root",
		PolicyDigest: digest,
	}
}

func checkPersistedProbeCases(t *testing.T, digest string, cases []persistedProbeCase) {
	t.Helper()
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var persisted *v1beta1.TrafficMap
			if !testCase.nilMap {
				persisted = newPersistedProbeMap(t, digest)
				if testCase.mutateMap != nil {
					testCase.mutateMap(persisted)
				}
			}
			identity := newPersistedProbeIdentity(digest)
			if testCase.mutateIdentity != nil {
				testCase.mutateIdentity(&identity)
			}
			before := persisted.DeepCopy()
			var want *v1beta1.TrafficMapProbe
			if testCase.wantIndex >= 0 {
				want = before.Spec.Entries[testCase.wantIndex].Probe
			}
			got := persistedProbe(persisted, identity)
			if difference := cmp.Diff(want, got); difference != "" {
				t.Fatalf("persistedProbe() (-want +got):\n%s", difference)
			}
			if difference := cmp.Diff(before, persisted); difference != "" {
				t.Fatalf("stored map changed (-before +after):\n%s", difference)
			}
		})
	}
}

func TestPersistedProbe_MapOrOwnerMismatch_ReturnsNothing(t *testing.T) {
	policy := testProbePolicy(t, testProbeConfig())
	checkPersistedProbeCases(t, policy.PolicyDigest, []persistedProbeCase{
		{name: "no stored map returns nothing", nilMap: true, wantIndex: -1},
		{name: "another namespace returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Namespace = "team-b" }, wantIndex: -1},
		{name: "another map name returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Name = "other-map" }, wantIndex: -1},
		{name: "map without an owner returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.OwnerReferences = nil }, wantIndex: -1},
		{name: "map owned by another service returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.OwnerReferences[0].UID = "other-owner" }, wantIndex: -1},
		{name: "map whose service differs returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Spec.Service = "other-map" }, wantIndex: -1},
		{name: "map not owned by its controller returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.OwnerReferences[0].Controller = nil }, wantIndex: -1},
		{name: "another owner identity returns nothing", mutateIdentity: func(identity *probeIdentity) { identity.OwnerUID = "other-owner" }, wantIndex: -1},
		{name: "another map identity returns nothing", mutateIdentity: func(identity *probeIdentity) { identity.Map.Name = "other-map" }, wantIndex: -1},
		{name: "unowned map with empty owner identity returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			storedMap.OwnerReferences = nil
		}, mutateIdentity: func(identity *probeIdentity) { identity.OwnerUID = "" }, wantIndex: -1},
	})
}

func TestPersistedProbe_EntryMismatch_ReturnsNothing(t *testing.T) {
	policy := testProbePolicy(t, testProbeConfig())
	checkPersistedProbeCases(t, policy.PolicyDigest, []persistedProbeCase{
		{name: "stored map without entries returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Spec.Entries = nil }, wantIndex: -1},
		{name: "another cluster returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Spec.Entries[0].Cluster = "cluster-b" }, wantIndex: -1},
		{name: "missing endpoint returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Spec.Entries[0].Endpoint = nil }, wantIndex: -1},
		{name: "missing probe returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) { storedMap.Spec.Entries[0].Probe = nil }, wantIndex: -1},
		{name: "another policy digest returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			storedMap.Spec.Entries[0].Probe.PolicyDigest = "sha256:" + strings.Repeat("0", 64)
		}, wantIndex: -1},
		{name: "endpoint outside canonical form returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			storedMap.Spec.Entries[0].Endpoint = mustAPISURL(t, "relative/path")
		}, wantIndex: -1},
		{name: "endpoint for another target returns nothing", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			storedMap.Spec.Entries[0].Endpoint = mustAPISURL(t, "https://other.example.com")
		}, wantIndex: -1},
		{name: "endpoint paths differing only in case return nothing", mutateIdentity: func(identity *probeIdentity) {
			identity.Endpoint = "https://service.example.com/Root"
		}, wantIndex: -1},
		{name: "identity spelling outside canonical form returns nothing", mutateIdentity: func(identity *probeIdentity) {
			identity.Endpoint = "https://SERVICE.example.com/root/"
		}, wantIndex: -1},
	})
}

// The caller schedules the next probe after it reads the stored result.
func TestPersistedProbe_ExactIdentity_ReturnsStoredResult(t *testing.T) {
	policy := testProbePolicy(t, testProbeConfig())
	checkPersistedProbeCases(t, policy.PolicyDigest, []persistedProbeCase{
		{name: "exact identity returns the stored result", wantIndex: 0},
		{name: "stored result without a probe time still returns", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			storedMap.Spec.Entries[0].Probe.LastProbeTime = nil
		}, wantIndex: 0},
		{name: "old stored result still returns", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			old := metav1.NewTime(testProbeNow.Add(-30 * 24 * time.Hour))
			storedMap.Spec.Entries[0].Probe.LastProbeTime = &old
		}, wantIndex: 0},
		{name: "same endpoint in another spelling still returns", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			storedMap.Spec.Entries[0].Endpoint = mustAPISURL(t, "https://service.example.com/root#section")
		}, wantIndex: 0},
		{name: "two matching entries return the first probe", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			second := storedMap.Spec.Entries[0].DeepCopy()
			second.Probe.Result = v1beta1.ProbeResultPassing
			second.Probe.Gated = false
			second.Probe.ConsecutiveFailures = 0
			second.Probe.Message = "HTTP 200"
			storedMap.Spec.Entries = append(storedMap.Spec.Entries, *second)
		}, wantIndex: 0},
		{name: "matching second entry returns after skipping the first", mutateMap: func(storedMap *v1beta1.TrafficMap) {
			other := v1beta1.TrafficMapEntry{
				Cluster:  "cluster-b",
				Endpoint: mustAPISURL(t, "https://other.example.com"),
				Probe: &v1beta1.TrafficMapProbe{
					PolicyDigest: policy.PolicyDigest,
					Result:       v1beta1.ProbeResultPassing,
				},
			}
			storedMap.Spec.Entries = append([]v1beta1.TrafficMapEntry{other}, storedMap.Spec.Entries...)
		}, wantIndex: 1},
	})
	t.Run("returned result is a copy of the stored entry", func(t *testing.T) {
		persisted := newPersistedProbeMap(t, policy.PolicyDigest)
		identity := newPersistedProbeIdentity(policy.PolicyDigest)
		want := persisted.Spec.Entries[0].Probe.DeepCopy()
		got := persistedProbe(persisted, identity)
		if got == nil || got.LastProbeTime == nil {
			t.Fatal("expected a stored result with a probe time")
		}
		got.Message = "changed by the caller"
		got.LastProbeTime.Time = got.LastProbeTime.Add(time.Hour)
		again := persistedProbe(persisted, identity)
		if difference := cmp.Diff(want, again); difference != "" {
			t.Fatalf("second persistedProbe() (-want +got):\n%s", difference)
		}
	})
}
