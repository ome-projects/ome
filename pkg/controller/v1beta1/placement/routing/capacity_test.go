package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	kptr "k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func testCapacityTarget(cluster, endpoint string) Target {
	return Target{
		OwnerUID: "owner-uid",
		Map:      capacityTestMap,
		Cluster:  cluster,
		URL:      endpoint,
	}
}

func testCapacityRequest(policy ResolvedCapacityPolicy, targets ...Target) CapacityReconcileRequest {
	return CapacityReconcileRequest{
		OwnerUID: "owner-uid",
		Map:      capacityTestMap,
		Policy:   policy,
		Targets:  targets,
	}
}

// capacityServer serves a fixed body, so each test states exactly the report
// shape it is exercising.
func capacityServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/capacity" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func freshReport(servable float64) string {
	b, _ := json.Marshal(CapacityReport{Servable: kptr.To(int32(servable)), ObservedAt: capacityTestNow})
	return string(b)
}

func TestNewCapacityPoller_NilDependencyOrNonPositiveBound_ReturnsError(t *testing.T) {
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	client := NewObserverClient()
	clk := clocktesting.NewFakeClock(capacityTestNow)
	tests := []struct {
		name       string
		executor   *ObserverExecutor
		client     *http.Client
		clock      clock.Clock
		maxBytes   int64
		wantErrSub string
	}{
		{"nil executor", nil, client, clk, 1, "executor is nil"},
		{"nil client", executor, nil, clk, 1, "client is nil"},
		{"nil clock", executor, client, nil, 1, "clock is nil"},
		{"zero response bound", executor, client, clk, 0, "must be positive"},
		{"negative response bound", executor, client, clk, -1, "must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewCapacityPoller(tt.executor, tt.client, tt.clock, tt.maxBytes)
			if err == nil || !strings.Contains(err.Error(), tt.wantErrSub) {
				t.Fatalf("NewCapacityPoller() error = %v, want containing %q", err, tt.wantErrSub)
			}
		})
	}
}

func TestCapacityPoller_AcceptsAFreshReport(t *testing.T) {
	srv := capacityServer(t, http.StatusOK, freshReport(3))
	p := newTestPoller(t)
	config := testCapacityConfig()

	got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", srv.URL), config)
	if got == nil {
		t.Fatalf("the poll returned no report: %s", reason)
	}
	if *got != 3 {
		t.Fatalf("servable = %v, want 3", *got)
	}
	if reason != "" {
		t.Fatalf("reason = %q, want empty on an accepted report", reason)
	}
}

func TestCapacityPoller_AcceptsAReportOfZero(t *testing.T) {
	// Zero is a real signal ("I can serve nothing"), not an absent report. The
	// ceiling drives the cluster's weight to 0, which is the point.
	srv := capacityServer(t, http.StatusOK, freshReport(0))
	p := newTestPoller(t)

	got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", srv.URL), testCapacityConfig())
	if got == nil {
		t.Fatalf("a report of zero was discarded: %s", reason)
	}
	if *got != 0 {
		t.Fatalf("servable = %v, want 0", *got)
	}
}

func TestCapacityPoller_CeilingReadsOnlyTheServableField(t *testing.T) {
	// The weight field belongs to Reported mode. A value of another type there
	// must not cost a Ceiling consumer the count it reads.
	body := fmt.Sprintf(`{"servable":3,"weight":"n/a","observedAt":%q}`, capacityTestNow.Format(time.RFC3339Nano))
	srv := capacityServer(t, http.StatusOK, body)
	p := newTestPoller(t)

	got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", srv.URL), testCapacityConfig())
	if got == nil {
		t.Fatalf("report discarded: %s", reason)
	}
	if *got != 3 {
		t.Fatalf("servable = %v, want 3", *got)
	}
}

func TestCapacityPoller_FailsOpenOnEveryBadAnswer(t *testing.T) {
	// Every one of these must leave the control-plane plan standing. Fail-closed
	// would turn a control-plane-to-data-plane blip into a fleet-wide cutoff,
	// and a malformed or stale number must never be able to black-hole a cluster.
	stale, _ := json.Marshal(CapacityReport{Servable: kptr.To(int32(2)), ObservedAt: capacityTestNow.Add(-time.Hour)})
	future, _ := json.Marshal(CapacityReport{Servable: kptr.To(int32(2)), ObservedAt: capacityTestNow.Add(time.Hour)})
	negative, _ := json.Marshal(CapacityReport{Servable: kptr.To(int32(-1)), ObservedAt: capacityTestNow})
	noStamp, _ := json.Marshal(CapacityReport{Servable: kptr.To(int32(2))})
	missingServable := fmt.Sprintf(`{"observedAt":%q}`, capacityTestNow.Format(time.RFC3339Nano))
	nullServable := fmt.Sprintf(`{"servable":null,"observedAt":%q}`, capacityTestNow.Format(time.RFC3339Nano))
	weight := 2.5
	reportedOnly, _ := json.Marshal(CapacityReport{Weight: &weight, ObservedAt: capacityTestNow})

	tests := []struct {
		name   string
		status int
		body   string
	}{
		{"non-200 response", http.StatusServiceUnavailable, freshReport(2)},
		{"unparsable body", http.StatusOK, "not json"},
		{"stale report beyond maxAge", http.StatusOK, string(stale)},
		{"future report timestamp", http.StatusOK, string(future)},
		{"negative servable count", http.StatusOK, string(negative)},
		{"report with no observedAt stamp", http.StatusOK, string(noStamp)},
		{"report with missing servable", http.StatusOK, missingServable},
		{"report with null servable", http.StatusOK, nullServable},
		// A report built for Reported mode carries no count, so it cannot read
		// as a ceiling of zero.
		{"report written for Reported mode", http.StatusOK, string(reportedOnly)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := capacityServer(t, tt.status, tt.body)
			p := newTestPoller(t)
			got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", srv.URL), testCapacityConfig())
			if got != nil {
				t.Fatalf("report = %v, want nil (fail open to the plan)", *got)
			}
			if reason == "" {
				t.Fatal("fell open with no reason; an operator cannot tell this from agreement with the plan")
			}
		})
	}
}

type capacityBodyAfterCancel struct {
	ctx    context.Context
	body   []byte
	offset int
}

func (b *capacityBodyAfterCancel) Read(dst []byte) (int, error) {
	if b.offset == 0 {
		<-b.ctx.Done()
	}
	if b.offset == len(b.body) {
		return 0, io.EOF
	}
	n := copy(dst, b.body[b.offset:])
	b.offset += n
	return n, nil
}

func TestCapacityPoller_ResponseCompletingAfterDeadlineFallsOpen(t *testing.T) {
	client := &http.Client{Transport: roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body: io.NopCloser(&capacityBodyAfterCancel{
				ctx:  request.Context(),
				body: []byte(freshReport(3)),
			}),
			Header: make(http.Header),
		}, nil
	})}
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	poller := newTestPollerWithRuntime(
		t,
		executor,
		client,
		clocktesting.NewFakeClock(capacityTestNow),
		testCapacityMaxResponseBytes,
	)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	reported, _, reason := poller.pollOneDetailed(ctx, testCapacityTarget("cluster-a", "https://cluster-a.example"), testCapacityConfig())
	if reported != nil {
		t.Fatalf("late response produced report %v, want nil", *reported)
	}
	if !strings.Contains(reason, context.DeadlineExceeded.Error()) {
		t.Fatalf("late response reason = %q, want deadline error", reason)
	}
}

func TestCapacityPoller_UnreachableEndpointFallsOpen(t *testing.T) {
	srv := capacityServer(t, http.StatusOK, freshReport(2))
	url := srv.URL
	srv.Close()

	p := newTestPoller(t)
	got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", url), testCapacityConfig())
	if got != nil {
		t.Fatalf("report = %v from an unreachable endpoint, want nil", *got)
	}
	if reason == "" {
		t.Fatal("unreachable endpoint produced no reason")
	}
}

func TestCapacityPoller_ReportedIsNilWhenPollingIsOff(t *testing.T) {
	off := newTestPoller(t)
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example")
	disabled := ResolvedCapacityPolicy{}
	if r := off.Reported(tgt, disabled); r != nil {
		t.Fatalf("Reported with polling off = %v, want nil", *r)
	}
	if reason := off.FellOpen(tgt, disabled); reason != "" {
		t.Fatalf("FellOpen with polling off = %q, want empty", reason)
	}
	var nilPoller *CapacityPoller
	if r := nilPoller.Reported(tgt, testCapacityPolicy(t, testCapacityConfig())); r != nil {
		t.Fatalf("Reported on nil poller = %v, want nil", *r)
	}
}

func TestCapacityPoller_RecordDetectsCeilingOrFallbackReasonChanges(t *testing.T) {
	p := newTestPoller(t)
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example")
	policy := testCapacityPolicy(t, singleSampleConfig())
	two, three := float64(2), float64(3)

	if !p.record(tgt, policy, &two, "") {
		t.Fatal("first report should count as a change")
	}
	if p.record(tgt, policy, &two, "") {
		t.Fatal("an unchanged report was marked as a state change")
	}
	if !p.record(tgt, policy, &three, "") {
		t.Fatal("a changed report was not marked as a state change")
	}
	// A cluster that stops reporting releases its ceiling, which changes the
	// projected weights.
	if !p.record(tgt, policy, nil, "capacity endpoint unreachable") {
		t.Fatal("losing a report was not marked as a state change")
	}
	if p.record(tgt, policy, nil, "capacity endpoint unreachable") {
		t.Fatal("an unchanged fallback was marked as a state change")
	}
	if !p.record(tgt, policy, nil, "capacity report is stale") {
		t.Fatal("a changed fallback reason was not marked as a state change")
	}
	if reason := p.FellOpen(tgt, policy); reason != "capacity report is stale" {
		t.Fatalf("FellOpen() = %q, want latest failure reason", reason)
	}
}

func TestCapacityPoller_FirstAcceptedSampleExplainsPendingQuorum(t *testing.T) {
	p := newTestPoller(t)
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example")
	policy := testCapacityPolicy(t, testCapacityConfig())
	two := float64(2)

	if !p.record(tgt, policy, &two, "") {
		t.Fatal("first below-quorum sample did not report its new fallback reason")
	}
	if got := p.Reported(tgt, policy); got != nil {
		t.Fatalf("Reported() = %v, want nil before quorum", *got)
	}
	if reason := p.FellOpen(tgt, policy); !strings.Contains(reason, "awaiting quorum (1/2 accepted samples)") {
		t.Fatalf("FellOpen() = %q, want a nonempty pending-quorum reason", reason)
	}
}

func TestCapacityPoller_StateIdentityIncludesOwnerMapClusterURLAndPolicy(t *testing.T) {
	p := newTestPoller(t)
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example/base")
	policy := testCapacityPolicy(t, singleSampleConfig())
	two := float64(2)
	p.record(tgt, policy, &two, "")

	tests := []struct {
		name   string
		mutate func(*Target)
	}{
		{"owner UID", func(other *Target) { other.OwnerUID = "replacement-owner" }},
		{"map namespace", func(other *Target) { other.Map.Namespace = "other-namespace" }},
		{"map name", func(other *Target) { other.Map.Name = "other-map" }},
		{"cluster", func(other *Target) { other.Cluster = "cluster-b" }},
		{"URL", func(other *Target) { other.URL = "https://other.example/base" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			other := tgt
			tt.mutate(&other)
			if got := p.Reported(other, policy); got != nil {
				t.Fatalf("Reported() for different %s = %v, want nil", tt.name, *got)
			}
		})
	}

	equivalent := tgt
	equivalent.URL = "https://cluster-a.example/base/"
	if got := p.Reported(equivalent, policy); got == nil || *got != 2 {
		t.Fatalf("Reported() for canonically equivalent URL = %v, want 2", got)
	}
	probeChanged := tgt
	probeChanged.PolicyDigest = "sha256:" + strings.Repeat("a", 64)
	if got := p.Reported(probeChanged, policy); got == nil || *got != 2 {
		t.Fatalf("Reported() after unrelated probe policy change = %v, want 2", got)
	}
	changedConfig := policy.Capacity
	changedConfig.Period *= 2
	changedPolicy := testCapacityPolicy(t, changedConfig)
	if got := p.Reported(tgt, changedPolicy); got != nil {
		t.Fatalf("Reported() for different policy = %v, want nil", *got)
	}
}

func TestCapacityPoller_LateGenerationAndForgetCannotRecreateState(t *testing.T) {
	p := newTestPoller(t)
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example")
	policy := testCapacityPolicy(t, singleSampleConfig())
	request := testCapacityRequest(policy, tgt)
	first := p.prepare(request, []Target{tgt})
	p.Forget(tgt.Map)
	second := p.prepare(request, []Target{tgt})
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("prepared work lengths = %v, %v; want 1, 1", len(first), len(second))
	}

	two, nine := float64(2), float64(9)
	if !p.recordCurrent(second[0].key, second[0].generation, policy.Capacity, &nine, capacityTestNow, "") {
		t.Fatal("current generation was not recorded")
	}
	if p.recordCurrent(first[0].key, first[0].generation, policy.Capacity, &two, capacityTestNow, "") {
		t.Fatal("late predecessor generation was accepted")
	}
	if got := p.Reported(tgt, policy); got == nil || *got != 9 {
		t.Fatalf("Reported() after late predecessor = %v, want current value 9", got)
	}
	p.Forget(tgt.Map)
	if p.recordCurrent(second[0].key, second[0].generation, policy.Capacity, &two, capacityTestNow, "") {
		t.Fatal("completion after Forget recreated state")
	}
	if got := p.Reported(tgt, policy); got != nil {
		t.Fatalf("Reported() after Forget = %v, want nil", *got)
	}
}

func TestCapacityPoller_ForgetRemovesOnlyOneTrafficMap(t *testing.T) {
	p := newTestPoller(t)
	policy := testCapacityPolicy(t, singleSampleConfig())
	first := testCapacityTarget("cluster-a", "https://cluster-a.example")
	second := testCapacityTarget("cluster-b", "https://cluster-b.example")
	second.Map = types.NamespacedName{Namespace: "other", Name: "service"}
	one := float64(1)
	two := float64(2)
	p.record(first, policy, &one, "")
	p.record(second, policy, &two, "")

	p.Forget(first.Map)

	if got := p.Reported(first, policy); got != nil {
		t.Fatalf("first Reported after Forget = %v, want nil", *got)
	}
	if got := p.Reported(second, policy); got == nil || *got != two {
		t.Fatalf("second Reported after Forget = %v, want %v", got, two)
	}
}

func TestCapacityConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*CapacityConfig)
		wantErr bool
	}{
		{"fully configured is valid", func(*CapacityConfig) {}, false},
		{"disabled is valid", func(c *CapacityConfig) { *c = CapacityConfig{} }, false},
		{"relative path rejected", func(c *CapacityConfig) { c.Path = "capacity" }, true},
		{"missing method rejected", func(c *CapacityConfig) { c.Method = "" }, true},
		{"missing format rejected", func(c *CapacityConfig) { c.Format = "" }, true},
		{"unsafe method rejected", func(c *CapacityConfig) { c.Method = "DELETE" }, true},
		{"zero samples rejected", func(c *CapacityConfig) { c.Samples = 0 }, true},
		{"zero quorum rejected", func(c *CapacityConfig) { c.Quorum = 0 }, true},
		{"zero period rejected", func(c *CapacityConfig) { c.Period = 0 }, true},
		{"zero timeout rejected", func(c *CapacityConfig) { c.Timeout = 0 }, true},
		// Overlapping requests would pile up until the effective poll rate
		// silently stopped matching the configured one.
		{"timeout >= period rejected", func(c *CapacityConfig) { c.Timeout = c.Period }, true},
		// Without a bound the staleness guard can never fire.
		{"zero maxAge rejected", func(c *CapacityConfig) { c.MaxAge = 0 }, true},
		// Every report would age out before the next poll, flapping the ceiling.
		{"maxAge < period rejected", func(c *CapacityConfig) { c.MaxAge = c.Period / 2 }, true},
		{"maxAge shorter than quorum window rejected", func(c *CapacityConfig) { c.MaxAge = c.Period }, true},
		{"maxAge equal to quorum window accepted", func(c *CapacityConfig) { c.MaxAge = time.Duration(c.quorum()) * c.Period }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testCapacityConfig()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want an error for %+v", cfg)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

func TestProbeConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*ProbeConfig)
		wantErr bool
	}{
		{"fully configured is valid", func(*ProbeConfig) {}, false},
		{"disabled is valid", func(c *ProbeConfig) { *c = ProbeConfig{} }, false},
		{"relative path rejected", func(c *ProbeConfig) { c.Path = "health" }, true},
		{"missing method rejected", func(c *ProbeConfig) { c.Method = "" }, true},
		{"unsafe method rejected", func(c *ProbeConfig) { c.Method = "CONNECT" }, true},
		{"missing accept statuses rejected", func(c *ProbeConfig) { c.AcceptStatuses = nil }, true},
		{"missing gate statuses rejected", func(c *ProbeConfig) { c.GateStatuses = nil }, true},
		{"invalid accept status rejected", func(c *ProbeConfig) { c.AcceptStatuses = []int{99} }, true},
		{"invalid gate status rejected", func(c *ProbeConfig) { c.GateStatuses = []int{600} }, true},
		{"authentication failure cannot gate", func(c *ProbeConfig) { c.GateStatuses = []int{401} }, true},
		{"authorization failure cannot gate", func(c *ProbeConfig) { c.GateStatuses = []int{403} }, true},
		{"overload cannot gate", func(c *ProbeConfig) { c.GateStatuses = []int{429} }, true},
		// An ambiguous status has no defined verdict, so the policy would
		// depend on list order rather than on the operator's intent.
		{"status in both lists rejected", func(c *ProbeConfig) { c.GateStatuses = append(c.GateStatuses, 200) }, true},
		{"zero period rejected", func(c *ProbeConfig) { c.Period = 0 }, true},
		{"zero timeout rejected", func(c *ProbeConfig) { c.Timeout = 0 }, true},
		{"timeout >= period rejected", func(c *ProbeConfig) { c.Timeout = c.Period }, true},
		{"zero failure threshold rejected", func(c *ProbeConfig) { c.FailureThreshold = 0 }, true},
		{"zero success threshold rejected", func(c *ProbeConfig) { c.SuccessThreshold = 0 }, true},
		{"missing all-failed policy rejected", func(c *ProbeConfig) { c.AllFailedPolicy = "" }, true},
		{"unknown all-failed policy rejected", func(c *ProbeConfig) { c.AllFailedPolicy = "DropEverything" }, true},
		{"drain all-failed policy is valid", func(c *ProbeConfig) { c.AllFailedPolicy = AllFailedPolicyDrain }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testProbeConfig()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want an error for %+v", cfg)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

func TestConfig_ValidateHonorsInstallationGate(t *testing.T) {
	tests := []struct {
		name   string
		config Config
	}{
		{
			name: "invalid probe is inert",
			config: Config{Probe: func() ProbeConfig {
				probe := testProbeConfig()
				probe.Method = "DELETE"
				return probe
			}()},
		},
		{
			name: "unavailable capacity format is inert",
			config: Config{Capacity: func() CapacityConfig {
				capacity := testCapacityConfig()
				capacity.Format = CapacityFormat("Unavailable")
				return capacity
			}()},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			disabled := tt.config
			disabled.Enabled = false
			if err := disabled.Validate(); err != nil {
				t.Fatalf("disabled Validate() = %v, want nil", err)
			}

			enabled := tt.config
			enabled.Enabled = true
			if err := enabled.Validate(); err == nil {
				t.Fatal("enabled Validate() = nil, want staged configuration error")
			}
		})
	}
}

func TestAllocationSource_ReportBelowPlanOrNot_EndpointOrControlPlane(t *testing.T) {
	// Endpoint is claimed only when a report actually lowered the plan.
	// Attributing a control-plane number to the cluster would send an operator
	// looking at the wrong side of the system.
	two, nine := int32(2), int32(9)
	tests := []struct {
		name    string
		cluster ClusterCapacity
		want    string
	}{
		{"no report is control plane", ClusterCapacity{Allocated: 7}, "ControlPlane"},
		{"report above plan is control plane", ClusterCapacity{Allocated: 7, Reported: &nine}, "ControlPlane"},
		{"report equal to plan is control plane", ClusterCapacity{Allocated: 2, Reported: &two}, "ControlPlane"},
		{"report below plan is endpoint", ClusterCapacity{Allocated: 7, Reported: &two}, "Endpoint"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(allocationSource(tt.cluster)); got != tt.want {
				t.Fatalf("allocationSource() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCapacityPoller_BodyIsBounded(t *testing.T) {
	// A cluster streaming an unbounded body must not be able to exhaust
	// control-plane memory, and truncation must not be mistaken for decoding.
	body := freshReport(2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	p, err := NewCapacityPoller(
		executor,
		NewObserverClient(),
		clocktesting.NewFakeClock(capacityTestNow),
		int64(len(body)-1),
	)
	if err != nil {
		t.Fatalf("NewCapacityPoller() error = %v", err)
	}
	got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", srv.URL), testCapacityConfig())
	if got != nil {
		t.Fatalf("oversized body produced a report %v, want nil", *got)
	}
	if !strings.Contains(reason, "exceeds configured limit") {
		t.Fatalf("oversized body reason = %q, want configured-limit error", reason)
	}
}

func TestCapacityPoller_AcceptsBodyAtConfiguredLimit(t *testing.T) {
	body := freshReport(2)
	srv := capacityServer(t, http.StatusOK, string(body))
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	p, err := NewCapacityPoller(
		executor,
		NewObserverClient(),
		clocktesting.NewFakeClock(capacityTestNow),
		int64(len(body)),
	)
	if err != nil {
		t.Fatalf("NewCapacityPoller() error = %v", err)
	}

	got, _, reason := p.pollOneDetailed(context.Background(), testCapacityTarget("cluster-a", srv.URL), testCapacityConfig())
	if got == nil || *got != 2 {
		t.Fatalf("report at exact limit = %v, want 2; reason = %q", got, reason)
	}
}

func TestCapacityPollerReconcile_CalledEarlyLateOrOverdue_PollsOnlyWhenDue(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(freshReport(3)))
	}))
	defer server.Close()

	clk := clocktesting.NewFakeClock(capacityTestNow)
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	poller := newTestPollerWithRuntime(t, executor, NewObserverClient(), clk, testCapacityMaxResponseBytes)
	policy := testCapacityPolicy(t, singleSampleConfig())
	target := testCapacityTarget("cluster-a", server.URL)
	request := testCapacityRequest(policy, target)

	delay, err := poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if delay != policy.Capacity.Period || requests.Load() != 1 {
		t.Fatalf("first delay/requests = %s/%v, want %s/1", delay, requests.Load(), policy.Capacity.Period)
	}

	delay, err = poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("early Reconcile() error = %v", err)
	}
	if delay != policy.Capacity.Period || requests.Load() != 1 {
		t.Fatalf("early delay/requests = %s/%v, want %s/1", delay, requests.Load(), policy.Capacity.Period)
	}

	clk.Step(policy.Capacity.Period - time.Millisecond)
	delay, err = poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("near-deadline Reconcile() error = %v", err)
	}
	if delay != time.Millisecond || requests.Load() != 1 {
		t.Fatalf("near-deadline delay/requests = %s/%v, want %s/1", delay, requests.Load(), time.Millisecond)
	}

	clk.Step(time.Millisecond)
	delay, err = poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("due Reconcile() error = %v", err)
	}
	if delay != policy.Capacity.Period || requests.Load() != 2 {
		t.Fatalf("due delay/requests = %s/%v, want %s/2", delay, requests.Load(), policy.Capacity.Period)
	}

	clk.Step(5 * policy.Capacity.Period / 2)
	delay, err = poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("overdue Reconcile() error = %v", err)
	}
	if delay != policy.Capacity.Period/2 || requests.Load() != 3 {
		t.Fatalf("overdue delay/requests = %s/%v, want %s/3", delay, requests.Load(), policy.Capacity.Period/2)
	}
}

func TestCapacityPollerReconcile_ReportAgesOutBeforeNextPoll_DropsItAsStale(t *testing.T) {
	var requests atomic.Int32
	observedAt := capacityTestNow.Add(-25 * time.Second)
	body, err := json.Marshal(CapacityReport{Servable: kptr.To(int32(3)), ObservedAt: observedAt})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write(body)
	}))
	defer server.Close()

	config := singleSampleConfig()
	config.Period = 10 * time.Second
	config.Timeout = time.Second
	config.MaxAge = 30 * time.Second
	policy := testCapacityPolicy(t, config)
	clk := clocktesting.NewFakeClock(capacityTestNow)
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	poller := newTestPollerWithRuntime(t, executor, NewObserverClient(), clk, testCapacityMaxResponseBytes)
	target := testCapacityTarget("cluster-a", server.URL)
	request := testCapacityRequest(policy, target)

	delay, err := poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if delay != 5*time.Second || requests.Load() != 1 {
		t.Fatalf("first delay/requests = %s/%v, want 5s/1", delay, requests.Load())
	}
	if got := poller.Reported(target, policy); got == nil || *got != 3 {
		t.Fatalf("Reported() before expiry = %v, want 3", got)
	}

	clk.Step(5 * time.Second)
	delay, err = poller.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("expiry Reconcile() error = %v", err)
	}
	if delay != 5*time.Second || requests.Load() != 1 {
		t.Fatalf("expiry delay/requests = %s/%v, want 5s/1", delay, requests.Load())
	}
	if got := poller.Reported(target, policy); got != nil {
		t.Fatalf("Reported() at expiry = %v, want nil", *got)
	}
	if reason := poller.FellOpen(target, policy); !strings.Contains(reason, "stale") {
		t.Fatalf("FellOpen() at expiry = %q, want stale-report reason", reason)
	}
}

func TestCapacityPoller_OneSampleOfThreeAgesOut_KeepsQuorumFromTheRest(t *testing.T) {
	config := testCapacityConfig()
	config.Period = 10 * time.Second
	config.Timeout = time.Second
	config.Samples = 3
	config.Quorum = 2
	config.MaxAge = 30 * time.Second
	policy := testCapacityPolicy(t, config)
	poller := newTestPoller(t)
	target := testCapacityTarget("cluster-a", "https://cluster-a.example")

	one, two, nine := float64(1), float64(2), float64(9)
	poller.recordAt(target, policy, &one, capacityTestNow.Add(-29*time.Second), "")
	poller.recordAt(target, policy, &two, capacityTestNow, "")
	poller.recordAt(target, policy, &nine, capacityTestNow, "")
	if got := poller.Reported(target, policy); got == nil || *got != 2 {
		t.Fatalf("Reported() before sample expiry = %v, want 2", got)
	}

	poller.Clock.(*clocktesting.FakeClock).Step(time.Second)
	if got := poller.Reported(target, policy); got == nil || *got != 9 {
		t.Fatalf("Reported() after oldest sample expired = %v, want 9", got)
	}
	if reason := poller.FellOpen(target, policy); reason != "" {
		t.Fatalf("FellOpen() with a fresh quorum = %q, want empty", reason)
	}
}

func TestCapacityPollerReconcile_TwoServicesPolled_KeepsSchedulesAndQuorumsApart(t *testing.T) {
	var firstRequests, secondRequests atomic.Int32
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firstRequests.Add(1)
		_, _ = w.Write([]byte(freshReport(8)))
	}))
	defer firstServer.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondRequests.Add(1)
		_, _ = w.Write([]byte(freshReport(1)))
	}))
	defer secondServer.Close()

	clk := clocktesting.NewFakeClock(capacityTestNow)
	executor, _, _ := startTestObserverExecutor(t, 2, 2)
	poller := newTestPollerWithRuntime(t, executor, NewObserverClient(), clk, testCapacityMaxResponseBytes)
	firstPolicy := testCapacityPolicy(t, singleSampleConfig())
	secondConfig := testCapacityConfig()
	secondConfig.Period = 3 * time.Second
	secondConfig.Samples = 2
	secondConfig.Quorum = 2
	secondPolicy := testCapacityPolicy(t, secondConfig)
	firstTarget := testCapacityTarget("cluster-a", firstServer.URL)
	secondTarget := Target{
		OwnerUID: "second-owner",
		Map:      types.NamespacedName{Namespace: "team-b", Name: "secondary-service"},
		Cluster:  "cluster-b",
		URL:      secondServer.URL,
	}
	firstRequest := testCapacityRequest(firstPolicy, firstTarget)
	secondRequest := CapacityReconcileRequest{
		OwnerUID: secondTarget.OwnerUID,
		Map:      secondTarget.Map,
		Policy:   secondPolicy,
		Targets:  []Target{secondTarget},
	}

	if _, err := poller.Reconcile(context.Background(), firstRequest); err != nil {
		t.Fatalf("first service Reconcile() error = %v", err)
	}
	if _, err := poller.Reconcile(context.Background(), secondRequest); err != nil {
		t.Fatalf("second service Reconcile() error = %v", err)
	}
	if got := poller.Reported(firstTarget, firstPolicy); got == nil || *got != 8 {
		t.Fatalf("first service Reported() = %v, want 8", got)
	}
	if got := poller.Reported(secondTarget, secondPolicy); got != nil {
		t.Fatalf("second service Reported() = %v before quorum, want nil", *got)
	}
	if reason := poller.FellOpen(secondTarget, secondPolicy); !strings.Contains(reason, "awaiting quorum (1/2") {
		t.Fatalf("second service FellOpen() = %q, want pending quorum", reason)
	}

	clk.Step(time.Second)
	if _, err := poller.Reconcile(context.Background(), firstRequest); err != nil {
		t.Fatalf("due first service Reconcile() error = %v", err)
	}
	delay, err := poller.Reconcile(context.Background(), secondRequest)
	if err != nil {
		t.Fatalf("early second service Reconcile() error = %v", err)
	}
	if firstRequests.Load() != 2 || secondRequests.Load() != 1 || delay != 2*time.Second {
		t.Fatalf("independent requests/delay = %v/%v/%s, want 2/1/%s",
			firstRequests.Load(), secondRequests.Load(), delay, 2*time.Second)
	}

	clk.Step(2 * time.Second)
	if _, err := poller.Reconcile(context.Background(), secondRequest); err != nil {
		t.Fatalf("due second service Reconcile() error = %v", err)
	}
	if got := poller.Reported(secondTarget, secondPolicy); got == nil || *got != 1 {
		t.Fatalf("second service Reported() after quorum = %v, want 1", got)
	}
	if firstRequests.Load() != 2 || secondRequests.Load() != 2 {
		t.Fatalf("independent final requests = %v/%v, want 2/2", firstRequests.Load(), secondRequests.Load())
	}
}

func TestCapacityPollerReconcile_PolicyChanges_DropsOldSamplesAndRebuildsQuorum(t *testing.T) {
	var servable atomic.Int32
	servable.Store(2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(freshReport(float64(servable.Load()))))
	}))
	defer server.Close()

	clk := clocktesting.NewFakeClock(capacityTestNow)
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	poller := newTestPollerWithRuntime(t, executor, NewObserverClient(), clk, testCapacityMaxResponseBytes)
	oldPolicy := testCapacityPolicy(t, testCapacityConfig())
	target := testCapacityTarget("cluster-a", server.URL)
	request := testCapacityRequest(oldPolicy, target)
	if _, err := poller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("initial Reconcile() error = %v", err)
	}
	if got := poller.Reported(target, oldPolicy); got != nil {
		t.Fatalf("first old-policy Reported() = %v before quorum, want nil", *got)
	}
	clk.Step(oldPolicy.Capacity.Period)
	if _, err := poller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("second old-policy Reconcile() error = %v", err)
	}
	if got := poller.Reported(target, oldPolicy); got == nil || *got != 2 {
		t.Fatalf("initial Reported() = %v, want 2", got)
	}

	changedConfig := oldPolicy.Capacity
	changedConfig.Period *= 2
	changedPolicy := testCapacityPolicy(t, changedConfig)
	if changedPolicy.PolicyDigest == oldPolicy.PolicyDigest {
		t.Fatal("capacity policy digest did not change with the effective period")
	}
	servable.Store(9)
	request.Policy = changedPolicy
	if _, err := poller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("changed-policy Reconcile() error = %v", err)
	}
	if got := poller.Reported(target, oldPolicy); got != nil {
		t.Fatalf("old-policy Reported() = %v after reset, want nil", *got)
	}
	if got := poller.Reported(target, changedPolicy); got != nil {
		t.Fatalf("changed-policy Reported() = %v before new quorum, want nil", *got)
	}
	if reason := poller.FellOpen(target, changedPolicy); !strings.Contains(reason, "awaiting quorum (1/2") {
		t.Fatalf("changed-policy FellOpen() = %q, want pending new-policy quorum", reason)
	}
	clk.Step(changedPolicy.Capacity.Period)
	if _, err := poller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("second changed-policy Reconcile() error = %v", err)
	}
	if got := poller.Reported(target, changedPolicy); got == nil || *got != 9 {
		t.Fatalf("changed-policy Reported() after new quorum = %v, want 9", got)
	}
}

func TestCapacityPollerReconcile_NoTargetsOrDisabledPolicy_PrunesOnlyThatMap(t *testing.T) {
	policy := testCapacityPolicy(t, singleSampleConfig())
	first := testCapacityTarget("cluster-a", "https://cluster-a.example")
	second := Target{
		OwnerUID: "second-owner",
		Map:      types.NamespacedName{Namespace: "team-b", Name: "secondary-service"},
		Cluster:  "cluster-b",
		URL:      "https://cluster-b.example",
	}

	for _, tt := range []struct {
		name   string
		policy ResolvedCapacityPolicy
	}{
		{name: "empty target set", policy: policy},
		{name: "disabled policy", policy: ResolvedCapacityPolicy{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			poller := newTestPoller(t)
			one, two := float64(1), float64(2)
			poller.record(first, policy, &one, "")
			poller.record(second, policy, &two, "")

			request := testCapacityRequest(tt.policy)
			if delay, err := poller.Reconcile(context.Background(), request); err != nil || delay != 0 {
				t.Fatalf("Reconcile() delay/error = %s/%v, want 0/nil", delay, err)
			}
			if got := poller.Reported(first, policy); got != nil {
				t.Fatalf("requested-map Reported() = %v after pruning, want nil", *got)
			}
			if got := poller.Reported(second, policy); got == nil || *got != 2 {
				t.Fatalf("independent-map Reported() = %v after pruning, want 2", got)
			}
		})
	}
}

func TestCapacityPollerReconcile_NilOrInconsistentRequest_ReturnsError(t *testing.T) {
	policy := testCapacityPolicy(t, singleSampleConfig())
	validTarget := testCapacityTarget("cluster-a", "https://cluster-a.example")
	poller := newTestPoller(t)

	if _, err := (*CapacityPoller)(nil).Reconcile(context.Background(), testCapacityRequest(policy, validTarget)); err == nil {
		t.Fatal("nil poller Reconcile() error = nil")
	}
	//nolint:staticcheck // verifies that the public boundary rejects a nil context
	if _, err := poller.Reconcile(nil, testCapacityRequest(policy, validTarget)); err == nil {
		t.Fatal("nil-context Reconcile() error = nil")
	}

	tests := []struct {
		name   string
		mutate func(*CapacityReconcileRequest)
	}{
		{name: "empty request owner UID", mutate: func(request *CapacityReconcileRequest) { request.OwnerUID = "" }},
		{name: "empty request map name", mutate: func(request *CapacityReconcileRequest) { request.Map.Name = "" }},
		{name: "empty request map namespace", mutate: func(request *CapacityReconcileRequest) { request.Map.Namespace = "" }},
		{name: "invalid policy", mutate: func(request *CapacityReconcileRequest) {
			request.Policy.Capacity.Timeout = request.Policy.Capacity.Period
		}},
		{name: "mismatched policy digest", mutate: func(request *CapacityReconcileRequest) {
			request.Policy.PolicyDigest = "sha256:" + strings.Repeat("0", 64)
		}},
		{name: "empty target owner UID", mutate: func(request *CapacityReconcileRequest) { request.Targets[0].OwnerUID = "" }},
		{name: "mismatched target owner UID", mutate: func(request *CapacityReconcileRequest) { request.Targets[0].OwnerUID = "other" }},
		{name: "empty target map", mutate: func(request *CapacityReconcileRequest) {
			request.Targets[0].Map = types.NamespacedName{}
		}},
		{name: "mismatched target map", mutate: func(request *CapacityReconcileRequest) { request.Targets[0].Map.Name = "other" }},
		{name: "empty target cluster", mutate: func(request *CapacityReconcileRequest) { request.Targets[0].Cluster = "" }},
		{name: "duplicate target cluster", mutate: func(request *CapacityReconcileRequest) {
			request.Targets = append(request.Targets, request.Targets[0])
		}},
		{name: "invalid target URL", mutate: func(request *CapacityReconcileRequest) { request.Targets[0].URL = "/relative" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := testCapacityRequest(policy, validTarget)
			tt.mutate(&request)
			if _, err := poller.Reconcile(context.Background(), request); err == nil {
				t.Fatal("Reconcile() error = nil")
			}
		})
	}
}

func TestCapacityPollerReconcile_PollReturnsHTTP503_DropsReportWithReason(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte(freshReport(3)))
	}))
	defer server.Close()

	config := singleSampleConfig()
	policy := testCapacityPolicy(t, config)
	clk := clocktesting.NewFakeClock(capacityTestNow)
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	poller := newTestPollerWithRuntime(t, executor, NewObserverClient(), clk, testCapacityMaxResponseBytes)
	target := testCapacityTarget("cluster-a", server.URL)
	request := testCapacityRequest(policy, target)
	if _, err := poller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("successful Reconcile() error = %v", err)
	}
	if got := poller.Reported(target, policy); got == nil || *got != 3 {
		t.Fatalf("successful Reported() = %v, want 3", got)
	}

	status.Store(http.StatusServiceUnavailable)
	clk.Step(config.Period)
	if _, err := poller.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("failed-poll Reconcile() error = %v", err)
	}
	if got := poller.Reported(target, policy); got != nil {
		t.Fatalf("Reported() after failed poll = %v, want nil", *got)
	}
	if reason := poller.FellOpen(target, policy); !strings.Contains(reason, "HTTP 503") {
		t.Fatalf("FellOpen() = %q, want HTTP failure", reason)
	}
}

func TestCapacityPollerReconcile_MalformedCapacityPath_NoReportRetriesOnPeriod(t *testing.T) {
	config := singleSampleConfig()
	config.Path = "/%zz"
	policy := testCapacityPolicy(t, config)
	poller := newTestPoller(t)
	target := testCapacityTarget("cluster-a", "https://cluster-a.example")

	delay, err := poller.Reconcile(
		context.Background(), testCapacityRequest(policy, target),
	)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if delay != config.Period {
		t.Fatalf("Reconcile() delay = %s, want %s", delay, config.Period)
	}
	if got := poller.Reported(target, policy); got != nil {
		t.Fatalf("Reported() for malformed path = %v, want nil", *got)
	}
	if reason := poller.FellOpen(target, policy); !strings.Contains(reason, "request URL is invalid") {
		t.Fatalf("FellOpen() = %q, want invalid request URL", reason)
	}
}

func TestCapacityPollerReconcile_ExecutorNotRunning_NoRequestAndReasonRecorded(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(freshReport(3)))
	}))
	defer server.Close()

	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	poller := newTestPollerWithRuntime(
		t,
		executor,
		NewObserverClient(),
		clocktesting.NewFakeClock(capacityTestNow),
		testCapacityMaxResponseBytes,
	)
	policy := testCapacityPolicy(t, singleSampleConfig())
	target := testCapacityTarget("cluster-a", server.URL)
	delay, err := poller.Reconcile(context.Background(), testCapacityRequest(policy, target))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if delay != policy.Capacity.Period {
		t.Fatalf("Reconcile() delay = %s, want %s", delay, policy.Capacity.Period)
	}
	if requests.Load() != 0 {
		t.Fatalf("HTTP requests without a running executor = %v, want 0", requests.Load())
	}
	if got := poller.Reported(target, policy); got != nil {
		t.Fatalf("Reported() without a running executor = %v, want nil", *got)
	}
	if reason := poller.FellOpen(target, policy); !strings.Contains(reason, ErrObserverExecutorNotRunning.Error()) {
		t.Fatalf("FellOpen() = %q, want executor submission failure", reason)
	}
}

func TestCapacityConfig_ValidateFormats(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*CapacityConfig)
		wantErr bool
	}{
		{"format is required", func(c *CapacityConfig) { c.Format = "" }, true},
		{"explicit Report is valid", func(c *CapacityConfig) { c.Format = FormatReport }, false},
		// A format this build does not carry is a startup error, not a silent
		// fallback: ignoring it would drop the operator's intent and leave the
		// plan in force with no explanation.
		{"unregistered format rejected", func(c *CapacityConfig) { c.Format = "Bogus" }, true},
		// Report needs no format-specific settings, so an option here is either
		// a typo or a misunderstanding; either way it must not be ignored.
		{"options rejected for Report", func(c *CapacityConfig) {
			c.Options = map[string]string{"example": "1"}
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testCapacityConfig()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want error for %+v", cfg)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

func TestCapacityFormatRegistry_DefaultBuildCarriesOnlyTheBuiltIn(t *testing.T) {
	// A build that registers no additional formats carries exactly the
	// built-in one. Any other name here means an out-of-tree format registered
	// itself in this test binary.
	got := RegisteredCapacityFormats()
	if len(got) != 1 || got[0] != string(FormatReport) {
		t.Fatalf("default build registered %v, want only %q", got, FormatReport)
	}
}

func TestRegisterCapacityFormat_RejectsDuplicatesAndIncompletePlugins(t *testing.T) {
	// Two packages silently competing for one name would make the active
	// decoder depend on import order.
	if err := RegisterCapacityFormat(FormatReport, CapacityFormatPlugin{Decode: decodeReport}); err == nil {
		t.Fatal("re-registering an existing format succeeded, want an error")
	}
	if err := RegisterCapacityFormat("NoDecoder", CapacityFormatPlugin{}); err == nil {
		t.Fatal("registering a plugin with no Decode succeeded, want an error")
	}
	if err := RegisterCapacityFormat("", CapacityFormatPlugin{Decode: decodeReport}); err == nil {
		t.Fatal("registering an empty name succeeded, want an error")
	}
}

// feed pushes readings through the poller and returns the applied ceiling, or
// nil when the plan still stands.
func feed(t *testing.T, cfg CapacityConfig, readings ...float64) *float64 {
	t.Helper()
	// This helper exercises aggregation directly; scheduling is covered by the
	// reconcile tests above.
	p := &CapacityPoller{
		Clock: clocktesting.NewFakeClock(capacityTestNow),
		state: map[capacityKey]*capacityState{},
	}
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example")
	policy := testCapacityPolicy(t, cfg)
	for _, r := range readings {
		v := r
		p.record(tgt, policy, &v, "")
	}
	return p.Reported(tgt, policy)
}

func TestCapacityPoller_QuorumToleratesAMisbehavingReporter(t *testing.T) {
	// The control plane polls one address per cluster, so consecutive readings may
	// come from different reporters behind a balancer. A strict minimum would
	// let whichever reporter is broken set the ceiling alone -- and with a
	// round-robin balancer and a window at least as long as the replica count,
	// hold it there permanently. The quorum is what makes a low reading need
	// corroboration.
	cfg := testCapacityConfig() // Samples 10, Quorum 2.
	tests := []struct {
		name     string
		readings []float64
		want     *float64
	}{
		{
			// One reporter returning zero while the rest are healthy must not
			// set the ceiling.
			name:     "a single zero among healthy readings is ignored",
			readings: []float64{0, 7, 7, 7, 7},
			want:     ptr(float64(7)),
		},
		{
			// Filtering only zeros would miss this: a partially-synced reporter
			// returns a small non-zero figure, not nothing.
			name:     "a single low non-zero reading is ignored",
			readings: []float64{2, 7, 7, 7, 7},
			want:     ptr(float64(7)),
		},
		{
			// Corroborated, so believed -- the pessimist knows something.
			name:     "two agreeing low readings are believed",
			readings: []float64{3, 3, 7, 7, 7},
			want:     ptr(float64(3)),
		},
		{
			// One broken reporter plus one genuine pessimist: drop the outlier,
			// keep the pessimist.
			name:     "a broken reporter does not mask a real pessimist",
			readings: []float64{0, 3, 7, 7, 7},
			want:     ptr(float64(3)),
		},
		{
			// A cluster that really can serve nothing must still be able to say so.
			name:     "a unanimous zero is believed",
			readings: []float64{0, 0, 0, 0},
			want:     ptr(float64(0)),
		},
		{
			// Believing a drop takes exactly Quorum readings -- stated, so the
			// lag is predictable rather than emergent.
			name:     "a sustained drop is applied once corroborated",
			readings: []float64{9, 9, 4, 4},
			want:     ptr(float64(4)),
		},
		{
			// Anti-any-responder: a lucky high reading must not undo a ceiling
			// that corroborated readings already lowered.
			name:     "one high reading cannot raise a corroborated ceiling",
			readings: []float64{4, 4, 9},
			want:     ptr(float64(4)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := feed(t, cfg, tt.readings...)
			if got == nil || *got != *tt.want {
				g := "nil"
				if got != nil {
					g = fmt.Sprint(*got)
				}
				t.Fatalf("readings %v -> ceiling %s, want %v", tt.readings, g, *tt.want)
			}
		})
	}
}

func TestCapacityPoller_NoCeilingUntilCorroborated(t *testing.T) {
	// Before the quorum is reached the plan stands. A ceiling derived from
	// fewer readings than the quorum is exactly what the quorum prevents: the
	// first reading after startup could be the broken reporter's.
	cfg := testCapacityConfig()
	if got := feed(t, cfg, 0); got != nil {
		t.Fatalf("a lone reading set a ceiling of %v; the plan should still stand", *got)
	}
	if got := feed(t, cfg, 3); got != nil {
		t.Fatalf("a lone reading set a ceiling of %v; the plan should still stand", *got)
	}
}

func TestCapacityPoller_WindowAgesOutAStaleLow(t *testing.T) {
	// Bounded so a cluster recovers. An all-time minimum would pin it at its worst
	// reading forever.
	cfg := testCapacityConfig()
	cfg.Samples, cfg.Quorum = 3, 2
	if got := feed(t, cfg, 1, 1, 9, 9, 9); got == nil || *got != 9 {
		t.Fatalf("ceiling = %v after the low readings aged out, want 9", got)
	}
}

func TestCapacityPoller_FailedPollReleasesTheWindow(t *testing.T) {
	// Fail-open means the ceiling is released, so the window cannot survive --
	// retaining readings would keep constraining a cluster we can no longer see.
	cfg := testCapacityConfig()
	cfg.Samples, cfg.Quorum = 4, 2
	p := newTestPoller(t)
	tgt := testCapacityTarget("cluster-a", "https://cluster-a.example")
	policy := testCapacityPolicy(t, cfg)
	for _, v := range []float64{2, 2} {
		x := v
		p.record(tgt, policy, &x, "")
	}
	if got := p.Reported(tgt, policy); got == nil || *got != 2 {
		t.Fatalf("ceiling = %v before the failure, want 2", got)
	}
	p.record(tgt, policy, nil, "capacity endpoint unreachable")
	if got := p.Reported(tgt, policy); got != nil {
		t.Fatalf("ceiling = %v after a failed poll, want nil (fail open)", *got)
	}
	// And the old low readings must not come back with the next success.
	nine := float64(9)
	p.record(tgt, policy, &nine, "")
	if got := p.Reported(tgt, policy); got != nil {
		t.Fatalf("ceiling = %v from one reading after recovery, want nil until corroborated", *got)
	}
	p.record(tgt, policy, &nine, "")
	if got := p.Reported(tgt, policy); got == nil || *got != 9 {
		t.Fatalf("ceiling = %v after recovery, want 9 (stale lows must not persist)", got)
	}
}

func TestCapacityConfig_QuorumAndSamplesValidation(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*CapacityConfig)
		wantErr bool
	}{
		{"configured values are valid", func(*CapacityConfig) {}, false},
		{"explicit values are valid", func(c *CapacityConfig) { c.Samples, c.Quorum = 5, 3 }, false},
		{"negative samples rejected", func(c *CapacityConfig) { c.Samples = -1 }, true},
		{"negative quorum rejected", func(c *CapacityConfig) { c.Quorum = -1 }, true},
		// Unreachable quorum means no reading could ever lower a ceiling, so the
		// input would silently do nothing.
		{"quorum above samples rejected", func(c *CapacityConfig) { c.Samples, c.Quorum = 3, 4 }, true},
		{"quorum equal to samples is valid", func(c *CapacityConfig) { c.Samples, c.Quorum = 3, 3 }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testCapacityConfig()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want error for samples=%v quorum=%v", cfg.Samples, cfg.Quorum)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// The capacity poller records successful and failed observations.

// recordLocked folds one poll's outcome into a cluster's capacity state. A
// report without a timestamp is taken as observed now; one already past the
// maximum age is stale and counts as a failed poll; a fresh one drops the
// samples past their age, joins the window and is applied once the window
// holds quorum, which clears any reason the poll gave. A failed poll in
// Reported mode keeps the estimate of the fresh samples left; in Ceiling
// mode it releases the ceiling and the window. The poll's reason stands
// where it gave one, else the state says why nothing is applied. The
// answer is whether the applied value or the reason moved. One row per
// rule: the state before, the polls, and the state after.

// capacityRecordCall is one poll's outcome as the poller records it.
type capacityRecordCall struct {
	reported   *float64
	observedAt time.Time
	reason     string
	now        time.Time
}

// capacityRecordState is what the row reads back: the last call's answer,
// the applied value, the reason, and the samples kept, oldest first.
type capacityRecordState struct {
	changed  bool
	reported *float64
	reason   string
	window   []float64
	expiries []time.Time
}

type capacityRecordRow struct {
	name string
	mode v1beta1.RoutingCapacityMode
	// before is the state the calls start from.
	before capacityRecordState
	calls  []capacityRecordCall
	want   capacityRecordState
}

var (
	recordNow     = capacityTestNow
	recordFresh   = recordNow.Add(20 * time.Second)
	recordExpired = recordNow.Add(-time.Second)
	recordMaxAge  = testCapacityConfig().MaxAge
)

func reportOf(v float64) *float64 { return &v }

// awaitingQuorum is the reason of a window below quorum.
func awaitingQuorum(accepted int) string {
	return fmt.Sprintf("capacity report awaiting quorum (%d/%d accepted samples)", accepted, testCapacityConfig().Quorum)
}

// stateOf reads the state back as the row compares it.
func stateOf(changed bool, st *capacityState) capacityRecordState {
	out := capacityRecordState{changed: changed, reported: st.reported, reason: st.reason}
	for _, sample := range st.window {
		out.window = append(out.window, sample.servable)
		out.expiries = append(out.expiries, sample.expires)
	}
	return out
}

// stateFrom builds the poller's state from a row's picture.
func stateFrom(before capacityRecordState) *capacityState {
	st := &capacityState{reported: before.reported, reason: before.reason}
	for i, v := range before.window {
		st.window = append(st.window, capacitySample{servable: v, expires: before.expiries[i]})
	}
	return st
}

// poll is a report observed at observedAt, recorded now.
func poll(v float64, observedAt time.Time) capacityRecordCall {
	return capacityRecordCall{reported: reportOf(v), observedAt: observedAt, now: recordNow}
}

// failedPoll is a poll that brought no report, with the reason it gave.
func failedPoll(reason string) capacityRecordCall {
	return capacityRecordCall{reason: reason, now: recordNow}
}

var capacityRecordRows = []capacityRecordRow{
	{
		name:  "the first report in Ceiling mode waits for quorum",
		mode:  v1beta1.RoutingCapacityModeCeiling,
		calls: []capacityRecordCall{poll(5, recordNow)},
		want:  capacityRecordState{changed: true, reason: awaitingQuorum(1), window: []float64{5}, expiries: []time.Time{recordNow.Add(recordMaxAge)}},
	},
	{
		name:   "a second report reaching quorum is applied as the quorum-th smallest",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reason: awaitingQuorum(1), window: []float64{5}, expiries: []time.Time{recordFresh}},
		calls:  []capacityRecordCall{poll(7, recordNow)},
		want:   capacityRecordState{changed: true, reported: reportOf(7), window: []float64{5, 7}, expiries: []time.Time{recordFresh, recordNow.Add(recordMaxAge)}},
	},
	{
		name:   "a report that moves neither the value nor the reason is no change",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reported: reportOf(5), window: []float64{5, 5}, expiries: []time.Time{recordFresh, recordFresh}},
		calls:  []capacityRecordCall{poll(5, recordNow)},
		want:   capacityRecordState{reported: reportOf(5), window: []float64{5, 5, 5}, expiries: []time.Time{recordFresh, recordFresh, recordNow.Add(recordMaxAge)}},
	},
	{
		name:   "the applied value moving alone is a change",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reported: reportOf(7), window: []float64{5, 7}, expiries: []time.Time{recordFresh, recordFresh}},
		calls:  []capacityRecordCall{poll(6, recordNow)},
		want:   capacityRecordState{changed: true, reported: reportOf(6), window: []float64{5, 7, 6}, expiries: []time.Time{recordFresh, recordFresh, recordNow.Add(recordMaxAge)}},
	},
	{
		name:  "a report without a timestamp is taken as observed now",
		mode:  v1beta1.RoutingCapacityModeCeiling,
		calls: []capacityRecordCall{{reported: reportOf(5), now: recordNow}},
		want:  capacityRecordState{changed: true, reason: awaitingQuorum(1), window: []float64{5}, expiries: []time.Time{recordNow.Add(recordMaxAge)}},
	},
	{
		name:   "a report already older than the maximum age is stale and counts as a failed poll",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reason: awaitingQuorum(1), window: []float64{5}, expiries: []time.Time{recordFresh}},
		calls:  []capacityRecordCall{poll(6, recordNow.Add(-recordMaxAge-time.Second))},
		want:   capacityRecordState{changed: true, reason: capacityStaleReason(recordMaxAge)},
	},
	{
		name:   "a fresh report drops the samples past their age before it is counted",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reason: awaitingQuorum(1), window: []float64{4}, expiries: []time.Time{recordExpired}},
		calls:  []capacityRecordCall{poll(6, recordNow)},
		want:   capacityRecordState{reason: awaitingQuorum(1), window: []float64{6}, expiries: []time.Time{recordNow.Add(recordMaxAge)}},
	},
	{
		name:  "a report below quorum keeps the reason the poll gave",
		mode:  v1beta1.RoutingCapacityModeCeiling,
		calls: []capacityRecordCall{{reported: reportOf(5), observedAt: recordNow, reason: "report decoded with a warning", now: recordNow}},
		want:  capacityRecordState{changed: true, reason: "report decoded with a warning", window: []float64{5}, expiries: []time.Time{recordNow.Add(recordMaxAge)}},
	},
	{
		name:   "a report reaching quorum clears the reason the poll gave",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reason: awaitingQuorum(1), window: []float64{5}, expiries: []time.Time{recordFresh}},
		calls:  []capacityRecordCall{{reported: reportOf(7), observedAt: recordNow, reason: "report decoded with a warning", now: recordNow}},
		want:   capacityRecordState{changed: true, reported: reportOf(7), window: []float64{5, 7}, expiries: []time.Time{recordFresh, recordNow.Add(recordMaxAge)}},
	},
	{
		name:   "a failed poll in Reported mode keeps the fresh samples' lower median",
		mode:   v1beta1.RoutingCapacityModeReported,
		before: capacityRecordState{reported: reportOf(4), window: []float64{4, 6}, expiries: []time.Time{recordFresh, recordFresh}},
		calls:  []capacityRecordCall{failedPoll("capacity request timed out")},
		want:   capacityRecordState{changed: true, reported: reportOf(4), reason: "capacity request timed out", window: []float64{4, 6}, expiries: []time.Time{recordFresh, recordFresh}},
	},
	{
		name:   "a failed poll in Reported mode without a reason says the report is unavailable",
		mode:   v1beta1.RoutingCapacityModeReported,
		before: capacityRecordState{reported: reportOf(4), window: []float64{4, 6}, expiries: []time.Time{recordFresh, recordFresh}},
		calls:  []capacityRecordCall{failedPoll("")},
		want:   capacityRecordState{changed: true, reported: reportOf(4), reason: "capacity report unavailable", window: []float64{4, 6}, expiries: []time.Time{recordFresh, recordFresh}},
	},
	{
		name:   "a failed poll in Reported mode drops the samples past their age first",
		mode:   v1beta1.RoutingCapacityModeReported,
		before: capacityRecordState{reported: reportOf(4), window: []float64{4, 6}, expiries: []time.Time{recordExpired, recordFresh}},
		calls:  []capacityRecordCall{failedPoll("capacity request timed out")},
		want:   capacityRecordState{changed: true, reason: "capacity request timed out", window: []float64{6}, expiries: []time.Time{recordFresh}},
	},
	{
		name:   "a failed poll in Ceiling mode releases the ceiling and the window",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reported: reportOf(7), window: []float64{5, 7}, expiries: []time.Time{recordFresh, recordFresh}},
		calls:  []capacityRecordCall{failedPoll("connection refused")},
		want:   capacityRecordState{changed: true, reason: "connection refused"},
	},
	{
		name:   "a failed poll in Ceiling mode without a reason says the report is unavailable",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reported: reportOf(7), window: []float64{5, 7}, expiries: []time.Time{recordFresh, recordFresh}},
		calls:  []capacityRecordCall{failedPoll("")},
		want:   capacityRecordState{changed: true, reason: "capacity report unavailable"},
	},
	{
		name:   "a repeated failed poll is no change",
		mode:   v1beta1.RoutingCapacityModeCeiling,
		before: capacityRecordState{reason: "capacity report unavailable"},
		calls:  []capacityRecordCall{failedPoll("")},
		want:   capacityRecordState{reason: "capacity report unavailable"},
	},
	{
		name:   "a value moving under the same reason is a change in Reported mode",
		mode:   v1beta1.RoutingCapacityModeReported,
		before: capacityRecordState{reported: reportOf(4), reason: "capacity request timed out", window: []float64{4, 6}, expiries: []time.Time{recordFresh, recordExpired}},
		calls:  []capacityRecordCall{failedPoll("capacity request timed out")},
		want:   capacityRecordState{changed: true, reason: "capacity request timed out", window: []float64{4}, expiries: []time.Time{recordFresh}},
	},
	{
		name: "a sample expires by the time it was observed, not by its arrival",
		mode: v1beta1.RoutingCapacityModeReported,
		calls: []capacityRecordCall{
			poll(5, recordNow.Add(-20*time.Second)),
			{reason: "capacity request timed out", now: recordNow.Add(15 * time.Second)},
		},
		want: capacityRecordState{changed: true, reason: "capacity request timed out"},
	},
}

func TestCapacityRecord(t *testing.T) {
	for _, row := range capacityRecordRows {
		t.Run(row.name, func(t *testing.T) {
			config := testCapacityConfig()
			config.Mode = row.mode
			st := stateFrom(row.before)
			var changed bool
			for _, call := range row.calls {
				changed = (&CapacityPoller{}).recordLocked(st, config, call.reported, call.observedAt, call.reason, call.now)
			}
			if diff := cmp.Diff(row.want, stateOf(changed, st), cmp.AllowUnexported(capacityRecordState{})); diff != "" {
				t.Errorf("state after the polls (-want +got):\n%s", diff)
			}
		})
	}
}

// Capacity reports determine routing weights while the reports are fresh.

func TestCapacityPollerObservation_PollFailsAfterAReport_KeepsItUntilItAges(t *testing.T) {
	poller := newTestPoller(t)
	policy := reportedCapacityPolicy(t)
	target := testCapacityTarget("a", "https://a.example")
	clk := poller.Clock.(*clocktesting.FakeClock)

	value, reason := poller.observation(target, policy)
	assert.Nil(t, value)
	assert.NotEmpty(t, reason)
	require.True(t, poller.record(target, policy, kptr.To(30.5), ""))
	clk.Step(policy.Capacity.MaxAge - time.Second)
	require.True(t, poller.record(target, policy, nil, "request timed out"))
	value, reason = poller.observation(target, policy)
	require.NotNil(t, value)
	assert.Equal(t, 30.5, *value)
	assert.Equal(t, "request timed out", reason)

	clk.Step(time.Second)
	value, reason = poller.observation(target, policy)
	assert.Nil(t, value, "failed polls cannot renew the last report")
	assert.Contains(t, reason, "stale")
	require.True(t, poller.record(target, policy, kptr.To(0.0), ""))
	value, reason = poller.observation(target, policy)
	require.NotNil(t, value)
	assert.Zero(t, *value, "zero is an accepted observation")
	assert.Empty(t, reason)
}

func TestPollOne_ReportBodies_AcceptsWeightsRejectsStaleOrMalformed(t *testing.T) {
	policy := reportedCapacityPolicy(t)
	for _, tc := range []struct {
		name string
		body map[string]any
		want *float64
	}{
		{"fraction", map[string]any{"weight": 0.375, "observedAt": capacityTestNow}, kptr.To(0.375)},
		{"zero", map[string]any{"weight": 0, "observedAt": capacityTestNow}, kptr.To(0.0)},
		{"replicas are not weights", map[string]any{"servable": 30, "observedAt": capacityTestNow}, nil},
		{"a servable of another type is ignored", map[string]any{"weight": 2.5, "servable": 2.5, "observedAt": capacityTestNow}, kptr.To(2.5)},
		{"negative", map[string]any{"weight": -1, "observedAt": capacityTestNow}, nil},
		{"missing timestamp", map[string]any{"weight": 30}, nil},
		{"stale", map[string]any{"weight": 30, "observedAt": capacityTestNow.Add(-policy.Capacity.MaxAge)}, nil},
		{"future", map[string]any{"weight": 30, "observedAt": capacityTestNow.Add(time.Second)}, nil},
		{"too large", map[string]any{"weight": 3e9, "observedAt": capacityTestNow}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(tc.body))
			}))
			defer srv.Close()
			poller := newTestPoller(t)
			value, _, reason := poller.pollOneDetailed(context.Background(), testCapacityTarget("a", srv.URL), policy.Capacity)
			assert.Equal(t, tc.want, value)
			assert.Equal(t, tc.want == nil, reason != "")
		})
	}
}

func TestCapacityPoller_SamplesAgeOut_QuorumHoldsOnlyWhileTwoAreFresh(t *testing.T) {
	poller := newTestPoller(t)
	config := singleSampleConfig()
	config.Mode = v1beta1.RoutingCapacityModeReported
	config.Samples, config.Quorum = 3, 2
	policy := testCapacityPolicy(t, config)
	target := testCapacityTarget("a", "https://a.example")
	clk := poller.Clock.(*clocktesting.FakeClock)
	start := clk.Now()
	poller.record(target, policy, kptr.To(0.75), "")
	assert.Nil(t, poller.Reported(target, policy), "one sample cannot supply weight")
	clk.Step(time.Second)
	poller.record(target, policy, kptr.To(0.75), "")
	clk.Step(time.Second)
	poller.record(target, policy, kptr.To(0.25), "")
	require.Equal(t, kptr.To(0.75), poller.Reported(target, policy), "one low reading cannot lower the weight")
	poller.record(target, policy, nil, "request timed out")
	clk.SetTime(start.Add(config.MaxAge))
	value, reason := poller.observation(target, policy)
	assert.Equal(t, kptr.To(0.25), value, "two fresh samples still form a quorum, and the smaller one applies")
	assert.Equal(t, "request timed out", reason, "expiry is not a successful poll")
	clk.Step(time.Second)
	assert.Nil(t, poller.Reported(target, policy), "one remaining sample cannot maintain weight")

	poller.record(target, policy, kptr.To(0.0), "")
	assert.Equal(t, kptr.To(0.0), poller.Reported(target, policy), "an accepted zero withdraws capacity")
}

func TestCapacityStateObserve_WindowOfReports_TakesTheLowerMedian(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   v1beta1.RoutingCapacityMode
		window []float64
		want   float64
		ok     bool
	}{
		{"below quorum", v1beta1.RoutingCapacityModeReported, []float64{4}, 0, false},
		{"one low reading cannot lower it", v1beta1.RoutingCapacityModeReported, []float64{4, 4, 1}, 4, true},
		{"one high reading cannot raise it", v1beta1.RoutingCapacityModeReported, []float64{2, 2, 9}, 2, true},
		{"an even window takes the smaller reading", v1beta1.RoutingCapacityModeReported, []float64{4, 2}, 2, true},
		{"a ceiling takes the quorum-th smallest", v1beta1.RoutingCapacityModeCeiling, []float64{4, 2}, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := singleSampleConfig()
			config.Mode = tc.mode
			config.Samples, config.Quorum = 3, 2
			st := &capacityState{}
			var got float64
			var ok bool
			for _, v := range tc.window {
				got, ok = st.observe(v, capacityTestNow.Add(time.Hour), config)
			}
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCapacityPollerObservation_ModeOrOwnerChanges_ReportNoLongerApplies(t *testing.T) {
	poller := newTestPoller(t)
	policy := reportedCapacityPolicy(t)
	target := testCapacityTarget("a", "https://a.example")
	require.True(t, poller.record(target, policy, kptr.To(30.5), ""))
	ceiling := policy.Capacity
	ceiling.Mode = v1beta1.RoutingCapacityModeCeiling
	value, _ := poller.observation(target, testCapacityPolicy(t, ceiling))
	assert.Nil(t, value)
	target.OwnerUID = "replacement"
	value, _ = poller.observation(target, policy)
	assert.Nil(t, value)
}
