package canary

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary/analysis"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Metric samples control when a step advances or rolls back.

// These tests drive evaluateAnalysisStep against the PRODUCTION sampling stack —
// NewPrometheusSampler → prometheusEval → a real HTTP client — with an httptest
// stub standing in for Prometheus. They pin the reconcile-facing lifecycle the
// per-layer units cannot: non-blocking kick + event wake-up, interval pacing of
// actual HTTP traffic, failure accrual to rollback, query-timeout mapping to an
// inconclusive sample, and the per-metric status surface after each consume.

// promStub serves one canned Prometheus instant-query response and records what
// each request carried on the wire (auth, headers, rendered query).
type promStub struct {
	srv *httptest.Server

	mu      sync.Mutex
	status  int
	body    string
	queries []string
	auths   []string
	orgs    []string
}

func newPromStub(t *testing.T) *promStub {
	t.Helper()
	p := &promStub{status: http.StatusOK}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		p.mu.Lock()
		p.queries = append(p.queries, r.Form.Get("query"))
		p.auths = append(p.auths, r.Header.Get("Authorization"))
		p.orgs = append(p.orgs, r.Header.Get("X-Scope-OrgID"))
		status, body := p.status, p.body
		p.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *promStub) respondVector(values ...string) {
	series := make([]string, 0, len(values))
	for i, v := range values {
		series = append(series, fmt.Sprintf(`{"metric":{"pod":"pod-%d"},"value":[1700000000,%q]}`, i, v))
	}
	body := `{"status":"success","data":{"resultType":"vector","result":[`
	for i, s := range series {
		if i > 0 {
			body += ","
		}
		body += s
	}
	body += `]}}`
	p.mu.Lock()
	p.status, p.body = http.StatusOK, body
	p.mu.Unlock()
}

func (p *promStub) hits() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queries)
}

func lifecycleAnalysis(interval time.Duration, failureLimit int32) *v1beta1.RolloutAnalysis {
	return &v1beta1.RolloutAnalysis{
		Interval:     metav1.Duration{Duration: interval},
		FailureLimit: failureLimit,
		Metrics: []v1beta1.AnalysisMetric{{
			Name:      "err",
			Query:     `err_rate{ns="{{.Namespace}}"}`,
			Operator:  v1beta1.ComparisonLTE,
			Threshold: "0.05",
		}},
	}
}

func lifecycleInputs(t *testing.T, s *Sampler) (ReconcileInputs, *v1beta1.CanaryStatus) {
	t.Helper()
	now := time.Now()
	cs := &v1beta1.CanaryStatus{
		CanaryRevisionHash: "canary-a-rev2",
		StepEnteredTime:    &metav1.Time{Time: now},
	}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "canary-a-svc", Namespace: "canary-a"}}
	isvc.Status.Canary = cs
	return ReconcileInputs{
		ISVC:               isvc,
		Component:          v1beta1.EngineComponent,
		CanaryRevisionHash: "canary-a-rev2",
		StableRevisionHash: "canary-a-rev1",
		Now:                now,
		Sampler:            s,
	}, cs
}

// TestAnalysisLifecycle_FailureAccrualAndPacing walks the full production loop
// across reconciles: the first pass kicks a background HTTP query and holds; the
// completion event lets the next pass consume a failing sample and surface it in
// status; a reconcile inside the interval is throttled and sends NO HTTP traffic;
// after the interval a fresh query runs and the second breach reaches
// FailureLimit → rollback. Auth from the referenced Secret and the shared headers
// ride every request.
func TestAnalysisLifecycle_FailureAccrualAndPacing(t *testing.T) {
	prom := newPromStub(t)
	prom.respondVector("0.5") // breaches the 0.05 threshold

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-a-prom-auth", Namespace: "canary-a"},
		Data:       map[string][]byte{"token": []byte("canary-a-token")},
	}
	reader := fakeclient.New(t, fakeclient.WithObjects(secret))

	events := make(chan event.GenericEvent, 8)
	s := NewPrometheusSampler(events, 2, time.Hour)

	in, cs := lifecycleInputs(t, s)
	// The sampler stamps samples from the clock the gate paces by, as in
	// production; the passes below move that clock across the interval.
	s.now = func() time.Time { return in.Now }
	in.Reader = reader
	in.Prometheus = &v1beta1.AnalysisPrometheus{
		ServerAddress: prom.srv.URL,
		AuthRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "canary-a-prom-auth"},
			Key:                  "token",
		},
		Headers: map[string]string{"X-Scope-OrgID": "canary-a-tenant"},
	}
	a := lifecycleAnalysis(30*time.Second, 2)
	step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}
	t0 := in.Now

	// Pass 1: cache miss — kick the background query, hold, never block.
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("first pass = %v, want hold while the query is in flight", got)
	}
	waitEvent(t, events)

	// Pass 2: consume the failing sample; the breach accrues and surfaces.
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("first breach with limit 2 = %v, want hold", got)
	}
	if cs.AnalysisFailedChecks != 1 {
		t.Fatalf("AnalysisFailedChecks = %d, want 1", cs.AnalysisFailedChecks)
	}
	if cs.LastEvaluationTime == nil || cs.LastConclusiveEvaluationTime == nil {
		t.Fatal("a conclusive sample must stamp both evaluation timestamps")
	}
	if len(cs.MetricResults) != 1 {
		t.Fatalf("MetricResults = %+v, want exactly one entry", cs.MetricResults)
	}
	mr := cs.MetricResults[0]
	if mr.Name != "err" || mr.Passed || mr.Value != "0.5" || mr.Threshold != "0.05" ||
		mr.Operator != v1beta1.ComparisonLTE || mr.Time == nil {
		t.Fatalf("surfaced metric result = %+v, want the failing err sample verbatim", mr)
	}
	if !mr.Time.Time.Equal(cs.LastEvaluationTime.Time) {
		t.Fatal("metric result must be stamped with the sample's produced time")
	}

	// Pass 3, inside the interval: throttled — no sampler read, no HTTP traffic.
	hitsBefore := prom.hits()
	in.Now = t0.Add(5 * time.Second)
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("throttled pass = %v, want hold", got)
	}
	if got := prom.hits(); got != hitsBefore {
		t.Fatalf("throttled pass issued HTTP traffic: hits %d -> %d", hitsBefore, got)
	}

	// Pass 4, past the interval: the consumed sample is no longer fresh — a new
	// query is kicked; its breach reaches the limit and rolls back.
	in.Now = t0.Add(5 * time.Minute)
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("post-interval pass = %v, want hold while the fresh query runs", got)
	}
	waitEvent(t, events)
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decRollback {
		t.Fatalf("second breach at limit 2 = %v, want rollback", got)
	}
	if cs.AnalysisFailedChecks != 2 {
		t.Fatalf("AnalysisFailedChecks = %d, want 2", cs.AnalysisFailedChecks)
	}

	// Exactly one query per interval window, each fully authenticated and
	// carrying the rendered template.
	if got := prom.hits(); got != 2 {
		t.Fatalf("prometheus hits = %d, want exactly 2 (one per interval)", got)
	}
	prom.mu.Lock()
	defer prom.mu.Unlock()
	for i := range prom.queries {
		if prom.queries[i] != `err_rate{ns="canary-a"}` {
			t.Errorf("query %d on the wire = %q, want the rendered template", i, prom.queries[i])
		}
		if prom.auths[i] != "Bearer canary-a-token" {
			t.Errorf("request %d Authorization = %q, want the Secret-resolved bearer", i, prom.auths[i])
		}
		if prom.orgs[i] != "canary-a-tenant" {
			t.Errorf("request %d X-Scope-OrgID = %q, want the shared header", i, prom.orgs[i])
		}
	}
}

// TestAnalysisLifecycle_PassAdvances runs the happy path over the bundled
// (unauthenticated) source: a multi-series healthy vector consumes as a Pass,
// surfaces the operator's worst series in status, and advances the step.
func TestAnalysisLifecycle_PassAdvances(t *testing.T) {
	prom := newPromStub(t)
	prom.respondVector("0.01", "0.04")

	events := make(chan event.GenericEvent, 8)
	s := NewPrometheusSampler(events, 2, time.Hour)

	in, cs := lifecycleInputs(t, s)
	in.BundledPrometheusAddress = prom.srv.URL
	a := lifecycleAnalysis(30*time.Second, 2)
	step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}

	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("first pass = %v, want hold while the query is in flight", got)
	}
	waitEvent(t, events)
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decAdvance {
		t.Fatalf("passing sample on an unpaused step = %v, want advance", got)
	}
	if cs.AnalysisFailedChecks != 0 {
		t.Fatalf("AnalysisFailedChecks = %d, want 0 on a pass", cs.AnalysisFailedChecks)
	}
	mr := cs.MetricResults[0]
	if !mr.Passed || mr.Value != "0.04" {
		t.Fatalf("surfaced result = %+v, want passed with the worst series (0.04)", mr)
	}
	prom.mu.Lock()
	defer prom.mu.Unlock()
	for i, auth := range prom.auths {
		if auth != "" {
			t.Errorf("request %d sent Authorization %q; the bundled source is unauthenticated", i, auth)
		}
	}
}

// TestAnalysisLifecycle_QueryTimeoutIsInconclusive pins the timeout path end to
// end: a hung Prometheus is cut off by QueryTimeout in the background goroutine,
// and the reconcile consumes an inconclusive sample — held, surfaced with a
// message, never counted against the failure budget.
func TestAnalysisLifecycle_QueryTimeoutIsInconclusive(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Hang until the sampler's query timeout fires; release unblocks teardown
		// (it must run before the server's Close, which waits on the handler).
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)

	events := make(chan event.GenericEvent, 8)
	s := NewPrometheusSampler(events, 2, time.Hour)

	in, cs := lifecycleInputs(t, s)
	in.BundledPrometheusAddress = srv.URL
	in.QueryTimeout = 100 * time.Millisecond
	a := lifecycleAnalysis(30*time.Second, 2)
	step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}

	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("first pass = %v, want hold", got)
	}
	waitEvent(t, events) // arrives once the 100ms query timeout fires
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("inconclusive sample = %v, want hold (not a breach)", got)
	}
	if cs.AnalysisFailedChecks != 0 {
		t.Fatalf("AnalysisFailedChecks = %d; a timeout must not burn the failure budget", cs.AnalysisFailedChecks)
	}
	if cs.LastConclusiveEvaluationTime != nil {
		t.Fatal("a timed-out sample is not conclusive")
	}
	if cs.LastEvaluationTime == nil {
		t.Fatal("the inconclusive sample must still stamp LastEvaluationTime (it paces the next query)")
	}
	mr := cs.MetricResults[0]
	if mr.Passed || mr.Value != "" || mr.Message == "" {
		t.Fatalf("surfaced result = %+v, want an unevaluated metric carrying the timeout error", mr)
	}
}

// TestAnalysisLifecycle_NoSourceIsInconclusive pins the no-source contract: with
// neither a canary-level ServerAddress nor a bundled default, the sample reads
// inconclusive — the step holds and surfaces why, rather than advancing ungated
// or counting a breach.
func TestAnalysisLifecycle_NoSourceIsInconclusive(t *testing.T) {
	events := make(chan event.GenericEvent, 8)
	s := NewPrometheusSampler(events, 2, time.Hour)

	in, cs := lifecycleInputs(t, s)
	a := lifecycleAnalysis(30*time.Second, 2)
	step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}

	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("first pass = %v, want hold", got)
	}
	waitEvent(t, events)
	if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
		t.Fatalf("no-source sample = %v, want hold", got)
	}
	if cs.AnalysisFailedChecks != 0 {
		t.Fatalf("AnalysisFailedChecks = %d; a missing source is not a breach", cs.AnalysisFailedChecks)
	}
	if cs.LastConclusiveEvaluationTime != nil {
		t.Fatal("a no-source sample is not conclusive")
	}
	if len(cs.MetricResults) == 0 || cs.MetricResults[0].Message == "" {
		t.Fatalf("MetricResults = %+v, want an entry explaining the failed sample", cs.MetricResults)
	}
}

// TestConsumeSample_ReplacesStatusSurface pins that each consumed sample REPLACES
// the per-metric status surface (it is "the most recent evaluation", not a log)
// and stamps it with the sample's produced time, not the reconcile's clock.
func TestConsumeSample_ReplacesStatusSurface(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	cs := &v1beta1.CanaryStatus{CanaryRevisionHash: "canary-a-rev2", StepEnteredTime: &metav1.Time{Time: now}}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "canary-a-svc", Namespace: "canary-a"}}
	isvc.Status.Canary = cs
	in := ReconcileInputs{ISVC: isvc, Component: v1beta1.EngineComponent, CanaryRevisionHash: "canary-a-rev2", Now: now}
	step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}
	a := lifecycleAnalysis(30*time.Second, 3)

	producedAt1 := now.Add(-10 * time.Second)
	res1 := analysis.Result{Outcome: analysis.Fail, Metrics: []analysis.MetricResult{
		{Name: "err", Value: "0.5", Threshold: "0.05", Operator: v1beta1.ComparisonLTE},
		{Name: "lat", Value: "90", Threshold: "100", Operator: v1beta1.ComparisonLTE, Passed: true},
	}}
	if got := consumeSample(in, cs, step, a, []memberSample{{component: in.Component, result: res1}}, producedAt1); got != decHold {
		t.Fatalf("first breach with limit 3 = %v, want hold", got)
	}
	if len(cs.MetricResults) != 2 {
		t.Fatalf("MetricResults = %+v, want both metrics surfaced", cs.MetricResults)
	}
	if !cs.MetricResults[0].Time.Time.Equal(producedAt1) {
		t.Fatalf("result time = %v, want the produced time %v (not the reconcile clock)", cs.MetricResults[0].Time, producedAt1)
	}
	if !cs.LastEvaluationTime.Time.Equal(producedAt1) {
		t.Fatal("LastEvaluationTime must be the sample's produced time")
	}

	producedAt2 := now.Add(-time.Second)
	res2 := analysis.Result{Outcome: analysis.Pass, Metrics: []analysis.MetricResult{
		{Name: "err", Value: "0.01", Threshold: "0.05", Operator: v1beta1.ComparisonLTE, Passed: true},
	}}
	if got := consumeSample(in, cs, step, a, []memberSample{{component: in.Component, result: res2}}, producedAt2); got != decAdvance {
		t.Fatalf("pass on an unpaused step = %v, want advance", got)
	}
	if len(cs.MetricResults) != 1 || cs.MetricResults[0].Name != "err" || !cs.MetricResults[0].Passed {
		t.Fatalf("MetricResults = %+v, want the latest sample only (replaced, not appended)", cs.MetricResults)
	}
	if !cs.LastEvaluationTime.Time.Equal(producedAt2) {
		t.Fatal("LastEvaluationTime must advance to the new sample's produced time")
	}
}

// Analysis checks each member running the new revision.

// The analysis gate reads every member the push moved, each on its own
// canary revision, and decides for the unit: a breach on any member rolls
// the unit back, a pass needs every member, and a member not yet read, or
// no member to read, holds the step.

// memberScript answers each member's read from a script keyed by the
// request's Component and keeps every request it was handed. A Component
// the script does not name has no fresh sample.
type memberScript struct {
	outcomes map[string]analysis.Outcome
	at       time.Time
	requests []SampleRequest
}

func (s *memberScript) Get(req SampleRequest, _ time.Time) (analysis.Result, time.Time, bool) {
	s.requests = append(s.requests, req)
	outcome, ok := s.outcomes[req.Key.Component]
	if !ok {
		return analysis.Result{}, time.Time{}, false
	}
	return analysis.Result{Outcome: outcome, Metrics: []analysis.MetricResult{{Name: "err", Value: "0.5", Passed: outcome == analysis.Pass}}}, s.at, true
}

// reads lists the member reads the script saw, as component@revision, in order.
func (s *memberScript) reads() []string {
	out := make([]string, 0, len(s.requests))
	for _, req := range s.requests {
		out = append(out, req.Key.Component+"@"+req.Key.Revision)
	}
	return out
}

// memberUnit is an [engine, decoder] unit, engine primary, four instances
// per member, under a pinned run whose targets say which members the push
// moved: the decoder always moves from decold to decnew, the engine from
// engold to engnew only when engineBumped. A moved member has two ready
// pods on its stable revision and two on its target; a member left alone
// has four on its stable revision.
func memberUnit(t *testing.T, steps []v1beta1.RolloutGroupStep, engineBumped bool, sampler stepSampler) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc := canaryISVC(steps, nil)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	pinActiveRun(isvc)
	engineTarget := "engold"
	enginePods := map[string]int32{"engold": 4}
	if engineBumped {
		engineTarget = "engnew"
		enginePods = map[string]int32{"engold": 2, "engnew": 2}
	}
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: engineTarget, StableRevision: "engold"},
		{Component: v1beta1.DecoderComponent, Revision: "decnew", StableRevision: "decold"},
	}
	decoderPods := map[string]int32{"decold": 2, "decnew": 2}
	in := baseInputs(isvc, enginePods)
	// The arming guard reads the run's targets for the group's members, so
	// the unit is handed its group as the dispatcher hands it.
	in.Group = rollout.CanaryGroup(isvc, rollout.Policies{})
	in.CanaryRevisionHash, in.StableRevisionHash = engineTarget, "engold"
	in.TargetID = "t1"
	in.Sampler = sampler
	in.BundledPrometheusAddress = "http://prometheus.example.com:9090"
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: {
		CanaryRevisionHash: "decnew", StableRevisionHash: "decold", ReadyCanaryCapacity: 2, DesiredReplicas: 4,
	}}
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: enginePods, v1beta1.DecoderComponent: decoderPods}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: enginePods, v1beta1.DecoderComponent: decoderPods}
	in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "engold", v1beta1.DecoderComponent: "decold"}
	return isvc, in
}

// A push that moved only the decoder is sampled on the decoder's own canary
// revision, never on the engine that stayed on its stable revision, and the
// decoder's breach rolls the whole unit back to stable.
func TestReconcile_AnalysisSamplesTheMovedSecondaryAlone(t *testing.T) {
	script := &memberScript{outcomes: map[string]analysis.Outcome{"decoder": analysis.Fail}, at: time.Unix(1000, 0)}
	isvc, in := memberUnit(t, memberGate(0), false, script)
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the breaching decoder must roll the unit back, got %+v phase %q", res, phaseOf(isvc))
	}
	wantReads(t, script.reads(), "decoder@decnew")
	req := script.requests[0]
	prefix := irprojector.RoleReplicaPrefix(isvc, v1beta1.DecoderComponent)
	if req.TemplateContext.Component != "decoder" ||
		req.TemplateContext.CanaryService != coordination.PerRevisionServiceName(prefix, v1beta1.DecoderComponent, "decnew") ||
		req.TemplateContext.StableService != coordination.PerRevisionServiceName(prefix, v1beta1.DecoderComponent, "decold") ||
		req.TemplateContext.CanaryRevision != "decnew" || req.TemplateContext.StableRevision != "decold" {
		t.Fatalf("the query must name the decoder's own revisions and Services, got %+v", req.TemplateContext)
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.RolledBackRevisionHash == "" || cs.AnalysisFailedChecks != 1 {
		t.Fatalf("the unit must record the rejection and the failing check, got %+v", cs)
	}
	wantMetricNames(t, cs, "decoder/err")
	if cs.MetricResults[0].Passed {
		t.Fatalf("the decoder's breach must be recorded as the failing result, got %+v", cs.MetricResults)
	}
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100}})
}

// On a push that moved both members a breach on the primary is the unit's
// breach even while the secondary passes, and every member's result is on
// record under its own name.
func TestReconcile_AnalysisBreachOnThePrimaryRollsThePushBack(t *testing.T) {
	script := &memberScript{outcomes: map[string]analysis.Outcome{"engine": analysis.Fail, "decoder": analysis.Pass}, at: time.Unix(1000, 0)}
	isvc, in := memberUnit(t, memberGate(0), true, script)
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the breaching engine must roll the unit back, got %+v phase %q", res, phaseOf(isvc))
	}
	wantReads(t, script.reads(), "engine@engnew", "decoder@decnew")
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.RolledBackRevisionHash != "engnew" {
		t.Fatalf("the rejected revision is the primary's canary revision, got %q", cs.RolledBackRevisionHash)
	}
	wantMetricNames(t, cs, "err", "decoder/err")
	if cs.MetricResults[0].Passed || !cs.MetricResults[1].Passed {
		t.Fatalf("the engine's breach and the decoder's pass must both be on record, got %+v", cs.MetricResults)
	}
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"engold": {percent: 100}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100}})
}

// A push that moved both members promotes only on a pass from both: inside
// the bake window the step holds with both results on record, and once the
// window has elapsed the next passing sample of both advances the step.
func TestReconcile_AnalysisPromotesOnEveryMemberPassing(t *testing.T) {
	now := time.Unix(1000, 0)
	script := &memberScript{outcomes: map[string]analysis.Outcome{"engine": analysis.Pass, "decoder": analysis.Pass}, at: now}
	isvc, in := memberUnit(t, memberGate(10*time.Minute), true, script)
	in.Now = now
	if res := mustReconcile(t, isvc, in); res.Stepped || phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("a pass inside the bake window holds the step, got %+v phase %q", res, phaseOf(isvc))
	}
	wantReads(t, script.reads(), "engine@engnew", "decoder@decnew")
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	wantMetricNames(t, cs, "err", "decoder/err")
	if !cs.MetricResults[0].Passed || !cs.MetricResults[1].Passed || cs.LastEvaluationTime == nil || !cs.LastEvaluationTime.Time.Equal(now) {
		t.Fatalf("both members' passing results must be on record, dated by the sample, got %+v", cs)
	}

	in.Now = now.Add(11 * time.Minute)
	script.at = in.Now
	if res := mustReconcile(t, isvc, in); !res.Stepped || cs.CurrentStep != 1 {
		t.Fatalf("a pass from both members once the window elapsed advances the step, got %+v step %d", res, cs.CurrentStep)
	}
	wantReads(t, script.reads(), "engine@engnew", "decoder@decnew", "engine@engnew", "decoder@decnew")
}

// A member whose sample has not landed holds the step whatever the other
// members read, with nothing consumed; every member's query is still
// kicked on the same pass.
func TestReconcile_AnalysisHoldsUntilEveryMemberIsRead(t *testing.T) {
	script := &memberScript{outcomes: map[string]analysis.Outcome{"engine": analysis.Pass}, at: time.Unix(1000, 0)}
	isvc, in := memberUnit(t, memberGate(0), true, script)
	if res := mustReconcile(t, isvc, in); res.Stepped || res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("an unread member holds the step, got %+v phase %q", res, phaseOf(isvc))
	}
	wantReads(t, script.reads(), "engine@engnew", "decoder@decnew")
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.LastEvaluationTime != nil || cs.MetricResults != nil || cs.AnalysisFailedChecks != 0 || cs.CurrentStep != 0 {
		t.Fatalf("nothing is consumed until every member is read, got %+v", cs)
	}
}

// With no member on record as moved there is no canary pod a query could
// read: the gate reads nothing and holds rather than promote on no sample.
func TestEvaluateAnalysisStep_NoMovedMemberHoldsWithoutSampling(t *testing.T) {
	now := time.Unix(1000, 0)
	steps := memberGate(0)
	isvc := canaryISVC(steps, nil)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "engold", StableRevision: "engold"},
		{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	}
	cs := &v1beta1.CanaryStatus{TargetID: "t1", CanaryRevisionHash: "engold", StableRevisionHash: "engold", StepEnteredTime: &metav1.Time{Time: now}}
	isvc.Status.Canary = cs
	script := &memberScript{outcomes: map[string]analysis.Outcome{"engine": analysis.Pass, "decoder": analysis.Pass}, at: now}
	in := ReconcileInputs{
		ISVC: isvc, Component: v1beta1.EngineComponent, CanaryRevisionHash: "engold", StableRevisionHash: "engold", Now: now,
		Sampler: script, BundledPrometheusAddress: "http://prometheus.example.com:9090",
		Secondaries: map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: {CanaryRevisionHash: "decold", StableRevisionHash: "decold"}},
	}
	if got := evaluateAnalysisStep(context.Background(), in, steps[0].Analysis, cs, steps[0]); got != decHold {
		t.Fatalf("no moved member = %v, want hold", got)
	}
	if len(script.requests) != 0 || cs.LastEvaluationTime != nil || cs.MetricResults != nil {
		t.Fatalf("nothing is read and nothing is stamped, got reads %v status %+v", script.reads(), cs)
	}
}

// A metric source can become unavailable during a step.

// sourceFront is a TCP relay standing in for a Service without a selector:
// the gate is fixed at the front's address and the test re-aims what sits
// behind it. As through a cluster's service proxy, a connection already
// established keeps flowing to wherever it was opened; only a new connection
// sees the current target, and with nothing behind the front a new
// connection is refused.
type sourceFront struct {
	t    *testing.T
	addr string

	mu     sync.Mutex
	ln     net.Listener
	target string
}

func newSourceFront(t *testing.T, target string) *sourceFront {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &sourceFront{t: t, addr: ln.Addr().String(), ln: ln, target: target}
	go f.serve(ln)
	t.Cleanup(func() { f.point("") })
	return f
}

// url is the address the gate is fixed at; it never changes.
func (f *sourceFront) url() string { return "http://" + f.addr }

// point aims the front at target (host:port). An empty target takes the
// listener down, so a new connection is refused. Established relays are
// left alone either way.
func (f *sourceFront) point(target string) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.target = target
	if target == "" {
		if f.ln != nil {
			_ = f.ln.Close()
			f.ln = nil
		}
		return
	}
	if f.ln == nil {
		ln, err := net.Listen("tcp", f.addr)
		if err != nil {
			f.t.Fatalf("listen again on %s: %v", f.addr, err)
		}
		f.ln = ln
		go f.serve(ln)
	}
}

func (f *sourceFront) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		target := f.target
		f.mu.Unlock()
		upstream, err := net.Dial("tcp", target)
		if err != nil {
			_ = conn.Close()
			continue
		}
		relay := func(dst, src net.Conn) {
			_, _ = io.Copy(dst, src)
			_ = dst.Close()
			_ = src.Close()
		}
		go relay(upstream, conn)
		go relay(conn, upstream)
	}
}

func hostPort(serverURL string) string { return strings.TrimPrefix(serverURL, "http://") }

// TestAnalysisLifecycle_SourceUnusableMidStep drives the gate through the
// production sampling stack against a source fixed behind a front, and
// breaks what sits behind the front while the step samples: the source
// answers nothing, or answers something that is not a metric. Every sample
// reaches the source as it is at that moment. The gate records an
// unevaluated sample naming the reason and holds the step; it counts no
// breach however many such samples it reads, with a failure limit of one;
// and once the source answers again it reads health and the step proceeds.
func TestAnalysisLifecycle_SourceUnusableMidStep(t *testing.T) {
	garbage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// A serving pod answering on the fixed port: a 200 that is not a
		// metrics API response.
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, "<html><body>model server</body></html>")
	}))
	t.Cleanup(garbage.Close)

	tests := []struct {
		name string
		// breakSource re-aims the front once the step has read health.
		breakSource func(front *sourceFront)
		// wantReason is carried by the unevaluated sample's message.
		wantReason string
	}{
		{
			name:        "an unreachable source records an unevaluated sample with its reason and holds the step",
			breakSource: func(front *sourceFront) { front.point("") },
			wantReason:  "connection refused",
		},
		{
			name:        "a source returning garbage records an unevaluated sample with a parse reason and holds the step",
			breakSource: func(front *sourceFront) { front.point(hostPort(garbage.URL)) },
			wantReason:  "bad_response",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const (
				interval = 30 * time.Second
				bake     = 5 * time.Minute
			)
			ctx := context.Background()
			store := newPromStub(t)
			store.respondVector("0.01")
			front := newSourceFront(t, hostPort(store.srv.URL))

			events := make(chan event.GenericEvent, 8)
			s := NewPrometheusSampler(events, 2, time.Hour)
			in, cs := lifecycleInputs(t, s)
			// The sampler stamps samples from the clock the gate paces by; the
			// phases below move that clock across the interval.
			s.now = func() time.Time { return in.Now }
			in.Prometheus = &v1beta1.AnalysisPrometheus{ServerAddress: front.url()}
			in.QueryTimeout = 5 * time.Second
			a := lifecycleAnalysis(interval, 1)
			step := v1beta1.RolloutGroupStep{
				Capacity: intstr.FromString("50%"),
				Traffic:  50,
				Pause:    &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: bake}},
			}

			// sample runs one interval's pair of passes: the kick, then the
			// consume once the query has landed.
			sample := func(t *testing.T, label string) stepDecision {
				t.Helper()
				if got := evaluateAnalysisStep(ctx, in, a, cs, step); got != decHold {
					t.Fatalf("%s: the pass that kicks the query decided %v, want hold", label, got)
				}
				waitEvent(t, events)
				return evaluateAnalysisStep(ctx, in, a, cs, step)
			}

			// The store answers behind the front: the step reads health and bakes.
			if got := sample(t, "healthy source"); got != decHold {
				t.Fatalf("healthy sample inside the bake = %v, want hold", got)
			}
			if mr := cs.MetricResults[0]; !mr.Passed || mr.Value != "0.01" {
				t.Fatalf("healthy sample surfaced %+v, want the store's passing value", mr)
			}
			readAt := cs.LastConclusiveEvaluationTime.Time

			tt.breakSource(front)
			for i := 1; i <= 2; i++ {
				label := fmt.Sprintf("unusable source, sample %d", i)
				in.Now = in.Now.Add(interval)
				if got := sample(t, label); got != decHold {
					t.Fatalf("%s: decision = %v, want hold (an unusable source is not a breach, even at FailureLimit 1)", label, got)
				}
				if len(cs.MetricResults) != 1 {
					t.Fatalf("%s: MetricResults = %+v, want the one metric", label, cs.MetricResults)
				}
				mr := cs.MetricResults[0]
				if mr.Passed || mr.Value != "" || mr.Message == "" {
					t.Fatalf("%s: MetricResults[0] = %+v, want an unevaluated sample (no value, not passed) carrying the reason", label, mr)
				}
				if !strings.Contains(mr.Message, tt.wantReason) {
					t.Fatalf("%s: message = %q, want it to name the reason (%q)", label, mr.Message, tt.wantReason)
				}
				if mr.Time == nil || !mr.Time.Time.Equal(in.Now.Truncate(time.Second)) {
					t.Fatalf("%s: sample stamped %v, want its own time %v", label, mr.Time, in.Now.Truncate(time.Second))
				}
				if cs.AnalysisFailedChecks != 0 {
					t.Fatalf("%s: AnalysisFailedChecks = %d, want 0", label, cs.AnalysisFailedChecks)
				}
				if !cs.LastConclusiveEvaluationTime.Time.Equal(readAt) {
					t.Fatalf("%s: LastConclusiveEvaluationTime moved to %v; an unevaluated sample is not conclusive", label, cs.LastConclusiveEvaluationTime)
				}
			}

			// The store answers behind the front again, and the bake has elapsed:
			// the next sample reads health and the step proceeds.
			front.point(hostPort(store.srv.URL))
			in.Now = in.Now.Add(bake)
			if got := sample(t, "source back"); got != decAdvance {
				t.Fatalf("source back, bake elapsed: decision = %v, want advance", got)
			}
			if mr := cs.MetricResults[0]; !mr.Passed || mr.Value != "0.01" || mr.Message != "" {
				t.Fatalf("source back: MetricResults[0] = %+v, want the store's passing value again", mr)
			}
			if !cs.LastConclusiveEvaluationTime.Time.After(readAt) {
				t.Fatalf("source back: LastConclusiveEvaluationTime = %v, want the new conclusive sample's time", cs.LastConclusiveEvaluationTime)
			}
			if cs.AnalysisFailedChecks != 0 {
				t.Fatalf("source back: AnalysisFailedChecks = %d, want 0", cs.AnalysisFailedChecks)
			}
		})
	}
}

// A metric result determines whether a step advances, waits or rolls back.

func TestEvaluateAnalysisStep(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const canaryHash = "rev-canary"
	stepNoPause := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}
	stepBake := v1beta1.RolloutGroupStep{
		Capacity: intstr.FromString("50%"), Traffic: 50,
		Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 10 * time.Minute}},
	}
	baseAnalysis := func() *v1beta1.RolloutAnalysis {
		return &v1beta1.RolloutAnalysis{
			Interval:     metav1.Duration{Duration: time.Minute},
			FailureLimit: 3,
			Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
		}
	}

	tests := []struct {
		name        string
		mutate      func(a *v1beta1.RolloutAnalysis)
		step        v1beta1.RolloutGroupStep
		cs          *v1beta1.CanaryStatus
		outcome     analysis.Outcome
		annotations map[string]string
		wantDec     stepDecision
		wantCalls   int
		wantFailed  int32
	}{
		{
			name:      "pass no-pause advances",
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}},
			outcome:   analysis.Pass,
			wantDec:   decAdvance,
			wantCalls: 1,
		},
		{
			name:      "pass before bake holds",
			step:      stepBake,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}},
			outcome:   analysis.Pass,
			wantDec:   decHold,
			wantCalls: 1,
		},
		{
			name:      "pass after bake advances",
			step:      stepBake,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now.Add(-11 * time.Minute)}},
			outcome:   analysis.Pass,
			wantDec:   decAdvance,
			wantCalls: 1,
		},
		{
			name:       "fail below limit holds and counts",
			step:       stepNoPause,
			cs:         &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}},
			outcome:    analysis.Fail,
			wantDec:    decHold,
			wantCalls:  1,
			wantFailed: 1,
		},
		{
			name:       "fail at limit rolls back",
			step:       stepNoPause,
			cs:         &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}, AnalysisFailedChecks: 2},
			outcome:    analysis.Fail,
			wantDec:    decRollback,
			wantCalls:  1,
			wantFailed: 3,
		},
		{
			name:      "inconclusive holds by default",
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}, LastConclusiveEvaluationTime: &metav1.Time{Time: now.Add(-time.Minute)}},
			outcome:   analysis.Inconclusive,
			wantDec:   decHold,
			wantCalls: 1,
		},
		{
			name:      "inconclusive rolls back when OnInconclusive=Rollback",
			mutate:    func(a *v1beta1.RolloutAnalysis) { a.OnInconclusive = onInconclusivePtr(v1beta1.OnInconclusiveRollback) },
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}},
			outcome:   analysis.Inconclusive,
			wantDec:   decRollback,
			wantCalls: 1,
		},
		{
			name:      "inconclusive past stall fails",
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now.Add(-20 * time.Minute)}, LastConclusiveEvaluationTime: &metav1.Time{Time: now.Add(-20 * time.Minute)}},
			outcome:   analysis.Inconclusive,
			wantDec:   decFailed,
			wantCalls: 1,
		},
		{
			name: "inconclusive holds before stall when OnInconclusive=RollbackOnStall",
			mutate: func(a *v1beta1.RolloutAnalysis) {
				a.OnInconclusive = onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall)
			},
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}, LastConclusiveEvaluationTime: &metav1.Time{Time: now.Add(-time.Minute)}},
			outcome:   analysis.Inconclusive,
			wantDec:   decHold,
			wantCalls: 1,
		},
		{
			name: "inconclusive past stall rolls back when OnInconclusive=RollbackOnStall",
			mutate: func(a *v1beta1.RolloutAnalysis) {
				a.OnInconclusive = onInconclusivePtr(v1beta1.OnInconclusiveRollbackOnStall)
			},
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now.Add(-20 * time.Minute)}, LastConclusiveEvaluationTime: &metav1.Time{Time: now.Add(-20 * time.Minute)}},
			outcome:   analysis.Inconclusive,
			wantDec:   decRollback,
			wantCalls: 1,
		},
		{
			name:      "warmup holds without sampling",
			mutate:    func(a *v1beta1.RolloutAnalysis) { a.InitialDelay = &metav1.Duration{Duration: 5 * time.Minute} },
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}},
			outcome:   analysis.Pass,
			wantDec:   decHold,
			wantCalls: 0,
		},
		{
			name:      "throttle holds without sampling",
			step:      stepNoPause,
			cs:        &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now.Add(-time.Hour)}, LastEvaluationTime: &metav1.Time{Time: now.Add(-30 * time.Second)}},
			outcome:   analysis.Pass,
			wantDec:   decHold,
			wantCalls: 0,
		},
		{
			name:        "promote annotation overrides analysis",
			step:        stepBake, // bake not elapsed and sample would fail, but promote wins
			cs:          &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}},
			outcome:     analysis.Fail,
			annotations: map[string]string{constants.RolloutPromoteAnnotation: canaryHash},
			wantDec:     decAdvance,
			wantCalls:   0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := baseAnalysis()
			if tt.mutate != nil {
				tt.mutate(a)
			}
			isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns", Annotations: tt.annotations}}
			isvc.Status.Canary = tt.cs
			cnt := &countingSample{outcome: tt.outcome, at: now}
			in := ReconcileInputs{
				ISVC:               isvc,
				Component:          v1beta1.EngineComponent,
				CanaryRevisionHash: canaryHash,
				Now:                now,
				Sampler:            cnt,
				// The stall bound is operator-configured; the stall case's 20m
				// timestamps are written against this value.
				DefaultReadyTimeout: 15 * time.Minute,
			}
			got := evaluateAnalysisStep(context.Background(), in, a, tt.cs, tt.step)
			if got != tt.wantDec {
				t.Errorf("decision = %v, want %v", got, tt.wantDec)
			}
			if cnt.calls != tt.wantCalls {
				t.Errorf("sample calls = %d, want %d", cnt.calls, tt.wantCalls)
			}
			if tt.wantFailed != 0 && tt.cs.AnalysisFailedChecks != tt.wantFailed {
				t.Errorf("AnalysisFailedChecks = %d, want %d", tt.cs.AnalysisFailedChecks, tt.wantFailed)
			}
		})
	}
}

// TestEvaluateAnalysisStep_StalePlanResultNotConsumed drives the step gate
// against a real Sampler: a passing result that a since-edited plan's query
// produces late must never advance the edited plan — the edited plan holds,
// runs its own query, and consumes only its own result.
func TestEvaluateAnalysisStep_StalePlanResultNotConsumed(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const canaryHash = "rev-canary"
	step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}
	newPlan := func(threshold string) *v1beta1.RolloutAnalysis {
		return &v1beta1.RolloutAnalysis{
			Interval:     metav1.Duration{Duration: time.Minute},
			FailureLimit: 3,
			Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: threshold}},
		}
	}
	const oldThreshold, editedThreshold = "0.05", "0.01"

	events := make(chan event.GenericEvent, 4)
	releaseOld := make(chan struct{})
	// The original plan's query is slow and would PASS; any other plan's query
	// completes immediately and FAILS.
	s := NewSampler(func(_ context.Context, req SampleRequest) analysis.Result {
		if req.Analysis.Metrics[0].Threshold == oldThreshold {
			<-releaseOld
			return analysis.Result{Outcome: analysis.Pass, Metrics: []analysis.MetricResult{{Name: "err", Passed: true}}}
		}
		return analysis.Result{Outcome: analysis.Fail, Metrics: []analysis.MetricResult{{Name: "err"}}}
	}, events, 4, time.Minute)
	s.now = func() time.Time { return now }

	cs := &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: now}}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"}}
	isvc.Status.Canary = cs
	in := ReconcileInputs{
		ISVC:                     isvc,
		Component:                v1beta1.EngineComponent,
		CanaryRevisionHash:       canaryHash,
		Now:                      now,
		Sampler:                  s,
		BundledPrometheusAddress: "http://prometheus.example.com:9090",
	}

	// The original plan kicks its (slow) query and holds.
	if got := evaluateAnalysisStep(context.Background(), in, newPlan(oldThreshold), cs, step); got != decHold {
		t.Fatalf("original plan should hold while its query is in flight, got %v", got)
	}
	// The plan is edited, then the old query lands with a Pass.
	close(releaseOld)
	<-events
	// The stale Pass must not advance the edited plan: it holds and kicks a
	// fresh query, consuming nothing.
	if got := evaluateAnalysisStep(context.Background(), in, newPlan(editedThreshold), cs, step); got != decHold {
		t.Fatalf("stale Pass from the old plan must not advance the edited plan, got %v", got)
	}
	if cs.LastEvaluationTime != nil {
		t.Fatal("edited plan must not have consumed any sample yet")
	}
	<-events // the edited plan's own query lands (Fail)
	if got := evaluateAnalysisStep(context.Background(), in, newPlan(editedThreshold), cs, step); got != decHold {
		t.Fatalf("edited plan should hold on its own first failure (limit 3), got %v", got)
	}
	if cs.AnalysisFailedChecks != 1 {
		t.Fatalf("edited plan should have consumed its OWN failing sample, AnalysisFailedChecks = %d", cs.AnalysisFailedChecks)
	}
}

// consumedSamples reads the per-sample evaluation counter for one ISVC and
// Component across every outcome; it moves once per sample the gate consumed.
func consumedSamples(isvc *v1beta1.InferenceService, component v1beta1.ComponentType) float64 {
	var total float64
	for _, outcome := range []analysis.Outcome{analysis.Pass, analysis.Fail, analysis.Inconclusive} {
		total += testutil.ToFloat64(canaryAnalysisEvaluations.WithLabelValues(
			isvc.Namespace, isvc.Name, string(component), outcomeLabel(outcome)))
	}
	return total
}

// storedStatus writes a canary status the way the apiserver keeps it and
// reads it back: its metav1.Time fields survive at whole seconds.
func storedStatus(t *testing.T, cs *v1beta1.CanaryStatus) *v1beta1.CanaryStatus {
	t.Helper()
	raw, err := json.Marshal(cs)
	if err != nil {
		t.Fatal(err)
	}
	stored := &v1beta1.CanaryStatus{}
	if err := json.Unmarshal(raw, stored); err != nil {
		t.Fatal(err)
	}
	return stored
}

// TestEvaluateAnalysisStep_CountsEachSampleOnce drives the gate over one
// interval per scripted sample against a real Sampler, a fake clock carrying
// sub-second detail like a wall clock, and a fake query, with the status
// written and read back between intervals as the apiserver keeps it. Each
// interval runs one new query and counts its sample once: the gate rolls back
// on the FailureLimit-th failing sample and never earlier, a breach that lifts
// before the limit lets the step pass, an unreadable source is read again, and
// the status stamps advance with every sample.
func TestEvaluateAnalysisStep_CountsEachSampleOnce(t *testing.T) {
	const (
		interval     = 20 * time.Second
		failureLimit = 4
		canaryHash   = "rev-canary"
	)
	tests := []struct {
		name          string
		samples       []analysis.Outcome
		wantDecisions []stepDecision
		wantFailed    []int32
	}{
		{
			name:          "the limit is reached on the fourth failing sample and not before",
			samples:       []analysis.Outcome{analysis.Fail, analysis.Fail, analysis.Fail, analysis.Fail},
			wantDecisions: []stepDecision{decHold, decHold, decHold, decRollback},
			wantFailed:    []int32{1, 2, 3, 4},
		},
		{
			name:          "a breach that lifts before the limit passes",
			samples:       []analysis.Outcome{analysis.Fail, analysis.Fail, analysis.Pass},
			wantDecisions: []stepDecision{decHold, decHold, decAdvance},
			wantFailed:    []int32{1, 2, 2},
		},
		{
			name:          "an unreadable source is read again after the interval",
			samples:       []analysis.Outcome{analysis.Inconclusive, analysis.Pass},
			wantDecisions: []stepDecision{decHold, decAdvance},
			wantFailed:    []int32{0, 0},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := time.Date(2026, 1, 1, 12, 0, 0, 350*int(time.Millisecond), time.UTC)
			var queries int32
			events := make(chan event.GenericEvent, 8)
			s := NewSampler(func(context.Context, SampleRequest) analysis.Result {
				outcome := tt.samples[min(int(atomic.AddInt32(&queries, 1))-1, len(tt.samples)-1)]
				return analysis.Result{Outcome: outcome, Metrics: []analysis.MetricResult{
					{Name: "err", Value: "0.9", Passed: outcome == analysis.Pass},
				}}
			}, events, 4, time.Hour)
			s.now = func() time.Time { return clock }

			a := &v1beta1.RolloutAnalysis{
				Interval:     metav1.Duration{Duration: interval},
				FailureLimit: failureLimit,
				Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
			}
			step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50}
			cs := &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash, StepEnteredTime: &metav1.Time{Time: clock}}
			isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "count-once-svc", Namespace: "ns"}}
			isvc.Status.Canary = cs
			in := ReconcileInputs{
				ISVC:                     isvc,
				Component:                v1beta1.EngineComponent,
				CanaryRevisionHash:       canaryHash,
				Sampler:                  s,
				BundledPrometheusAddress: "http://prometheus.example.com:9090",
				DefaultReadyTimeout:      15 * time.Minute,
			}

			var previousStamp time.Time
			for i := range tt.samples {
				in.Now = clock
				consumedBefore := consumedSamples(isvc, in.Component)
				// The interval's first pass finds no sample it has not consumed:
				// it kicks a query and holds without counting anything.
				if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != decHold {
					t.Fatalf("sample %d: the pass that kicks the query decided %v, want hold", i+1, got)
				}
				if consumedSamples(isvc, in.Component) != consumedBefore {
					t.Fatalf("sample %d: the pass that kicks the query consumed a sample again (AnalysisFailedChecks = %d)",
						i+1, cs.AnalysisFailedChecks)
				}
				select {
				case <-events:
				case <-time.After(10 * time.Second):
					t.Fatalf("sample %d: the source was not queried again after the interval", i+1)
				}
				if got := atomic.LoadInt32(&queries); got != int32(i+1) {
					t.Fatalf("sample %d: %d queries ran, want one per interval", i+1, got)
				}
				if got := evaluateAnalysisStep(context.Background(), in, a, cs, step); got != tt.wantDecisions[i] {
					t.Fatalf("sample %d: decision = %v, want %v", i+1, got, tt.wantDecisions[i])
				}
				if cs.AnalysisFailedChecks != tt.wantFailed[i] {
					t.Fatalf("sample %d: AnalysisFailedChecks = %d, want %d", i+1, cs.AnalysisFailedChecks, tt.wantFailed[i])
				}
				if cs.LastEvaluationTime == nil || cs.LastEvaluationTime.Time.Before(previousStamp.Add(interval)) {
					t.Fatalf("sample %d: LastEvaluationTime = %v, want the new sample's time, an interval after %v",
						i+1, cs.LastEvaluationTime, previousStamp)
				}
				if len(cs.MetricResults) != 1 || !cs.MetricResults[0].Time.Time.Equal(cs.LastEvaluationTime.Time) {
					t.Fatalf("sample %d: MetricResults = %+v, want the new sample stamped with its own time", i+1, cs.MetricResults)
				}
				previousStamp = cs.LastEvaluationTime.Time

				// The status is written and read back before the next interval.
				cs = storedStatus(t, cs)
				isvc.Status.Canary = cs
				clock = clock.Add(interval)
			}
		})
	}
}

// A force request can advance a waiting step.

// stagingShort arms a manual two-step ladder and parks it on step 0's
// capacity gate with one of the two staged canary pods serving, so the pass
// that follows reads a running capacity-wait clock.
func stagingShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc := canaryISVC(twoStep(), nil)
	rec := record.NewFakeRecorder(8)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 3})
	in.Recorder = rec
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePending || isvc.Status.Canary.CapacityWaitSince == nil {
		t.Fatalf("the ladder must be waiting on step 0's capacity, got phase=%q canary=%+v", phaseOf(isvc), isvc.Status.Canary)
	}
	in.Now = in.Now.Add(time.Minute)
	return isvc, in, rec
}

// A forced promote at a gated step whose capacity is short advances the
// step in one pass: the force is recorded and handed back like a promote,
// the capacity-wait clock is cleared, the forced advance is announced with
// the Ready canary capacity, and the step's traffic follows the serving
// rule, so the one serving canary pod carries the step's share.
func TestReconcile_ForcedPromoteAdvancesACapacityShortStep(t *testing.T) {
	isvc, in, rec := stagingShort(t)
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if !res.Stepped || cs.CurrentStep != 1 {
		t.Fatalf("the force must advance the capacity-short step in one pass, got stepped=%v step=%d", res.Stepped, cs.CurrentStep)
	}
	if cs.PromotedThrough != "new" {
		t.Fatalf("the advance must record the force in PromotedThrough, got %q", cs.PromotedThrough)
	}
	if cs.CapacityWaitSince != nil {
		t.Fatalf("the force must clear the capacity-wait clock, got %v", cs.CapacityWaitSince)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("the force must be handed back for removal after the flush, got %v", res.Consume)
	}
	expectEvent(t, rec, EventReasonCanaryStepForced, "Warning", "step 0", "new", "1 of 2")
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 50 {
		t.Fatalf("the serving canary pod must carry the step's share, got %d%%", got)
	}
	expectTrafficServes(t, isvc, v1beta1.EngineComponent, in.PerRevisionPods)
}

// A plain promote at the same capacity-short step still waits: the promote
// opens a gate the step has reached, never the capacity gate in front of
// it, so the step holds Pending with its clock running and the annotation
// stays for the pass that meets capacity.
func TestReconcile_PromoteStillWaitsForCapacity(t *testing.T) {
	isvc, in, rec := stagingShort(t)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if res.Stepped || cs.CurrentStep != 0 || phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("a promote must not lift the capacity wait, got stepped=%v step=%d phase=%q", res.Stepped, cs.CurrentStep, phaseOf(isvc))
	}
	if cs.CapacityWaitSince == nil {
		t.Fatal("the capacity-wait clock must keep running under a promote")
	}
	if len(res.Consume) != 0 || isvc.Annotations[constants.RolloutPromoteAnnotation] != "new" {
		t.Fatalf("the promote must stay for the pass that meets capacity, got consume=%v annotations=%v", res.Consume, isvc.Annotations)
	}
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 0 {
		t.Fatalf("no traffic may reach the canary while its step is staging, got %d%%", got)
	}
	expectNoEvent(t, rec, EventReasonCanaryStepForced)
}

// A force whose value is not the canary revision is inert: the step keeps
// waiting with its clock running and the annotation is left alone.
func TestReconcile_StaleForceIsInert(t *testing.T) {
	isvc, in, rec := stagingShort(t)
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "someoldhash")

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if res.Stepped || cs.CurrentStep != 0 || cs.CapacityWaitSince == nil {
		t.Fatalf("a stale force must not act, got stepped=%v step=%d clock=%v", res.Stepped, cs.CurrentStep, cs.CapacityWaitSince)
	}
	if len(res.Consume) != 0 || isvc.Annotations[constants.RolloutPromoteForceAnnotation] != "someoldhash" {
		t.Fatalf("a stale force is left alone, got consume=%v annotations=%v", res.Consume, isvc.Annotations)
	}
	expectNoEvent(t, rec, EventReasonCanaryStepForced)
}

// A force whose value is already recorded in PromotedThrough is inert: the
// advance it applied persisted, so the lingering annotation opens nothing
// and lifts nothing; it is handed back for removal again, and the next
// step's capacity wait runs its clock.
func TestReconcile_RecordedForceIsInert(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "new",
		StableRevisionHash: "old",
		CurrentStep:        1,
		PromotedThrough:    "new",
		StepEnteredTime:    &metav1.Time{Time: time.Unix(1000, 0)},
	}
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")
	rec := record.NewFakeRecorder(8)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 3})
	in.Recorder = rec

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if res.Stepped || cs.CurrentStep != 1 {
		t.Fatalf("a recorded force must not advance again, got stepped=%v step=%d", res.Stepped, cs.CurrentStep)
	}
	if cs.CapacityWaitSince == nil || phaseOf(isvc) != v1beta1.RolloutPhasePending {
		t.Fatalf("a recorded force lifts no wait, got clock=%v phase=%q", cs.CapacityWaitSince, phaseOf(isvc))
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("the lingering force must be handed back for removal, got %v", res.Consume)
	}
	expectNoEvent(t, rec, EventReasonCanaryStepForced)
}

// expectForceIgnored asserts a pass consumed the force without acting on it:
// the step did not move, the force is handed back for removal, and the
// event says why it did nothing.
func expectForceIgnored(t *testing.T, res *Result, cs *v1beta1.CanaryStatus, rec *record.FakeRecorder, step int32, why string) {
	t.Helper()
	if res.Stepped || cs.CurrentStep != step {
		t.Fatalf("the force must not advance, got stepped=%v step=%d want %d", res.Stepped, cs.CurrentStep, step)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("the force must be consumed, got %v", res.Consume)
	}
	events := drainEvents(rec)
	for _, ev := range events {
		if strings.Contains(ev, EventReasonCanaryStepForced) {
			t.Fatalf("no forced advance may be announced, got %q", ev)
		}
		if strings.Contains(ev, EventReasonCanaryForceIgnored) && strings.Contains(ev, "Warning") && strings.Contains(ev, why) {
			return
		}
	}
	t.Fatalf("expected a %s event saying %q, got %v", EventReasonCanaryForceIgnored, why, events)
}

// A force never overrides a rollout pause or a freeze: the ladder stays
// where the pause found it, its step clock untouched and its capacity wait
// stopped, and the force is consumed with the reason so it cannot open the
// first gate the resumed ladder meets.
func TestReconcile_PausedRolloutConsumesTheForce(t *testing.T) {
	for _, tc := range []struct{ depth, why string }{
		{"true", "the rollout is paused"},
		{constants.PausedRolloutFreezeValue, "the rollout is frozen"},
	} {
		t.Run(tc.depth, func(t *testing.T) {
			isvc, in, rec := stagingShort(t)
			entered := isvc.Status.Canary.StepEnteredTime.Time
			annotate(isvc, constants.PausedRolloutAnnotation, tc.depth)
			annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")

			res, err := Reconcile(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			cs := isvc.Status.Canary
			expectForceIgnored(t, res, cs, rec, 0, tc.why)
			if phaseOf(isvc) != v1beta1.RolloutPhasePending || cs.StepEnteredTime == nil || !cs.StepEnteredTime.Time.Equal(entered) {
				t.Fatalf("a paused ladder keeps its phase and step clock, got phase=%q entered=%v", phaseOf(isvc), cs.StepEnteredTime)
			}
			if cs.CapacityWaitSince != nil {
				t.Fatalf("a pause stops the capacity wait, got clock=%v", cs.CapacityWaitSince)
			}
			if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 0 {
				t.Fatalf("a paused ladder writes no traffic, got %d%% on the canary", got)
			}
		})
	}
}

// A force never overrides a Failed park: the canary stays parked and the
// force is consumed with the reason.
func TestReconcile_FailedCanaryConsumesTheForce(t *testing.T) {
	isvc, in := fixtureFailed(t)
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	expectForceIgnored(t, res, cs, rec, 0, "the canary is parked Failed")
	if phaseOf(isvc) != v1beta1.RolloutPhaseFailed || cs.Failed == nil {
		t.Fatalf("the park must stand, got phase=%q failed=%+v", phaseOf(isvc), cs.Failed)
	}
}

// A force never overrides a rollback, draining or complete: the unit keeps
// its stable revision and the force is consumed with the reason.
func TestReconcile_RolledBackCanaryConsumesTheForce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture func(*testing.T) (*v1beta1.InferenceService, ReconcileInputs)
		phase   v1beta1.RolloutPhase
		why     string
	}{
		{"rolling back", fixtureRollingBack, v1beta1.RolloutPhaseRollingBack, "the canary is rolling back"},
		{"rolled back", fixtureRolledBack, v1beta1.RolloutPhaseRolledBack, "the canary is held rolled back"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, in := tc.fixture(t)
			rec := record.NewFakeRecorder(8)
			in.Recorder = rec
			annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")

			res, err := Reconcile(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			cs := isvc.Status.Canary
			expectForceIgnored(t, res, cs, rec, 0, tc.why)
			if !res.RolledBack || phaseOf(isvc) != tc.phase || cs.RolledBackRevisionHash != "new" {
				t.Fatalf("the rollback must stand, got rolledBack=%v phase=%q rejected=%q", res.RolledBack, phaseOf(isvc), cs.RolledBackRevisionHash)
			}
		})
	}
}

// A force at the final step with no serving canary pod opens the gate but
// programs no canary traffic: the step enters its drain with the stable
// revision carrying everything, the wait for the release keeps no clock and
// never parks, the force stays live until the completion edge, and the
// release follows once the capacity is back.
func TestReconcile_FinalStepForceWithNoServingCanaryProgramsNoCanaryTraffic(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
	isvc := canaryISVC(steps, nil)
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash:    "new",
		StableRevisionHash:    "old",
		CurrentStep:           1,
		ObservedTrafficWeight: 50,
		StepEnteredTime:       &metav1.Time{Time: time.Unix(1000, 0)},
	}
	rec := record.NewFakeRecorder(8)
	in := baseInputs(isvc, map[string]int32{"new": 0, "old": 4})
	in.Recorder = rec
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if phaseOf(isvc) != v1beta1.RolloutPhasePending || cs.CapacityWaitSince == nil {
		t.Fatalf("the final step must wait on its capacity first, got phase=%q canary=%+v", phaseOf(isvc), cs)
	}

	in.Now = in.Now.Add(time.Minute)
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if res.Complete || cs.CurrentStep != 1 || phaseOf(isvc) != v1beta1.RolloutPhasePromoting {
		t.Fatalf("the force must open the final gate into the drain, got complete=%v step=%d phase=%q", res.Complete, cs.CurrentStep, phaseOf(isvc))
	}
	if cs.CapacityWaitSince != nil {
		t.Fatalf("the forced step keeps no capacity-wait clock, got %v", cs.CapacityWaitSince)
	}
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 0 {
		t.Fatalf("no canary pod serves, so the canary carries no traffic, got %d%%", got)
	}
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "old"); got != 100 {
		t.Fatalf("the stable revision carries everything, got %d%%", got)
	}
	if len(res.Consume) != 0 {
		t.Fatalf("the final-step force stays live until completion, got consume=%v", res.Consume)
	}
	expectEvent(t, rec, EventReasonCanaryStepForced, "Warning", "step 1", "new", "0 of 3")

	// Past the ready timeout the drain's wait does not park while the force
	// is live, and the force is announced only once.
	in.Now = in.Now.Add(cellReadyTimeout + time.Minute)
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || cs.Failed != nil || cs.CapacityWaitSince != nil {
		t.Fatalf("a forced wait never parks, got phase=%q failed=%+v clock=%v", phaseOf(isvc), cs.Failed, cs.CapacityWaitSince)
	}
	if len(res.Consume) != 0 {
		t.Fatalf("the final-step force stays live until completion, got consume=%v", res.Consume)
	}
	expectNoEvent(t, rec, EventReasonCanaryStepForced)

	// Capacity back: the release follows and records the force.
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if int(cs.CurrentStep) != len(steps) || cs.PromotedThrough != "new" {
		t.Fatalf("the release must mark the done sentinel and record the force, got %+v", cs)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("the completion edge hands the force back for removal, got %v", res.Consume)
	}
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 100 {
		t.Fatalf("the cutover names the canary alone, got %d%%", got)
	}
}

// A force at an ungated step short of its capacity lets the step proceed:
// the wait is lifted, the step's traffic follows the serving rule, and the
// step advances in one pass with the force recorded like a promote.
func TestReconcile_UngatedStepForceAdvancesWithoutCapacity(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
	isvc := canaryISVC(steps, nil)
	rec := record.NewFakeRecorder(8)
	in := baseInputs(isvc, map[string]int32{"new": 1, "old": 3})
	in.Recorder = rec
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if phaseOf(isvc) != v1beta1.RolloutPhasePending || cs.CapacityWaitSince == nil {
		t.Fatalf("the ungated step must wait on its capacity first, got phase=%q canary=%+v", phaseOf(isvc), cs)
	}

	in.Now = in.Now.Add(time.Minute)
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Stepped || cs.CurrentStep != 1 {
		t.Fatalf("the force must let the ungated step proceed in one pass, got stepped=%v step=%d", res.Stepped, cs.CurrentStep)
	}
	if cs.PromotedThrough != "new" || cs.CapacityWaitSince != nil {
		t.Fatalf("the advance records the force and keeps no clock, got record=%q clock=%v", cs.PromotedThrough, cs.CapacityWaitSince)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("the force must be handed back for removal after the flush, got %v", res.Consume)
	}
	expectEvent(t, rec, EventReasonCanaryStepForced, "Warning", "step 0", "new", "1 of 2")
	if got := revisionPercent(isvc, v1beta1.EngineComponent, "new"); got != 50 {
		t.Fatalf("the serving canary pod must carry the step's share, got %d%%", got)
	}
}

// A force at an ungated final step short of its capacity keeps the drain
// open: no clock, no CapacityTimeout park past the ready timeout, nothing
// consumed while the force is live, and the release follows the capacity.
func TestReconcile_ForcedCapacityShortDrainDoesNotPark(t *testing.T) {
	isvc, in := fixtureDrainingShort(t)
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CapacityWaitSince == nil {
		t.Fatal("the dip must have started the drain's capacity-wait clock")
	}

	annotate(isvc, constants.RolloutPromoteForceAnnotation, "new")
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || cs.CurrentStep != 1 || cs.CapacityWaitSince != nil {
		t.Fatalf("the force must keep the drain open with no clock, got phase=%q step=%d clock=%v", phaseOf(isvc), cs.CurrentStep, cs.CapacityWaitSince)
	}
	if len(res.Consume) != 0 {
		t.Fatalf("the force stays live through the drain, got consume=%v", res.Consume)
	}
	expectEvent(t, rec, EventReasonCanaryStepForced, "Warning", "step 1", "new", "2 of 3")

	in.Now = in.Now.Add(cellReadyTimeout + time.Minute)
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting || cs.Failed != nil || cs.CapacityWaitSince != nil {
		t.Fatalf("a forced drain never parks past the ready timeout, got phase=%q failed=%+v clock=%v", phaseOf(isvc), cs.Failed, cs.CapacityWaitSince)
	}
	if len(res.Consume) != 0 {
		t.Fatalf("the force stays live through the drain, got consume=%v", res.Consume)
	}
	expectNoEvent(t, rec, EventReasonCanaryStepForced)

	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if cs.CurrentStep != 2 || cs.PromotedThrough != "new" {
		t.Fatalf("the release must follow the capacity and record the force, got %+v", cs)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("the completion edge hands the force back for removal, got %v", res.Consume)
	}
}

// A stale force beside a live promote advances exactly one step and records
// the live value: the promote is the applied verb, so a copy of it that
// outlives the flush is inert and handed back, while the stale force is
// consumed with the advance and cannot pin the record.
func TestReconcile_StaleForceBesideALivePromoteRecordsTheLiveValue(t *testing.T) {
	isvc := canaryISVC(threeStep(), nil)
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "stale")
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})

	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Canary
	if !res.Stepped || cs.CurrentStep != 1 {
		t.Fatalf("the live promote must advance one step, got stepped=%v step=%d", res.Stepped, cs.CurrentStep)
	}
	if cs.PromotedThrough != "new" {
		t.Fatalf("the record must hold the live value, got %q", cs.PromotedThrough)
	}
	if len(res.Consume) != 2 || res.Consume[0] != constants.RolloutPromoteAnnotation || res.Consume[1] != constants.RolloutPromoteForceAnnotation {
		t.Fatalf("both verbs are handed back with the advance, got %v", res.Consume)
	}

	// The removal was lost: both copies are visible again on the next pass.
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	annotate(isvc, constants.RolloutPromoteForceAnnotation, "stale")
	res, err = Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if res.Stepped || cs.CurrentStep != 1 {
		t.Fatalf("a lingering applied promote must not advance again, got stepped=%v step=%d", res.Stepped, cs.CurrentStep)
	}
	if cs.PromotedThrough != "new" {
		t.Fatalf("the record stands while the applied value lingers, got %q", cs.PromotedThrough)
	}
	if len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("only the applied promote is handed back again, got %v", res.Consume)
	}

	// The applied copy is gone; the stale force alone cannot keep the record.
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if cs.PromotedThrough != "" || cs.CurrentStep != 1 {
		t.Fatalf("the record clears once no key carries the applied value, got record=%q step=%d", cs.PromotedThrough, cs.CurrentStep)
	}
}

// A rollback event identifies the member and metric that failed the check.

// A rollback the metric gate decides is said on the object: one Warning on
// the deciding pass names the step, why the gate decided, and every failing
// or unread check of the deciding sample with the member it was read on,
// its value and its threshold. A breach below the limit writes nothing: the
// step holds and status alone carries the count.

// valuedAnswer is one member's scripted read: the outcome, the value the
// step's check returned and the message of a check that could not be read.
type valuedAnswer struct {
	outcome analysis.Outcome
	value   string
	message string
}

// valuedScript answers each member's read from a script keyed by the
// request's Component; a member the script does not name has no sample.
type valuedScript struct {
	answers map[string]valuedAnswer
	at      time.Time
}

func (s *valuedScript) Get(req SampleRequest, _ time.Time) (analysis.Result, time.Time, bool) {
	a, ok := s.answers[req.Key.Component]
	if !ok {
		return analysis.Result{}, time.Time{}, false
	}
	res := analysis.Result{Outcome: a.outcome}
	for _, m := range req.Analysis.Metrics {
		res.Metrics = append(res.Metrics, analysis.MetricResult{
			Name: m.Name, Value: a.value, Threshold: m.Threshold, Operator: m.Operator,
			Passed: a.outcome == analysis.Pass, Message: a.message,
		})
	}
	return res, s.at, true
}

// gateRollbackEvents drains the recorder and keeps the gate's rollback
// events, in order.
func gateRollbackEvents(rec *record.FakeRecorder) []string {
	var out []string
	for _, e := range eventsFrom(rec) {
		if strings.Contains(e, EventReasonCanaryAnalysisRolledBack) {
			out = append(out, e)
		}
	}
	return out
}

// Three breaches an interval apart on an engine and decoder unit with a
// failure limit of three: the first two hold the step and write nothing,
// the third rolls the unit back and the Warning names the step, the count
// against the limit and each member's failing check with its value and
// threshold.
func TestReconcile_AnalysisRollbackAtTheLimitNamesTheChecks(t *testing.T) {
	steps := memberGate(0)
	steps[0].Analysis.FailureLimit = 3
	script := &valuedScript{answers: map[string]valuedAnswer{
		"engine":  {outcome: analysis.Fail, value: "0.07"},
		"decoder": {outcome: analysis.Fail, value: "0.09"},
	}}
	isvc, in := memberUnit(t, steps, true, script)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	for pass := int32(1); pass <= 2; pass++ {
		script.at = in.Now
		res := mustReconcile(t, isvc, in)
		cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
		if res.RolledBack || cs.AnalysisFailedChecks != pass {
			t.Fatalf("pass %d: a breach below the limit holds the step, got rolledBack=%v failing checks %d", pass, res.RolledBack, cs.AnalysisFailedChecks)
		}
		if got := gateRollbackEvents(rec); len(got) != 0 {
			t.Fatalf("pass %d: a breach below the limit writes no event, got %v", pass, got)
		}
		in.Now = in.Now.Add(time.Minute)
	}
	script.at = in.Now
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("the third breach rolls the unit back, got %+v phase %q", res, phaseOf(isvc))
	}
	wantOneWarningNaming(t, gateRollbackEvents(rec),
		"engine canary step 0",
		"failing samples reached the limit (3 of 3)",
		"engine err=0.07 (threshold LTE 0.05)",
		"decoder err=0.09 (threshold LTE 0.05)")
}

// A sample one member could not read, under onInconclusive Rollback, rolls
// the unit back on the first read: the Warning names the policy and the
// unread check alone; the member that passed is not listed.
func TestReconcile_AnalysisRollbackOnAnUnreadSampleNamesThePolicy(t *testing.T) {
	steps := memberGate(0)
	policy := v1beta1.OnInconclusiveRollback
	steps[0].Analysis.OnInconclusive = &policy
	script := &valuedScript{answers: map[string]valuedAnswer{
		"engine":  {outcome: analysis.Pass, value: "0.01"},
		"decoder": {outcome: analysis.Inconclusive, message: "no data"},
	}}
	isvc, in := memberUnit(t, steps, true, script)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	script.at = in.Now
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("an unread sample under the Rollback policy rolls the unit back, got %+v phase %q", res, phaseOf(isvc))
	}
	events := gateRollbackEvents(rec)
	wantOneWarningNaming(t, events,
		"engine canary step 0",
		"onInconclusive is Rollback",
		"unread checks: decoder err (no data)")
	if strings.Contains(events[0], "engine err") {
		t.Fatalf("a check that passed is not listed, got %q", events[0])
	}
}

// No member can be read for the ready timeout under onInconclusive
// RollbackOnStall: the read inside the timeout holds and writes nothing,
// the read past it rolls the unit back and the Warning names the timeout,
// the policy and both unread checks.
func TestReconcile_AnalysisRollbackOnAStallNamesTheTimeout(t *testing.T) {
	steps := memberGate(0)
	policy := v1beta1.OnInconclusiveRollbackOnStall
	steps[0].Analysis.OnInconclusive = &policy
	script := &valuedScript{answers: map[string]valuedAnswer{
		"engine":  {outcome: analysis.Inconclusive, message: "no data"},
		"decoder": {outcome: analysis.Inconclusive, message: "no data"},
	}}
	isvc, in := memberUnit(t, steps, true, script)
	rec := record.NewFakeRecorder(16)
	in.Recorder = rec
	script.at = in.Now
	if res := mustReconcile(t, isvc, in); res.RolledBack {
		t.Fatalf("an unread sample inside the timeout holds the step, got %+v", res)
	}
	if got := gateRollbackEvents(rec); len(got) != 0 {
		t.Fatalf("a held step writes no rollback event, got %v", got)
	}
	in.Now = in.Now.Add(in.DefaultReadyTimeout)
	script.at = in.Now
	res := mustReconcile(t, isvc, in)
	if !res.RolledBack || phaseOf(isvc) != v1beta1.RolloutPhaseRollingBack {
		t.Fatalf("a stall under RollbackOnStall rolls the unit back, got %+v phase %q", res, phaseOf(isvc))
	}
	wantOneWarningNaming(t, gateRollbackEvents(rec),
		"engine canary step 0",
		"no sample could be read for 15m0s",
		"onInconclusive is RollbackOnStall",
		"engine err (no data)",
		"decoder err (no data)")
}

// emptyStableUnit is a four-Instance engine unit serving the first step of
// a metric-gated roll with every pod on the canary revision, so the stable
// revision the gate would return it to runs nothing; the sample fails.
func emptyStableUnit(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc := canaryISVC([]v1beta1.RolloutGroupStep{breachingStep(), {Capacity: intstr.FromString("100%"), Traffic: 100}}, nil)
	t0 := time.Unix(100000, 0)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", StepEnteredTime: &metav1.Time{Time: t0}}
	setPhase(isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseCanarying)
	rec := record.NewFakeRecorder(8)
	pods := map[string]int32{"new": 4}
	in := baseInputs(isvc, pods)
	in.Now = t0
	in.Recorder = rec
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: pods}
	in.Sampler = &countingSample{outcome: analysis.Fail, at: t0}
	return isvc, in, rec
}

// The first split reports the missing stable pods. If analysis requests a rollback,
// the next two events explain the failed check and why rollback cannot proceed.
func TestReconcile_AnalysisRollbackToAnEmptyStableStillNamesTheBreach(t *testing.T) {
	isvc, in, rec := emptyStableUnit(t)
	mustReconcile(t, isvc, in)
	if isvc.Status.Canary.Failed == nil || isvc.Status.Canary.Failed.Reason != v1beta1.CanaryFailureStableRevisionMissing {
		t.Fatalf("the unit stops Failed with the stable revision unavailable, got %+v", isvc.Status.Canary)
	}
	events := eventsFrom(rec)
	if len(events) < 3 || !strings.Contains(events[0], EventReasonCanaryTrafficOffStable) || !strings.Contains(events[1], EventReasonCanaryAnalysisRolledBack) || !strings.Contains(events[2], EventReasonCanaryStableRevisionEmpty) {
		t.Fatalf("the first split warns that the stable share has no pod behind it, then the gate's decision is said, then the stop, got %v", events)
	}
	wantOneWarningNaming(t, events[:1], "no pod serves engine stable revision old", "its 50% share of the traffic goes to engine revision new")
	wantOneWarningNaming(t, events[1:2], "engine canary step 0", "failing samples reached the limit (1 of 1)", "engine err")
}

// A restarted canary pod must serve for a full pause before its step advances.

// TestShouldAdvanceAuto_SoakMeasuresFromTheNewestRestart pins the timed
// gate's anchor: the later of the split first serving and the newest canary
// restart, with a restart before the step left out of it.
func TestShouldAdvanceAuto_SoakMeasuresFromTheNewestRestart(t *testing.T) {
	served := time.Unix(100000, 0)
	cs := &v1beta1.CanaryStatus{StepEnteredTime: &metav1.Time{Time: served}}
	timed := soakedLadder(20 * time.Second)[0]
	bare := soakedLadder(20 * time.Second)[1]
	for _, tc := range []struct {
		name      string
		cs        *v1beta1.CanaryStatus
		step      v1beta1.RolloutGroupStep
		restarted time.Time
		now       time.Time
		want      bool
	}{
		{"no restart, one second short of the soak", cs, timed, time.Time{}, served.Add(19 * time.Second), false},
		{"no restart, the soak elapsed", cs, timed, time.Time{}, served.Add(20 * time.Second), true},
		{"a restart inside the soak holds past it", cs, timed, served.Add(10 * time.Second), served.Add(25 * time.Second), false},
		{"a restart inside the soak, one second short of a soak since it", cs, timed, served.Add(10 * time.Second), served.Add(29 * time.Second), false},
		{"a full soak since the restart", cs, timed, served.Add(10 * time.Second), served.Add(30 * time.Second), true},
		{"a restart after the soak elapsed holds the advance", cs, timed, served.Add(22 * time.Second), served.Add(25 * time.Second), false},
		{"a restart before the step is not this step's", cs, timed, served.Add(-5 * time.Second), served.Add(20 * time.Second), true},
		{"a bare step advances whatever restarted", cs, bare, served.Add(19 * time.Second), served.Add(19 * time.Second), true},
		{"a step that never served has no soak", nil, timed, served, served.Add(time.Hour), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldAdvanceAuto(tc.cs, tc.step, tc.restarted, tc.now); got != tc.want {
				t.Fatalf("advance=%v, want %v", got, tc.want)
			}
		})
	}
}
