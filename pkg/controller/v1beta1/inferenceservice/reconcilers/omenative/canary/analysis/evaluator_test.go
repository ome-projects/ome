package analysis

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The evaluator uses metric thresholds to decide the result of an analysis.

// fakeQuerier returns scripted per-series values/errors keyed by the (rendered)
// query string.
type fakeQuerier struct {
	vals map[string][]float64
	errs map[string]error
}

func (f *fakeQuerier) Query(_ context.Context, q string) ([]float64, error) {
	if err, ok := f.errs[q]; ok {
		return nil, err
	}
	if v, ok := f.vals[q]; ok {
		return v, nil
	}
	return nil, ErrNoData
}

func analysisWith(metrics ...v1beta1.AnalysisMetric) *v1beta1.RolloutAnalysis {
	return &v1beta1.RolloutAnalysis{FailureLimit: 1, Metrics: metrics}
}

func metric(name, query string, op v1beta1.ComparisonOperator, threshold string) v1beta1.AnalysisMetric {
	return v1beta1.AnalysisMetric{Name: name, Query: query, Operator: op, Threshold: threshold}
}

func TestEvaluate_Outcomes(t *testing.T) {
	tc := TemplateContext{CanaryService: "svc"}
	tests := []struct {
		name string
		a    *v1beta1.RolloutAnalysis
		q    *fakeQuerier
		want Outcome
	}{
		{
			name: "all pass",
			a:    analysisWith(metric("err", "q1", v1beta1.ComparisonLTE, "0.05")),
			q:    &fakeQuerier{vals: map[string][]float64{"q1": {0.01}}},
			want: Pass,
		},
		{
			name: "breach is fail",
			a:    analysisWith(metric("err", "q1", v1beta1.ComparisonLTE, "0.05")),
			q:    &fakeQuerier{vals: map[string][]float64{"q1": {0.2}}},
			want: Fail,
		},
		{
			name: "no data is inconclusive",
			a:    analysisWith(metric("err", "q1", v1beta1.ComparisonLTE, "0.05")),
			q:    &fakeQuerier{errs: map[string]error{"q1": ErrNoData}},
			want: Inconclusive,
		},
		{
			name: "empty value set is inconclusive",
			a:    analysisWith(metric("err", "q1", v1beta1.ComparisonLTE, "0.05")),
			q:    &fakeQuerier{vals: map[string][]float64{"q1": {}}},
			want: Inconclusive,
		},
		{
			name: "fail beats inconclusive",
			a: analysisWith(
				metric("err", "q1", v1beta1.ComparisonLTE, "0.05"),
				metric("lat", "q2", v1beta1.ComparisonLTE, "100"),
			),
			q: &fakeQuerier{
				vals: map[string][]float64{"q1": {0.2}}, // breach
				errs: map[string]error{"q2": ErrNoData}, // inconclusive
			},
			want: Fail,
		},
		{
			name: "all pass multi-metric AND",
			a: analysisWith(
				metric("err", "q1", v1beta1.ComparisonLTE, "0.05"),
				metric("ok", "q2", v1beta1.ComparisonGTE, "0.99"),
			),
			q:    &fakeQuerier{vals: map[string][]float64{"q1": {0.01}, "q2": {0.999}}},
			want: Pass,
		},
		{
			name: "template error is inconclusive",
			a:    analysisWith(metric("bad", "{{.Nope}}", v1beta1.ComparisonLTE, "1")),
			q:    &fakeQuerier{},
			want: Inconclusive,
		},
		{
			name: "non-numeric threshold is inconclusive",
			a:    analysisWith(metric("err", "q1", v1beta1.ComparisonLTE, "abc")),
			q:    &fakeQuerier{vals: map[string][]float64{"q1": {0.01}}},
			want: Inconclusive,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Evaluate(context.Background(), tt.q, tt.a, tc)
			if got.Outcome != tt.want {
				t.Fatalf("Outcome = %v, want %v (metrics=%+v)", got.Outcome, tt.want, got.Metrics)
			}
			if len(got.Metrics) != len(tt.a.Metrics) {
				t.Fatalf("len(Metrics) = %d, want %d", len(got.Metrics), len(tt.a.Metrics))
			}
		})
	}
}

// TestEvaluate_MultiSeriesWorstValue checks the operator-aware reduction: a
// multi-series vector passes only when EVERY series satisfies the condition, so
// the compared (and surfaced) value is the maximum for upper bounds (LT/LTE)
// and the minimum for lower bounds (GT/GTE).
func TestEvaluate_MultiSeriesWorstValue(t *testing.T) {
	tests := []struct {
		name      string
		op        v1beta1.ComparisonOperator
		threshold string
		vals      []float64
		want      Outcome
		wantValue string
	}{
		// A lower-bound success rate must not pass on the best pod alone.
		{"GTE one series below fails", v1beta1.ComparisonGTE, "0.95", []float64{0.50, 0.99}, Fail, "0.5"},
		{"GTE all series above passes", v1beta1.ComparisonGTE, "0.95", []float64{0.96, 0.99}, Pass, "0.96"},
		{"GT one series at threshold fails", v1beta1.ComparisonGT, "0.5", []float64{0.5, 0.99}, Fail, "0.5"},
		{"GT all series above passes", v1beta1.ComparisonGT, "0.5", []float64{0.7, 0.99}, Pass, "0.7"},
		// An upper-bound error rate must fail when ANY series exceeds the threshold.
		{"LTE one series above fails", v1beta1.ComparisonLTE, "0.05", []float64{0.01, 0.2}, Fail, "0.2"},
		{"LTE all series below passes", v1beta1.ComparisonLTE, "0.05", []float64{0.01, 0.04}, Pass, "0.04"},
		{"LT one series at threshold fails", v1beta1.ComparisonLT, "0.05", []float64{0.01, 0.05}, Fail, "0.05"},
		{"LT all series below passes", v1beta1.ComparisonLT, "0.05", []float64{0.01, 0.04}, Pass, "0.04"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := analysisWith(metric("m", "q1", tt.op, tt.threshold))
			q := &fakeQuerier{vals: map[string][]float64{"q1": tt.vals}}
			got := Evaluate(context.Background(), q, a, TemplateContext{})
			if got.Outcome != tt.want {
				t.Fatalf("Outcome = %v, want %v (metrics=%+v)", got.Outcome, tt.want, got.Metrics)
			}
			if got.Metrics[0].Value != tt.wantValue {
				t.Errorf("Value = %q, want the worst series %q", got.Metrics[0].Value, tt.wantValue)
			}
		})
	}
}

func TestWorstValue(t *testing.T) {
	vals := []float64{0.5, 0.99, 0.7}
	cases := []struct {
		op   v1beta1.ComparisonOperator
		want float64
	}{
		{v1beta1.ComparisonLT, 0.99},
		{v1beta1.ComparisonLTE, 0.99},
		{v1beta1.ComparisonGT, 0.5},
		{v1beta1.ComparisonGTE, 0.5},
		{v1beta1.ComparisonOperator("BOGUS"), 0.99},
	}
	for _, c := range cases {
		if got := worstValue(vals, c.op); got != c.want {
			t.Errorf("worstValue(%v, %s) = %v, want %v", vals, c.op, got, c.want)
		}
	}
	if got := worstValue([]float64{1.5}, v1beta1.ComparisonGTE); got != 1.5 {
		t.Errorf("single value should pass through, got %v", got)
	}
}

func TestCompare(t *testing.T) {
	cases := []struct {
		op       v1beta1.ComparisonOperator
		val, thr float64
		want     bool
	}{
		{v1beta1.ComparisonLT, 1, 2, true},
		{v1beta1.ComparisonLT, 2, 2, false},
		{v1beta1.ComparisonLTE, 2, 2, true},
		{v1beta1.ComparisonGT, 3, 2, true},
		{v1beta1.ComparisonGT, 2, 2, false},
		{v1beta1.ComparisonGTE, 2, 2, true},
		{v1beta1.ComparisonOperator("BOGUS"), 1, 1, false},
	}
	for _, c := range cases {
		if got := compare(c.val, c.op, c.thr); got != c.want {
			t.Errorf("compare(%v,%s,%v) = %v, want %v", c.val, c.op, c.thr, got, c.want)
		}
	}
}

// The evaluator compares samples with thresholds and observes query deadlines.

type expectedQuery struct {
	text       string
	values     []float64
	queryError error
}

type sampleQuerier struct {
	test    *testing.T
	context context.Context
	queries []expectedQuery
}

// Query checks that each rendered query runs once, in order, with the caller's context.
func (querier *sampleQuerier) Query(queryContext context.Context, text string) ([]float64, error) {
	querier.test.Helper()
	if len(querier.queries) == 0 {
		querier.test.Fatalf("unexpected query %q", text)
	}
	next := querier.queries[0]
	querier.queries = querier.queries[1:]
	if text != next.text || queryContext != querier.context {
		querier.test.Fatalf("query = %q, want %q with the sample context", text, next.text)
	}
	return next.values, next.queryError
}

type sampleMetric struct {
	definition v1beta1.AnalysisMetric
	query      *expectedQuery
	value      string
	passed     bool
	message    string
}

// checkSample checks all six fields of each metric, even when an earlier metric failed.
func checkSample(test *testing.T, metrics []sampleMetric, outcome Outcome) {
	test.Helper()
	queryContext := test.Context()
	querier := &sampleQuerier{test: test, context: queryContext}
	analysis := &v1beta1.RolloutAnalysis{}
	want := Result{Outcome: outcome, Metrics: []MetricResult{}}
	for _, example := range metrics {
		definition := example.definition
		analysis.Metrics = append(analysis.Metrics, definition)
		if example.query != nil {
			querier.queries = append(querier.queries, *example.query)
		}
		want.Metrics = append(want.Metrics, MetricResult{
			Name: definition.Name, Threshold: definition.Threshold, Operator: definition.Operator,
			Value: example.value, Passed: example.passed, Message: example.message,
		})
	}
	got := Evaluate(queryContext, querier, analysis, TemplateContext{CanaryRevision: "new", StableRevision: "old"})
	if difference := cmp.Diff(want, got); difference != "" {
		test.Errorf("sample (-want +got):\n%s", difference)
	}
	if len(querier.queries) != 0 {
		test.Errorf("queries left to run: %v", querier.queries)
	}
}

func equalToThreshold(operator v1beta1.ComparisonOperator, passed bool) sampleMetric {
	return sampleMetric{
		definition: metric("latency", "latency", operator, "2.00"),
		query:      &expectedQuery{text: "latency", values: []float64{2}},
		value:      "2", passed: passed,
	}
}

func metricWithInvalidThreshold(values []float64, queryError error, message string) sampleMetric {
	return sampleMetric{
		definition: metric("errors", "errors", v1beta1.ComparisonLT, "bad"),
		query:      &expectedQuery{text: "errors", values: values, queryError: queryError},
		message:    message,
	}
}

func TestEvaluateSample(test *testing.T) {
	passing := sampleMetric{
		definition: metric("requests", "count_{{.CanaryRevision}}", v1beta1.ComparisonGTE, "1e6"),
		query:      &expectedQuery{text: "count_new", values: []float64{2e6, 1234567.8}},
		value:      "1.23457e+06", passed: true,
	}
	secondReading := sampleMetric{
		definition: metric("total", "count_{{.CanaryRevision}}", v1beta1.ComparisonLT, "10"),
		query:      &expectedQuery{text: "count_new", values: []float64{12}},
		value:      "12",
	}
	breach := sampleMetric{
		definition: metric("latency", "latency_{{.StableRevision}}", v1beta1.ComparisonLTE, "2.000"),
		query:      &expectedQuery{text: "latency_old", values: []float64{1.5, 2.000004}},
		value:      "2",
	}
	empty := sampleMetric{
		definition: metric("requests", "count", v1beta1.ComparisonGT, "0"),
		query:      &expectedQuery{text: "count", values: []float64{}},
		message:    "no data",
	}
	noData := empty
	noData.query = &expectedQuery{text: "count", queryError: fmt.Errorf("read count: %w", ErrNoData)}
	queryError := metricWithInvalidThreshold([]float64{1}, errors.New("query unavailable"), "query unavailable")
	emptyMessage := metricWithInvalidThreshold(nil, errors.New(""), "")
	badThreshold := metricWithInvalidThreshold([]float64{1}, nil, "invalid threshold: bad")
	badTemplate := sampleMetric{
		definition: metric("latency", "{{.Missing}}", v1beta1.ComparisonLT, "bad"),
		message:    `template error: template: promql:1:2: executing "promql" at <.Missing>: can't evaluate field Missing in type analysis.TemplateContext`,
	}
	badSyntax := sampleMetric{
		definition: metric("latency", "{{", v1beta1.ComparisonLT, "2"),
		message:    "template error: template: promql:1: unclosed action",
	}
	unknownOperator := sampleMetric{
		definition: metric("size", "size", "unknown", "5"),
		query:      &expectedQuery{text: "size", values: []float64{2, 5, 3}},
		value:      "5",
	}

	nearRoundingBoundary := breach
	nearRoundingBoundary.query = &expectedQuery{text: breach.query.text, values: []float64{2.00000499}}

	for _, row := range []struct {
		name    string
		metrics []sampleMetric
		outcome Outcome
	}{
		{"no metrics pass", nil, Pass},
		{"every metric passes", []sampleMetric{passing, equalToThreshold(v1beta1.ComparisonLTE, true)}, Pass},
		{"two metrics with the same query each get a reading", []sampleMetric{passing, secondReading}, Fail},
		{"the unrounded value exceeds the threshold", []sampleMetric{breach}, Fail},
		{"status rounds the original reading once", []sampleMetric{nearRoundingBoundary}, Fail},
		{"empty values give no data", []sampleMetric{empty}, Inconclusive},
		{"wrapped no data keeps its message", []sampleMetric{noData}, Inconclusive},
		{"an unknown template field skips the query", []sampleMetric{badTemplate}, Inconclusive},
		{"invalid template syntax skips the query", []sampleMetric{badSyntax}, Inconclusive},
		{"a query error takes precedence over values and threshold", []sampleMetric{queryError}, Inconclusive},
		{"a query error with an empty message is inconclusive", []sampleMetric{emptyMessage}, Inconclusive},
		{"an invalid threshold keeps its text", []sampleMetric{badThreshold}, Inconclusive},
		{"a later pass leaves missing data inconclusive", []sampleMetric{empty, passing}, Inconclusive},
		{"missing data after a pass is inconclusive", []sampleMetric{passing, empty}, Inconclusive},
		{"a breach followed by missing data and a pass fails", []sampleMetric{breach, empty, passing}, Fail},
		{"a breach after a template error fails", []sampleMetric{badTemplate, breach}, Fail},
		{"less than excludes equality", []sampleMetric{equalToThreshold(v1beta1.ComparisonLT, false)}, Fail},
		{"at most includes equality", []sampleMetric{equalToThreshold(v1beta1.ComparisonLTE, true)}, Pass},
		{"greater than excludes equality", []sampleMetric{equalToThreshold(v1beta1.ComparisonGT, false)}, Fail},
		{"at least includes equality", []sampleMetric{equalToThreshold(v1beta1.ComparisonGTE, true)}, Pass},
		{"an unknown operator fails with the maximum value", []sampleMetric{unknownOperator}, Fail},
	} {
		test.Run(row.name, func(test *testing.T) {
			checkSample(test, row.metrics, row.outcome)
		})
	}
}

func TestEvaluateAfterQueryDeadline(test *testing.T) {
	queryContext, cancel := context.WithDeadline(test.Context(), time.Time{})
	defer cancel()
	replies := []expectedQuery{
		{"requests", nil, queryContext.Err()},
		{"latency", nil, queryContext.Err()},
	}
	querier := &sampleQuerier{test, queryContext, replies}
	configuration := analysisWith(
		metric("requests", "requests", v1beta1.ComparisonGTE, "1"),
		metric("latency", "latency", v1beta1.ComparisonLTE, "2"),
	)
	result := Evaluate(queryContext, querier, configuration, TemplateContext{})
	if result.Outcome != Inconclusive || len(querier.queries) != 0 || len(result.Metrics) != len(replies) {
		test.Fatalf("expected one deadline error per query, got %+v with %d queries left", result, len(querier.queries))
	}
	for index, reading := range result.Metrics {
		if reading.Name != replies[index].text || reading.Message != context.DeadlineExceeded.Error() {
			test.Errorf("metric %d = %+v, want a deadline error for %s", index, reading, replies[index].text)
		}
	}
}
