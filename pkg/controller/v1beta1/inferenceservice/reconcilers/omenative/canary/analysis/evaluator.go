package analysis

import (
	"context"
	"errors"
	"strconv"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// Outcome is the verdict for one analysis sample (all metrics evaluated once).
type Outcome int

const (
	// Pass: every metric was evaluated and satisfied its condition.
	Pass Outcome = iota
	// Fail: at least one metric was evaluated and breached its condition. A known
	// breach is definitive, so Fail takes precedence over Inconclusive.
	Fail
	// Inconclusive: nothing breached, but at least one metric could not be
	// evaluated (Prometheus unreachable, query/template error, or no data). The
	// reconciler holds and, past the stall timeout, escalates — it does NOT count
	// this toward the failure budget unless OnInconclusive is Rollback.
	Inconclusive
)

// Result is the evaluated outcome of one sample plus the per-metric detail that
// status surfaces.
type Result struct {
	Outcome Outcome
	Metrics []MetricResult
}

// MetricResult is one metric's evaluation within a sample.
type MetricResult struct {
	Name      string
	Value     string // formatted result; empty when the metric was not evaluated
	Threshold string
	Operator  v1beta1.ComparisonOperator
	Passed    bool
	Message   string // reason when not passed or not evaluated ("no data", an error)
}

// Evaluate checks every metric in order and records each reading or error.
// A breach fails the sample. If nothing breaches, any unreadable metric makes it inconclusive.
func Evaluate(queryContext context.Context, querier Querier, analysis *v1beta1.RolloutAnalysis, templateContext TemplateContext) Result {
	sample := Result{Outcome: Pass, Metrics: make([]MetricResult, 0, len(analysis.Metrics))}
	for index := range analysis.Metrics {
		metric, outcome := evaluateMetric(queryContext, querier, &analysis.Metrics[index], templateContext)
		sample.recordMetricAndUpdateOutcome(metric, outcome)
	}
	return sample
}

// evaluateMetric keeps the configured name and condition with the reading
// or the reason the metric could not be evaluated.
func evaluateMetric(queryContext context.Context, querier Querier, metric *v1beta1.AnalysisMetric, templateContext TemplateContext) (MetricResult, Outcome) {
	result := MetricResult{Name: metric.Name, Threshold: metric.Threshold, Operator: metric.Operator}
	query, renderError := RenderQuery(metric.Query, templateContext)
	if renderError != nil {
		result.Message = "template error: " + renderError.Error()
		return result, Inconclusive
	}
	values, queryError := queryValuesOrNoData(queryContext, querier, query)
	if queryError != nil {
		result.Message = queryErrMessage(queryError)
		return result, Inconclusive
	}
	outcome := result.compareWorstValueToThreshold(values, metric)
	return result, outcome
}

func queryValuesOrNoData(queryContext context.Context, querier Querier, query string) ([]float64, error) {
	values, queryError := querier.Query(queryContext, query)
	if queryError == nil && len(values) == 0 {
		return nil, ErrNoData
	}
	return values, queryError
}

func (result *MetricResult) compareWorstValueToThreshold(values []float64, metric *v1beta1.AnalysisMetric) Outcome {
	threshold, thresholdError := strconv.ParseFloat(metric.Threshold, 64)
	if thresholdError != nil {
		result.Message = "invalid threshold: " + metric.Threshold
		return Inconclusive
	}
	value := worstValue(values, metric.Operator)
	result.Value = strconv.FormatFloat(value, 'g', 6, 64)
	result.Passed = compare(value, metric.Operator, threshold)
	if result.Passed {
		return Pass
	}
	return Fail
}

func (sample *Result) recordMetricAndUpdateOutcome(metric MetricResult, outcome Outcome) {
	sample.Metrics = append(sample.Metrics, metric)
	switch {
	case outcome == Fail:
		sample.Outcome = Fail
	case outcome == Inconclusive && sample.Outcome == Pass:
		sample.Outcome = Inconclusive
	}
}

// worstValue selects the series value hardest to pass for op, so a multi-series
// vector passes only when EVERY series passes: the maximum for upper-bound
// conditions (LT/LTE — e.g. the pod with the highest error rate), the minimum
// for lower-bound conditions (GT/GTE — e.g. the pod with the lowest success
// rate). An unknown operator never passes compare, so its pick is immaterial;
// it takes the maximum. vals must be non-empty.
func worstValue(vals []float64, op v1beta1.ComparisonOperator) float64 {
	lowerBound := op == v1beta1.ComparisonGT || op == v1beta1.ComparisonGTE
	worst := vals[0]
	for _, v := range vals[1:] {
		if lowerBound {
			if v < worst {
				worst = v
			}
		} else if v > worst {
			worst = v
		}
	}
	return worst
}

// compare reports whether "val <op> threshold" holds, i.e. the metric is healthy.
func compare(val float64, op v1beta1.ComparisonOperator, threshold float64) bool {
	switch op {
	case v1beta1.ComparisonLT:
		return val < threshold
	case v1beta1.ComparisonLTE:
		return val <= threshold
	case v1beta1.ComparisonGT:
		return val > threshold
	case v1beta1.ComparisonGTE:
		return val >= threshold
	default:
		return false
	}
}

func queryErrMessage(err error) string {
	if errors.Is(err, ErrNoData) {
		return "no data"
	}
	return err.Error()
}
