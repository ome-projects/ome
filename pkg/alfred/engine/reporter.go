package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// Candidate outcomes as recorded in the alfred-recommendations ConfigMap.
const (
	OutcomeAdvisory = "advisory"
	OutcomeAdmitted = "admitted"
	// OutcomeWithheld is an admitted candidate in recommend-only mode: the
	// Arbiter would act, the Dispatcher never fires.
	OutcomeWithheld = "withheld"
	OutcomeRejected = "rejected"
)

// recommendationsKey is the ConfigMap key holding the latest cycle record;
// node remediation records (Policy #2) live beside it under node.<name> keys.
const recommendationsKey = "last-cycle.json"

// Reporter is the engine's single observability emitter: every Event, every
// decision metric, and every alfred-recommendations ConfigMap entry comes
// from here, so emission is tested and deduplicated once, not per policy.
type Reporter struct {
	// Client updates the recommendations ConfigMap. Update-only: the chart
	// pre-creates it, and a missing ConfigMap disables the record with a
	// log line rather than a create (the write contract is narrow).
	Client client.Client
	// DirectReader reads the ConfigMap uncached for the read-modify-write
	// cycle (the manager's API reader): retrying a conflict against the
	// informer cache would just re-read the same stale object. Nil falls
	// back to Client.
	DirectReader client.Reader
	Recorder     record.EventRecorder
	Metrics      *metrics.Metrics
	Log          logr.Logger
	// Namespace is Alfred's own namespace — the recommendations ConfigMap
	// and the engine-level transition events live there.
	Namespace string
	// ConfigMapName is the alfred-config ConfigMap's configured name (the
	// --config-name flag): the anchor object for engine-level events.
	ConfigMapName string

	// Transition dedup: the OMENativeUnavailable event fires on the way
	// into degraded mode, never per pass.
	omenativeSeeded   bool
	omenativeDegraded bool

	// cmMissingLogged dedups the missing-ConfigMap log.
	cmMissingLogged bool

	// plannedMoves dedups the Event of a planned domain move: a move that
	// stays in the plan is reported once, not on every pass. planning
	// collects the moves of the pass in progress.
	plannedMoves, planning map[string]bool

	// nodeSignals dedups node remediation signals across decision loops (a
	// flapping condition must not spam fresh signals): node name → the
	// condition fingerprint last signaled. Policy #2 drives this.
	nodeSignals map[string]string

	// Lifecycle phase is retained locally after failed persistence so the next
	// cycle retries records without replaying Events. Initialization outlives
	// an episode: clearing must not revive stale durable state on re-entry.
	nodeRecords     map[string]nodeRemediationRecord
	nodeInitialized map[string]struct{}
	nodeObservedAt  time.Time
}

// cycleRecord is the JSON document written to the recommendations ConfigMap.
type cycleRecord struct {
	Timestamp       time.Time            `json:"timestamp"`
	Mode            string               `json:"mode"`
	Recommendations []recommendationView `json:"recommendations"`
}

type recommendationView struct {
	Workload       string   `json:"workload"`
	Component      string   `json:"component"`
	Instance       int32    `json:"instance"`
	Policy         string   `json:"policy"`
	Reason         string   `json:"reason"`
	Outcome        string   `json:"outcome"`
	AdvisoryReason string   `json:"advisoryReason,omitempty"`
	RejectReason   string   `json:"rejectReason,omitempty"`
	FromNode       string   `json:"fromNode,omitempty"`
	Target         string   `json:"target,omitempty"`
	HintTargets    []string `json:"hintTargets,omitempty"`
	Score          float64  `json:"score"`
	Emergency      bool     `json:"emergency,omitempty"`
	CooldownOver   bool     `json:"cooldownOverridden,omitempty"`
	DispatchStatus string   `json:"dispatchStatus,omitempty"`
	RequestUUID    string   `json:"requestUUID,omitempty"`
	DispatchReason string   `json:"dispatchReason,omitempty"`

	Scheduling *policy.SchedulingDiagnostics `json:"scheduling,omitempty"`
	TPUSlice   *policy.TPUSlicePlan          `json:"tpuSlice,omitempty"`
}

// ReportCycle publishes one decision pass: produced/accepted/rejected
// counters, Events on the target InferenceServices, and (when enabled) the
// recommendations ConfigMap record. decisions includes executable candidates
// and observations of outstanding requests, even when their source is advisory.
// observedAt, when supplied, is the successful complete snapshot's timestamp;
// it permits clearing absent node markers. Without it, only marker timestamps
// provide observation evidence; report time never advances node lifecycle.
func (r *Reporter) ReportCycle(ctx context.Context, candidates []policy.Candidate, decisions []Decision, cfg *config.Config, now time.Time, observedAt ...time.Time) {
	record := cycleRecord{Timestamp: now, Mode: cfg.Mode}
	r.planning = map[string]bool{}
	defer func() { r.plannedMoves = r.planning }()
	var markers []*policy.NodeRemediation
	workloadCandidates := make([]policy.Candidate, 0, len(candidates))
	for _, c := range candidates {
		if c.Remediation != nil {
			markers = append(markers, c.Remediation)
		} else {
			workloadCandidates = append(workloadCandidates, c)
		}
	}
	nodeRecords, observation, reconcileNodes := r.reconcileNodeRemediations(ctx, markers, cfg, now, observedAt)

	decided := map[string]Decision{}
	for _, d := range decisions {
		decided[candidateKey(d.Candidate)] = d
	}

	for _, c := range workloadCandidates {
		executable := "false"
		if c.Executable {
			executable = "true"
		}
		r.Metrics.RecommendationsProduced.WithLabelValues(
			c.Policy, c.Workload.String(), string(c.Component), c.Reason, executable).Inc()

		view := recommendationView{
			Workload:       c.Workload.String(),
			Component:      string(c.Component),
			Instance:       c.Instance,
			Policy:         c.Policy,
			Reason:         c.Reason,
			AdvisoryReason: c.AdvisoryReason,
			FromNode:       c.FromNode,
			HintTargets:    c.HintTargetNodes,
			Score:          c.Score,
			Emergency:      c.Emergency,
			Scheduling:     c.Scheduling,
			TPUSlice:       c.TPUSlice,
		}

		d, ok := decided[candidateKey(c)]
		if ok && d.DispatchStatus != "" {
			view.DispatchStatus = r.reportDispatch(c, d)
			view.Outcome = view.DispatchStatus
			view.RequestUUID = d.RequestUUID
			view.DispatchReason = d.DispatchReason
			view.Target = d.Target
			view.CooldownOver = d.CooldownOverridden
			record.Recommendations = append(record.Recommendations, view)
			continue
		}
		if !c.Executable {
			view.Outcome = OutcomeAdvisory
			r.reportAdvisory(c)
			record.Recommendations = append(record.Recommendations, view)
			continue
		}

		if !ok {
			// An executable candidate without a decision (the arbiter
			// never saw it) is a wiring bug worth surfacing loudly.
			r.Log.Error(nil, "executable candidate has no arbitration decision",
				"workload", c.Workload.String(), "component", c.Component)
			continue
		}
		if d.Admitted {
			view.Outcome = OutcomeWithheld
			view.Target = d.Target
			view.CooldownOver = d.CooldownOverridden
			r.reportAdmitted(c, d, cfg)
		} else {
			view.Outcome = OutcomeRejected
			view.RejectReason = d.Reason
			r.Metrics.RecommendationsRejected.WithLabelValues(
				c.Policy, c.Workload.String(), string(c.Component), d.Reason).Inc()
			r.event(c, corev1.EventTypeNormal, "RecommendationRejected",
				"%s recommendation for %s/%s rejected: %s",
				c.Policy, c.Workload.String(), c.Component, d.Reason)
		}
		record.Recommendations = append(record.Recommendations, view)
	}

	if *cfg.RecommendationsConfigMapEnabled {
		r.writeRecord(ctx, cfg.RecommendationsConfigMapName, record, nodeRecords, observation, reconcileNodes)
	}
}

func (r *Reporter) reportAdvisory(c policy.Candidate) {
	if c.AdvisoryReason == policy.AdvisoryDomainMovePlanned {
		key := candidateKey(c) + "|" + strings.Join(c.HintTargetNodes, ",")
		r.planning[key] = true
		if r.plannedMoves[key] {
			return
		}
		r.event(c, corev1.EventTypeNormal, policy.AdvisoryDomainMovePlanned,
			"Moving %s instance %d off node %s onto free nodes such as %s is part of a plan to make room for an instance that needs more nodes. "+
				"The plan may need other moves too. Alfred only reports it and requests no move.",
			c.Component, c.Instance, c.FromNode, strings.Join(c.HintTargetNodes, ", "))
		return
	}
	// An instance without GPUs, such as a TPU instance, has no GPU footprint
	// to report.
	footprint := ""
	if c.FootprintGPUs > 0 {
		footprint = fmt.Sprintf(", footprint %d GPUs", c.FootprintGPUs)
	}
	r.event(c, corev1.EventTypeNormal, producedEventReason(c),
		"%s advisory for %s/%s: %s (from %s%s)",
		c.Policy, c.Workload.String(), c.Component, c.AdvisoryReason, c.FromNode, footprint)
	if c.AdvisoryReason == policy.AdvisoryLWSMigrationUnsupported {
		r.Metrics.LWSRecommendations.WithLabelValues(c.Workload.String(), "MigrateToOMENative").Inc()
	}
}

func (r *Reporter) reportAdmitted(c policy.Candidate, d Decision, cfg *config.Config) {
	r.Metrics.RecommendationsAccepted.WithLabelValues(
		c.Policy, c.Workload.String(), string(c.Component)).Inc()

	reason, note := "RecommendationWithheld", "not dispatched"
	if cfg.Mode == config.ModeRecommendOnly {
		reason, note = "RecommendationWithheld", "recommend-only: not dispatched"
	}
	target := d.Target
	switch {
	case c.RequiredTarget != nil:
		target = fmt.Sprintf("a node where %s is %s", c.RequiredTarget.TopologyKey, strings.Join(c.RequiredTarget.Values, " or "))
	case target == "":
		target = "scheduler's choice"
	}
	r.event(c, corev1.EventTypeNormal, reason,
		"%s recommends migrating %s/%s instance %d off %s (target %s, score %.3f) — %s",
		c.Policy, c.Workload.String(), c.Component, c.Instance, c.FromNode, target, c.Score, note)

	r.reportCooldownOverride(c, d)
}

// reportDispatch reports what happened to the exact request UUID. Prepared or
// unrecognized states cannot imply that a request has been submitted.
func (r *Reporter) reportDispatch(c policy.Candidate, d Decision) string {
	status, eventReason, eventType := d.DispatchStatus, "RecommendationWithheld", corev1.EventTypeNormal
	switch status {
	case "submitted":
		eventReason = "MigrationSubmitted"
	case "acknowledged":
		eventReason = "MigrationAcknowledged"
	case "completed":
		eventReason = "MigrationCompleted"
	case "failed":
		eventReason, eventType = "MigrationFailed", corev1.EventTypeWarning
	case "stalled":
		eventReason, eventType = "MigrationStalled", corev1.EventTypeWarning
	default:
		status = OutcomeWithheld
	}
	if d.Admitted && (status == "submitted" || status == OutcomeWithheld) {
		r.Metrics.RecommendationsAccepted.WithLabelValues(c.Policy, c.Workload.String(), string(c.Component)).Inc()
		r.reportCooldownOverride(c, d)
	}
	r.event(c, eventType, eventReason,
		"%s migration request uuid=%s for %s/%s instance %d: %s (%s)",
		c.Policy, d.RequestUUID, c.Workload.String(), c.Component, c.Instance, status, d.DispatchReason)
	return status
}

func (r *Reporter) reportCooldownOverride(c policy.Candidate, d Decision) {
	if d.CooldownOverridden {
		r.Metrics.CooldownOverrides.WithLabelValues(c.Policy).Inc()
		r.event(c, corev1.EventTypeNormal, "CooldownOverriddenForEvacuation",
			"health evacuation of %s/%s admitted under the cooldown floor while the standard window was still running",
			c.Workload.String(), c.Component)
	}
}

// ReportOMENativeState emits the degraded-mode transition event: once on the
// way in, never per pass (the alfred_omenative_unavailable gauge — published
// by the observation loop every pass — is the per-pass signal; the event
// stream must not become noise).
func (r *Reporter) ReportOMENativeState(available bool) {
	degraded := !available
	enteringDegraded := degraded && (!r.omenativeSeeded || !r.omenativeDegraded)
	if enteringDegraded {
		r.Recorder.Eventf(r.namespaceRef(), corev1.EventTypeWarning, "OMENativeUnavailable",
			"OMENative migration API compatibility is not configured; OMENative candidates remain advisory")
	}
	if r.omenativeSeeded && r.omenativeDegraded && available {
		r.Log.Info("OMENative migration API compatibility configured; degraded mode cleared")
	}
	r.omenativeSeeded, r.omenativeDegraded = true, degraded
}

// NodeSignal emits a node remediation signal, deduplicated across decision
// loops: a Warning Event on the Node (what remediation controllers watch), a
// node.<name> entry in the recommendations ConfigMap (the durable record
// Alfred owns), and the signal counter. A repeat with the same condition
// fingerprint is suppressed until ClearNodeSignal. Policy #2 drives this.
func (r *Reporter) NodeSignal(ctx context.Context, node, condition string, workloads []string, cfg *config.Config, now time.Time) {
	if r.nodeSignals == nil {
		r.nodeSignals = map[string]string{}
	}
	if r.nodeSignals[node] == condition {
		return
	}
	r.nodeSignals[node] = condition

	r.Metrics.NodeHealthSignals.WithLabelValues(node, condition).Inc()
	r.Recorder.Eventf(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}},
		corev1.EventTypeWarning, "GpuUnhealthyEvacuating",
		"node %s is unhealthy (%s); Alfred is evacuating %d workload(s) and signaling for repair",
		node, condition, len(workloads))

	if !*cfg.RecommendationsConfigMapEnabled {
		return
	}
	entry, err := json.Marshal(map[string]interface{}{
		"condition": condition,
		"workloads": workloads,
		"signaled":  now,
	})
	if err != nil {
		return
	}
	writeErr := r.updateConfigMap(ctx, cfg.RecommendationsConfigMapName, func(cm *corev1.ConfigMap) {
		cm.Data["node."+node] = string(entry)
	})
	if writeErr != nil && !apierrors.IsNotFound(writeErr) {
		// The durable record is missing while the fingerprint says
		// "signaled" — drop it so the next pass retries the write. A
		// NotFound keeps the dedup: the record surface is absent by
		// operator choice, and the event and metric already fired.
		delete(r.nodeSignals, node)
	}
}

// ClearNodeSignal forgets a node's dedup record so a fresh incident signals
// again after the condition genuinely cleared.
func (r *Reporter) ClearNodeSignal(node string) {
	delete(r.nodeSignals, node)
}

func (r *Reporter) writeRecord(ctx context.Context, name string, rec cycleRecord, nodes map[string]nodeRemediationRecord, observedAt time.Time, reconcileNodes bool) {
	raw, err := json.Marshal(rec)
	if err != nil {
		r.Log.Error(err, "marshal recommendations record")
		return
	}
	// A failed cycle record needs no unwinding: the next pass rewrites it.
	_ = r.updateConfigMap(ctx, name, func(cm *corev1.ConfigMap) {
		cm.Data[recommendationsKey] = string(raw)
		if reconcileNodes {
			writeNodeRecords(cm, nodes, observedAt)
		}
	})
}

// updateConfigMap applies a mutation to the recommendations ConfigMap,
// update-only: other keys (node records) are preserved, and a missing
// ConfigMap logs once instead of being created. The read-modify-write cycle
// retries on conflict with an uncached read — a lost node-signal write would
// otherwise be deduped away and never rewritten. The error is returned
// (already logged) so callers holding dedup state can undo it on failure.
func (r *Reporter) updateConfigMap(ctx context.Context, name string, mutate func(*corev1.ConfigMap)) error {
	key := types.NamespacedName{Namespace: r.Namespace, Name: name}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cm corev1.ConfigMap
		if err := r.reader().Get(ctx, key, &cm); err != nil {
			return err
		}
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		mutate(&cm)
		return r.Client.Update(ctx, &cm)
	})
	switch {
	case err == nil:
		r.cmMissingLogged = false
	case apierrors.IsNotFound(err):
		if !r.cmMissingLogged {
			r.cmMissingLogged = true
			r.Log.Info("recommendations ConfigMap missing; record disabled (the chart pre-creates it)",
				"configmap", key.String())
		}
	default:
		r.Log.Error(err, "update recommendations ConfigMap", "configmap", key.String())
	}
	return err
}

func (r *Reporter) reader() client.Reader {
	if r.DirectReader != nil {
		return r.DirectReader
	}
	return r.Client
}

// event emits a candidate-scoped Event on its InferenceService. A minimal
// object reference is enough for the recorder, and candidates without a
// workload (node-scoped signals) skip the ISVC event.
func (r *Reporter) event(c policy.Candidate, eventType, reason, format string, args ...interface{}) {
	if c.Workload.Name == "" {
		return
	}
	ref := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Namespace: c.Workload.Namespace,
		Name:      c.Workload.Name,
	}}
	r.Recorder.Eventf(ref, eventType, reason, format, args...)
}

func (r *Reporter) namespaceRef() *corev1.ConfigMap {
	name := r.ConfigMapName
	if name == "" {
		name = "alfred-config"
	}
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: r.Namespace,
		Name:      name,
	}}
}

func producedEventReason(c policy.Candidate) string {
	if c.AdvisoryReason == policy.AdvisoryRawDeploymentMigrationUnsupported {
		return policy.AdvisoryRawDeploymentMigrationUnsupported
	}
	switch c.Reason {
	case policy.ReasonNodeUnhealthy, policy.ReasonNodeMaintenance:
		return "EvacuationRecommendationProduced"
	case policy.ReasonRemediationSignal:
		return "RemediationSignalProduced"
	default:
		return "FragmentationRecommendationProduced"
	}
}

// candidateKey separates policy, source and cause. An outstanding maintenance
// request must not become the outcome of a later health recommendation for the
// same instance, just as an earlier placement must not replace a current one.
func candidateKey(c policy.Candidate) string {
	return fmt.Sprintf("%s|%s|%s|%d|%s|%s", c.Policy, c.Workload.String(), c.Component, c.Instance, c.FromNode, c.Reason)
}
