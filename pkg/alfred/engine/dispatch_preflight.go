package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	alfredstatus "sigs.k8s.io/ome/pkg/alfred/irstatus"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/defrag"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/scheduling/input"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

type dispatchEvidence struct {
	candidate     policy.Candidate
	owner         *v1beta1.InferenceService
	ir            *v1beta1.InferenceReplica
	fingerprint   string
	targets       []string
	historyWindow time.Duration
}

func (d *Dispatcher) freshObservation(ctx context.Context, cfg *config.Config) (*snapshot.ClusterSnapshot, error) {
	return d.observationFrom(ctx, d.Reader, cfg)
}

// unsimulatedObservation is the observation for replaying a move Alfred does
// not simulate: one onto a new TPU slice, which the slice scheduler places, or
// a pinned move, which the scheduler places inside its required target. Its
// free-capacity check is advisory; the source identity is fenced by
// CaptureSource's lossless reads instead.
func (d *Dispatcher) unsimulatedObservation(ctx context.Context, cfg *config.Config) (*snapshot.ClusterSnapshot, error) {
	if d.CacheReader == nil {
		return d.freshObservation(ctx, cfg)
	}
	return d.observationFrom(ctx, d.CacheReader, cfg)
}

// capturedOwners returns the candidate's InferenceService and InferenceReplica
// from a lossless capture, or nils. predictionOwnersMatch has already tied
// them to the observation by UID, generation and status.
func capturedOwners(s *input.Snapshot, c policy.Candidate) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	var owner *v1beta1.InferenceService
	for i := range s.InferenceServices {
		if x := &s.InferenceServices[i]; x.Namespace == c.Workload.Namespace && x.Name == c.Workload.Name {
			owner = x
		}
	}
	if owner == nil {
		return nil, nil
	}
	for i := range s.InferenceReplicas {
		x := &s.InferenceReplicas[i]
		if x.Namespace == owner.Namespace && x.Spec.ParentRef != nil && x.Spec.ParentRef.Name == owner.Name && x.Spec.Component == c.Component {
			return owner, x
		}
	}
	return owner, nil
}

// placementKind is how a move's target is placed and fenced: simulated by
// Alfred, placed onto a new TPU slice by the slice scheduler, or pinned to a
// required target for the scheduler to place.
type placementKind int

const (
	placementSimulated placementKind = iota
	placementSlice
	placementPinned
)

// movePlacement classifies c. A journaled retry carries no plan, but its
// request keeps a pinned move's required target, and of the other moves only a
// slice move records no targets.
func movePlacement(c policy.Candidate, existing *dispatchEntry) placementKind {
	switch {
	case c.RequiredTarget != nil:
		return placementPinned
	case c.TPUSlice != nil || (existing != nil && len(existing.Targets) == 0):
		return placementSlice
	default:
		return placementSimulated
	}
}

// observeFor returns the observation a move's policy replay needs: a lossless
// read for a simulated move, and the cache-backed read otherwise so large
// clusters avoid cluster-wide pod lists.
func (d *Dispatcher) observeFor(ctx context.Context, kind placementKind, cfg *config.Config) (*snapshot.ClusterSnapshot, error) {
	if kind == placementSimulated {
		return d.freshObservation(ctx, cfg)
	}
	return d.unsimulatedObservation(ctx, cfg)
}

// captureFor returns the lossless capture a move needs: the whole scheduling
// input for a simulated move, only the source otherwise.
func (d *Dispatcher) captureFor(ctx context.Context, kind placementKind, source input.Source) (*input.Snapshot, error) {
	if kind == placementSimulated {
		return input.Capture(ctx, d.Reader, d.now)
	}
	return input.CaptureSource(ctx, d.Reader, source, d.now)
}

// replayObservation readies s for the dispatcher's policy replays as the
// decision pass readied its own: both see the holdoffs, the moves per
// beneficiary, the targets held off and the pinned requests from the journal.
func (d *Dispatcher) replayObservation(s *snapshot.ClusterSnapshot, arbiter *Arbiter, j *dispatchJournal, existing *dispatchEntry) *snapshot.ClusterSnapshot {
	if arbiter.Ledger == nil {
		return s
	}
	s = arbiter.Ledger.annotate(s, d.now())
	if existing != nil {
		// A retry is planned again as if its own write had not been tried:
		// the room it claims is the room its replacement takes, and the move
		// charged to its gang is this one.
		delete(s.PinnedRequests, existing.UUID)
		if rec := j.records.Requests[existing.UUID]; rec.chargedAt() != nil {
			s.BeneficiaryMoves[rec.Beneficiary]--
		}
	}
	return s
}

// observationFrom builds a snapshot from reader; preflight prepares it for the
// policy replays. Kueue's queues are always read through the lossless Reader,
// even when reader is the cache.
func (d *Dispatcher) observationFrom(ctx context.Context, reader client.Reader, cfg *config.Config) (*snapshot.ClusterSnapshot, error) {
	return snapshot.Build(ctx, reader, d.snapshotOptions(cfg))
}

// snapshotOptions are the options of the dispatcher's observations.
func (d *Dispatcher) snapshotOptions(cfg *config.Config) snapshot.Options {
	return snapshot.Options{Now: d.now, DefaultMovable: cfg.DefaultMovable, KueueReader: d.Reader,
		GPUQuota:          cfg.Policies.DomainDefragmentation.Requests(),
		TriggerConditions: cfg.Policies.NodeHealth.TriggerConditions, PreemptibleLabels: cfg.SpotPolicy.PreemptibleLabels,
		NodeSuspicionWindow: cfg.NodeSuspicionWindow(), MaintenanceTriggers: cfg.Policies.NodeHealth.Maintenance.Triggers,
		OMENativeExecutor: snapshot.ConfiguredExecutor(d.Options.APIVersion)}
}

// Fresh policy replay is an additional execution authorization. Merely having
// a feasible scheduling diagnostic never changes an advisory into an action.
// A pinned move must be planned again with the same required target.
func (d *Dispatcher) freshCandidate(s *snapshot.ClusterSnapshot, c policy.Candidate, cfg *config.Config) (policy.Candidate, bool) {
	for _, p := range d.Policies {
		for _, fresh := range p.Evaluate(s, cfg) {
			if fresh.Executable && fresh.Mode == constants.OMENative && sameDispatchSource(fresh, c) && sameDispatchCause(fresh, c) &&
				reflect.DeepEqual(fresh.RequiredTarget, c.RequiredTarget) && fresh.Beneficiary == c.Beneficiary {
				return fresh, true
			}
		}
	}
	return policy.Candidate{}, false
}

// preflight re-checks a candidate against fresh API reads before any write:
// policy replay, arbitration, budgets, source identity and, unless the move
// targets a new TPU slice or is pinned, a feasible scheduler simulation. It
// returns the evidence for the request, or the reason it is withheld.
func (d *Dispatcher) preflight(ctx context.Context, observed *snapshot.ClusterSnapshot, c policy.Candidate, cfg *config.Config, arbiter *Arbiter, j *dispatchJournal, existing *dispatchEntry) (dispatchEvidence, string) {
	var empty dispatchEvidence
	kind := movePlacement(c, existing)
	if kind == placementSimulated && d.Simulator == nil {
		return empty, reasonSimulationUnavailable
	}
	fresh, err := d.observeFor(ctx, kind, cfg)
	if err != nil {
		return empty, reasonObservationUnavailable
	}
	fresh = d.replayObservation(fresh, arbiter, j, existing)
	current, ok := d.freshCandidate(fresh, c, cfg)
	if !ok || (current.TPUSlice != nil) != (kind == placementSlice) {
		return empty, reasonPolicyNoLongerEligible
	}
	retryUUID := existingUUID(existing)
	decisions := arbiter.admit(fresh, []policy.Candidate{current}, cfg, d.now(), retryUUID)
	if len(decisions) != 1 || !decisions[0].Admitted {
		if len(decisions) == 1 {
			return empty, decisions[0].Reason
		}
		return empty, reasonNotAdmitted
	}
	source := input.Source{Namespace: current.Workload.Namespace, InferenceService: current.Workload.Name, Component: current.Component, Instance: current.Instance, FromNode: current.FromNode}
	captured, err := d.captureFor(ctx, kind, source)
	if err != nil {
		return empty, reasonSnapshotUnavailable
	}
	j.markLive(liveRequests(captured))
	if reason := dispatchBudget(captured, j, current, cfg, d.now(), existing); reason != "" {
		return empty, reason
	}
	requestID := "preflight"
	if existing != nil {
		requestID = existing.UUID
	}
	hints := current.HintTargetNodes
	if existing != nil {
		req, err := requestForEntry(*existing)
		if err != nil {
			return empty, reasonJournalPayloadInvalid
		}
		hints = req.HintTargetNodes
	}
	var request scheduling.Request
	var sourcePods []corev1.Pod
	if kind == placementSlice && len(hints) != 0 {
		return empty, reasonSourceUnsupported
	}
	if kind == placementSimulated {
		request, err = input.BuildExecutionRequest(captured, source, cfg.Scheduling, requestID, hints, d.now(), predictionMaxAge)
		sourcePods = request.SourcePods
	} else {
		sourcePods, err = input.ExecutionSourcePods(captured, source, d.now(), predictionMaxAge)
	}
	if errors.Is(err, input.ErrPendingPodGroup) {
		return empty, reasonPendingPodGroup
	}
	if err != nil {
		return empty, reasonSourceUnsupported
	}
	if !predictionOwnersMatch(fresh, captured, current) || !predictionMembersMatch(fresh, current, sourcePods) {
		return empty, reasonSourceChanged
	}
	if observed != nil && (!predictionOwnersMatch(observed, captured, current) || !predictionMembersMatch(observed, current, sourcePods)) {
		return empty, reasonSourceChanged
	}
	owner := fresh.Workloads[current.Workload].ISVC
	ir := fresh.Workloads[current.Workload].Components[current.Component].IR
	if kind != placementSimulated {
		// The observation may lag; the submit-time fence compares the owner's
		// ResourceVersion with a direct read, so use the lossless copies.
		if owner, ir = capturedOwners(captured, current); owner == nil || ir == nil {
			return empty, reasonSourceChanged
		}
	}

	// Select once so the pre/post-simulation comparison and any durable retry
	// use the same algorithm. Never upgrade an existing intent's source fence.
	fingerprintVersion := dispatchFingerprintSemantic
	if existing != nil && !strings.HasPrefix(existing.SourceFingerprint, semanticFingerprintPrefix) {
		legacy, err := hex.DecodeString(existing.SourceFingerprint)
		if err != nil || len(legacy) != sha256.Size {
			return empty, reasonSourceChanged
		}
		fingerprintVersion = dispatchFingerprintLegacy
	}
	fingerprint, err := dispatchSourceFingerprint(owner, ir, sourcePods, current.Instance, fingerprintVersion)
	if err != nil {
		return empty, reasonSourceChanged
	}
	if existing != nil && (fingerprint != existing.SourceFingerprint || owner.UID != existing.WorkloadUID || ir.UID != existing.IRUID || ir.Name != existing.IRName) {
		return empty, reasonSourceChanged
	}
	var result scheduling.Result
	if kind == placementSimulated {
		result, err = d.Simulator.Evaluate(ctx, request)
		if err != nil || scheduling.ValidateResult(request, result) != nil || result.Decision != scheduling.DecisionFeasible {
			return empty, reasonSimulationNotFeasible
		}
	}
	if !observationFresh(fresh, d.now()) || captured.Validate(d.now(), predictionMaxAge) != nil {
		return empty, reasonSimulationStale
	}
	// Re-read after simulation: source identity and scheduling objects must still
	// agree. Lists are not a transaction; the final owner CAS fences only the
	// submission, not future consumer acceptance (v1 has no incarnation fence).
	final, err := d.observeFor(ctx, kind, cfg)
	if err != nil {
		return empty, reasonObservationUnavailable
	}
	final = d.replayObservation(final, arbiter, j, existing)
	finalCandidate, ok := d.freshCandidate(final, current, cfg)
	if !ok || (finalCandidate.TPUSlice != nil) != (kind == placementSlice) {
		return empty, reasonPolicyNoLongerEligible
	}
	finalCapture, err := d.captureFor(ctx, kind, source)
	if err != nil {
		return empty, reasonSnapshotUnavailable
	}
	var finalSourcePods []corev1.Pod
	if kind == placementSimulated {
		var finalRequest scheduling.Request
		finalRequest, err = input.BuildExecutionRequest(finalCapture, source, cfg.Scheduling, requestID, hints, d.now(), predictionMaxAge)
		finalSourcePods = finalRequest.SourcePods
	} else {
		finalSourcePods, err = input.ExecutionSourcePods(finalCapture, source, d.now(), predictionMaxAge)
	}
	if err != nil {
		return empty, reasonSourceChanged
	}
	if !predictionOwnersMatch(final, finalCapture, current) || !predictionMembersMatch(final, current, finalSourcePods) {
		return empty, reasonSourceChanged
	}
	finalOwner := final.Workloads[current.Workload].ISVC
	finalIR := final.Workloads[current.Workload].Components[current.Component].IR
	if kind != placementSimulated {
		if finalOwner, finalIR = capturedOwners(finalCapture, current); finalOwner == nil || finalIR == nil {
			return empty, reasonSourceChanged
		}
	}
	// The owner opts out on the object itself, which the observation may not
	// have seen yet; the write is conditioned on this lossless copy.
	opts := d.snapshotOptions(cfg)
	if !opts.WorkloadMovable(finalOwner.Annotations) {
		return empty, RejectNotMovable
	}
	// A durable retry may cross a fully observed pause/release, but a single
	// simulation attempt still requires stable owner/replica generations.
	if finalOwner.Generation != owner.Generation || finalIR.Generation != ir.Generation {
		return empty, reasonSourceChanged
	}
	finalFingerprint, err := dispatchSourceFingerprint(finalOwner, finalIR, finalSourcePods, current.Instance, fingerprintVersion)
	if err != nil || finalFingerprint != fingerprint {
		return empty, reasonSourceChanged
	}
	// A pinned move's placement is the scheduler's, inside the required target,
	// so changes to the captured scheduling objects do not withhold it.
	if kind != placementPinned && !input.SameSchedulingState(captured, finalCapture) {
		return empty, reasonSchedulingStateChanged
	}
	if finalCandidate.Policy == defrag.PolicyName {
		// Build both sides of the capacity calculation from the accepted
		// capture, never the independently listed policy observation. The
		// result still refers to the original request's synthetic identities.
		scoringSnapshot, err := d.observationFrom(ctx, &dispatchCaptureReader{capture: finalCapture, metadata: d.Reader}, cfg)
		if err != nil {
			return empty, reasonObservationUnavailable
		}
		placements, err := input.SourcePlacementTargets(request, result)
		if err != nil {
			return empty, reasonSourceChanged
		}
		finalCandidate, ok = defrag.RevalidatePlacement(scoringSnapshot, cfg, finalCandidate, placements)
		if !ok {
			return empty, reasonPolicyNoLongerEligible
		}
	}
	j.markLive(liveRequests(finalCapture))
	if reason := dispatchBudget(finalCapture, j, finalCandidate, cfg, d.now(), existing); reason != "" {
		return empty, reason
	}
	decisions = arbiter.admit(final, []policy.Candidate{finalCandidate}, cfg, d.now(), retryUUID)
	if len(decisions) != 1 || !decisions[0].Admitted {
		return empty, reasonSafetyStateChanged
	}
	allowed := map[string]bool{}
	for _, node := range finalCandidate.PlacementTargetNodes {
		allowed[node] = true
	}
	if len(allowed) == 0 {
		for _, node := range finalCandidate.HintTargetNodes {
			allowed[node] = true
		}
	}
	targets := map[string]bool{}
	for _, placement := range result.Placements {
		node := final.Nodes[placement.NodeName]
		if !allowed[placement.NodeName] || node.UnavailableAsTarget() || !capturedNodeReady(finalCapture, placement.NodeName) {
			return empty, reasonPredictedTargetUnsafe
		}
		if journalNodeCooling(j, placement.NodeName, cfg.PerNodeCooldown(), d.now(), existing, current.Reason) {
			return empty, reasonTargetCooldown
		}
		targets[placement.NodeName] = true
	}
	if reason := d.executionGate(ctx, cfg); reason != "" {
		return empty, reason
	}
	names := make([]string, 0, len(targets))
	for name := range targets {
		names = append(names, name)
	}
	sort.Strings(names)
	historyWindow, valid := dispatchHistoryWindow(finalCapture, cfg)
	if !valid {
		return empty, reasonInvalidCooldown
	}
	finalCandidate.HintTargetNodes = append([]string(nil), hints...)
	return dispatchEvidence{candidate: finalCandidate, owner: finalOwner, ir: finalIR, fingerprint: fingerprint, targets: names,
		historyWindow: historyWindow}, ""
}

// Normalize independent logical source copies at the existing audited boundary.
// Both versions exclude the same non-persisted Pod observations. The legacy
// branch retains its exact byte-level format for pre-upgrade prepared intents.
func dispatchSourceFingerprint(owner *v1beta1.InferenceService, ir *v1beta1.InferenceReplica, pods []corev1.Pod, instance int32, version dispatchFingerprintVersion) (string, error) {
	if owner == nil || ir == nil {
		return "", fmt.Errorf("source owner or replica is missing")
	}
	normalized := make([]corev1.Pod, len(pods))
	for i := range pods {
		normalized[i] = *pods[i].DeepCopy()
		normalized[i].ResourceVersion = ""
		normalized[i].ManagedFields = nil
		normalized[i].Status = corev1.PodStatus{}
	}
	sort.Slice(normalized, func(i, j int) bool { return normalized[i].Name < normalized[j].Name })
	rows, err := alfredstatus.Rows(&ir.Status)
	if err != nil {
		return "", fmt.Errorf("source status: %w", err)
	}
	var row *v1beta1.OMENativeInstanceStatus
	for i := range rows {
		if rows[i].Index == instance {
			row = &rows[i]
			break
		}
	}
	if row == nil {
		return "", fmt.Errorf("source instance %d has no status row", instance)
	}
	// These Pod-derived observations are not part of either stored encoding.
	row.ReadyPodCount = 0
	row.ScheduledPodCount = 0
	row.NodesOccupied = nil
	if version == dispatchFingerprintSemantic {
		return dispatchSemanticSourceFingerprint(owner, ir, row, normalized)
	}
	if version != dispatchFingerprintLegacy {
		return "", fmt.Errorf("unsupported source fingerprint version")
	}
	raw, err := json.Marshal(struct {
		OwnerUID        string
		OwnerGeneration int64
		IRUID           string
		IRGeneration    int64
		Revision        string
		Row             *v1beta1.OMENativeInstanceStatus
		Pods            []corev1.Pod
	}{string(owner.UID), owner.Generation, string(ir.UID), ir.Generation, ir.Status.CurrentRevision, row, normalized})
	if err != nil {
		return "", fmt.Errorf("source fingerprint: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func capturedNodeReady(s *input.Snapshot, name string) bool {
	for _, object := range s.Objects {
		var node corev1.Node
		if json.Unmarshal(object.Raw, &node) != nil || node.Kind != "Node" || node.APIVersion != "v1" || node.Name != name {
			continue
		}
		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady {
				return condition.Status == corev1.ConditionTrue
			}
		}
	}
	return false
}

// beneficiaryWaits reads the gang a domain move makes room for on the lossless
// reader, from its beneficiary "<namespace>/<name>/<component>/<index>@<domain>":
// its InferenceService exists and is not being deleted, and its Instance has
// pods, none bound to a node, being deleted or held by a scheduling gate. It
// returns why the move waits, or "".
func (d *Dispatcher) beneficiaryWaits(ctx context.Context, beneficiary string) string {
	b, ok := snapshot.ParseBeneficiary(beneficiary)
	if !ok {
		return reasonBeneficiaryInvalid
	}
	var owner v1beta1.InferenceService
	switch err := d.Reader.Get(ctx, b.Workload, &owner); {
	case apierrors.IsNotFound(err), err == nil && owner.DeletionTimestamp != nil:
		return reasonBeneficiaryGone
	case err != nil:
		return reasonBeneficiaryUnavailable
	}
	var pods corev1.PodList
	if err := d.Reader.List(ctx, &pods, client.InNamespace(b.Workload.Namespace), client.MatchingLabels{
		constants.InferenceServicePodLabelKey: b.Workload.Name, constants.OMEComponentLabel: string(b.Component),
		constants.OMEInstanceIndexLabel: strconv.Itoa(int(b.Instance))}); err != nil {
		return reasonBeneficiaryUnavailable
	}
	if len(pods.Items) == 0 || slices.ContainsFunc(pods.Items, func(p corev1.Pod) bool { return !snapshot.WaitsForRoom(&p) }) {
		return reasonBeneficiaryGone
	}
	return ""
}
