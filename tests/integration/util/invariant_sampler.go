package util

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// PairServingSustainWindow is how long, in seconds, serving engine and decoder
// pods that cannot pair must stay that way before it counts as a violation. A
// real break lasts at least one pod startup, because the new pods must come
// Ready before a pair can form again. A shorter one is a watch that delivered
// a label change and a serving change in two events.
const PairServingSustainWindow = 5.0

const (
	// InvariantSampleInterval is how often the invariant sampler reads the cluster.
	InvariantSampleInterval = time.Second
	// InvariantSustainWindow is how long a broken invariant must persist before
	// it counts: PairServingSustainWindow as a duration.
	InvariantSustainWindow = time.Duration(PairServingSustainWindow * float64(time.Second))
	// invariantReadTimeout bounds the apiserver reads of one sample.
	invariantReadTimeout = 15 * time.Second
	// InvariantPodCountTolerance is the default PodCountTolerance: how long a
	// row's podCount may differ from the pod list before it counts. The
	// engine rewrites the counter when a step completes, not when a pod
	// appears or disappears.
	InvariantPodCountTolerance = 15 * time.Second
	// InvariantReadyRowTolerance is the default ReadyRowTolerance: how long a
	// Ready row may stand over a set that does not serve before it counts.
	// The phase is rewritten by the status pass that follows a pod leaving
	// rotation, so a shorter disagreement is publication lag, not a false
	// row. On a KIND cluster that lag stays under ten seconds.
	InvariantReadyRowTolerance = 10 * time.Second
	// InvariantHoldWindow is the default HoldWindow: how long the party a
	// rollout hold waits on may stand still before the hold counts as having
	// no way out. It is the longest wait a spec gives one step to land; a
	// party still for that long has already outlasted the spec's own wait.
	InvariantHoldWindow = LongTimeout

	// The invariants by name: enough Instances keep a routable serving pod
	// that can pair (I1), every traffic share has a routable serving pod on
	// its revision (I2), every rollout hold has a deadline ahead or waits on
	// something that moves (I3), and each Instance row tells the truth about
	// its pods (I4). A pod serves only when it is routable and in rotation
	// (routableServingPod), one definition the readings share.
	InvariantPairableCapacity = "I1"
	InvariantTrafficBacked    = "I2"
	InvariantBoundedWaits     = "I3"
	InvariantStatusTruth      = "I4"
	// ReadingBudgetPlusOne names a reading recorded on its own, never under
	// I1: a Component exactly one Instance short of its floor while an
	// Instance it promoted has not proven itself since. The budget admitted
	// that one start before the promoted Instance crashed, so the shortfall
	// is the budget plus one, and whether that is a gap is decided apart
	// from the floor.
	ReadingBudgetPlusOne = "budget-plus-one"
)

// invariantComponents are the Components an InferenceService projects a
// workload for: every role. The pairing checks read only the engine and the
// decoder.
var invariantComponents = v1beta1.RoleTypes()

// ComponentBudget is what one Component owes while it rolls: Desired pods,
// and the disruption budget the engine resolved for it.
type ComponentBudget struct {
	Desired int32
	// MaxUnavailable is escalation.BudgetNoLimit when no layer caps disruption,
	// which leaves the Component without a serving floor.
	MaxUnavailable int32
}

// InvariantTarget names one InferenceService to sample.
type InvariantTarget struct {
	Namespace string
	Name      string
	// Budgets pins the per-Component budgets. nil derives them on every sample
	// from the InferenceReplicas the InferenceService projected and its
	// rollout groups (DeriveComponentBudgets).
	Budgets map[v1beta1.ComponentType]ComponentBudget
}

// InvariantTargetSource lists the InferenceServices to sample right now.
type InvariantTargetSource func(ctx context.Context) ([]InvariantTarget, error)

// InvariantViolation is one invariant that stayed broken for the whole
// sustain window.
type InvariantViolation struct {
	// Invariant is I1 (pairable capacity), I2 (traffic backed), I3 (bounded
	// waits), I4 (status truth) or the named reading ReadingBudgetPlusOne.
	Invariant string
	// Target is the namespace/name of the InferenceService.
	Target string
	// Subject is the Component, traffic target or Instance row concerned.
	Subject string
	// FirstDetail describes the first failing sample in words, Detail the
	// latest one; the window between them may have changed shape.
	FirstDetail string
	Detail      string
	FirstSeen   time.Time
	LastSeen    time.Time
	// Count is the number of samples that saw the violation past the window.
	Count int
}

// InvariantSamplerOptions tunes one sampler; zero values take the defaults.
type InvariantSamplerOptions struct {
	Interval time.Duration
	Sustain  time.Duration
	// PodCountTolerance is how long a row's podCount may differ from the pod
	// list before it counts; zero takes InvariantPodCountTolerance.
	PodCountTolerance time.Duration
	// ReadyRowTolerance is how long a Ready row may stand over a set that
	// does not serve before it counts; zero takes InvariantReadyRowTolerance.
	ReadyRowTolerance time.Duration
	// HoldWindow is how long the party a rollout hold waits on may stand
	// still before the hold counts as having no way out; zero takes
	// InvariantHoldWindow.
	HoldWindow time.Duration
	// Enforce makes Report fail the spec on a violation; otherwise Report only
	// writes the violations out.
	Enforce bool
}

// withInvariantDefaults fills the zero options with their defaults.
func withInvariantDefaults(opts InvariantSamplerOptions) InvariantSamplerOptions {
	if opts.Interval <= 0 {
		opts.Interval = InvariantSampleInterval
	}
	if opts.Sustain <= 0 {
		opts.Sustain = InvariantSustainWindow
	}
	if opts.PodCountTolerance <= 0 {
		opts.PodCountTolerance = InvariantPodCountTolerance
	}
	if opts.ReadyRowTolerance <= 0 {
		opts.ReadyRowTolerance = InvariantReadyRowTolerance
	}
	if opts.HoldWindow <= 0 {
		opts.HoldWindow = InvariantHoldWindow
	}
	return opts
}

// InvariantSampler reads an InferenceService's pods, status and projected
// InferenceReplicas on an interval and records every invariant that stays
// broken for the sustain window. It only reads from the cluster.
type InvariantSampler struct {
	reader  client.Reader
	targets InvariantTargetSource
	opts    InvariantSamplerOptions
	now     func() time.Time

	mu sync.Mutex
	// armed is, per target and Component, the desired count the serving floor
	// was last seen fully met at; the floor applies only while it matches.
	armed map[string]int32
	// motion is, per target and Component, what the sampler remembers between
	// samples to tell a hold that waits on something moving from one that
	// has no way out.
	motion   map[string]*componentMotion
	open     map[string]*openSpan
	recorded map[string]*InvariantViolation
	samples  int
	readErrs int
	lastErr  string

	started  bool
	stopOnce sync.Once
	done     chan struct{}
	finished chan struct{}
}

// openSpan is a violation seen on every sample since its first failing one.
type openSpan struct {
	since time.Time
	// first is the detail of the first failing sample, detail the latest.
	first, detail string
}

// finding is one broken invariant in one sample.
type finding struct {
	invariant, target, subject, detail string
	// window is how long the finding must stand before it counts; zero
	// takes the sampler's sustain window.
	window time.Duration
}

func (f finding) key() string { return f.invariant + "|" + f.target + "|" + f.subject }

// NewInvariantSampler builds a sampler for one InferenceService.
func NewInvariantSampler(reader client.Reader, target InvariantTarget, opts InvariantSamplerOptions) *InvariantSampler {
	return NewInvariantSamplerFromSource(reader, func(context.Context) ([]InvariantTarget, error) {
		return []InvariantTarget{target}, nil
	}, opts)
}

// NewInvariantSamplerFromSource builds a sampler whose targets source lists
// on every sample, so InferenceServices a spec creates later are picked up.
func NewInvariantSamplerFromSource(reader client.Reader, source InvariantTargetSource, opts InvariantSamplerOptions) *InvariantSampler {
	return &InvariantSampler{
		reader:   reader,
		targets:  source,
		opts:     withInvariantDefaults(opts),
		now:      time.Now,
		armed:    map[string]int32{},
		motion:   map[string]*componentMotion{},
		open:     map[string]*openSpan{},
		recorded: map[string]*InvariantViolation{},
		done:     make(chan struct{}),
		finished: make(chan struct{}),
	}
}

// Start runs the sampling loop until Stop or ctx ends. Returns immediately.
func (s *InvariantSampler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	go s.run(ctx)
}

func (s *InvariantSampler) run(ctx context.Context) {
	defer close(s.finished)
	tick := time.NewTicker(s.opts.Interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case <-tick.C:
			// A tick that was ready when Stop closed done must not read
			// the cluster after the spec has handed over to its cleanup.
			select {
			case <-ctx.Done():
				return
			case <-s.done:
				return
			default:
			}
			s.sample(ctx)
		}
	}
}

// Stop ends sampling, waits for a sample in flight, and returns the
// violations recorded so far. Safe to call more than once.
func (s *InvariantSampler) Stop() []InvariantViolation {
	s.stopOnce.Do(func() { close(s.done) })
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if started {
		<-s.finished
	}
	return s.Violations()
}

// Violations returns the recorded violations, earliest first.
func (s *InvariantSampler) Violations() []InvariantViolation {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]InvariantViolation, 0, len(s.recorded))
	for _, v := range s.recorded {
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].FirstSeen.Equal(out[j].FirstSeen) {
			return out[i].FirstSeen.Before(out[j].FirstSeen)
		}
		if out[i].Invariant != out[j].Invariant {
			return out[i].Invariant < out[j].Invariant
		}
		return out[i].Target+out[i].Subject < out[j].Target+out[j].Subject
	})
	return out
}

// Report writes the sampler's outcome to the spec's log and, when there are
// violations, attaches them to the spec report. With Enforce set a violation
// fails the spec through g; otherwise the report is advisory.
func (s *InvariantSampler) Report(g gomega.Gomega) {
	violations := s.Violations()
	s.mu.Lock()
	samples, readErrs, lastErr := s.samples, s.readErrs, s.lastErr
	s.mu.Unlock()
	mode := "advisory"
	if s.opts.Enforce {
		mode = "enforced"
	}
	fmt.Fprintf(ginkgo.GinkgoWriter, "OMENative invariant sampler (%s): %d samples, %d read errors, %d violations sustained for %s\n",
		mode, samples, readErrs, len(violations), s.opts.Sustain)
	if readErrs > 0 {
		fmt.Fprintf(ginkgo.GinkgoWriter, "  last read error: %s\n", lastErr)
	}
	if len(violations) == 0 {
		return
	}
	text := formatInvariantViolations(violations)
	fmt.Fprint(ginkgo.GinkgoWriter, text)
	ginkgo.AddReportEntry("OMENative invariant violations ("+mode+")", text)
	if s.opts.Enforce {
		g.Expect(violations).To(gomega.BeEmpty(), "OMENative invariants stayed broken for %s:\n%s", s.opts.Sustain, text)
	}
}

// formatInvariantViolations renders one line per violation, with the first
// sample's message beside the last one's so the whole window is explained.
func formatInvariantViolations(violations []InvariantViolation) string {
	var b strings.Builder
	for _, v := range violations {
		detail := v.Detail + " (same at first and last sample)"
		if v.FirstDetail != v.Detail {
			detail = "first sample: " + v.FirstDetail + "; last sample: " + v.Detail
		}
		fmt.Fprintf(&b, "  %s %s %s: first %s, last %s, %d samples: %s\n",
			v.Invariant, v.Target, v.Subject,
			v.FirstSeen.UTC().Format(time.RFC3339), v.LastSeen.UTC().Format(time.RFC3339), v.Count, detail)
	}
	return b.String()
}

func (s *InvariantSampler) noteError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readErrs++
	s.lastErr = err.Error()
}

// sample reads every target once and folds the findings. A read error
// discards the whole sample, so open spans neither grow nor close on it.
func (s *InvariantSampler) sample(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			s.noteError(fmt.Errorf("sample panicked: %v", r))
		}
	}()
	rctx, cancel := context.WithTimeout(ctx, invariantReadTimeout)
	defer cancel()
	targets, err := s.targets(rctx)
	if err != nil {
		s.noteError(fmt.Errorf("list targets: %w", err))
		return
	}
	observations := make([]*targetObservation, 0, len(targets))
	for _, t := range targets {
		obs, err := observeTarget(rctx, s.reader, t)
		if err != nil {
			s.noteError(fmt.Errorf("%s/%s: %w", t.Namespace, t.Name, err))
			return
		}
		observations = append(observations, obs)
	}
	s.mu.Lock()
	now := s.now()
	var findings []finding
	for _, obs := range observations {
		findings = append(findings, evaluateTarget(obs, s.armed, s.opts)...)
		findings = append(findings, holdFindings(obs, s.motion, now, s.opts)...)
	}
	s.foldLocked(now, findings)
	s.mu.Unlock()
}

// foldLocked advances the debounce by one sample taken at now: a finding
// opens a span on its first sample, is recorded once the span reaches its
// window (the sustain window, or the finding's own when longer), and closes
// its span on the first sample without it.
func (s *InvariantSampler) foldLocked(now time.Time, findings []finding) {
	s.samples++
	seen := map[string]bool{}
	for _, f := range findings {
		k := f.key()
		seen[k] = true
		span := s.open[k]
		if span == nil {
			span = &openSpan{since: now, first: f.detail}
			s.open[k] = span
		}
		span.detail = f.detail
		window := s.opts.Sustain
		if f.window > window {
			window = f.window
		}
		if now.Sub(span.since) < window {
			continue
		}
		v := s.recorded[k]
		if v == nil {
			v = &InvariantViolation{Invariant: f.invariant, Target: f.target, Subject: f.subject, FirstDetail: span.first, FirstSeen: span.since}
			s.recorded[k] = v
		}
		v.LastSeen = now
		v.Detail = f.detail
		v.Count++
	}
	for k := range s.open {
		if !seen[k] {
			delete(s.open, k)
		}
	}
}

// targetObservation is one read of everything the invariants need about one
// InferenceService.
type targetObservation struct {
	target InvariantTarget
	isvc   *v1beta1.InferenceService
	// pods are every OMENative pod of the InferenceService, any state.
	pods []*corev1.Pod
	// rows are the decoded Instance rows per Component.
	rows    map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus
	budgets map[v1beta1.ComponentType]ComponentBudget
	// replicas are the projected InferenceReplicas per Component, read for
	// their rollout hold, retry records and pause flag.
	replicas map[v1beta1.ComponentType]*v1beta1.InferenceReplica
	// setSizes is, per Component, how many pods one Instance owns: the sum
	// of the runner sizes the InferenceReplica declares.
	setSizes map[v1beta1.ComponentType]int32
}

// observeTarget reads the InferenceService, its OMENative pods and its
// projected InferenceReplicas. A deleted InferenceService yields an empty
// observation, which closes every span of the target.
func observeTarget(ctx context.Context, reader client.Reader, t InvariantTarget) (*targetObservation, error) {
	obs := &targetObservation{target: t}
	isvc := &v1beta1.InferenceService{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: t.Name}, isvc); err != nil {
		if apierrors.IsNotFound(err) {
			return obs, nil
		}
		return nil, fmt.Errorf("get InferenceService: %w", err)
	}
	obs.isvc = isvc

	podList := &corev1.PodList{}
	if err := reader.List(ctx, podList, client.InNamespace(t.Namespace), client.MatchingLabels{
		LabelManagedByKey:                     ManagedByOMENativeValue,
		constants.InferenceServicePodLabelKey: t.Name,
	}); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	for i := range podList.Items {
		obs.pods = append(obs.pods, &podList.Items[i])
	}

	irList := &v1beta1.InferenceReplicaList{}
	if err := reader.List(ctx, irList, client.InNamespace(t.Namespace)); err != nil {
		return nil, fmt.Errorf("list InferenceReplicas: %w", err)
	}
	replicas := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{}
	obs.rows = map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{}
	obs.setSizes = map[v1beta1.ComponentType]int32{}
	for i := range irList.Items {
		ir := &irList.Items[i]
		if ir.ParentName() != t.Name {
			continue
		}
		for _, c := range invariantComponents {
			if ir.Name != irprojector.InferenceReplicaName(t.Name, c) {
				continue
			}
			rows, err := DecodedInstanceStatuses(ir)
			if err != nil {
				return nil, fmt.Errorf("decode InferenceReplica %s: %w", ir.Name, err)
			}
			replicas[c] = ir
			obs.rows[c] = rows
			obs.setSizes[c] = instanceSetSize(ir)
		}
	}
	obs.replicas = replicas
	obs.budgets = t.Budgets
	if obs.budgets == nil {
		obs.budgets = DeriveComponentBudgets(isvc, replicas)
	}
	return obs, nil
}

// DeriveComponentBudgets reads the engine's own numbers for each Component:
// the replicas it projected onto the InferenceReplica, and the stricter of
// the per-Component rollingUpdate.maxUnavailable and the rollout group's
// maxUnavailable, both resolved by the engine's resolvers (a percent rounds
// up). A Component no layer caps gets escalation.BudgetNoLimit.
func DeriveComponentBudgets(isvc *v1beta1.InferenceService, replicas map[v1beta1.ComponentType]*v1beta1.InferenceReplica) map[v1beta1.ComponentType]ComponentBudget {
	out := map[v1beta1.ComponentType]ComponentBudget{}
	var groups []coordination.ResolvedGroup
	if isvc != nil {
		groups = coordination.ResolveGroups(isvc.Spec.Rollout, coordination.GroupDefaults{})
	}
	for c, ir := range replicas {
		if ir == nil || ir.Spec.Replicas == nil {
			continue
		}
		desired := *ir.Spec.Replicas
		var ru *workloadtypes.RollingUpdate
		if lc := ir.Spec.Lifecycle; lc != nil && lc.UpdateStrategy != nil && lc.UpdateStrategy.RollingUpdate != nil {
			ru = &workloadtypes.RollingUpdate{MaxUnavailable: lc.UpdateStrategy.RollingUpdate.MaxUnavailable}
		}
		budget := escalation.PerComponentMaxUnavailableBudget(ru, desired)
		if g, ok := coordination.MembershipFor(groups, c); ok {
			budget = stricterBudget(budget, coordination.MaxUnavailableBudget(g.Pacing, desired))
		}
		out[c] = ComponentBudget{Desired: desired, MaxUnavailable: budget}
	}
	return out
}

// stricterBudget composes two disruption caps the way the engine does: the
// smaller one wins, and a layer without a cap defers to the other.
func stricterBudget(a, b int32) int32 {
	switch {
	case a == escalation.BudgetNoLimit:
		return b
	case b == escalation.BudgetNoLimit:
		return a
	case b < a:
		return b
	}
	return a
}

// instanceSetSize is the number of pods one Instance of the InferenceReplica
// owns: the sum of its runner sizes. An InferenceReplica that publishes no
// runners is read as single-pod.
func instanceSetSize(ir *v1beta1.InferenceReplica) int32 {
	var n int32
	for _, r := range ir.Spec.Runners {
		n += r.Size
	}
	if n < 1 {
		return 1
	}
	return n
}

// activeSetPods picks the pods of an Instance's current set: those carrying
// the row's incarnation label, and any pod without the label.
func activeSetPods(row v1beta1.OMENativeInstanceStatus, pods []*corev1.Pod) []*corev1.Pod {
	var set []*corev1.Pod
	for _, pod := range pods {
		if inc, ok := query.InstanceIncarnationFromLabels(pod); ok && inc != row.Incarnation {
			continue
		}
		set = append(set, pod)
	}
	return set
}

// failedReplacementBesideServingSource reports the one shape in which a
// Failed row may stand over a serving set: the attempt that failed is still
// on the row as its operation, being torn down, and the failure record
// names a pod of that attempt rather than one of the serving pods. Once the
// attempt is gone the row settles, and a settled row whose source serves
// publishes Ready with the failed attempt kept on record, so the Failed
// word there is a finding.
func failedReplacementBesideServingSource(row v1beta1.OMENativeInstanceStatus, serving []*corev1.Pod) bool {
	return row.Operation != nil && failureNamesReplacement(row, serving)
}

// failureNamesReplacement reports a row whose failure record names a pod
// other than the serving ones.
func failureNamesReplacement(row v1beta1.OMENativeInstanceStatus, serving []*corev1.Pod) bool {
	if row.LastFailure == nil || row.LastFailure.PodName == "" {
		return false
	}
	for _, pod := range serving {
		if pod.Name == row.LastFailure.PodName {
			return false
		}
	}
	return true
}

// remembersCrash reports a row whose failure record is dated after the row
// entered Ready: a failure of the set it promoted, not of one it replaced.
func remembersCrash(row v1beta1.OMENativeInstanceStatus) bool {
	return row.LastFailure != nil && row.ReadySince != nil && row.LastFailure.Time.After(row.ReadySince.Time)
}

// restartedSince reports a pod whose main container ran again after since:
// its last run ended after that time, or its current run began after it. A
// pod created after since is a new pod, not one of the pods that were Ready
// then: the first run of its container began after since by construction and
// is no restart.
func restartedSince(pod *corev1.Pod, since time.Time) bool {
	if pod.DeletionTimestamp != nil || (!pod.CreationTimestamp.IsZero() && pod.CreationTimestamp.After(since)) {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != constants.MainContainerName {
			continue
		}
		if t := cs.LastTerminationState.Terminated; t != nil && t.FinishedAt.After(since) {
			return true
		}
		if r := cs.State.Running; r != nil && r.StartedAt.After(since) {
			return true
		}
	}
	return false
}

// unprovenPromotedInstance finds an Instance that was promoted and has not
// proven itself since: its row remembers a crash after it entered Ready, or
// a pod of its current set restarted after that time.
func unprovenPromotedInstance(rows []v1beta1.OMENativeInstanceStatus, byIndex map[int32][]*corev1.Pod) (int32, bool) {
	for _, row := range rows {
		if row.ReadySince == nil || row.ReadySince.IsZero() {
			continue
		}
		if remembersCrash(row) {
			return row.Index, true
		}
		for _, pod := range activeSetPods(row, byIndex[row.Index]) {
			if restartedSince(pod, row.ReadySince.Time) {
				return row.Index, true
			}
		}
	}
	return 0, false
}

// failureNote renders the row's failure record for a violation line.
func failureNote(row v1beta1.OMENativeInstanceStatus) string {
	if row.LastFailure == nil {
		return "no failure record"
	}
	return fmt.Sprintf("failure record names pod %s (%s)", row.LastFailure.PodName, row.LastFailure.Reason)
}

// podInRotation reports a pod that is not terminating, Ready, and holding
// the controller's serving gate: the state of every pod of a set that is
// up, workers included. Whether such a pod takes traffic is a second
// question, answered by routableServingPod.
func podInRotation(pod *corev1.Pod) bool {
	return pod != nil && pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod)
}

// routableServingPod reports a pod that takes traffic: one the routing
// Service may hold (the leader of a gang, the one pod of a single-pod
// Instance) that is in rotation. A worker is never an endpoint of the
// routing Service, so a Ready worker takes no traffic. Every reading that
// asks whether an Instance or a revision serves asks it of this predicate.
func routableServingPod(pod *corev1.Pod) bool {
	return podInRotation(pod) && query.RoutedRunner(pod)
}

func podsByIndex(pods []*corev1.Pod) map[int32][]*corev1.Pod {
	out := map[int32][]*corev1.Pod{}
	for _, pod := range pods {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			out[idx] = append(out[idx], pod)
		}
	}
	return out
}

func podsByComponent(pods []*corev1.Pod) map[v1beta1.ComponentType][]*corev1.Pod {
	out := map[v1beta1.ComponentType][]*corev1.Pod{}
	for _, pod := range pods {
		c := v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel])
		if c == "" {
			continue
		}
		out[c] = append(out[c], pod)
	}
	return out
}

func pairingPeer(c v1beta1.ComponentType) (v1beta1.ComponentType, bool) {
	switch c {
	case v1beta1.EngineComponent:
		return v1beta1.DecoderComponent, true
	case v1beta1.DecoderComponent:
		return v1beta1.EngineComponent, true
	}
	return "", false
}

// pairingTransitionInFlight reports a protocol change under way: the
// routable serving engine and decoder pods show two different non-empty
// protocols, or the InferenceService spec names a protocol one of them does
// not carry. Workers carry the protocol label too but take no traffic, so a
// Ready worker left on the old protocol does not keep a change in flight.
func pairingTransitionInFlight(byComp map[v1beta1.ComponentType][]*corev1.Pod, specProtocol string) bool {
	protocols := map[string]bool{}
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		for _, pod := range byComp[c] {
			if !routableServingPod(pod) {
				continue
			}
			protocol := pod.Labels[query.LabelPairingProtocol]
			if protocol != specProtocol {
				return true
			}
			if protocol != "" {
				protocols[protocol] = true
			}
		}
	}
	return len(protocols) > 1
}

// servingInstances groups a Component's routable serving pods by Instance
// index. An Instance serves when it has one: a gang whose leader is down
// serves nothing however many workers are Ready, and two pods of one index
// during a surge are one serving Instance.
func servingInstances(pods []*corev1.Pod) map[int32][]*corev1.Pod {
	out := map[int32][]*corev1.Pod{}
	for _, pod := range pods {
		if !routableServingPod(pod) {
			continue
		}
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			out[idx] = append(out[idx], pod)
		}
	}
	return out
}

// countPairableInstances counts the serving Instances of one pairing
// Component that can pair: a routable serving pod with an empty protocol,
// or with a protocol a serving peer Instance shares or leaves empty.
func countPairableInstances(serving, peers map[int32][]*corev1.Pod) int32 {
	peerProtocols := map[string]bool{}
	for _, pods := range peers {
		for _, pod := range pods {
			peerProtocols[pod.Labels[query.LabelPairingProtocol]] = true
		}
	}
	var n int32
	for _, pods := range serving {
		for _, pod := range pods {
			protocol := pod.Labels[query.LabelPairingProtocol]
			if protocol == "" || peerProtocols[""] || peerProtocols[protocol] {
				n++
				break
			}
		}
	}
	return n
}

// instanceIndexes lists the indexes of an Instance map in order, for a line.
func instanceIndexes(m map[int32][]*corev1.Pod) string {
	idxs := make([]int, 0, len(m))
	for idx := range m {
		idxs = append(idxs, int(idx))
	}
	if len(idxs) == 0 {
		return "none"
	}
	sort.Ints(idxs)
	parts := make([]string, len(idxs))
	for i, idx := range idxs {
		parts[i] = strconv.Itoa(idx)
	}
	return strings.Join(parts, ",")
}

// operationNote renders whether the row still carries an operation.
func operationNote(row v1beta1.OMENativeInstanceStatus) string {
	if row.Operation == nil {
		return "no operation on the row"
	}
	return fmt.Sprintf("operation %s at step %s on the row", row.Operation.Type, row.Operation.Step)
}

func sortedComponents[T any](m map[v1beta1.ComponentType]T) []v1beta1.ComponentType {
	out := make([]v1beta1.ComponentType, 0, len(m))
	for c := range m {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func podNames(pods []*corev1.Pod) string {
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	sort.Strings(names)
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ",")
}

// podRestarts lists each pod's restart count, summed over its containers
// as kubectl shows it.
func podRestarts(pods []*corev1.Pod) string {
	parts := make([]string, 0, len(pods))
	for _, pod := range pods {
		var n int32
		for _, cs := range pod.Status.ContainerStatuses {
			n += cs.RestartCount
		}
		parts = append(parts, fmt.Sprintf("%s=%d", pod.Name, n))
	}
	sort.Strings(parts)
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ",")
}

// targetReading is one observation arranged the way the invariants read
// it: the target's name as every finding prints it, the pods by Component
// and, per Component, by Instance index.
type targetReading struct {
	*targetObservation
	name    string
	byComp  map[v1beta1.ComponentType][]*corev1.Pod
	byIndex map[v1beta1.ComponentType]map[int32][]*corev1.Pod
}

func newTargetReading(obs *targetObservation) *targetReading {
	r := &targetReading{
		targetObservation: obs,
		name:              obs.target.Namespace + "/" + obs.target.Name,
		byComp:            podsByComponent(obs.pods),
		byIndex:           map[v1beta1.ComponentType]map[int32][]*corev1.Pod{},
	}
	for c, pods := range r.byComp {
		r.byIndex[c] = podsByIndex(pods)
	}
	return r
}

// evaluateTarget reads one observation against invariants I1, I2 and I4 and
// returns what is broken right now. desiredMet keeps, per target and
// Component, the desired count last served in full, so a Component that is
// still starting or scaling up is not read as a drop. opts carries the
// per-rule tolerances, already filled with their defaults.
func evaluateTarget(obs *targetObservation, desiredMet map[string]int32, opts InvariantSamplerOptions) []finding {
	if obs == nil || obs.isvc == nil {
		return nil
	}
	r := newTargetReading(obs)
	out := pairableCapacityFindings(r, desiredMet)
	out = append(out, trafficBackedFindings(r)...)
	return append(out, statusTruthFindings(r, opts)...)
}

// pairableCapacityFindings is invariant I1: once a Component has served its
// desired count of Instances, at least desired minus maxUnavailable of them
// keep a routable serving pod that can pair. An Instance counts once however
// many pods it owns. A shortfall of exactly one while a promoted Instance is
// unproven is recorded under its own name, ReadingBudgetPlusOne, never under
// I1.
func pairableCapacityFindings(r *targetReading, desiredMet map[string]int32) []finding {
	specProtocol := ""
	if r.isvc.Spec.Rollout != nil && r.isvc.Spec.Rollout.PairingProtocol != nil {
		specProtocol = *r.isvc.Spec.Rollout.PairingProtocol
	}
	_, hasEngine := r.budgets[v1beta1.EngineComponent]
	_, hasDecoder := r.budgets[v1beta1.DecoderComponent]
	inFlight := hasEngine && hasDecoder && pairingTransitionInFlight(r.byComp, specProtocol)
	var out []finding
	for _, c := range sortedComponents(r.budgets) {
		budget := r.budgets[c]
		serving := servingInstances(r.byComp[c])
		key := r.name + "/" + string(c)
		if int32(len(serving)) >= budget.Desired {
			desiredMet[key] = budget.Desired
		}
		if desiredMet[key] != budget.Desired || budget.MaxUnavailable == escalation.BudgetNoLimit {
			continue
		}
		floor := budget.Desired - budget.MaxUnavailable
		if floor <= 0 {
			continue
		}
		pairable := int32(len(serving))
		pairNote := ""
		if peer, ok := pairingPeer(c); ok && inFlight {
			pairable = countPairableInstances(serving, servingInstances(r.byComp[peer]))
			pairNote = fmt.Sprintf("; pairing transition to %q in flight", specProtocol)
		}
		if pairable >= floor {
			continue
		}
		detail := fmt.Sprintf("%d pairable serving Instances, floor %d (desired %d, maxUnavailable %d; serving Instances: %s%s)",
			pairable, floor, budget.Desired, budget.MaxUnavailable, instanceIndexes(serving), pairNote)
		name := InvariantPairableCapacity
		if floor-pairable == 1 {
			if idx, ok := unprovenPromotedInstance(r.rows[c], r.byIndex[c]); ok {
				name = ReadingBudgetPlusOne
				detail += fmt.Sprintf("; instance %d was promoted and has not proven itself since", idx)
			}
		}
		out = append(out, finding{invariant: name, target: r.name, subject: string(c), detail: detail})
	}
	return out
}

// trafficBackedFindings is invariant I2: every traffic target with a share
// has a routable serving pod on its revision. A gang serves only through its
// leader, so a revision whose workers are Ready and whose leader is not
// backs nothing. A Component with no routable serving pod at all is left to
// I1 and I4, since no target could be right then. An unbacked target is one
// of two subjects, each measured as its own window: the revision still has
// pods and none serves, or it has no pod left and other revisions serve.
func trafficBackedFindings(r *targetReading) []finding {
	var out []finding
	for _, c := range sortedComponents(r.isvc.Status.Components) {
		var servingPods []*corev1.Pod
		for _, pod := range r.byComp[c] {
			if routableServingPod(pod) {
				servingPods = append(servingPods, pod)
			}
		}
		if len(servingPods) == 0 {
			continue
		}
		for _, tt := range r.isvc.Status.Components[c].Traffic {
			if tt.Percent <= 0 {
				continue
			}
			hash := query.RevisionFromName(tt.RevisionName).Hash()
			if hash == "" {
				continue
			}
			revisionPods, backed, readyWorkers := revisionBacking(r.byComp[c], hash)
			if backed {
				continue
			}
			subject := string(c) + " " + tt.RevisionName
			if len(revisionPods) > 0 {
				workerNote := ""
				if readyWorkers > 0 {
					workerNote = fmt.Sprintf("; %d of them Ready, all of them workers, and a worker never takes traffic", readyWorkers)
				}
				out = append(out, finding{
					invariant: InvariantTrafficBacked, target: r.name, subject: subject + " (no pod serves)",
					detail: fmt.Sprintf("%d%% of traffic, %d pods carry revision hash %s and none serves%s (revision pods: %s; serving pods: %s)",
						tt.Percent, len(revisionPods), hash, workerNote, podNames(revisionPods), podNames(servingPods)),
				})
				continue
			}
			out = append(out, finding{
				invariant: InvariantTrafficBacked, target: r.name, subject: subject + " (a pod of another revision serves)",
				detail: fmt.Sprintf("%d%% of traffic, no pod carries revision hash %s, the serving pods are on other revisions (serving pods: %s)",
					tt.Percent, hash, podNames(servingPods)),
			})
		}
	}
	return out
}

// revisionBacking reads a Component's pods on one revision: the pods, whether
// one of them is a routable serving pod, and how many are in rotation without
// being routable, the workers that never take traffic.
func revisionBacking(pods []*corev1.Pod, hash string) (revisionPods []*corev1.Pod, backed bool, readyWorkers int) {
	for _, pod := range pods {
		if pod.Labels[query.LabelRevisionHash] != hash {
			continue
		}
		revisionPods = append(revisionPods, pod)
		switch {
		case routableServingPod(pod):
			backed = true
		case podInRotation(pod):
			readyWorkers++
		}
	}
	return revisionPods, backed, readyWorkers
}

// statusTruthFindings is invariant I4: a Ready row's set serves, a Failed
// row's set does not unless the row still carries the attempt whose
// replacement died beside the serving source, and podCount is the number of
// pods the API lists for the index, as the engine counts. A set serves when
// every pod of it is in rotation, its routable pod among them: the pods of
// the index on the row's incarnation, as many as the Component's runners
// declare. Workers alone never make a set serve, whatever size it is read
// at. The Ready and podCount rules each stand for their tolerance before
// they count, since the row is rewritten by the pass after the pods change.
func statusTruthFindings(r *targetReading, opts InvariantSamplerOptions) []finding {
	var out []finding
	for _, c := range sortedComponents(r.rows) {
		size := max(r.setSizes[c], 1)
		for _, row := range r.rows[c] {
			out = append(out, instanceRowFindings(r, c, row, size, opts)...)
		}
	}
	return out
}

// instanceRowFindings reads one Instance row against the pods of its index;
// size is how many pods the Component's runners declare for one set.
func instanceRowFindings(r *targetReading, c v1beta1.ComponentType, row v1beta1.OMENativeInstanceStatus, size int32, opts InvariantSamplerOptions) []finding {
	pods := r.byIndex[c][row.Index]
	set := activeSetPods(row, pods)
	var serving []*corev1.Pod
	routable := false
	for _, pod := range set {
		if podInRotation(pod) {
			serving = append(serving, pod)
			routable = routable || query.RoutedRunner(pod)
		}
	}
	serves := int32(len(serving)) >= size && routable
	subject := string(c) + " instance " + strconv.FormatInt(int64(row.Index), 10)
	var out []finding
	switch {
	case row.Phase == v1beta1.OMENativeInstanceReady && !serves:
		routableNote := ""
		if len(serving) > 0 && !routable {
			routableNote = " and its routable pod is not among them"
		}
		out = append(out, finding{
			invariant: InvariantStatusTruth, target: r.name, subject: subject,
			detail: fmt.Sprintf("row is Ready but %d of %d pods of its set serve%s (servingPodCount %d; restarts: %s; pods: %s)",
				len(serving), size, routableNote, row.ServingPodCount, podRestarts(pods), podNames(pods)),
			window: opts.ReadyRowTolerance,
		})
	case row.Phase == v1beta1.OMENativeInstanceFailed && serves && !failedReplacementBesideServingSource(row, serving):
		// A failure of the promoted set itself, with its pods back
		// and serving, is the engine's considered verdict on a set
		// that keeps restarting; it is recorded as its own subject.
		if remembersCrash(row) {
			out = append(out, finding{
				invariant: InvariantStatusTruth, target: r.name, subject: subject + " (Failed after promotion while the set restarts)",
				detail: fmt.Sprintf("row is Failed with every pod of its set serving (%d of %d); %s at %s, after the row entered Ready at %s (restarts: %s; pods: %s)",
					len(serving), size, failureNote(row), row.LastFailure.Time.UTC().Format(time.RFC3339),
					row.ReadySince.UTC().Format(time.RFC3339), podRestarts(pods), podNames(pods)),
			})
		} else {
			out = append(out, finding{
				invariant: InvariantStatusTruth, target: r.name, subject: subject,
				detail: fmt.Sprintf("row is Failed but every pod of its set serves (%d of %d, pods: %s; %s; %s)",
					len(serving), size, podNames(pods), failureNote(row), operationNote(row)),
			})
		}
	}
	if int32(len(pods)) != row.PodCount {
		out = append(out, finding{
			invariant: InvariantStatusTruth, target: r.name, subject: subject + " podCount",
			detail: fmt.Sprintf("row reports podCount %d, the API lists %d pods for the index (%s)",
				row.PodCount, len(pods), podNames(pods)),
			window: opts.PodCountTolerance,
		})
	}
	return out
}

// componentMotion is what the sampler remembers of one Component between
// samples: a fingerprint of its pods, of its Instance rows and of its
// rollout hold, and when each last changed. A hold is read against these
// marks: a party whose marks are old has stood still.
type componentMotion struct {
	pods, rows, hold       string
	podsAt, rowsAt, holdAt time.Time
	// holdFirst is when the hold now reported (its gate, target and since)
	// was first seen. A hold's clock starts there, never before the sampler
	// looked.
	holdFirst time.Time
}

// noteMotion folds one sample of a Component into the sampler's memory and
// returns the marks. The first sample counts as movement of everything.
func noteMotion(motion map[string]*componentMotion, key, pods, rows, hold string, now time.Time) *componentMotion {
	m := motion[key]
	if m == nil {
		m = &componentMotion{pods: pods, rows: rows, hold: hold, podsAt: now, rowsAt: now, holdAt: now, holdFirst: now}
		motion[key] = m
		return m
	}
	if m.pods != pods {
		m.pods, m.podsAt = pods, now
	}
	if m.rows != rows {
		m.rows, m.rowsAt = rows, now
	}
	if m.hold != hold {
		m.hold, m.holdAt, m.holdFirst = hold, now, now
	}
	return m
}

// holdGatesOnPeers are the gates whose hold waits on another Component. Two
// such holds that name each other can form a deadlock; a budget, retry or
// plan hold waits on the Component's own Instances or on the rollout run.
var holdGatesOnPeers = map[v1beta1.RolloutHoldGate]bool{
	v1beta1.RolloutHoldGatePairing:    true,
	v1beta1.RolloutHoldGateRatio:      true,
	v1beta1.RolloutHoldGateSequential: true,
}

// The two reasons a Sequential hold writes: whose turn it is, or the soak it
// waits out after the previous member.
var (
	sequentialWaitRe = regexp.MustCompile(`\bSequential waiting on (\S+)`)
	sequentialSoakRe = regexp.MustCompile(`\bwaiting out the (\S+) soak after (\S+)`)
	// The next member of a chain held while the finished one is not Ready:
	// the hold waits on that member's readiness, not on a clock.
	sequentialNotReadyRe = regexp.MustCompile(`\bheld while (\S+) is not Ready`)
)

// holdWait is one hold the reading watches: the hold itself, what it waits
// on in words and as Components, the deadline it names when it names one,
// and when what it waits on last moved.
type holdWait struct {
	hold        *v1beta1.RolloutHold
	words       string
	party       []v1beta1.ComponentType
	deadline    time.Time
	hasDeadline bool
	stall       time.Time
}

// motionMarks are the sampler's memory of one target at this sample: the
// marks of each Component that has an InferenceReplica, and of the rollout
// run.
type motionMarks struct {
	component map[v1beta1.ComponentType]*componentMotion
	run       *componentMotion
}

// noteTargetMotion folds one observation into the sampler's memory and
// returns the marks it reads the holds against.
func noteTargetMotion(r *targetReading, motion map[string]*componentMotion, now time.Time) motionMarks {
	marks := motionMarks{component: map[v1beta1.ComponentType]*componentMotion{}}
	for _, c := range sortedComponents(r.replicas) {
		ir := r.replicas[c]
		if ir == nil {
			continue
		}
		marks.component[c] = noteMotion(motion, r.name+"/"+string(c), podSetFingerprint(r.byComp[c]), rowsFingerprint(r.rows[c]), holdIdentity(ir.Status.RolloutHold), now)
	}
	marks.run = noteMotion(motion, r.name+"/rollout", "", rolloutFingerprint(r.isvc), "", now)
	return marks
}

// holdFindings is invariant I3 over one observation: every rollout hold an
// InferenceReplica reports has a way out. Either the hold names a deadline
// still ahead (a retry record's next attempt, a Sequential soak), or the
// party it waits on is moving: a pod of that party was created, deleted or
// changed phase, readiness, revision or image, a row of it changed its
// step, or its own hold lifted or moved. A hold with neither counts once
// the party has stood still for the hold window. Two holds that wait on
// each other, with every pod of both settled and neither moving, are a
// deadlock and count after the sustain window alone. Not read: a Held hold
// (only a new revision releases it), a hold on a paused InferenceReplica or
// under a Paused rollout phase, and a hold whose party is paused or has a
// row waiting on an external authority. motion is the sampler's memory
// across samples, keyed by target and Component.
func holdFindings(obs *targetObservation, motion map[string]*componentMotion, now time.Time, opts InvariantSamplerOptions) []finding {
	if obs == nil || obs.isvc == nil {
		return nil
	}
	r := newTargetReading(obs)
	waits := holdWaits(r, noteTargetMotion(r, motion, now), now)
	out := holdWaitFindings(r, waits, now, opts)
	return append(out, mutualHoldFindings(r, waits, now)...)
}

// holdWaits is every hold the invariant reads, by Component: a hold with a
// gate other than Held, on an InferenceReplica that is not paused and not
// under a Paused rollout phase, whose deadline is not still ahead and whose
// party is not excused. stall is when its party last moved: the latest of
// the hold's own start, its first sighting and every mark of the party, the
// rollout run's too for a Plan hold.
func holdWaits(r *targetReading, marks motionMarks, now time.Time) map[v1beta1.ComponentType]holdWait {
	comps := sortedComponents(r.replicas)
	waits := map[v1beta1.ComponentType]holdWait{}
	for _, c := range comps {
		ir := r.replicas[c]
		mark := marks.component[c]
		if ir == nil || mark == nil {
			continue
		}
		hold := ir.Status.RolloutHold
		if hold == nil || hold.Gate == "" || hold.Gate == v1beta1.RolloutHoldGateHeld {
			continue
		}
		if ir.Spec.Paused || rolloutPhasePaused(r.isvc, c) {
			continue
		}
		deadline, hasDeadline := holdDeadline(hold, ir.Status.RetryBlocks)
		if hasDeadline && deadline.After(now) {
			continue
		}
		words, party := holdParty(c, hold, comps)
		if partyExcused(party, r.targetObservation) {
			continue
		}
		stall := latest(hold.Since.Time, mark.holdFirst)
		for _, p := range party {
			if m := marks.component[p]; m != nil {
				stall = latest(stall, m.podsAt, m.rowsAt, m.holdAt)
			}
		}
		if hold.Gate == v1beta1.RolloutHoldGatePlan {
			stall = latest(stall, marks.run.rowsAt)
		}
		waits[c] = holdWait{hold: hold, words: words, party: party, deadline: deadline, hasDeadline: hasDeadline, stall: stall}
	}
	return waits
}

// holdWaitFindings reads each hold on its own: one whose party has stood
// still for the hold window counts, with the deadline it passed, or the
// lack of one, in its text.
func holdWaitFindings(r *targetReading, waits map[v1beta1.ComponentType]holdWait, now time.Time, opts InvariantSamplerOptions) []finding {
	var out []finding
	for _, c := range sortedComponents(waits) {
		w := waits[c]
		still := now.Sub(w.stall)
		if still < opts.HoldWindow {
			continue
		}
		clock := "it names no deadline"
		if w.hasDeadline {
			clock = fmt.Sprintf("its deadline passed %s ago", now.Sub(w.deadline).Round(time.Second))
		}
		out = append(out, finding{
			invariant: InvariantBoundedWaits, target: r.name, subject: string(c) + " hold " + string(w.hold.Gate),
			detail: fmt.Sprintf("hold with no way out: %s has held %s for %s and %s; it waits on %s, and nothing of that moved for %s (no pod change, no row change, no hold lifted; window %s): %s",
				c, w.hold.Gate, now.Sub(w.hold.Since.Time).Round(time.Second), clock, w.words, still.Round(time.Second), opts.HoldWindow, w.hold.Reason),
		})
	}
	return out
}

// mutualHoldFindings reads the holds in pairs: two that wait on each other,
// each naming the other as its party, no pod of either starting or leaving,
// and nothing of either moved in this sample. The debounce then asks the
// shape to stand for the sustain window, which is the whole wait before it
// counts.
func mutualHoldFindings(r *targetReading, waits map[v1beta1.ComponentType]holdWait, now time.Time) []finding {
	var out []finding
	comps := sortedComponents(waits)
	for i, a := range comps {
		wa := waits[a]
		if !holdGatesOnPeers[wa.hold.Gate] {
			continue
		}
		for _, b := range comps[i+1:] {
			wb := waits[b]
			if !holdGatesOnPeers[wb.hold.Gate] || !containsComponent(wa.party, b) || !containsComponent(wb.party, a) {
				continue
			}
			if podsInFlight(r.byComp[a]) || podsInFlight(r.byComp[b]) {
				continue
			}
			stall := latest(wa.stall, wb.stall)
			if !stall.Before(now) {
				continue
			}
			out = append(out, finding{
				invariant: InvariantBoundedWaits, target: r.name, subject: string(a) + " and " + string(b) + " hold each other",
				detail: fmt.Sprintf("holds wait on each other: %s holds %s waiting on %s and %s holds %s waiting on %s; every pod of both is settled and neither moved for %s: %s: %s; %s: %s",
					a, wa.hold.Gate, b, b, wb.hold.Gate, a, now.Sub(stall).Round(time.Second), a, wa.hold.Reason, b, wb.hold.Reason),
			})
		}
	}
	return out
}

// holdDeadline is the time a hold names as its own end, when it names one.
// A RetryBlock hold ends at the retry record's next attempt for its target
// (any record of the Component when none matches); a Sequential soak hold
// ends once the soak its reason names has run since the hold began. Every
// other gate waits on an event, not on a clock.
func holdDeadline(hold *v1beta1.RolloutHold, blocks []v1beta1.RetryBlock) (time.Time, bool) {
	switch hold.Gate {
	case v1beta1.RolloutHoldGateRetryBlock:
		var mine, anyBlock time.Time
		for _, b := range blocks {
			if b.NextRetryAt == nil {
				continue
			}
			anyBlock = latest(anyBlock, b.NextRetryAt.Time)
			if hold.Target != "" && b.TargetRevision == hold.Target {
				mine = latest(mine, b.NextRetryAt.Time)
			}
		}
		if !mine.IsZero() {
			return mine, true
		}
		return anyBlock, !anyBlock.IsZero()
	case v1beta1.RolloutHoldGateSequential:
		m := sequentialSoakRe.FindStringSubmatch(hold.Reason)
		if m == nil || hold.Since.IsZero() {
			return time.Time{}, false
		}
		soak, err := time.ParseDuration(m[1])
		if err != nil {
			return time.Time{}, false
		}
		return hold.Since.Time.Add(soak), true
	}
	return time.Time{}, false
}

// holdParty names what a hold waits on, in words and as the Components whose
// movement would release it. A pair-floor or ratio hold waits on the
// Components it is balanced against and on its own in-flight pods; a
// Sequential hold on the Component whose turn it is, or on its own soak; a
// budget or retry hold on the Component's own in-flight Instances; a plan
// hold on the rollout run, which any member moving advances; an unknown
// gate on anything in the service.
func holdParty(c v1beta1.ComponentType, hold *v1beta1.RolloutHold, comps []v1beta1.ComponentType) (string, []v1beta1.ComponentType) {
	var others []v1beta1.ComponentType
	for _, o := range comps {
		if o != c {
			others = append(others, o)
		}
	}
	withSelf := append([]v1beta1.ComponentType{c}, others...)
	switch hold.Gate {
	case v1beta1.RolloutHoldGatePairing:
		if peer, ok := pairingPeer(c); ok && containsComponent(comps, peer) {
			return fmt.Sprintf("its peer %s and its own pods", peer), []v1beta1.ComponentType{c, peer}
		}
		return fmt.Sprintf("the other Components (%s) and its own pods", joinComponents(others)), withSelf
	case v1beta1.RolloutHoldGateRatio:
		return fmt.Sprintf("the Components it is balanced against (%s) and its own pods", joinComponents(others)), withSelf
	case v1beta1.RolloutHoldGateSequential:
		if m := sequentialWaitRe.FindStringSubmatch(hold.Reason); m != nil {
			if turn := v1beta1.ComponentType(m[1]); containsComponent(comps, turn) {
				return fmt.Sprintf("%s, whose turn it is", turn), []v1beta1.ComponentType{turn}
			}
		}
		if m := sequentialNotReadyRe.FindStringSubmatch(hold.Reason); m != nil {
			if finished := v1beta1.ComponentType(m[1]); containsComponent(comps, finished) {
				return fmt.Sprintf("%s, whose readiness it waits on", finished), []v1beta1.ComponentType{finished}
			}
		}
		if sequentialSoakRe.MatchString(hold.Reason) {
			return "the soak it names, after which it lifts on its own", []v1beta1.ComponentType{c}
		}
		if len(others) == 0 {
			return "the other members (none)", []v1beta1.ComponentType{c}
		}
		return fmt.Sprintf("the other members (%s)", joinComponents(others)), others
	case v1beta1.RolloutHoldGateBudget, v1beta1.RolloutHoldGateRetryBlock:
		return "its own in-flight Instances", []v1beta1.ComponentType{c}
	case v1beta1.RolloutHoldGatePlan:
		return "the rollout run", comps
	}
	return "anything in the service", comps
}

// partyExcused reports a party that cannot be asked to move: one of its
// InferenceReplicas is paused, its rollout phase is held at a gate, or one
// of its rows waits on an external authority.
func partyExcused(party []v1beta1.ComponentType, obs *targetObservation) bool {
	for _, c := range party {
		if ir := obs.replicas[c]; ir != nil && ir.Spec.Paused {
			return true
		}
		if rolloutPhasePaused(obs.isvc, c) {
			return true
		}
		for _, row := range obs.rows[c] {
			if row.Operation != nil && row.Operation.Waiting != "" {
				return true
			}
		}
	}
	return false
}

// rolloutPhasePaused reports a Component whose rollout phase the service
// publishes as Paused: the operator or the step ladder owns that wait.
func rolloutPhasePaused(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) bool {
	if isvc == nil {
		return false
	}
	return isvc.Status.Components[c].RolloutPhase == v1beta1.RolloutPhasePaused
}

// podsInFlight reports a pod on its way somewhere: deleted and not yet
// gone, or alive and not yet Ready.
func podsInFlight(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			return true
		}
		if !podreadiness.IsPodReady(pod) && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			return true
		}
	}
	return false
}

// podSetFingerprint is what counts as a Component's pods changing: a pod
// created or gone, its deletion issued, its phase, its Ready condition, the
// revision and incarnation it is labelled with and the images it runs.
// Container restarts, the serving gate and the engine's own clocks are not
// pod changes.
func podSetFingerprint(pods []*corev1.Pod) string {
	parts := make([]string, 0, len(pods))
	for _, pod := range pods {
		images := make([]string, 0, len(pod.Spec.Containers))
		for _, ctr := range pod.Spec.Containers {
			images = append(images, ctr.Name+"="+ctr.Image)
		}
		sort.Strings(images)
		parts = append(parts, strings.Join([]string{
			pod.Name, string(pod.UID), strconv.FormatBool(pod.DeletionTimestamp != nil), string(pod.Status.Phase),
			strconv.FormatBool(podreadiness.IsPodReady(pod)), pod.Labels[query.LabelRevisionHash],
			pod.Labels[query.LabelInstanceIncarnation], strings.Join(images, ","),
		}, "|"))
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

// rowsFingerprint is what counts as a Component's Instance rows changing
// their step: a row's phase, the revisions it runs and targets, its
// incarnation and the operation record it holds. The pod counters follow
// the pods, which are read as pod changes.
func rowsFingerprint(rows []v1beta1.OMENativeInstanceStatus) string {
	parts := make([]string, 0, len(rows))
	for _, row := range rows {
		op := ""
		if row.Operation != nil {
			op = strings.Join([]string{row.Operation.ID, string(row.Operation.Type), row.Operation.Step,
				strconv.Itoa(int(row.Operation.RetryCount)), row.Operation.TargetRevision, row.Operation.Waiting}, ",")
		}
		parts = append(parts, strings.Join([]string{strconv.Itoa(int(row.Index)), string(row.Phase), row.RunningRevision,
			row.TargetRevision, strconv.FormatInt(row.Incarnation, 10), op}, "|"))
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

// holdIdentity is what makes a hold the same hold from one sample to the
// next: its gate, its target and when it began. A reason that changes its
// words while those stand is the same hold still waiting.
func holdIdentity(hold *v1beta1.RolloutHold) string {
	if hold == nil || hold.Gate == "" {
		return ""
	}
	return string(hold.Gate) + "|" + hold.Target + "|" + hold.Since.UTC().Format(time.RFC3339Nano)
}

// rolloutFingerprint is the service's rollout run block as published, the
// thing a plan hold waits on.
func rolloutFingerprint(isvc *v1beta1.InferenceService) string {
	if isvc == nil || isvc.Status.Rollout == nil {
		return ""
	}
	b, err := json.Marshal(isvc.Status.Rollout)
	if err != nil {
		return ""
	}
	return string(b)
}

func latest(times ...time.Time) time.Time {
	var out time.Time
	for _, t := range times {
		if t.After(out) {
			out = t
		}
	}
	return out
}

func containsComponent(list []v1beta1.ComponentType, c v1beta1.ComponentType) bool {
	for _, x := range list {
		if x == c {
			return true
		}
	}
	return false
}

func joinComponents(list []v1beta1.ComponentType) string {
	if len(list) == 0 {
		return "none"
	}
	parts := make([]string, len(list))
	for i, c := range list {
		parts[i] = string(c)
	}
	return strings.Join(parts, ", ")
}
