package replay

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type recordedFailure struct {
	index    int32
	number   int32
	revision *memberVersion
	siblings map[int32]int64
}

// A sibling can report the same failure while the revision's retry record still counts that attempt.
func (m *member) checkRecordedAttempt(ev TimelineEvent, row *rowState) error {
	number := ev.Args.RecordedAttempt
	if number == nil {
		return nil
	}
	if ev.Args.Unrecorded || types.IsEnvironmentCausedReason(ev.Args.Reason) {
		return fmt.Errorf("replay: %s cannot name a recorded attempt for an uncounted failure", ev.Key())
	}
	if !m.countedAttemptOnRevision(*number, row) {
		return fmt.Errorf("replay: %s has no recorded attempt %d for %s Instance %d on this revision", ev.Key(), *number, m.component, row.index)
	}
	failure := m.lastCountedFailure
	if row.index == failure.index {
		return fmt.Errorf("replay: %s Instance %d already supplied recorded attempt %d", m.component, row.index, *number)
	}
	if !failure.includesOpenSibling(row) {
		return fmt.Errorf("replay: %s Instance %d has no open attempt on the failed revision", m.component, row.index)
	}
	return nil
}

// The failure count and any retry hold must identify the same attempt on the row's target revision.
func (member *member) countedAttemptOnRevision(number int32, row *rowState) bool {
	failure := member.lastCountedFailure
	if number <= 0 || number != member.failedAttempts || number != failure.number {
		return false
	}
	if member.heldAttempts > 0 && member.heldAttempts != number {
		return false
	}
	return failure.revision != nil && failure.revision == member.target && row.target == failure.revision
}

// A sibling must still be on the attempt it had open when the first Instance failed.
func (failure recordedFailure) includesOpenSibling(row *rowState) bool {
	rebuilds, open := failure.siblings[row.index]
	return open && rebuilds == row.rebuilds && rowHasOpenAttempt(row)
}

// Every failed row keeps its reason. Only the first counted failure spends this attempt.
func (m *member) recordFailure(row *rowState, revision *memberVersion, args EventArgs, now time.Time) string {
	row.waiting = ""
	row.placementFailure = nil
	row.failureReason = args.Reason
	if !args.Unrecorded && !types.IsEnvironmentCausedReason(args.Reason) {
		m.countFailure(row, revision, args, now)
	}
	detail := ""
	if args.Reason != "" {
		detail = " reason=" + args.Reason
	}
	if args.Unrecorded {
		detail += " unrecorded"
	}
	if args.RecordedAttempt != nil {
		detail += fmt.Sprintf(" recordedAttempt=%d", *args.RecordedAttempt)
	}
	return detail
}

func (d *driver) observeReplacementFailure(ctx context.Context, m *member, row *rowState, reason string) error {
	p := m.podOn(row.index, row.target)
	if p == nil {
		return fmt.Errorf("replay: %s Instance %d has no replacement pod", m.component, row.index)
	}
	now := d.clock.Now()
	if types.IsTerminalWaitingReason(reason) {
		if err := d.observeContainerStartFailure(ctx, m, row, p, reason); err != nil {
			return err
		}
	}
	row.failurePod = d.podName(m.component, *p)
	row.failureTime = metav1.NewTime(now)
	return nil
}

// A failure belongs to the published pod and the attempt that waited for it.
func (d *driver) observeContainerStartFailure(ctx context.Context, m *member, row *rowState, p *podState, reason string) error {
	grace := d.cfg.PodFailureGrace
	if grace == nil || grace.Duration <= 0 {
		return fmt.Errorf("replay: %s needs a positive pod failure grace", m.component)
	}
	waitingError := fmt.Errorf("replay: %s Instance %d has not waited in %s for %s on this attempt", m.component, row.index, reason, grace.Duration)
	if !p.canReportStartFailure(row, reason) {
		return waitingError
	}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, *p)}
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, key, pod); err != nil {
		return err
	}
	target := m.revisions[row.target]
	if pod.UID == "" || target == nil || p.replaces(pod, query.RevisionOf(target).Hash()) {
		return waitingError
	}
	started := row.attemptStartTime()
	cutoff := d.clock.Now().Add(-grace.Duration)
	if started.After(cutoff) || !podHasWaitedSince(pod, reason, cutoff) {
		return waitingError
	}
	p.failedUID = pod.UID
	return nil
}

// A published pod can report its terminal wait once while its attempt is open.
func (pod *podState) canReportStartFailure(row *rowState, reason string) bool {
	waiting := pod.runner.State.Waiting
	if !rowHasOpenAttempt(row) || !pod.published || pod.terminating || pod.failedUID != "" {
		return false
	}
	return types.IsTerminalWaiting(waiting) && waiting.Reason == reason
}

// A surge supplies its own start time. Other attempts use the recreate start when one exists.
func (row *rowState) attemptStartTime() time.Time {
	if row.surge != nil {
		return row.surge.started.Time
	}
	if row.recreate != nil {
		return row.recreate.StartedAt.Time
	}
	return time.Time{}
}

// Creation and a later loss of container readiness each start a new waiting period.
func podHasWaitedSince(pod *corev1.Pod, reason string, since time.Time) bool {
	if pod.DeletionTimestamp != nil || pod.CreationTimestamp.IsZero() || pod.CreationTimestamp.After(since) {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.ContainersReady && condition.Status != corev1.ConditionTrue && condition.LastTransitionTime.After(since) {
			return false
		}
	}
	for _, status := range slices.Concat(pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses) {
		if waiting := status.State.Waiting; types.IsTerminalWaiting(waiting) {
			return waiting.Reason == reason
		}
	}
	return false
}

func rowHasOpenAttempt(row *rowState) bool {
	return row.phase == v1beta1.OMENativeInstanceUpdating || row.phase == v1beta1.OMENativeInstanceCreating
}

func (m *member) countFailure(row *rowState, revision *memberVersion, args EventArgs, now time.Time) {
	before := m.failedAttempts
	if m.retryPolicy != nil {
		types.ApplyUpdateFailureToRetryBlock(&m.retryBlock, m.retryPolicy, metav1.NewTime(now), args.Reason, types.FailureCauseOf(args.Reason))
		m.failedAttempts = m.retryBlock.AttemptsStarted
		if m.retryBlock.State == types.RetryBlockHeld {
			m.heldAttempts = m.failedAttempts
		}
	} else if args.RecordedAttempt == nil {
		m.failedAttempts++
	}
	if m.failedAttempts == before {
		delete(m.lastCountedFailure.siblings, row.index)
		return
	}
	f := recordedFailure{index: row.index, number: m.failedAttempts, revision: revision, siblings: map[int32]int64{}}
	for i := range m.rows {
		sibling := &m.rows[i]
		if sibling.index != row.index && sibling.target == revision && rowHasOpenAttempt(sibling) {
			f.siblings[sibling.index] = sibling.rebuilds
		}
	}
	m.lastCountedFailure = f
}

func (m *member) clearFailedAttempts() {
	m.failedAttempts = 0
	m.lastCountedFailure = recordedFailure{}
	m.retryBlock = types.RetryBlock{}
	if m.retryPolicy != nil || m.workloadResize {
		m.heldAttempts = 0
	}
}

// Only an Instance that was already updating can report a sibling failure during backoff.
func (m *member) checkReplacementStart(row *rowState, now time.Time) error {
	if rowHasOpenAttempt(row) {
		return nil
	}
	delete(m.lastCountedFailure.siblings, row.index)
	switch b := &m.retryBlock; b.State {
	case types.RetryBlockHeld:
		return fmt.Errorf("replay: the %s retry record holds a new start on %s Instance %d", b.State, m.component, row.index)
	case types.RetryBlockRetryInProgress:
		for i := range m.rows {
			if m.rows[i].target == m.target && rowHasOpenAttempt(&m.rows[i]) {
				return fmt.Errorf("replay: %s already has a retry on Instance %d", m.component, m.rows[i].index)
			}
		}
	case types.RetryBlockBackoff:
		if b.NextRetryAt != nil && now.Before(b.NextRetryAt.Time) {
			return fmt.Errorf("replay: %s Instance %d cannot start before %s", m.component, row.index, b.NextRetryAt)
		}
		if failed := m.podOn(row.index, row.target); failed != nil && failed.failedUID != "" {
			return fmt.Errorf("replay: %s must admit the retry before it can remove the failed replacement", m.component)
		}
		workloadstatus.RetryBlockStartAttempt(b)
	}
	return nil
}

func uncountedOutsideAGangSurge(ev TimelineEvent, m *member, row *rowState) error {
	return fmt.Errorf("replay: %s: unrecorded applies to a gang surge. Instance %d of %s is outside the pair", ev.Key(), row.index, m.component)
}

// The replica records the failure on the Instance whose attempt ended without serving.
func applyFailed(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	row, err := m.rowForFailure(ev)
	if err != nil {
		return "", err
	}
	if m.isSinglePodSurgeFailure(row, ev.Args.RecordedAttempt) {
		return applySurgeFailed(ctx, d, ev)
	}
	if m.retryPolicy != nil && types.IsTerminalWaitingReason(ev.Args.Reason) {
		if err := d.observeReplacementFailure(ctx, m, row, ev.Args.Reason); err != nil {
			return "", err
		}
	}
	row.phase = v1beta1.OMENativeInstanceFailed
	row.recreate = nil
	detail := fmt.Sprintf("component=%s index=%d phase=%s", m.component, row.index, row.phase)
	return detail + m.recordFailure(row, row.target, ev.Args, d.clock.Now()), nil
}

// A failure must name an existing Instance. Either row of a gang surge can defer the count.
func (member *member) rowForFailure(event TimelineEvent) (*rowState, error) {
	index := event.Args.Index
	if index == nil {
		return nil, fmt.Errorf("replay: %s needs the row index", event.Key())
	}
	row := member.row(*index)
	if row == nil {
		return nil, fmt.Errorf("replay: %s: no row %d", event.Key(), *index)
	}
	if err := member.checkRecordedAttempt(event, row); err != nil {
		return nil, err
	}
	if event.Args.Unrecorded && row.replacement == nil && row.replaces == nil {
		return nil, uncountedOutsideAGangSurge(event, member, row)
	}
	return row, nil
}

// A single-pod surge can report a retry failure while its original pod still serves.
func (member *member) isSinglePodSurgeFailure(row *rowState, recordedAttempt *int32) bool {
	if member.workers != 0 || row.running == row.target {
		return false
	}
	if member.retryPolicy == nil && recordedAttempt == nil {
		return false
	}
	source := member.podOn(row.index, row.running)
	return source != nil && source.ready && source.serving && !source.terminating
}
