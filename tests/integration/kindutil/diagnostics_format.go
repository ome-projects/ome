package kindutil

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func schedulerLine(r *failureReport) string {
	if r.Scheduler == "" {
		return "scheduler: cluster default"
	}
	if len(r.SchedulerPods) == 0 {
		return "scheduler: " + r.Scheduler + "; no scheduler pod found"
	}
	parts := make([]string, 0, len(r.SchedulerPods))
	for i := range r.SchedulerPods {
		p := &r.SchedulerPods[i]
		parts = append(parts, fmt.Sprintf("pod %s/%s node=%s phase=%s ready=%t restarts=%d",
			p.Namespace, p.Name, orDash(p.Spec.NodeName), p.Status.Phase, PodIsReady(p), restartCount(p)))
	}
	return "scheduler: " + r.Scheduler + "; " + strings.Join(parts, "; ")
}

// namespaceSummary names each inspected namespace with its age relative to
// the spec start, so a leftover from an earlier run reads as one.
func namespaceSummary(r *failureReport) string {
	if len(r.Namespaces) == 0 {
		return "none"
	}
	specStart := r.Since.Add(specWindowSlack)
	parts := make([]string, 0, len(r.Namespaces))
	for i := range r.Namespaces {
		ns := &r.Namespaces[i]
		s := fmt.Sprintf("%s (created %s", ns.Name, relativeTo(ns.CreationTimestamp.Time, specStart))
		if ns.DeletionTimestamp != nil || ns.Status.Phase == corev1.NamespaceTerminating {
			s += ", terminating"
		}
		parts = append(parts, s+")")
	}
	summary := strings.Join(parts, ", ")
	if r.MoreNamespaces > 0 {
		summary += fmt.Sprintf(" ... (%d older namespaces not inspected)", r.MoreNamespaces)
	}
	return summary
}

func pendingPodLine(p *corev1.Pod) string {
	s := fmt.Sprintf("%s/%s phase=%s scheduler=%s podGroup=%s created=%s",
		p.Namespace, p.Name, orDash(string(p.Status.Phase)), orDash(p.Spec.SchedulerName),
		orDash(p.Labels[schedulingv1alpha1.PodGroupLabel]), formatTime(p.CreationTimestamp.Time))
	if p.DeletionTimestamp != nil {
		s += " deleting=true"
	}
	if p.Status.NominatedNodeName != "" {
		s += " nominatedNode=" + p.Status.NominatedNodeName
	}
	if len(p.Spec.SchedulingGates) > 0 {
		gates := make([]string, 0, len(p.Spec.SchedulingGates))
		for _, g := range p.Spec.SchedulingGates {
			gates = append(gates, g.Name)
		}
		s += " gates=[" + strings.Join(gates, " ") + "]"
	}
	return s + " " + podScheduledCondition(p)
}

// podLine is one pod of the inspected namespaces: where it runs, whether it
// is Ready, how often its containers restarted, the revision it carries and
// the last exit any of its containers recorded.
func podLine(p *corev1.Pod) string {
	s := fmt.Sprintf("%s/%s phase=%s ready=%t restarts=%d node=%s revision=%s uid=%s created=%s",
		p.Namespace, p.Name, orDash(string(p.Status.Phase)), PodIsReady(p), restartCount(p), orDash(p.Spec.NodeName),
		orDash(p.Labels[constants.RuntimeRevisionHashLabelKey]), orDash(string(p.UID)), formatTime(p.CreationTimestamp.Time))
	if p.DeletionTimestamp != nil {
		s += " deleting=true"
	}
	if exit := lastExit(p); exit != "" {
		s += " lastExit=" + exit
	}
	return s
}

// lastExit is the newest termination any container of the pod reports, from
// its current state when it is down or from its previous run otherwise.
func lastExit(p *corev1.Pod) string {
	var latest *corev1.ContainerStateTerminated
	container := ""
	for i := range p.Status.ContainerStatuses {
		cs := &p.Status.ContainerStatuses[i]
		for _, t := range []*corev1.ContainerStateTerminated{cs.State.Terminated, cs.LastTerminationState.Terminated} {
			if t != nil && (latest == nil || t.FinishedAt.Time.After(latest.FinishedAt.Time)) {
				latest, container = t, cs.Name
			}
		}
	}
	if latest == nil {
		return ""
	}
	return fmt.Sprintf("%s:%d/%s@%s", container, latest.ExitCode, orDash(latest.Reason), formatTime(latest.FinishedAt.Time))
}

// replicaLine is one InferenceReplica's header: its counters, the revision
// it is on and the one it is moving to, and the hold it reports.
func replicaLine(ir *v1beta1.InferenceReplica) string {
	st := &ir.Status
	s := fmt.Sprintf("%s/%s replicas=%d ready=%d serving=%d available=%d updated=%d updatedReady=%d current=%s update=%s generation=%d observed=%d",
		ir.Namespace, ir.Name, st.Replicas, st.ReadyReplicas, st.ServingReplicas, st.AvailableReplicas, st.UpdatedReplicas,
		st.UpdatedReadyReplicas, orDash(st.CurrentRevision), orDash(st.UpdateRevision), ir.Generation, st.ObservedGeneration)
	h := st.RolloutHold
	if h == nil {
		return s + " hold=-"
	}
	return s + fmt.Sprintf(" hold=%s since %s target=%s: %s",
		orDash(string(h.Gate)), formatTime(h.Since.Time), orDash(h.Target), oneLine(h.Reason, diagnosticsMessageBytes))
}

// instanceLine is one Instance row as the replica publishes it: the phase
// its pods gave it, its revisions and counts, the operation it has open and
// the last failure it recorded.
func instanceLine(row *v1beta1.OMENativeInstanceStatus) string {
	s := fmt.Sprintf("instance %d phase=%s incarnation=%d running=%s target=%s pods=%d serving=%d available=%d readySince=%s",
		row.Index, orDash(string(row.Phase)), row.Incarnation, orDash(row.RunningRevision), orDash(row.TargetRevision),
		row.PodCount, row.ServingPodCount, row.AvailablePodCount, formatTimePtr(row.ReadySince))
	if op := row.Operation; op != nil {
		s += fmt.Sprintf(" operation=%s/%s target=%s started=%s deadline=%s retries=%d",
			orDash(string(op.Type)), orDash(op.Step), orDash(op.TargetRevision), formatTime(op.StartedAt.Time), formatTime(op.Deadline.Time), op.RetryCount)
		if op.Waiting != "" {
			s += " waiting=" + oneLine(op.Waiting, diagnosticsMessageBytes)
		}
		if op.Reason != "" {
			s += " reason=" + oneLine(op.Reason, diagnosticsMessageBytes)
		}
	} else {
		s += " operation=-"
	}
	if f := row.LastFailure; f != nil {
		s += fmt.Sprintf(" lastFailure=%s/%s reason=%s exit=%s at=%s",
			orDash(f.PodName), orDash(f.ContainerName), orDash(f.Reason), exitCode(f.ExitCode), formatTime(f.Time.Time))
		if f.Message != "" {
			s += ": " + oneLine(f.Message, diagnosticsMessageBytes)
		}
	}
	return s
}

// retryRecordLine is one per-revision retry record of an InferenceReplica.
func retryRecordLine(b *v1beta1.RetryBlock) string {
	s := fmt.Sprintf("retry record target=%s state=%s attempts=%d nextRetryAt=%s firstFailure=%s lastFailure=%s",
		orDash(b.TargetRevision), orDash(string(b.State)), b.AttemptsStarted, formatTimePtr(b.NextRetryAt), formatTimePtr(b.FirstFailureAt), formatTimePtr(b.LastFailureAt))
	if b.Reason != "" {
		s += ": " + oneLine(b.Reason, diagnosticsMessageBytes)
	}
	return s
}

// serviceLines describe one InferenceService's rollout state: the open run,
// then per Component its rollout phase, its traffic split and its canary
// record.
func serviceLines(svc *v1beta1.InferenceService) []string {
	run := "activeRun=-"
	if svc.Status.Rollout != nil && svc.Status.Rollout.ActiveRun != nil {
		ar := svc.Status.Rollout.ActiveRun
		run = fmt.Sprintf("activeRun=%s opened=%s", orDash(ar.RunID), formatTime(ar.OpenedAt.Time))
	}
	lines := []string{fmt.Sprintf("%s/%s %s", svc.Namespace, svc.Name, run)}
	names := make([]string, 0, len(svc.Status.Components))
	for c := range svc.Status.Components {
		names = append(names, string(c))
	}
	slices.Sort(names)
	for _, name := range names {
		cs := svc.Status.Components[v1beta1.ComponentType(name)]
		lines = append(lines, "  "+componentLine(name, &cs))
	}
	return lines
}

// componentLine is one Component's rollout phase, traffic split and canary
// record: the two revisions, the step and its weight, the waits it records
// and the reason it stopped, when it did.
func componentLine(name string, cs *v1beta1.ComponentStatusSpec) string {
	traffic := make([]string, 0, len(cs.Traffic))
	for _, t := range cs.Traffic {
		traffic = append(traffic, fmt.Sprintf("%s:%d", t.RevisionName, t.Percent))
	}
	s := fmt.Sprintf("%s rolloutPhase=%s traffic=[%s]", name, orDash(string(cs.RolloutPhase)), strings.Join(traffic, " "))
	c := cs.Canary
	if c == nil {
		return s + " canary=-"
	}
	s += fmt.Sprintf(" canary: target=%s stable=%s step=%d weight=%d stepEntered=%s capacityWaitSince=%s promotedThrough=%s preStepHold=%t rolledBack=%s",
		orDash(c.CanaryRevisionHash), orDash(c.StableRevisionHash), c.CurrentStep, c.ObservedTrafficWeight, formatTimePtr(c.StepEnteredTime),
		formatTimePtr(c.CapacityWaitSince), orDash(c.PromotedThrough), c.PreStepHold, orDash(c.RolledBackRevisionHash))
	if c.Failed != nil {
		s += fmt.Sprintf(" failed=%s at %s", orDash(string(c.Failed.Reason)), formatTimePtr(c.Failed.Time))
	}
	return s
}

// podScheduledCondition is the pod's PodScheduled condition with the reason
// and message the scheduler left on it.
func podScheduledCondition(p *corev1.Pod) string {
	for _, c := range p.Status.Conditions {
		if c.Type != corev1.PodScheduled {
			continue
		}
		s := "PodScheduled=" + string(c.Status)
		if c.Reason != "" {
			s += "/" + c.Reason
		}
		if c.Message != "" {
			s += ": " + oneLine(c.Message, diagnosticsMessageBytes)
		}
		return s
	}
	return "PodScheduled=- (no condition yet)"
}

func eventLine(e *corev1.Event) string {
	o := &e.InvolvedObject
	obj := o.Kind + "/" + o.Name
	if o.Namespace != "" {
		obj = o.Kind + "/" + o.Namespace + "/" + o.Name
	}
	count := e.Count
	if e.Series != nil && e.Series.Count > count {
		count = e.Series.Count
	}
	if count < 1 {
		count = 1
	}
	return fmt.Sprintf("%s %s %s %s x%d from %s: %s", formatTime(eventTime(e)), e.Type, e.Reason, obj, count,
		orDash(eventRecorder(e)), oneLine(e.Message, diagnosticsMessageBytes))
}

func podGroupLine(pg *schedulingv1alpha1.PodGroup) string {
	s := fmt.Sprintf("%s/%s minMember=%d phase=%s running=%d succeeded=%d failed=%d scheduleStart=%s occupiedBy=%s",
		pg.Namespace, pg.Name, pg.Spec.MinMember, orDash(string(pg.Status.Phase)), pg.Status.Running,
		pg.Status.Succeeded, pg.Status.Failed, formatTime(pg.Status.ScheduleStartTime.Time), orDash(pg.Status.OccupiedBy))
	if pg.Spec.ScheduleTimeoutSeconds != nil {
		s += fmt.Sprintf(" scheduleTimeout=%ds", *pg.Spec.ScheduleTimeoutSeconds)
	}
	keys := make([]string, 0, len(pg.Annotations))
	for k := range pg.Annotations {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	annotations := make([]string, 0, len(keys))
	for _, k := range keys {
		annotations = append(annotations, k+"="+pg.Annotations[k])
	}
	return s + " annotations=[" + oneLine(strings.Join(annotations, " "), diagnosticsMessageBytes) + "]"
}

func restartCount(p *corev1.Pod) int32 {
	var n int32
	for _, cs := range p.Status.ContainerStatuses {
		n += cs.RestartCount
	}
	return n
}

// relativeTo words an instant against the spec start, to the second.
func relativeTo(t, specStart time.Time) string {
	d := t.Sub(specStart)
	if d < 0 {
		return (-d).Round(time.Second).String() + " before spec start"
	}
	return d.Round(time.Second).String() + " after spec start"
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

func formatTimePtr(t *metav1.Time) string {
	if t == nil {
		return "-"
	}
	return formatTime(t.Time)
}

func exitCode(code *int32) string {
	if code == nil {
		return "-"
	}
	return strconv.Itoa(int(*code))
}

// orDash shows an empty field as "-" so a line's fields stay countable.
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// oneLine collapses whitespace and bounds a message to limit bytes.
func oneLine(s string, limit int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= limit {
		return s
	}
	return s[:limit] + fmt.Sprintf("... (%d more bytes)", len(s)-limit)
}
