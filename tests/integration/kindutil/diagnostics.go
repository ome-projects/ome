package kindutil

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Bounds on the failure report, so one failed spec never floods the test log.
const (
	// schedulerLogTailLines is how much of the scheduler pod's log the report
	// keeps, counted back from the end of the spec's window.
	schedulerLogTailLines = int64(200)
	// schedulerLogLimitBytes caps one log read whatever its line lengths.
	schedulerLogLimitBytes = int64(256 << 10)
	// specWindowSlack widens the spec-start watermark for logs and events, so
	// a scheduling attempt made just before the spec's first write still shows.
	specWindowSlack = 30 * time.Second
	// diagnosticsBudget caps the wall-clock one report may spend against the
	// apiserver; diagnosticsRequestTimeout bounds each read within it.
	diagnosticsBudget         = 60 * time.Second
	diagnosticsRequestTimeout = 15 * time.Second
	// Line budgets per section: the newest namespaces and events, the first
	// pods and PodGroups by name, and the bytes one message may occupy.
	diagnosticsNamespaces      = 8
	diagnosticsPendingPodLines = 40
	diagnosticsEventLines      = 60
	diagnosticsPodGroupLines   = 40
	diagnosticsMessageBytes    = 240
	// Line budgets for the rollout state: the pods of the inspected
	// namespaces, the Instance rows and retry records of one
	// InferenceReplica, and the namespaces' events within the window.
	diagnosticsPodLines            = 40
	diagnosticsInstanceLines       = 40
	diagnosticsRetryRecordLines    = 10
	diagnosticsNamespaceEventLines = 120
)

// clusterOwnNamespaces are the namespaces KIND populates itself; no spec
// creates anything there, so the report leaves them out.
var clusterOwnNamespaces = map[string]bool{
	"kube-system": true, "kube-public": true, "kube-node-lease": true, "local-path-storage": true,
}

// failureReport is the cluster state one failed spec is explained with: the
// pods no scheduler bound and their scheduling events; the rollout state of
// the inspected namespaces (every pod, every InferenceReplica with its
// Instance rows and retry records, every InferenceService with its canary
// record, and the events of the window); plus, under a scheduler install,
// the PodGroups and the scheduler's own log.
type failureReport struct {
	Spec, State, Phase string
	RunTime            time.Duration
	Since, Now         time.Time
	// Scheduler is the installed scheduler's name; empty under the cluster
	// default scheduler.
	Scheduler      string
	Namespaces     []corev1.Namespace
	MoreNamespaces int
	Pending        []corev1.Pod
	Events         []corev1.Event
	OlderEvents    int
	// Pods, Replicas and Services are the inspected namespaces' pods,
	// InferenceReplicas (rows decoded) and InferenceServices, each in
	// namespace/name order.
	Pods     []corev1.Pod
	Replicas []replicaReport
	Services []v1beta1.InferenceService
	// NamespaceEvents are the newest events of the window across the
	// inspected namespaces, oldest first; OlderNamespaceEvents counts the
	// ones the budget left out.
	NamespaceEvents      []corev1.Event
	OlderNamespaceEvents int
	PodGroups            []schedulingv1alpha1.PodGroup
	SchedulerPods        []corev1.Pod
	SchedulerLogs        []schedulerLog
	Errors               []string
}

// replicaReport is one InferenceReplica with its Instance rows decoded from
// whichever shape the stored object carries.
type replicaReport struct {
	Replica v1beta1.InferenceReplica
	Rows    []v1beta1.OMENativeInstanceStatus
}

// schedulerLog is the tail of one scheduler container's log within the window.
type schedulerLog struct {
	Pod, Container string
	Lines          []string
	Dropped        int
}

// specWindowStart is the watermark logs and events are read from: the spec's
// start, widened by specWindowSlack.
func specWindowStart(specStart time.Time) time.Time {
	return specStart.Add(-specWindowSlack)
}

// describeSpec takes the heading fields from Ginkgo's own spec report.
func (r *failureReport) describeSpec(report ginkgo.SpecReport, phase string, now time.Time) {
	r.Spec = report.FullText()
	r.State = report.State.String()
	r.Phase = phase
	r.RunTime = now.Sub(report.StartTime).Round(time.Second)
	r.Since = specWindowStart(report.StartTime)
	r.Now = now
}

func (r *failureReport) errorf(format string, args ...any) {
	r.Errors = append(r.Errors, fmt.Sprintf(format, args...))
}

// allPods are the pods given, in namespace/name order.
func allPods(pods []corev1.Pod) []corev1.Pod {
	sorted := slices.Clone(pods)
	slices.SortFunc(sorted, func(a, b corev1.Pod) int {
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	return sorted
}

// pendingPods are the pods without a node name, in namespace/name order.
func pendingPods(pods []corev1.Pod) []corev1.Pod {
	var pending []corev1.Pod
	for i := range pods {
		if pods[i].Spec.NodeName == "" {
			pending = append(pending, pods[i])
		}
	}
	slices.SortFunc(pending, func(a, b corev1.Pod) int {
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	return pending
}

// specNamespaces drops the cluster's own namespaces and keeps the newest
// diagnosticsNamespaces of the rest, since a spec mints its namespace last;
// the count left out is returned with them.
func specNamespaces(namespaces []corev1.Namespace) ([]corev1.Namespace, int) {
	var kept []corev1.Namespace
	for i := range namespaces {
		if !clusterOwnNamespaces[namespaces[i].Name] {
			kept = append(kept, namespaces[i])
		}
	}
	slices.SortFunc(kept, func(a, b corev1.Namespace) int {
		if c := b.CreationTimestamp.Time.Compare(a.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	rest := 0
	if len(kept) > diagnosticsNamespaces {
		rest = len(kept) - diagnosticsNamespaces
		kept = kept[:diagnosticsNamespaces]
	}
	return kept, rest
}

// eventTime is the newest instant an event reports, whichever recorder API
// wrote it.
func eventTime(e *corev1.Event) time.Time {
	switch {
	case e.Series != nil && !e.Series.LastObservedTime.IsZero():
		return e.Series.LastObservedTime.Time
	case !e.LastTimestamp.IsZero():
		return e.LastTimestamp.Time
	case !e.EventTime.IsZero():
		return e.EventTime.Time
	case !e.FirstTimestamp.IsZero():
		return e.FirstTimestamp.Time
	}
	return e.CreationTimestamp.Time
}

// eventRecorder names the component that recorded an event: Source.Component
// for the core recorder, ReportingController for the events API one.
func eventRecorder(e *corev1.Event) string {
	if e.Source.Component != "" {
		return e.Source.Component
	}
	return e.ReportingController
}

func objectKey(o client.Object) string {
	return o.GetNamespace() + "/" + o.GetName()
}

// schedulingEvents keeps the events of the window that explain placement:
// those recorded against a pending pod and, under a scheduler install, those
// the scheduler recorded itself or that concern a PodGroup. Oldest first; the
// newest diagnosticsEventLines are kept and the count dropped is returned.
func schedulingEvents(events []corev1.Event, pending []corev1.Pod, schedulerName string, since time.Time) ([]corev1.Event, int) {
	byUID := map[types.UID]bool{}
	byName := map[string]bool{}
	for i := range pending {
		byUID[pending[i].UID] = true
		byName[pending[i].Namespace+"/"+pending[i].Name] = true
	}
	var kept []corev1.Event
	for i := range events {
		e := &events[i]
		if eventTime(e).Before(since) {
			continue
		}
		o := &e.InvolvedObject
		aboutPending := false
		if o.Kind == "Pod" {
			if o.UID != "" {
				aboutPending = byUID[o.UID]
			} else {
				aboutPending = byName[o.Namespace+"/"+o.Name]
			}
		}
		bySchedulerOrGroup := schedulerName != "" && (eventRecorder(e) == schedulerName || o.Kind == "PodGroup")
		if aboutPending || bySchedulerOrGroup {
			kept = append(kept, *e)
		}
	}
	slices.SortStableFunc(kept, func(a, b corev1.Event) int { return eventTime(&a).Compare(eventTime(&b)) })
	older := 0
	if len(kept) > diagnosticsEventLines {
		older = len(kept) - diagnosticsEventLines
		kept = kept[older:]
	}
	return kept, older
}

// windowEvents keeps every event of the window, oldest first, down to the
// newest diagnosticsNamespaceEventLines; the count dropped is returned.
func windowEvents(events []corev1.Event, since time.Time) ([]corev1.Event, int) {
	var kept []corev1.Event
	for i := range events {
		if !eventTime(&events[i]).Before(since) {
			kept = append(kept, events[i])
		}
	}
	slices.SortStableFunc(kept, func(a, b corev1.Event) int { return eventTime(&a).Compare(eventTime(&b)) })
	older := 0
	if len(kept) > diagnosticsNamespaceEventLines {
		older = len(kept) - diagnosticsNamespaceEventLines
		kept = kept[older:]
	}
	return kept, older
}

// tailLines keeps the last keep lines of raw and counts the ones before them.
func tailLines(raw string, keep int) ([]string, int) {
	raw = strings.TrimSuffix(raw, "\n")
	if raw == "" {
		return nil, 0
	}
	lines := strings.Split(raw, "\n")
	for i := range lines {
		lines[i] = strings.TrimSuffix(lines[i], "\r")
	}
	dropped := 0
	if len(lines) > keep {
		dropped = len(lines) - keep
		lines = lines[dropped:]
	}
	return lines, dropped
}

// schedulerLogOptions bounds one log read to the spec's window, the tail
// budget and the byte cap.
func schedulerLogOptions(container string, since time.Time) *corev1.PodLogOptions {
	return &corev1.PodLogOptions{
		Container:  container,
		SinceTime:  &metav1.Time{Time: since},
		TailLines:  ptr.To(schedulerLogTailLines),
		LimitBytes: ptr.To(schedulerLogLimitBytes),
	}
}

// failureProbe reads one report from the cluster through the suite's clients.
// Every read is bounded by diagnosticsRequestTimeout and a failed one becomes
// a report line, so the probe can neither hang nor fail a spec further.
type failureProbe struct {
	client    client.Client
	podLogs   func(ctx context.Context, namespace, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error)
	scheduler *SchedulerInstall
}

func (p *failureProbe) read(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, diagnosticsRequestTimeout)
	defer cancel()
	return fn(ctx)
}

// collect reads the spec namespaces' pods, events, InferenceReplicas,
// InferenceServices and PodGroups and, under a scheduler install, the
// scheduler's pods and log tail since the watermark.
func (p *failureProbe) collect(ctx context.Context, since time.Time) *failureReport {
	r := &failureReport{Since: since, Now: time.Now()}
	if p.scheduler != nil {
		r.Scheduler = p.scheduler.Name
	}
	namespaces := &corev1.NamespaceList{}
	if err := p.read(ctx, func(ctx context.Context) error { return p.client.List(ctx, namespaces) }); err != nil {
		r.errorf("list namespaces: %v", err)
	}
	r.Namespaces, r.MoreNamespaces = specNamespaces(namespaces.Items)

	var pods []corev1.Pod
	var events []corev1.Event
	for i := range r.Namespaces {
		ns := r.Namespaces[i].Name
		podList := &corev1.PodList{}
		if err := p.read(ctx, func(ctx context.Context) error {
			return p.client.List(ctx, podList, client.InNamespace(ns))
		}); err != nil {
			r.errorf("list pods in %s: %v", ns, err)
		}
		pods = append(pods, podList.Items...)
		eventList := &corev1.EventList{}
		if err := p.read(ctx, func(ctx context.Context) error {
			return p.client.List(ctx, eventList, client.InNamespace(ns))
		}); err != nil {
			r.errorf("list events in %s: %v", ns, err)
		}
		events = append(events, eventList.Items...)
		p.readRollout(ctx, r, ns)
		if p.scheduler != nil {
			groups, err := p.podGroups(ctx, ns)
			if err != nil {
				r.errorf("list PodGroups in %s: %v", ns, err)
			}
			r.PodGroups = append(r.PodGroups, groups...)
		}
	}
	r.Pending = pendingPods(pods)
	r.Events, r.OlderEvents = schedulingEvents(events, r.Pending, r.Scheduler, since)
	r.Pods = allPods(pods)
	r.NamespaceEvents, r.OlderNamespaceEvents = windowEvents(events, since)
	slices.SortFunc(r.Replicas, func(a, b replicaReport) int {
		return strings.Compare(objectKey(&a.Replica), objectKey(&b.Replica))
	})
	slices.SortFunc(r.Services, func(a, b v1beta1.InferenceService) int {
		return strings.Compare(objectKey(&a), objectKey(&b))
	})
	if p.scheduler != nil {
		p.readScheduler(ctx, r, since)
	}
	return r
}

// readRollout lists one namespace's InferenceReplicas, decoding each one's
// Instance rows, and its InferenceServices. A list the suite's scheme cannot
// serve, or a stored shape that does not decode, becomes a report line.
func (p *failureProbe) readRollout(ctx context.Context, r *failureReport, ns string) {
	replicas := &v1beta1.InferenceReplicaList{}
	if err := p.read(ctx, func(ctx context.Context) error {
		return p.client.List(ctx, replicas, client.InNamespace(ns))
	}); err != nil {
		r.errorf("list InferenceReplicas in %s: %v", ns, err)
	}
	for i := range replicas.Items {
		ir := &replicas.Items[i]
		rows, err := util.DecodedInstanceStatuses(ir)
		if err != nil {
			r.errorf("decode the Instance rows of %s/%s: %v", ir.Namespace, ir.Name, err)
		}
		r.Replicas = append(r.Replicas, replicaReport{Replica: *ir, Rows: rows})
	}
	services := &v1beta1.InferenceServiceList{}
	if err := p.read(ctx, func(ctx context.Context) error {
		return p.client.List(ctx, services, client.InNamespace(ns))
	}); err != nil {
		r.errorf("list InferenceServices in %s: %v", ns, err)
	}
	r.Services = append(r.Services, services.Items...)
}

// podGroups lists a namespace's PodGroups as unstructured objects, so the
// read does not depend on the suite's scheme registering the type.
func (p *failureProbe) podGroups(ctx context.Context, ns string) ([]schedulingv1alpha1.PodGroup, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schedulingv1alpha1.SchemeGroupVersion.WithKind("PodGroupList"))
	if err := p.read(ctx, func(ctx context.Context) error {
		return p.client.List(ctx, list, client.InNamespace(ns))
	}); err != nil {
		return nil, err
	}
	groups := make([]schedulingv1alpha1.PodGroup, 0, len(list.Items))
	for i := range list.Items {
		pg := schedulingv1alpha1.PodGroup{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(list.Items[i].Object, &pg); err != nil {
			return groups, fmt.Errorf("decode %s: %w", list.Items[i].GetName(), err)
		}
		groups = append(groups, pg)
	}
	slices.SortFunc(groups, func(a, b schedulingv1alpha1.PodGroup) int {
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	return groups, nil
}

// readScheduler finds the scheduler's pods through its Deployment's selector,
// so the chart's labels are read rather than repeated here, and tails every
// container's log within the window.
func (p *failureProbe) readScheduler(ctx context.Context, r *failureReport, since time.Time) {
	ns := p.scheduler.namespace()
	key := client.ObjectKey{Namespace: ns, Name: p.scheduler.Name}
	dep := &appsv1.Deployment{}
	if err := p.read(ctx, func(ctx context.Context) error { return p.client.Get(ctx, key, dep) }); err != nil {
		r.errorf("get scheduler deployment %s: %v", key, err)
		return
	}
	selector, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		r.errorf("scheduler deployment %s selector: %v", key, err)
		return
	}
	podList := &corev1.PodList{}
	if err := p.read(ctx, func(ctx context.Context) error {
		return p.client.List(ctx, podList, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: selector})
	}); err != nil {
		r.errorf("list scheduler pods in %s: %v", ns, err)
		return
	}
	r.SchedulerPods = podList.Items
	slices.SortFunc(r.SchedulerPods, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	if p.podLogs == nil {
		r.errorf("no log reader configured; the scheduler log is skipped")
		return
	}
	for i := range r.SchedulerPods {
		pod := &r.SchedulerPods[i]
		for _, c := range pod.Spec.Containers {
			entry, err := p.tailLog(ctx, pod, c.Name, since)
			if err != nil {
				r.errorf("read log %s/%s/%s: %v", pod.Namespace, pod.Name, c.Name, err)
			}
			if entry != nil {
				r.SchedulerLogs = append(r.SchedulerLogs, *entry)
			}
		}
	}
}

// tailLog streams one container's bounded log; nil when the stream never
// opened, the lines read so far alongside the error when it broke midway.
func (p *failureProbe) tailLog(ctx context.Context, pod *corev1.Pod, container string, since time.Time) (*schedulerLog, error) {
	ctx, cancel := context.WithTimeout(ctx, diagnosticsRequestTimeout)
	defer cancel()
	rc, err := p.podLogs(ctx, pod.Namespace, pod.Name, schedulerLogOptions(container, since))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(io.LimitReader(rc, schedulerLogLimitBytes))
	entry := &schedulerLog{Pod: pod.Namespace + "/" + pod.Name, Container: container}
	entry.Lines, entry.Dropped = tailLines(string(raw), int(schedulerLogTailLines))
	return entry, err
}

// registerFailureDiagnostics adds the root-level Ginkgo nodes that explain a
// failed spec. JustAfterEach runs before the spec's cleanup, while its
// namespaces, pending pods and PodGroups still exist; ReportAfterEach covers
// a failure that cleanup itself raised. Must run before RunSpecs, while Ginkgo
// still accepts top-level nodes.
func registerFailureDiagnostics(state *SuiteState, scheduler *SchedulerInstall) {
	probe := &failureProbe{client: state.Client, scheduler: scheduler}
	if state.Clientset != nil {
		probe.podLogs = func(ctx context.Context, namespace, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			return state.Clientset.CoreV1().Pods(namespace).GetLogs(pod, opts).Stream(ctx)
		}
	}
	dump := func(report ginkgo.SpecReport, phase string) {
		defer func() {
			if rec := recover(); rec != nil {
				fmt.Fprintf(ginkgo.GinkgoWriter, "!! KIND failure diagnostics aborted: %v\n", rec)
			}
		}()
		parent := state.Ctx
		if parent == nil {
			parent = context.Background()
		}
		ctx, cancel := context.WithTimeout(parent, diagnosticsBudget)
		defer cancel()
		r := probe.collect(ctx, specWindowStart(report.StartTime))
		r.describeSpec(report, phase, time.Now())
		writeFailureReport(ginkgo.GinkgoWriter, r)
	}
	// dumped is per spec: JustAfterEach writes it before ReportAfterEach reads
	// it, and Ginkgo runs one spec at a time in a process.
	dumped := false
	ginkgo.JustAfterEach(func() {
		report := ginkgo.CurrentSpecReport()
		dumped = report.Failed()
		if dumped {
			dump(report, "before cleanup")
		}
	})
	ginkgo.ReportAfterEach(func(report ginkgo.SpecReport) {
		if report.Failed() && !dumped {
			dump(report, "after cleanup")
		}
	})
}

// reportWriter prints a failure report one line at a time, each line behind
// the writer's indent.
type reportWriter struct {
	w      io.Writer
	indent string
}

func (p reportWriter) line(format string, args ...any) {
	fmt.Fprintf(p.w, p.indent+format+"\n", args...)
}

// nested is the writer for the lines under one entry, two spaces in.
func (p reportWriter) nested() reportWriter {
	return reportWriter{w: p.w, indent: p.indent + "  "}
}

// writeFailureReport prints the report between an opening and a closing line,
// state first and the long scheduler log last.
func writeFailureReport(w io.Writer, r *failureReport) {
	pr := reportWriter{w: w}
	pr.line("==== KIND failure diagnostics (%s): %s [%s after %s] ====", r.Phase, r.Spec, r.State, r.RunTime)
	pr.line("%s", schedulerLine(r))
	pr.line("window: since %s (spec start minus %s), now %s", formatTime(r.Since), specWindowSlack, formatTime(r.Now))
	pr.line("namespaces (newest first, outside the cluster's own): %s", namespaceSummary(r))

	pr.line("--- pending pods (no node name): %d ---", len(r.Pending))
	writeList(pr, "pending pods", r.Pending, diagnosticsPendingPodLines, pendingPodLine)

	pr.line("--- scheduling events since %s: %d ---", formatTime(r.Since), len(r.Events)+r.OlderEvents)
	writeEvents(pr, r.Events, r.OlderEvents)

	pr.line("--- pods of the inspected namespaces: %d ---", len(r.Pods))
	writeList(pr, "pods", r.Pods, diagnosticsPodLines, podLine)

	pr.line("--- InferenceReplicas of the inspected namespaces: %d ---", len(r.Replicas))
	for i := range r.Replicas {
		writeReplica(pr, &r.Replicas[i])
	}

	pr.line("--- InferenceServices of the inspected namespaces: %d ---", len(r.Services))
	for i := range r.Services {
		for _, line := range serviceLines(&r.Services[i]) {
			pr.line("%s", line)
		}
	}

	pr.line("--- events in the inspected namespaces since %s: %d ---", formatTime(r.Since), len(r.NamespaceEvents)+r.OlderNamespaceEvents)
	writeEvents(pr, r.NamespaceEvents, r.OlderNamespaceEvents)

	if r.Scheduler != "" {
		pr.line("--- PodGroups: %d ---", len(r.PodGroups))
		writeList(pr, "PodGroups", r.PodGroups, diagnosticsPodGroupLines, podGroupLine)
		for i := range r.SchedulerLogs {
			writeSchedulerLog(pr, &r.SchedulerLogs[i], r.Since)
		}
	}

	if len(r.Errors) > 0 {
		pr.line("--- errors while reading: %d ---", len(r.Errors))
		for _, e := range r.Errors {
			pr.line("!! %s", oneLine(e, diagnosticsMessageBytes))
		}
	}
	pr.line("==== end KIND failure diagnostics ====")
}

// writeList prints the first limit items, one line each, then how many it
// left out; noun names the items in that last line.
func writeList[T any](pr reportWriter, noun string, items []T, limit int, line func(*T) string) {
	for i := range items {
		if i == limit {
			pr.line("... (%d more %s)", len(items)-i, noun)
			return
		}
		pr.line("%s", line(&items[i]))
	}
}

// writeEvents prints the events kept of one window, oldest first, after the
// count the budget left out.
func writeEvents(pr reportWriter, events []corev1.Event, older int) {
	if older > 0 {
		pr.line("... (%d older events omitted)", older)
	}
	for i := range events {
		pr.line("%s", eventLine(&events[i]))
	}
}

// writeSchedulerLog prints one scheduler container's log tail: the count of
// earlier lines the budget dropped, then the lines kept, or "(empty)".
func writeSchedulerLog(pr reportWriter, l *schedulerLog, since time.Time) {
	pr.line("--- scheduler log %s/%s (last %d lines since %s) ---", l.Pod, l.Container, schedulerLogTailLines, formatTime(since))
	if l.Dropped > 0 {
		pr.line("... (%d earlier lines omitted)", l.Dropped)
	}
	if len(l.Lines) == 0 {
		pr.line("(empty)")
	}
	for _, line := range l.Lines {
		pr.line("%s", line)
	}
}

// writeReplica prints one InferenceReplica: its counters and hold, then its
// Instance rows and retry records, each within its line budget.
func writeReplica(pr reportWriter, rep *replicaReport) {
	pr.line("%s", replicaLine(&rep.Replica))
	in := pr.nested()
	in.line("instances: %d", len(rep.Rows))
	writeList(in, "Instances", rep.Rows, diagnosticsInstanceLines, instanceLine)
	records := rep.Replica.Status.RetryBlocks
	in.line("retry records: %d", len(records))
	writeList(in, "retry records", records, diagnosticsRetryRecordLines, retryRecordLine)
}
