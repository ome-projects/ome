// Package compare sets the readers the passes use beside the reading of
// the same pods and lists where they disagree, so a test can count the
// disagreements over recorded replay scenarios. It only measures: no pass
// calls it, and it keeps the reading package free of the other readers.
package compare

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/reading"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Disagreement records one place where a reader the passes use and the
// reading answer differently for the same pods.
type Disagreement struct {
	// Reader names the reader compared, such as "status.CountServingPods".
	Reader string
	// Class is a short, stable key for grouping, such as
	// "fullyServing/query=true/reading=false".
	Class string
	// Detail says what each side saw, for a person reading the report.
	Detail string
}

// Reader names, as the Reader field of a Disagreement carries them.
const (
	ReaderCountServingPods         = "status.CountServingPods"
	ReaderCountReadyPods           = "status.CountReadyPods"
	ReaderPodSetFullyServing       = "query.PodSetFullyServing"
	ReaderPodSetServesNothing      = "evidence.PodSetServesNothing"
	ReaderPodSetOutOfRotation      = "evidence.PodSetOutOfRotation"
	ReaderUnavailableOnParked      = "evidence.PodSetUnavailableOnParkedMember"
	ReaderFreshStartOnUnservingRow = "types.FreshStartOnUnservingRow"
	ReaderPersistedServingPods     = "InstanceStatus.ServingPodCount"
	ReaderPersistedAvailablePods   = "InstanceStatus.AvailablePodCount"
	ReaderPodReadyAndServing       = "coordination.PodReadyAndServing"
	ReaderIsPodAvailable           = "podreadiness.IsPodAvailable"
	// ReaderPodCount is the publication's per-Instance pod count.
	ReaderPodCount = "InstanceCounters.PodCount"
	// ReaderReadyReplicas is the Instance's term in the Component's
	// readyReplicas, which the top-level Ready condition reads.
	ReaderReadyReplicas = "ComponentCounters.ReadyReplicas"
	// ReaderLivePods is the presence count the restart trigger and the
	// refill read: the pods not in a terminal phase.
	ReaderLivePods = "query.ExcludeTerminalPods"
	// ReaderRolledInstanceDark is the roll's rule for a rolled Instance
	// that serves nothing, which frees a budget slot.
	ReaderRolledInstanceDark = "ops.RolledInstanceDark"
	// ReaderPodSetIsCapacity is the escalation's exemption for an
	// Instance that is capacity.
	ReaderPodSetIsCapacity = "escalation.podSetIsCapacity"
	// ReaderRunnerRestarted is the restart detector's per-pod reading of
	// a runner that restarted since the row entered Ready.
	ReaderRunnerRestarted = "ops.RunnerRestartedSinceReady"
	// ReaderAdoption is the Ready stamp that adopts a pod set already on
	// the target revision.
	ReaderAdoption = "ops.evaluateUpdateTriggerPods"
	// ReaderAllPodsRuntimeReady is the writers' admission of the serving
	// gate onto a pod set.
	ReaderAllPodsRuntimeReady = "query.AllPodsRuntimeReady"
	// ReaderIsServing is the writers' reading of the gate alone, deciding
	// whether a gate write is still owed.
	ReaderIsServing = "podreadiness.IsServing"
	// ReaderPodSetPromotable is the bar every Ready stamp but adoption
	// waits for.
	ReaderPodSetPromotable = "query.PodSetPromotable"
)

// Compare reads the pods (reading.Read) and evaluates the readers the
// passes use beside that reading, listing where they disagree. row is the
// Instance's persisted status, one pass old by the time the pods are
// read; nil skips the row readers. The set readers come first, then the
// row readers, then the per-pod readers.
func Compare(pods []*corev1.Pod, desired int32, row *types.InstanceStatus, ctx reading.Context) []Disagreement {
	c := comparison{
		pods:            pods,
		desired:         desired,
		row:             row,
		minReadySeconds: int32(ctx.AvailabilityWindow / time.Second),
		reading:         reading.Read(pods, desired, ctx),
		context:         ctx,
	}
	c.compareSetReaders()
	if row != nil {
		c.compareRowReaders()
	}
	c.comparePodReaders()
	return c.out
}

// comparison is one Instance's pods, its row and the reading of the pods,
// with the disagreements listed so far.
type comparison struct {
	pods            []*corev1.Pod
	desired         int32
	row             *types.InstanceStatus
	minReadySeconds int32
	reading         reading.InstanceReading
	context         reading.Context
	out             []Disagreement
}

func (c *comparison) add(reader, class, detail string) {
	c.out = append(c.out, Disagreement{Reader: reader, Class: class, Detail: detail})
}

// booleanReader is a reader whose whole answer is one boolean, beside the
// reading's matching answer. class is the key's first segment and side
// names the reader's side of the key.
type booleanReader struct {
	reader string
	class  string
	side   string
	theirs bool
	ours   bool
}

// addBooleanReader lists a disagreement when the two boolean answers differ.
func (c *comparison) addBooleanReader(reader booleanReader) {
	if reader.theirs == reader.ours {
		return
	}
	c.add(reader.reader,
		fmt.Sprintf("%s/%s=%t/reading=%t", reader.class, reader.side, reader.theirs, reader.ours),
		fmt.Sprintf("%s reads %t, the reading %t", reader.reader, reader.theirs, reader.ours))
}

// countedReader is a reader whose whole answer is one count, beside the
// reading's matching count. class is the key before the relation between
// the counts, and suffix follows the reading side of the key.
type countedReader struct {
	reader       string
	class        string
	suffix       string
	detailFormat string
	theirs       int32
	ours         int32
}

// addCountedReader lists a disagreement when the two counts differ.
func (c *comparison) addCountedReader(reader countedReader) {
	if reader.theirs == reader.ours {
		return
	}
	c.add(reader.reader, reader.class+relation(reader.theirs, reader.ours)+"reading"+reader.suffix,
		fmt.Sprintf(reader.detailFormat, reader.theirs, reader.ours))
}

// everyPodCounted reports whether the reading counts every pod it read at
// one level, with at least one pod read.
func (c *comparison) everyPodCounted(count int32) bool {
	return c.reading.Counts.Pods > 0 && count == c.reading.Counts.Pods
}

// compareSetReaders compares the readers that take the pod set and no row,
// in the order their disagreements are listed.
func (c *comparison) compareSetReaders() {
	c.compareServingCount()
	c.compareReadyCount()
	c.compareSetFullyServing()
	c.compareSetServesNothing()
	c.compareSetOutOfRotation()
	c.compareSetUnavailableOnHeldMember()
	c.comparePodCount()
	c.compareReadyReplicas()
	c.compareLiveCount()
	c.compareGateAdmission()
	c.comparePromotable()
}

// compareServingCount compares the publication's serving count, which is
// zero when no routable pod serves, with the reading's Serving count.
func (c *comparison) compareServingCount() {
	got := status.CountServingPods(c.pods)
	c.addCountedReader(countedReader{
		reader: ReaderCountServingPods, class: "servingCount/status",
		theirs: got, ours: c.reading.Counts.Serving,
		detailFormat: "status counts %d serving pods, the reading %d",
	})
}

// compareReadyCount compares the publication's ready count, ContainersReady
// on every pod listed, with the reading's RuntimeReady count on live pods.
func (c *comparison) compareReadyCount() {
	got := status.CountReadyPods(c.pods)
	c.addCountedReader(countedReader{
		reader: ReaderCountReadyPods, class: "readyCount/status",
		theirs: got, ours: c.reading.Counts.RuntimeReady,
		detailFormat: "status counts %d ready pods, the reading %d runtime-ready",
	})
}

func (c *comparison) compareSetFullyServing() {
	c.addBooleanReader(booleanReader{
		reader: ReaderPodSetFullyServing, class: "fullyServing", side: "query",
		theirs: query.PodSetFullyServing(c.pods, c.desired),
		ours:   c.reading.FullyServing(),
	})
}

func (c *comparison) compareSetServesNothing() {
	c.addBooleanReader(booleanReader{
		reader: ReaderPodSetServesNothing, class: "servesNothing", side: "evidence",
		theirs: evidence.PodSetServesNothing(c.pods, c.context.Now, c.context.UnreadyGrace),
		ours:   c.reading.ServesNothing(),
	})
}

func (c *comparison) compareSetOutOfRotation() {
	c.addBooleanReader(booleanReader{
		reader: ReaderPodSetOutOfRotation, class: "outOfRotation", side: "evidence",
		theirs: evidence.PodSetOutOfRotation(c.pods),
		ours:   c.reading.OutOfRotation(),
	})
}

func (c *comparison) compareSetUnavailableOnHeldMember() {
	c.addBooleanReader(booleanReader{
		reader: ReaderUnavailableOnParked, class: "unavailableOnParkedMember", side: "evidence",
		theirs: evidence.PodSetUnavailableOnParkedMember(c.pods, c.desired, c.context.Now, c.context.UnreadyGrace),
		ours:   c.reading.UnavailableOnHeldMember(),
	})
}

// comparePodCount compares the publication's pod count, every pod listed
// including one being deleted or terminal, with the reading's Live count.
// The class names a terminal pod when one is present, else a terminating one.
func (c *comparison) comparePodCount() {
	got := int32(len(c.pods))
	if got == c.reading.Counts.Live {
		return
	}
	suffix := "[terminating]"
	if anyPod(c.reading, func(p reading.PodReading) bool { return p.Terminal }) {
		suffix = "[terminal]"
	}
	c.addCountedReader(countedReader{
		reader: ReaderPodCount, class: "podCount/status", suffix: suffix,
		theirs: got, ours: c.reading.Counts.Live,
		detailFormat: "the publication counts %d pods, the reading %d live",
	})
}

// compareReadyReplicas compares the Instance's term in readyReplicas, the
// ready count against the desired count, with the same threshold on the
// reading's Serving count. The class names what the ready count counted.
func (c *comparison) compareReadyReplicas() {
	readyPods := status.CountReadyPods(c.pods)
	readyToCounter := status.InstanceMeetsThreshold(int32(len(c.pods)), readyPods, c.desired)
	servingToReading := status.InstanceMeetsThreshold(c.reading.Counts.Pods, c.reading.Counts.Serving, c.desired)
	if readyToCounter == servingToReading {
		return
	}
	class := fmt.Sprintf("readyReplicas/status=%t/reading=%t", readyToCounter, servingToReading)
	switch {
	case !readyToCounter:
	case readyPods > c.reading.Counts.RuntimeReady:
		class += "[dead-pod]"
	default:
		class += "[not-serving]"
	}
	c.add(ReaderReadyReplicas, class,
		fmt.Sprintf("readyReplicas counts the Instance as Ready=%t on %d ready pods, the reading as serving=%t on %d serving pods",
			readyToCounter, readyPods, servingToReading, c.reading.Counts.Serving))
}

// compareLiveCount compares the presence count, the pods not in a terminal
// phase including one being deleted, with the reading's Live count.
func (c *comparison) compareLiveCount() {
	live := int32(len(query.ExcludeTerminalPods(c.pods)))
	c.addCountedReader(countedReader{
		reader: ReaderLivePods, class: "liveCount/query",
		theirs: live, ours: c.reading.Counts.Live,
		detailFormat: "query counts %d pods not in a terminal phase, the reading %d live",
	})
}

// compareGateAdmission compares the writers' admission of the serving gate,
// every pod live with ContainersReady True, with the reading counting every
// pod RuntimeReady.
func (c *comparison) compareGateAdmission() {
	c.addBooleanReader(booleanReader{
		reader: ReaderAllPodsRuntimeReady, class: "gateAdmission", side: "query",
		theirs: query.AllPodsRuntimeReady(c.pods),
		ours:   c.everyPodCounted(c.reading.Counts.RuntimeReady),
	})
}

// comparePromotable compares the bar a Ready stamp waits for, every pod
// live and ContainersReady with PodReady held for the window and no gate
// read, with the reading counting every pod Available, which needs Serving.
func (c *comparison) comparePromotable() {
	promotable, _ := query.PodSetPromotable(c.pods, c.minReadySeconds, c.context.Now)
	availableSet := c.everyPodCounted(c.reading.Counts.Available)
	if promotable == availableSet {
		return
	}
	class := fmt.Sprintf("promotable/query=%t/reading=%t", promotable, availableSet)
	if promotable {
		class += "[not-serving]"
	} else {
		class += "[containers-not-ready]"
	}
	c.add(ReaderPodSetPromotable, class,
		fmt.Sprintf("query reads the set promotable=%t, the reading counts %d of %d pods available",
			promotable, c.reading.Counts.Available, c.reading.Counts.Pods))
}

// compareRowReaders compares the readers that take the row beside the pods,
// in the order their disagreements are listed.
func (c *comparison) compareRowReaders() {
	c.compareFreshStartOnUnservingRow()
	c.comparePersistedServingCount()
	c.comparePersistedAvailableCount()
	c.comparePodSetCapacity()
	c.compareRolledInstanceUnserving()
	c.compareAdoption()
}

// compareFreshStartOnUnservingRow compares the fresh-start reading of a Failed row that
// is no update continuation, on its serving count one pass old, with the
// reading's OutOfRotation answer for the pods now.
func (c *comparison) compareFreshStartOnUnservingRow() {
	if types.StateOf(c.row) != types.StateFailed || types.UpdateContinuation(c.row) {
		return
	}
	unserving := types.FreshStartOnUnservingRow(c.row)
	outOfRotation := c.reading.OutOfRotation()
	if unserving == outOfRotation {
		return
	}
	c.add(ReaderFreshStartOnUnservingRow,
		fmt.Sprintf("recreateOfDarkRow/row=%t/reading=%t", unserving, outOfRotation),
		fmt.Sprintf("the Failed row persisted %d serving pods one pass ago; this pass the pods read outOfRotation=%t",
			c.row.ServingPodCount, outOfRotation))
}

// comparePersistedServingCount compares the row's serving count, one pass
// old, with the reading's Serving count now.
func (c *comparison) comparePersistedServingCount() {
	c.addCountedReader(countedReader{
		reader: ReaderPersistedServingPods, class: "persistedServingCount/row",
		theirs: c.row.ServingPodCount, ours: c.reading.Counts.Serving,
		detailFormat: "the row persisted %d serving pods one pass ago, the reading counts %d",
	})
}

// comparePersistedAvailableCount compares the row's available count, the
// headless rotation plus the window one pass old, with the reading's
// Available count now. The class names a pod the two counts read apart.
func (c *comparison) comparePersistedAvailableCount() {
	suffix := ""
	switch {
	case c.row.AvailablePodCount < c.reading.Counts.Available &&
		anyPod(c.reading, func(p reading.PodReading) bool { return p.Available && !p.Routed }):
		suffix = "[unrouted]"
	case c.row.AvailablePodCount > c.reading.Counts.Available &&
		anyPod(c.reading, func(p reading.PodReading) bool { return p.Routed && !p.Serving }):
		suffix = "[routed-not-serving]"
	}
	c.addCountedReader(countedReader{
		reader: ReaderPersistedAvailablePods, class: "persistedAvailableCount/row", suffix: suffix,
		theirs: c.row.AvailablePodCount, ours: c.reading.Counts.Available,
		detailFormat: "the row persisted %d available pods one pass ago, the reading counts %d",
	})
}

// comparePodSetCapacity compares the escalation's capacity exemption, a
// fully serving set whose source is still routed, with FullyServing. A row
// naming a surge index is skipped: its replacement's pods are not held here.
func (c *comparison) comparePodSetCapacity() {
	if c.row.Operation != nil && c.row.Operation.SurgeIndex != nil {
		return
	}
	sourceUnrouted := types.OperationSourceUnrouted(c.row.Operation)
	capacity := query.PodSetReadyAndServing(c.pods, c.desired) && !sourceUnrouted
	fullyServing := c.reading.FullyServing()
	if capacity == fullyServing {
		return
	}
	class := fmt.Sprintf("podSetIsCapacity/escalation=%t/reading=%t", capacity, fullyServing)
	if sourceUnrouted {
		class += "[source-unrouted]"
	}
	c.add(ReaderPodSetIsCapacity, class,
		fmt.Sprintf("the escalation reads the Instance as capacity=%t, the reading as fully serving=%t", capacity, fullyServing))
}

// compareRolledInstanceUnserving compares the roll's unserving reading of a row on
// its own running revision, with no revision birth time, with the same rule
// composed from the reading. The class names the exclusion the roll applied.
func (c *comparison) compareRolledInstanceUnserving() {
	if c.row.RunningRevision == "" {
		return
	}
	window := ops.ProvenWindowSeconds(c.minReadySeconds, c.context.UnreadyGrace)
	unserving, _ := ops.RolledInstanceDark(c.row, c.row.RunningRevision, time.Time{},
		c.pods, c.desired, window, c.context.UnreadyGrace, c.context.Now)
	composed := rolledInstanceUnserving(c.reading, c.row.RunningRevision, c.desired)
	if unserving == composed {
		return
	}
	class := fmt.Sprintf("rolledInstanceUnserving/ops=%t/reading=%t", unserving, composed)
	switch {
	case unserving:
	case types.UpdateContinuation(c.row) || c.row.Phase == types.InstancePhaseMigrating ||
		types.ClaimOf(c.row) == types.OwnerMigrate:
		class += "[continuation]"
	case ops.RolledInstanceCrashed(c.row, c.row.RunningRevision, time.Time{}, c.pods, window):
		class += "[crashed]"
	case anyUnreadyContainerNotRunning(c.pods, c.reading):
		class += "[exited]"
	}
	c.add(ReaderRolledInstanceDark, class,
		fmt.Sprintf("the roll reads the Instance on %s as unserving=%t, the reading composes unserving=%t from %d serving pods",
			c.row.RunningRevision, unserving, composed, c.reading.Counts.Serving))
}

// compareAdoption compares adoption's Ready stamp, every pod live with
// ContainersReady True and no gate or window read, with the reading counting
// every pod Available, on a row adoption is asked of with pods listed.
func (c *comparison) compareAdoption() {
	if c.row.RunningRevision != "" || len(c.pods) == 0 || !adoptionAsked(c.row) {
		return
	}
	adopt := query.AllPodsRuntimeReady(c.pods)
	availableSet := c.everyPodCounted(c.reading.Counts.Available)
	if adopt == availableSet {
		return
	}
	class := fmt.Sprintf("adopt/query=%t/reading=%t", adopt, availableSet)
	switch {
	case !adopt:
	case c.reading.Counts.Serving < c.reading.Counts.Pods:
		class += "[not-serving]"
	default:
		class += "[window]"
	}
	c.add(ReaderAdoption, class,
		fmt.Sprintf("adoption reads the set as Ready=%t on containers alone, the reading counts %d of %d pods available",
			adopt, c.reading.Counts.Available, c.reading.Counts.Pods))
}

// comparePodReaders compares the readers that take one pod at a time, pod
// by pod in the order the pods were handed in. A nil pod is skipped.
func (c *comparison) comparePodReaders() {
	for _, pod := range c.pods {
		if pod == nil {
			continue
		}
		podReading := reading.ReadPod(pod, c.context)
		c.comparePodReadyAndServing(pod, podReading)
		c.comparePodAvailability(pod, podReading)
		c.compareServingGate(pod, podReading)
		c.compareRunnerRestart(pod, podReading)
	}
}

// comparePodReadyAndServing compares coordination's serving predicate with
// podreadiness.ReadyAndServing, the predicate the Serving level is built on.
func (c *comparison) comparePodReadyAndServing(pod *corev1.Pod, podReading reading.PodReading) {
	byCoordination := coordination.PodReadyAndServing(pod)
	byPodreadiness := podreadiness.ReadyAndServing(pod)
	if byCoordination == byPodreadiness {
		return
	}
	c.add(ReaderPodReadyAndServing,
		fmt.Sprintf("podReadyAndServing/coordination=%t/podreadiness=%t", byCoordination, byPodreadiness),
		fmt.Sprintf("pod %s: coordination reads serving=%t, podreadiness reads %t, the reading's Serving level is %t",
			pod.Name, byCoordination, byPodreadiness, podReading.Serving))
}

// comparePodAvailability compares the publication's availability predicate,
// PodReady held for the window outside a terminal phase with no gate and no
// filter for a pod being deleted, with the reading's Available level.
func (c *comparison) comparePodAvailability(pod *corev1.Pod, podReading reading.PodReading) {
	available, _ := podreadiness.IsPodAvailable(pod, c.minReadySeconds, c.context.Now)
	if available == podReading.Available {
		return
	}
	why := "not-serving"
	if !podReading.Live {
		why = "not-live"
	}
	c.add(ReaderIsPodAvailable,
		fmt.Sprintf("podAvailable/podreadiness=%t/reading=%t[%s]", available, podReading.Available, why),
		fmt.Sprintf("pod %s: podreadiness reads available=%t, the reading's Available level is %t",
			pod.Name, available, podReading.Available))
}

// compareServingGate compares the gate alone, which decides whether a gate
// write is still owed, with the reading's Serving level. The class names
// what the pod lacks beside the gate.
func (c *comparison) compareServingGate(pod *corev1.Pod, podReading reading.PodReading) {
	gate := podreadiness.IsServing(pod)
	if gate == podReading.Serving {
		return
	}
	class := fmt.Sprintf("gateWritten/podreadiness=%t/reading=%t", gate, podReading.Serving)
	switch {
	case !gate:
	case !podReading.Live:
		class += "[not-live]"
	case podReading.RuntimeReady:
		class += "[not-folded]"
	default:
		class += "[containers-not-ready]"
	}
	c.add(ReaderIsServing, class,
		fmt.Sprintf("pod %s: the gate reads %t, the reading's Serving level is %t", pod.Name, gate, podReading.Serving))
}

// compareRunnerRestart compares the restart detector on a Ready row, which
// remembers a runner restart since the row entered Ready, with the reading,
// which has no memory of the pod.
func (c *comparison) compareRunnerRestart(pod *corev1.Pod, podReading reading.PodReading) {
	if c.row == nil || c.row.Phase != types.InstancePhaseReady {
		return
	}
	_, restarted := ops.RunnerRestartedSinceReady(pod, c.row.ReadySince)
	class := c.runnerRestartClass(pod, podReading, restarted)
	if class == "" {
		return
	}
	c.add(ReaderRunnerRestarted, class,
		fmt.Sprintf("pod %s: the detector reads restarted since Ready=%t, the reading serving=%t, out of service=%t",
			pod.Name, restarted, podReading.Serving, podReading.OutOfService()))
}

// runnerRestartClass is the class for a pod the detector and the reading
// answer differently on, or empty when they agree: a restarted pod the
// reading sees out of service, or an unrestarted pod it does not.
func (c *comparison) runnerRestartClass(pod *corev1.Pod, podReading reading.PodReading, restarted bool) string {
	switch {
	case restarted && podReading.Serving:
		return "runnerRestarted/ops=true/reading=serving"
	case restarted && !podReading.Live:
		return "runnerRestarted/ops=true/reading=not-live"
	case restarted && !podReading.OutOfService():
		return "runnerRestarted/ops=true/reading=coming-up"
	case !restarted && podReading.OutOfService():
		return "runnerRestarted/ops=false/reading=out-of-service" + c.runnerOutOfServiceSuffix(pod)
	default:
		return ""
	}
}

// runnerOutOfServiceSuffix names why a pod the reading sees out of service
// is not restarted to the detector.
func (c *comparison) runnerOutOfServiceSuffix(pod *corev1.Pod) string {
	switch {
	case c.row.ReadySince == nil || c.row.ReadySince.IsZero():
		return "[no-anchor]"
	case !pod.CreationTimestamp.IsZero() && pod.CreationTimestamp.After(c.row.ReadySince.Time):
		return "[rebuilt]"
	default:
		return "[no-restart]"
	}
}

// rolledInstanceUnserving is the roll's rule for a rolled Instance that
// serves nothing, composed from the reading: the pods on revision, or on
// no revision, that are not being deleted number at least desired, every
// one of them is Serving or served and then failed its readiness past
// the grace, none is terminal or held in a waiting state, and at least
// one is past the grace.
func rolledInstanceUnserving(r reading.InstanceReading, revision string, desired int32) bool {
	rev := query.RevisionFromName(revision)
	var own int32
	unserving := false
	for _, p := range r.Pods {
		if p.Terminating {
			continue
		}
		if podRev := query.RevisionFromHash(p.RevisionHash); !podRev.IsZero() && !podRev.Same(rev) {
			continue
		}
		own++
		switch {
		case p.Serving:
		case p.Terminal, p.HeldIn != "", !p.UnreadyPastGrace:
			return false
		default:
			unserving = true
		}
	}
	return own >= desired && unserving
}

// anyUnreadyContainerNotRunning reports whether a pod the reading reads as
// served-then-unready past the grace has a container that is not running:
// exited and not started again, or with no status reported.
func anyUnreadyContainerNotRunning(pods []*corev1.Pod, r reading.InstanceReading) bool {
	i := 0
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		p := r.Pods[i]
		i++
		if p.UnreadyPastGrace && !evidence.PodRunningNotReady(pod) {
			return true
		}
	}
	return false
}

// adoptionAsked reports whether the update trigger asks adoption of the
// row, by what the row alone says: a Ready row, a Failed row or a stopped
// attempt that is not a migration's, not the target row of
// a gang surge replacement and not an attempt the PodGroup ownership
// conflict ended. The target revision's retry schedule can still hold
// such a row, which this comparison does not read.
func adoptionAsked(row *types.InstanceStatus) bool {
	if row.Phase == types.InstancePhaseMigrating || types.ClaimOf(row) == types.OwnerMigrate || types.EndedByOwnershipVerdict(row) {
		return false
	}
	if op := row.Operation; op != nil && op.Type == types.InstanceOperationUpdate &&
		(op.Step == types.UpdateStepGangSurgeTarget || op.Step == types.UpdateStepGangSurgeTargetCleanup) {
		return false
	}
	return row.Phase == types.InstancePhaseReady || row.Phase == types.InstancePhaseFailed ||
		types.StateOf(row) == types.StateUpdateParked
}

// anyPod reports whether some pod of the reading satisfies the predicate.
func anyPod(r reading.InstanceReading, predicate func(reading.PodReading) bool) bool {
	for _, p := range r.Pods {
		if predicate(p) {
			return true
		}
	}
	return false
}

// relation renders which side of a count comparison is larger.
func relation(theirs, ours int32) string {
	if theirs > ours {
		return ">"
	}
	return "<"
}
