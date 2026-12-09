package replay_test

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A step that waits is bounded or says why, and a hold has a way out. The
// test reads the kinds of wait that one Component can show, on every walk
// of the lane with no row per walk. The rules, one sentence each:
//
//   - operation-without-pods: a row that holds an operation has a pod of
//     its Instance behind it, standing or on its way out, within a minute.
//   - parked-without-reason: a step with no deadline names its wait, as a
//     waiting token on the row or a rollout hold, unless the row is Failed
//     or a pod of the Instance is leaving.
//   - deadline-without-reason: a step whose deadline passed names its wait
//     the same way.
//   - retry-never-came: a repair kept at Failed gets its next attempt when
//     the retry schedule owes it.
//   - operation-without-progress: an attempt in flight does not outlive
//     the readiness window with no pod of the Instance changing.
//   - hold-names-gone-instance: a rollout hold names only Instances that
//     still have a row or a pod.
//   - hold-without-way-out: a rollout hold names a deadline still ahead, or
//     something of the Component moves within the hold's window.
//
// A walk's clock jumps, and a tick's view is exact once the pass has run.
// So the count refuses a picture the clock makes on the first tick whose
// pass leaves it. A step with no deadline is a picture a pass makes: the
// pass that stops a step's clock writes the reason on the pass after it,
// so that picture is refused on its second tick in a row. The two pictures
// that need a stretch of time, a row with no pods and a hold that names a
// gone Instance, are measured on the walk's own clock.
//
// Three things stand outside a walk of this lane. Two holds that wait on
// each other need two Components. A hold on gate Pairing, Ratio or
// Sequential waits on a Component the walk does not replay, so its way out
// is not read here. A Terminating pod that outlives the force-delete policy
// is read against the clock of the stopped node, which a tick's view does
// not carry.
//
// The count leaves three things unread. First, a step that shows no
// deadline on one tick passes when the next tick shows it bounded, named
// or gone, however far the walk's clock ran between the two. Second, a
// hold's way out is read on gates Budget and RetryBlock alone. Third, a
// hold may stand for three minutes on every walk, so the count holds no
// hold to a shorter window. A walk also shows an owed retry only when its
// clock runs thirty seconds past the time the retry schedule names.

// The clocks of the reading.
const (
	// stepWithoutPodsFor is how long a row may hold an operation with no pod.
	stepWithoutPodsFor = 60 * time.Second
	// stepDeadlineSlack is how far past its deadline a step is left unread.
	stepDeadlineSlack = 5 * time.Second
	// stepRetryGrace is how long past its due time an owed retry may start.
	stepRetryGrace = 30 * time.Second
	// stepDefaultWindow is the readiness window of a Component that names none.
	stepDefaultWindow = 540 * time.Second
	// stepSettle is how long after a pause nothing is owed, and how long a
	// hold may name an Instance that is gone.
	stepSettle = 15 * time.Second
	// holdWayOutWindow is how long a hold may stand with nothing moving.
	holdWayOutWindow = 180 * time.Second
)

// The kinds of the reading, as the list of held readings names them.
const (
	stepWithoutPods     = "operation-without-pods"
	stepWithoutDeadline = "parked-without-reason"
	stepPastDeadline    = "deadline-without-reason"
	stepRetryNeverCame  = "retry-never-came"
	stepWithoutProgress = "operation-without-progress"
	holdNamesGone       = "hold-names-gone-instance"
	holdWithoutWayOut   = "hold-without-way-out"
)

// stepKinds are the kinds in the order the summary names them.
var stepKinds = []string{stepWithoutPods, stepWithoutDeadline, stepPastDeadline, stepRetryNeverCame, stepWithoutProgress, holdNamesGone, holdWithoutWayOut}

// kubeletRetriesInPlace are the failures the kubelet retries by itself, so
// the retry schedule owes them no attempt.
var kubeletRetriesInPlace = map[string]bool{
	"ImagePullBackOff": true, "ErrImagePull": true, "InvalidImageName": true, "CreateContainerConfigError": true,
}

// holdNamedInstances finds the Instances a hold's reason names.
var holdNamedInstances = regexp.MustCompile(`\bInstances?\s+(\d+(?:\s*,\s*\d+)*)`)

// stepKnobs are the knobs of one tick the reading follows: the readiness
// window and the retry schedule.
type stepKnobs struct {
	timeout time.Duration
	retry   *replay.RetrySpec
}

// stepKnobsOf are the knobs in force at each tick's pass, in tick order.
func stepKnobsOf(scenario *replay.Scenario) []stepKnobs {
	knobs := stepKnobs{timeout: walkDuration(scenario.Initial.Spec.InstanceReadyTimeout), retry: scenario.Initial.Config.UpdateRetry}
	out := make([]stepKnobs, 0, len(scenario.Timeline))
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			switch {
			case event.ID == "spec.policyTuning" && event.Variant == "instanceReadyTimeout":
				knobs.timeout = walkDuration(event.Args.Value)
			case event.ID == "config.changed" && event.Variant == "updateRetry":
				knobs.retry = nil
				if event.Args.Config != nil {
					knobs.retry = event.Args.Config.UpdateRetry
				}
			}
		}
		out = append(out, knobs)
	}
	return out
}

// walkDuration reads a duration a scenario names. The driver refuses a
// scenario with one that does not parse, so none is met on a walk that
// replays.
func walkDuration(value string) time.Duration {
	d, _ := replay.ParseDuration("", value)
	return d
}

// stepFinding is one picture the reading refuses.
type stepFinding struct {
	tick int
	kind string
	says string
}

func (f stepFinding) String() string { return fmt.Sprintf("tick %d: %s: %s", f.tick, f.kind, f.says) }

// stepsRead is what the watch read off one walk.
type stepsRead struct {
	refused []stepFinding
	// asked counts, by kind, the rows and holds the kind's rule read.
	asked map[string]int
}

// says are the refused pictures as sentences, in tick order.
func (r stepsRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// stepMark is a picture and the clock at the tick it last changed.
type stepMark struct {
	picture string
	since   time.Time
	seen    bool
}

func (m *stepMark) note(picture string, now time.Time) {
	if !m.seen || picture != m.picture {
		m.picture, m.since, m.seen = picture, now, true
	}
}

// stepWatch reads one walk, tick by tick, for a step or a hold that waits
// with no bound and no reason.
type stepWatch struct {
	knobs    []stepKnobs
	timeline []replay.Tick
	// pods is each Instance's pod set, and moved everything whose change
	// counts as the Component moving: the pods, the rows and the holds.
	pods  map[int32]*stepMark
	moved stepMark
	// lost are the pods that stood on a node the walk stopped.
	lost map[int32]map[k8stypes.UID]bool
	// standing is since when each refused picture has stood, and told the
	// ones already refused. A picture that goes is forgotten.
	standing map[string]time.Time
	told     map[string]bool
	// quiet is the clock until which a pause owes nothing.
	quiet time.Time
	read  stepsRead
}

func newStepWatch(scenario *replay.Scenario) *stepWatch {
	return &stepWatch{
		knobs: stepKnobsOf(scenario), timeline: scenario.Timeline,
		pods: map[int32]*stepMark{}, lost: map[int32]map[k8stypes.UID]bool{},
		standing: map[string]time.Time{}, told: map[string]bool{},
		read: stepsRead{asked: map[string]int{}},
	}
}

// knobsAt are the knobs of the tick. A tick past the timeline keeps the last.
func (w *stepWatch) knobsAt(view replay.TickView) stepKnobs {
	if len(w.knobs) == 0 {
		return stepKnobs{}
	}
	return w.knobs[min(max(view.Tick, 1), len(w.knobs))-1]
}

func (w *stepWatch) observe(view replay.TickView) {
	w.note(view)
	if view.Spec.Paused {
		w.quiet = view.Now.Add(stepSettle)
	}
	stand := map[string]bool{}
	if !view.Spec.Teardown && !view.Now.Before(w.quiet) {
		rows := make(map[int32]*types.InstanceStatus, len(view.Rows))
		for i := range view.Rows {
			rows[view.Rows[i].Index] = &view.Rows[i]
		}
		for i := range view.Rows {
			if view.Rows[i].Operation != nil {
				w.readStep(stand, view, rows, &view.Rows[i])
			}
		}
		w.readHolds(stand, view, rows)
	}
	for key := range w.standing {
		if !stand[key] {
			delete(w.standing, key)
			delete(w.told, key)
		}
	}
}

// note keeps the pictures whose change counts as movement, and the pods on
// a node the walk stopped on this tick.
func (w *stepWatch) note(view replay.TickView) {
	for index, mark := range w.pods {
		if _, listed := view.Pods[index]; !listed {
			mark.note("", view.Now)
		}
	}
	var all []string
	for index, pods := range view.Pods {
		mark := w.pods[index]
		if mark == nil {
			mark = &stepMark{}
			w.pods[index] = mark
		}
		picture := podSetPicture(pods)
		mark.note(picture, view.Now)
		all = append(all, fmt.Sprintf("pods %d\n%s", index, picture))
	}
	for i := range view.Rows {
		all = append(all, rowStepPicture(&view.Rows[i]))
	}
	for _, hold := range view.Holds {
		all = append(all, fmt.Sprintf("hold %s %s", hold.Gate, hold.Target))
	}
	sort.Strings(all)
	w.moved.note(strings.Join(all, "\n"), view.Now)
	at := view.Tick - 1
	if at < 0 || at >= len(w.timeline) {
		return
	}
	for _, event := range w.timeline[at].Events {
		if event.ID != "pod.nodeLost" || event.Args.Pod == nil {
			continue
		}
		index := event.Args.Pod.Index
		if w.lost[index] == nil {
			w.lost[index] = map[k8stypes.UID]bool{}
		}
		for _, pod := range view.Pods[index] {
			w.lost[index][pod.UID] = true
		}
	}
}

// podSetPicture is what counts as an Instance's pod set changing: a pod
// created or gone, its delete issued, its phase, its readiness, its
// revision and the images it runs.
func podSetPicture(pods []*corev1.Pod) string {
	parts := make([]string, 0, len(pods))
	for _, pod := range pods {
		images := make([]string, 0, len(pod.Spec.Containers))
		for _, container := range pod.Spec.Containers {
			images = append(images, container.Name+"="+container.Image)
		}
		containers := false
		for _, condition := range pod.Status.Conditions {
			containers = containers || (condition.Type == corev1.ContainersReady && condition.Status == corev1.ConditionTrue)
		}
		parts = append(parts, fmt.Sprintf("%s standing=%t %s ready=%t containers=%t %s %s", pod.UID, pod.DeletionTimestamp == nil, pod.Status.Phase,
			podreadiness.IsPodReady(pod), containers, pod.Labels[query.LabelRevisionHash], strings.Join(images, ",")))
	}
	sort.Strings(parts)
	return strings.Join(parts, "\n")
}

// rowStepPicture is what counts as a row changing its step.
func rowStepPicture(row *types.InstanceStatus) string {
	part := fmt.Sprintf("row %d %s %s %s %d", row.Index, row.Phase, row.RunningRevision, row.TargetRevision, row.Incarnation)
	if op := row.Operation; op != nil {
		replacement := ""
		if op.SurgeIndex != nil {
			replacement = strconv.Itoa(int(*op.SurgeIndex))
		}
		part += fmt.Sprintf(" op %s %s %s %s %s %d %s", op.ID, op.Type, op.Step, replacement, op.Waiting, op.RetryCount, op.TargetRevision)
	}
	return part
}

// stands refuses a picture once it has stood for the stretch asked: at once
// for a stretch of nothing. A picture is refused once for as long as it
// stands.
func (w *stepWatch) stands(stand map[string]bool, view replay.TickView, kind, what string, stretch time.Duration, says func(stood time.Duration) string) {
	key := kind + " " + what
	stand[key] = true
	since, standing := w.standing[key]
	if !standing {
		since = view.Now
		w.standing[key] = since
	}
	if stood := view.Now.Sub(since); stood >= stretch && !w.told[key] {
		w.told[key] = true
		w.read.refused = append(w.read.refused, stepFinding{tick: view.Tick, kind: kind, says: says(stood)})
	}
}

// readStep reads one row that holds an operation. A row whose operation,
// or whose replacement's, carries a waiting token names its wait and is
// read no further.
func (w *stepWatch) readStep(stand map[string]bool, view replay.TickView, rows map[int32]*types.InstanceStatus, row *types.InstanceStatus) {
	op := row.Operation
	indices := []int32{row.Index}
	if op.SurgeIndex != nil {
		indices = append(indices, *op.SurgeIndex)
	}
	live, leaving, lost := 0, 0, false
	for _, index := range indices {
		if other := rows[index]; other != nil && other.Operation != nil && other.Operation.Waiting != "" {
			return
		}
		for _, pod := range view.Pods[index] {
			lost = lost || w.lost[index][pod.UID]
			switch {
			case pod.DeletionTimestamp != nil:
				leaving++
			case pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed:
				live++
			}
		}
	}
	step := fmt.Sprintf("Instance %d %s/%s", row.Index, op.Type, op.Step)
	what := step + " " + op.ID
	w.read.asked[stepWithoutPods]++
	if live == 0 && leaving == 0 {
		w.stands(stand, view, stepWithoutPods, what, stepWithoutPodsFor, func(stood time.Duration) string {
			return fmt.Sprintf("%s has had no pod standing and none leaving for %s, and its row names no wait", step, stood)
		})
	}
	if lost {
		return
	}
	failed := row.Phase == types.InstancePhaseFailed
	w.readDeadline(stand, view, row, step, failed || leaving > 0)
	if failed {
		w.readOwedRetry(stand, view, row, step)
		return
	}
	w.readProgress(stand, view, row, indices, step)
}

// readDeadline asks a step for a bound or a reason. named says the row
// names its wait another way: it is Failed, or a pod of it is leaving.
func (w *stepWatch) readDeadline(stand map[string]bool, view replay.TickView, row *types.InstanceStatus, step string, named bool) {
	if len(view.Holds) > 0 {
		return
	}
	op := row.Operation
	what := step + " " + op.ID
	if op.Deadline.IsZero() {
		if w.knobsAt(view).timeout > 0 && !named {
			w.read.asked[stepWithoutDeadline]++
			w.readNoDeadline(stand, view, step, what)
		}
		return
	}
	w.read.asked[stepPastDeadline]++
	if past := view.Now.Sub(op.Deadline.Time); past > stepDeadlineSlack {
		w.stands(stand, view, stepPastDeadline, what, 0, func(time.Duration) string {
			return fmt.Sprintf("%s passed its deadline %s ago, and the status shows no waiting token on the row and no rollout hold", step, past)
		})
	}
}

// readNoDeadline refuses a step with no deadline and no reason on its
// second tick in a row. The pass that made the picture is not asked: the
// next one is.
func (w *stepWatch) readNoDeadline(stand map[string]bool, view replay.TickView, step, what string) {
	key := stepWithoutDeadline + " " + what
	if _, before := w.standing[key]; !before {
		stand[key], w.standing[key] = true, view.Now
		return
	}
	w.stands(stand, view, stepWithoutDeadline, what, 0, func(time.Duration) string {
		return step + " has had no deadline for two ticks in a row, and the status shows no waiting token on the row and no rollout hold"
	})
}

// readOwedRetry asks a repair kept at Failed for the attempt the retry
// schedule owes it.
func (w *stepWatch) readOwedRetry(stand map[string]bool, view replay.TickView, row *types.InstanceStatus, step string) {
	op, retry := row.Operation, w.knobsAt(view).retry
	if string(op.Type) != "Restart" || retry == nil {
		return
	}
	first, longest := walkDuration(retry.InitialDelay), walkDuration(retry.MaxDelay)
	failedAt, reason := op.StartedAt.Time, ""
	if !op.LastProgressAt.IsZero() {
		failedAt = op.LastProgressAt.Time
	}
	if failure := row.LastFailure; failure != nil {
		reason = failure.Reason
		if !failure.Time.IsZero() {
			failedAt = failure.Time.Time
		}
	}
	if first <= 0 || op.RetryCount >= retry.MaxAttempts || kubeletRetriesInPlace[reason] || failedAt.IsZero() {
		return
	}
	for _, block := range view.RetryBlocks {
		if block.TargetRevision == row.RunningRevision && string(block.State) == "Held" {
			return
		}
	}
	w.read.asked[stepRetryNeverCame]++
	delay := time.Duration(float64(first) * math.Pow(retry.Multiplier, float64(op.RetryCount)))
	if delay <= 0 || delay > longest {
		delay = longest
	}
	if late := view.Now.Sub(failedAt.Add(delay)); late > stepRetryGrace {
		w.stands(stand, view, stepRetryNeverCame, step+" "+op.ID, 0, func(time.Duration) string {
			return fmt.Sprintf("%s is kept at Failed on %q, the retry schedule owed attempt %d %s ago, and the row still stands under the same attempt",
				step, reason, op.RetryCount+1, late)
		})
	}
}

// readProgress asks an attempt in flight for a pod change inside the
// readiness window. Under a rollout hold the roll's own attempts and the
// Instances the hold names are not asked: the hold names their wait.
func (w *stepWatch) readProgress(stand map[string]bool, view replay.TickView, row *types.InstanceStatus, indices []int32, step string) {
	op := row.Operation
	if len(view.Holds) > 0 && (string(op.Type) == "Update" || holdsName(view.Holds, row.Index)) {
		return
	}
	window := w.knobsAt(view).timeout
	if window <= 0 {
		window = stepDefaultWindow
	}
	anchor := op.StartedAt.Time
	for _, index := range indices {
		if mark := w.pods[index]; mark != nil && mark.since.After(anchor) {
			anchor = mark.since
		}
	}
	if w.quiet.After(anchor) {
		anchor = w.quiet
	}
	boundary := anchor.Add(window)
	if op.Deadline.Time.After(boundary) {
		boundary = op.Deadline.Time
	}
	w.read.asked[stepWithoutProgress]++
	if view.Now.After(boundary) {
		w.stands(stand, view, stepWithoutProgress, step+" "+op.ID, 0, func(time.Duration) string {
			return fmt.Sprintf("%s has been open for %s with no pod of the Instance changing, against a window of %s, and its deadline is not ahead",
				step, view.Now.Sub(anchor), window)
		})
	}
}

// holdsName reports a hold whose reason names the Instance.
func holdsName(holds []types.RolloutHold, index int32) bool {
	for _, hold := range holds {
		for _, named := range namedByHold(hold.Reason) {
			if named == index {
				return true
			}
		}
	}
	return false
}

// namedByHold are the Instances a hold's reason names.
func namedByHold(reason string) []int32 {
	var out []int32
	for _, match := range holdNamedInstances.FindAllStringSubmatch(reason, -1) {
		for _, number := range strings.Split(match[1], ",") {
			if index, err := strconv.ParseInt(strings.TrimSpace(number), 10, 32); err == nil {
				out = append(out, int32(index))
			}
		}
	}
	return out
}

// readHolds reads the rollout holds of the tick: the Instances a hold
// names, and the way out of a hold that waits on the Component itself.
func (w *stepWatch) readHolds(stand map[string]bool, view replay.TickView, rows map[int32]*types.InstanceStatus) {
	waits := false
	for _, row := range rows {
		waits = waits || (row.Operation != nil && row.Operation.Waiting != "")
	}
	for _, hold := range view.Holds {
		for _, index := range namedByHold(hold.Reason) {
			w.read.asked[holdNamesGone]++
			if rows[index] == nil && len(view.Pods[index]) == 0 {
				w.stands(stand, view, holdNamesGone, fmt.Sprintf("%s %d", hold.Gate, index), stepSettle, func(stood time.Duration) string {
					return fmt.Sprintf("the %s hold has named Instance %d, which has no row and no pod, for %s: %s", hold.Gate, index, stood, hold.Reason)
				})
			}
		}
		if hold.Gate != types.RolloutHoldGateBudget && hold.Gate != types.RolloutHoldGateRetryBlock {
			continue
		}
		w.read.asked[holdWithoutWayOut]++
		since := w.moved.since
		if w.quiet.After(since) {
			since = w.quiet
		}
		still := view.Now.Sub(since)
		if waits || holdDeadline(view.RetryBlocks, hold).After(view.Now) || still <= holdWayOutWindow {
			continue
		}
		w.stands(stand, view, holdWithoutWayOut, string(hold.Gate)+" "+hold.Target, 0, func(time.Duration) string {
			return fmt.Sprintf("the %s hold names no deadline ahead, and no pod, no row and no hold of the Component has changed for %s, against a window of %s: %s",
				hold.Gate, still, holdWayOutWindow, hold.Reason)
		})
	}
}

// holdDeadline is the clock a hold names as its own end: for a hold on
// gate RetryBlock the next attempt of the retry record for its target, or
// of any record when none is for that target. Every other gate waits on an
// event and names no clock.
func holdDeadline(blocks []types.RetryBlock, hold types.RolloutHold) time.Time {
	if hold.Gate != types.RolloutHoldGateRetryBlock {
		return time.Time{}
	}
	var mine, any time.Time
	for _, block := range blocks {
		if block.NextRetryAt == nil {
			continue
		}
		if block.NextRetryAt.Time.After(any) {
			any = block.NextRetryAt.Time
		}
		if block.TargetRevision == hold.Target && block.NextRetryAt.Time.After(mine) {
			mine = block.NextRetryAt.Time
		}
	}
	if !mine.IsZero() {
		return mine
	}
	return any
}

// waitingStepKinds are the kinds of step behind a listed finding, by the
// key the list file names each with.
var waitingStepKinds = map[string]string{
	"queue-gate":             "a queue holds a pod behind a scheduling gate, and the engine stops the step's clock with no waiting token",
	"deadline-while-serving": "a deadline passes while the Instance still serves, and the engine ends no attempt whose Instance serves",
	"rebuild-pending":        "a pod set lost from outside is still to be rebuilt a minute later, and the row names no wait",
	"nothing-rebuilds":       "under restart policy None nothing rebuilds a refused pod, and the budget it still counts against holds every further build",
	"another-rows-deadline":  "a hold waits on an Instance whose own attempt has its deadline ahead",
}

// waitingSteps lists the walks whose recording shows a step or a hold that
// waits with no bound and no reason.
var waitingSteps = &findingsList{File: "steps-that-wait-with-no-reason.tsv", Kinds: waitingStepKinds}

// stepReadings are the kinds as the lane's held readings declare them,
// each with what its question counts and from what, and what the count
// leaves unread.
var stepReadings = []struct{ kind, counts string }{
	{stepWithoutPods, "counts, on every tick, the pods of each Instance whose row holds an operation, its replacement's included. " +
		"A row with no waiting token and no pod standing or on its way out for a minute of the walk's clock fails."},
	{stepWithoutDeadline, "reads, on every tick, each operation with no deadline on a Component that names a readiness window, unless the row " +
		"is Failed or a pod of it is on its way out. A row that shows no waiting token and no rollout hold on two ticks in a row fails. " +
		"A step with no deadline on one tick alone passes, so the count does not read a step of one pass."},
	{stepPastDeadline, "reads, on every tick, each operation's deadline against the walk's clock. A deadline more than five seconds behind it " +
		"fails unless the row carries a waiting token or the pass recorded a rollout hold."},
	{stepRetryNeverCame, "reads, on every tick, each Restart kept at Failed against the retry schedule. A row still under the same attempt " +
		"thirty seconds past the wait the schedule names fails, unless the kubelet retries the failure by itself, the budget is spent " +
		"or the retry record reads Held. A walk shows the reading only when its clock runs thirty seconds past that wait."},
	{stepWithoutProgress, "counts, on every tick, how long no pod of an Instance in flight has changed, against instanceReadyTimeout. " +
		"An attempt past that window and past its deadline fails unless a rollout hold names its wait."},
	{holdNamesGone, "reads, on every tick, the Instances each rollout hold names in its reason. An Instance with no row and no pod " +
		"for fifteen seconds of the walk's clock fails."},
	{holdWithoutWayOut, "reads, on every tick, each rollout hold on gate Budget or RetryBlock. A hold with no retry due ahead and " +
		"no waiting token on a row fails once no pod, no row and no hold has changed for three minutes. A hold on gate Pairing, Ratio " +
		"or Sequential is not read. The count uses three minutes on every walk, so it holds no hold to a shorter window."},
}

func init() {
	for _, reading := range stepReadings {
		words := ": " + reading.kind + ": "
		heldReadings.Declare(heldReading{
			Reading: "I " + reading.kind, Probe: "TestNoWalkLeavesAStepWaitingWithNoBoundAndNoReason", By: "stepsRead.says",
			Counts:  reading.counts + " A walk is listed when the rule read a row or a hold of it.",
			Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
			Walks: func() []string {
				return waitingSteps.HeldWithout(words, walksAsked(func(r *observedReplay) bool { return r.steps.asked[reading.kind] > 0 }))
			},
			Named:   func() []string { return waitingSteps.NamesWith(words) },
			Refuses: func(t *testing.T) []string { return stepRefusesStaged(t, reading.kind) },
		})
	}
}

// TestNoWalkLeavesAStepWaitingWithNoBoundAndNoReason reads every walk of
// the lane on every tick. No pass leaves a row's operation without pods,
// without a bound or a reason, without the retry it is owed or without
// progress, and no pass leaves a hold that names a gone Instance or has no
// way out.
func TestNoWalkLeavesAStepWaitingWithNoBoundAndNoReason(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		waitingSteps.HoldWalk(t, tc.name, r.steps.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	waitingSteps.HoldToWalks(t, walkNames(t))
	sum := stepSummary{asked: map[string]int{}, askedOn: map[string]int{}, refused: map[string]int{}, refusedOn: map[string]int{}}
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.add(r.steps)
		}
	}
	words := make([]string, 0, len(stepKinds))
	for _, kind := range stepKinds {
		words = append(words, fmt.Sprintf("%s asked %d times on %d walks and refused %d times on %d walks",
			kind, sum.asked[kind], sum.askedOn[kind], sum.refused[kind], sum.refusedOn[kind]))
		if sum.asked[kind] == 0 {
			t.Errorf("no walk puts the question of %s to a row or a hold, so the count reads nothing of it", kind)
		}
	}
	t.Logf("steps that wait: %d walks read; %s; %d walks are listed with a finding", sum.walks, strings.Join(words, "; "), len(waitingSteps.Names()))
}

// stepSummary is what the count read over the corpus, by kind.
type stepSummary struct {
	walks int
	// asked and refused count the rows and holds a kind's rule read and
	// refused, and askedOn and refusedOn the walks it did so on.
	asked, askedOn, refused, refusedOn map[string]int
}

func (s *stepSummary) add(read stepsRead) {
	s.walks++
	for kind, n := range read.asked {
		s.asked[kind] += n
		if n > 0 {
			s.askedOn[kind]++
		}
	}
	seen := map[string]bool{}
	for _, finding := range read.refused {
		s.refused[finding.kind]++
		if !seen[finding.kind] {
			seen[finding.kind] = true
			s.refusedOn[finding.kind]++
		}
	}
}
