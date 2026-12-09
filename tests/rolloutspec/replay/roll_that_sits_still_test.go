package replay_test

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A roll that sits still says why. The test reads this on every walk of
// the lane, with no row per walk. The rule, in one sentence: while a roll
// is open, once nothing of the Component has moved for longer than the
// readiness window its config names, the status must show a hold, a
// waiting token, a Failed row with its reason, a deadline still ahead or a
// pause.
//
// The words, as the count reads them off one tick's view:
//
//   - A roll is open while a row holds an operation, or while more rows
//     run another revision than the one the pass rolls toward than the
//     partition holds back. The partition is a count of rows the spec
//     itself holds, a canary step's before the strategy's own.
//   - Something moved when a pod was created or went, began to leave, or
//     changed its phase, its readiness or its revision; when a row changed
//     its phase, its revisions, its rebuild count or its operation's id,
//     type, step, replacement index, waiting token or retry count; or when
//     the revision the pass rolls toward changed. A clock is not movement.
//   - The window is the scenario's instanceReadyTimeout plus its
//     minReadySeconds on that tick. While a retry record stands it is the
//     retry schedule's maxDelay where that is longer.
//   - The status says why when the pass recorded a rollout hold, the owner
//     is paused, a row carries a waiting token, a Failed row carries the
//     reason of its failure, or an operation's deadline is still ahead.
//
// A walk's clock jumps, so one tick stands for the whole stretch: the
// count refuses the first tick on which the pass left the roll still, past
// the window and with no reason.
//
// The count leaves two things unread. First, a walk carries no canary
// phase, and the rows a partition or a canary step holds back open no
// roll. So the count does not read a roll that waits at a canary step or
// behind a partition. Second, a walk shows the reading only when its clock
// runs past the window with the roll open. On a shorter walk a roll that
// stopped would end the recording inside its window, and nothing would
// fail.

// stillWindow is how long a roll may sit still on one tick before the
// status owes a reason.
type stillWindow struct {
	// readiness is instanceReadyTimeout plus minReadySeconds, and retry the
	// retry schedule's maxDelay.
	readiness, retry time.Duration
}

// stillWindows is the window in force at each tick's pass, in tick order:
// the scenario's own, moved by every edit of the two readiness knobs and
// of the retry schedule the timeline stages. The driver refuses a scenario
// with a duration that does not parse, so none is met on a walk that
// replays.
func stillWindows(scenario *replay.Scenario) []stillWindow {
	duration := func(value string) time.Duration {
		d, _ := replay.ParseDuration("", value)
		return d
	}
	maxDelay := func(retry *replay.RetrySpec) time.Duration {
		if retry == nil {
			return 0
		}
		return duration(retry.MaxDelay)
	}
	timeout := duration(scenario.Initial.Spec.InstanceReadyTimeout)
	minReady := time.Duration(scenario.Initial.Spec.MinReadySeconds) * time.Second
	retry := maxDelay(scenario.Initial.Config.UpdateRetry)
	out := make([]stillWindow, 0, len(scenario.Timeline))
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			switch {
			case event.ID == "spec.policyTuning" && event.Variant == "instanceReadyTimeout":
				timeout = duration(event.Args.Value)
			case event.ID == "spec.policyTuning" && event.Variant == "minReadySeconds":
				seconds, _ := strconv.Atoi(event.Args.Value)
				minReady = time.Duration(seconds) * time.Second
			case event.ID == "config.changed" && event.Variant == "updateRetry":
				retry = 0
				if event.Args.Config != nil {
					retry = maxDelay(event.Args.Config.UpdateRetry)
				}
			}
		}
		out = append(out, stillWindow{readiness: timeout + minReady, retry: retry})
	}
	return out
}

// stillRoll is one tick on which the pass left an open roll still past its
// window with no reason in the status.
type stillRoll struct {
	tick int
	// since is the tick the picture last moved on.
	since         int
	still, window time.Duration
	// rows are the rows in a few words.
	rows string
}

func (s stillRoll) String() string {
	return fmt.Sprintf("tick %d: the roll has not moved for %s, since tick %d, against a window of %s, and the status shows no hold, "+
		"no waiting token, no Failed row with a reason, no deadline ahead and no pause: %s", s.tick, s.still, s.since, s.window, s.rows)
}

// stillRead is what the watch read off one walk.
type stillRead struct {
	// refused are the ticks the rule refuses.
	refused []stillRoll
	// open counts the ticks with a roll open, and past those of them on
	// which nothing had moved for longer than the window.
	open, past int
	// long counts the ticks on which the roll had been open, or still, for
	// longer than the window, so that a stall could show. heldBack counts
	// the ticks with no roll open on which the partition holds rows back.
	long, heldBack int
	// reasons counts, by its first word, what the status showed on the
	// ticks past the window.
	reasons map[string]int
}

// says are the refused ticks as sentences, in tick order.
func (r stillRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// stillRollWatch reads one walk, tick by tick, for a roll that sits still
// past its window.
type stillRollWatch struct {
	windows []stillWindow
	// picture is what the last tick showed, since the clock at the tick it
	// last moved on, and sinceTick that tick.
	picture   string
	since     time.Time
	sinceTick int
	// opened says the tick before had a roll open, and openSince is the
	// clock at the first tick of that open roll.
	opened    bool
	openSince time.Time
	read      stillRead
}

func newStillRollWatch(scenario *replay.Scenario) *stillRollWatch {
	return &stillRollWatch{windows: stillWindows(scenario), read: stillRead{reasons: map[string]int{}}}
}

// windowAt is the window of the tick: the readiness window, or the retry
// schedule's longest wait while a retry record stands and that is longer.
// A tick past the timeline keeps the last window.
func (w *stillRollWatch) windowAt(view replay.TickView) time.Duration {
	if len(w.windows) == 0 {
		return 0
	}
	at := min(max(view.Tick, 1), len(w.windows)) - 1
	window := w.windows[at].readiness
	if len(view.RetryBlocks) > 0 {
		window = max(window, w.windows[at].retry)
	}
	return window
}

func (w *stillRollWatch) observe(view replay.TickView) {
	if picture := stillPicture(view); w.sinceTick == 0 || picture != w.picture {
		w.picture, w.since, w.sinceTick = picture, view.Now, view.Tick
	}
	if !rollOpen(view) {
		w.opened = false
		if rowsBehind(view) > 0 {
			w.read.heldBack++
		}
		return
	}
	if !w.opened {
		w.opened, w.openSince = true, view.Now
	}
	w.read.open++
	still, window := view.Now.Sub(w.since), w.windowAt(view)
	if still > window || view.Now.Sub(w.openSince) > window {
		w.read.long++
	}
	if still <= window {
		return
	}
	w.read.past++
	if reason := statusSaysWhy(view); reason != "" {
		w.read.reasons[reason]++
		return
	}
	w.read.refused = append(w.read.refused, stillRoll{tick: view.Tick, since: w.sinceTick, still: still, window: window, rows: rowsInAFewWords(view.Rows)})
}

// rollOpen reports a roll in flight: a row holds an operation, or more
// rows run another revision than the pass's target than the partition
// holds back.
func rollOpen(view replay.TickView) bool {
	for i := range view.Rows {
		if view.Rows[i].Operation != nil {
			return true
		}
	}
	return rowsBehind(view) > partitionInForce(view.Spec)
}

// rowsBehind counts the rows that run another revision than the one the
// pass rolls toward.
func rowsBehind(view replay.TickView) int32 {
	var behind int32
	for i := range view.Rows {
		if view.RollTarget != "" && view.Rows[i].RunningRevision != view.RollTarget {
			behind++
		}
	}
	return behind
}

// partitionInForce is how many rows the spec holds on their revision: a
// canary step's partition where one is projected, else the strategy's own.
func partitionInForce(spec replay.TickSpec) int32 {
	switch {
	case spec.StepPartition != nil:
		return *spec.StepPartition
	case spec.Partition != nil:
		return *spec.Partition
	}
	return 0
}

// stillPicture is everything whose change counts as the roll moving.
func stillPicture(view replay.TickView) string {
	var parts []string
	for index, pods := range view.Pods {
		for _, pod := range pods {
			parts = append(parts, fmt.Sprintf("pod %d %s standing=%t %s ready=%t %s", index, pod.UID, pod.DeletionTimestamp == nil,
				pod.Status.Phase, podreadiness.IsPodReady(pod), pod.Labels[query.LabelRevisionHash]))
		}
	}
	sort.Strings(parts)
	for i := range view.Rows {
		parts = append(parts, rowStepPicture(&view.Rows[i]))
	}
	return strings.Join(append(parts, "toward "+view.RollTarget), "\n")
}

// statusSaysWhy is the first reason the status gives for a roll that sits
// still, by its first word, and nothing when it gives none.
func statusSaysWhy(view replay.TickView) string {
	if len(view.Holds) > 0 {
		return "hold"
	}
	if view.Spec.Paused {
		return "pause"
	}
	for i := range view.Rows {
		row := &view.Rows[i]
		op := row.Operation
		if op != nil && op.Waiting != "" {
			return "waiting"
		}
		if row.Phase == types.InstancePhaseFailed && failureReason(row) != "" {
			return "failed"
		}
		if op != nil && !op.Deadline.IsZero() && op.Deadline.Time.After(view.Now) {
			return "deadline"
		}
	}
	return ""
}

// failureReason is what a Failed row says of its failure: the record's
// reason or message, else the operation's reason.
func failureReason(row *types.InstanceStatus) string {
	if failure := row.LastFailure; failure != nil && failure.Reason+failure.Message != "" {
		return failure.Reason + failure.Message
	}
	if row.Operation != nil {
		return row.Operation.Reason
	}
	return ""
}

// rowsInAFewWords counts the rows by phase and revision.
func rowsInAFewWords(rows []types.InstanceStatus) string {
	counts := map[string]int{}
	for i := range rows {
		revision := versionHash(rows[i].RunningRevision)
		if rows[i].RunningRevision == "" {
			revision = "no revision"
		}
		counts[fmt.Sprintf("%s on %s", rows[i].Phase, revision)]++
	}
	words := make([]string, 0, len(counts))
	for word, n := range counts {
		words = append(words, fmt.Sprintf("%d %s", n, word))
	}
	sort.Strings(words)
	if len(words) == 0 {
		return "no rows"
	}
	return strings.Join(words, ", ")
}

// stillRollKinds are the kinds of step behind a listed still roll, by the
// key the list file names each with.
var stillRollKinds = map[string]string{
	"queue-gate":             "a queue holds a pod behind a scheduling gate, and the engine stops the step's clock with no waiting token",
	"deadline-while-serving": "a deadline passes while the Instance still serves, and the engine ends no attempt whose Instance serves",
}

// stillRolls lists the walks whose recording shows a roll still past its
// window with no reason in the status.
var stillRolls = &findingsList{File: "rolls-still-with-no-reason.tsv", Kinds: stillRollKinds}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "U no-silent-stall", Probe: "TestNoWalkLeavesARollStillWithNoReason", By: "stillRead.says",
		Counts: "counts, on every tick with a roll open, how long no pod, no row and no target of the Component has moved, against " +
			"instanceReadyTimeout plus minReadySeconds. A tick past that window fails unless the status shows a rollout hold, a pause, " +
			"a waiting token, a Failed row with its reason or a deadline still ahead. A walk is listed when a tick of it has a roll open. " +
			"It shows the reading only when its clock runs past the window with the roll open. The count does not read the service's " +
			"canary phase, and rows that a partition or a canary step holds back open no roll. So it does not read a roll that waits at a " +
			"canary step or behind a partition.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return stillRolls.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.still.open > 0 }))
		},
		Named: stillRolls.Names, Refuses: stillRefusesOneTick,
	})
}

// TestNoWalkLeavesARollStillWithNoReason reads every walk of the lane on
// every tick. No pass leaves an open roll as it found it once nothing has
// moved for longer than the walk's window, unless the status says why.
func TestNoWalkLeavesARollStillWithNoReason(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		stillRolls.HoldWalk(t, tc.name, r.still.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	stillRolls.HoldToWalks(t, walkNames(t))
	var sum stillSummary
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.add(r.still)
		}
	}
	t.Log(sum)
	if sum.pastWithReason == 0 {
		t.Fatal("no walk leaves a roll still past its window with a reason in the status, so the count reads nothing")
	}
}

// stillSummary is what the count read over the corpus.
type stillSummary struct {
	walks, withRoll, openTicks int
	// longWalks counts the walks that keep a roll open for longer than its
	// window on some tick. heldBackWalks and heldBackTicks count the walks
	// and ticks with no roll open on which the partition holds rows back.
	longWalks, heldBackWalks, heldBackTicks int
	// pastWalks counts the walks with a roll still past its window on some
	// tick, pastTicks those ticks, and pastWithReason the ones on which the
	// status said why.
	pastWalks, pastTicks, pastWithReason int
	reasons                              map[string]int
}

func (s *stillSummary) add(read stillRead) {
	s.walks++
	if read.open > 0 {
		s.withRoll++
	}
	s.openTicks += read.open
	if read.long > 0 {
		s.longWalks++
	}
	if read.heldBack > 0 {
		s.heldBackWalks++
	}
	s.heldBackTicks += read.heldBack
	if read.past > 0 {
		s.pastWalks++
	}
	s.pastTicks += read.past
	if s.reasons == nil {
		s.reasons = map[string]int{}
	}
	for reason, n := range read.reasons {
		s.reasons[reason] += n
		s.pastWithReason += n
	}
}

func (s stillSummary) String() string {
	reasons := make([]string, 0, len(s.reasons))
	for reason, n := range s.reasons {
		reasons = append(reasons, fmt.Sprintf("%s %d", reason, n))
	}
	sort.Strings(reasons)
	return fmt.Sprintf("a roll that sits still: %d walks read, %d with a roll open on %d ticks and %d with none; "+
		"%d walks keep a roll open for longer than its window, so a stall could show there; "+
		"%d ticks on %d walks show rows the partition holds back and no roll open, and are not read; "+
		"%d walks leave a roll still past its window on %d ticks, and the status says why on %d of them (%s); "+
		"%d walks are listed with a still roll and no reason",
		s.walks, s.withRoll, s.openTicks, s.walks-s.withRoll, s.longWalks, s.heldBackTicks, s.heldBackWalks,
		s.pastWalks, s.pastTicks, s.pastWithReason, strings.Join(reasons, ", "), len(stillRolls.Names()))
}
