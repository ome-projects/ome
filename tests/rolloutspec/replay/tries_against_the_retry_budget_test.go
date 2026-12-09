package replay_test

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The watch counts the tries an Instance has toward one version, on every
// tick of every walk. The rule in one sentence: once an Instance has had
// as many tries toward one version as the retry budget allows, a further
// try needs a hold of the retry schedule for that version, shown in the
// status between that try and the one before.
//
// The words, as this file counts them:
//
//   - A try is a pod set built for an Instance on a version other than the
//     one its row runs: a pod under the Instance's own index, or in the
//     spare index its row claims for a replacement gang. A pod that arrives
//     beside a living pod of the latest try joins that try. A pod patched
//     in place counts once, when its label first names the version.
//   - A pod rebuilt on the version the row runs is a repair and no try.
//   - The budget is updateRetry.maxAttempts as the scenario sets it for the
//     tick, and 1 where the scenario sets none.
//   - A hold is a retry record for the version in Backoff or Held, or a
//     rollout hold of gate RetryBlock or Held for it.
//   - The count ends when the row comes to run the version, or goes.
//
// What the count excuses. The rebuild of a pod that the walk itself took
// is the same try. A walk shows a pod taken from outside only through its
// own events (podEndingEvents), so the watch reads those. A try runs under
// the update operation the row carries when its first pods arrive. When
// the walk ends a standing pod of a try while the row carries that
// operation, the pods that arrive next under the operation are the same
// try going on, however often that happens. A replacement that the walk
// ends ten times and the engine rebuilds ten times inside one update
// operation is one try. The lane cannot tell a pod that the walk's fault
// took from a pod that died of its version where both show as the same
// event, so the count cannot see such a rebuild. The
// excuse has two ends. An event on a pod that is already being deleted
// ends nothing and excuses nothing. And the excuse ends with its try: once
// the row has dropped that update operation, the next pod set is a new
// try. The test's summary line prints how many rebuilds the count takes
// this way, on how many walks, and how many walks would show a try past
// the budget without it.
//
// A tick is the state after one pass, so the watch takes no hold later
// than the try and refuses at once.
//
// The watch reads two more things. Backoff is a pause between two tries
// and Held is the stop at the budget. The rule above takes either as a
// hold, and an engine that pauses and never stops would pass it. So the
// watch lets only Held start a new run of tries: more tries in a row than
// the budget are refused, whatever paused between them. And every write
// that raises a retry record's count to the budget must leave it Held.
// That holds the walks where one pod lives through every try, which a
// count of pod sets reads as a single try.

// retryBudgetUnset is the budget of a scenario that names no retry
// schedule: the engine then holds on the first failure, one try.
const retryBudgetUnset = 1

// tryKey is one Instance and one version it is brought to, named by the
// hash a pod's revision label carries.
type tryKey struct {
	instance int32
	version  string
}

// tryUpdate is the update operation a row carries: its ID, and the hash of
// the version it moves the Instance to.
type tryUpdate struct {
	id, version string
}

// tryRecord is what the watch keeps for one Instance and one version.
type tryRecord struct {
	// tries is how many tries have opened, and inARow how many of them
	// since the retry schedule last read Held.
	tries, inARow int
	// had is every pod the Instance has had on the version, and open the
	// pods of the latest try.
	had, open map[k8stypes.UID]bool
	// openedAt is the tick the latest try opened on.
	openedAt int
	// paused and held say what the status showed after the latest try
	// opened: any hold of the retry schedule, and a Held one.
	paused, held bool
	// update is the update operation the row carried toward the version
	// when the latest try opened, and underUpdate says it carried one. The
	// try runs under that operation.
	update      tryUpdate
	underUpdate bool
	// owed says the walk ended a pod of the latest try, so the pods that
	// arrive next are that try going on. A rebuild is owed only while the
	// row carries the operation the try runs under.
	owed bool
}

// takeEnded takes the pods that the walk ended out of the latest try and
// leaves their rebuild owed. The walk's event counts for the try only when
// the row carried, as the walk ended the pod, the update operation the try
// runs under.
func (r *tryRecord) takeEnded(ended map[k8stypes.UID]tryUpdate) {
	if !r.underUpdate {
		return
	}
	for uid := range r.open {
		if under, ok := ended[uid]; ok && under == r.update {
			r.owed = true
			delete(r.open, uid)
		}
	}
}

// tryOpening is one try as the watch counted it.
type tryOpening struct {
	tick int
	key  tryKey
	// ordinal counts the tries toward the version, this one included, and
	// inARow those since the retry schedule last read Held.
	ordinal, inARow int
	budget          int
	// previous is the tick the try before opened on.
	previous int
	// paused says the status showed a hold of the retry schedule between
	// this try and the one before.
	paused bool
}

// past says why the try is one too many, and nothing when it is not. The
// first reason is the rule of the retry budget, the second the count of
// tries in a row.
func (o tryOpening) past() string {
	lead := fmt.Sprintf("tick %d: Instance %d starts try %d toward version %s against a retry budget of %d",
		o.tick, o.key.instance, o.ordinal, o.key.version, o.budget)
	switch {
	case o.ordinal > o.budget && !o.paused:
		return fmt.Sprintf("%s, and the status shows no hold of the retry schedule for that version since try %d opened at tick %d",
			lead, o.ordinal-1, o.previous)
	case o.inARow > o.budget:
		return fmt.Sprintf("%s: it is try %d in a row, the retry schedule paused between the tries and never read Held", lead, o.inARow)
	}
	return ""
}

// retryCount is one write that raised a retry record's count of failed
// tries.
type retryCount struct {
	tick    int
	version string
	count   int
	budget  int
	state   types.RetryBlockState
}

// past says why the write is wrong, and nothing when it is right: a
// record that counts as many failed tries as the budget reads Held.
func (c retryCount) past() string {
	if c.count < c.budget || c.state == types.RetryBlockHeld {
		return ""
	}
	return fmt.Sprintf("tick %d: the retry record of version %s counts %d failed tries against a retry budget of %d and reads %s, not Held",
		c.tick, c.version, c.count, c.budget, c.state)
}

// tryExcused is one pod set the watch took as a try going on, because the
// walk itself had ended a pod of that try.
type tryExcused struct {
	tick int
	key  tryKey
}

// triesRead is what the watch read off one walk: every try, every write
// that raised a retry record's count, and every rebuild it excused.
type triesRead struct {
	openings []tryOpening
	counts   []retryCount
	excused  []tryExcused
	// unexcused are the findings of the same walk with nothing excused:
	// every pod set that arrives beside no living pod of the latest try
	// counts as a try, whatever the walk did to the pods before it.
	unexcused []string
}

// past are the tries and the record writes the rules refuse, each with
// its reason, in tick order per kind.
func (r triesRead) past() []string {
	var out []string
	for _, opening := range r.openings {
		if why := opening.past(); why != "" {
			out = append(out, why)
		}
	}
	for _, count := range r.counts {
		if why := count.past(); why != "" {
			out = append(out, why)
		}
	}
	return out
}

// restsOnTheExcuse reports a walk that shows a finding once nothing is
// excused which the count, as it rules, does not show.
func (r triesRead) restsOnTheExcuse() bool {
	ruled := map[string]bool{}
	for _, why := range r.past() {
		ruled[why] = true
	}
	for _, why := range r.unexcused {
		if !ruled[why] {
			return true
		}
	}
	return false
}

// against reads the same tries and writes against another budget.
func (r triesRead) against(budget int) triesRead {
	out := triesRead{openings: append([]tryOpening(nil), r.openings...), counts: append([]retryCount(nil), r.counts...)}
	for i := range out.openings {
		out.openings[i].budget = budget
	}
	for i := range out.counts {
		out.counts[i].budget = budget
	}
	return out
}

// podSlot addresses a pod the way a scenario event does.
type podSlot struct {
	index   int32
	runner  string
	ordinal int32
}

// podSeen is what the watch remembers of a pod between two ticks.
type podSeen struct {
	uid k8stypes.UID
	// deleting says the pod was already being deleted.
	deleting bool
	// inUpdate says the row of the pod's Instance carried an update
	// operation, and update is that operation.
	inUpdate bool
	update   tryUpdate
}

// tryWatch counts the tries of one walk, tick by tick.
type tryWatch struct {
	timeline []replay.Tick
	budgets  []int
	records  map[tryKey]*tryRecord
	// last is every pod of the previous tick, and lastTick that tick.
	last     map[podSlot]podSeen
	lastTick int
	// ended maps each pod the walk itself ended to the update operation
	// the row of its Instance carried then.
	ended map[k8stypes.UID]tryUpdate
	// takesEvents says the watch reads the walk's own events. unexcused is
	// a second watch over the same ticks that reads none, kept to say what
	// the excuse is worth on the walk.
	takesEvents bool
	unexcused   *tryWatch
	read        triesRead
}

// newTryWatch reads the budget of every tick off the scenario.
func newTryWatch(scenario *replay.Scenario) *tryWatch {
	watch := newUnexcusedTryWatch(scenario)
	watch.takesEvents = true
	watch.unexcused = newUnexcusedTryWatch(scenario)
	return watch
}

// newUnexcusedTryWatch is a watch that reads no event of the walk: every
// pod set that arrives beside no living pod of the latest try opens a try.
func newUnexcusedTryWatch(scenario *replay.Scenario) *tryWatch {
	return &tryWatch{
		timeline: scenario.Timeline,
		budgets:  retryBudgets(scenario),
		records:  map[tryKey]*tryRecord{},
		last:     map[podSlot]podSeen{},
		ended:    map[k8stypes.UID]tryUpdate{},
	}
}

// result is what the watch has read off the walk.
func (w *tryWatch) result() triesRead {
	read := w.read
	if w.unexcused != nil {
		read.unexcused = w.unexcused.read.past()
	}
	return read
}

// retryBudgets is the retry budget in force at each tick's pass, in tick
// order: the scenario's own, moved by every edit of the retry schedule the
// timeline stages before that pass.
func retryBudgets(scenario *replay.Scenario) []int {
	budget := retryBudgetIn(scenario.Initial.Config.UpdateRetry)
	out := make([]int, 0, len(scenario.Timeline))
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			if event.ID != "config.changed" || event.Variant != "updateRetry" {
				continue
			}
			budget = retryBudgetUnset
			if event.Args.Config != nil {
				budget = retryBudgetIn(event.Args.Config.UpdateRetry)
			}
		}
		out = append(out, budget)
	}
	return out
}

func retryBudgetIn(retry *replay.RetrySpec) int {
	if retry == nil || retry.MaxAttempts < 1 {
		return retryBudgetUnset
	}
	return int(retry.MaxAttempts)
}

// tryPicture is one tick as the count reads it.
type tryPicture struct {
	// running maps an Instance to the hash of the version its row runs. A
	// row that records none maps to the empty string.
	running map[int32]string
	// updates maps an Instance to the update operation its row carries.
	updates map[int32]tryUpdate
	// claimedBy maps a spare index to the Instance whose row claims it for
	// a replacement gang.
	claimedBy map[int32]int32
	// pods are the pods built for each Instance, by version: its own, and
	// those of the spare index its row claims.
	pods map[int32]map[string][]*corev1.Pod
	// paused are the versions the retry schedule shows a hold for, and
	// held those it reads Held for. The empty string stands for a hold
	// that names no version.
	paused, held map[string]bool
}

func readTryPicture(view replay.TickView) tryPicture {
	picture := tryPicture{
		running:   map[int32]string{},
		updates:   map[int32]tryUpdate{},
		claimedBy: map[int32]int32{},
		pods:      map[int32]map[string][]*corev1.Pod{},
		paused:    map[string]bool{},
		held:      map[string]bool{},
	}
	for i := range view.Rows {
		row := &view.Rows[i]
		picture.running[row.Index] = versionHash(row.RunningRevision)
		op := row.Operation
		if op == nil || op.Type != types.InstanceOperationUpdate {
			continue
		}
		picture.updates[row.Index] = tryUpdate{id: op.ID, version: versionHash(op.TargetRevision)}
		if op.SurgeIndex != nil {
			picture.claimedBy[*op.SurgeIndex] = row.Index
		}
	}
	for index, pods := range view.Pods {
		instance := picture.instanceOf(index)
		for _, pod := range pods {
			version := pod.Labels[query.LabelRevisionHash]
			if version == "" || pod.UID == "" {
				continue
			}
			if picture.pods[instance] == nil {
				picture.pods[instance] = map[string][]*corev1.Pod{}
			}
			picture.pods[instance][version] = append(picture.pods[instance][version], pod)
		}
	}
	picture.readHolds(view)
	return picture
}

// instanceOf is the Instance that the pods under an index are built for:
// the Instance whose row claims the index as its spare, or the index's
// own.
func (p tryPicture) instanceOf(index int32) int32 {
	if source, claimed := p.claimedBy[index]; claimed {
		return source
	}
	return index
}

// carries reports an Instance whose row carries that update operation.
func (p tryPicture) carries(instance int32, update tryUpdate) bool {
	carried, ok := p.updates[instance]
	return ok && carried == update
}

// carriesAnother reports an Instance whose row carries an update operation
// other than that one.
func (p tryPicture) carriesAnother(instance int32, update tryUpdate) bool {
	carried, ok := p.updates[instance]
	return ok && carried != update
}

// readHolds reads what the retry schedule shows in the status.
func (p tryPicture) readHolds(view replay.TickView) {
	for _, block := range view.RetryBlocks {
		version := versionHash(block.TargetRevision)
		switch block.State {
		case types.RetryBlockHeld:
			p.paused[version], p.held[version] = true, true
		case types.RetryBlockBackoff:
			p.paused[version] = true
		}
	}
	for _, hold := range view.Holds {
		version := versionHash(hold.Target)
		switch hold.Gate {
		case types.RolloutHoldGateHeld:
			p.paused[version], p.held[version] = true, true
		case types.RolloutHoldGateRetryBlock:
			p.paused[version] = true
		}
	}
}

// versionHash is the hash a revision name ends on, the form a pod's label
// names its version by.
func versionHash(revision string) string {
	return query.RevisionFromName(revision).Hash()
}

// targets are the Instances with pods on a version their row does not
// run, in a fixed order. An Instance whose row records no version is not
// read.
func (p tryPicture) targets() []tryKey {
	var out []tryKey
	for instance, byVersion := range p.pods {
		running := p.running[instance]
		if running == "" {
			continue
		}
		for version := range byVersion {
			if version != running {
				out = append(out, tryKey{instance, version})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].instance != out[j].instance {
			return out[i].instance < out[j].instance
		}
		return out[i].version < out[j].version
	})
	return out
}

// observe reads one tick.
func (w *tryWatch) observe(view replay.TickView) {
	if w.unexcused != nil {
		w.unexcused.observe(view)
	}
	w.noteEnded(view.Tick)
	w.readCounts(view)
	picture := readTryPicture(view)
	for _, key := range picture.targets() {
		w.readPods(view.Tick, key, picture)
	}
	for key, record := range w.records {
		running, hasRow := picture.running[key.instance]
		if !hasRow || running == key.version {
			delete(w.records, key)
			continue
		}
		// The excuse ends with its try: a rebuild is owed only while the
		// row carries the update operation the try runs under.
		record.takeEnded(w.ended)
		if !picture.carries(key.instance, record.update) {
			record.owed = false
		}
		if view.Tick > record.openedAt {
			record.paused = record.paused || picture.paused[key.version] || picture.paused[""]
			record.held = record.held || picture.held[key.version] || picture.held[""]
		}
	}
	w.remember(view, picture)
}

// readCounts keeps every write of the tick that raised a retry record's
// count of failed tries.
func (w *tryWatch) readCounts(view replay.TickView) {
	for _, commit := range view.RetryCommits {
		after := commit.After
		if after == nil || (commit.Before != nil && after.AttemptsStarted <= commit.Before.AttemptsStarted) {
			continue
		}
		w.read.counts = append(w.read.counts, retryCount{
			tick: view.Tick, version: versionHash(commit.TargetRevision),
			count: int(after.AttemptsStarted), budget: w.budgetAt(view.Tick), state: after.State,
		})
	}
}

// readPods sets the pods an Instance has on one version beside its record.
// Pods the Instance has not had there join the latest try when a pod of
// it still stands. They are that try going on when the walk ended a pod
// of it and the row carries no other update operation since. Otherwise
// they open a try. Pods that arrive in the pass that drops the update
// operation still belong to it.
func (w *tryWatch) readPods(tick int, key tryKey, picture tryPicture) {
	record := w.records[key]
	if record == nil {
		record = &tryRecord{had: map[k8stypes.UID]bool{}, open: map[k8stypes.UID]bool{}}
		w.records[key] = record
	}
	var arrived []k8stypes.UID
	goesOn := false
	for _, pod := range picture.pods[key.instance][key.version] {
		if !record.had[pod.UID] {
			arrived = append(arrived, pod.UID)
			record.had[pod.UID] = true
		}
		if record.open[pod.UID] && pod.DeletionTimestamp == nil {
			goesOn = true
		}
	}
	record.takeEnded(w.ended)
	if len(arrived) == 0 {
		return
	}
	switch {
	case goesOn:
	case record.owed && !picture.carriesAnother(key.instance, record.update):
		w.read.excused = append(w.read.excused, tryExcused{tick: tick, key: key})
	default:
		w.open(tick, key, record, picture)
	}
	record.owed = false
	for _, uid := range arrived {
		record.open[uid] = true
	}
}

// open counts a new try. A hold the status shows on the tick the try
// opens stands between it and the try before. The try runs under the
// update operation the row carries toward the version on that tick.
func (w *tryWatch) open(tick int, key tryKey, record *tryRecord, picture tryPicture) {
	paused := record.paused || picture.paused[key.version] || picture.paused[""]
	held := record.held || picture.held[key.version] || picture.held[""]
	inARow := record.inARow + 1
	if held {
		inARow = 1
	}
	w.read.openings = append(w.read.openings, tryOpening{
		tick: tick, key: key, ordinal: record.tries + 1, inARow: inARow,
		budget: w.budgetAt(tick), previous: record.openedAt, paused: paused,
	})
	record.tries, record.inARow, record.openedAt = record.tries+1, inARow, tick
	record.paused, record.held = false, false
	record.open = map[k8stypes.UID]bool{}
	record.update, record.underUpdate = picture.updates[key.instance]
	if record.update.version != key.version {
		record.update, record.underUpdate = tryUpdate{}, false
	}
}

func (w *tryWatch) budgetAt(tick int) int {
	if tick < 1 || tick > len(w.budgets) {
		return retryBudgetUnset
	}
	return w.budgets[tick-1]
}

// podEndingEvents are the scenario events by which the walk itself ends a
// pod from outside: a delete nobody asked the engine for, a graceful
// delete, a kubelet that evicts or refuses the pod, a terminal phase, the
// node dying under the pod, and the pod replaced under a new UID. A
// container that crashes, waits on its image or fails its probes is not
// among them: that is the version failing, and the try after it counts.
var podEndingEvents = map[string]bool{
	"pod.deleted":           true,
	"pod.terminating":       true,
	"pod.evicted":           true,
	"pod.admissionRejected": true,
	"pod.refusalStatus":     true,
	"pod.phaseTerminal":     true,
	"pod.nodeLost":          true,
	"pod.uidRotated":        true,
}

// noteEnded marks the pods that the events since the last tick ended, each
// with the update operation the row of its Instance carried. An event on a
// pod that is already being deleted marks nothing: the pod goes whatever
// the event says. An event on a pod whose row carries no update operation
// marks nothing either: the engine has ended the try, so the pod belongs
// to none.
func (w *tryWatch) noteEnded(tick int) {
	if !w.takesEvents {
		return
	}
	for at := max(w.lastTick+1, 1); at <= tick && at <= len(w.timeline); at++ {
		for _, event := range w.timeline[at-1].Events {
			if !podEndingEvents[event.ID] || event.Args.Pod == nil {
				continue
			}
			ref := *event.Args.Pod
			seen, ok := w.last[podSlot{ref.Index, ref.RunnerName(), ref.Ordinal}]
			if !ok || seen.deleting || !seen.inUpdate {
				continue
			}
			w.ended[seen.uid] = seen.update
		}
	}
}

// remember keeps the tick's pods for the events of the next tick.
func (w *tryWatch) remember(view replay.TickView, picture tryPicture) {
	w.lastTick = view.Tick
	if !w.takesEvents {
		return
	}
	w.last = map[podSlot]podSeen{}
	for index, pods := range view.Pods {
		update, carried := picture.updates[picture.instanceOf(index)]
		for _, pod := range pods {
			runner := pod.Labels[query.LabelRunner]
			if runner == "" {
				runner = replay.DefaultRunner
			}
			ordinal, _ := strconv.ParseInt(pod.Labels[query.LabelPodOrdinal], 10, 32)
			w.last[podSlot{index, runner, int32(ordinal)}] = podSeen{
				uid: pod.UID, deleting: pod.DeletionTimestamp != nil,
				inUpdate: carried, update: update,
			}
		}
	}
}

// triesPastBudgetKinds are the kinds of step behind a listed try past the
// budget, by the key the list file names each with. In each the engine
// starts a try that no retry record stands before.
var triesPastBudgetKinds = map[string]string{
	// The row reads Failed and the engine charged the failure to no retry
	// record. Once the failed replacement is gone, the engine builds
	// another, and nothing bounds how often.
	"failure-charged-to-nothing": "a row that reads Failed, its failure charged to no retry record, gets a fresh replacement",
	// The engine moves the replacement off a node by itself. It counts the
	// move against its own budget of moves, and not against the retry
	// budget.
	"automatic-move": "the engine rebuilds the replacement on another node, a move it counts against its own budget of moves",
	// The operator asks for the same version a second time.
	"second-ask": "the operator asks for the same version again",
	// The operator edits the strategy while the rows read Failed, and the
	// engine starts over under the new strategy.
	"strategy-edit": "a strategy edit starts rows that read Failed again",
}

// triesPastBudgetFile lists the walks whose recording shows a try past the
// budget, one line per walk. A line names the walk, the key of its kind of
// step, the finding as the watch words it, and the reason the lane keeps
// the recording. In each walk the engine opens the try without a failure
// charged to the version, so no hold could stand before it. A line stands
// for its one finding and nothing else: the test fails on a listed walk
// that shows another finding beside it, and on one that shows none. The
// list is a file beside the test, so a walk joins or leaves it with no
// change to the code.
const triesPastBudgetFile = "tries-past-the-budget.tsv"

// triesPastBudgetColumns are the fields of a line of the list file.
var triesPastBudgetColumns = []string{"walk", "kind", "finding", "reason"}

// knownTries is one listed walk: the single finding its recording shows,
// as the watch words it, the kind of step behind it, and the reason the
// lane keeps the recording.
type knownTries struct {
	finding, kind, why string
}

// triesPastBudget is the list file as read, once per test binary.
var triesPastBudget struct {
	read  sync.Once
	walks map[string]knownTries
	err   error
}

// knownTriesPastBudget are the listed walks, by name.
func knownTriesPastBudget() (map[string]knownTries, error) {
	triesPastBudget.read.Do(func() {
		triesPastBudget.walks, triesPastBudget.err = readTriesPastBudget(triesPastBudgetFile)
	})
	return triesPastBudget.walks, triesPastBudget.err
}

// readTriesPastBudget parses a list file: comment lines, the column names,
// then one line of tab-separated fields per walk. It refuses a file with
// no column line, a line of another shape, a kind that is no key of
// triesPastBudgetKinds, and a walk listed twice.
func readTriesPastBudget(path string) (map[string]knownTries, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	walks := map[string]knownTries{}
	headed := false
	for n, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if !headed {
			if !slices.Equal(fields, triesPastBudgetColumns) {
				return nil, fmt.Errorf("%s:%d: the first line after the comment names the columns %s", path, n+1, strings.Join(triesPastBudgetColumns, ", "))
			}
			headed = true
			continue
		}
		known, err := knownTriesOf(fields)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n+1, err)
		}
		if _, twice := walks[fields[0]]; twice {
			return nil, fmt.Errorf("%s:%d: %s is listed twice", path, n+1, fields[0])
		}
		walks[fields[0]] = known
	}
	if !headed {
		return nil, fmt.Errorf("%s: no line names the columns %s", path, strings.Join(triesPastBudgetColumns, ", "))
	}
	return walks, nil
}

// knownTriesOf reads the fields of one line of the list file.
func knownTriesOf(fields []string) (knownTries, error) {
	if len(fields) != len(triesPastBudgetColumns) {
		return knownTries{}, fmt.Errorf("%d fields, want %d (%s)", len(fields), len(triesPastBudgetColumns), strings.Join(triesPastBudgetColumns, ", "))
	}
	for i, field := range fields {
		if strings.TrimSpace(field) == "" {
			return knownTries{}, fmt.Errorf("the line names no %s", triesPastBudgetColumns[i])
		}
	}
	kind, known := triesPastBudgetKinds[fields[1]]
	if !known {
		return knownTries{}, fmt.Errorf("%q is no key of triesPastBudgetKinds", fields[1])
	}
	return knownTries{finding: fields[2], kind: kind, why: fields[3]}, nil
}

// hold holds a listed walk to its line: the listed finding and no other.
func (k knownTries) hold(t *testing.T, past []string) {
	t.Helper()
	shown, others := false, 0
	for _, why := range past {
		if why == k.finding {
			shown = true
			continue
		}
		others++
		t.Error(why)
	}
	switch {
	case shown && others == 0:
		t.Logf("kept with its listed try past the budget: %s. %s", k.kind, k.why)
	case shown:
		t.Errorf("the walk is listed with one try past its budget, and its recording shows %d more finding(s) beside the listed one", others)
	case others == 0:
		t.Errorf("the walk is listed with a try past its budget, and its recording shows none: take its line out of %s. The line says: %s", triesPastBudgetFile, k.finding)
	default:
		t.Errorf("the walk is listed with one try past its budget, and its recording shows %d finding(s), none of them the listed one: "+
			"rewrite its line in %s or take it out. The line says: %s", others, triesPastBudgetFile, k.finding)
	}
}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "Q attempt-churn", Probe: "TestNoWalkTriesAnInstancePastItsRetryBudget", By: "triesRead.past",
		Counts: "counts the pod sets built for an Instance on a version its row does not run, on every tick, against updateRetry.maxAttempts " +
			"and the holds the status shows; a rebuild after the walk itself ends a pod of the try, under the same update operation, is the same try.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: triesHeldWalks, Named: triesNamedWalks, Refuses: triesRefuseOneRebuiltTick,
	})
}

// triesHeldWalks are the walks the count holds the reading on: every walk
// of the lane but the listed ones, whose recordings show a try past the
// budget. A list file that does not read leaves the declaration with no
// walk, and TestNoWalkTriesAnInstancePastItsRetryBudget fails on the file.
func triesHeldWalks() []string {
	listed, err := knownTriesPastBudget()
	if err != nil {
		return nil
	}
	var out []string
	for _, tc := range corpus.scenarios {
		if _, named := listed[tc.name]; !named {
			out = append(out, tc.name)
		}
	}
	return out
}

// triesNamedWalks are the listed walks.
func triesNamedWalks() []string {
	listed, err := knownTriesPastBudget()
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(listed))
	for name := range listed {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// TestNoWalkTriesAnInstancePastItsRetryBudget reads every walk of the
// lane on every tick. No Instance gets a try toward one version past the
// walk's retry budget without a hold of the retry schedule since the try
// before, none gets more tries in a row than the budget without a Held
// one, and no retry record counts to the budget without reading Held.
func TestNoWalkTriesAnInstancePastItsRetryBudget(t *testing.T) {
	listed, err := knownTriesPastBudget()
	if err != nil {
		t.Fatal(err)
	}
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		if r.tries.restsOnTheExcuse() {
			t.Logf("the count takes %d rebuild(s) on this walk as a try going on; with nothing excused it would say: %s",
				len(r.tries.excused), strings.Join(r.tries.unexcused, " | "))
		}
		past := r.tries.past()
		if known, named := listed[tc.name]; named {
			known.hold(t, past)
			return
		}
		for _, why := range past {
			t.Error(why)
		}
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	sum := triesSummary{listed: len(listed)}
	names := map[string]bool{}
	replays := observedCorpus(t)
	for i, tc := range loadScenarios(t) {
		names[tc.name] = true
		if replays[i].err == nil {
			sum.add(tc.name, replays[i].tries)
		}
	}
	for name := range listed {
		if !names[name] {
			t.Errorf("%s is listed in %s with a try past its budget and is no walk of this lane", name, triesPastBudgetFile)
		}
	}
	t.Log(sum)
	switch {
	case sum.atBudget == 0:
		t.Fatalf("no walk takes an Instance to a retry budget of more than one try, so the count of tries in a row reads nothing (%d walks take a retry record there)", sum.heldAtBudget)
	case sum.heldAtBudget == 0:
		t.Fatalf("no walk takes a retry record to a retry budget of more than one try, so the rule that such a record reads Held reads nothing (%d walks take an Instance there)", sum.atBudget)
	}
}

// triesSummary is what the count read over the corpus.
type triesSummary struct {
	walks, withTries, tries int
	// atBudget counts the walks that take an Instance to its budget in a
	// row, and heldAtBudget those whose retry record counts to it, where
	// the budget is more than one try.
	atBudget, heldAtBudget int
	most                   int
	mostWalk               string
	// excused counts the pod sets the count took as a try going on after
	// the walk ended a pod, and excusedWalks the walks with one.
	// restOnTheExcuse counts the walks that show a try past the budget
	// once nothing is excused.
	excused, excusedWalks, restOnTheExcuse int
	// listed counts the walks the list file names.
	listed int
}

func (s *triesSummary) add(walk string, read triesRead) {
	s.walks++
	if len(read.openings) > 0 {
		s.withTries++
	}
	reached, counted := false, false
	for _, opening := range read.openings {
		s.tries++
		if opening.ordinal > s.most {
			s.most, s.mostWalk = opening.ordinal, walk
		}
		reached = reached || (opening.budget > 1 && opening.inARow == opening.budget)
	}
	for _, count := range read.counts {
		counted = counted || (count.budget > 1 && count.count >= count.budget)
	}
	if reached {
		s.atBudget++
	}
	if counted {
		s.heldAtBudget++
	}
	s.excused += len(read.excused)
	if len(read.excused) > 0 {
		s.excusedWalks++
	}
	if read.restsOnTheExcuse() {
		s.restOnTheExcuse++
	}
}

func (s triesSummary) String() string {
	return fmt.Sprintf("tries against the retry budget: %d walks read, %d with a try, %d tries; %d walks take an Instance to a budget of more than one try "+
		"and %d take a retry record there; the most tries for one Instance and version is %d (%s); "+
		"the count takes %d rebuilds on %d walks as a try going on, each after the walk itself ended a pod of the try, "+
		"and %d walks would show a try past the budget without that; %d walks are listed with a try past the budget",
		s.walks, s.withTries, s.tries, s.atBudget, s.heldAtBudget, s.most, s.mostWalk,
		s.excused, s.excusedWalks, s.restOnTheExcuse, s.listed)
}
