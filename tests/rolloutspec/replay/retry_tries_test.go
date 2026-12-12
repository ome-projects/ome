package replay_test

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// retryTryReading names a scenario whose replay is read for its tries: how
// often one Instance starts toward one revision. The budget is the
// scenario's updateRetry.maxAttempts. Once that many tries have failed the
// retry record reads Held, and nothing more starts toward that revision
// until another one is pushed. most is the highest count the walk shows
// for one slot and one revision, so a recording that gains or loses a try
// no longer matches its row.
type retryTryReading struct {
	scenario string
	most     int
}

// retryTryReadings are the scenarios read for their tries; a family's rows
// file appends its scenarios from init.
var retryTryReadings []retryTryReading

// retryTryKey is one slot and the revision it starts toward. A slot is an
// Instance's index: the row's index for an operation, the index in the
// pod's name for a pod. A gang surge builds its replacement in a spare
// slot, which has a row of its own. The revision is named by its hash.
type retryTryKey struct {
	slot     int
	revision string
}

// retryTries counts the tries of one trace two ways. A row opens a try
// when it writes an update operation it did not carry before. A pod opens
// a try when it is created on a revision its slot's row does not run while
// no earlier pod of that slot and revision stands; a pod created beside
// one that stands joins its try. A pod built on the revision its row runs
// is a repair and no try.
type retryTries struct {
	operations map[retryTryKey]int
	podSets    map[retryTryKey]int
}

var (
	retryTryRowWrite  = regexp.MustCompile(`^tick=\d+ row=(\d+) write .*?runningRevision=(\S+)`)
	retryTryOperation = regexp.MustCompile(` op=op#(\d+)\{type=Update step=\S+ target=([^\s}]+)`)
	retryTryPodCreate = regexp.MustCompile(`^tick=\d+ pod create name=(\S+-(\d+)-[a-z]+-\d+) revision=(\S+)`)
	retryTryPodGone   = regexp.MustCompile(`^tick=\d+ (?:pod delete name=|apply pod\.deleted\S* pod=)(\S+)`)
)

// retryTryCounter reads a trace line by line and keeps what the two counts
// need between lines.
type retryTryCounter struct {
	tries    retryTries
	running  map[int]string         // slot to the hash of the revision its row runs
	opened   map[string]bool        // operation ids already counted
	standing map[string]retryTryKey // pod name to the try the pod belongs to
}

// countRetryTries reads every line of a trace, so every tick of the walk.
func countRetryTries(trace string) retryTries {
	c := &retryTryCounter{
		tries:    retryTries{operations: map[retryTryKey]int{}, podSets: map[retryTryKey]int{}},
		running:  map[int]string{},
		opened:   map[string]bool{},
		standing: map[string]retryTryKey{},
	}
	for _, line := range strings.Split(trace, "\n") {
		c.read(line)
	}
	return c.tries
}

func (c *retryTryCounter) read(line string) {
	if m := retryTryRowWrite.FindStringSubmatch(line); m != nil {
		slot, _ := strconv.Atoi(m[1])
		c.running[slot] = revisionHash(m[2])
		if op := retryTryOperation.FindStringSubmatch(line); op != nil && !c.opened[op[1]] {
			c.opened[op[1]] = true
			c.tries.operations[retryTryKey{slot, revisionHash(op[2])}]++
		}
		return
	}
	if m := retryTryPodCreate.FindStringSubmatch(line); m != nil {
		slot, _ := strconv.Atoi(m[2])
		c.podCreated(m[1], retryTryKey{slot, m[3]})
		return
	}
	if m := retryTryPodGone.FindStringSubmatch(line); m != nil {
		delete(c.standing, m[1])
	}
}

func (c *retryTryCounter) podCreated(name string, key retryTryKey) {
	if c.running[key.slot] == key.revision {
		return
	}
	joins := false
	for _, other := range c.standing {
		joins = joins || other == key
	}
	if !joins {
		c.tries.podSets[key]++
	}
	c.standing[name] = key
}

// revisionHash is the hash a revision name ends on, the form a pod line
// names its revision by.
func revisionHash(revision string) string {
	return revision[strings.LastIndex(revision, "-")+1:]
}

// most is the highest count either reading shows for one slot and revision.
func (r retryTries) most() int {
	highest := 0
	for _, counts := range []map[retryTryKey]int{r.operations, r.podSets} {
		for _, n := range counts {
			highest = max(highest, n)
		}
	}
	return highest
}

// over lists each slot and revision whose count passes the budget.
func (r retryTries) over(budget int) []string {
	var out []string
	for how, counts := range map[string]map[retryTryKey]int{"update operations": r.operations, "pod sets": r.podSets} {
		for key, n := range counts {
			if n > budget {
				out = append(out, fmt.Sprintf("slot %d starts %d times toward revision %s, counted in %s, against a budget of %d", key.slot, n, key.revision, how, budget))
			}
		}
	}
	sort.Strings(out)
	return out
}

// recordedRetryWalk replays the named scenario and holds its trace to its
// golden, so the tries are counted on the recording itself.
func recordedRetryWalk(t *testing.T, name string) (*replay.Scenario, string) {
	t.Helper()
	for _, tc := range loadScenarios(t) {
		if tc.name != name {
			continue
		}
		trace := runScenario(t, tc.scenario)
		golden, err := os.ReadFile(tc.golden)
		if err != nil {
			t.Fatalf("read golden: %v", err)
		}
		if trace != string(golden) {
			t.Fatalf("the trace of %s is not its golden; record it before counting its tries", name)
		}
		return tc.scenario, trace
	}
	t.Fatalf("scenario %s is not in the corpus", name)
	return nil, ""
}

// retryBudgetOf is the scenario's updateRetry.maxAttempts. The reading
// takes one budget for the whole walk, the one the walk starts with.
func retryBudgetOf(t *testing.T, retry *replay.RetrySpec, name string) int {
	t.Helper()
	if retry == nil || retry.MaxAttempts < 1 {
		t.Fatalf("scenario %s declares no updateRetry.maxAttempts, so its tries have no budget", name)
	}
	return int(retry.MaxAttempts)
}

// TestWalksOpenNoTryPastTheRetryBudget counts the tries of each listed
// walk on every tick. No slot starts toward one revision more often than
// the walk's updateRetry.maxAttempts, and the highest count is the one the
// row states.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of retryTryReadings, dealt out by position. Every run builds the list in
// the same order, so the n parts together replay every row once.
func TestWalksOpenNoTryPastTheRetryBudget(t *testing.T) {
	shard := scenarioShard(t)
	listed := map[string]bool{}
	for i, reading := range retryTryReadings {
		// Every part reads the whole list for a repeated name, which costs no replay.
		if listed[reading.scenario] {
			t.Fatalf("scenario %s is read twice", reading.scenario)
		}
		listed[reading.scenario] = true
		if !shard.Owns(i) {
			continue
		}
		t.Run(reading.scenario, func(t *testing.T) {
			scenario, trace := recordedRetryWalk(t, reading.scenario)
			tries := countRetryTries(trace)
			if len(tries.operations) == 0 || len(tries.podSets) == 0 {
				t.Fatalf("the trace shows %d update operations and %d pod sets, so one count reads nothing", len(tries.operations), len(tries.podSets))
			}
			for _, miss := range tries.over(retryBudgetOf(t, scenario.Initial.Config.UpdateRetry, reading.scenario)) {
				t.Error(miss)
			}
			if got := tries.most(); got != reading.most {
				t.Errorf("the walk starts one slot at most %d times toward one revision, and its row says %d", got, reading.most)
			}
		})
	}
}

// TestALoweredRetryBudgetFailsTheTryCount is the control of the reading.
// It takes the first listed walk that tries more than twice, as recorded,
// and reads it against a copy of its retry budget lowered to 2. Both
// counts must then name a slot that starts a third time.
func TestALoweredRetryBudgetFailsTheTryCount(t *testing.T) {
	for _, reading := range retryTryReadings {
		if reading.most <= 2 {
			continue
		}
		scenario, trace := recordedRetryWalk(t, reading.scenario)
		if scenario.Initial.Config.UpdateRetry == nil {
			t.Fatalf("scenario %s declares no updateRetry", reading.scenario)
		}
		lowered := *scenario.Initial.Config.UpdateRetry
		lowered.MaxAttempts = 2
		misses := strings.Join(countRetryTries(trace).over(retryBudgetOf(t, &lowered, reading.scenario)), "\n")
		for _, how := range []string{"update operations", "pod sets"} {
			if !strings.Contains(misses, "counted in "+how) {
				t.Errorf("%d tries against a budget of 2 pass the count of %s:\n%s", reading.most, how, misses)
			}
		}
		return
	}
	t.Fatal("no listed walk tries more than twice, so the control has nothing to read")
}
