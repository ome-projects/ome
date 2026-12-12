package replay_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// machineName is the behavior table the replay scenarios are written
// against.
const machineName = "instance"

var update = flag.Bool("update", false, "rewrite the golden traces from this run")

// loaded is one scenario file, parsed against the table.
type loaded struct {
	name     string
	path     string
	golden   string
	scenario *replay.Scenario
}

// corpus is what every gate of the lane shares: the scenarios, parsed
// once, and one replay of each with every reader of the lane on, made the
// first time a gate asks for it. A parsed scenario is never written to
// and an observed replay is only read, so sharing them changes no result
// and spares each gate a parse and a replay of the whole corpus.
var corpus struct {
	parse     sync.Once
	machine   *rolloutspec.Machine
	scenarios []loaded
	parseErr  error

	replay  sync.Once
	replays []*observedReplay
}

// vocabularyOf projects the machine's events, transitions and expanded
// grid into the check the scenario loader applies. Going through the
// repository's own loader is what keeps a scenario and the table from
// drifting: an event, variant, arrow or cell the table does not declare
// cannot appear in a scenario.
func vocabularyOf(t *testing.T) replay.Vocabulary {
	t.Helper()
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		t.Fatalf("load %s machine: %v", machineName, err)
	}
	vocab, err := vocabulary(machine)
	if err != nil {
		t.Fatal(err)
	}
	return vocab
}

func vocabulary(machine *rolloutspec.Machine) (replay.Vocabulary, error) {
	grid, err := machine.Expand()
	if err != nil {
		return replay.Vocabulary{}, fmt.Errorf("expand %s machine: %w", machineName, err)
	}
	vocab := replay.Vocabulary{
		Events: make(map[string][]string, len(machine.Events)),
		Arrows: make(map[string]struct{}, len(machine.Transitions)),
		Cells:  make(map[string]struct{}, len(grid.Cells)),
	}
	for _, event := range machine.Events {
		vocab.Events[event.ID] = event.Variants
	}
	for _, transition := range machine.Transitions {
		vocab.Arrows[transition.ID] = struct{}{}
	}
	for _, cell := range grid.Cells {
		vocab.Cells[machine.Machine+"/"+cell.Key()] = struct{}{}
	}
	return vocab, nil
}

// scenarioShard is the part of the corpus this run replays: the whole
// corpus, or the part a lock job names in the environment.
func scenarioShard(t *testing.T) rolloutspec.ScenarioShard {
	t.Helper()
	shard, err := rolloutspec.ScenarioShardFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return shard
}

// loadScenarios parses every scenario file, in name order, once per test
// binary.
func loadScenarios(t *testing.T) []loaded {
	t.Helper()
	corpus.parse.Do(func() {
		corpus.machine, corpus.scenarios, corpus.parseErr = parseScenarios()
	})
	if corpus.parseErr != nil {
		t.Fatal(corpus.parseErr)
	}
	return corpus.scenarios
}

func parseScenarios() (*rolloutspec.Machine, []loaded, error) {
	machine, err := rolloutspec.Load(machineName)
	if err != nil {
		return nil, nil, fmt.Errorf("load %s machine: %w", machineName, err)
	}
	vocab, err := vocabulary(machine)
	if err != nil {
		return nil, nil, err
	}
	paths, err := filepath.Glob(filepath.Join("scenarios", "*.yaml"))
	if err != nil {
		return nil, nil, fmt.Errorf("glob scenarios: %w", err)
	}
	if len(paths) == 0 {
		return nil, nil, errors.New("no scenarios found; the replay lane proves nothing without them")
	}
	sort.Strings(paths)
	out := make([]loaded, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, nil, fmt.Errorf("read %s: %w", path, err)
		}
		scenario, err := replay.Parse(data, vocab)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
		base := strings.TrimSuffix(filepath.Base(path), ".yaml")
		if base != scenario.Scenario {
			return nil, nil, fmt.Errorf("%s: declares scenario %q; the file name is the scenario name", path, scenario.Scenario)
		}
		out = append(out, loaded{
			name:     base,
			path:     path,
			golden:   filepath.Join("golden", base+".trace"),
			scenario: scenario,
		})
	}
	return machine, out, nil
}

// observedReplay is one scenario replayed once with every reader of the
// lane on and its trace held to the golden, which proves the readers
// change nothing the engine writes: what each tick did to the rows as
// the gates that read the goldens' rows read it, the walk the arrows gate
// reads, the findings of the invariant and reading observers in tick
// order, the tries the retry-budget watch counted, what the watches of the
// still roll, the serving count, the waiting steps, the pods under their labels,
// the Ready rows, the roll that says done, the lost Instances and the closed
// runs read, and the number of ticks observed. err is the driver's failure,
// a missing golden or a trace that left its golden; of the readers only the
// watches of the lost Instances and of the closed runs are read then.
type observedReplay struct {
	ticks      int
	record     *scenarioLedger
	walk       walk
	invariants []invariantFinding
	hasMinimum bool // At least one observed tick requires a serving pod.
	readings   []readingFinding
	tries      triesRead
	still      stillRead
	serving    servingCountRead
	steps      stepsRead
	labels     labelRead
	rotation   rotationRead
	done       doneRead
	losses     lossRead
	runs       closedRunRead
	audit      recoveryReading
	affinity   recoveryReading
	err        error
}

// observeScenario replays one scenario with every reader on.
func observeScenario(tc loaded, ts tableStates, am arrowMatcher) *observedReplay {
	r := &observedReplay{}
	ticks := newTickReader(tc, ts, am)
	moves := newWalkReader(tc, ts)
	tries := newTryWatch(tc.scenario)
	still := newStillRollWatch(tc.scenario)
	serving := newServingCountWatch(tc.scenario)
	steps := newStepWatch(tc.scenario)
	labels, rotation, done := newLabelWatch(), &rotationWatch{}, &doneWatch{}
	losses := newLossWatch(tc.scenario)
	runs := standInForWalk(tc.scenario)
	observe := func(view replay.TickView) {
		r.ticks++
		r.audit.observeAudit(view)
		r.affinity.observeAffinity(view)
		r.hasMinimum = r.hasMinimum || tickRequiresServingPods(view.Spec)
		serviceListsOf(r, tc).observe(view)
		ticks.observe(view)
		moves.observe(view)
		tries.observe(view)
		still.observe(view)
		serving.observe(view)
		steps.observe(view)
		labels.observe(view)
		rotation.observe(view)
		done.observe(view)
		losses.observe(view)
		runs.observe(view)
		for _, f := range replay.CheckInvariants(view) {
			r.invariants = append(r.invariants, invariantFinding{scenario: tc.name, tick: view.Tick, Finding: f})
		}
		for _, f := range replay.CompareReadings(view) {
			r.readings = append(r.readings, readingFinding{scenario: tc.name, tick: view.Tick, ReadingFinding: f})
		}
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe, ReadAudit: true})
	// The watches of the lost Instances and of the closed runs report
	// what they read however the replay ended: their counts read a walk
	// that stopped or left its golden.
	r.losses = losses.read
	r.runs = runs.read()
	if err != nil {
		r.err = fmt.Errorf("%s: run with the observer on: %w\npartial trace:\n%s", tc.name, err, trace)
		return r
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		r.err = fmt.Errorf("%s: read golden: %w", tc.name, err)
		return r
	}
	if trace != string(want) {
		r.err = fmt.Errorf("the observer changed the trace of %s\n--- want ---\n%s--- got ---\n%s", tc.name, want, trace)
		return r
	}
	r.record = ticks.finish(trace)
	r.walk = moves.finish(trace)
	r.tries = tries.result()
	r.still = still.read
	r.serving = serving.read
	r.steps = steps.read
	r.labels, r.rotation, r.done = labels.read, rotation.read, done.read
	return r
}

// observedCorpus replays every scenario once with every reader on and
// returns the replays in scenario order. The replays run in parallel, one
// scenario per worker: every replay builds its own driver, fake apiserver
// and clock from a parsed scenario no run writes to, so one scenario's
// run never sees another's state. Made the first time a gate asks and
// read by every gate after it.
func observedCorpus(t *testing.T) []*observedReplay {
	t.Helper()
	loadScenarios(t)
	return replayedCorpus(t.Logf)
}

// replayedCorpus is observedCorpus for a caller with no test to fail, such
// as a declaration of the lane's held readings, which lists its walks from
// what the replays read. The caller has loaded the scenarios: before that
// there is nothing to replay. logf gets the one line the first replay of
// the corpus writes.
func replayedCorpus(logf func(format string, args ...any)) []*observedReplay {
	if corpus.machine == nil {
		return nil
	}
	corpus.replay.Do(func() {
		scenarios := corpus.scenarios
		start := time.Now()
		ts := newTableStates(corpus.machine)
		am := newArrowMatcher(corpus.machine, ts)
		replays := make([]*observedReplay, len(scenarios))
		rolloutspec.EachInParallel(len(scenarios), func(i int) {
			replays[i] = observeScenario(scenarios[i], ts, am)
		})
		corpus.replays = replays
		logf("replayed %d scenarios with every reader on in %s on %d workers",
			len(scenarios), time.Since(start).Round(time.Second), runtime.GOMAXPROCS(0))
	})
	return corpus.replays
}

// eachObservedReplay runs one subtest per scenario, in name order, and
// hands each its observed replay. A scenario whose trace left its golden
// fails its subtest and is handed to nothing.
func eachObservedReplay(t *testing.T, read func(t *testing.T, tc loaded, r *observedReplay)) {
	t.Helper()
	scenarios := loadScenarios(t)
	replays := observedCorpus(t)
	for i, tc := range scenarios {
		r := replays[i]
		t.Run(tc.name, func(t *testing.T) {
			if r.err != nil {
				t.Fatal(r.err)
			}
			read(t, tc, r)
		})
	}
}

// corpusRecords is what each tick of every scenario did to the rows, in
// scenario order; the first scenario whose trace left its golden fails
// the test.
func corpusRecords(t *testing.T) []*scenarioLedger {
	t.Helper()
	replays := observedCorpus(t)
	out := make([]*scenarioLedger, 0, len(replays))
	for _, r := range replays {
		if r.err != nil {
			t.Fatal(r.err)
		}
		out = append(out, r.record)
	}
	return out
}

func runScenario(t *testing.T, s *replay.Scenario) string {
	t.Helper()
	trace, err := replay.Run(context.Background(), s, replay.Options{})
	if err != nil {
		t.Fatalf("%s: run: %v\npartial trace:\n%s", s.Scenario, err, trace)
	}
	return trace
}
