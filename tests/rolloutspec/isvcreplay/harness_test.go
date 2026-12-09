package isvcreplay_test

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

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// machines are the behavior tables the InferenceService pass drives in one
// tick, and the only ones a scenario here may cite.
var machines = []string{"run", "coordination", "canary", "revision"}

var update = flag.Bool("update", false, "rewrite the golden traces from this run")

// loaded is one scenario file, parsed against the tables.
type loaded struct {
	name     string
	path     string
	golden   string
	scenario *replay.Scenario
}

// corpus is what every gate of the lane shares: the four tables'
// vocabulary and the scenarios, parsed once per test binary, and one
// replay of each scenario with every reader of the lane on, made the first
// time a gate asks for it. A parsed scenario is never written to and an
// observed replay is only read, so sharing them changes no result and
// spares each gate a parse and a replay of the whole corpus.
var corpus struct {
	parse     sync.Once
	vocab     replay.Vocabulary
	scenarios []loaded
	parseErr  error

	replay  sync.Once
	replays []*observedReplay
}

// vocabularyOf is the check the scenario loader applies, built once with
// the scenarios.
func vocabularyOf(t *testing.T) replay.Vocabulary {
	t.Helper()
	loadScenarios(t)
	return corpus.vocab
}

// vocabulary projects the four machines' events and expanded grids into
// the check the scenario loader applies. An event's variants are the union
// of what the machines declaring it declare; a cell id carries its
// machine's prefix.
func vocabulary() (replay.Vocabulary, error) {
	vocab := replay.Vocabulary{Events: map[string][]string{}, Cells: map[string]struct{}{}}
	for _, name := range machines {
		machine, err := rolloutspec.Load(name)
		if err != nil {
			return replay.Vocabulary{}, fmt.Errorf("load %s machine: %w", name, err)
		}
		grid, err := machine.Expand()
		if err != nil {
			return replay.Vocabulary{}, fmt.Errorf("expand %s machine: %w", name, err)
		}
		for _, event := range machine.Events {
			declared := vocab.Events[event.ID]
			for _, variant := range event.Variants {
				if !containsString(declared, variant) {
					declared = append(declared, variant)
				}
			}
			if declared == nil {
				declared = []string{}
			}
			vocab.Events[event.ID] = declared
		}
		for _, cell := range grid.Cells {
			vocab.Cells[machine.Machine+"/"+cell.Key()] = struct{}{}
		}
	}
	return vocab, nil
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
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
		corpus.vocab, corpus.parseErr = vocabulary()
		if corpus.parseErr == nil {
			corpus.scenarios, corpus.parseErr = parseScenarios(corpus.vocab)
		}
	})
	if corpus.parseErr != nil {
		t.Fatal(corpus.parseErr)
	}
	return corpus.scenarios
}

// scenarioNamed returns the corpus scenario called name.
func scenarioNamed(t *testing.T, name string) loaded {
	t.Helper()
	for _, candidate := range loadScenarios(t) {
		if candidate.name == name {
			return candidate
		}
	}
	t.Fatalf("scenario %s is not in the corpus", name)
	return loaded{}
}

func parseScenarios(vocab replay.Vocabulary) ([]loaded, error) {
	paths, err := filepath.Glob(filepath.Join("scenarios", "*.yaml"))
	if err != nil {
		return nil, fmt.Errorf("glob scenarios: %w", err)
	}
	if len(paths) == 0 {
		return nil, errors.New("no scenarios found; the replay lane proves nothing without them")
	}
	sort.Strings(paths)
	out := make([]loaded, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		scenario, err := replay.Parse(data, vocab)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		base := strings.TrimSuffix(filepath.Base(path), ".yaml")
		if base != scenario.Scenario {
			return nil, fmt.Errorf("%s: declares scenario %q; the file name is the scenario name", path, scenario.Scenario)
		}
		out = append(out, loaded{
			name:     base,
			path:     path,
			golden:   filepath.Join("golden", base+".trace"),
			scenario: scenario,
		})
	}
	return out, nil
}

// observedReplay is one scenario replayed once with every reader of the
// lane on and its trace held to the golden, which proves the readers
// change nothing the pass writes: the units and events of every tick as
// the coverage gate reads them, the findings of the invariant gate in tick
// order, and the number of ticks observed. err is the driver's failure, a
// missing golden or a trace that left its golden; nothing else is read
// then.
type observedReplay struct {
	ticks      int
	units      *serviceTrace
	invariants []invariantFinding
	// revision lists the publications whose current revision left the
	// engine's rule, one line each, in tick order.
	revision      []string
	recreateSteps []string
	// traffic reads the walk at five-second samples. publication checks the pods behind each service write.
	traffic     trafficRead
	publication trafficRead
	reference   referenceRead
	// losses is what the watch of the lost Instances read.
	losses memberLossRead
	// runs is what the watch of the closed runs read.
	runs closedRunRead
	err  error
}

// observeScenario replays one scenario with every reader on: the table
// reader of the coverage gate, the per-tick invariants, the closed-run
// watch, the three ratio readings the current-revision watch, the
// watch of the traffic table, the watch of the ratio groups' reference and
// the watch of the closed runs.
//
// Two watches read closed runs. replay.ClosedRunWatch feeds the invariant
// gate, which lets a finding pass by its class. rolloutspec.ClosedRunWatch
// is the one that holds reading R, for
// TestNoWalkOpensAClosedRunAgain.
func observeScenario(tc loaded) *observedReplay {
	r := &observedReplay{}
	units := newServiceTraceReader(tc)
	closedRuns := &replay.ClosedRunWatch{}
	ratio := newRatioWatch(tc.scenario)
	revision := newCurrentRevisionWatch()
	traffic, publication := &trafficWatch{}, &publishedTrafficWatch{}
	reference := &referenceWatch{}
	losses := newMemberLossWatch(tc.scenario)
	runs := &rolloutspec.ClosedRunWatch{}
	observe := func(view replay.TickView) {
		r.ticks++
		serviceListsOf(r, tc).observe(view)
		units.observe(view)
		traffic.observe(view)
		publication.observe(view)
		reference.observe(view)
		losses.observe(view)
		runs.Observe(closedRunTick(view))
		r.revision = append(r.revision, revision.observe(view)...)
		r.recreateSteps = append(r.recreateSteps, recreateStepFindings(view)...)
		findings := append(replay.CheckInvariants(view), closedRuns.Observe(view)...)
		findings = append(findings, batchOrderFindings(tc, view)...)
		findings = append(findings, ratio.Observe(view)...)
		findings = append(findings, twoSidesFindings(tc, view)...)
		for _, f := range findings {
			r.invariants = append(r.invariants, invariantFinding{scenario: tc.name, tick: view.Tick, Finding: f})
		}
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
	// The watches of the lost Instances and of the closed runs report
	// what they read however the replay ended: their counts read a walk
	// that stopped or left its golden.
	r.losses = losses.read
	r.runs = closedRunReadOf(runs)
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
	r.units = units.finish()
	r.traffic, r.publication, r.reference = traffic.read, publication.read, reference.read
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

// replayedCorpus is observedCorpus for a reader with no test handle, such
// as a declaration that lists its walks. It replays the scenarios a test
// has parsed, and returns nothing while none has.
func replayedCorpus(logf func(format string, args ...any)) []*observedReplay {
	scenarios := corpus.scenarios
	if len(scenarios) == 0 {
		return nil
	}
	corpus.replay.Do(func() {
		start := time.Now()
		replays := make([]*observedReplay, len(scenarios))
		rolloutspec.EachInParallel(len(scenarios), func(i int) {
			replays[i] = observeScenario(scenarios[i])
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

func runScenario(t *testing.T, s *replay.Scenario) string {
	t.Helper()
	trace, err := replay.Run(context.Background(), s, replay.Options{})
	if err != nil {
		t.Fatalf("%s: run: %v\npartial trace:\n%s", s.Scenario, err, trace)
	}
	return trace
}

// parallelRow lets one row of a probe's table run while the table's other
// rows run. A row replays its scenario on a driver, fake apiserver and
// clock of its own, and it keeps what it reads in its own variables. The
// parsed corpus, the row tables and the recorded files are read by every
// row and written by none. A row that writes something another row can
// reach must not call it. Under -update a row writes its recorded file,
// so the rows run one at a time.
func parallelRow(t *testing.T) {
	t.Helper()
	if !*update {
		t.Parallel()
	}
}

// walkTick is one tick as the prefill/decode walk probes read it: the
// reference-shape tick, the run's id, each side's target and the drain gate's
// answers.
type walkTick struct {
	referenceShapeTick
	runID  string
	target map[v1beta1.ComponentType]string
	drains []drainAnswer
}

// walkCounts tallies what a walk's record shows: starts the gate admitted,
// ticks a side with pods left to move was held, old pods the drain gate
// released beside their replacement and old pods it kept.
type walkCounts struct {
	admitted, held, released, kept int
}

// describeWalkDrains asks the production drain gate, under the walk's
// rules, about the old pod of every Instance of either side that serves
// two pods on two revisions, and renders the answers.
func describeWalkDrains(t *testing.T, view replay.TickView, shape referenceShape, rules coordination.GroupDefaults) (string, []drainAnswer) {
	t.Helper()
	var b strings.Builder
	var drains []drainAnswer
	reads := referenceShapeReader(t, view, shape)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if view.Replicas[c] == nil {
			continue
		}
		drains = append(drains, askDrainGates(t, &b, view, reads, c, rules)...)
	}
	return b.String(), drains
}

// assertWalkStaged holds one walk's record to the five readings the walk
// probes share: every start the stand-in staged was admitted by the gate
// on the previous tick; a side with pods left to move that staged nothing
// was held; under a protocol change every old pod left beside its serving
// replacement only once the drain gate released it; both sides end on the
// new version with the run closed and the group Idle; and the picture
// between batches stays within the tolerance or is named on the row.
func assertWalkStaged(t *testing.T, name string, shape referenceShape, protocol bool, ticks []walkTick) {
	t.Helper()
	w := budgetEditWalk{name: name, shape: shape}
	var counts walkCounts
	var driftTicks []string
	for i := 1; i < len(ticks); i++ {
		prev, pt := ticks[i-1], ticks[i]
		if picture, off := driftBetweenBatches(w, pt.referenceShapeTick); off {
			driftTicks = append(driftTicks, picture)
		}
		// A tick that moves the run's targets closes the run and opens the
		// next one a pass later; the answers on those passes belong to the
		// run that closed, so neither is read.
		if prev.runID != pt.runID {
			continue
		}
		// A pause holds every fresh start whatever the gate answers; the
		// probe asks the gate alone, so a Paused tick is read for neither
		// an admitted start nor a hold.
		if prev.phase == v1beta1.CoordinationPhasePaused {
			continue
		}
		for _, c := range shape.order {
			if prev.target[c] == pt.target[c] {
				readSideStarts(t, prev, pt, c, &counts)
			}
		}
		if protocol {
			readDrains(t, prev, pt, &counts)
		}
	}
	assertWalkEnd(t, w, ticks[len(ticks)-1].referenceShapeTick)
	assertDriftNamed(t, name, shape, driftTicks)
	if counts.admitted == 0 || counts.held == 0 {
		t.Errorf("%s: the scenario drives no admitted start or no hold (admitted %d, held %d)", name, counts.admitted, counts.held)
	}
	t.Logf("%s: starts admitted %d, sides held %d, old pods released %d, kept %d", name, counts.admitted, counts.held, counts.released, counts.kept)
}

// A smaller requested replica count can retire unstarted Instances on this pass.
// A missing row still needs a start when the requested count stays the same.
func leftToStart(prev, pt referenceShapeTick, c v1beta1.ComponentType) int32 {
	var candidates, missing int32
	for index, row := range prev.rows[c] {
		if row.promoted || row.toward {
			continue
		}
		candidates++
		if _, ok := pt.rows[c][index]; !ok {
			missing++
		}
	}
	next, reported := pt.desired[c]
	if !reported {
		return candidates
	}
	removed := max(0, prev.desired[c]-next)
	return candidates - min(missing, removed)
}

func TestMissingRowsAfterScale(t *testing.T) {
	side := v1beta1.EngineComponent
	prev := referenceShapeTick{
		desired: map[v1beta1.ComponentType]int32{side: 3},
		rows:    map[v1beta1.ComponentType]map[int32]rowFacts{side: {1: {}, 5: {}, 9: {promoted: true}}},
	}
	if got := leftToStart(prev, referenceShapeTick{}, side); got != 2 {
		t.Fatalf("without a reported count, %d Instances still need a start, want 2", got)
	}
	for _, tc := range []struct {
		name          string
		desired, left int32
	}{
		{"same count", 3, 2},
		{"one removed", 2, 1},
		{"two removed", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := referenceShapeTick{
				desired: map[v1beta1.ComponentType]int32{side: tc.desired},
				rows:    map[v1beta1.ComponentType]map[int32]rowFacts{side: {9: {promoted: true}}},
			}
			if got := leftToStart(prev, next, side); got != tc.left {
				t.Errorf("with %d Instances requested, %d still need a start, want %d", tc.desired, got, tc.left)
			}
		})
	}
}

// readSideStarts holds the starts one side stages on pt to the answers the
// gate gave on prev: every staged start admitted, and a side with pods left
// to move that stages nothing held, not admitted.
func readSideStarts(t *testing.T, prev, pt walkTick, c v1beta1.ComponentType, counts *walkCounts) {
	t.Helper()
	starts := startsOn(prev.referenceShapeTick, pt.referenceShapeTick, c)
	if starts > 0 && !prev.runOpen {
		t.Errorf("tick %d: %s started %d Instance(s) before the run was open", pt.tick, c, starts)
		return
	}
	for k := int32(0); k < starts; k++ {
		a, ok := prev.answer(c, k)
		if !ok {
			t.Errorf("tick %d: %s stages %d start(s) but the record of tick %d has no answer with %d already taken", pt.tick, c, starts, prev.tick, k)
			continue
		}
		if !a.allowed {
			t.Errorf("tick %d: the next tick stages a start of %s (%d already taken) that the gate held under %s: %s", prev.tick, c, k, a.gate, a.reason)
		}
		counts.admitted++
	}
	if starts == 0 && prev.runOpen && leftToStart(prev.referenceShapeTick, pt.referenceShapeTick, c) > 0 {
		if a, ok := prev.answer(c, 0); ok && a.allowed {
			t.Errorf("tick %d: the gate admits a start of %s that the next tick does not stage; the walk is short of what the engine does", prev.tick, c)
		}
		counts.held++
	}
}

// readDrains holds every old pod that leaves on pt beside a serving
// replacement to a drain the gate allowed on prev.
func readDrains(t *testing.T, prev, pt walkTick, counts *walkCounts) {
	t.Helper()
	for _, d := range prev.drains {
		after, ok := pt.rows[d.component][d.instance]
		gone := ok && after.promoted
		if gone && !d.allowed {
			t.Errorf("tick %d: the next tick takes the old pod of %s Instance %d out, which the drain gate held under %s: %s", prev.tick, d.component, d.instance, d.gate, d.reason)
		}
		if gone {
			counts.released++
		} else {
			counts.kept++
		}
	}
}

// assertDriftNamed holds the between-batch pictures to the walk's row: a
// picture outside the tolerance needs the row to name the drift, and a row
// naming one needs the record to show it.
func assertDriftNamed(t *testing.T, name string, shape referenceShape, driftTicks []string) {
	t.Helper()
	for _, finding := range driftNamedFindings(name, shape, driftTicks) {
		t.Error(finding)
	}
}

// driftNamedFindings is assertDriftNamed's reading, returned as the
// sentences the check fails with.
func driftNamedFindings(name string, shape referenceShape, driftTicks []string) []string {
	var findings []string
	if len(driftTicks) > 0 && shape.knownDrift == "" {
		findings = append(findings, fmt.Sprintf("%s: between batches version 2 left the tolerance of %d points and the walk names no drift:\n  %s", name, shape.tolerance, strings.Join(driftTicks, "\n  ")))
	}
	if len(driftTicks) == 0 && shape.knownDrift != "" {
		findings = append(findings, fmt.Sprintf("%s: the walk names a drift that the record no longer shows: %s", name, shape.knownDrift))
	}
	return findings
}
