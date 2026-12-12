package isvcreplay_test

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

var updateHeldReadings = flag.Bool(rolloutspec.HeldReadingsUpdateFlag, false,
	"rewrite "+rolloutspec.HeldReadingsFileName+" from the declarations beside the probes")

// heldReading is one probe's statement that it holds a reading on
// some of its walks: the assertion counts the picture the reading forbids
// from the walk's pods and rows, and fails on it. rolloutspec.HeldReading
// states the contract.
type heldReading = rolloutspec.HeldReading[*testing.T]

// heldReadings are the lane's declarations, made from init beside each
// probe.
var heldReadings = rolloutspec.HeldReadings[*testing.T]{Lane: "isvcreplay"}

// declaredHeld are the same declarations in the order they were made.
// TestHeldReadingsFile reads them here: it takes out of each the walks
// whose line a two-sides reading writes, and holds the rest to the
// lane's file.
var declaredHeld []heldReading

func declareHeld(h heldReading) {
	heldReadings.Declare(h)
	declaredHeld = append(declaredHeld, h)
}

// The readings this lane's probes declare, as rolloutspec.Readings
// spells them.
const (
	readingPairableCapacity = "L pairable-capacity"
	readingRatioLockstep    = "N ratio-lockstep"
	readingVersionRatio     = "P version-ratio"
	readingStrandedPartner  = "T stranded-partner"
)

// Each declaration must reject its control and have its rows in the file.
// Each walk has at most one row for each of the two-sided readings.
func TestHeldReadingsFile(t *testing.T) {
	loadScenarios(t)
	held := rolloutspec.HeldReadings[*testing.T]{Lane: heldReadings.Lane}
	for _, h := range declaredHeld {
		rest, none := leftToOtherProbes(h)
		if none != "" {
			t.Logf("%s declares %q by %s under the limit %s, and %s: the declaration writes no line", h.Probe, h.Reading, h.By, h.Limit, none)
			continue
		}
		held.Declare(rest)
	}
	problems := held.Hold(t, ".", *updateHeldReadings)
	for _, problem := range append(problems, walksWithTwoLines(rolloutspec.HeldReadingsFileName)...) {
		t.Error(problem)
	}
}

// walksWithTwoLines lists the walks to which the lane's file gives more
// than one line for one of the readings N, P and T, one sentence each. No
// other reading is read here: a walk may have a line per probe for it.
func walksWithTwoLines(file string) []string {
	data, err := os.ReadFile(file)
	if err != nil {
		return []string{err.Error()}
	}
	lines, err := rolloutspec.ParseHeldReadings(data)
	if err != nil {
		return []string{err.Error()}
	}
	seen := map[[2]string]rolloutspec.HeldReadingLine{}
	var out []string
	for _, line := range lines {
		if _, read := twoSidesReadings[line.Reading]; !read {
			continue
		}
		pair := [2]string{line.Walk, line.Reading}
		first, twice := seen[pair]
		if !twice {
			seen[pair] = line
			continue
		}
		out = append(out, fmt.Sprintf("%s has two lines for %q on %s: %s by %s (%s) and %s by %s (%s). A walk has one line for each of the readings N, P and T",
			file, line.Reading, line.Walk, first.Counted, first.Probe, first.By, line.Counted, line.Probe, line.By))
	}
	return out
}

// controlWalks is how many of its walks a control tries before it reports
// that the assertion accepts the broken picture. A walk on which the
// reading never applies proves nothing either way, so a control moves on
// to the next one.
const controlWalks = 3

// refusedOnAWalk runs a control on the first walks in turn and returns the
// first findings an assertion makes.
func refusedOnAWalk(walks []string, try func(walk string) []string) []string {
	for i, walk := range walks {
		if i == controlWalks {
			break
		}
		if findings := try(walk); len(findings) > 0 {
			return findings
		}
	}
	return nil
}

// observeWalk replays one walk for a control and hands every tick's view
// to observe.
func observeWalk(t *testing.T, name string, observe func(view replay.TickView)) {
	t.Helper()
	tc := scenarioNamed(t, name)
	if trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run %s for a control: %v\npartial trace:\n%s", name, err, trace)
	}
}

// withoutPods is a tick's view with every pod of one Component gone: the
// picture of a side that serves nothing.
func withoutPods(view replay.TickView, c v1beta1.ComponentType) replay.TickView {
	pods := maps.Clone(view.Pods)
	delete(pods, c)
	view.Pods = pods
	return view
}

// withEveryRowMoved is a tick's view in which every row of one Component
// reads as running the Component's update revision: the picture of a side
// that moved all its Instances at once while the other side is where the
// walk has it.
func withEveryRowMoved(view replay.TickView, c v1beta1.ComponentType) replay.TickView {
	ir := view.Replicas[c]
	if ir == nil || ir.Status.UpdateRevision == "" {
		return view
	}
	moved := ir.DeepCopy()
	for i := range moved.Status.InstanceStatuses {
		moved.Status.InstanceStatuses[i].RunningRevision = moved.Status.UpdateRevision
	}
	replicas := maps.Clone(view.Replicas)
	replicas[c] = moved
	view.Replicas = replicas
	return view
}

// corpusScenario is the parsed scenario of a walk, nil when the lane has
// none of that name. The corpus is parsed by the test that asks.
func corpusScenario(name string) *replay.Scenario {
	for _, tc := range corpus.scenarios {
		if tc.name == name {
			return tc.scenario
		}
	}
	return nil
}

// boundsEveryMember reports a row that states a serving minimum for every
// Component the walk's service runs with Instances. A member the row
// leaves out can fall to nothing without a failure, so the row holds no
// serving minimum for the walk. So can a member bounded at zero, unless
// the walk's own group lets the whole side go at once: then the walk
// promises no minimum for that side, and zero is the whole of it.
func boundsEveryMember(walk string, bounds map[v1beta1.ComponentType]memberBudget) bool {
	scenario := corpusScenario(walk)
	if scenario == nil {
		return false
	}
	for name, member := range scenario.Initial.Service.Components {
		if member.Replicas <= 0 {
			continue
		}
		c := v1beta1.ComponentType(name)
		bound, bounded := bounds[c]
		if !bounded || (bound.minimum <= 0 && !groupLetsTheWholeSideGo(scenario, c, member.Replicas)) {
			return false
		}
	}
	return true
}

// groupLetsTheWholeSideGo reports a walk whose rollout group lists the
// Component with a drain budget of its whole count, as the engine resolves
// the group's budget.
func groupLetsTheWholeSideGo(scenario *replay.Scenario, c v1beta1.ComponentType, replicas int32) bool {
	spec := &v1beta1.RolloutSpec{Groups: scenario.Initial.Service.Groups}
	for _, group := range coordination.ResolveGroups(spec, coordination.GroupDefaults{}) {
		if slices.Contains(group.Components, c) && coordination.MaxUnavailableBudget(group.Pacing, replicas) >= replicas {
			return true
		}
	}
	return false
}

// changesPairingProtocol reports a walk that names two pairing protocols:
// in the service's own setting, on its images' revisions or on a push. On
// such a walk an old pod pairs only with an old pod, so a serving pod can
// stand without a partner.
func changesPairingProtocol(s *replay.Scenario) bool {
	named := map[string]bool{}
	if p := s.Initial.Service.PairingProtocol; p != nil && *p != "" {
		named[*p] = true
	}
	for _, protocol := range s.Initial.Service.RevisionProtocols {
		if protocol != "" {
			named[protocol] = true
		}
	}
	for _, tick := range s.Timeline {
		for _, event := range tick.Events {
			if event.Args.Protocol != "" {
				named[event.Args.Protocol] = true
			}
		}
	}
	return len(named) > 1
}

// driftRow is one row of a walk table as the between-batch reading sees
// it: the walk, and the drift its row names, empty for none.
type driftRow struct {
	walk       string
	knownDrift string
}

// declareCountedBetweenBatches declares what a walk probe holds when it
// reads version 2's picture on the ticks between two batches and fails
// unless the row names the drift. That picture is the one readings N and P
// forbid. Both readings apply on every tick and this count reads only the
// ticks between two batches, so its lines prove neither reading. A row that
// names a drift, or whose gate record keeps findings of the reading, is
// listed as named and not held.
func declareCountedBetweenBatches(probe string, rows func() []driftRow) {
	for _, reading := range []string{readingRatioLockstep, readingVersionRatio} {
		letter := reading[:1]
		declareHeld(heldReading{
			Reading: reading, Probe: probe, By: "assertDriftNamed",
			Counts:  "counts version 2's Instances of both sides on the ticks between two batches, against the group's tolerance of the fleet's ratio.",
			Counted: rolloutspec.CountedBetweenBatches, Limit: rolloutspec.HeldForAnyCase,
			Walks:   func() []string { return driftRowsWhere(rows(), letter, false) },
			Named:   func() []string { return driftRowsWhere(rows(), letter, true) },
			Refuses: betweenBatchesRefusesADriftNoRowNames,
		})
	}
}

// driftRowsWhere lists the rows' walks by whether the walk shows the
// reading broken and names it: its row names a drift between batches, or
// its gate record keeps a finding of the reading's letter.
func driftRowsWhere(rows []driftRow, letter string, named bool) []string {
	var out []string
	for _, row := range rows {
		if (row.knownDrift != "" || recordKeeps(row.walk, letter)) == named {
			out = append(out, row.walk)
		}
	}
	return out
}

// betweenBatchesRefusesADriftNoRowNames hands the between-batch reading
// one tick with the run open and nothing in flight, on which version 2
// runs 6 of 12 prefill Instances and none of 8 decode, 50 points apart at
// a tolerance of 20, under a row that names no drift.
func betweenBatchesRefusesADriftNoRowNames(*testing.T) []string {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	rows := func(count, promoted int32) map[int32]rowFacts {
		out := map[int32]rowFacts{}
		for i := int32(0); i < count; i++ {
			out[i] = rowFacts{promoted: i < promoted, serving: true}
		}
		return out
	}
	pt := referenceShapeTick{
		tick: 1, runOpen: true,
		desired: map[v1beta1.ComponentType]int32{eng: 12, dec: 8},
		rows:    map[v1beta1.ComponentType]map[int32]rowFacts{eng: rows(12, 6), dec: rows(8, 0)},
		settled: map[v1beta1.ComponentType]bool{},
	}
	walk := budgetEditWalk{name: "a walk whose row names no drift", shape: referenceShape{tolerance: 20}}
	picture, off := driftBetweenBatches(walk, pt)
	if !off {
		return nil
	}
	return driftNamedFindings(walk.name, walk.shape, []string{picture})
}

// recordKeeps reports whether a walk's gate record keeps a finding of the
// ratio watch for the reading's letter: a line "tick=<n> ratio <letter>/".
func recordKeeps(walk, letter string) bool {
	file, err := os.Open(filepath.Join("golden", walk+".gates"))
	if err != nil {
		return false
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		if _, rest, ok := strings.Cut(scanner.Text(), " ratio "); ok && strings.HasPrefix(rest, letter+"/") {
			return true
		}
	}
	return false
}
