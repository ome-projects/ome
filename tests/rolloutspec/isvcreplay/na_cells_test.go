package isvcreplay_test

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/ome/tests/rolloutspec"
)

// naCellsFileName is the record of the n/a cells the goldens reach: one
// machine-prefixed key per line. A reach the file lacks fails, and so
// does a line no golden reaches any more.
const naCellsFileName = "na-cells.tsv"

// naCellsRewrite names the command that rewrites the record from this run.
const naCellsRewrite = "go test ./tests/rolloutspec/isvcreplay/ -run '^TestNotApplicableCellsAgainstTheGoldens$' -update-na-cells"

var updateNACells = flag.Bool("update-na-cells", false, "rewrite "+naCellsFileName+" from this run")

// naCellsHeader says what the record holds. The test writes it back on
// every update, so the file always carries its meaning with it.
const naCellsHeader = `# The n/a cells of the before window the service goldens reach: a state
# and an event the table says cannot meet, shown meeting by some golden
# tick. One machine-prefixed key per line, in sorted order. The gate that
# reads this file is TestNotApplicableCellsAgainstTheGoldens beside it.
#
# Each line pairs an event with the state the reader found. The recording
# shows what the controller read and which changes it saved. A stale read
# can give the controller an older state than the published one.
#
`

// naReach is one n/a cell of one machine that some golden tick reaches,
// with what the pass did to the unit and where it first showed.
type naReach struct {
	key       string
	reason    string
	ticks     int
	lastTick  int
	scenarios []string
	first     string
	after     string
}

// naKeys holds the combinations a recording can reach before a pass.
// A failed status write happens during the pass. When the table allows it
// at the write, the recording cannot count it before the pass as well.
type naKeys struct {
	cells map[string]*rolloutspec.Cell
}

func loadNAKeys(t *testing.T, name string) *naKeys {
	t.Helper()
	machine, err := rolloutspec.Load(name)
	if err != nil {
		t.Fatalf("load %s machine: %v", name, err)
	}
	grid, err := machine.Expand()
	if err != nil {
		t.Fatalf("expand %s machine: %v", name, err)
	}
	atWrite := map[string]bool{}
	for _, gc := range grid.Cells {
		if gc.Event == "api.flushFailed" && gc.Window != rolloutspec.WindowBefore && gc.Cell.Outcome != rolloutspec.OutcomeNA {
			atWrite[naKeyOf(gc)] = true
		}
	}
	out := &naKeys{cells: map[string]*rolloutspec.Cell{}}
	for _, gc := range grid.Cells {
		if gc.Cell.Outcome != rolloutspec.OutcomeNA || gc.Window != rolloutspec.WindowBefore {
			continue
		}
		if atWrite[naKeyOf(gc)] {
			continue
		}
		out.cells[naKeyOf(gc)] = gc.Cell
	}
	return out
}

func TestGroupRollbackCanLandBeforeThePass(t *testing.T) {
	group := loadNAKeys(t, machineCoordination)
	for _, phase := range []string{"Waiting", "Shifting", "ScalingDown", "Staged"} {
		if group.cells[phase+"/member.rollback[settled]"] == nil {
			t.Errorf("the reader skipped a settled rollback before the pass while the group reported %s", phase)
		}
	}
	run := loadNAKeys(t, machineRun)
	if run.cells["NoRun/api.flushFailed[afterOpen]"] != nil {
		t.Error("the write that opens a run fails during the pass")
	}
}

func naKeyOf(gc rolloutspec.GridCell) string {
	key := gc.State + "/" + gc.Event
	if gc.Variant != "" {
		key += "[" + gc.Variant + "]"
	}
	return key
}

// Each staged or produced event is checked against its unit's recorded state.
// The first matching tick shows the state published after that pass.
func TestNotApplicableCellsAgainstTheGoldens(t *testing.T) {
	keys := map[string]*naKeys{}
	for _, name := range machines {
		keys[name] = loadNAKeys(t, name)
	}
	reached := serviceNAReaches(t, keys)
	for _, r := range reached {
		t.Logf("n/a reached: %s | %d ticks in %d scenarios | first %s | published after that pass: %s | table reason: %s | scenarios: %s",
			r.key, r.ticks, len(r.scenarios), r.first, r.after, r.reason, strings.Join(r.scenarios, " "))
	}
	recorded, err := readNACells(naCellsFileName)
	if err != nil {
		t.Fatalf("Read %s before updating its entries: %v", naCellsFileName, err)
	}
	now := map[string]bool{}
	for _, r := range reached {
		now[r.key] = true
		if !recorded[r.key] {
			t.Errorf("%s appears in %d ticks across %d recordings (first %s). Check that recording and its table entry before adding it to %s.",
				r.key, r.ticks, len(r.scenarios), r.first, naCellsFileName)
		}
	}
	if *updateNACells {
		if !t.Failed() {
			writeNACells(t, reached)
		}
		return
	}
	for _, key := range sortedKeys(recorded) {
		if now[key] {
			continue
		}
		machine, rest, ok := strings.Cut(key, "/")
		if !ok || keys[machine] == nil {
			t.Errorf("%s: %s names no machine of this lane; remove its line", naCellsFileName, key)
			continue
		}
		if _, na := keys[machine].cells[rest]; !na {
			t.Errorf("%s: %s is no longer an n/a cell of the before window; remove its line", naCellsFileName, key)
			continue
		}
		t.Errorf("No recording reaches %s in %s. Remove the entry with %s.", key, naCellsFileName, naCellsRewrite)
	}
}

// serviceNAReaches walks every golden tick with the reader the credit
// gate uses and lists the n/a cells the ticks reach.
func serviceNAReaches(t *testing.T, keys map[string]*naKeys) []*naReach {
	t.Helper()
	traces := serviceTraces(t)
	if want := len(loadScenarios(t)); len(traces) != want {
		t.Fatalf("Read %d of %d service recordings. Run the test without a walk filter and check any failed recording.", len(traces), want)
	}
	names := make([]string, 0, len(traces))
	for name := range traces {
		names = append(names, name)
	}
	sort.Strings(names)
	reached := map[string]*naReach{}
	for _, name := range names {
		tr := traces[name]
		for _, tk := range tr.ticks {
			naTick(reached, keys, tr.name, tk)
		}
	}
	out := make([]*naReach, 0, len(reached))
	for _, r := range reached {
		r.scenarios = uniqueSorted(r.scenarios)
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	for _, name := range machines {
		n := 0
		for _, r := range out {
			if strings.HasPrefix(r.key, name+"/") {
				n++
			}
		}
		t.Logf("%s: %d n/a before-window keys read, %d reached by some golden tick", name, len(keys[name].cells), n)
	}
	return out
}

// naTick records the n/a cells one tick's staged and produced events
// reach on every machine.
func naTick(reached map[string]*naReach, keys map[string]*naKeys, scenario string, tk *serviceTick) {
	if !tk.hadView {
		return
	}
	for _, e := range tk.events {
		if !e.staged && !e.produced {
			continue
		}
		for _, machine := range machines {
			for _, unit := range naUnits(tk, machine, e) {
				for _, st := range naStates(tk, machine, unit, e) {
					naEvent(reached, keys[machine], machine, scenario, tk, unit, st, e)
				}
			}
		}
	}
}

// naUnits lists the units of a machine an event lands on: the ones the
// event is about. A staged event that names a member lands on its
// member's units; a unit's own move lands on that unit; a service-wide
// event lands on every unit. A run event the pass produced lands on a
// canary unit or a group only when the tick carries one: with several,
// which one the run meant is a guess. A group with no entry is no unit.
func naUnits(tk *serviceTick, machine string, e tickEvent) []string {
	switch machine {
	case machineRun:
		return []string{""}
	case machineRevision:
		return naRevisionUnits(tk, e)
	case machineCoordination:
		return naCoordinationUnits(tk, e)
	case machineCanary:
		return naCanaryUnits(tk, e)
	}
	return nil
}

// naRevisionUnits lists the revision records an event lands on: the named
// member's record, the records of a canary's members, or all records for
// a service-wide event.
func naRevisionUnits(tk *serviceTick, e tickEvent) []string {
	if e.staged && e.component != "" {
		if _, ok := tk.before.revisions[e.component]; ok {
			return []string{e.component}
		}
		return nil
	}
	if e.produced && e.unit != "" {
		return sortedStrings(tk.after.members[e.unit])
	}
	if e.produced && tk.foundRevisions != nil {
		return sortedKeys(tk.foundRevisions)
	}
	return sortedKeys(tk.before.revisions)
}

// naCoordinationUnits lists the groups an event lands on: the named
// member's groups, the groups holding the members of a unit whose move
// the pass produced, or every group for a service-wide event. A group
// with no entry is no unit. A run event the pass produced lands only
// when the tick carries one group.
func naCoordinationUnits(tk *serviceTick, e tickEvent) []string {
	groups := []string{}
	for key, st := range tk.before.groups {
		if st == coordUnobserved {
			continue
		}
		groups = append(groups, key)
	}
	switch {
	case e.staged && e.component != "":
		return groupsWith(groups, tk.before.groupMembers, e.component)
	case e.produced && e.unit != "":
		return groupsWithMembers(groups, tk, e.unit)
	case e.produced:
		if len(groups) == 1 {
			return groups
		}
		return nil
	default:
		return sortedStrings(groups)
	}
}

// naCanaryUnits lists the canary units an event lands on: the named
// member's units, the unit whose move the pass produced, or every unit
// for a service-wide event. A run event the pass produced lands only when
// the tick carries one unit.
func naCanaryUnits(tk *serviceTick, e tickEvent) []string {
	switch {
	case e.staged && e.component != "":
		var out []string
		for unit, members := range tk.before.members {
			if containsString(members, e.component) {
				out = append(out, unit)
			}
		}
		sort.Strings(out)
		return out
	case e.produced && e.unit != "":
		if _, ok := tk.before.canaries[e.unit]; ok {
			return []string{e.unit}
		}
		return nil
	case e.produced:
		if len(tk.before.canaries) == 1 {
			return sortedKeys(tk.before.canaries)
		}
		return nil
	default:
		return sortedKeys(tk.before.canaries)
	}
}

func TestCoordinationEventUsesTheRecordedGroup(t *testing.T) {
	tc := scenarioNamed(t, "sequential-decoder-then-engine-two-two-no-wait")
	r := observeScenario(tc)
	if r.err != nil {
		t.Fatal(r.err)
	}
	for _, tick := range r.units.ticks {
		for _, event := range tick.events {
			if !event.staged || event.component != "engine" || event.id != "member.oldPodsGone" {
				continue
			}
			groups := naCoordinationUnits(tick, event)
			if len(groups) != 1 || groups[0] != "0" {
				t.Fatalf("tick %d sent the engine event to groups %v. Both members belong to group 0.", tick.tick, groups)
			}
			return
		}
	}
	t.Fatal("the recording must remove an old engine pod")
}

func TestCanaryMoveChecksItsOwnRevisionRecords(t *testing.T) {
	tick := &serviceTick{
		before: serviceSnapshot{revisions: map[string]string{"engine": revisionSettled, "router": revisionEmpty}},
		after:  serviceSnapshot{members: map[string][]string{"engine": {"engine"}}},
	}
	units := naRevisionUnits(tick, tickEvent{id: "canary.armed", produced: true, unit: "engine"})
	if len(units) != 1 || units[0] != "engine" {
		t.Fatalf("the engine canary started. Its revision event reached %v.", units)
	}
}

func groupsWithMembers(groups []string, tk *serviceTick, unit string) []string {
	var out []string
	for _, g := range groups {
		for _, c := range tk.before.members[unit] {
			if containsString(tk.before.groupMembers[g], c) {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

func groupsWith(groups []string, members map[string][]string, component string) []string {
	var out []string
	for _, g := range groups {
		if containsString(members[g], component) {
			out = append(out, g)
		}
	}
	sort.Strings(out)
	return out
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func uniqueSorted(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func variantSuffix(e tickEvent) string {
	if e.variant == "" {
		return ""
	}
	return "[" + e.variant + "]"
}

// naStates lists the states a unit is in when the event lands, as the
// credit reader lands it, except a canary event the pass produced, which
// lands on the run as the pass left it.
func naStates(tk *serviceTick, machine, unit string, e tickEvent) []string {
	if machine == machineRun && e.produced && e.unit != "" {
		return []string{tk.after.run}
	}
	return tk.unitStatesFor(machine, unit, e)
}

// naEvent records the n/a cells an event landing on a unit in a state
// reaches. A variant-qualified cell needs the variant read exactly; a
// variant-less cell is reached by any landing of the event the scenario
// staged or the pass produced.
func naEvent(reached map[string]*naReach, keys *naKeys, machine, scenario string, tk *serviceTick, unit, state string, e tickEvent) {
	plain := state + "/" + e.id
	if cell, ok := keys.cells[plain]; ok {
		addNAReach(reached, machine, plain, cell.Reason, scenario, tk, unit, e)
	}
	if e.anyVariant || e.variant == "" {
		return
	}
	qualified := plain + "[" + e.variant + "]"
	if cell, ok := keys.cells[qualified]; ok {
		addNAReach(reached, machine, qualified, cell.Reason, scenario, tk, unit, e)
	}
}

func addNAReach(reached map[string]*naReach, machine, key, reason, scenario string, tk *serviceTick, unit string, e tickEvent) {
	id := machine + "/" + key
	r := reached[id]
	if r == nil {
		after := strings.Join(unitStates(tk.after, machine, unit), ",")
		if after == "" {
			after = "no entry"
		}
		via := "staged"
		if e.produced {
			via = "produced"
		}
		r = &naReach{key: id, reason: reason,
			first: fmt.Sprintf("%s tick %d unit %q %s %s%s", scenario, tk.tick, unit, via, e.id, variantSuffix(e))}
		r.after = after
		reached[id] = r
	}
	if len(r.scenarios) == 0 || r.scenarios[len(r.scenarios)-1] != scenario {
		r.scenarios = append(r.scenarios, scenario)
	} else if r.lastTick == tk.tick {
		return
	}
	r.lastTick = tk.tick
	r.ticks++
}

func TestRepeatedMemberEventsCountOncePerTick(t *testing.T) {
	tc := scenarioNamed(t, "gen-node-faults-fifteen-at-rest-decoder-first")
	r := observeScenario(tc)
	if r.err != nil {
		t.Fatal(r.err)
	}
	keys := loadNAKeys(t, machineCoordination)
	reached := map[string]*naReach{}
	for _, tick := range r.units.ticks {
		if tick.tick != 3 {
			continue
		}
		for _, event := range tick.events {
			if event.staged && event.id == "member.recovered" {
				naEvent(reached, keys, machineCoordination, tc.name, tick, "0", tick.before.groups["0"], event)
			}
		}
	}
	match := reached["coordination/Idle/member.recovered"]
	if match == nil || match.ticks != 1 {
		t.Fatalf("six member events occurred on one tick, got %+v", match)
	}
}

// readNACells reads the record of reached cells: the machine-prefixed
// keys, one per line, past the header.
func readNACells(path string) (map[string]bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		key := strings.TrimSpace(fields[0])
		out[key] = true
	}
	return out, nil
}

// writeNACells rewrites the record from this run, in sorted order.
func writeNACells(t *testing.T, reached []*naReach) {
	t.Helper()
	var b strings.Builder
	b.WriteString(naCellsHeader)
	for _, r := range reached {
		b.WriteString(r.key + "\n")
	}
	if err := os.WriteFile(naCellsFileName, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write %s: %v", naCellsFileName, err)
	}
	for _, name := range machines {
		n := 0
		for _, r := range reached {
			if strings.HasPrefix(r.key, name+"/") {
				n++
			}
		}
		t.Logf("%s: recorded %d reached cells", name, n)
	}
}

func TestFirstCanaryEventOnlyReachesItsMember(t *testing.T) {
	tc := scenarioNamed(t, "plan-reread-with-the-router-sitting-out-keeps-the-engine-step")
	sc := *tc.scenario
	// Start with the engine edit while both canaries have their initial membership.
	sc.Timeline = sc.Timeline[1:2]
	tc.scenario = &sc
	tick := newServiceTraceReader(tc).finish().ticks[0]
	if len(tick.events) != 1 || tick.events[0].id != "spec.revision" {
		t.Fatalf("the first input must change the engine revision, got %v", tick.events)
	}
	units := naCanaryUnits(tick, tick.events[0])
	if len(units) != 1 || units[0] != "engine" {
		t.Fatalf("the engine revision changed before the first pass. Its event reached %v.", units)
	}
}
