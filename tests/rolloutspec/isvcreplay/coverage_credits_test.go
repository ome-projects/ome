package isvcreplay_test

import (
	"flag"
	"fmt"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

var updateCredits = flag.Bool("update-credits", false, "rewrite the golden classes of the coverage-credits record for the four service tables from this run")

// TestCoverageCreditsReachTheGoldens holds every replay credit of the four
// tables to the golden it names: some tick of that scenario must show a
// unit in the row's state as the row's event lands, the units read as
// table_states_test.go reads them. A row whose event is produced inside
// the pass with no signal the reader derives is held to the state alone
// and reported under its own class. The credits no golden backs are held
// to the record file: one the record does not list fails, and so does a
// listed one that a golden backs again. That the scenario exists and
// cites the row is the table package's test.
func TestCoverageCreditsReachTheGoldens(t *testing.T) {
	root, err := rolloutspec.FindRepoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	known, err := rolloutspec.LoadKnownCredits(root)
	if err != nil {
		t.Fatalf("%v", err)
	}
	traces := serviceTraces(t)
	for _, name := range machines {
		machine, err := rolloutspec.Load(name)
		if err != nil {
			t.Fatalf("load %s machine: %v", name, err)
		}
		found := machineCreditFindings(t, machine, traces)
		for _, class := range rolloutspec.GoldenCreditClasses {
			if *updateCredits {
				known.Replace(name, class, found)
				continue
			}
			for _, msg := range known.Breaches(name, class, found) {
				t.Error(msg)
			}
		}
	}
	if *updateCredits {
		if err := rolloutspec.SaveKnownCredits(root, known); err != nil {
			t.Fatalf("write %s: %v", rolloutspec.CoverageCreditsPath, err)
		}
	}
}

// serviceTraces is every scenario's units read tick by tick, by name, off
// the lane's shared replay. A scenario whose trace left its golden fails
// its subtest and is left out, so no credit is read against it.
func serviceTraces(t *testing.T) map[string]*serviceTrace {
	t.Helper()
	traces := map[string]*serviceTrace{}
	t.Run("traces", func(t *testing.T) {
		eachObservedReplay(t, func(_ *testing.T, tc loaded, r *observedReplay) {
			traces[tc.name] = r.units
		})
	})
	return traces
}

// machineCreditFindings reads every replay credit of one table against
// the named scenario's trace, logs each finding, and reports the counts.
func machineCreditFindings(t *testing.T, m *rolloutspec.Machine, traces map[string]*serviceTrace) []rolloutspec.CreditFinding {
	t.Helper()
	rows, err := rolloutspec.CreditRows(m)
	if err != nil {
		t.Fatalf("rows of %s: %v", m.Machine, err)
	}
	var found []rolloutspec.CreditFinding
	credits := 0
	byClass := map[rolloutspec.CreditClass]int{}
	for _, r := range rows {
		if r.Cell.Coverage == nil {
			continue
		}
		for _, name := range r.Cell.Coverage.Replay {
			tr, ok := traces[name]
			if !ok {
				continue
			}
			credits++
			if f, bad := creditFinding(m, r, tr); bad {
				found = append(found, f)
				byClass[f.Class]++
				t.Logf("%s %s: %s: %s", m.Machine, f.Class, f.Entry(), f.Detail)
			}
		}
	}
	t.Logf("%s: %d replay credits name a scenario of this lane; %d reach the row's state with its event; golden-unreached %d, event-unread %d",
		m.Machine, credits, credits-len(found), byClass[rolloutspec.CreditGoldenUnreached], byClass[rolloutspec.CreditEventUnread])
	return found
}

// creditFinding reads one credit against a trace and returns the finding
// when no tick backs it.
func creditFinding(m *rolloutspec.Machine, r rolloutspec.CreditRow, tr *serviceTrace) (rolloutspec.CreditFinding, bool) {
	rw := rolloutspec.WindowsOf(m, r)
	stateSeen, landed, reached := tr.reach(m, r, rw)
	if reached {
		return rolloutspec.CreditFinding{}, false
	}
	f := rolloutspec.CreditFinding{Machine: m.Machine, Row: r.ID, Name: tr.name, Class: rolloutspec.CreditGoldenUnreached}
	event := r.Cell.Event
	if len(r.Cell.Variants) > 0 {
		event += "[" + strings.Join(r.Cell.Variants, "|") + "]"
	}
	states := strings.Join(sortedStates(rw.States()), " or ")
	_, derived := derivedServiceEvents[r.Cell.Event]
	readable := derived || replay.Stageable(r.Cell.Event)
	why := "the event is the pass's own reading; no scenario stages it and the reader has no signal for it"
	if note, produced := replay.Produced(r.Cell.Event); produced {
		why = "the event is produced inside the pass and the reader has no signal for it (" + note + ")"
	}
	switch {
	case landed > 0:
		f.Detail = fmt.Sprintf("%s lands in %d ticks of the scenario, never on a unit inside the %s", event, landed, rw.Describe())
	case !readable && stateSeen:
		f.Class = rolloutspec.CreditEventUnread
		f.Detail = why + "; the golden shows the state"
	case !readable:
		f.Detail = why + ", and no tick shows a unit in " + states
	default:
		f.Detail = "no tick of the scenario stages or shows " + event
	}
	return f, true
}

// reach walks the ticks for the row: whether a unit of the machine was
// ever in one of the row's states, how often the row's event landed, and
// whether some unit's tick shows the row in one of its windows
// (rolloutspec.RowWindows.Shown). A unit is followed by its key across
// the ticks, so its walks are its own.
func (tr *serviceTrace) reach(m *rolloutspec.Machine, r rolloutspec.CreditRow, rw rolloutspec.RowWindows) (stateSeen bool, landed int, reached bool) {
	want := rw.States()
	same := func(a, b string) bool { return a == b }
	if tr.walks == nil {
		tr.walks = map[string][]map[string][]string{}
	}
	latest, ok := tr.walks[m.Machine]
	if !ok {
		latest = tr.latestWalks(m, rw)
		tr.walks[m.Machine] = latest
	}
	for pos, tk := range tr.ticks {
		if !tk.hadView {
			continue
		}
		if intersects(tk.before.states(m.Machine), want) {
			stateSeen = true
		}
		for _, e := range tk.events {
			if !e.matches(r.Cell.Event, r.Cell.Variants) {
				continue
			}
			landed++
			for _, key := range unitKeys(m.Machine, tk) {
				for _, st := range tk.unitStatesFor(m.Machine, key, e) {
					unit := rolloutspec.UnitTick{State: st, Moved: tk.movesOf(m, key, st), Fired: rw.ArrowsFired(st, tk.landed), Latest: latest[pos][key]}
					if rw.Shown(unit, same) {
						return true, landed, true
					}
				}
			}
		}
	}
	return stateSeen, landed, false
}

// latestWalks threads each unit's latest walk through the ticks: per tick
// position and unit key, the arrows of the latest move the unit made
// before that tick, and the self arrows fired on it since.
func (tr *serviceTrace) latestWalks(m *rolloutspec.Machine, rw rolloutspec.RowWindows) []map[string][]string {
	out := make([]map[string][]string, len(tr.ticks))
	latest := map[string][]string{}
	for pos, tk := range tr.ticks {
		out[pos] = make(map[string][]string, len(latest))
		for key, ids := range latest {
			out[pos][key] = ids
		}
		if !tk.hadView {
			continue
		}
		for _, key := range unitKeys(m.Machine, tk) {
			for _, st := range unitStates(tk.before, m.Machine, key) {
				if moved := tk.movesOf(m, key, st); len(moved) > 0 {
					latest[key] = moved
				}
				if self := rw.SelfArrowsFired(st, tk.landed); len(self) > 0 {
					latest[key] = append(append([]string(nil), latest[key]...), self...)
				}
			}
		}
	}
	return out
}

// movesOf lists the arrows out of a state that end in a state the unit is
// read in after the pass; a self arrow is no move. A group entry the pass
// dropped is read as Unobserved after it. When the run's boundary flush
// failed, the status after the pass is the one before it, so the run's
// move is read from the pass report instead.
func (tk *serviceTick) movesOf(m *rolloutspec.Machine, key, state string) []string {
	after := unitStates(tk.after, m.Machine, key)
	if m.Machine == machineCoordination && after == nil {
		after = []string{coordUnobserved}
	}
	var out []string
	for _, t := range m.Transitions {
		if t.From == state && t.To != state && containsString(after, t.To) {
			out = append(out, t.ID)
		}
	}
	if len(out) == 0 && m.Machine == machineRun {
		out = tk.flushFailedMoves(m, state)
	}
	return out
}

// flushFailedMoves reads the run's move in a tick whose boundary flush the
// scenario failed: after an open, the arrows from the state into Open or
// Adopted that the pass reported (run.open, run.adopted); after a close,
// the arrows from the state into Closed whose event landed. Nothing is
// persisted, so the arrow is walked up to its write and no further.
func (tk *serviceTick) flushFailedMoves(m *rolloutspec.Machine, state string) []string {
	variant, staged := tk.stagedVariant("api.flushFailed")
	if !staged {
		return nil
	}
	var out []string
	for _, t := range m.Transitions {
		if t.From != state || t.To == state {
			continue
		}
		switch {
		case variant == "afterOpen" && t.To == runOpen && tk.produced("run.open"),
			variant == "afterOpen" && t.To == runAdopted && tk.produced("run.adopted"),
			variant == "afterClose" && t.To == runClosed && tk.landed(t.Event, t.Variant):
			out = append(out, t.ID)
		}
	}
	return out
}

// stagedVariant returns the variant of an event the scenario staged in the
// tick, and whether it staged one.
func (tk *serviceTick) stagedVariant(event string) (string, bool) {
	for _, e := range tk.events {
		if e.id == event && !e.produced && !e.anyVariant {
			return e.variant, true
		}
	}
	return "", false
}

// produced reports whether the pass itself produced the event in the tick.
func (tk *serviceTick) produced(event string) bool {
	for _, e := range tk.events {
		if e.id == event && e.produced {
			return true
		}
	}
	return false
}

// landed reports whether an event with the variant landed in the tick, as
// the reader matches a staged or derived event to a row. The lane's events
// name no unit, so an event landing on one group or canary unit reads as
// landing on every unit of the tick.
func (tk *serviceTick) landed(event, variant string) bool {
	var variants []string
	if variant != "" {
		variants = []string{variant}
	}
	for _, e := range tk.events {
		if e.matches(event, variants) {
			return true
		}
	}
	return false
}

// unitStatesFor lists the states one unit of the machine is in when the
// event lands: the readings of statesFor, narrowed to the unit's key.
func (tk *serviceTick) unitStatesFor(machine, key string, e tickEvent) []string {
	if machine == machineCanary && e.component != "" && !containsString(tk.before.members[key], e.component) {
		return nil
	}
	if machine == machineRun {
		return sortedStates(tk.statesFor(machine, e))
	}
	if machine == machineRevision && e.produced && tk.foundRevisions != nil {
		if st, ok := tk.foundRevisions[key]; ok {
			return []string{st}
		}
		return nil
	}
	return unitStates(tk.before, machine, key)
}

// unitStates lists the states one unit of a machine is in after a pass:
// the run, a group by its index, a canary unit by its primary (two states
// when the reader cannot tell them apart), a revision record by its
// Component.
func unitStates(snap serviceSnapshot, machine, key string) []string {
	switch machine {
	case machineRun:
		return []string{snap.run}
	case machineCoordination:
		if st, ok := snap.groups[key]; ok {
			return []string{st}
		}
	case machineCanary:
		return snap.canaries[key].states
	case machineRevision:
		if st, ok := snap.revisions[key]; ok {
			return []string{st}
		}
	}
	return nil
}

// unitKeys lists the units of a machine a tick carries, before or after
// its pass, in a fixed order.
func unitKeys(machine string, tk *serviceTick) []string {
	set := map[string]struct{}{}
	for _, snap := range []serviceSnapshot{tk.before, tk.after} {
		switch machine {
		case machineRun:
			set[""] = struct{}{}
		case machineCoordination:
			for k := range snap.groups {
				set[k] = struct{}{}
			}
		case machineCanary:
			for k := range snap.canaries {
				set[k] = struct{}{}
			}
		case machineRevision:
			for k := range snap.revisions {
				set[k] = struct{}{}
			}
		}
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func intersects(a, b map[string]struct{}) bool {
	for k := range a {
		if _, ok := b[k]; ok {
			return true
		}
	}
	return false
}

func sortedStates(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// readerStateIDs lists every state id the reader can produce per machine.
func readerStateIDs() map[string][]string {
	canary := []string{string(rollout.CanaryStateIdle), string(rollout.CanaryStateStaging), string(rollout.CanaryStateStaging) + "/Final"}
	for _, gate := range []string{"Manual", "Timed", "Analysis"} {
		canary = append(canary, string(rollout.CanaryStateServing)+"/"+gate)
	}
	canary = append(canary, string(rollout.CanaryStatePreHold), string(rollout.CanaryStateDraining))
	for _, drain := range []string{"Held", "ShortInWindow", "ShortElapsed"} {
		canary = append(canary, string(rollout.CanaryStateDraining)+"/"+drain)
	}
	canary = append(canary, string(rollout.CanaryStateDone)+"/Rolling", string(rollout.CanaryStateDone),
		string(rollout.CanaryStateRollingBack), string(rollout.CanaryStateRolledBack),
		string(rollout.CanaryStateFailed), string(rollout.CanaryStateFailed)+"/StableMissing")
	coordination := []string{coordUnobserved, coordSeqAwaiting}
	for _, phase := range []v1beta1.CoordinationPhase{
		v1beta1.CoordinationPhaseIdle, v1beta1.CoordinationPhaseSurging, v1beta1.CoordinationPhaseWaiting,
		v1beta1.CoordinationPhaseShifting, v1beta1.CoordinationPhaseDraining, v1beta1.CoordinationPhaseScalingDown,
		v1beta1.CoordinationPhaseStaged, v1beta1.CoordinationPhaseFailed, v1beta1.CoordinationPhaseRollingBack,
		v1beta1.CoordinationPhasePaused,
	} {
		coordination = append(coordination, string(phase))
	}
	return map[string][]string{
		machineRun:          {runNoRun, runPlanHeld, runOpen, runAdopted, runVerbPending, runClosed, runRejectedSticky},
		machineCoordination: coordination,
		machineCanary:       canary,
		machineRevision:     {revisionEmpty, revisionSettled, revisionBehind, revisionAhead, revisionRunStable, revisionRunNoStable, revisionRunDisagrees},
	}
}

// TestTableStateIDsAreDeclared holds the reader to the tables: every state
// it can produce is a declared state of its machine, and every declared
// state has a reading, so a state added to a table gets one here.
func TestTableStateIDsAreDeclared(t *testing.T) {
	for machine, produced := range readerStateIDs() {
		m, err := rolloutspec.Load(machine)
		if err != nil {
			t.Fatalf("load %s machine: %v", machine, err)
		}
		declared := map[string]struct{}{}
		for _, s := range m.States {
			declared[s.ID] = struct{}{}
		}
		seen := map[string]struct{}{}
		for _, id := range produced {
			seen[id] = struct{}{}
			if _, ok := declared[id]; !ok {
				t.Errorf("%s: the reader produces %q, which the table does not declare", machine, id)
			}
		}
		for _, s := range m.States {
			if _, ok := seen[s.ID]; !ok {
				t.Errorf("%s: the table declares %q and the reader never produces it", machine, s.ID)
			}
		}
	}
}
