package rolloutspec

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/yaml"
)

// CoverageCreditsPath is the record of the coverage names the tables carry
// that nothing backs, relative to the repository root: per machine
// and per class, the row and the name that credits it. A credit the record
// does not list fails the check, and a listed credit that resolves again
// must leave the record, so the lists only shrink.
const CoverageCreditsPath = "tests/rolloutspec/coverage-credits.yaml"

// KindSuiteRoot holds the KIND suites. A kind credit names a spec file
// <stem>_kind_test.go of a directory under it whose name ends in _kind,
// by its stem or by its file name.
const KindSuiteRoot = "tests/integration"

const kindSpecSuffix = "_kind_test.go"

// CreditClass names one way a coverage credit fails to resolve.
type CreditClass string

const (
	// CreditScenarioMissing: coverage.replay names no scenario file.
	CreditScenarioMissing CreditClass = "scenario-missing"
	// CreditScenarioOtherLane: the scenario exists in the lane that does
	// not drive this machine, so it can neither cite nor reach its rows.
	CreditScenarioOtherLane CreditClass = "scenario-other-lane"
	// CreditScenarioUncited: the scenario's cells and arrows name no grid
	// key of the row.
	CreditScenarioUncited CreditClass = "scenario-uncited"
	// CreditGoldenUnreached: no tick of the scenario's golden shows a unit
	// in the row's window (its state, the arrow it walks, or the arrow it
	// walked) as the row's event lands.
	CreditGoldenUnreached CreditClass = "golden-unreached"
	// CreditEventUnread: the row's event is produced inside a pass and the
	// lane's reader has no signal for it; the golden shows the state alone.
	CreditEventUnread CreditClass = "event-unread"
	// CreditClusterUnknown: coverage.cluster names no known cluster test.
	CreditClusterUnknown CreditClass = "cluster-unknown"
	// CreditKindUnknown: coverage.kind names no spec file of a KIND suite.
	CreditKindUnknown CreditClass = "kind-unknown"
)

// CreditClasses lists every class in the order the record renders them.
var CreditClasses = []CreditClass{
	CreditScenarioMissing, CreditScenarioOtherLane, CreditScenarioUncited,
	CreditGoldenUnreached, CreditEventUnread, CreditClusterUnknown, CreditKindUnknown,
}

// SourceCreditClasses are the classes the table package reads on its own,
// from the scenario headers, the names of cluster tests and the KIND suites; the
// golden classes are the replay lanes' part.
var SourceCreditClasses = []CreditClass{
	CreditScenarioMissing, CreditScenarioOtherLane, CreditScenarioUncited, CreditClusterUnknown, CreditKindUnknown,
}

// GoldenCreditClasses are the classes a replay lane reads off its goldens.
var GoldenCreditClasses = []CreditClass{CreditGoldenUnreached, CreditEventUnread}

func knownCreditClass(class CreditClass) bool {
	for _, c := range CreditClasses {
		if c == class {
			return true
		}
	}
	return false
}

// CreditFinding is one coverage name of one authored row that does not
// resolve: the class of the failure and what was found instead.
type CreditFinding struct {
	Machine string
	Row     string
	Name    string
	Class   CreditClass
	Detail  string
}

// entrySeparator joins a row id and the name that credits it in a record
// line.
const entrySeparator = " <- "

// Entry is the line the record lists a finding under: the row, then the
// name that credits it.
func (f CreditFinding) Entry() string {
	return f.Row + entrySeparator + f.Name
}

// RowID identifies an authored row by its coordinates: the state, the
// event, the variants in brackets, the windows joined by | (* for all
// three) and the transition after @. Two valid rows never share one,
// since expansion refuses two rows on one grid key.
func RowID(c *Cell) string {
	id := c.State + "/" + c.Event
	if len(c.Variants) > 0 {
		id += "[" + strings.Join(c.Variants, "|") + "]"
	}
	windows := "*"
	if len(c.Windows) > 0 {
		windows = strings.Join(c.Windows, "|")
	}
	id += "/" + windows
	if c.Transition != "" {
		id += "@" + c.Transition
	}
	return id
}

// ScenarioHeader is the part of a scenario file the credit check reads:
// the lane it lives in and the table coordinates it claims to drive.
type ScenarioHeader struct {
	Lane   string
	Name   string
	Cells  []string
	Arrows []string
}

// instanceMachine is the one table the Instance lane drives; the other
// tables are the InferenceService pass's.
const instanceMachine = "instance"

// MachineLane names the replay lane that drives a machine.
func MachineLane(machine string) string {
	if machine == instanceMachine {
		return "replay"
	}
	return "isvcreplay"
}

// LoadScenarioHeaders reads the header of every scenario file of both
// lanes, keyed by scenario name, which is the file stem. A name present in
// both lanes is an error: a credit could not say which it means.
func LoadScenarioHeaders(root string) (map[string]ScenarioHeader, error) {
	lanes := make([]string, 0, len(ScenarioLanes))
	for lane := range ScenarioLanes {
		lanes = append(lanes, lane)
	}
	sort.Strings(lanes)
	out := map[string]ScenarioHeader{}
	for _, lane := range lanes {
		paths, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(ScenarioLanes[lane]), "*.yaml"))
		if err != nil {
			return nil, fmt.Errorf("rolloutspec: %s scenarios: %w", lane, err)
		}
		for _, path := range paths {
			h, err := readScenarioHeader(lane, path)
			if err != nil {
				return nil, err
			}
			if prev, dup := out[h.Name]; dup {
				return nil, fmt.Errorf("rolloutspec: scenario %q exists in both the %s and the %s lane", h.Name, prev.Lane, lane)
			}
			out[h.Name] = h
		}
	}
	return out, nil
}

func readScenarioHeader(lane, path string) (ScenarioHeader, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return ScenarioHeader{}, fmt.Errorf("rolloutspec: %w", err)
	}
	var head struct {
		Arrows []string `json:"arrows"`
		Cells  []string `json:"cells"`
	}
	if err := yaml.Unmarshal(data, &head); err != nil {
		return ScenarioHeader{}, fmt.Errorf("rolloutspec: %s: %w", path, err)
	}
	return ScenarioHeader{
		Lane:   lane,
		Name:   strings.TrimSuffix(filepath.Base(path), ".yaml"),
		Cells:  head.Cells,
		Arrows: head.Arrows,
	}, nil
}

// KindSpecStems lists the KIND specs: the stem of every <stem>_kind_test.go
// under a *_kind directory of KindSuiteRoot.
func KindSpecStems(root string) (map[string]struct{}, error) {
	stems := map[string]struct{}{}
	base := filepath.Join(root, filepath.FromSlash(KindSuiteRoot))
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), kindSpecSuffix) {
			return nil
		}
		if strings.HasSuffix(filepath.Base(filepath.Dir(path)), "_kind") {
			stems[kindSpecStem(d.Name())] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %s: %w", KindSuiteRoot, err)
	}
	return stems, nil
}

// kindSpecStem is the stem a kind credit names, whether it is written as
// the stem or as the file name.
func kindSpecStem(name string) string {
	return strings.TrimSuffix(name, kindSpecSuffix)
}

// CreditSources is what a coverage name may resolve to: the scenario
// headers of both lanes, the KIND spec stems, and a reader of cluster
// test names when one is registered.
type CreditSources struct {
	Scenarios map[string]ScenarioHeader
	KindSpecs map[string]struct{}
	// ClusterCase reads one cluster credit, the name of a test that runs on
	// a real cluster. It returns unknown as true, with the reason, when it
	// knows no test by that name. A nil ClusterCase reads no cluster credit.
	ClusterCase func(id string) (detail string, unknown bool)
}

// clusterCaseReader, when set, builds the reader of cluster credits from
// the files under root. No cluster credit is read while it is nil.
var clusterCaseReader func(root string) (func(id string) (detail string, unknown bool), error)

// LoadCreditSources reads every source under root.
func LoadCreditSources(root string) (*CreditSources, error) {
	scenarios, err := LoadScenarioHeaders(root)
	if err != nil {
		return nil, err
	}
	specs, err := KindSpecStems(root)
	if err != nil {
		return nil, err
	}
	src := &CreditSources{Scenarios: scenarios, KindSpecs: specs}
	if clusterCaseReader != nil {
		if src.ClusterCase, err = clusterCaseReader(root); err != nil {
			return nil, err
		}
	}
	return src, nil
}

// CreditRow is one decided authored row that is not n/a, with the grid
// keys it covers.
type CreditRow struct {
	Cell *Cell
	ID   string
	Keys []GridCell
}

// CreditRows lists the rows whose coverage the check reads, in authored
// order: decided rows with an outcome other than n/a.
func CreditRows(m *Machine) ([]CreditRow, error) {
	grid, err := m.Expand()
	if err != nil {
		return nil, err
	}
	keysOf := map[*Cell][]GridCell{}
	for _, gc := range grid.Cells {
		if !gc.Synthesized {
			keysOf[gc.Cell] = append(keysOf[gc.Cell], gc)
		}
	}
	var out []CreditRow
	for i := range m.Cells {
		c := &m.Cells[i]
		if c.Status != StatusDecided || c.Outcome == OutcomeNA {
			continue
		}
		out = append(out, CreditRow{Cell: c, ID: RowID(c), Keys: keysOf[c]})
	}
	return out, nil
}

// RowWindows is the moment a row names, resolved against its machine: the
// state the row is read in, the windows it covers, and the arrows its
// boundary and after windows are read against (the arrow the row is keyed
// on, or every arrow out of the state). A row keyed on an arrow never
// covers the before window, as the grid's selector rule says.
type RowWindows struct {
	State   string
	Event   string
	Windows []string
	Arrows  []Transition
	// byID resolves an arrow a unit walked to its declaration.
	byID map[string]Transition
}

// WindowsOf resolves the moment a credit row names.
func WindowsOf(m *Machine, r CreditRow) RowWindows {
	rw := RowWindows{State: r.Cell.State, Event: r.Cell.Event, byID: make(map[string]Transition, len(m.Transitions))}
	for _, t := range m.Transitions {
		rw.byID[t.ID] = t
		if t.From == r.Cell.State && (r.Cell.Transition == "" || t.ID == r.Cell.Transition) {
			rw.Arrows = append(rw.Arrows, t)
		}
	}
	windows := r.Cell.Windows
	if len(windows) == 0 {
		windows = Windows
	}
	for _, w := range windows {
		if w == WindowBefore && r.Cell.Transition != "" {
			continue
		}
		rw.Windows = append(rw.Windows, w)
	}
	return rw
}

// UnitTick is what a lane saw of one unit in a tick the row's event landed
// in: the state the unit was in as the event landed, the arrows that
// describe the move it made in the tick (none when it stayed), the arrows
// out of its state whose declared event landed on it in the tick (walked
// or not; a self arrow writes no row, so its event landing is the one
// trace of its walk), and the arrows of its latest earlier walk: the move
// that put it in its state and the self arrows fired on it since.
type UnitTick struct {
	State  string
	Moved  []string
	Fired  []string
	Latest []string
}

// Shown reports whether the unit's tick shows the row in one of its
// windows. same tells whether a unit's state is the one wanted; a lane
// may read any Failed shape as Failed through it.
//
//	before   the unit is in the row's state and made no move along an
//	         arrow another event fired in that tick (such a tick is that
//	         arrow's boundary, not this row's before window); a move the
//	         row's own event explains, or one no landed event fired, stays
//	         in the before window;
//	boundary the unit is in the row's state and walked one of the row's
//	         arrows in that tick, by its move or as a self arrow fired, or
//	         the row's arrow was fired and the unit left along an arrow of
//	         the row's own event instead (a redirect);
//	after    the unit sits in the destination of one of the row's arrows,
//	         and that arrow is its latest earlier walk.
func (rw RowWindows) Shown(u UnitTick, same func(want, got string) bool) bool {
	for _, w := range rw.Windows {
		switch w {
		case WindowBefore:
			if same(rw.State, u.State) && !rw.movedOnAnotherEventsArrow(u, same) {
				return true
			}
		case WindowBoundary:
			if same(rw.State, u.State) && rw.walkedOwnArrow(u, same) {
				return true
			}
		case WindowAfter:
			for _, t := range rw.Arrows {
				if same(t.To, u.State) && containsID(u.Latest, t.ID) {
					return true
				}
			}
		}
	}
	return false
}

// movedOnAnotherEventsArrow reports whether the unit's move is another
// event's boundary: no arrow of the move fires on the row's event, and an
// arrow of the move was fired by an event that landed. A move no landed
// event fired is nobody's boundary.
func (rw RowWindows) movedOnAnotherEventsArrow(u UnitTick, same func(want, got string) bool) bool {
	if len(u.Moved) == 0 || rw.movedOnOwnEvent(u, same) {
		return false
	}
	for _, id := range u.Moved {
		if containsID(u.Fired, id) {
			return true
		}
	}
	return false
}

// movedOnOwnEvent reports whether an arrow of the unit's move, out of the
// row's state, fires on the row's event.
func (rw RowWindows) movedOnOwnEvent(u UnitTick, same func(want, got string) bool) bool {
	for _, id := range u.Moved {
		if t, ok := rw.byID[id]; ok && same(rw.State, t.From) && t.Event == rw.Event {
			return true
		}
	}
	return false
}

// walkedOwnArrow reports whether the unit walked one of the row's arrows
// in the tick: by its move, as a self arrow whose event landed, or as the
// redirect of a fired arrow the unit left along its own event's arrow.
func (rw RowWindows) walkedOwnArrow(u UnitTick, same func(want, got string) bool) bool {
	for _, t := range rw.Arrows {
		switch {
		case containsID(u.Moved, t.ID):
			return true
		case !containsID(u.Fired, t.ID):
			continue
		case t.From == t.To, rw.movedOnOwnEvent(u, same):
			return true
		}
	}
	return false
}

// States lists the states a unit sits in across the row's windows: the
// row's own state for the before and boundary windows, the arrows'
// destinations for the after window.
func (rw RowWindows) States() map[string]struct{} {
	out := map[string]struct{}{}
	for _, w := range rw.Windows {
		if w != WindowAfter {
			out[rw.State] = struct{}{}
			continue
		}
		for _, t := range rw.Arrows {
			out[t.To] = struct{}{}
		}
	}
	return out
}

// ArrowsFired lists the arrows out of a state whose declared event landed
// on the unit in a tick, as landed reports it, walked or not.
func (rw RowWindows) ArrowsFired(state string, landed func(event, variant string) bool) []string {
	var out []string
	for _, t := range rw.byID {
		if t.From == state && landed(t.Event, t.Variant) {
			out = append(out, t.ID)
		}
	}
	sort.Strings(out)
	return out
}

// SelfArrowsFired lists the self arrows out of a state whose event landed
// on the unit in a tick: a self arrow writes no row, so this is the one
// trace of its walk a lane can read.
func (rw RowWindows) SelfArrowsFired(state string, landed func(event, variant string) bool) []string {
	var out []string
	for _, id := range rw.ArrowsFired(state, landed) {
		if t := rw.byID[id]; t.From == t.To {
			out = append(out, id)
		}
	}
	return out
}

// Describe names the moment the row covers, for the message of a credit
// no tick backs: the windows and what they are read against.
func (rw RowWindows) Describe() string {
	ids := make([]string, 0, len(rw.Arrows))
	for _, t := range rw.Arrows {
		ids = append(ids, t.ID)
	}
	return fmt.Sprintf("%s window(s) of %s, arrows %s", strings.Join(rw.Windows, "|"), rw.State, strings.Join(ids, " "))
}

func containsID(list []string, id string) bool {
	for _, x := range list {
		if x == id {
			return true
		}
	}
	return false
}

// Resolve checks every coverage name of m's rows against the sources and
// returns the credits that do not resolve. What a golden shows is the
// lanes' part and is not read here.
func (s *CreditSources) Resolve(m *Machine) ([]CreditFinding, error) {
	rows, err := CreditRows(m)
	if err != nil {
		return nil, err
	}
	arrows := make(map[string]Transition, len(m.Transitions))
	for _, t := range m.Transitions {
		arrows[t.ID] = t
	}
	var out []CreditFinding
	for _, r := range rows {
		out = append(out, s.resolveRow(m, r, arrows)...)
	}
	return out, nil
}

func (s *CreditSources) resolveRow(m *Machine, r CreditRow, arrows map[string]Transition) []CreditFinding {
	cov := r.Cell.Coverage
	if cov == nil {
		return nil
	}
	var out []CreditFinding
	add := func(class CreditClass, name, detail string) {
		out = append(out, CreditFinding{Machine: m.Machine, Row: r.ID, Name: name, Class: class, Detail: detail})
	}
	for _, name := range cov.Replay {
		if class, detail, bad := s.replayCredit(m, r, name, arrows); bad {
			add(class, name, detail)
		}
	}
	if s.ClusterCase != nil {
		for _, id := range cov.Cluster {
			if detail, unknown := s.ClusterCase(id); unknown {
				add(CreditClusterUnknown, id, detail)
			}
		}
	}
	for _, name := range cov.Kind {
		if _, ok := s.KindSpecs[kindSpecStem(name)]; !ok {
			add(CreditKindUnknown, name, "no <stem>"+kindSpecSuffix+" of that stem under a *_kind directory of "+KindSuiteRoot)
		}
	}
	return out
}

// replayCredit reads one replay credit: the scenario exists, lives in the
// lane that drives the machine, and cites a key of the row.
func (s *CreditSources) replayCredit(m *Machine, r CreditRow, name string, arrows map[string]Transition) (CreditClass, string, bool) {
	lane := MachineLane(m.Machine)
	h, ok := s.Scenarios[name]
	switch {
	case !ok:
		return CreditScenarioMissing, "no scenario file under " + ScenarioLanes[lane], true
	case h.Lane != lane:
		return CreditScenarioOtherLane, fmt.Sprintf("a scenario of the %s lane; the %s table is driven by the %s lane", h.Lane, m.Machine, lane), true
	case !Cites(h, m.Machine, r, arrows):
		return CreditScenarioUncited, fmt.Sprintf("the scenario cites %d cells and %d arrows, none of this row", len(h.Cells), len(h.Arrows)), true
	}
	return "", "", false
}

// Cites reports whether a scenario names one of the row's grid keys: a
// cell id of the row, or an arrow the row is keyed on, in the boundary or
// after window, for the arrow's own event.
func Cites(h ScenarioHeader, machine string, r CreditRow, arrows map[string]Transition) bool {
	cells := make(map[string]struct{}, len(h.Cells))
	for _, c := range h.Cells {
		cells[c] = struct{}{}
	}
	for _, k := range r.Keys {
		if _, ok := cells[machine+"/"+k.Key()]; ok {
			return true
		}
		for _, a := range h.Arrows {
			if a == k.Transition && arrowCites(arrows[a], k) {
				return true
			}
		}
	}
	return false
}

func arrowCites(t Transition, k GridCell) bool {
	return k.Window != WindowBefore && t.Event == k.Event && (t.Variant == "" || t.Variant == k.Variant)
}

// CreditTally counts what a machine's table credits, for the report: the
// decided rows and grid cells that are not n/a, how many of each name a
// check of each kind, and the distinct names per kind.
type CreditTally struct {
	Rows, Cells         int
	RowsBy, CellsBy     map[string]int
	NamesBy             map[string]int
	CreditedRows        int
	ReplayCredits       int
	ReplayCreditedCells int
}

// coverageKinds are the four coverage lists, in the order the tables write
// them.
var coverageKinds = []string{"unit", "cluster", "kind", "replay"}

func namesOfKind(c *Coverage, kind string) []string {
	switch kind {
	case "unit":
		return c.Unit
	case "cluster":
		return c.Cluster
	case "kind":
		return c.Kind
	default:
		return c.Replay
	}
}

// TallyCredits counts m's credits.
func TallyCredits(m *Machine) (CreditTally, error) {
	rows, err := CreditRows(m)
	if err != nil {
		return CreditTally{}, err
	}
	t := CreditTally{RowsBy: map[string]int{}, CellsBy: map[string]int{}, NamesBy: map[string]int{}}
	names := map[string]map[string]struct{}{}
	for _, kind := range coverageKinds {
		names[kind] = map[string]struct{}{}
	}
	for _, r := range rows {
		t.Rows++
		t.Cells += len(r.Keys)
		if hasCoverage(r.Cell.Coverage) {
			t.CreditedRows++
		}
		if r.Cell.Coverage == nil {
			continue
		}
		for _, kind := range coverageKinds {
			list := namesOfKind(r.Cell.Coverage, kind)
			if len(list) == 0 {
				continue
			}
			t.RowsBy[kind]++
			t.CellsBy[kind] += len(r.Keys)
			for _, n := range list {
				names[kind][n] = struct{}{}
			}
		}
		t.ReplayCredits += len(r.Cell.Coverage.Replay)
		if len(r.Cell.Coverage.Replay) > 0 {
			t.ReplayCreditedCells += len(r.Keys)
		}
	}
	for _, kind := range coverageKinds {
		t.NamesBy[kind] = len(names[kind])
	}
	return t, nil
}

// KnownCredits is the record file: the credits that did not resolve when
// it was last written, per machine and class. The totals per class are
// read off the lists, never stored: a stored total moves on every slice
// that moves a list.
type KnownCredits struct {
	SetOn string                              `json:"set_on"`
	Known map[string]map[CreditClass][]string `json:"known"`
}

// Count is the credits the record lists for a class, over every machine.
func (k *KnownCredits) Count(class CreditClass) int {
	total := 0
	for _, classes := range k.Known {
		total += len(classes[class])
	}
	return total
}

// LoadKnownCredits reads CoverageCreditsPath under root.
func LoadKnownCredits(root string) (*KnownCredits, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(CoverageCreditsPath)))
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %w", err)
	}
	k, err := parseKnownCredits(data)
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %s: %w", CoverageCreditsPath, err)
	}
	return k, nil
}

func parseKnownCredits(data []byte) (*KnownCredits, error) {
	var k KnownCredits
	if err := yaml.UnmarshalStrict(data, &k); err != nil {
		return nil, err
	}
	if k.SetOn == "" {
		return nil, errors.New("set_on is required")
	}
	if k.Known == nil {
		k.Known = map[string]map[CreditClass][]string{}
	}
	for machine, classes := range k.Known {
		for class, entries := range classes {
			if !knownCreditClass(class) {
				return nil, fmt.Errorf("%s: class %q is not one of %v", machine, class, CreditClasses)
			}
			if err := checkEntries(entries); err != nil {
				return nil, fmt.Errorf("%s %s: %w", machine, class, err)
			}
		}
	}
	return &k, nil
}

// checkEntries holds a list to its one spelling: every entry a row and a
// name, no entry twice, in sorted order.
func checkEntries(entries []string) error {
	if !sort.StringsAreSorted(entries) {
		return errors.New("entries are not sorted")
	}
	for i, e := range entries {
		if !strings.Contains(e, entrySeparator) {
			return fmt.Errorf("entry %q is not <row>%s<name>", e, entrySeparator)
		}
		if i > 0 && entries[i-1] == e {
			return fmt.Errorf("entry %q is listed twice", e)
		}
	}
	return nil
}

// Compare joins the credits found for one machine and class with the
// record: the findings the record does not list, and the listed entries no
// finding backs.
func (k *KnownCredits) Compare(machine string, class CreditClass, found []CreditFinding) (unlisted []CreditFinding, stale []string) {
	listed := map[string]struct{}{}
	for _, e := range k.Known[machine][class] {
		listed[e] = struct{}{}
	}
	seen := map[string]struct{}{}
	for _, f := range found {
		if f.Class != class || f.Machine != machine {
			continue
		}
		seen[f.Entry()] = struct{}{}
		if _, ok := listed[f.Entry()]; !ok {
			unlisted = append(unlisted, f)
		}
	}
	for _, e := range k.Known[machine][class] {
		if _, ok := seen[e]; !ok {
			stale = append(stale, e)
		}
	}
	sort.Slice(unlisted, func(i, j int) bool { return unlisted[i].Entry() < unlisted[j].Entry() })
	sort.Strings(stale)
	return unlisted, stale
}

// Breaches renders Compare's answer as messages: one for the credits the
// record may not gain, one for the lines it must lose.
func (k *KnownCredits) Breaches(machine string, class CreditClass, found []CreditFinding) []string {
	unlisted, stale := k.Compare(machine, class, found)
	var out []string
	if len(unlisted) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "%s: %d %s credit(s) that %s does not list; a row may not claim coverage it does not have, so fix the row or the check it names instead of listing it:\n",
			machine, len(unlisted), class, CoverageCreditsPath)
		for _, f := range unlisted {
			fmt.Fprintf(&b, "  %s: %s\n", f.Entry(), f.Detail)
		}
		out = append(out, b.String())
	}
	if len(stale) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "%s: %d %s credit(s) listed in %s resolve now; remove the lines, the record only shrinks:\n",
			machine, len(stale), class, CoverageCreditsPath)
		for _, e := range stale {
			fmt.Fprintf(&b, "  %s\n", e)
		}
		out = append(out, b.String())
	}
	return out
}

// Replace sets the record's list for one machine and class to the
// findings, for the runs that rewrite the file.
func (k *KnownCredits) Replace(machine string, class CreditClass, found []CreditFinding) {
	var entries []string
	for _, f := range found {
		if f.Machine == machine && f.Class == class {
			entries = append(entries, f.Entry())
		}
	}
	entries = uniqueSortedStrings(entries)
	if k.Known == nil {
		k.Known = map[string]map[CreditClass][]string{}
	}
	if k.Known[machine] == nil {
		k.Known[machine] = map[CreditClass][]string{}
	}
	if len(entries) == 0 {
		delete(k.Known[machine], class)
		if len(k.Known[machine]) == 0 {
			delete(k.Known, machine)
		}
	} else {
		k.Known[machine][class] = entries
	}
}

func uniqueSortedStrings(in []string) []string {
	set := make(map[string]struct{}, len(in))
	for _, s := range in {
		set[s] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// knownCreditsHeader is the prose at the top of the record file.
const knownCreditsHeader = `# Coverage credits the lock tables carry that nothing backs, per
# machine and per class: the row (state/event[variants]/windows@transition,
# * for every window) and the name that credits it. The tests that hold the
# tables to their checks (TestCoverageCreditsResolve in tests/rolloutspec
# and TestCoverageCreditsReachTheGoldens in each replay lane) fail on a
# credit this file does not list, so a new row cannot claim coverage it
# does not have, and on a listed credit that resolves again, so the lists
# only shrink. Rewrite the lists with -update-credits on those tests; never
# add a line by hand.
#
# The classes:
#   scenario-missing     coverage.replay names no scenario file
#   scenario-other-lane  the scenario is in the lane that does not drive the machine
#   scenario-uncited     the scenario's cells and arrows name no key of the row
#   golden-unreached     no tick of the golden shows a unit in the row's window as the event lands
#   event-unread         the event is produced inside a pass and the lane's reader has no signal for it
#   cluster-unknown      coverage.cluster names no known cluster test
#   kind-unknown         coverage.kind names no spec file of a KIND suite
`

// Render writes the record in its one layout: the header, the date, then
// the lists per machine and class, machines and entries in sorted order.
// The totals per class are not written; Count reads them off the lists.
func (k *KnownCredits) Render() []byte {
	var b strings.Builder
	b.WriteString(knownCreditsHeader)
	fmt.Fprintf(&b, "set_on: %q\n", k.SetOn)
	machines := make([]string, 0, len(k.Known))
	for machine := range k.Known {
		machines = append(machines, machine)
	}
	sort.Strings(machines)
	b.WriteString("known:\n")
	for _, machine := range machines {
		fmt.Fprintf(&b, "  %s:\n", machine)
		for _, class := range CreditClasses {
			entries := k.Known[machine][class]
			if len(entries) == 0 {
				continue
			}
			fmt.Fprintf(&b, "    %s:\n", class)
			for _, e := range entries {
				fmt.Fprintf(&b, "      - %q\n", e)
			}
		}
	}
	return []byte(b.String())
}

// SaveKnownCredits dates the record when its contents change.
func SaveKnownCredits(root string, k *KnownCredits) error {
	path := filepath.Join(root, filepath.FromSlash(CoverageCreditsPath))
	previous, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if bytes.Equal(previous, k.Render()) {
		return nil
	}
	k.SetOn = time.Now().UTC().Format(time.DateOnly)
	return os.WriteFile(path, k.Render(), 0o644)
}
