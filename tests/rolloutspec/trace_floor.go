package rolloutspec

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"sigs.k8s.io/yaml"
)

// traceFloorSuffix names a machine's trace floor file, which sits beside
// the machine directory like the citation floor: machines/<name>.trace-floor.yaml.
const traceFloorSuffix = ".trace-floor.yaml"

// TraceFloor is the checked-in count of a machine's rows that a recorded
// replay trace proves. The citation floor counts a row as covered when its
// coverage block names a check that exists; this floor counts a row only
// when a golden shows the row's state receiving the row's event in the
// row's window and then the decided outcome. Proven may go up, never
// down. The provisional counts are recorded exactly, so a change to one of
// the unsettled reading rules moves a number a reviewer sees instead of
// the proven count alone.
type TraceFloor struct {
	// Proven is the number of rows a trace proves.
	Proven int `json:"proven"`
	// SetOn is the date Proven last rose or the numbers were last edited by
	// hand. The update flag moves it only when Proven rises.
	SetOn string `json:"set_on"`
	// Provisional counts the rows whose reading rests on a rule that is
	// not settled.
	Provisional TraceProvisional `json:"provisional"`
	// NotApplicableReached is the number of n/a cells of the before window
	// (a state and an event the table says cannot meet) that some golden
	// tick reaches anyway: the event is staged while a row sits in the
	// state. Each is a behaviour the goldens show and the table has not
	// decided. The number may go down, never up.
	NotApplicableReached int `json:"not_applicable_reached"`
}

// TraceProvisional counts the rows whose reading depends on a rule the
// gate applies provisionally. SelfArrowWindowRows and
// BoundarySameDestinationOnly count rows that are not proven; every other
// field counts rows that are proven by one loose reading alone, so the
// proven count minus those fields is the strict reading.
type TraceProvisional struct {
	// SelfTransitionByEffectOnly counts rows that transition to their own
	// state and are proven only by the row staying put while the pass had
	// a visible effect (a pod created or deleted, an event or a warning).
	// A self arrow writes no row, so this is the only reading a trace can
	// give such a row.
	SelfTransitionByEffectOnly int `json:"self_transition_by_effect_only"`
	// SelfArrowWindowRows counts rows keyed on a self arrow in the boundary
	// or after window. No committed write walks a self arrow, so no trace
	// can show these rows; they are never proven under the current reading.
	SelfArrowWindowRows int `json:"self_arrow_window_rows"`
	// BoundarySameDestinationOnly counts ignore and defer rows whose only
	// witness is a boundary tick in which the row's own event also fires
	// an arrow to the same destination. "The event was ignored across the
	// boundary" and "the event caused the move" look identical in such a
	// tick, so the witness is not accepted and the rows are not proven.
	BoundarySameDestinationOnly int `json:"boundary_same_destination_only"`
	// BoundaryRedirectOnly counts transition rows proven only by a
	// boundary tick in which the row left the state for the decided state
	// while the arrow the row is keyed on was not walked.
	BoundaryRedirectOnly int `json:"boundary_redirect_only"`
	// AfterLateOnly counts rows proven only by an after-window witness in
	// which the arrow fired more than one tick earlier.
	AfterLateOnly int `json:"after_late_only"`
	// LaterTickMoveOnly counts transition and escalate rows proven only by
	// a move to the decided state in one of the five ticks after the
	// event's tick, with nothing but the clock moving in between.
	LaterTickMoveOnly int `json:"later_tick_move_only"`
	// MixedLooseOnly counts rows proven by more than one of the loose
	// readings above and by no strict witness.
	MixedLooseOnly int `json:"mixed_loose_only"`
}

// TraceCount is what the gate read from the traces: the numbers the
// floor file records, and the strict reading beside them.
type TraceCount struct {
	Proven      int
	Provisional TraceProvisional
}

// Strict is the number of proven rows that rest on no loose reading: a
// before, boundary or next-tick after witness in which the keyed arrow
// itself was walked.
func (c TraceCount) Strict() int {
	p := c.Provisional
	return c.Proven - p.SelfTransitionByEffectOnly - p.BoundaryRedirectOnly - p.AfterLateOnly - p.LaterTickMoveOnly - p.MixedLooseOnly
}

// TraceFloors returns the names of the machines that carry a trace floor
// file, in name order.
func TraceFloors() ([]string, error) {
	entries, err := fs.ReadDir(machinesFS, machinesDir)
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %w", err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), traceFloorSuffix) {
			names = append(names, strings.TrimSuffix(e.Name(), traceFloorSuffix))
		}
	}
	return names, nil
}

// LoadTraceFloor reads machines/<name>.trace-floor.yaml.
func LoadTraceFloor(name string) (*TraceFloor, error) {
	data, err := fs.ReadFile(machinesFS, path.Join(machinesDir, name+traceFloorSuffix))
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %s: %w", name, err)
	}
	f, err := parseTraceFloor(data)
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %s: trace floor: %w", name, err)
	}
	return f, nil
}

// TraceCountsPath is where the file that records a machine's trace counts
// sits under the repository root, written with forward slashes.
func TraceCountsPath(name string) string {
	return path.Join("tests", "rolloutspec", machinesDir, name+traceFloorSuffix)
}

// TraceCountChange is one recorded value that a rewrite replaced.
type TraceCountChange struct {
	Name     string
	Old, New string
}

func (c TraceCountChange) String() string {
	return fmt.Sprintf("%s: %s -> %s", c.Name, c.Old, c.New)
}

// recordKey names one recorded value: the mapping its key sits under ("" at
// the top level) and the key.
type recordKey struct{ under, name string }

// recordValue is one recorded value, as the file writes it.
type recordValue struct {
	key  recordKey
	text string
}

// values lists what the file records, in the order the file writes it.
func (f TraceFloor) values() []recordValue {
	out := []recordValue{
		{recordKey{"", "proven"}, strconv.Itoa(f.Proven)},
		{recordKey{"", "set_on"}, f.SetOn},
	}
	for _, p := range f.Provisional.counts() {
		out = append(out, recordValue{recordKey{"provisional", p.name}, strconv.Itoa(p.n)})
	}
	return append(out, recordValue{recordKey{"", "not_applicable_reached"}, strconv.Itoa(f.NotApplicableReached)})
}

// counted writes a number with its noun, in the singular for one.
func counted(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// movedTo returns the record a run moves this one to: provisional counts as
// measured, Proven raised (SetOn then becomes day), reached n/a cells lowered.
// It refuses fewer proven rows, a lower strict reading and more n/a cells.
func (f TraceFloor) movedTo(measured TraceCount, notApplicableReached int, day string) (TraceFloor, error) {
	var refused []string
	strict, recorded := measured.Strict(), TraceCount{Proven: f.Proven, Provisional: f.Provisional}.Strict()
	switch {
	case measured.Proven < f.Proven:
		refused = append(refused, fmt.Sprintf("proven: the run proves %s, fewer than the %d recorded, and this count never falls",
			counted(measured.Proven, "row", "rows"), f.Proven))
	case strict < recorded:
		// A row left the strict reading while Proven did not fall: its proof got weaker.
		refused = append(refused, fmt.Sprintf("strict reading: the run proves %s without a loose reading, fewer than the %d recorded, so a proof got weaker: restore it, or record the loose count by hand",
			counted(strict, "row", "rows"), recorded))
	}
	if notApplicableReached > f.NotApplicableReached {
		refused = append(refused, fmt.Sprintf("not_applicable_reached: the run reaches %s, more than the %d recorded, and this count never rises",
			counted(notApplicableReached, "n/a cell", "n/a cells"), f.NotApplicableReached))
	}
	if len(refused) > 0 {
		return f, errors.New(strings.Join(refused, "; "))
	}
	if measured.Proven > f.Proven {
		f.SetOn = day
	}
	f.Proven = measured.Proven
	f.Provisional = measured.Provisional
	f.NotApplicableReached = notApplicableReached
	return f, nil
}

// recordLine reads a "key: value" line: the indent, the key and the value
// without its quotes. Comment and blank lines do not match.
var recordLine = regexp.MustCompile(`^([ \t]*)([a-z_]+):[ \t]*["']?([^"'#\s]*)`)

// RewriteTraceCounts returns the text of a trace count file with its numbers
// moved to a run, and the values it replaced. It changes no other byte of the
// text, and it refuses a run that movedTo refuses.
func RewriteTraceCounts(text []byte, measured TraceCount, notApplicableReached int, day string) ([]byte, []TraceCountChange, error) {
	var recorded TraceFloor
	if err := yaml.Unmarshal(text, &recorded); err != nil {
		return nil, nil, err
	}
	want, err := recorded.movedTo(measured, notApplicableReached, day)
	if err != nil {
		return nil, nil, err
	}
	// pending holds the values the text does not record yet.
	was, pending := recorded.values(), map[recordKey]string{}
	for i, v := range want.values() {
		if v.text != was[i].text {
			pending[v.key] = v.text
		}
	}
	lines := strings.Split(string(text), "\n")
	var changes []TraceCountChange
	under := ""
	for i, line := range lines {
		m := recordLine.FindStringSubmatchIndex(line)
		if m == nil {
			continue
		}
		indented, name, old := m[2] != m[3], line[m[4]:m[5]], line[m[6]:m[7]]
		if !indented {
			// A top-level key with no value opens a mapping, and the next
			// top-level key closes it.
			under = ""
			if old == "" {
				under = name
			}
		} else if under == "" {
			continue
		}
		at := recordKey{under, name}
		value, ok := pending[at]
		if !ok {
			continue
		}
		delete(pending, at)
		lines[i] = line[:m[6]] + value + line[m[7]:]
		changes = append(changes, TraceCountChange{Name: name, Old: old, New: value})
	}
	for _, v := range was {
		if value, left := pending[v.key]; left {
			return nil, nil, fmt.Errorf("%s: no line of the file holds this key on its own, so %s cannot be written", v.key.name, value)
		}
	}
	// Read the text back, so a layout this function cannot follow fails here.
	out := []byte(strings.Join(lines, "\n"))
	var written TraceFloor
	if err := yaml.Unmarshal(out, &written); err != nil {
		return nil, nil, fmt.Errorf("the rewritten text does not parse: %w", err)
	}
	if written != want {
		return nil, nil, fmt.Errorf("the rewritten text reads back as %+v, not as %+v", written, want)
	}
	return out, changes, nil
}

// UpdateTraceCounts applies RewriteTraceCounts to a machine's trace count
// file under root and returns what the file now records. It writes nothing
// when the run is refused or the file already records it.
func UpdateTraceCounts(root, name string, measured TraceCount, notApplicableReached int, day string) (*TraceFloor, []TraceCountChange, error) {
	file := filepath.Join(root, filepath.FromSlash(TraceCountsPath(name)))
	text, err := os.ReadFile(file)
	if err != nil {
		return nil, nil, fmt.Errorf("rolloutspec: %w", err)
	}
	out, changes, err := RewriteTraceCounts(text, measured, notApplicableReached, day)
	if err != nil {
		return nil, nil, err
	}
	recorded, err := parseTraceFloor(out)
	if err != nil {
		return nil, nil, fmt.Errorf("rolloutspec: %s: %w", name, err)
	}
	if len(changes) == 0 {
		return recorded, nil, nil
	}
	if err := replaceFile(file, out); err != nil {
		return nil, nil, fmt.Errorf("rolloutspec: %w", err)
	}
	return recorded, changes, nil
}

// replaceFile writes data to a new file beside the old one and renames it
// into place, so a reader or a stopped run never sees half a file.
func replaceFile(file string, data []byte) error {
	info, err := os.Stat(file)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(file), filepath.Base(file)+".*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(data)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Chmod(tmp.Name(), info.Mode().Perm())
	}
	if err == nil {
		err = os.Rename(tmp.Name(), file)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
	}
	return err
}

// CheckTrackedFilesOnDisk returns an error when git lists a tracked file
// under paths as missing from the working tree of dir, or cannot answer. A
// file removed with git rm is no longer tracked, so it passes.
func CheckTrackedFilesOnDisk(dir string, paths ...string) error {
	args := append([]string{"-C", dir, "ls-files", "--deleted", "-z", "--"}, paths...)
	out, err := exec.Command("git", args...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			err = fmt.Errorf("%w: %s", err, strings.TrimSpace(string(exit.Stderr)))
		}
		return fmt.Errorf("git cannot list the tracked files under %s: %w", strings.Join(paths, ", "), err)
	}
	missing := strings.FieldsFunc(string(out), func(r rune) bool { return r == 0 })
	if len(missing) > 0 {
		return fmt.Errorf("%s missing from the working tree, the first is %s: restore what is missing, or remove it with git rm",
			counted(len(missing), "file that git tracks is", "files that git tracks are"), missing[0])
	}
	return nil
}

func parseTraceFloor(data []byte) (*TraceFloor, error) {
	var f TraceFloor
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return nil, err
	}
	if f.Proven < 0 {
		return nil, fmt.Errorf("proven must not be negative")
	}
	if f.NotApplicableReached < 0 {
		return nil, fmt.Errorf("not_applicable_reached must not be negative")
	}
	for _, p := range f.Provisional.counts() {
		if p.n < 0 {
			return nil, fmt.Errorf("%s must not be negative", p.name)
		}
	}
	if f.SetOn == "" {
		return nil, fmt.Errorf("set_on is required")
	}
	return &f, nil
}

// provisionalCount is one recorded number with the rule it rests on, for the
// breach message.
type provisionalCount struct {
	name string
	n    int
	rule string
}

func (p TraceProvisional) counts() []provisionalCount {
	return []provisionalCount{
		{"self_transition_by_effect_only", p.SelfTransitionByEffectOnly, "a self arrow is read from the row staying put while the pass had an effect"},
		{"self_arrow_window_rows", p.SelfArrowWindowRows, "a row keyed on a self arrow in the boundary or after window has no write a trace can show"},
		{"boundary_same_destination_only", p.BoundarySameDestinationOnly, "a boundary tick in which the row's own event fires an arrow to the same destination is not a witness"},
		{"boundary_redirect_only", p.BoundaryRedirectOnly, "a boundary tick in which the row left for the decided state without walking the keyed arrow counts"},
		{"after_late_only", p.AfterLateOnly, "an after-window witness counts when the arrow fired more than one tick earlier"},
		{"later_tick_move_only", p.LaterTickMoveOnly, "a move to the decided state within five clock-only ticks of the event counts"},
		{"mixed_loose_only", p.MixedLooseOnly, "a row resting on more than one of the loose readings counts"},
	}
}

// Breaches compares a count with its floor and returns one message per
// number that breaks it: a proven count under the floor, and a provisional
// count that differs from the recorded one in either direction. A proven
// count above the floor is clean; the caller reports it so the floor can be
// raised.
func (f *TraceFloor) Breaches(c TraceCount) []string {
	var out []string
	if c.Proven < f.Proven {
		out = append(out, fmt.Sprintf("the traces prove %d rows, floor %d (-%d); the floor only goes up, so restore the proof this change took away or record the decision that removed it",
			c.Proven, f.Proven, f.Proven-c.Proven))
	}
	want, got := f.Provisional.counts(), c.Provisional.counts()
	for i := range want {
		if want[i].n == got[i].n {
			continue
		}
		out = append(out, fmt.Sprintf("%s: %d rows, floor file says %d; this count rests on a provisional rule (%s), so record the rows that moved in the floor file with the change that moved them",
			want[i].name, got[i].n, want[i].n, want[i].rule))
	}
	return out
}

// NotApplicableBreach compares the n/a cells the goldens reach with the
// recorded number and returns one message when more are reached than the
// floor allows; equal or fewer is clean, and the caller reports a lower
// count so the number can be lowered.
func (f *TraceFloor) NotApplicableBreach(reached int) string {
	if reached <= f.NotApplicableReached {
		return ""
	}
	return fmt.Sprintf("%d n/a cells are reached by a golden, floor %d (+%d); the number only goes down, so decide the cells this change reached or move the scenario off them",
		reached, f.NotApplicableReached, reached-f.NotApplicableReached)
}
