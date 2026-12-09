package rolloutspec

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"sigs.k8s.io/yaml"
)

// familyNamePattern is the shape of a family file's stem under the split
// record directories: lower-case words and numbers joined by hyphens.
var familyNamePattern = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// KnownInvariantClasses is a replay lane's record of the finding classes
// its invariant gate allows. Each class carries one line saying what it
// means and the scenarios the goldens show it in, so the gate fails on a
// class seen in a scenario the record does not list for it, and on a
// listed scenario that no longer shows the class: the record states what
// the corpus shows, scenario by scenario, and allows nothing wider.
//
// Every file of a record directory has this shape and holds a part of the
// record. A family file lists scenarios and may leave a means line to
// shared.yaml. The file shared.yaml holds means lines and lists no
// scenario.
type KnownInvariantClasses struct {
	// Readings explain the invariant readings the classes refine: the part
	// of a class before its first bracket (I1/below-floor for
	// I1/below-floor[Failed]).
	Readings []KnownReading `json:"readings"`
	Classes  []KnownClass   `json:"classes"`
}

// KnownReading is one invariant reading and what its findings mean in
// general; the classes under it say what each shape of finding means.
type KnownReading struct {
	Reading string `json:"reading"`
	Means   string `json:"means"`
}

// KnownClass is one finding class, what it means, and the scenarios the
// corpus shows it in.
type KnownClass struct {
	Class     string   `json:"class"`
	Means     string   `json:"means"`
	Scenarios []string `json:"scenarios"`
}

// ClassFinding is one finding of an invariant gate: its class and the
// scenario and tick it was made in.
type ClassFinding struct {
	Class    string
	Scenario string
	Tick     int
}

// scenarioName is the shape of a scenario file stem.
var scenarioName = regexp.MustCompile(`^[A-Za-z0-9]+(-[A-Za-z0-9]+)*$`)

// sharedKnownClasses is the stem of the file that holds a record
// directory's shared means lines. No family takes the name.
const sharedKnownClasses = "shared"

// knownClassesHeader is written at the top of a family file.
const knownClassesHeader = `# This file lists finding classes of the operator invariants over this
# lane's replay corpus. This directory holds one file per family, and the
# lane reads them together as one record. Under each class stand the
# scenarios of this family that the goldens show the class in. The
# lane's invariant test fails on a finding whose class is not listed. It
# fails on a class seen in a scenario not listed under it, and on a listed
# scenario the class no longer shows. So the record states what the corpus
# shows and allows nothing wider. A scenario is listed by one family file.
# A class this file alone lists carries its means line here, one line
# saying what the class means. The file shared.yaml holds the means line
# of every reading and of every class more than one family file lists. The
# flag -update-known-classes on that test rewrites the scenario lists from
# a run, each family's in its own file. A scenario no file lists goes to
# the family that the flag -known-classes-family names. The means lines
# are written by hand. A change to a file here is a change in what the
# engine does on those scenarios, and the pull request explains it.
`

// knownClassesCopiesHeader is written at the top of a family file that
// holds a readings block. Such a file repeats the means line of every
// reading and class it lists, and its header describes those copies.
const knownClassesCopiesHeader = `# Finding classes of the operator invariants over this lane's replay
# corpus, kept as one file per family under this directory and read
# together as one record: for each class, one line saying what the class
# means and the scenarios of this family the goldens show it in. The
# lane's invariant test fails on a finding whose class is not listed, on a
# class seen in a scenario not listed under it, and on a listed scenario
# the class no longer shows, so the record states what the corpus shows
# and allows nothing wider. A scenario is listed by one family file; a
# class or reading the files share carries the same means line in each.
# -update-known-classes on that test rewrites the scenario lists from a
# run, each family's in its own file, a scenario no file lists going to
# the family -known-classes-family names; the means lines are written by
# hand. A change to a file here is a change in what the engine does on
# those scenarios, which the pull request explains.
`

// sharedKnownClassesHeader is written at the top of shared.yaml.
const sharedKnownClassesHeader = `# This file holds means lines of the finding classes that the family files
# of this directory list. The lane reads it with those files as one
# record. It says what every invariant reading means. A reading is a class
# up to its first bracket. It also says what a class means once more than
# one family file lists the class. A class one family file alone lists
# keeps its means line in that file. The line moves here when a second
# file lists the class. The lane's invariant test reads the sentence
# written here. A family file may carry its own copy of a line kept here.
# That copy is not read, whatever it says. The lines are written by hand.
# The flag -update-known-classes on the lane's invariant test rewrites the
# scenario lists of the family files and changes no sentence here.
`

// ReadingOf is the reading a class refines: the class up to its first
// bracket, or the whole class when it has none.
func ReadingOf(class string) string {
	if i := strings.Index(class, "["); i >= 0 {
		return class[:i]
	}
	return class
}

// loadKnownClassesFile reads one file of a record directory and holds it
// to the form of its kind, a family file or shared.yaml.
func loadKnownClassesFile(path string, check func(*KnownInvariantClasses) error) (*KnownInvariantClasses, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: known classes: %w", err)
	}
	k, err := parseKnownClassesFile(data, check)
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: %s: %w", path, err)
	}
	return k, nil
}

func parseKnownClassesFile(data []byte, check func(*KnownInvariantClasses) error) (*KnownInvariantClasses, error) {
	var k KnownInvariantClasses
	if err := yaml.UnmarshalStrict(data, &k); err != nil {
		return nil, err
	}
	if err := check(&k); err != nil {
		return nil, err
	}
	return &k, nil
}

// checkFamilyFile is what a family file must satisfy to be read. It names
// every reading and class once. Every class lists its scenarios, each a
// well-formed name listed once. The check asks for no means line, because
// the directory knows which file keeps the line of each class.
func checkFamilyFile(k *KnownInvariantClasses) error {
	if err := k.checkNamedOnce(); err != nil {
		return err
	}
	for _, c := range k.Classes {
		if err := c.checkScenarios(); err != nil {
			return err
		}
	}
	return nil
}

// checkSharedFile is what shared.yaml must satisfy to be read: every
// reading and class named once with its means line, and no scenario.
func checkSharedFile(k *KnownInvariantClasses) error {
	if err := k.checkNamedOnce(); err != nil {
		return err
	}
	for _, r := range k.Readings {
		if r.Means == "" {
			return fmt.Errorf("reading %s has no means line", r.Reading)
		}
	}
	for _, c := range k.Classes {
		switch {
		case c.Means == "":
			return fmt.Errorf("class %s has no means line", c.Class)
		case len(c.Scenarios) > 0:
			return fmt.Errorf("class %s lists a scenario; a scenario is listed by its family's file", c.Class)
		}
	}
	return nil
}

func (k *KnownInvariantClasses) checkNamedOnce() error {
	readings := map[string]bool{}
	for _, r := range k.Readings {
		switch {
		case r.Reading == "":
			return errors.New("a reading has no name")
		case readings[r.Reading]:
			return fmt.Errorf("reading %s is listed twice", r.Reading)
		}
		readings[r.Reading] = true
	}
	classes := map[string]bool{}
	for _, c := range k.Classes {
		switch {
		case c.Class == "":
			return errors.New("a class has no name")
		case classes[c.Class]:
			return fmt.Errorf("class %s is listed twice", c.Class)
		}
		classes[c.Class] = true
	}
	return nil
}

func (c KnownClass) checkScenarios() error {
	if len(c.Scenarios) == 0 {
		return fmt.Errorf("class %s names no scenario", c.Class)
	}
	seen := map[string]bool{}
	for _, s := range c.Scenarios {
		if !scenarioName.MatchString(s) {
			return fmt.Errorf("class %s lists %q, which is not a scenario name", c.Class, s)
		}
		if seen[s] {
			return fmt.Errorf("class %s lists scenario %s twice", c.Class, s)
		}
		seen[s] = true
	}
	return nil
}

// Means is what the record says a class means, when it lists the class.
func (k *KnownInvariantClasses) Means(class string) (string, bool) {
	for _, c := range k.Classes {
		if c.Class == class {
			return c.Means, true
		}
	}
	return "", false
}

// readingMeans is what the record says a reading means, when it explains
// the reading.
func (k *KnownInvariantClasses) readingMeans(reading string) (string, bool) {
	for _, r := range k.Readings {
		if r.Reading == reading {
			return r.Means, true
		}
	}
	return "", false
}

// UnknownScenarios lists the record's scenario names that isScenario does
// not know: a name that was renamed or removed allows nothing and is an
// error in the record.
func (k *KnownInvariantClasses) UnknownScenarios(isScenario func(string) bool) []string {
	var out []string
	for _, c := range k.Classes {
		for _, s := range c.Scenarios {
			if !isScenario(s) {
				out = append(out, fmt.Sprintf("class %s lists %s, which is not a scenario of this lane", c.Class, s))
			}
		}
	}
	return out
}

// ScenariosByClass lists the walks on which the record accepts each finding.
func (k *KnownInvariantClasses) ScenariosByClass() map[string]map[string]bool {
	allowed := map[string]map[string]bool{}
	for _, c := range k.Classes {
		allowed[c.Class] = map[string]bool{}
		for _, s := range c.Scenarios {
			allowed[c.Class][s] = true
		}
	}
	return allowed
}

// Breaches compares a run's findings with the record and lists, in plain
// words, every finding the record does not allow and every record entry
// the run no longer bears out: a class outside the record, a class seen in
// a scenario not listed for it, a listed scenario that no longer shows the
// class, and a class or reading with no means line.
func (k *KnownInvariantClasses) Breaches(findings []ClassFinding) []string {
	seen := ticksByClassAndScenario(findings)
	allowed := k.ScenariosByClass()
	var out []string
	for _, class := range sortedKeys(seen) {
		for _, scenario := range sortedKeys(seen[class]) {
			where := fmt.Sprintf("class %s on scenario %s (tick %s)", class, scenario, tickList(seen[class][scenario]))
			if _, listed := allowed[class]; !listed {
				out = append(out, where+" is not in the record")
			} else if !allowed[class][scenario] {
				out = append(out, where+" is in the record, but not for this scenario")
			}
		}
	}
	for _, c := range k.Classes {
		if c.Means == "" {
			out = append(out, fmt.Sprintf("class %s has no means line; write what the class means", c.Class))
		}
		for _, s := range c.Scenarios {
			if len(seen[c.Class][s]) == 0 {
				out = append(out, fmt.Sprintf("class %s lists scenario %s, which no longer shows it", c.Class, s))
			}
		}
	}
	for _, r := range k.Readings {
		if r.Means == "" {
			out = append(out, fmt.Sprintf("reading %s has no means line; write what its findings mean", r.Reading))
		}
	}
	return out
}

// replaceScenarios rewrites a family file's scenario lists from the
// findings a run made on the family's scenarios. Every class the run shows
// lists the scenarios it was seen in, and a class the run does not show
// leaves the file. The file keeps the line it carries for a class that
// stays. A file that holds a readings block repeats the lines it uses. In
// such a file a class or reading with no line takes a copy of the line
// shared holds. In any other file a class the file gains comes with no
// line.
func (k *KnownInvariantClasses) replaceScenarios(findings []ClassFinding, shared *KnownInvariantClasses) {
	repeats := len(k.Readings) > 0
	classLine := map[string]string{}
	for _, c := range k.Classes {
		classLine[c.Class] = c.Means
	}
	readingLine := map[string]string{}
	for _, r := range k.Readings {
		readingLine[r.Reading] = r.Means
	}
	seen := ticksByClassAndScenario(findings)
	k.Classes, k.Readings = nil, nil
	refined := map[string]bool{}
	for _, class := range sortedKeys(seen) {
		means := classLine[class]
		if means == "" && repeats {
			means, _ = shared.Means(class)
		}
		k.Classes = append(k.Classes, KnownClass{Class: class, Means: means, Scenarios: sortedKeys(seen[class])})
		refined[ReadingOf(class)] = true
	}
	if !repeats {
		return
	}
	for _, reading := range sortedKeys(refined) {
		line := readingLine[reading]
		if line == "" {
			line, _ = shared.readingMeans(reading)
		}
		if line != "" {
			k.Readings = append(k.Readings, KnownReading{Reading: reading, Means: line})
		}
	}
}

// renderFamily writes a family file as it is kept. The header comes
// first, then the readings block when the file holds one, then the classes
// in name order. Each class has the means line the file carries for it and
// its scenarios in name order. Two renders of one file are byte-identical.
func (k *KnownInvariantClasses) renderFamily() []byte {
	var b bytes.Buffer
	if len(k.Readings) > 0 {
		b.WriteString(knownClassesCopiesHeader)
		renderReadings(&b, k.Readings)
	} else {
		b.WriteString(knownClassesHeader)
	}
	b.WriteString("classes:\n")
	for _, c := range sortedClasses(k.Classes) {
		fmt.Fprintf(&b, "  - class: %s\n", strconv.Quote(c.Class))
		if c.Means != "" {
			fmt.Fprintf(&b, "    means: %s\n", strconv.Quote(c.Means))
		}
		b.WriteString("    scenarios:\n")
		scenarios := append([]string(nil), c.Scenarios...)
		sort.Strings(scenarios)
		for _, s := range scenarios {
			fmt.Fprintf(&b, "      - %s\n", s)
		}
	}
	return b.Bytes()
}

// renderShared writes shared.yaml as it is kept: the header, the readings
// in name order, then the classes in name order, each with its means line.
func (k *KnownInvariantClasses) renderShared() []byte {
	var b bytes.Buffer
	b.WriteString(sharedKnownClassesHeader)
	renderReadings(&b, k.Readings)
	b.WriteString("classes:\n")
	for _, c := range sortedClasses(k.Classes) {
		fmt.Fprintf(&b, "  - class: %s\n    means: %s\n", strconv.Quote(c.Class), strconv.Quote(c.Means))
	}
	return b.Bytes()
}

func renderReadings(b *bytes.Buffer, readings []KnownReading) {
	b.WriteString("readings:\n")
	for _, r := range sortedReadings(readings) {
		fmt.Fprintf(b, "  - reading: %s\n    means: %s\n", strconv.Quote(r.Reading), strconv.Quote(r.Means))
	}
}

func sortedReadings(in []KnownReading) []KnownReading {
	out := append([]KnownReading(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Reading < out[j].Reading })
	return out
}

func sortedClasses(in []KnownClass) []KnownClass {
	out := append([]KnownClass(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Class < out[j].Class })
	return out
}

// ticksByClassAndScenario groups findings: class, then scenario, then the
// ticks in order of appearance.
func ticksByClassAndScenario(findings []ClassFinding) map[string]map[string][]int {
	out := map[string]map[string][]int{}
	for _, f := range findings {
		if out[f.Class] == nil {
			out[f.Class] = map[string][]int{}
		}
		out[f.Class][f.Scenario] = append(out[f.Class][f.Scenario], f.Tick)
	}
	return out
}

// tickList spells ticks as "7" or "2, 3, 5".
func tickList(ticks []int) string {
	sorted := append([]int(nil), ticks...)
	sort.Ints(sorted)
	parts := make([]string, 0, len(sorted))
	for i, tick := range sorted {
		if i > 0 && tick == sorted[i-1] {
			continue
		}
		parts = append(parts, strconv.Itoa(tick))
	}
	return strings.Join(parts, ", ")
}

// KnownClassesDir is a lane's record kept under one directory and read as
// one record: one file per family, and shared.yaml. A family file lists
// its family's scenarios under every class they show, and a scenario is
// listed by one family file. The file shared.yaml holds the means line of
// every reading and of every class more than one family file lists. A
// class one family file alone lists keeps its means line in that file.
// One sentence is written in one file, so rewording it edits one line.
type KnownClassesDir struct {
	Dir    string
	Shared *KnownInvariantClasses            // shared.yaml: means lines, no scenario
	Files  map[string]*KnownInvariantClasses // by family, the file's stem
}

// LoadKnownInvariantClassesDir reads and checks shared.yaml and every
// family file under dir, each on its own and all of them as one record. A
// missing directory is an empty record.
func LoadKnownInvariantClassesDir(dir string) (*KnownClassesDir, error) {
	matches, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, fmt.Errorf("rolloutspec: known classes: %w", err)
	}
	d := &KnownClassesDir{Dir: dir, Shared: &KnownInvariantClasses{}, Files: map[string]*KnownInvariantClasses{}}
	for _, file := range matches {
		family := strings.TrimSuffix(filepath.Base(file), ".yaml")
		if family == sharedKnownClasses {
			if d.Shared, err = loadKnownClassesFile(file, checkSharedFile); err != nil {
				return nil, err
			}
			continue
		}
		if !familyNamePattern.MatchString(family) {
			return nil, fmt.Errorf("rolloutspec: known classes: %s is not named after a family (<family>.yaml)", file)
		}
		k, err := loadKnownClassesFile(file, checkFamilyFile)
		if err != nil {
			return nil, err
		}
		d.Files[family] = k
	}
	if _, err := d.Merged(); err != nil {
		return nil, err
	}
	return d, nil
}

// Families lists the family files in name order.
func (d *KnownClassesDir) Families() []string {
	return sortedKeys(d.Files)
}

// File is the path of a family's file.
func (d *KnownClassesDir) File(family string) string {
	return filepath.Join(d.Dir, family+".yaml")
}

// SharedFile is the path of the file that holds the shared means lines.
func (d *KnownClassesDir) SharedFile() string {
	return d.File(sharedKnownClasses)
}

// FamilyOf is the family whose file lists the scenario, "" when none does.
func (d *KnownClassesDir) FamilyOf(scenario string) string {
	return d.familyIndex()[scenario]
}

func (d *KnownClassesDir) familyIndex() map[string]string {
	index := map[string]string{}
	for _, family := range d.Families() {
		for _, c := range d.Files[family].Classes {
			for _, s := range c.Scenarios {
				index[s] = family
			}
		}
	}
	return index
}

// Merged is the directory read as one record. Every class has the
// scenarios of every family file that lists it, and one means line. Every
// reading those classes refine has the line shared.yaml holds. The means
// line of a class is the one in shared.yaml, whatever a copy in a family
// file says. A class shared.yaml does not hold is read from the family
// files that list it. Merged refuses a scenario two files list, a class
// whose means line is missing or worded in two ways, and a reading
// shared.yaml does not hold. One error names all of them.
func (d *KnownClassesDir) Merged() (*KnownInvariantClasses, error) {
	out, carried, problems := d.listings()
	explained := map[string]bool{}
	for i := range out.Classes {
		c := &out.Classes[i]
		means, problem := d.classMeans(c.Class, carried[c.Class])
		if problem != "" {
			problems = append(problems, problem)
		}
		c.Means = means
		reading := ReadingOf(c.Class)
		if explained[reading] {
			continue
		}
		explained[reading] = true
		line, held := d.Shared.readingMeans(reading)
		if !held {
			problems = append(problems, fmt.Sprintf("reading %s has no means line in %s.yaml, which holds the line of every reading: write there what its findings mean (class %s refines it)",
				reading, sharedKnownClasses, c.Class))
			continue
		}
		out.Readings = append(out.Readings, KnownReading{Reading: reading, Means: line})
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("rolloutspec: known classes under %s:\n  %s", d.Dir, strings.Join(problems, "\n  "))
	}
	return out, nil
}

// familyLine is the means line one family file carries for a class it
// lists, "" when the file carries none.
type familyLine struct{ family, means string }

// listings gathers the family files in name order. It returns every class
// with the scenarios of every file that lists it, and the line each of
// those files carries for the class. It also returns a problem for every
// scenario two files list.
func (d *KnownClassesDir) listings() (*KnownInvariantClasses, map[string][]familyLine, []string) {
	out := &KnownInvariantClasses{}
	classAt := map[string]int{}
	carried := map[string][]familyLine{}
	listedBy := map[string][]string{}
	for _, family := range d.Families() {
		for _, c := range d.Files[family].Classes {
			i, seen := classAt[c.Class]
			if !seen {
				i = len(out.Classes)
				classAt[c.Class] = i
				out.Classes = append(out.Classes, KnownClass{Class: c.Class})
			}
			carried[c.Class] = append(carried[c.Class], familyLine{family: family, means: c.Means})
			out.Classes[i].Scenarios = append(out.Classes[i].Scenarios, c.Scenarios...)
			for _, s := range c.Scenarios {
				if files := listedBy[s]; len(files) == 0 || files[len(files)-1] != d.File(family) {
					listedBy[s] = append(files, d.File(family))
				}
			}
		}
	}
	var problems []string
	for _, s := range sortedKeys(listedBy) {
		if files := listedBy[s]; len(files) > 1 {
			problems = append(problems, fmt.Sprintf("scenario %s is listed by %s; a scenario belongs to one family", s, andList(files)))
		}
	}
	return out, carried, problems
}

// classMeans is the means line the record reads for a class, or what is
// wrong in plain words. The argument carried holds the line each family
// file that lists the class carries for it. The line in shared.yaml is
// read when it holds one. Without it, one file that alone lists the class
// carries the line. Several files that list the class load when each
// carries the line in the same words, and Report then asks to move it.
// Two wordings fail, and so does a listing file with no line. The message
// says to move one sentence into shared.yaml.
func (d *KnownClassesDir) classMeans(class string, carried []familyLine) (means, problem string) {
	if line, held := d.Shared.Means(class); held {
		return line, ""
	}
	shared := sharedKnownClasses + ".yaml"
	var files, carriers []string
	wordings := map[string]bool{}
	for _, line := range carried {
		files = append(files, line.family+".yaml")
		if line.means != "" {
			carriers = append(carriers, line.family+".yaml")
			wordings[line.means] = true
		}
	}
	switch {
	case len(wordings) > 1:
		return "", fmt.Sprintf("class %s is worded differently in %s: move one sentence into %s, where a class that several family files list keeps its means line",
			class, andList(carriers), shared)
	case len(carriers) == len(files):
		return carried[0].means, ""
	case len(files) == 1:
		return "", fmt.Sprintf("class %s has no means line: %s alone lists it, so write the line there, under the class name", class, files[0])
	case len(carriers) == 0:
		return "", fmt.Sprintf("class %s is listed by %s and no file says what it means: write its means line in %s", class, andList(files), shared)
	}
	return "", fmt.Sprintf("class %s is listed by %s: move its means line from %s into %s, where a class that several family files list keeps its means line",
		class, andList(files), carriers[0], shared)
}

// andList spells names as "a", "a and b" or "a, b and c".
func andList(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

// Report lists what the directory holds beside the record it reads, for a
// person to tidy by hand. The first list, decide, holds the lines that
// need a decision. A family file's line that differs from the sentence in
// shared.yaml is one. So is a class that several family files carry and
// shared.yaml does not hold, and a line of shared.yaml that nothing uses.
// The second list, copies, holds the plain copies. Each is a family file's
// line that repeats the sentence in shared.yaml.
func (d *KnownClassesDir) Report() (decide, copies []string) {
	shared := sharedKnownClasses + ".yaml"
	for _, family := range d.Families() {
		differ, plain := d.copiesIn(family)
		decide = append(decide, differ...)
		copies = append(copies, plain...)
	}
	_, carried, _ := d.listings()
	refined := map[string]bool{}
	for _, class := range sortedKeys(carried) {
		refined[ReadingOf(class)] = true
		if note := d.lineToMove(class, carried[class]); note != "" {
			decide = append(decide, note)
		}
	}
	for _, c := range sortedClasses(d.Shared.Classes) {
		if len(carried[c.Class]) == 0 {
			decide = append(decide, fmt.Sprintf("%s: class %s is listed by no family file", shared, c.Class))
		}
	}
	for _, r := range sortedReadings(d.Shared.Readings) {
		if !refined[r.Reading] {
			decide = append(decide, fmt.Sprintf("%s: reading %s is refined by no listed class", shared, r.Reading))
		}
	}
	return decide, copies
}

// copiesIn lists the means lines of a family's file that the record does
// not read, the readings first. The list plain holds the lines that
// repeat the sentence in shared.yaml, and differ holds the others.
func (d *KnownClassesDir) copiesIn(family string) (differ, plain []string) {
	file, shared := family+".yaml", sharedKnownClasses+".yaml"
	for _, r := range sortedReadings(d.Files[family].Readings) {
		line, held := d.Shared.readingMeans(r.Reading)
		note := fmt.Sprintf("%s: reading %s is a copy", file, r.Reading)
		switch {
		case !held:
			differ = append(differ, fmt.Sprintf("%s: reading %s is not in %s, and no listed class refines it", file, r.Reading, shared))
		case line != r.Means:
			differ = append(differ, note+", worded differently from "+shared)
		default:
			plain = append(plain, note)
		}
	}
	for _, c := range sortedClasses(d.Files[family].Classes) {
		line, held := d.Shared.Means(c.Class)
		if !held || c.Means == "" {
			continue
		}
		note := fmt.Sprintf("%s: class %s is a copy", file, c.Class)
		if line != c.Means {
			differ = append(differ, note+", worded differently from "+shared)
			continue
		}
		plain = append(plain, note)
	}
	return differ, plain
}

// lineToMove says that the means line of a class belongs in shared.yaml.
// It answers for a class that several family files list and shared.yaml
// does not hold, and "" for any other class.
func (d *KnownClassesDir) lineToMove(class string, carried []familyLine) string {
	if _, held := d.Shared.Means(class); held || len(carried) < 2 {
		return ""
	}
	files := make([]string, 0, len(carried))
	for _, line := range carried {
		files = append(files, line.family+".yaml")
	}
	return fmt.Sprintf("%s: class %s is in each file and not in %s.yaml; move its means line there", strings.Join(files, ", "), class, sharedKnownClasses)
}

// DropCopies removes from a family's file the means lines the record does
// not read: its readings block, and its line for every class shared.yaml
// holds.
func (d *KnownClassesDir) DropCopies(family string) error {
	if family == sharedKnownClasses {
		return fmt.Errorf("rolloutspec: known classes: %s.yaml holds the shared means lines and has no copy to drop; name a family", sharedKnownClasses)
	}
	k, has := d.Files[family]
	if !has {
		return fmt.Errorf("rolloutspec: known classes: %s has no family file %s.yaml", d.Dir, family)
	}
	k.Readings = nil
	for i := range k.Classes {
		if _, held := d.Shared.Means(k.Classes[i].Class); held {
			k.Classes[i].Means = ""
		}
	}
	return nil
}

// Replace rewrites the scenario lists from a run's findings, each family's
// in its own file. A finding on a scenario a file lists goes to that file.
// One on a scenario no file lists goes to newFamily, which the caller
// names when the run shows such a scenario. A family with no file gets
// one. Replace writes no new sentence. A file with a readings block takes
// copies of lines shared.yaml holds, as replaceScenarios describes. Merged
// then names every line to write by hand and the file that takes it.
func (d *KnownClassesDir) Replace(findings []ClassFinding, newFamily string) error {
	if newFamily == sharedKnownClasses {
		return fmt.Errorf("rolloutspec: known classes: %s.yaml holds the shared means lines and lists no scenario; name a family", sharedKnownClasses)
	}
	family := d.familyIndex()
	byFamily := map[string][]ClassFinding{}
	unlisted := map[string]bool{}
	for _, f := range findings {
		name, listed := family[f.Scenario]
		if !listed {
			if newFamily == "" {
				unlisted[f.Scenario] = true
				continue
			}
			name = newFamily
		}
		byFamily[name] = append(byFamily[name], f)
	}
	if len(unlisted) > 0 {
		return fmt.Errorf("rolloutspec: known classes: %d scenario(s) show a class and no family file under %s lists them: %s; name the family file that takes them",
			len(unlisted), d.Dir, strings.Join(sortedKeys(unlisted), ", "))
	}
	if _, has := d.Files[newFamily]; len(byFamily[newFamily]) > 0 && !has {
		if !familyNamePattern.MatchString(newFamily) {
			return fmt.Errorf("rolloutspec: known classes: %q is not a family name", newFamily)
		}
		d.Files[newFamily] = &KnownInvariantClasses{}
	}
	for name, k := range d.Files {
		k.replaceScenarios(byFamily[name], d.Shared)
	}
	return nil
}

// Save writes shared.yaml and every family file in their rendered forms.
func (d *KnownClassesDir) Save() error {
	if err := os.MkdirAll(d.Dir, 0o755); err != nil {
		return fmt.Errorf("rolloutspec: known classes: %w", err)
	}
	if err := writeKnownClassesFile(d.SharedFile(), d.Shared.renderShared()); err != nil {
		return err
	}
	for _, family := range d.Families() {
		if err := writeKnownClassesFile(d.File(family), d.Files[family].renderFamily()); err != nil {
			return err
		}
	}
	return nil
}

func writeKnownClassesFile(path string, rendered []byte) error {
	if err := os.WriteFile(path, rendered, 0o644); err != nil {
		return fmt.Errorf("rolloutspec: known classes: %w", err)
	}
	return nil
}
