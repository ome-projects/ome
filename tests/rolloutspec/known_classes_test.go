package rolloutspec

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

var dropKnownClassCopies = flag.String("drop-known-class-copies", "",
	"the families, comma-separated, whose files under the Instance lane's known-invariant-classes/ lose the means lines the record does not read")

// sharedLines is a directory's shared.yaml: two readings, and the one
// class both family fixtures list.
const sharedLines = `readings:
  - reading: "I1/below-floor"
    means: "the pods missing from the serving minimum were lost, never drained by choice"
  - reading: "I4/podcount-differs"
    means: "the published count is the pass's starting pod set"
classes:
  - class: "I1/below-floor[Failed]"
    means: "a crashed pod on a held revision stays Failed"
`

// corpusFamily is a family file: it lists the shared class with no line of
// its own, and carries the line of the class it alone lists.
const corpusFamily = `classes:
  - class: "I1/below-floor[Failed]"
    scenarios:
      - T-failed-retry
      - held-crash-load-move
  - class: "I4/podcount-differs[Ready]"
    means: "a force delete this pass; the count trails by one pass"
    scenarios:
      - node-lost-force-delete
`

// familyA is a second family's file: it lists the shared class in a
// scenario of its own.
const familyA = `classes:
  - class: "I1/below-floor[Failed]"
    scenarios:
      - family-a-crash-walk
`

// familyACopies is the same family's file in the form that repeats the
// shared lines, each in a wording of its own.
const familyACopies = `readings:
  - reading: "I1/below-floor"
    means: "the reading as this file words it"
classes:
  - class: "I1/below-floor[Failed]"
    means: "the class as this file words it"
    scenarios:
      - family-a-crash-walk
`

// surgeClass is a shared.yaml entry for a class no fixture above lists.
const surgeClass = "  - class: \"I4/podcount-differs[Surge]\"\n    means: \"the surge made its pod this pass\"\n"

// recordDir writes one file per name into a scratch directory, shared.yaml
// under the name "shared" and a family's file under its family, and loads
// the directory.
func recordDir(t *testing.T, files map[string]string) (*KnownClassesDir, error) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "known-invariant-classes")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(dir, name+".yaml"), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return LoadKnownInvariantClassesDir(dir)
}

// loadedRecordDir is recordDir for files that must load, with the record
// they read as.
func loadedRecordDir(t *testing.T, files map[string]string) (*KnownClassesDir, *KnownInvariantClasses) {
	t.Helper()
	d, err := recordDir(t, files)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	record, err := d.Merged()
	if err != nil {
		t.Fatalf("read as one record: %v", err)
	}
	return d, record
}

// wantRefusal fails the test unless err names every one of the wants.
func wantRefusal(t *testing.T, err error, wants ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("loaded; want a refusal naming %q", wants)
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %q:\n%v", want, err)
		}
	}
}

func TestKnownClassesRecordSaysWhatAClassMeans(t *testing.T) {
	_, record := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily})
	if got := len(record.Classes); got != 2 {
		t.Fatalf("classes: got %d, want 2", got)
	}
	if means, ok := record.Means("I1/below-floor[Failed]"); !ok || !strings.HasPrefix(means, "a crashed pod") {
		t.Fatalf("Means of the class shared.yaml explains: got %q, %v", means, ok)
	}
	if means, ok := record.Means("I4/podcount-differs[Ready]"); !ok || !strings.HasPrefix(means, "a force delete") {
		t.Fatalf("Means of the class one file alone lists: got %q, %v", means, ok)
	}
	if _, ok := record.Means("I3/overdue-unexplained[Update/Surge]"); ok {
		t.Fatalf("Means answered for a class the record does not list")
	}
	for class, want := range map[string]string{
		"I1/below-floor[Failed]":                      "I1/below-floor",
		"I5/two-owners[Create,Update][Failed>Ready]":  "I5/two-owners",
		"ceiling/live-pods-over[maxSurge][Ready]":     "ceiling/live-pods-over",
		"R/traffic-moves-after-completed-close":       "R/traffic-moves-after-completed-close",
		"I4/podcount-differs[Update/GangSurgeTarget]": "I4/podcount-differs",
	} {
		if got := ReadingOf(class); got != want {
			t.Errorf("ReadingOf(%s) = %s, want %s", class, got, want)
		}
	}
}

func TestKnownClassFilesRefuseAMalformedFile(t *testing.T) {
	sharedClass := "    means: \"a crashed pod on a held revision stays Failed\"\n"
	for name, tc := range map[string]struct{ file, old, new, want string }{
		"a class a family file lists twice":   {"corpus", `class: "I4/podcount-differs[Ready]"`, `class: "I1/below-floor[Failed]"`, "is listed twice"},
		"a scenario listed twice":             {"corpus", "      - held-crash-load-move\n", "      - held-crash-load-move\n      - T-failed-retry\n", "lists scenario T-failed-retry twice"},
		"a name that is not a scenario":       {"corpus", "      - T-failed-retry\n", "      - T-failed-retry\n      - 'a scenario with spaces'\n", "is not a scenario name"},
		"a class with no scenario":            {"corpus", "    scenarios:\n      - node-lost-force-delete\n", "    scenarios: []\n", "names no scenario"},
		"a field a family file does not hold": {"corpus", "    scenarios:\n      - node-lost-force-delete\n", "    scenarios:\n      - node-lost-force-delete\n    ticks: [1]\n", "ticks"},
		"a shared class with no means line":   {"shared", sharedClass, "    means: \"\"\n", "class I1/below-floor[Failed] has no means line"},
		"a shared reading with no means line": {"shared", `means: "the published count is the pass's starting pod set"`, `means: ""`, "reading I4/podcount-differs has no means line"},
		"a shared reading listed twice":       {"shared", `reading: "I4/podcount-differs"`, `reading: "I1/below-floor"`, "reading I1/below-floor is listed twice"},
		"a scenario listed in shared.yaml":    {"shared", sharedClass, sharedClass + "    scenarios:\n      - T-failed-retry\n", "lists a scenario"},
		"a field shared.yaml does not hold":   {"shared", sharedClass, sharedClass + "    ticks: [1]\n", "ticks"},
	} {
		t.Run(name, func(t *testing.T) {
			files := map[string]string{"shared": sharedLines, "corpus": corpusFamily}
			if !strings.Contains(files[tc.file], tc.old) {
				t.Fatalf("the fixture lacks %q", tc.old)
			}
			files[tc.file] = strings.Replace(files[tc.file], tc.old, tc.new, 1)
			_, err := recordDir(t, files)
			wantRefusal(t, err, tc.want)
		})
	}
}

func TestKnownClassesBreachesNameTheScenarioTickAndClass(t *testing.T) {
	_, k := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily})
	findings := []ClassFinding{
		{Class: "I1/below-floor[Failed]", Scenario: "held-crash-load-move", Tick: 17},
		{Class: "I1/below-floor[Failed]", Scenario: "T-failed-retry", Tick: 3},
		{Class: "I4/podcount-differs[Ready]", Scenario: "node-lost-force-delete", Tick: 4},
	}
	if got := k.Breaches(findings); len(got) != 0 {
		t.Fatalf("a run that matches the record: %v", got)
	}
	findings = append(findings,
		ClassFinding{Class: "I1/below-floor[Failed]", Scenario: "surge-crash-rolled-back", Tick: 6},
		ClassFinding{Class: "I1/below-floor[Failed]", Scenario: "surge-crash-rolled-back", Tick: 7},
		ClassFinding{Class: "I3/overdue-unexplained[Update/Surge]", Scenario: "surge-past-deadline", Tick: 9},
	)
	findings = findings[1:] // held-crash-load-move no longer shows the class
	want := []string{
		"class I1/below-floor[Failed] on scenario surge-crash-rolled-back (tick 6, 7) is in the record, but not for this scenario",
		"class I3/overdue-unexplained[Update/Surge] on scenario surge-past-deadline (tick 9) is not in the record",
		"class I1/below-floor[Failed] lists scenario held-crash-load-move, which no longer shows it",
	}
	if got := k.Breaches(findings); !reflect.DeepEqual(got, want) {
		t.Fatalf("breaches:\n got %q\nwant %q", got, want)
	}
	unknown := k.UnknownScenarios(func(name string) bool { return name != "T-failed-retry" })
	if want := []string{"class I1/below-floor[Failed] lists T-failed-retry, which is not a scenario of this lane"}; !reflect.DeepEqual(unknown, want) {
		t.Fatalf("unknown scenarios: got %q, want %q", unknown, want)
	}
	unwritten := &KnownInvariantClasses{
		Readings: []KnownReading{{Reading: "I3/overdue-unexplained"}},
		Classes:  []KnownClass{{Class: "I3/overdue-unexplained[Update/Surge]", Scenarios: []string{"surge-past-deadline"}}},
	}
	breaches := unwritten.Breaches([]ClassFinding{{Class: "I3/overdue-unexplained[Update/Surge]", Scenario: "surge-past-deadline", Tick: 9}})
	want = []string{
		"class I3/overdue-unexplained[Update/Surge] has no means line; write what the class means",
		"reading I3/overdue-unexplained has no means line; write what its findings mean",
	}
	if !reflect.DeepEqual(breaches, want) {
		t.Fatalf("breaches of a record with no means line:\n got %q\nwant %q", breaches, want)
	}
}

func TestKnownClassesDirReadsTheFamilyFilesAsOneRecord(t *testing.T) {
	d, merged := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": familyA})
	if got := d.Families(); !reflect.DeepEqual(got, []string{"corpus", "family-a"}) {
		t.Fatalf("families: %q", got)
	}
	want := &KnownInvariantClasses{
		Readings: []KnownReading{
			{Reading: "I1/below-floor", Means: "the pods missing from the serving minimum were lost, never drained by choice"},
			{Reading: "I4/podcount-differs", Means: "the published count is the pass's starting pod set"},
		},
		Classes: []KnownClass{
			{Class: "I1/below-floor[Failed]", Means: "a crashed pod on a held revision stays Failed", Scenarios: []string{"T-failed-retry", "held-crash-load-move", "family-a-crash-walk"}},
			{Class: "I4/podcount-differs[Ready]", Means: "a force delete this pass; the count trails by one pass", Scenarios: []string{"node-lost-force-delete"}},
		},
	}
	if !reflect.DeepEqual(merged, want) {
		t.Fatalf("the record the files read as:\n got %+v\nwant %+v", merged, want)
	}
	for scenario, want := range map[string]string{"family-a-crash-walk": "family-a", "node-lost-force-delete": "corpus", "never-listed": ""} {
		if got := d.FamilyOf(scenario); got != want {
			t.Errorf("FamilyOf(%s) = %q, want %q", scenario, got, want)
		}
	}
	if decide, copies := d.Report(); len(decide)+len(copies) != 0 {
		t.Errorf("a directory with every line written once has nothing to tidy: %q %q", decide, copies)
	}
}

// A family file may repeat a line shared.yaml holds, in any wording. The
// record reads the sentence in shared.yaml, not the copy.
func TestKnownClassesDirReadsTheSharedLineWhateverACopySays(t *testing.T) {
	_, want := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": familyA})
	_, got := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": familyACopies})
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("a file with copies in another wording reads as a different record:\n got %+v\nwant %+v", got, want)
	}
	if means, _ := got.Means("I1/below-floor[Failed]"); means != "a crashed pod on a held revision stays Failed" {
		t.Fatalf("the class reads %q, not the sentence in shared.yaml", means)
	}
	if means, _ := got.readingMeans("I1/below-floor"); means != "the pods missing from the serving minimum were lost, never drained by choice" {
		t.Fatalf("the reading reads %q, not the sentence in shared.yaml", means)
	}
}

// ownLine is the line corpusFamily carries for the class it alone lists.
const ownLine = "    means: \"a force delete this pass; the count trails by one pass\"\n"

// otherWording is a line for that class in another family's words.
const otherWording = "    means: \"the same class, as another family saw it\"\n"

// movedLine is that class written in shared.yaml.
const movedLine = "  - class: \"I4/podcount-differs[Ready]\"\n    means: \"the line, moved\"\n"

// secondLister is familyA listing that class too, with the means line
// given, "" for none.
func secondLister(means string) string {
	return familyA + "  - class: \"I4/podcount-differs[Ready]\"\n" + means + "    scenarios:\n      - family-a-force-delete\n"
}

// thirdLister is a third family's file that lists that class alone, with
// the means line given, "" for none.
func thirdLister(means string) string {
	return "classes:\n  - class: \"I4/podcount-differs[Ready]\"\n" + means + "    scenarios:\n      - family-b-force-delete\n"
}

// A class one family file alone lists keeps its line there. When a second
// file lists it with no line, the refusal tells the author to move the
// line into shared.yaml.
func TestKnownClassesDirKeepsTheLineOfATwoFileClassInSharedYAML(t *testing.T) {
	corpusWithoutItsLine := strings.Replace(corpusFamily, ownLine, "", 1)
	listed := "class I4/podcount-differs[Ready] is listed by corpus.yaml and family-a.yaml"
	for name, tc := range map[string]struct {
		corpus, familyA string
		want            string
	}{
		"the second file brings no line":      {corpusFamily, secondLister(""), listed + ": move its means line from corpus.yaml into shared.yaml"},
		"no file carries the line":            {corpusWithoutItsLine, secondLister(""), listed + " and no file says what it means: write its means line in shared.yaml"},
		"the one file that lists it has none": {corpusWithoutItsLine, familyA, "class I4/podcount-differs[Ready] has no means line: corpus.yaml alone lists it, so write the line there"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := recordDir(t, map[string]string{"shared": sharedLines, "corpus": tc.corpus, "family-a": tc.familyA})
			wantRefusal(t, err, tc.want)
			// With the line in shared.yaml the same files load, and read it.
			_, record := loadedRecordDir(t, map[string]string{"shared": sharedLines + movedLine, "corpus": tc.corpus, "family-a": tc.familyA})
			if means, _ := record.Means("I4/podcount-differs[Ready]"); means != "the line, moved" {
				t.Fatalf("the class reads %q, not the sentence in shared.yaml", means)
			}
		})
	}
}

// Family files that word one class differently are refused when
// shared.yaml does not hold the class. The refusal tells the author to
// move one sentence into shared.yaml. With the sentence there the same
// files load, and the report lists each of their lines as a copy in other
// words.
func TestKnownClassesDirRefusesTwoWordingsOfAClassWithNoSharedLine(t *testing.T) {
	const moveOne = ": move one sentence into shared.yaml, where a class that several family files list keeps its means line"
	for name, tc := range map[string]struct {
		files    map[string]string
		want     string
		carriers []string
	}{
		"two files, two wordings": {
			map[string]string{"corpus": corpusFamily, "family-a": secondLister(otherWording)},
			"class I4/podcount-differs[Ready] is worded differently in corpus.yaml and family-a.yaml" + moveOne,
			[]string{"corpus.yaml", "family-a.yaml"},
		},
		"three files, two of them agree": {
			map[string]string{"corpus": corpusFamily, "family-a": secondLister(ownLine), "family-b": thirdLister(otherWording)},
			"class I4/podcount-differs[Ready] is worded differently in corpus.yaml, family-a.yaml and family-b.yaml" + moveOne,
			[]string{"corpus.yaml", "family-a.yaml", "family-b.yaml"},
		},
		"two wordings and a file with no line": {
			map[string]string{"corpus": corpusFamily, "family-a": secondLister(otherWording), "family-b": thirdLister("")},
			"class I4/podcount-differs[Ready] is worded differently in corpus.yaml and family-a.yaml" + moveOne,
			[]string{"corpus.yaml", "family-a.yaml"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			files := map[string]string{"shared": sharedLines}
			for family, text := range tc.files {
				files[family] = text
			}
			_, err := recordDir(t, files)
			wantRefusal(t, err, tc.want)
			files["shared"] = sharedLines + movedLine
			d, record := loadedRecordDir(t, files)
			if means, _ := record.Means("I4/podcount-differs[Ready]"); means != "the line, moved" {
				t.Fatalf("the class reads %q, not the sentence in shared.yaml", means)
			}
			var want []string
			for _, file := range tc.carriers {
				want = append(want, file+": class I4/podcount-differs[Ready] is a copy, worded differently from shared.yaml")
			}
			if decide, copies := d.Report(); !reflect.DeepEqual(decide, want) || len(copies) != 0 {
				t.Fatalf("report:\n got %q and %q\nwant %q and no plain copy", decide, copies, want)
			}
		})
	}
}

// Family files that carry the line of one class in the same words load
// when shared.yaml does not hold the class. The record reads that
// sentence, and the report asks to move it into shared.yaml.
func TestKnownClassesDirLoadsOneWordingOfAClassInTwoFiles(t *testing.T) {
	d, record := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": secondLister(ownLine)})
	if means, _ := record.Means("I4/podcount-differs[Ready]"); means != "a force delete this pass; the count trails by one pass" {
		t.Fatalf("the class reads %q, not the sentence both files carry", means)
	}
	for _, c := range record.Classes {
		if c.Class == "I4/podcount-differs[Ready]" && !reflect.DeepEqual(c.Scenarios, []string{"node-lost-force-delete", "family-a-force-delete"}) {
			t.Fatalf("the class lists %q, not the scenarios of both files", c.Scenarios)
		}
	}
	want := []string{"corpus.yaml, family-a.yaml: class I4/podcount-differs[Ready] is in each file and not in shared.yaml; move its means line there"}
	if decide, copies := d.Report(); !reflect.DeepEqual(decide, want) || len(copies) != 0 {
		t.Fatalf("report:\n got %q and %q\nwant %q and no plain copy", decide, copies, want)
	}
}

func TestKnownClassesDirWantsEveryReadingInSharedYAML(t *testing.T) {
	const reading = "  - reading: \"I1/below-floor\"\n    means: \"the pods missing from the serving minimum were lost, never drained by choice\"\n"
	if !strings.Contains(sharedLines, reading) {
		t.Fatalf("the fixture lacks %q", reading)
	}
	withoutTheReading := strings.Replace(sharedLines, reading, "", 1)
	// The copy of the reading in the family file does not stand in for it.
	_, err := recordDir(t, map[string]string{"shared": withoutTheReading, "corpus": corpusFamily, "family-a": familyACopies})
	wantRefusal(t, err, "reading I1/below-floor has no means line in shared.yaml, which holds the line of every reading: write there what its findings mean (class I1/below-floor[Failed] refines it)")
	// A directory with no shared.yaml names every line it lacks at once.
	_, err = recordDir(t, map[string]string{"corpus": strings.Replace(corpusFamily, ownLine, "", 1)})
	wantRefusal(t, err,
		"class I1/below-floor[Failed] has no means line: corpus.yaml alone lists it",
		"reading I1/below-floor has no means line in shared.yaml",
		"class I4/podcount-differs[Ready] has no means line: corpus.yaml alone lists it",
		"reading I4/podcount-differs has no means line in shared.yaml")
}

// The report keeps the lines that need a decision apart from the plain
// copies. A copy in other words needs one. So does a reading line that
// shared.yaml does not hold, and a shared line nothing uses.
func TestKnownClassesDirReportListsTheLinesToDecideApartFromThePlainCopies(t *testing.T) {
	const unused = "  - reading: \"I5/two-owners\"\n    means: \"one actor writes two records in one pass\"\n"
	shared := strings.Replace(sharedLines, "classes:\n", unused+"classes:\n", 1) +
		"  - class: \"I5/two-owners[Delete,Update]\"\n    means: \"a retired attempt and its failure in one write\"\n"
	sameWording := `readings:
  - reading: "I3/overdue-unexplained"
    means: "a line no class of the directory uses"
  - reading: "I4/podcount-differs"
    means: "the published count is the pass's starting pod set"
classes:
  - class: "I1/below-floor[Failed]"
    means: "a crashed pod on a held revision stays Failed"
    scenarios:
      - family-b-crash-walk
  - class: "I4/podcount-differs[Surge]"
    means: "the surge made its pod this pass"
    scenarios:
      - family-b-surge-walk
`
	d, _ := loadedRecordDir(t, map[string]string{"shared": shared, "corpus": corpusFamily, "family-a": familyACopies, "family-b": sameWording})
	wantDecide := []string{
		"family-a.yaml: reading I1/below-floor is a copy, worded differently from shared.yaml",
		"family-a.yaml: class I1/below-floor[Failed] is a copy, worded differently from shared.yaml",
		"family-b.yaml: reading I3/overdue-unexplained is not in shared.yaml, and no listed class refines it",
		"shared.yaml: class I5/two-owners[Delete,Update] is listed by no family file",
		"shared.yaml: reading I5/two-owners is refined by no listed class",
	}
	wantCopies := []string{
		"family-b.yaml: reading I4/podcount-differs is a copy",
		"family-b.yaml: class I1/below-floor[Failed] is a copy",
	}
	decide, copies := d.Report()
	if !reflect.DeepEqual(decide, wantDecide) {
		t.Errorf("lines that need a decision:\n got %q\nwant %q", decide, wantDecide)
	}
	if !reflect.DeepEqual(copies, wantCopies) {
		t.Errorf("plain copies:\n got %q\nwant %q", copies, wantCopies)
	}
}

func TestKnownClassesDirDropCopiesKeepsWhatTheRecordReads(t *testing.T) {
	withItsOwnClass := familyACopies + `  - class: "I4/podcount-differs[Surge]"
    means: "the surge made its pod this pass"
    scenarios:
      - family-a-surge-walk
`
	d, before := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": withItsOwnClass})
	if err := d.DropCopies("family-b"); err == nil || !strings.Contains(err.Error(), "has no family file family-b.yaml") {
		t.Fatalf("a family with no file: %v", err)
	}
	if err := d.DropCopies("shared"); err == nil || !strings.Contains(err.Error(), "shared.yaml holds the shared means lines and has no copy to drop; name a family") {
		t.Fatalf("shared.yaml is no family's file: %v", err)
	}
	if err := d.DropCopies("family-a"); err != nil {
		t.Fatal(err)
	}
	if err := d.Save(); err != nil {
		t.Fatal(err)
	}
	// The file keeps its scenario lists and the line of the class it alone
	// lists, under the header of a file that repeats no line.
	want := knownClassesHeader + familyA + `  - class: "I4/podcount-differs[Surge]"
    means: "the surge made its pod this pass"
    scenarios:
      - family-a-surge-walk
`
	got, err := os.ReadFile(d.File("family-a"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("family-a.yaml after its copies are dropped:\n%s\nwant:\n%s", got, want)
	}
	again, err := LoadKnownInvariantClassesDir(d.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if after, err := again.Merged(); err != nil || !reflect.DeepEqual(after, before) {
		t.Fatalf("the directory reads as another record once the copies are dropped: %v\n got %+v\nwant %+v", err, after, before)
	}
	if decide, copies := again.Report(); len(decide)+len(copies) != 0 {
		t.Fatalf("lines left after the drop: %q %q", decide, copies)
	}
}

func TestKnownClassesDirRefusesAScenarioTwoFilesList(t *testing.T) {
	other := strings.Replace(familyA, "family-a-crash-walk", "T-failed-retry", 1)
	_, err := recordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": other})
	wantRefusal(t, err, "scenario T-failed-retry is listed by", "corpus.yaml and", "family-a.yaml; a scenario belongs to one family")
	if _, err := recordDir(t, map[string]string{"Not A Family": corpusFamily}); err == nil || !strings.Contains(err.Error(), "not named after a family") {
		t.Fatalf("a file not named after a family: %v", err)
	}
}

// A rewrite of a family file's scenario lists writes no new sentence. A
// file with a readings block repeats the lines it uses, so a class or
// reading with no line takes a copy of the line shared.yaml holds. A file
// without the block gains a class with no line.
func TestKnownClassFileRewriteCopiesSharedLinesIntoAFileWithAReadingsBlock(t *testing.T) {
	shared, err := parseKnownClassesFile([]byte(sharedLines+surgeClass), checkSharedFile)
	if err != nil {
		t.Fatal(err)
	}
	withBlock, err := parseKnownClassesFile([]byte(`readings:
  - reading: "I1/below-floor"
    means: "the reading as this file words it"
  - reading: "I5/two-owners"
    means: "one actor writes two records in one pass"
classes:
  - class: "I1/below-floor[Failed]"
    means: "the class as this file words it"
    scenarios:
      - family-a-crash-walk
  - class: "I4/podcount-differs[Surge]"
    scenarios:
      - family-a-surge-walk
  - class: "I5/two-owners[Delete,Update]"
    means: "a retired attempt and its failure in one write"
    scenarios:
      - family-a-retired-walk
`), checkFamilyFile)
	if err != nil {
		t.Fatal(err)
	}
	withoutBlock, err := parseKnownClassesFile([]byte(familyA), checkFamilyFile)
	if err != nil {
		t.Fatal(err)
	}
	findings := []ClassFinding{
		{Class: "I1/below-floor[Failed]", Scenario: "family-a-crash-walk", Tick: 2},
		{Class: "I1/below-floor[Failed]", Scenario: "family-a-another-walk", Tick: 3},
		{Class: "I1/below-floor[Failed]", Scenario: "family-a-another-walk", Tick: 4},
		{Class: "I3/overdue-unexplained[Update/Surge]", Scenario: "family-a-crash-walk", Tick: 9},
		{Class: "I4/podcount-differs[Surge]", Scenario: "family-a-surge-walk", Tick: 5},
	}
	crashWalks := []string{"family-a-another-walk", "family-a-crash-walk"}
	// The file keeps its own wording of the class and reading that stay,
	// loses the reading whose class left, and copies what shared.yaml
	// holds. The class shared.yaml does not hold comes with no line.
	withBlock.replaceScenarios(findings, shared)
	want := &KnownInvariantClasses{
		Readings: []KnownReading{
			{Reading: "I1/below-floor", Means: "the reading as this file words it"},
			{Reading: "I4/podcount-differs", Means: "the published count is the pass's starting pod set"},
		},
		Classes: []KnownClass{
			{Class: "I1/below-floor[Failed]", Means: "the class as this file words it", Scenarios: crashWalks},
			{Class: "I3/overdue-unexplained[Update/Surge]", Scenarios: []string{"family-a-crash-walk"}},
			{Class: "I4/podcount-differs[Surge]", Means: "the surge made its pod this pass", Scenarios: []string{"family-a-surge-walk"}},
		},
	}
	if !reflect.DeepEqual(withBlock, want) {
		t.Fatalf("the file with a readings block after the rewrite:\n got %+v\nwant %+v", withBlock, want)
	}
	withoutBlock.replaceScenarios(findings, shared)
	want = &KnownInvariantClasses{Classes: []KnownClass{
		{Class: "I1/below-floor[Failed]", Scenarios: crashWalks},
		{Class: "I3/overdue-unexplained[Update/Surge]", Scenarios: []string{"family-a-crash-walk"}},
		{Class: "I4/podcount-differs[Surge]", Scenarios: []string{"family-a-surge-walk"}},
	}}
	if !reflect.DeepEqual(withoutBlock, want) {
		t.Fatalf("the file without a readings block after the rewrite:\n got %+v\nwant %+v", withoutBlock, want)
	}
}

func TestKnownClassesDirReplaceWritesEachFamilysOwnFile(t *testing.T) {
	d, _ := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": familyACopies})
	findings := []ClassFinding{
		{Class: "I1/below-floor[Failed]", Scenario: "held-crash-load-move", Tick: 17},
		{Class: "I1/below-floor[Failed]", Scenario: "T-failed-retry", Tick: 3},
		{Class: "I4/podcount-differs[Ready]", Scenario: "node-lost-force-delete", Tick: 4},
		{Class: "I1/below-floor[Failed]", Scenario: "family-a-crash-walk", Tick: 2},
		{Class: "I1/below-floor[Failed]", Scenario: "family-b-new-walk", Tick: 5},
	}
	err := d.Replace(findings, "")
	if err == nil || !strings.Contains(err.Error(), "family-b-new-walk") || !strings.Contains(err.Error(), "name the family file") {
		t.Fatalf("a scenario no file lists needs a family: %v", err)
	}
	if err := d.Replace(findings, "shared"); err == nil || !strings.Contains(err.Error(), "shared.yaml holds the shared means lines") {
		t.Fatalf("shared.yaml takes no scenario: %v", err)
	}
	if err := d.Replace(findings, "family-b"); err != nil {
		t.Fatal(err)
	}
	// The new family's file lists the class with no line: shared.yaml holds
	// it. The other files keep every line they carried.
	wantB := &KnownInvariantClasses{Classes: []KnownClass{{Class: "I1/below-floor[Failed]", Scenarios: []string{"family-b-new-walk"}}}}
	if !reflect.DeepEqual(d.Files["family-b"], wantB) {
		t.Fatalf("the new family's file:\n got %+v\nwant %+v", d.Files["family-b"], wantB)
	}
	for family, want := range map[string]string{"corpus": knownClassesHeader + corpusFamily, "family-a": knownClassesCopiesHeader + familyACopies} {
		if got := string(d.Files[family].renderFamily()); got != want {
			t.Fatalf("%s.yaml after a run that changes none of its scenarios:\n%s\nwant:\n%s", family, got, want)
		}
	}
	want, err := d.Merged()
	if err != nil {
		t.Fatal(err)
	}
	// A second file gains the class one file alone listed: the line is to
	// move to shared.yaml.
	gained := ClassFinding{Class: "I4/podcount-differs[Ready]", Scenario: "family-b-new-walk", Tick: 6}
	if err := d.Replace(append(findings, gained), ""); err != nil {
		t.Fatal(err)
	}
	_, err = d.Merged()
	wantRefusal(t, err, "class I4/podcount-differs[Ready] is listed by corpus.yaml and family-b.yaml: move its means line from corpus.yaml into shared.yaml")
	// A class and a reading new to the record: the one file that lists the
	// class takes its line, shared.yaml the reading's.
	fresh := ClassFinding{Class: "I3/overdue-unexplained[Update/Surge]", Scenario: "family-a-crash-walk", Tick: 9}
	if err := d.Replace(append(findings, fresh), ""); err != nil {
		t.Fatal(err)
	}
	_, err = d.Merged()
	wantRefusal(t, err,
		"class I3/overdue-unexplained[Update/Surge] has no means line: family-a.yaml alone lists it, so write the line there",
		"reading I3/overdue-unexplained has no means line in shared.yaml")
	if _, ok := d.Files["corpus"].Means(fresh.Class); ok {
		t.Fatalf("the corpus file gained a class none of its scenarios shows")
	}
	// Without the new class the directory reads as before, and Save writes
	// files that load again as the same record.
	if err := d.Replace(findings, ""); err != nil {
		t.Fatal(err)
	}
	if err := d.Save(); err != nil {
		t.Fatal(err)
	}
	again, err := LoadKnownInvariantClassesDir(d.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again.Families(), []string{"corpus", "family-a", "family-b"}) {
		t.Fatalf("families after Save: %q", again.Families())
	}
	if got, err := again.Merged(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("the saved directory reads as the record written: %v\n got %+v\nwant %+v", err, got, want)
	}
}

// A run shows a class of shared.yaml in two more files. The file with a
// readings block takes copies from the directory's shared.yaml. The file
// without one lists the class with no line.
func TestKnownClassesDirReplaceCopiesSharedLinesIntoAFileWithAReadingsBlock(t *testing.T) {
	d, _ := loadedRecordDir(t, map[string]string{"shared": sharedLines + surgeClass, "corpus": corpusFamily, "family-a": familyACopies})
	err := d.Replace([]ClassFinding{
		{Class: "I1/below-floor[Failed]", Scenario: "held-crash-load-move", Tick: 17},
		{Class: "I1/below-floor[Failed]", Scenario: "T-failed-retry", Tick: 3},
		{Class: "I4/podcount-differs[Ready]", Scenario: "node-lost-force-delete", Tick: 4},
		{Class: "I1/below-floor[Failed]", Scenario: "family-a-crash-walk", Tick: 2},
		{Class: "I4/podcount-differs[Surge]", Scenario: "family-a-crash-walk", Tick: 7},
		{Class: "I4/podcount-differs[Surge]", Scenario: "node-lost-force-delete", Tick: 8},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	readingCopy := "  - reading: \"I4/podcount-differs\"\n    means: \"the published count is the pass's starting pod set\"\nclasses:\n"
	wantA := knownClassesCopiesHeader + strings.Replace(familyACopies, "classes:\n", readingCopy, 1) +
		"  - class: \"I4/podcount-differs[Surge]\"\n    means: \"the surge made its pod this pass\"\n    scenarios:\n      - family-a-crash-walk\n"
	wantCorpus := knownClassesHeader + corpusFamily + "  - class: \"I4/podcount-differs[Surge]\"\n    scenarios:\n      - node-lost-force-delete\n"
	for family, want := range map[string]string{"corpus": wantCorpus, "family-a": wantA} {
		if got := string(d.Files[family].renderFamily()); got != want {
			t.Errorf("%s.yaml after it gains a class shared.yaml holds:\n%s\nwant:\n%s", family, got, want)
		}
	}
	if _, err := d.Merged(); err != nil {
		t.Fatalf("the directory after the rewrite: %v", err)
	}
}

// Each kind of file is kept in one rendered form. A family file with a
// readings block renders under the header that describes its copies. Any
// other family file and shared.yaml each render under their own header.
func TestKnownClassFilesAreKeptInTheirRenderedForm(t *testing.T) {
	d, _ := loadedRecordDir(t, map[string]string{"shared": sharedLines, "corpus": corpusFamily, "family-a": familyACopies})
	for name, tc := range map[string]struct{ got, want string }{
		"shared.yaml":                   {string(d.Shared.renderShared()), sharedKnownClassesHeader + sharedLines},
		"a family file":                 {string(d.Files["corpus"].renderFamily()), knownClassesHeader + corpusFamily},
		"a family file that has copies": {string(d.Files["family-a"].renderFamily()), knownClassesCopiesHeader + familyACopies},
	} {
		if tc.got != tc.want {
			t.Errorf("%s renders as:\n%s\nwant:\n%s", name, tc.got, tc.want)
		}
	}
	if err := d.Save(); err != nil {
		t.Fatal(err)
	}
	again, err := LoadKnownInvariantClassesDir(d.Dir)
	if err != nil {
		t.Fatalf("load the saved directory: %v", err)
	}
	if !reflect.DeepEqual(again, d) {
		t.Fatalf("the saved directory does not read back as the one written")
	}
	for path, want := range map[string][]byte{d.SharedFile(): d.Shared.renderShared(), d.File("corpus"): d.Files["corpus"].renderFamily(), d.File("family-a"): d.Files["family-a"].renderFamily()} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s is not saved in its rendered form: %v", path, err)
		}
	}
}

// instanceLaneKnownClasses loads the Instance lane's record directory.
func instanceLaneKnownClasses(t *testing.T) *KnownClassesDir {
	t.Helper()
	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	d, err := LoadKnownInvariantClassesDir(filepath.Join(root, "tests", "rolloutspec", "replay", "known-invariant-classes"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// TestInstanceLaneKnownClassFilesReadAsOneRecord holds the Instance lane's
// family files and shared.yaml to their form. Each is byte-identical to
// its rendered form, and the directory reads as one record. The record's
// size is counted from the files, never stored.
func TestInstanceLaneKnownClassFilesReadAsOneRecord(t *testing.T) {
	checkKnownClassFilesReadAsOneRecord(t, instanceLaneKnownClasses(t), "the Instance lane has no family file")
}

// serviceLaneKnownClasses loads the service lane's record directory.
func serviceLaneKnownClasses(t *testing.T) *KnownClassesDir {
	t.Helper()
	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	d, err := LoadKnownInvariantClassesDir(filepath.Join(root, "tests", "rolloutspec", "isvcreplay", "known-invariant-classes"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// TestServiceLaneKnownClassFilesReadAsOneRecord holds the service lane's
// family files and shared.yaml to their form, as the Instance lane's test
// holds its own.
func TestServiceLaneKnownClassFilesReadAsOneRecord(t *testing.T) {
	checkKnownClassFilesReadAsOneRecord(t, serviceLaneKnownClasses(t), "the service lane has no family file")
}

// checkKnownClassFilesReadAsOneRecord holds one lane's family files and
// shared.yaml to their form: each byte-identical to its rendered form,
// and the directory reading as one record.
func checkKnownClassFilesReadAsOneRecord(t *testing.T, d *KnownClassesDir, noFamily string) {
	t.Helper()
	if len(d.Families()) == 0 {
		t.Fatal(noFamily)
	}
	rendered := map[string][]byte{d.SharedFile(): d.Shared.renderShared()}
	listings := 0
	for _, family := range d.Families() {
		rendered[d.File(family)] = d.Files[family].renderFamily()
		for _, c := range d.Files[family].Classes {
			listings += len(c.Scenarios)
		}
	}
	for _, path := range sortedKeys(rendered) {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, rendered[path]) {
			t.Errorf("%s is not in its rendered form; -update-known-classes on the lane's invariant test writes it", path)
		}
	}
	merged, err := d.Merged()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d family files, %d classes, %d scenario listings, %d means lines in shared.yaml",
		len(d.Families()), len(merged.Classes), listings, len(d.Shared.Readings)+len(d.Shared.Classes))
}

// TestInstanceLaneKnownClassCopiesLeft reports what the Instance lane's
// family files hold beside the record. It logs the lines that need a
// decision first, with a count of their own, then the plain copies. The
// log shows under -v. The test passes whatever the report holds, because
// nothing in the tree tells a copy a pull request brings from one this
// tree keeps. The flag -drop-known-class-copies names the families whose
// copies this run removes.
func TestInstanceLaneKnownClassCopiesLeft(t *testing.T) {
	d := instanceLaneKnownClasses(t)
	if families := strings.FieldsFunc(*dropKnownClassCopies, func(r rune) bool { return r == ',' }); len(families) > 0 {
		dropCopiesOf(t, d, families)
	}
	decide, copies := d.Report()
	t.Logf("%d line(s) under %s need a decision:\n  %s", len(decide), d.Dir, strings.Join(decide, "\n  "))
	t.Logf("%d plain copies of a line shared.yaml holds, to drop family by family:\n  %s", len(copies), strings.Join(copies, "\n  "))
}

// dropCopiesOf removes the copies the named families' files carry and
// saves the directory. It writes nothing when the directory would then
// read as another record.
func dropCopiesOf(t *testing.T, d *KnownClassesDir, families []string) {
	t.Helper()
	before, err := d.Merged()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if err := d.DropCopies(family); err != nil {
			t.Fatal(err)
		}
	}
	if after, err := d.Merged(); err != nil || !reflect.DeepEqual(after, before) {
		t.Fatalf("without the copies of %q the directory reads as another record; nothing is written: %v", families, err)
	}
	if err := d.Save(); err != nil {
		t.Fatal(err)
	}
	t.Logf("dropped the copies of %q under %s", families, d.Dir)
}
