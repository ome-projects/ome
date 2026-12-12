package isvcreplay_test

import (
	"flag"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// knownClassesDir holds the lane's record of the finding classes the
// invariant gate allows: per class, what it means and the scenarios the
// goldens show it in. One file per family lists the scenarios, and
// shared.yaml holds the means lines the families share. A class seen
// anywhere else fails the gate.
const knownClassesDir = "known-invariant-classes"

var (
	updateKnownClasses = flag.Bool("update-known-classes", false,
		"rewrite the scenario lists under "+knownClassesDir+"/ from this run, each family's in its own file; the means lines stay as written")
	knownClassesFamily = flag.String("known-classes-family", "",
		"with -update-known-classes, the family file under "+knownClassesDir+"/ that takes the scenarios no file lists yet")
)

// invariantFinding is one finding with the scenario and tick it was made in.
type invariantFinding struct {
	scenario string
	tick     int
	replay.Finding
}

// recordedInvariantFindings are the findings a walk records rather than
// holds. The walk shows an engine fault and its story names it. The class
// stays refused on every other walk. Each entry names the walk, the class
// and what the walk shows.
var recordedInvariantFindings = map[string]map[string]string{}

// withoutRecordedFindings takes out of the findings the ones their own
// walks record, and counts those per walk and class.
func withoutRecordedFindings(findings []invariantFinding) ([]invariantFinding, map[[2]string]int) {
	recorded := map[[2]string]int{}
	var rest []invariantFinding
	for _, f := range findings {
		if _, ok := recordedInvariantFindings[f.scenario][f.Class]; ok {
			recorded[[2]string{f.scenario, f.Class}]++
			continue
		}
		rest = append(rest, f)
	}
	return rest, recorded
}

// A recorded finding must still appear when its walk runs.
// An entry also needs attention when its walk has been removed.
func recordedFindingsNotShown(t *testing.T, recorded map[[2]string]int, unread map[string]bool) []string {
	t.Helper()
	var problems []string
	walks := make([]string, 0, len(recordedInvariantFindings))
	for walk := range recordedInvariantFindings {
		if !unread[walk] {
			walks = append(walks, walk)
		}
	}
	sort.Strings(walks)
	for _, walk := range walks {
		classes := make([]string, 0, len(recordedInvariantFindings[walk]))
		for class := range recordedInvariantFindings[walk] {
			classes = append(classes, class)
		}
		sort.Strings(classes)
		for _, class := range classes {
			n := recorded[[2]string{walk, class}]
			t.Logf("recorded on %s: class %s (%d): %s", walk, class, n, recordedInvariantFindings[walk][class])
			if n == 0 {
				problems = append(problems, fmt.Sprintf("%s records a finding of class %s and its replay shows none: take the entry out of recordedInvariantFindings", walk, class))
			}
		}
	}
	return problems
}

// partnerExceptions lists the walks that accept a side serving without its partner.
func partnerExceptions(record *rolloutspec.KnownInvariantClasses) map[string]bool {
	prefix := invariantPartner + "/"
	named := map[string]bool{}
	for _, class := range record.Classes {
		if strings.HasPrefix(class.Class, prefix) {
			for _, walk := range class.Scenarios {
				named[walk] = true
			}
		}
	}
	for walk, classes := range recordedInvariantFindings {
		for class := range classes {
			if strings.HasPrefix(class, prefix) {
				named[walk] = true
			}
		}
	}
	return named
}

func walksThatRecordAStrandedPartner() []string {
	record, err := serviceClassRecord()
	if err != nil {
		return nil
	}
	var out []string
	for walk := range partnerExceptions(record) {
		out = append(out, walk)
	}
	sort.Strings(out)
	return out
}

// A walk checks for a partner on every tick only if it accepts no exception.
func walksHeldToAPartner() []string {
	record, err := serviceClassRecord()
	if err != nil {
		return nil
	}
	named := partnerExceptions(record)
	var out []string
	for _, walk := range protocolChangeWalks() {
		if !named[walk] {
			out = append(out, walk)
		}
	}
	return out
}

// TestServiceInvariantsOverTheCorpus replays every scenario with the
// invariant observer on. Two things are proven: the trace is
// byte-identical to the golden, so the observer changes nothing the pass
// writes; and every finding of I2 (traffic backed), of the run layer's
// open rule, of R (a run that closed Completed stays closed until the spec
// changes) and of the three prefill/decode readings N, P and T
// (ratioWatch) is one the record allows for the scenario it was made in,
// while every record entry is still borne out by a finding, or is a
// finding its own walk records (recordedInvariantFindings). The record is
// read and checked before the replay, so a malformed one fails at once.
func TestServiceInvariantsOverTheCorpus(t *testing.T) {
	scenarios := loadScenarios(t)
	files, record := loadKnownClasses(t, scenarios)
	unread := make(map[string]bool, len(scenarios))
	for _, tc := range scenarios {
		unread[tc.name] = true
	}
	ticks, findings := observeInvariants(t, unread)
	if err := selectKnownClassWalks(record, unread, *updateKnownClasses); err != nil {
		t.Fatal(err)
	}
	findings, recorded := withoutRecordedFindings(findings)
	classFindings := make([]rolloutspec.ClassFinding, 0, len(findings))
	for _, f := range findings {
		classFindings = append(classFindings, rolloutspec.ClassFinding{Class: f.Class, Scenario: f.scenario, Tick: f.tick})
	}
	if *updateKnownClasses {
		record = rewriteKnownClasses(t, files, classFindings)
	}
	logInvariantClasses(t, record, ticks, findings)
	for _, problem := range recordedFindingsNotShown(t, recorded, unread) {
		t.Error(problem)
	}
	if breaches := record.Breaches(classFindings); len(breaches) > 0 {
		t.Fatalf("%d finding(s) or record entries outside %s/:\n  %s\n"+
			"a class or scenario is read before it is listed; -update-known-classes rewrites the scenario lists from this run",
			len(breaches), knownClassesDir, strings.Join(breaches, "\n  "))
	}
}

// A filtered run checks the walks it read. Updating every family's file
// requires a successful replay of every walk.
func selectKnownClassWalks(record *rolloutspec.KnownInvariantClasses, unread map[string]bool, update bool) error {
	if len(unread) == 0 {
		return nil
	}
	if update {
		return fmt.Errorf("cannot update %s until every walk runs successfully (%d missing). Run without a walk filter and fix any replay errors", knownClassesDir, len(unread))
	}
	for i, class := range record.Classes {
		record.Classes[i].Scenarios = slices.DeleteFunc(class.Scenarios, func(name string) bool { return unread[name] })
	}
	return nil
}

func TestKnownClassUpdateRequiresEveryWalk(t *testing.T) {
	record := &rolloutspec.KnownInvariantClasses{Classes: []rolloutspec.KnownClass{
		{Class: "example", Scenarios: []string{"first", "second"}},
	}}
	unread := map[string]bool{"second": true}
	if err := selectKnownClassWalks(record, unread, true); err == nil {
		t.Fatal("update accepted a run that skipped the second walk")
	}
	if got := record.Classes[0].Scenarios; !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("an incomplete update changed the walks to %v", got)
	}
	if err := selectKnownClassWalks(record, unread, false); err != nil {
		t.Fatal(err)
	}
	if got := record.Classes[0].Scenarios; !slices.Equal(got, []string{"first"}) {
		t.Fatalf("a filtered run checked %v, want only the first walk", got)
	}
}

// rewriteKnownClasses writes the run's findings into the family files and
// returns the record the directory then reads as. It fails when a class
// or reading the run shows has no means line, and it names each one with
// the file that takes its line.
func rewriteKnownClasses(t *testing.T, files *rolloutspec.KnownClassesDir, findings []rolloutspec.ClassFinding) *rolloutspec.KnownInvariantClasses {
	t.Helper()
	if err := files.Replace(findings, *knownClassesFamily); err != nil {
		t.Fatalf("%v\n-known-classes-family=<family> names the file a scenario new to the record is listed in", err)
	}
	if err := files.Save(); err != nil {
		t.Fatal(err)
	}
	record, err := files.Merged()
	if err != nil {
		t.Fatalf("the scenario lists under %s/ are rewritten from this run, and these means lines are to write by hand:\n%v", knownClassesDir, err)
	}
	t.Logf("rewrote the scenario lists under %s/ from this run", knownClassesDir)
	return record
}

// loadKnownClasses reads the lane's family files and refuses one that is
// malformed or names a scenario the lane does not have, before any
// scenario is replayed. A run that rewrites the scenario lists starts
// from the record as it is, since the rewrite drops a stale name.
func loadKnownClasses(t *testing.T, scenarios []loaded) (*rolloutspec.KnownClassesDir, *rolloutspec.KnownInvariantClasses) {
	t.Helper()
	files, err := rolloutspec.LoadKnownInvariantClassesDir(knownClassesDir)
	if err != nil {
		t.Fatal(err)
	}
	record, err := files.Merged()
	if err != nil {
		t.Fatal(err)
	}
	if *updateKnownClasses {
		return files, record
	}
	names := make(map[string]bool, len(scenarios))
	for _, tc := range scenarios {
		names[tc.name] = true
	}
	if unknown := record.UnknownScenarios(func(name string) bool { return names[name] }); len(unknown) > 0 {
		t.Fatalf("%d record entries under %s/ name no scenario of this lane:\n  %s\n"+
			"-update-known-classes rewrites the scenario lists from a run",
			len(unknown), knownClassesDir, strings.Join(unknown, "\n  "))
	}
	return files, record
}

// observeInvariants reads the invariant findings off every scenario's
// replay, in scenario order, and returns the ticks checked and the
// findings.
func observeInvariants(t *testing.T, unread map[string]bool) (int, []invariantFinding) {
	t.Helper()
	ticks := 0
	var findings []invariantFinding
	eachObservedReplay(t, func(_ *testing.T, tc loaded, r *observedReplay) {
		delete(unread, tc.name)
		ticks += r.ticks
		findings = append(findings, r.invariants...)
	})
	return ticks, findings
}

// logInvariantClasses writes one block per class: its count, what the
// record says it means, where it was seen and one example detail.
func logInvariantClasses(t *testing.T, record *rolloutspec.KnownInvariantClasses, ticks int, findings []invariantFinding) {
	t.Helper()
	byClass := map[string][]invariantFinding{}
	for _, finding := range findings {
		byClass[finding.Class] = append(byClass[finding.Class], finding)
	}
	t.Logf("service invariants over the replay corpus: %d ticks checked, %d findings in %d classes",
		ticks, len(findings), len(byClass))
	classes := make([]string, 0, len(byClass))
	for class := range byClass {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	for _, class := range classes {
		list := byClass[class]
		where := map[string]int{}
		for _, finding := range list {
			where[fmt.Sprintf("%s@%d", finding.scenario, finding.tick)]++
		}
		places := make([]string, 0, len(where))
		for place := range where {
			places = append(places, place)
		}
		sort.Strings(places)
		note, known := record.Means(class)
		if !known {
			note = "NOT IN THE RECORD"
		}
		t.Logf("class %s (%d): %s\n  where: %s\n  e.g. %s",
			class, len(list), note, strings.Join(places, " "), list[0].Detail)
	}
}

func serviceClassRecord() (*rolloutspec.KnownInvariantClasses, error) {
	files, err := rolloutspec.LoadKnownInvariantClassesDir(knownClassesDir)
	if err != nil {
		return nil, err
	}
	return files.Merged()
}

// unaccountedClass reports the findings the corpus would reject on this walk.
func unaccountedClass(record *rolloutspec.KnownInvariantClasses, walk string, findings []replay.Finding) []string {
	allowed := record.ScenariosByClass()
	var refused []string
	for _, f := range findings {
		if !allowed[f.Class][walk] {
			refused = append(refused, fmt.Sprintf("%s: %s", f.Class, f.Detail))
		}
	}
	return refused
}

func TestKnownPartnerClassOnlyExcusesItsWalk(t *testing.T) {
	const class = "T/side-without-partner[new,engine]"
	record := &rolloutspec.KnownInvariantClasses{Classes: []rolloutspec.KnownClass{
		{Class: class, Scenarios: []string{"first"}},
	}}
	named := partnerExceptions(record)
	if !named["first"] || named["second"] {
		t.Fatalf("the partner exception belongs to the first walk, got %v", named)
	}
	findings := []replay.Finding{{Class: class}}
	if len(unaccountedClass(record, "first", findings)) != 0 || len(unaccountedClass(record, "second", findings)) != 1 {
		t.Fatal("the partner check must accept the finding on the first walk and reject it on the second")
	}
}

func init() {
	declareHeld(heldReading{
		Reading: readingStrandedPartner, Probe: "TestServiceInvariantsOverTheCorpus", By: "unaccountedClass",
		Counts:  "counts, per version and tick, the serving Instances of a side whose pairing protocol no serving pod of the other side pairs with; no class of this reading is allowed.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: walksHeldToAPartner, Named: walksThatRecordAStrandedPartner, Refuses: corpusRefusesASideWithoutPartner,
	})
}

// corpusRefusesASideWithoutPartner replays a protocol-change walk with the
// decode side's pods gone and returns the findings of the partner reading
// that the corpus test does not account for.
func corpusRefusesASideWithoutPartner(t *testing.T) []string {
	_, record := loadKnownClasses(t, loadScenarios(t))
	return refusedOnAWalk(walksHeldToAPartner(), func(walk string) []string {
		return unaccountedClass(record, walk, partnerFindingsWithoutDecodePods(t, walk))
	})
}
