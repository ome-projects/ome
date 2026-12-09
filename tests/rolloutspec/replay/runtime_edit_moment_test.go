package replay_test

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// runtimeEditMoment names a scenario in which the runtime is edited, at
// rest or while another operation is in flight, and what its golden shows
// around the edit: startedBefore, the pods the engine created before the
// edit; readyBefore, how many of those had reported Ready when it landed;
// builtAfter, the pods the engine created after it.
type runtimeEditMoment struct {
	scenario                               string
	startedBefore, readyBefore, builtAfter int
}

// runtimeEditMomentScenarios are the scenarios whose goldens are read; a
// family's rows file appends its scenarios from init.
var runtimeEditMomentScenarios []runtimeEditMoment

// TestRuntimeEditLandsAtItsMomentAndBuildsEachInstanceOnce reads the golden
// of each scenario. The runtime edit is the revision change that carries
// the runtime's mark. When it lands, the engine has created the pods the
// row counts, and that many of them have reported Ready. After it, every
// Instance the walk ends with gets one pod set, on the revision its row
// names last, and no pod is created on any other revision.
func TestRuntimeEditLandsAtItsMomentAndBuildsEachInstanceOnce(t *testing.T) {
	seen := map[string]bool{}
	for _, reading := range runtimeEditMomentScenarios {
		if seen[reading.scenario] {
			t.Fatalf("scenario %s is read twice", reading.scenario)
		}
		seen[reading.scenario] = true
		t.Run(reading.scenario, func(t *testing.T) {
			t.Parallel()
			_, trace := recordedRetryWalk(t, reading.scenario)
			for _, problem := range readRuntimeEditMoment(trace, reading) {
				t.Error(problem)
			}
		})
	}
}

var (
	editPodCreate = regexp.MustCompile(`^pod create name=(\S+) revision=(\S+)`)
	editPodReady  = regexp.MustCompile(`^apply pod\.ready\[\w+\] pod=(\S+) `)
	editRowRemove = regexp.MustCompile(`^row=(\d+) remove `)
	editPodIndex  = regexp.MustCompile(`-(\d+)-[a-z]+-\d+$`)
)

// editMomentTrace is what a trace shows around its runtime edit. The lines
// of a tick stand in the order they happened, so a line after the edit's
// line is after the edit.
type editMomentTrace struct {
	edited bool
	// started holds the pods created before the edit, true for one that
	// reported Ready before it.
	started map[string]bool
	// builtAt counts the pods created after the edit by Instance index, and
	// revisions holds the revisions they were created on.
	builtAt   map[string]int
	revisions map[string]bool
	// final is the revision each row names last; a removed row is dropped.
	final map[string]string
}

// scanEditMoment reads the trace's lines.
func scanEditMoment(trace string) *editMomentTrace {
	f := &editMomentTrace{started: map[string]bool{}, builtAt: map[string]int{}, revisions: map[string]bool{}, final: map[string]string{}}
	for _, line := range strings.Split(trace, "\n") {
		if m := traceLine.FindStringSubmatch(line); m != nil {
			f.read(m[1])
		}
	}
	return f
}

// read takes one line of the trace, without its tick.
func (f *editMomentTrace) read(rest string) {
	switch {
	case strings.HasPrefix(rest, "apply spec.revision "):
		f.edited = f.edited || strings.Contains(rest, " renderedFrom=runtime ")
	case editPodCreate.MatchString(rest):
		pod := editPodCreate.FindStringSubmatch(rest)
		f.readCreate(pod[1], pod[2])
	case editPodReady.MatchString(rest):
		pod := editPodReady.FindStringSubmatch(rest)[1]
		if _, mine := f.started[pod]; mine && !f.edited {
			f.started[pod] = true
		}
	case editRowRemove.MatchString(rest):
		delete(f.final, editRowRemove.FindStringSubmatch(rest)[1])
	case traceRowRevision.MatchString(rest):
		row := traceRowRevision.FindStringSubmatch(rest)
		f.final[row[1]] = row[2]
	}
}

// readCreate takes a pod the engine created.
func (f *editMomentTrace) readCreate(name, revision string) {
	if !f.edited {
		f.started[name] = false
		return
	}
	if index := editPodIndex.FindStringSubmatch(name); index != nil {
		f.builtAt[index[1]]++
	}
	f.revisions[revision] = true
}

// readRuntimeEditMoment lists where the trace shows other than the row says.
func readRuntimeEditMoment(trace string, want runtimeEditMoment) []string {
	f := scanEditMoment(trace)
	if !f.edited {
		return []string{"the trace stages no revision change that carries the runtime's mark"}
	}
	var problems []string
	ready, built := 0, 0
	for _, reported := range f.started {
		if reported {
			ready++
		}
	}
	for _, n := range f.builtAt {
		built += n
	}
	if len(f.started) != want.startedBefore || ready != want.readyBefore {
		problems = append(problems, fmt.Sprintf("before the edit the engine created %d pods and %d of them reported Ready; the row says %d and %d",
			len(f.started), ready, want.startedBefore, want.readyBefore))
	}
	if built != want.builtAfter {
		problems = append(problems, fmt.Sprintf("after the edit the engine created %d pods; the row says %d", built, want.builtAfter))
	}
	if len(f.revisions) != 1 {
		problems = append(problems, fmt.Sprintf("the pods created after the edit are on %d revisions, and the edit makes one", len(f.revisions)))
	}
	return append(problems, f.unevenInstances(built)...)
}

// unevenInstances lists the Instances the walk ends with that did not get
// one pod set after the edit, or that end on a revision no pod was created
// on after it.
func (f *editMomentTrace) unevenInstances(built int) []string {
	if len(f.final) == 0 || built%len(f.final) != 0 {
		return []string{fmt.Sprintf("%d pods created after the edit do not divide over the %d Instances the walk ends with", built, len(f.final))}
	}
	var problems []string
	each := built / len(f.final)
	for _, index := range slices.Sorted(maps.Keys(f.final)) {
		if f.builtAt[index] != each {
			problems = append(problems, fmt.Sprintf("Instance %s got %d pods after the edit, where each Instance gets %d", index, f.builtAt[index], each))
		}
		revision := f.final[index]
		if !f.revisions[revision[strings.LastIndex(revision, "-")+1:]] {
			problems = append(problems, fmt.Sprintf("Instance %s ends on %s, a revision no pod was created on after the edit", index, revision))
		}
	}
	return problems
}
