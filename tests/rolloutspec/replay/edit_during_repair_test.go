package replay_test

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// editDuringRepair names a scenario in which the revision is edited while
// the repair of one Instance is open, the index of that Instance, and the
// event reasons the golden records for it, each with its count.
type editDuringRepair struct {
	scenario string
	instance int
	owes     []string
	// members is the pod count of one Instance of the scenario when it is
	// more than one: a gang's repair builds that many pods as one set.
	members int
}

// editDuringRepairScenarios are the scenarios whose goldens are read; a
// family's rows file appends its scenarios from init.
var editDuringRepairScenarios []editDuringRepair

// TestEditDuringRepairRebuildsOnce replays each scenario, holds the trace
// to its golden and reads the golden's lines. The repair opens before the
// edit, and the edit lands while the pod that repair created has not
// reported Ready. After the edit the Instance gets one new pod, on the
// revision it ends on, and no repair is recorded for any Instance.
func TestEditDuringRepairRebuildsOnce(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	seen := map[string]bool{}
	for _, reading := range editDuringRepairScenarios {
		if seen[reading.scenario] {
			t.Fatalf("scenario %s is read twice", reading.scenario)
		}
		seen[reading.scenario] = true
		tc, ok := byName[reading.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", reading.scenario)
		}
		t.Run(reading.scenario, func(t *testing.T) {
			trace := runScenario(t, tc.scenario)
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the trace of %s is not its golden; record it before reading it", reading.scenario)
			}
			for _, problem := range readEditDuringRepair(trace, reading) {
				t.Error(problem)
			}
		})
	}
}

var (
	traceLine        = regexp.MustCompile(`^tick=\d+ (.*)$`)
	traceEvent       = regexp.MustCompile(`^event \w+ (\w+) \S+ component=\S+ instance=(\d+) `)
	tracePodCreate   = regexp.MustCompile(`^pod create name=\S+-(\d+)-[a-z]+-\d+ revision=(\S+)`)
	tracePodReady    = regexp.MustCompile(`^apply pod\.ready\[\w+\] pod=\S+-(\d+)-[a-z]+-\d+ `)
	traceRowRevision = regexp.MustCompile(`^row=(\d+) write .*runningRevision=(\S+)`)
)

// repairTrace is what a trace shows about one Instance around the first
// edit of the revision. The lines of a tick stand in the order they
// happened, so a line after the edit's line is after the edit.
type repairTrace struct {
	// recorded counts the Instance's events by reason.
	recorded map[string]int
	// edited says the edit has landed; repairOpen, that a repair of the
	// Instance was recorded; replacementUp, that the repair created a pod
	// before the edit; readyBeforeEdit, that this pod reported Ready
	// before the edit.
	edited, repairOpen, replacementUp, readyBeforeEdit bool
	// repairsAfterEdit counts the repairs of any Instance recorded after
	// the edit; podsAfterEdit, the pods created for the Instance after it.
	repairsAfterEdit, podsAfterEdit int
	// created is the revision of the last pod created after the edit;
	// final, the revision the Instance's row names last.
	created, final string
}

// scanRepairTrace reads the trace's lines for the Instance at index.
func scanRepairTrace(trace, index string) repairTrace {
	f := repairTrace{recorded: map[string]int{}}
	for _, line := range strings.Split(trace, "\n") {
		if m := traceLine.FindStringSubmatch(line); m != nil {
			f.read(m[1], index)
		}
	}
	return f
}

// read takes one line of the trace, without its tick.
func (f *repairTrace) read(rest, index string) {
	if strings.HasPrefix(rest, "apply spec.revision ") {
		f.edited = true
		return
	}
	if event := traceEvent.FindStringSubmatch(rest); event != nil {
		f.readEvent(event[1], event[2] == index)
		return
	}
	if pod := tracePodCreate.FindStringSubmatch(rest); pod != nil {
		if pod[1] == index {
			f.readCreate(pod[2])
		}
		return
	}
	if ready := tracePodReady.FindStringSubmatch(rest); ready != nil {
		f.readyBeforeEdit = f.readyBeforeEdit || (ready[1] == index && f.replacementUp && !f.edited)
		return
	}
	if row := traceRowRevision.FindStringSubmatch(rest); row != nil && row[1] == index {
		f.final = row[2]
	}
}

// readEvent counts an event; own says it names the Instance.
func (f *repairTrace) readEvent(reason string, own bool) {
	if reason == "RestartTriggered" && f.edited {
		f.repairsAfterEdit++
	}
	if !own {
		return
	}
	f.recorded[reason]++
	f.repairOpen = f.repairOpen || reason == "RestartTriggered"
}

// readCreate takes a pod created for the Instance.
func (f *repairTrace) readCreate(revision string) {
	if f.edited {
		f.podsAfterEdit++
		f.created = revision
		return
	}
	if f.repairOpen {
		f.replacementUp, f.readyBeforeEdit = true, false
	}
}

// owedMisses lists the event terms of the reading the trace does not
// record at their count.
func (f *repairTrace) owedMisses(reading editDuringRepair) []string {
	var problems []string
	for _, term := range reading.owes {
		reason, count, _ := strings.Cut(term, ":")
		want, err := strconv.Atoi(count)
		if err != nil {
			problems = append(problems, fmt.Sprintf("the term %q names no count", term))
			continue
		}
		if got := f.recorded[reason]; got != want {
			problems = append(problems, fmt.Sprintf("%s names Instance %d %d time(s), want %d", reason, reading.instance, got, want))
		}
	}
	return problems
}

// podSetWords says how many pods one rebuild of an Instance creates.
func podSetWords(members int) string {
	if members == 1 {
		return "one"
	}
	return fmt.Sprintf("one set of %d", members)
}

// readEditDuringRepair lists where the trace departs from the reading.
func readEditDuringRepair(trace string, reading editDuringRepair) []string {
	f := scanRepairTrace(trace, strconv.Itoa(reading.instance))
	if !f.edited {
		return []string{"the walk stages no edit of the revision"}
	}
	problems := f.owedMisses(reading)
	if f.repairsAfterEdit > 0 {
		problems = append(problems, fmt.Sprintf("RestartTriggered is recorded %d time(s) after the edit, want none", f.repairsAfterEdit))
	}
	if !f.replacementUp {
		problems = append(problems, fmt.Sprintf("no pod of Instance %d's repair exists when the edit lands", reading.instance))
	}
	if f.readyBeforeEdit {
		problems = append(problems, fmt.Sprintf("the pod the repair created for Instance %d reported Ready before the edit, so the repair was not open", reading.instance))
	}
	if set := max(reading.members, 1); f.podsAfterEdit != set {
		problems = append(problems, fmt.Sprintf("Instance %d gets %d new pod(s) after the edit, want %s", reading.instance, f.podsAfterEdit, podSetWords(set)))
	}
	if f.created != "" && !strings.HasSuffix(f.final, "-"+f.created) {
		problems = append(problems, fmt.Sprintf("the pod created after the edit carries revision %q, and Instance %d ends on %q", f.created, reading.instance, f.final))
	}
	return problems
}

// TestReadEditDuringRepairNamesEachDeparture feeds the reader traces that
// break one term each, so a reading that passes is one the reader checked.
func TestReadEditDuringRepairNamesEachDeparture(t *testing.T) {
	reading := editDuringRepair{scenario: "a", instance: 2, owes: []string{"RestartTriggered:1", "RestartRetargeted:1"}}
	good := []string{
		"tick=2 event Warning RestartTriggered OMENative component=engine instance=2 restart triggered",
		"tick=3 pod create name=svc-a-engine-2-default-0 revision=aaaa incarnation=2 ordinal=0",
		"tick=4 apply spec.revision image=v2 now=t+10s",
		"tick=4 event Normal RestartRetargeted OMENative component=engine instance=2 restart replaces the pod set",
		"tick=5 pod create name=svc-a-engine-2-default-0 revision=bbbb incarnation=3 ordinal=0",
		"tick=6 apply pod.ready[source] pod=svc-a-engine-2-default-0 now=t+30s",
		"tick=6 row=2 write incarnation=3 phase=Ready runningRevision=svc-a-engine-bbbb op=nil",
	}
	if problems := readEditDuringRepair(strings.Join(good, "\n"), reading); len(problems) != 0 {
		t.Fatalf("the reader faults a trace that holds the reading: %v", problems)
	}
	// with puts lines ahead of the line at position at; without leaves that line out.
	with := func(at int, lines ...string) string {
		out := append([]string{}, good[:at]...)
		out = append(out, lines...)
		return strings.Join(append(out, good[at:]...), "\n")
	}
	without := func(at int) string {
		return strings.Join(append(append([]string{}, good[:at]...), good[at+1:]...), "\n")
	}
	cases := []struct {
		name, trace, want string
	}{
		{"a second repair after the edit", with(5, "tick=5 event Warning RestartTriggered OMENative component=engine instance=2 restart triggered"), "after the edit"},
		{"a repair of a peer after the edit", with(5, "tick=5 event Warning RestartTriggered OMENative component=engine instance=0 restart triggered"), "after the edit"},
		{"two pods after the edit", with(6, "tick=5 pod create name=svc-a-engine-2-default-1 revision=bbbb incarnation=3 ordinal=1"), "2 new pod(s) after the edit"},
		{"the replacement Ready before the edit", with(2, "tick=3 apply pod.ready[source] pod=svc-a-engine-2-default-0 now=t+9s"), "reported Ready before the edit"},
		{"no replacement before the edit", without(1), "no pod of Instance 2's repair exists"},
		{"no word that the repair followed the edit", without(3), "RestartRetargeted names Instance 2 0 time(s)"},
		{"the new pod on another revision", strings.Replace(strings.Join(good, "\n"), "runningRevision=svc-a-engine-bbbb", "runningRevision=svc-a-engine-cccc", 1), "ends on"},
		{"no edit", without(2), "no edit of the revision"},
	}
	for _, tc := range cases {
		problems := strings.Join(readEditDuringRepair(tc.trace, reading), "; ")
		if !strings.Contains(problems, tc.want) {
			t.Errorf("%s: the reader says %q, want a line naming %q", tc.name, problems, tc.want)
		}
	}
}
