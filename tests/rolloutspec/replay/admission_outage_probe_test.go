package replay_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// admissionOutageReading is what one walk's golden shows while the
// apiserver cannot reach the pod admission webhook: held is the number of
// Instances whose create the outage refuses, each named by exactly one
// InstanceAdmissionUnavailable warning and holding its row with the wait
// recorded until its create lands; zero when the outage is met by nobody.
// owes and forbids are event reasons: a held walk owes the warning, a walk
// that holds nobody forbids it.
type admissionOutageReading struct {
	scenario string
	held     int
	owes     []string
	forbids  []string
}

// admissionOutageReadings are the family's walks: a settled Component, a
// push by surge or drain first at three moments, a scale-up, a move, a
// revert, a strategy edit and a runtime edit, each ended once the wait is
// recorded or after the hold window, and a short outage over a row left
// Creating. The revert gives the surge up and creates nothing, so it holds
// nobody, as the settled Component does.
var admissionOutageReadings = []admissionOutageReading{
	{scenario: "four-instances-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-recreate-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-recreate-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-recreate-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-recreate-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-scaled-up-to-five-admission-unreachable-as-the-scale-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-scaled-up-to-five-admission-unreachable-as-the-scale-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-settled-admission-unreachable-then-restored", forbids: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-after-the-hold-window", forbids: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-once-the-hold-is-recorded", forbids: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "four-instances-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-one-moved-off-its-node-admission-unreachable-as-the-move-is-accepted-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-recreate-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-recreate-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-recreate-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-recreate-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-recreate-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-runtime-edit-surge-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-scaled-up-to-three-admission-unreachable-as-the-scale-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-scaled-up-to-three-admission-unreachable-as-the-scale-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-settled-admission-unreachable-then-restored", forbids: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-admission-unreachable-as-the-first-old-pod-goes-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-admission-unreachable-as-the-push-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-admission-unreachable-as-the-push-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-admission-unreachable-at-the-first-new-pod-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-admission-unreachable-at-the-first-new-pod-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-after-the-hold-window", forbids: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-reverted-at-the-first-new-pod-admission-unreachable-as-the-revert-lands-restored-once-the-hold-is-recorded", forbids: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-after-the-hold-window", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "two-gangs-surge-push-switched-to-recreate-at-the-first-new-pod-admission-unreachable-as-the-edit-lands-restored-once-the-hold-is-recorded", held: 1, owes: []string{"InstanceAdmissionUnavailable"}},
	{scenario: "idle-creating-admission-unreachable-then-restored", forbids: []string{"InstanceAdmissionUnavailable"}},
}

// The trace lines the probe reads: a create refused by the outage, a
// create that landed, a row carrying the wait, and an event.
var (
	refusedCreateLine = regexp.MustCompile(`^tick=([0-9]+) pod create-rejected name=(\S+) rejection=api\.admissionUnavailable$`)
	landedCreateLine  = regexp.MustCompile(`^tick=([0-9]+) pod create name=(\S+) `)
	waitingRowLine    = regexp.MustCompile(`^tick=[0-9]+ row=([0-9]+) write .*waiting=AdmissionUnavailable`)
	warningLine       = regexp.MustCompile(`^tick=[0-9]+ event Warning ([A-Za-z]+) OMENative(?: component=engine instance=([0-9]+))?`)
	podIndexInName    = regexp.MustCompile(`^svc-a-engine-([0-9]+)-`)
)

// admissionWarningsAllowed are the warnings a walk of the family may
// record: the one that names the webhook, the move's own word that its
// surge create waits, and the expiry of the move that leaves a row Creating
// before the short outage. Anything else, a Failed row or a repair above
// all, is not the outage's to record.
var admissionWarningsAllowed = map[string]bool{"InstanceAdmissionUnavailable": true, "MigrationSurgeCreateBlocked": true, "MigrationExpired": true}

// TestAdmissionOutageHoldsTheCreateAndNothingElse replays each walk, holds
// its trace to the golden and reads the golden: every refused create is
// the same pod refused on consecutive ticks and created once on the tick
// the webhook answers again; its row records the wait; the Instance is
// named by one warning; no other warning is recorded; and every pod name
// is created once.
func TestAdmissionOutageHoldsTheCreateAndNothingElse(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, reading := range admissionOutageReadings {
		tc, ok := byName[reading.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", reading.scenario)
		}
		t.Run(reading.scenario, func(t *testing.T) {
			t.Parallel()
			trace := runScenario(t, tc.scenario)
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the trace of %s is not its golden; record it before reading it", reading.scenario)
			}
			recorded := goldenEventReasons(trace)
			for _, term := range reading.owes {
				if !recorded[term] {
					t.Errorf("no %s event is recorded; the golden records %s", term, strings.Join(sortedReasons(recorded), ", "))
				}
			}
			for _, term := range reading.forbids {
				if recorded[term] {
					t.Errorf("%s is recorded where the reading forbids it", term)
				}
			}
			readAdmissionOutage(t, trace, reading.held)
		})
	}
}

func readAdmissionOutage(t *testing.T, trace string, held int) {
	t.Helper()
	refusedTicks := map[string][]int{}
	created := map[string][]int{}
	waiting := map[string]bool{}
	warnings := map[string]int{}
	for _, line := range strings.Split(trace, "\n") {
		switch {
		case refusedCreateLine.MatchString(line):
			m := refusedCreateLine.FindStringSubmatch(line)
			refusedTicks[m[2]] = append(refusedTicks[m[2]], tickOf(t, m[1]))
		case landedCreateLine.MatchString(line):
			m := landedCreateLine.FindStringSubmatch(line)
			created[m[2]] = append(created[m[2]], tickOf(t, m[1]))
		case waitingRowLine.MatchString(line):
			waiting[waitingRowLine.FindStringSubmatch(line)[1]] = true
		case warningLine.MatchString(line):
			noteAdmissionWarning(t, warningLine.FindStringSubmatch(line), warnings)
		}
	}
	heldIndices := map[string]bool{}
	for pod, ticks := range refusedTicks {
		index := podIndexInName.FindStringSubmatch(pod)[1]
		heldIndices[index] = true
		for i := 1; i < len(ticks); i++ {
			if ticks[i] != ticks[i-1]+1 {
				t.Errorf("pod %s is refused on ticks %v; the create is retried on every pass while the outage stands", pod, ticks)
				break
			}
		}
		landed := created[pod]
		if len(landed) != 1 || landed[0] != ticks[len(ticks)-1]+1 {
			t.Errorf("pod %s is refused on ticks %v and created on ticks %v; it is created once, on the tick the webhook answers again", pod, ticks, landed)
		}
		if !waiting[index] {
			t.Errorf("row %s never records the wait while the create of %s is refused", index, pod)
		}
	}
	if len(heldIndices) != held {
		t.Errorf("%d Instance(s) held by the outage, want %d", len(heldIndices), held)
	}
	for index := range heldIndices {
		if warnings[index] != 1 {
			t.Errorf("Instance %s is named by %d InstanceAdmissionUnavailable warning(s), want one per episode", index, warnings[index])
		}
	}
	for index, n := range warnings {
		if !heldIndices[index] {
			t.Errorf("Instance %s is named by %d InstanceAdmissionUnavailable warning(s) and no create of it was refused", index, n)
		}
	}
	for pod, ticks := range created {
		if len(ticks) != 1 {
			t.Errorf("pod %s is created on ticks %v; each pod slot is created once", pod, ticks)
		}
	}
}

// noteAdmissionWarning counts a warning that names the webhook against its
// Instance and refuses any other warning.
func noteAdmissionWarning(t *testing.T, m []string, warnings map[string]int) {
	t.Helper()
	if !admissionWarningsAllowed[m[1]] {
		t.Errorf("warning %s is recorded; an admission outage records no other warning", m[1])
	}
	if m[1] == "InstanceAdmissionUnavailable" {
		warnings[m[2]]++
	}
}

func tickOf(t *testing.T, s string) int {
	t.Helper()
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}
