package rolloutspec

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Reading Y says that a lost Instance is charged to the
// budget once. Each replay lane counts it with a watch of its own, because
// each lane sees a tick differently. This file holds what the two watches
// share: the settle span, what a Budget hold's reason names, and the
// numbers a watch reports for a walk.

const (
	// LossSettleTicks is how many ticks in a row the picture stands before
	// a watch refuses it. A tick is one pass of the controller. A side that
	// holds on a gate gets a pass at least every 5 seconds, so a picture
	// that stands for 15 seconds has stood through three passes or more.
	LossSettleTicks = 3
	// LossSettleSpan is the same bound on the walk's own clock. A watch
	// also refuses a picture that two ticks in a row show this far apart.
	LossSettleSpan = 15 * time.Second
)

var (
	// holdBudget finds the budget a hold's reason names.
	holdBudget = regexp.MustCompile(`budget (\d+) exhausted`)
	// The forms a hold names a charged Instance in: down or proving on
	// the roll's revision, one beside the roll, and the group budget's
	// own list.
	notServingOnRevision = regexp.MustCompile(`\bInstances? (\d+(?:, \d+)*) on revision \S+ (?:not serving|serving, not yet proven)`)
	notServingBeside     = regexp.MustCompile(`\bInstance (\d+) not serving`)
	countedUnavailable   = regexp.MustCompile(`counted as unavailable: ([^;]*)`)
	// statedWindow finds the window a hold states for an Instance it names as
	// up for less than that window.
	statedWindow  = regexp.MustCompile(`\bInstance (\d+) (?:not serving|on revision \S+ serving, not yet proven) \([^;]*?less than the (\d+)s window`)
	ordinalOrSpan = regexp.MustCompile(`(\d+)(?: to (\d+))?`)
)

// HoldBudget reads the budget a hold's reason names. It reports false for a
// reason that names none.
func HoldBudget(reason string) (int, bool) {
	named := holdBudget.FindStringSubmatch(reason)
	if named == nil {
		return 0, false
	}
	budget, err := strconv.Atoi(named[1])
	return budget, err == nil
}

// HoldNamesNotServing lists, in order, the Instances a hold's reason names
// as not serving or as serving, not yet proven. These are the Instances
// the hold charges to its budget beside the operations in flight.
func HoldNamesNotServing(reason string) []int32 {
	var out []int32
	add := func(n int) {
		if !slices.Contains(out, int32(n)) {
			out = append(out, int32(n))
		}
	}
	for _, m := range notServingOnRevision.FindAllStringSubmatch(reason, -1) {
		for _, text := range strings.Split(m[1], ", ") {
			if n, err := strconv.Atoi(text); err == nil {
				add(n)
			}
		}
	}
	for _, m := range notServingBeside.FindAllStringSubmatch(reason, -1) {
		if n, err := strconv.Atoi(m[1]); err == nil {
			add(n)
		}
	}
	for _, clause := range countedUnavailable.FindAllStringSubmatch(reason, -1) {
		for _, m := range ordinalOrSpan.FindAllStringSubmatch(clause[1], -1) {
			first, _ := strconv.Atoi(m[1])
			last := first
			if m[2] != "" {
				last, _ = strconv.Atoi(m[2])
			}
			for n := first; n <= last; n++ {
				add(n)
			}
		}
	}
	slices.Sort(out)
	return out
}

// HoldStatesWindows reads, for each Instance a hold names as up for less
// than a window, the window the hold states.
func HoldStatesWindows(reason string) map[int32]metav1.Duration {
	out := map[int32]metav1.Duration{}
	for _, m := range statedWindow.FindAllStringSubmatch(reason, -1) {
		index, _ := strconv.Atoi(m[1])
		seconds, _ := strconv.Atoi(m[2])
		out[int32(index)] = metav1.Duration{Duration: time.Duration(seconds) * time.Second}
	}
	return out
}

// LossRun counts the ticks in a row on which the picture reading Y forbids
// stands for one side.
type LossRun struct {
	ticks int
	from  time.Time
	said  bool
}

// Stands records one more tick of the picture. It returns how many ticks in
// a row the picture has stood for, how long on the walk's clock, and
// whether this tick is the one a watch refuses: the first that reaches
// LossSettleTicks, or LossSettleSpan on a second tick or later.
func (r *LossRun) Stands(now time.Time) (ticks int, span time.Duration, refuse bool) {
	if r.ticks++; r.ticks == 1 {
		r.from = now
	}
	span = now.Sub(r.from)
	if r.said || (r.ticks < LossSettleTicks && (r.ticks < 2 || span < LossSettleSpan)) {
		return r.ticks, span, false
	}
	r.said = true
	return r.ticks, span, true
}

// Refused reports a run a watch has refused already.
func (r *LossRun) Refused() bool { return r.said }

// Ends ends the run: the picture does not stand on this tick.
func (r *LossRun) Ends() { *r = LossRun{} }

// LossTally is what a watch of reading Y counted on one walk.
type LossTally struct {
	// Taken counts the Instances a loss took, and Ticks the ticks read
	// beside one. Down, Rebuilt and Waited count taken Instances tick by
	// tick: down, down with a rebuild open, and down while a lost pod holds
	// its name on a lost node.
	Taken, Ticks, Down, Rebuilt, Waited int
	// Idle counts the ticks with a taken Instance down and nobody
	// rebuilding it. Held counts the ticks a watch read a Budget hold on,
	// Room those whose hold has room, and Paced those whose hold has none.
	// The Instance lane reads a hold on an idle tick alone. The service
	// lane asks the group's gate on every tick with a taken Instance down.
	Idle, Held, Room, Paced int
	// Differs counts the paced ticks on which a count of operations alone
	// has room: the hold charges an Instance that has no operation.
	Differs int
	// Longest is the longest run of ticks with room that a watch did not
	// refuse.
	Longest int
}

// Numbers are the tally's counts in the order the fields stand, for a
// CountTally. Longest is no sum and is not among them.
func (t LossTally) Numbers() []int {
	return []int{t.Taken, t.Ticks, t.Down, t.Rebuilt, t.Waited, t.Idle, t.Held, t.Room, t.Paced, t.Differs}
}

// Charge is what one Budget hold charges to its budget beside the idle
// taken Instances: the budget its reason names, the rows with an operation,
// and the Instances it names as not serving where the pods bear it out.
type Charge struct {
	Budget, Operations, Credited int
}

// Total is the number of Instances charged.
func (c Charge) Total() int { return c.Operations + c.Credited }

// Room reports a budget with room for one more Instance.
func (c Charge) Room() bool { return c.Total()+1 <= c.Budget }

// RoomByOperationsAlone reports room by a count that charges the rows with
// an operation alone.
func (c Charge) RoomByOperationsAlone() bool { return c.Operations+1 <= c.Budget }

// Read counts one tick with an idle taken Instance into the tally and the
// run. charges are the Budget holds beside the Instance, in the order the
// tick shows them. It returns the charge with room and whether the watch
// refuses this tick, with how long the picture has stood.
func (t *LossTally) Read(run *LossRun, now time.Time, charges []Charge) (charge Charge, ticks int, span time.Duration, refuse bool) {
	t.Idle++
	room := slices.IndexFunc(charges, Charge.Room)
	if len(charges) > 0 {
		t.Held++
	}
	if room < 0 {
		if len(charges) > 0 {
			t.Paced++
			if slices.ContainsFunc(charges, Charge.RoomByOperationsAlone) {
				t.Differs++
			}
		}
		run.Ends()
		return Charge{}, 0, 0, false
	}
	t.Room++
	ticks, span, refuse = run.Stands(now)
	if !refuse && !run.Refused() {
		t.Longest = max(t.Longest, ticks)
	}
	return charges[room], ticks, span, refuse
}
