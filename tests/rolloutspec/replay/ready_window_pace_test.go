package replay_test

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// readyWindowPace names a walk read for what minReadySeconds promises: a
// new pod counts as available only once it has been Ready for that long.
// Two things follow.
//
// The pace of a roll. A roll may have maxSurge plus maxUnavailable
// Instances in flight. It takes one more only while fewer than that many
// of the earlier ones are unproven, and an Instance is unproven until all
// its new pods have been Ready for the window.
//
// What the engine does with a new pod set. Under RecreatePod, in place and
// on a scale-up the Instance's row comes to read Ready on the version.
// Under a surge the old pods leave service. Neither may happen before the
// new pods have been Ready for the window.
//
// window is the walk's minReadySeconds and inFlight its maxSurge plus
// maxUnavailable. The other three numbers are the golden's own, so a
// recording that changes pace no longer matches its row. taken counts the
// pod sets the walk builds, one for each Instance and version. shortest is
// the shortest wait in seconds from one set turning Ready to a later
// Instance being taken toward the same version, and 0 when none was taken
// after a Ready one. soonest is the shortest wait in seconds from a set
// turning Ready to the engine acting on it as available.
type readyWindowPace struct {
	scenario string
	window   int32
	inFlight int
	taken    int
	shortest int
	soonest  int
}

// readyWindowPaces are the walks read for their pace; a family's rows file
// appends its walks from init.
var readyWindowPaces []readyWindowPace

// readyWindowSet is the new pod set of one Instance on one version. taken
// is when the roll took the Instance: its first new pod appeared, or a pod
// of another version at its index began to leave, whichever came first.
// ready is when the whole set first reported Ready. counted says the
// engine has acted on the set as available, and waited how long the pods
// had been Ready then. early holds the finding when they were not Ready.
type readyWindowSet struct {
	index   int32
	version string
	taken   time.Time
	ready   time.Time
	waited  time.Duration
	isReady bool
	counted bool
	early   string
}

// readyWindowReader follows one walk tick by tick.
type readyWindowReader struct {
	began bool
	// running are the versions the pods ran when the walk began, and stood
	// the Instances that had pods then.
	running map[string]bool
	stood   map[int32]bool
	// since is the first tick each version was in the walk. left is, per
	// version, when a pod of another version at each index began to leave.
	// leaving are the pods already seen on their way out, by UID.
	since   map[string]time.Time
	left    map[string]map[int32]time.Time
	leaving map[string]bool
	// sets are the pod sets by version and Instance, and order lists them
	// as the walk opened them.
	sets  map[string]*readyWindowSet
	order []*readyWindowSet
}

func newReadyWindowReader() *readyWindowReader {
	return &readyWindowReader{
		running: map[string]bool{}, stood: map[int32]bool{}, since: map[string]time.Time{},
		left: map[string]map[int32]time.Time{}, leaving: map[string]bool{}, sets: map[string]*readyWindowSet{},
	}
}

func readyWindowKey(version string, index int32) string {
	return fmt.Sprintf("%s/%d", version, index)
}

// read takes one tick's view: the pods as the apiserver lists them after
// the pass, and the rows the pass left.
func (r *readyWindowReader) read(view replay.TickView) {
	indexes := make([]int32, 0, len(view.Pods))
	for index := range view.Pods {
		indexes = append(indexes, index)
	}
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] < indexes[j] })
	if !r.began {
		r.began = true
		for _, index := range indexes {
			r.stood[index] = len(view.Pods[index]) > 0
			for _, pod := range view.Pods[index] {
				r.running[pod.Labels[query.LabelRevisionHash]] = true
			}
		}
	}
	// A version is in the walk from the tick a row first starts toward it,
	// or a pod first carries it.
	for i := range view.Rows {
		if op := view.Rows[i].Operation; op != nil {
			r.note(query.RevisionHashFromControllerRevisionName(op.TargetRevision), view.Now)
		}
	}
	for _, index := range indexes {
		for _, pod := range view.Pods[index] {
			if pod.DeletionTimestamp == nil {
				r.note(pod.Labels[query.LabelRevisionHash], view.Now)
			}
		}
	}
	for _, index := range indexes {
		r.noteLeaving(view, index)
		r.open(view, index)
	}
	for _, set := range r.order {
		r.follow(view, set)
	}
	r.drains(view)
}

// note records the first tick a version is in the walk.
func (r *readyWindowReader) note(version string, now time.Time) {
	if _, known := r.since[version]; !known && version != "" {
		r.since[version] = now
	}
}

// noteLeaving records, for every version already in the walk, the first
// tick a pod of another version at the Instance's index is seen on its way
// out.
func (r *readyWindowReader) noteLeaving(view replay.TickView, index int32) {
	for _, pod := range view.Pods[index] {
		if pod.DeletionTimestamp == nil || r.leaving[string(pod.UID)] {
			continue
		}
		r.leaving[string(pod.UID)] = true
		for version := range r.since {
			if version == pod.Labels[query.LabelRevisionHash] {
				continue
			}
			if r.left[version] == nil {
				r.left[version] = map[int32]time.Time{}
			}
			if _, noted := r.left[version][index]; !noted {
				r.left[version][index] = view.Now
			}
		}
	}
}

// open starts a set for every version the Instance's live pods carry that
// it did not run when the walk began. A pod patched where it stands joins
// on the tick its label first names the version.
func (r *readyWindowReader) open(view replay.TickView, index int32) {
	for _, pod := range view.Pods[index] {
		version := pod.Labels[query.LabelRevisionHash]
		if pod.DeletionTimestamp != nil || (r.running[version] && r.stood[index]) {
			continue
		}
		key := readyWindowKey(version, index)
		if r.sets[key] != nil {
			continue
		}
		set := &readyWindowSet{index: index, version: version, taken: view.Now}
		if left, ok := r.left[version][index]; ok && left.Before(set.taken) {
			set.taken = left
		}
		r.sets[key] = set
		r.order = append(r.order, set)
	}
}

// readyNow reports whether every pod of the set is Ready on this tick, and
// the latest instant one of them turned Ready. A Ready that predates the
// take is the old run's, as on a pod patched where it stands.
func (r *readyWindowReader) readyNow(view replay.TickView, set *readyWindowSet) (bool, time.Time) {
	members, ready := 0, true
	var latest time.Time
	for _, pod := range view.Pods[set.index] {
		if pod.DeletionTimestamp != nil || pod.Labels[query.LabelRevisionHash] != set.version {
			continue
		}
		members++
		since, is := readyWindowReadySince(pod)
		if !is || since.Before(set.taken) {
			ready = false
			continue
		}
		if since.After(latest) {
			latest = since
		}
	}
	return ready && members >= int(max(view.Spec.PodsPerInstance, 1)), latest
}

// readyWindowReadySince is the instant a pod's Ready condition turned True.
func readyWindowReadySince(pod *corev1.Pod) (time.Time, bool) {
	if rolloutspec.PodEnded(pod) || !podreadiness.IsPodReady(pod) {
		return time.Time{}, false
	}
	for i := range pod.Status.Conditions {
		if c := &pod.Status.Conditions[i]; c.Type == corev1.PodReady {
			return c.LastTransitionTime.Time, true
		}
	}
	return time.Time{}, false
}

// follow reads one set on one tick: whether all its pods are Ready, and
// whether its row has come to read Ready on the version.
func (r *readyWindowReader) follow(view replay.TickView, set *readyWindowSet) {
	if ready, latest := r.readyNow(view, set); ready && !set.isReady {
		set.isReady, set.ready = true, latest
	}
	for i := range view.Rows {
		row := &view.Rows[i]
		if row.Index == set.index && row.Phase == types.InstancePhaseReady && row.Operation == nil &&
			query.RevisionHashFromControllerRevisionName(row.RunningRevision) == set.version {
			r.count(view, set, fmt.Sprintf("the row of Instance %d reads Ready on %s", set.index, set.version))
		}
	}
}

// drains reads a surge: the first tick a pod of the version an Instance
// runs has left service while the Instance's replacement set stands. A
// single pod's replacement stands at the same index. A gang's is built at
// the spare index its operation names.
func (r *readyWindowReader) drains(view replay.TickView) {
	gang := view.Spec.PodsPerInstance > 1
	for i := range view.Rows {
		row := &view.Rows[i]
		if row.Operation == nil {
			continue
		}
		version := query.RevisionHashFromControllerRevisionName(row.Operation.TargetRevision)
		running := query.RevisionHashFromControllerRevisionName(row.RunningRevision)
		index := row.Index
		if gang && row.Operation.SurgeIndex != nil {
			index = *row.Operation.SurgeIndex
		}
		set := r.sets[readyWindowKey(version, index)]
		if set == nil || set.counted || running == "" || running == version {
			continue
		}
		for _, pod := range view.Pods[row.Index] {
			if pod.Labels[query.LabelRevisionHash] != running {
				continue
			}
			if pod.DeletionTimestamp != nil || !podreadiness.IsServing(pod) {
				r.count(view, set, fmt.Sprintf("the %s pods of Instance %d leave service for %s", running, row.Index, version))
				break
			}
		}
	}
}

// count records the first tick the engine acts on a set as available. The
// set's pods must all be Ready on that tick.
func (r *readyWindowReader) count(view replay.TickView, set *readyWindowSet, what string) {
	if set.counted {
		return
	}
	set.counted = true
	ready, latest := r.readyNow(view, set)
	if !ready {
		set.early = fmt.Sprintf("tick %d: %s while the new pods at index %d are not all Ready", view.Tick, what, set.index)
		return
	}
	set.waited = view.Now.Sub(latest)
}

// byVersion groups the sets by version, each group in the order the roll
// took its Instances.
func (r *readyWindowReader) byVersion() [][]*readyWindowSet {
	var versions []string
	groups := map[string][]*readyWindowSet{}
	for _, set := range r.order {
		if groups[set.version] == nil {
			versions = append(versions, set.version)
		}
		groups[set.version] = append(groups[set.version], set)
	}
	out := make([][]*readyWindowSet, 0, len(versions))
	for _, version := range versions {
		sets := groups[version]
		sort.SliceStable(sets, func(i, j int) bool { return sets[i].taken.Before(sets[j].taken) })
		out = append(out, sets)
	}
	return out
}

// pace applies the rule of the pace: an Instance taken while inFlight
// earlier ones of the same version were unproven is a finding. It also
// returns the shortest wait in seconds from a set turning Ready to a later
// take.
func (r *readyWindowReader) pace(window time.Duration, inFlight int) (findings []string, shortest int) {
	for _, sets := range r.byVersion() {
		for i, set := range sets {
			unproven := 0
			for _, earlier := range sets[:i] {
				if !earlier.isReady || earlier.ready.After(set.taken) {
					unproven++
					continue
				}
				wait := set.taken.Sub(earlier.ready)
				if seconds := int(wait / time.Second); shortest == 0 || seconds < shortest {
					shortest = seconds
				}
				if wait < window {
					unproven++
				}
			}
			if unproven >= max(inFlight, 1) {
				findings = append(findings, fmt.Sprintf("Instance %d was taken toward %s while %d earlier one(s) had not been Ready for %s; the budgets allow %d in flight",
					set.index, set.version, unproven, window, inFlight))
			}
		}
	}
	return findings, shortest
}

// counts lists every set the engine acted on as available before its pods
// had been Ready for the window, and returns the shortest such wait in
// seconds.
func (r *readyWindowReader) counts(window time.Duration) (findings []string, soonest int) {
	soonest = -1
	for _, set := range r.order {
		switch {
		case !set.counted:
			continue
		case set.early != "":
			findings = append(findings, set.early)
			continue
		case set.waited < window:
			findings = append(findings, fmt.Sprintf("the engine acted on the %s pods at index %d as available %s after they turned Ready; the window is %s",
				set.version, set.index, set.waited, window))
		}
		if seconds := int(set.waited / time.Second); soonest < 0 || seconds < soonest {
			soonest = seconds
		}
	}
	return findings, max(soonest, 0)
}

// readyWindowWalk replays one walk under the reader. A control replays a
// timeline written for another pace, so its run may stop at an event that
// no longer fits; the ticks before it are what the control reads.
func readyWindowWalk(t *testing.T, scenario *replay.Scenario, control bool) *readyWindowReader {
	t.Helper()
	reader := newReadyWindowReader()
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: reader.read})
	if err != nil && !control {
		t.Fatalf("run %s: %v\npartial trace:\n%s", scenario.Scenario, err, trace)
	}
	return reader
}

// readyWindowRows pairs every row with its scenario and checks that the
// row states the scenario's own window and budgets.
func readyWindowRows(t *testing.T, each func(t *testing.T, row readyWindowPace, scenario *replay.Scenario)) {
	t.Helper()
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, row := range readyWindowPaces {
		scenario, ok := byName[row.scenario]
		if !ok {
			t.Fatalf("scenario %s not found", row.scenario)
		}
		spec := scenario.Initial.Spec
		surge, errSurge := strconv.Atoi(spec.MaxSurge)
		unavailable, errUnavailable := strconv.Atoi(spec.MaxUnavailable)
		if errSurge != nil || errUnavailable != nil {
			t.Fatalf("%s: maxSurge %q and maxUnavailable %q must be whole numbers for this table", row.scenario, spec.MaxSurge, spec.MaxUnavailable)
		}
		if spec.MinReadySeconds != row.window || surge+unavailable != row.inFlight || row.window <= 0 {
			t.Fatalf("%s: the scenario sets a window of %d s and %d in flight; the row says %d s and %d, and a row needs a window",
				row.scenario, spec.MinReadySeconds, surge+unavailable, row.window, row.inFlight)
		}
		t.Run(row.scenario, func(t *testing.T) {
			t.Parallel()
			each(t, row, scenario)
		})
	}
}

// TestTheReadyWindowPacesTheRollAndTheRow reads every listed walk on every
// tick. No Instance is taken while the budgets' worth of earlier ones is
// unproven. No row reads Ready, and no old pod leaves service under a
// surge, before the new pods have been Ready for the window.
func TestTheReadyWindowPacesTheRollAndTheRow(t *testing.T) {
	readyWindowRows(t, func(t *testing.T, row readyWindowPace, scenario *replay.Scenario) {
		window := time.Duration(row.window) * time.Second
		reader := readyWindowWalk(t, scenario, false)
		paceFindings, shortest := reader.pace(window, row.inFlight)
		countFindings, soonest := reader.counts(window)
		for _, finding := range append(paceFindings, countFindings...) {
			t.Error(finding)
		}
		if len(reader.order) != row.taken || shortest != row.shortest || soonest != row.soonest {
			t.Errorf("the walk builds %d pod sets, takes an Instance %d s after an earlier one turned Ready at the soonest and acts on a set %d s after its pods turned Ready; the row says %d, %d s and %d s",
				len(reader.order), shortest, soonest, row.taken, row.shortest, row.soonest)
		}
		t.Logf("pod sets %d; shortest wait to the next take %d s; soonest count %d s (window %d s, %d in flight)", len(reader.order), shortest, soonest, row.window, row.inFlight)
	})
}

// TestWithoutTheWindowAPodSetCountsTooEarly is the control of the second
// reading. Each walk is replayed with minReadySeconds taken off its spec
// and read against the row's window: the engine then acts on readiness
// alone, and the reader must say so.
func TestWithoutTheWindowAPodSetCountsTooEarly(t *testing.T) {
	readyWindowRows(t, func(t *testing.T, row readyWindowPace, scenario *replay.Scenario) {
		reader := readyWindowWalk(t, withoutTheWindow(scenario), true)
		if findings, _ := reader.counts(time.Duration(row.window) * time.Second); len(findings) == 0 {
			t.Fatalf("with no window the engine acts on readiness alone, and the reader found no pod set counted early")
		}
	})
}

// TestAWindowNoWalkWaitedOutFailsThePace is the control of the pace
// reading. Each walk's own ticks are read against a window of one hour,
// which no walk waits out: every earlier Instance then counts as unproven,
// so the first one taken past the budgets must be a finding.
func TestAWindowNoWalkWaitedOutFailsThePace(t *testing.T) {
	readyWindowRows(t, func(t *testing.T, row readyWindowPace, scenario *replay.Scenario) {
		reader := readyWindowWalk(t, scenario, false)
		most := 0
		for _, sets := range reader.byVersion() {
			most = max(most, len(sets))
		}
		if most <= row.inFlight {
			t.Skipf("the walk takes %d Instance(s) toward one version and the budgets allow %d in flight: no take can be early", most, row.inFlight)
		}
		if findings, _ := reader.pace(time.Hour, row.inFlight); len(findings) == 0 {
			t.Fatalf("read against a window of one hour the walk must show an Instance taken too early, and the reader found none")
		}
	})
}

// readyWindowShorterBy are the seconds the third control takes off a walk's
// window.
var readyWindowShorterBy = []int32{1, 3}

// withAWindowOf is the same timeline under another minReadySeconds.
func withAWindowOf(scenario *replay.Scenario, seconds int32) *replay.Scenario {
	other := *scenario
	other.Initial.Spec.MinReadySeconds = seconds
	return &other
}

// readyWindowWrites are the lines of a trace that hold what the engine
// wrote. The walk's own lines are left out: its notes and the events it
// stages. So is the line in which a pass says when it wants the next one.
// On a scale-up that line names the window's end, so it moves with the
// window while the engine writes the same things.
func readyWindowWrites(trace string) []string {
	var writes []string
	for _, line := range strings.Split(trace, "\n") {
		_, rest, _ := strings.Cut(line, " ")
		if rest == "" || strings.HasPrefix(rest, "note ") || strings.HasPrefix(rest, "apply ") || strings.HasPrefix(rest, "pass result=") {
			continue
		}
		writes = append(writes, line)
	}
	return writes
}

// readyWindowFirstDifference is the first line at which two runs of one
// timeline wrote something else, read only as far as both runs go. A run
// that stops early is no difference by itself.
func readyWindowFirstDifference(own, other []string) (string, bool) {
	for i := range min(len(own), len(other)) {
		if own[i] != other[i] {
			return own[i], true
		}
	}
	return "", false
}

// TestAShorterWindowChangesTheWalk is the control of the walks themselves.
// A walk shows how long the engine waits only when it calls the engine
// just before the window ends: an engine that waited a shorter time would
// act at that pass. Each walk is replayed with minReadySeconds one second
// and three seconds shorter, and the engine's writes must differ from the
// walk's own run.
func TestAShorterWindowChangesTheWalk(t *testing.T) {
	readyWindowRows(t, func(t *testing.T, row readyWindowPace, scenario *replay.Scenario) {
		own, err := replay.Run(context.Background(), scenario, replay.Options{})
		if err != nil {
			t.Fatalf("run %s: %v\npartial trace:\n%s", scenario.Scenario, err, own)
		}
		for _, less := range readyWindowShorterBy {
			// The timeline is written for the walk's own pace, so a run
			// under another window may stop at an event that does not fit.
			shorter, _ := replay.Run(context.Background(), withAWindowOf(scenario, row.window-less), replay.Options{})
			line, differs := readyWindowFirstDifference(readyWindowWrites(own), readyWindowWrites(shorter))
			if !differs {
				t.Errorf("under a window of %d s the walk records the writes it records under its own %d s: no pass shows the last %d s of the wait",
					row.window-less, row.window, less)
				continue
			}
			t.Logf("a window of %d s changes the engine's writes; the first line that differs in the walk's own run: %s", row.window-less, line)
		}
	})
}
