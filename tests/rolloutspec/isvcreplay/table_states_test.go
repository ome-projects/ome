package isvcreplay_test

import (
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"weak"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
)

// The four tables the InferenceService pass drives are read off each
// tick's view: the run from status.rollout, the plan condition, the plan
// verb's annotation and the pass's own adopt report; a coordination group
// from its status entry's phase and composite phase; a canary unit through
// the engine's own reader (rollout.StateOf) with the table's refinements
// read from the record, the phase and the step's gate; a Component's
// revision record from its three rolled-out fields, the run's recorded
// stable and the replica's rows and history. A unit's state when an event
// lands is the state the previous pass left it in; an event the pass
// produces lands on a revision record as the pass finds it, with the
// publication and the history of its own tick. The events of a tick are
// the ones the scenario stages, the ones read off the member publications
// the pass finds, and the ones read off what the pass changed.

// The table's state ids the readers produce. Each must be a declared state
// of its machine; TestTableStateIDsAreDeclared holds the lists.
const (
	runNoRun          = "NoRun"
	runPlanHeld       = "Parked"
	runOpen           = "Open"
	runAdopted        = "Adopted"
	runVerbPending    = "RepinPending"
	runClosed         = "Closed"
	runRejectedSticky = "RejectedSticky"

	coordUnobserved  = "Unobserved"
	coordSeqAwaiting = "SeqAwaiting"

	revisionEmpty        = "Empty"
	revisionSettled      = "Settled"
	revisionBehind       = "Behind"
	revisionAhead        = "Ahead"
	revisionRunStable    = "Pinned/Stable"
	revisionRunNoStable  = "Pinned/NoStable"
	revisionRunDisagrees = "Pinned/Disagrees"
)

// The machine names, as the scenarios prefix their cells.
const (
	machineRun          = "run"
	machineCoordination = "coordination"
	machineCanary       = "canary"
	machineRevision     = "revision"
)

// planVerbAnnotation is the annotation of the verb that re-reads the
// rollout plan under an open run; a tick that writes it lands on a run
// that reads the verb as pending.
const planVerbAnnotation = "ome.io/rollout-repin"

// tickEvent is one event a tick staged, or one the reader derived from
// what the pass found or changed. A staged event with no variant, and a
// derived event, carry no variant the table could read, so they match a
// row of any variant. A produced event is one the pass itself made (a run
// opened or closed, a unit started, a cutover cleared), as against a
// change of the world the pass found. staged marks the scenario's own
// events, component the member one names, and unit the canary unit whose
// move produced the event, so a reader can tell what the scenario and the
// pass did from what the reader itself infers.
type tickEvent struct {
	id, variant string
	anyVariant  bool
	produced    bool
	staged      bool
	component   string
	unit        string
}

// matches reports whether the event is the row's: the same id, with a
// variant the row admits.
func (e tickEvent) matches(event string, variants []string) bool {
	if e.id != event {
		return false
	}
	if e.anyVariant || e.variant == "" || len(variants) == 0 {
		return true
	}
	return containsString(variants, e.variant)
}

func derived(id string) tickEvent {
	return tickEvent{id: id, anyVariant: true}
}

// eventAliases maps a staged event to the names the other tables give the
// same fact: the driver applies both names with one applier.
var eventAliases = map[string][]string{
	"ctrl.resync":       {"pass.resync"},
	"pass.resync":       {"ctrl.resync"},
	"run.lost":          {"ctrl.runLost"},
	"ctrl.runLost":      {"run.lost"},
	"verb.repin":        {"plan.repin"},
	"plan.repin":        {"verb.repin"},
	"spec.planEdit":     {"plan.drift", "spec.groupEdited"},
	"plan.drift":        {"spec.planEdit", "spec.groupEdited"},
	"policy.unresolved": {"plan.unresolved"},
	"plan.unresolved":   {"policy.unresolved"},
	"spec.pause":        {"verb.pause"},
	"spec.unpause":      {"verb.unpause"},
	"ctrl.staleRead":    {"pass.staleRecord", "read.staleCopy"},
	"pass.staleRecord":  {"ctrl.staleRead", "read.staleCopy"},
	"read.staleCopy":    {"ctrl.staleRead", "pass.staleRecord"},
}

// withAliases lists a staged event under every name the tables give it;
// the other names carry no variant the table could read.
func withAliases(e tickEvent) []tickEvent {
	out := []tickEvent{e}
	for _, alias := range eventAliases[e.id] {
		out = append(out, derived(alias))
	}
	return out
}

// canaryUnit is one canary unit's reading: the states the reader can tell
// (two when it cannot tell the drain window apart), the record's step and
// pre-step hold, the step list the pass resolved for the unit, and the
// target set the bind presented to the unit.
type canaryUnit struct {
	states     []string
	step       int32
	preHold    bool
	budgetHeld bool
	steps      []v1beta1.RolloutGroupStep
	targetID   string
}

func (u canaryUnit) family() string {
	if len(u.states) == 0 {
		return ""
	}
	return strings.SplitN(u.states[0], "/", 2)[0]
}

// serviceSnapshot is every unit of the four tables after one pass.
type serviceSnapshot struct {
	run          string
	runID        string
	lastRun      bool
	targets      map[string]string // the run's recorded target per Component
	groups       map[string]string
	canaries     map[string]canaryUnit
	members      map[string][]string // each canary unit's members, by primary
	groupMembers map[string][]string // each coordination group's members, by index
	revisions    map[string]string
	verbs        []string // the one-shot verb annotations the service carries
}

// droppedRun is the run state a staged loss of the open run leaves
// before the pass reads it: Closed when a closed run is on record, else
// NoRun.
func (s serviceSnapshot) droppedRun() string {
	if s.lastRun {
		return runClosed
	}
	return runNoRun
}

// states lists the states some unit of one machine is in.
func (s serviceSnapshot) states(machine string) map[string]struct{} {
	out := map[string]struct{}{}
	switch machine {
	case machineRun:
		out[s.run] = struct{}{}
	case machineCoordination:
		for _, st := range s.groups {
			out[st] = struct{}{}
		}
	case machineCanary:
		for _, u := range s.canaries {
			for _, st := range u.states {
				out[st] = struct{}{}
			}
		}
	case machineRevision:
		for _, st := range s.revisions {
			out[st] = struct{}{}
		}
	}
	return out
}

// replicaView is one member's publication before a pass: the revision
// pair, the counters, whether a row reads Failed and whether the status
// trails the object.
type replicaView struct {
	present               bool
	current, update       string
	replicas, ready       int32
	updated, updatedReady int32
	failed, stale         bool
	pods                  []*corev1.Pod
}

func (v replicaView) converged() bool {
	return v.present && v.current != "" && v.current == v.update
}

// serviceTick is what one tick showed: the events that landed, the units
// before the pass and after it, the revision records as the pass found
// them, and the staged facts the reader threads: the plan verb written,
// the open run dropped, a forced promote, and the
// members whose stable ControllerRevision a staged collection left
// unretained.
type serviceTick struct {
	tick    int
	hadView bool
	events  []tickEvent
	before  serviceSnapshot
	after   serviceSnapshot
	// foundRevisions is each Component's revision record as the pass finds
	// it: the run and the record the previous pass left, read against the
	// replica's publication and the ControllerRevision history of this
	// tick, which the sweep and the replica controller move between passes.
	foundRevisions map[string]string
	planVerbStaged bool
	runLost        bool
	forceStaged    bool
	crCollected    []string
}

// note records what one staged event tells the reader beyond the event
// itself. A Failed phase written from outside (the record.legacy variants
// whose name starts with failedPhase) is the run table's canary.failed
// for the pass that reads it, whatever the executor makes of the phase
// afterwards.
func (tk *serviceTick) note(ev replay.TimelineEvent) {
	switch {
	case ev.ID == "verb.repin" || ev.ID == "plan.repin":
		tk.planVerbStaged = true
	case ev.ID == "run.lost" || ev.ID == "ctrl.runLost":
		tk.runLost = true
	case ev.ID == "verb.promoteForce":
		tk.forceStaged = true
	case ev.ID == "stable.crMissing":
		tk.crCollected = append(tk.crCollected, ev.Args.Component)
	case ev.ID == "record.legacy" && strings.HasPrefix(ev.Variant, "failedPhase"):
		tk.events = append(tk.events, derived("canary.failed"))
	}
}

// statesFor lists the states a unit of the machine is in when the event
// lands. The units are as the previous pass left them, with five
// readings the pass order gives: an event the pass produces lands on a
// revision record as the pass finds it, since the history and the
// publication the record is read against move between passes; an open
// run reads the plan verb as pending for every event of the tick but the
// verb itself, since the pass that finds the verb consumes it; a staged
// loss of the open run drops it before the pass reads anything, so every
// event of that tick lands on the dropped run; a pass that adopts a run
// reads the rest of its events under Adopted; and the run layer runs
// before the canary executors and the coordination pass, so a canary or
// coordination event the pass produces lands on the run as that pass
// left it.
func (tk *serviceTick) statesFor(machine string, e tickEvent) map[string]struct{} {
	states := tk.before.states(machine)
	if machine == machineRevision && e.produced && tk.foundRevisions != nil {
		return stateSet(tk.foundRevisions)
	}
	if machine != machineRun {
		return states
	}
	planVerb := e.id == "verb.repin" || e.id == "plan.repin"
	switch {
	case tk.planVerbStaged && runActive(tk.before.run) && !planVerb:
		states = map[string]struct{}{runVerbPending: {}}
	case tk.planVerbStaged && runActive(tk.before.run):
		states[runVerbPending] = struct{}{}
	case tk.runLost && runActive(tk.before.run):
		states = map[string]struct{}{tk.before.droppedRun(): {}}
	}
	afterStage := strings.HasPrefix(e.id, "canary.") || strings.HasPrefix(e.id, "coord.")
	if tk.hadView && (tk.after.run == runAdopted || afterStage) {
		states[tk.after.run] = struct{}{}
	}
	return states
}

// serviceTrace is one scenario read tick by tick. walks caches, per
// machine, each unit's latest walk before every tick (latestWalks).
type serviceTrace struct {
	name  string
	ticks []*serviceTick
	walks map[string][]map[string][]string
}

// serviceTraceReader records the events and service state at each tick.
// It reads the previous view after the other observers finish with it.
type serviceTraceReader struct {
	trace *serviceTrace
	// pending holds the latest view until the next tick or the end of the walk.
	pending   *replay.TickView
	next      int
	prev      serviceSnapshot
	published map[string]replicaView
	state     *threadState
	// left holds the status published by the previous pass.
	left *v1beta1.InferenceServiceStatus
}

// newServiceTraceReader reads the staged events of every tick off the
// scenario; the ticks' views come from the observer.
func newServiceTraceReader(tc loaded) *serviceTraceReader {
	tr := &serviceTrace{name: tc.name}
	for _, tk := range tc.scenario.Timeline {
		st := &serviceTick{tick: tk.Tick}
		for _, ev := range tk.Events {
			if ev.ID != "pod.stableGone" {
				staged := tickEvent{id: ev.ID, variant: ev.Variant, staged: true, component: ev.Args.Component}
				st.events = append(st.events, withAliases(staged)...)
			}
			st.note(ev)
		}
		if len(tk.Events) == 0 {
			st.events = withAliases(tickEvent{id: "ctrl.resync"})
		}
		tr.ticks = append(tr.ticks, st)
	}
	return &serviceTraceReader{
		trace: tr, prev: initialSnapshot(tc.scenario),
		published: map[string]replicaView{},
		state:     &threadState{freshTargets: map[string]string{}, stableCRGone: map[string]bool{}},
		left:      &v1beta1.InferenceServiceStatus{},
	}
}

// observe keeps the last view delivered for each tick.
func (r *serviceTraceReader) observe(view replay.TickView) {
	if r.pending != nil && r.pending.Tick != view.Tick {
		r.threadPending()
	}
	r.pending = &view
}

// finish records the last view and carries its state through any remaining ticks.
func (r *serviceTraceReader) finish() *serviceTrace {
	r.threadPending()
	for r.next < len(r.trace.ticks) {
		r.threadTick(nil)
	}
	return r.trace
}

// threadPending records any skipped ticks before recording the pending view.
func (r *serviceTraceReader) threadPending() {
	if r.pending == nil {
		return
	}
	view := r.pending
	r.pending = nil
	for r.next < len(r.trace.ticks) && r.trace.ticks[r.next].tick < view.Tick {
		r.threadTick(nil)
	}
	if r.next < len(r.trace.ticks) && r.trace.ticks[r.next].tick == view.Tick {
		r.threadTick(view)
	}
}

// threadTick records the service state and events for the next timeline entry.
// A tick without a view keeps the previous service state.
func (r *serviceTraceReader) threadTick(view *replay.TickView) {
	st := r.trace.ticks[r.next]
	r.next++
	st.before = r.prev
	if view == nil {
		st.after = r.prev
		return
	}
	st.hadView = true
	now := publicationOf(*view)
	r.state.observe(now, st.crCollected)
	st.after = snapshotOf(*view, r.prev, st.planVerbStaged, r.state.freshTargets)
	st.foundRevisions = revisionStates(r.left, view.Replicas, view.Revisions)
	r.left = &view.Service.Status
	st.events = append(st.events, standingFacts(st.before, now)...)
	st.events = append(st.events, standingVerbs(st.before)...)
	st.events = append(st.events, canaryStandingEvents(st.before, r.state.stableCRGone)...)
	st.events = append(st.events, publicationEvents(r.published, now)...)
	st.events = append(st.events, stableGoneEvents(view.StablePodLosses, r.published, now)...)
	st.events = append(st.events, derivedEvents(st.before, st.after, *view, st.forceStaged)...)
	r.published = now
	r.prev = st.after
}

func TestServiceTraceRetainsAtMostOneRevisionList(t *testing.T) {
	for _, ticks := range []int{1, 8, 64} {
		t.Run(strconv.Itoa(ticks), func(t *testing.T) {
			sc := &replay.Scenario{Timeline: make([]replay.Tick, ticks)}
			for i := range sc.Timeline {
				sc.Timeline[i].Tick = i + 1
			}
			reader := newServiceTraceReader(loaded{scenario: sc})
			// Each tick has one revision. Weak pointers let the test count
			// the revisions the reader keeps while the walk is still open.
			var revisions []weak.Pointer[appsv1.ControllerRevision]
			for _, tick := range sc.Timeline {
				revision := &appsv1.ControllerRevision{}
				revisions = append(revisions, weak.Make(revision))
				reader.observe(replay.TickView{
					Tick:      tick.Tick,
					Service:   &v1beta1.InferenceService{},
					Revisions: []*appsv1.ControllerRevision{revision},
				})
			}
			runtime.GC()
			live := 0
			for _, revision := range revisions {
				if revision.Value() != nil {
					live++
				}
			}
			runtime.KeepAlive(reader)
			t.Logf("reader kept revision lists from %d of %d ticks", live, ticks)
			if live > 1 {
				t.Errorf("reader kept revision lists from %d of %d ticks, want at most 1", live, ticks)
			}
		})
	}
}

// threadState is what the reader carries from tick to tick beside the
// units: each member's target as its last fresh publication showed it,
// since no decision reads a stale replica, and the members whose stable
// ControllerRevision a staged collection left unretained.
type threadState struct {
	freshTargets map[string]string
	stableCRGone map[string]bool
}

// observe folds one tick's publications and staged collections in.
func (ts *threadState) observe(now map[string]replicaView, collected []string) {
	for c, v := range now {
		if v.present && !v.stale {
			ts.freshTargets[c] = v.update
		}
	}
	for _, c := range collected {
		ts.stableCRGone[c] = true
	}
}

// standingVerbs reads the one-shot verb annotations the service carried
// into the pass as the verbs landing in it: a pass reads every verb
// present, whether it consumes it, holds it or hands it back.
func standingVerbs(before serviceSnapshot) []tickEvent {
	var out []tickEvent
	for _, id := range before.verbs {
		out = append(out, withAliases(derived(id))...)
	}
	return out
}

// canaryStandingEvents reads the facts a pass finds on a canary unit
// every tick they hold: a record that lives while no run is open
// (run.lost), and a unit reverting, or stopped for want of a stable
// revision, whose member's stable ControllerRevision is not retained
// (stable.crMissing), which the dispatch reads whenever it writes or
// withholds the revert signal.
func canaryStandingEvents(before serviceSnapshot, stableCRGone map[string]bool) []tickEvent {
	var out []tickEvent
	for primary, unit := range before.canaries {
		family := unit.family()
		if family == "" || family == string(rollout.CanaryStateIdle) {
			continue
		}
		if !runActive(before.run) {
			out = append(out, derived("run.lost"))
		}
		stableMissing := unit.states[0] == string(rollout.CanaryStateFailed)+"/StableMissing"
		if (family == string(rollout.CanaryStateRollingBack) || stableMissing) && anyMember(before.members[primary], stableCRGone) {
			out = append(out, derived("stable.crMissing"))
		}
	}
	return out
}

func anyMember(members []string, set map[string]bool) bool {
	for _, m := range members {
		if set[m] {
			return true
		}
	}
	return false
}

// A staged loss takes the last stable pod out of rotation only if that
// revision could serve traffic before the tick and cannot serve it after.
func stableGoneEvents(losses []replay.StablePodLoss, prev, cur map[string]replicaView) []tickEvent {
	var out []tickEvent
	for _, loss := range losses {
		c := string(loss.Component)
		p, n := prev[c], cur[c]
		if !p.present || !n.present || (p.converged() && n.converged() && p.current == n.current) {
			continue
		}
		hash := query.RevisionHashFromControllerRevisionName(loss.Revision)
		if !p.servesRevision(hash, loss.Pod) || n.servesRevision(hash, loss.Pod) {
			continue
		}
		variant := "last"
		if n.servesRevision(hash, "") {
			if !loss.Direct {
				continue
			}
			variant = "some"
		}
		event := tickEvent{id: "pod.stableGone", variant: variant, component: c}
		if !slices.Contains(out, event) {
			out = append(out, event)
		}
	}
	return out
}

func (v replicaView) servesRevision(hash, name string) bool {
	for _, pod := range v.pods {
		if name != "" && pod.Name != name {
			continue
		}
		if pod.Labels[query.LabelRevisionHash] == hash && query.RoutedRunner(pod) && coordination.PodReadyAndServing(pod) {
			return true
		}
	}
	return false
}

// initialSnapshot is the service before its first pass: no run, no group
// entry, no canary record, no revision record.
func initialSnapshot(sc *replay.Scenario) serviceSnapshot {
	snap := serviceSnapshot{run: runNoRun, targets: map[string]string{}, groups: map[string]string{}, canaries: map[string]canaryUnit{}, members: map[string][]string{}, revisions: map[string]string{}}
	for i := range sc.Initial.Service.Groups {
		g := &sc.Initial.Service.Groups[i]
		snap.groups[strconv.Itoa(i)] = coordUnobserved
		if g.Canary != nil || g.PolicyRef != nil {
			primary := string(rollout.PrimaryOf(g))
			snap.canaries[primary] = canaryUnit{states: []string{string(rollout.CanaryStateIdle)}}
			for _, c := range g.Components {
				snap.members[primary] = append(snap.members[primary], string(c))
			}
		}
	}
	for c := range sc.Initial.Service.Components {
		snap.revisions[c] = revisionEmpty
	}
	return snap
}

// verbAnnotations maps each one-shot verb annotation to the table's event.
var verbAnnotations = map[string]string{
	constants.RolloutPromoteAnnotation:      "verb.promote",
	constants.RolloutPromoteForceAnnotation: "verb.promoteForce",
	constants.RolloutResumeAnnotation:       "verb.resume",
	constants.RolloutRollbackAnnotation:     "verb.rollback",
	planVerbAnnotation:                      "verb.repin",
}

// verbsOf lists the one-shot verbs the service carries after the pass, in
// a fixed order.
func verbsOf(view replay.TickView) []string {
	var out []string
	for _, key := range []string{
		constants.RolloutPromoteAnnotation, constants.RolloutPromoteForceAnnotation,
		constants.RolloutResumeAnnotation, constants.RolloutRollbackAnnotation, planVerbAnnotation,
	} {
		if view.Service.Annotations[key] != "" {
			out = append(out, verbAnnotations[key])
		}
	}
	return out
}

// membersOf lists each canary unit's members by its primary.
func membersOf(view replay.TickView) map[string][]string {
	out := map[string][]string{}
	for _, g := range canaryGroups(view) {
		var members []string
		for _, c := range g.Components {
			members = append(members, string(c))
		}
		out[string(rollout.PrimaryOf(g))] = members
	}
	return out
}

// snapshotOf reads every unit after the pass. The previous snapshot, the
// plan verb staged this tick and each member's last fresh target are what
// the run reading needs beyond the view.
func snapshotOf(view replay.TickView, prev serviceSnapshot, planVerbStaged bool, freshTargets map[string]string) serviceSnapshot {
	snap := serviceSnapshot{
		targets:      map[string]string{},
		groups:       groupStatesOf(view),
		canaries:     canaryUnitsOf(view),
		members:      membersOf(view),
		groupMembers: groupMembersOf(view),
		revisions:    revisionStatesOf(view),
		verbs:        verbsOf(view),
	}
	snap.run, snap.runID = runStateOf(view, prev, planVerbStaged, freshTargets)
	if st := view.Service.Status.Rollout; st != nil {
		snap.lastRun = st.LastRun != nil
		if st.ActiveRun != nil {
			for _, t := range st.ActiveRun.TargetRevisions {
				snap.targets[string(t.Component)] = t.Revision
			}
		}
	}
	return snap
}

// runStateOf reads the run table's state after a pass, with the open
// run's id. A run the pass adopted stays Adopted on the passes after it,
// under its id, until a close, a retarget or a plan reread leaves the
// state: the table's arrows out of Adopted are those, and a resync keeps
// it.
func runStateOf(view replay.TickView, prev serviceSnapshot, planVerbStaged bool, freshTargets map[string]string) (state, runID string) {
	st := &view.Service.Status
	if st.Rollout != nil && st.Rollout.ActiveRun != nil {
		id := st.Rollout.ActiveRun.RunID
		switch {
		case view.Run.Adopted:
			state = runAdopted
		case view.Service.Annotations[planVerbAnnotation] != "":
			state = runVerbPending
		case prev.run == runAdopted && prev.runID == id && !planVerbStaged:
			state = runAdopted
		default:
			state = runOpen
		}
		return state, id
	}
	cond := st.GetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition))
	switch {
	case cond != nil && cond.Status == corev1.ConditionFalse:
		return runPlanHeld, ""
	case rejectedSticky(view, freshTargets):
		return runRejectedSticky, ""
	case st.Rollout != nil && st.Rollout.LastRun != nil:
		return runClosed, ""
	}
	return runNoRun, ""
}

// rejectedSticky reports whether a canary unit's settled rejection still
// holds a member: the unit reads RolledBack, or stopped for want of a
// stable revision, and a member's replica still targets the rejected
// revision. A replica whose status trails its spec is not read; its
// target is what its last fresh publication showed.
func rejectedSticky(view replay.TickView, freshTargets map[string]string) bool {
	for _, g := range canaryGroups(view) {
		cs := rollout.CanaryStatusFor(&view.Service.Status, rollout.PrimaryOf(g))
		if cs == nil || cs.RolledBackRevisionHash == "" {
			continue
		}
		unit := canaryUnitOf(view, g)
		if unit.family() != string(rollout.CanaryStateRolledBack) && unit.states[0] != string(rollout.CanaryStateFailed)+"/StableMissing" {
			continue
		}
		for _, c := range g.Components {
			if query.RevisionHashFromControllerRevisionName(observedTarget(view, c, freshTargets)) == cs.RolledBackRevisionHash {
				return true
			}
		}
	}
	return false
}

// observedTarget is a member's target as the pass reads it: the published
// one when the publication is fresh, else the last fresh one.
func observedTarget(view replay.TickView, c v1beta1.ComponentType, freshTargets map[string]string) string {
	rep := view.Replicas[c]
	if rep == nil {
		return ""
	}
	if rep.Status.ObservedGeneration < rep.Generation {
		if t, ok := freshTargets[string(c)]; ok {
			return t
		}
	}
	return rep.Status.UpdateRevision
}

func rolloutGroups(view replay.TickView) []*v1beta1.RolloutGroup {
	if view.Service.Spec.Rollout == nil {
		return nil
	}
	groups := view.Service.Spec.Rollout.Groups
	out := make([]*v1beta1.RolloutGroup, 0, len(groups))
	for i := range groups {
		out = append(out, &groups[i])
	}
	return out
}

// Each status entry names the members OME observed together. One entry
// can contain members from several groups in the service spec.
func groupMembersOf(view replay.TickView) map[string][]string {
	out := map[string][]string{}
	groups := view.Service.Status.RolloutCoordination
	if groups == nil {
		return out
	}
	for _, g := range groups.Groups {
		for _, c := range g.Components {
			out[g.Name] = append(out[g.Name], string(c))
		}
	}
	return out
}

// groupStatesOf reads every coordination group: Unobserved until its
// entry is written, then its phase, with an Idle entry whose composite
// phase is the Sequential wait read as SeqAwaiting.
func groupStatesOf(view replay.TickView) map[string]string {
	out := map[string]string{}
	for i := range rolloutGroups(view) {
		out[strconv.Itoa(i)] = coordUnobserved
	}
	rc := view.Service.Status.RolloutCoordination
	if rc == nil {
		return out
	}
	for _, g := range rc.Groups {
		state := string(g.Phase)
		if g.Phase == v1beta1.CoordinationPhaseIdle && g.CompositePhase == v1beta1.CompositePhaseSequentialAwaiting {
			state = coordSeqAwaiting
		}
		out[g.Name] = state
	}
	return out
}

// canaryGroups lists the canary units' groups as the pass resolves them: the
// effective groups with a canary body, and a declared canary group whose
// reference stopped resolving, read with no steps, while its record stands.
func canaryGroups(view replay.TickView) []*v1beta1.RolloutGroup {
	out := rollout.CanaryGroups(view.Service, view.Policies)
	seen := map[v1beta1.ComponentType]struct{}{}
	for _, g := range out {
		seen[rollout.PrimaryOf(g)] = struct{}{}
	}
	for _, g := range rolloutGroups(view) {
		primary := rollout.PrimaryOf(g)
		if _, ok := seen[primary]; ok || g.PolicyRef == nil || rollout.CanaryStatusFor(&view.Service.Status, primary) == nil {
			continue
		}
		bare := *g
		bare.Canary = &v1beta1.GroupCanary{}
		out = append(out, &bare)
	}
	return out
}

func canaryUnitsOf(view replay.TickView) map[string]canaryUnit {
	out := map[string]canaryUnit{}
	for _, g := range canaryGroups(view) {
		out[string(rollout.PrimaryOf(g))] = canaryUnitOf(view, g)
	}
	return out
}

// canaryUnitOf reads one canary unit with the engine's reader, then
// refines the state as the table does.
func canaryUnitOf(view replay.TickView, g *v1beta1.RolloutGroup) canaryUnit {
	st := &view.Service.Status
	primary := rollout.PrimaryOf(g)
	cs := rollout.CanaryStatusFor(st, primary)
	phase := st.Components[primary].RolloutPhase
	coarse := rollout.StateOf(cs, phase, len(g.Canary.Steps))
	unit := canaryUnit{states: refineCanary(coarse, cs, phase, g.Canary.Steps), steps: g.Canary.Steps}
	if cs != nil {
		unit.step = cs.CurrentStep
		unit.preHold = cs.PreStepHold
		unit.budgetHeld = cs.StepHold != nil && cs.StepHold.Gate == v1beta1.RolloutHoldGateBudget
		unit.targetID = cs.TargetID
	}
	return unit
}

// refineCanary tells the table's refinements of the engine's nine states
// apart: the final step while staging, the gate kind while serving, a
// held or short drain, the done mark before the last stable Instance has
// rolled, and the stop for want of a stable revision. The two short-drain
// states differ by whether the scale-down window elapsed, which the
// reader does not tell apart, so both are reported.
func refineCanary(coarse rollout.CanaryState, cs *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase, steps []v1beta1.RolloutGroupStep) []string {
	s := string(coarse)
	switch coarse {
	case rollout.CanaryStateStaging:
		if len(steps) > 0 && int(cs.CurrentStep) == len(steps)-1 {
			return []string{s + "/Final"}
		}
	case rollout.CanaryStateServing:
		return []string{s + "/" + servingGate(cs, steps)}
	case rollout.CanaryStateDraining:
		switch {
		case phase == v1beta1.RolloutPhasePaused:
			return []string{s + "/Held"}
		case cs.CapacityWaitSince != nil:
			return []string{s + "/ShortInWindow", s + "/ShortElapsed"}
		}
	case rollout.CanaryStateDone:
		if phase == v1beta1.RolloutPhasePromoting {
			return []string{s + "/Rolling"}
		}
	case rollout.CanaryStateFailed:
		if cs.Failed != nil && cs.Failed.Reason == v1beta1.CanaryFailureStableRevisionMissing {
			return []string{s + "/StableMissing"}
		}
	}
	return []string{s}
}

// servingGate names the gate a serving step waits on: its analysis, its
// timed pause, or an explicit promote.
func servingGate(cs *v1beta1.CanaryStatus, steps []v1beta1.RolloutGroupStep) string {
	i := int(cs.CurrentStep)
	if i < 0 || i >= len(steps) {
		return "Manual"
	}
	switch step := steps[i]; {
	case step.Analysis != nil:
		return "Analysis"
	case step.Pause != nil && step.Pause.Duration != nil:
		return "Timed"
	}
	return "Manual"
}

// revisionStatesOf reads every Component's revision record after a pass:
// the status the pass left against the publication and the history it ran
// with.
func revisionStatesOf(view replay.TickView) map[string]string {
	return revisionStates(&view.Service.Status, view.Replicas, view.Revisions)
}

// revisionStates reads every Component's revision record: one of the
// three shapes a run gives the Component while it records it, else the
// record against the replica's rows and current revision.
func revisionStates(st *v1beta1.InferenceServiceStatus, replicas map[v1beta1.ComponentType]*v1beta1.InferenceReplica, history []*appsv1.ControllerRevision) map[string]string {
	recorded := map[v1beta1.ComponentType]v1beta1.RolloutRunTarget{}
	if st.Rollout != nil && st.Rollout.ActiveRun != nil {
		for _, t := range st.Rollout.ActiveRun.TargetRevisions {
			recorded[t.Component] = t
		}
	}
	out := map[string]string{}
	for c, rep := range replicas {
		if t, ok := recorded[c]; ok {
			out[string(c)] = runRevisionState(t, history)
			continue
		}
		out[string(c)] = recordRevisionState(st.Components[c], rep)
	}
	return out
}

// stateSet lists the states the units of one map are in.
func stateSet(units map[string]string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, st := range units {
		out[st] = struct{}{}
	}
	return out
}

// runRevisionState reads a Component the open run records: no stable
// revision, a stable the history carries, or one it does not.
func runRevisionState(t v1beta1.RolloutRunTarget, history []*appsv1.ControllerRevision) string {
	if t.StableRevision == "" {
		return revisionRunNoStable
	}
	component := "-" + string(t.Component) + "-"
	for _, cr := range history {
		if strings.Contains(cr.Name, component) && query.RevisionHashFromControllerRevisionName(cr.Name) == t.StableRevision {
			return revisionRunStable
		}
	}
	return revisionRunDisagrees
}

// recordRevisionState reads a Component no run records: empty, naming a
// revision no Instance runs (Ahead), level with the replica's current and
// Ready revisions (Settled), or trailing one of them (Behind). A replica
// whose current revision is empty while it still targets the recorded one
// leaves the record Ahead, as the table's arrow out of Settled reads that
// publication; a Ready record past the recorded revision keeps it Behind.
func recordRevisionState(cs v1beta1.ComponentStatusSpec, rep *v1beta1.InferenceReplica) string {
	latest := serviceRevisionHash(cs.LatestRolledoutRevision)
	if latest == "" {
		return revisionEmpty
	}
	if rep == nil {
		return revisionAhead
	}
	runs := false
	for _, row := range rep.Status.InstanceStatuses {
		if query.RevisionHashFromControllerRevisionName(row.RunningRevision) == latest {
			runs = true
			break
		}
	}
	if !runs {
		return revisionAhead
	}
	ready := serviceRevisionHash(cs.LatestReadyRevision)
	level := ready == "" || ready == latest
	current := query.RevisionHashFromControllerRevisionName(rep.Status.CurrentRevision)
	switch {
	case current == latest && level:
		return revisionSettled
	case rep.Status.CurrentRevision == "" && level && query.RevisionHashFromControllerRevisionName(rep.Status.UpdateRevision) == latest:
		return revisionAhead
	}
	return revisionBehind
}

// serviceRevisionHash is the hash a per-revision Service name or a
// ControllerRevision name carries.
func serviceRevisionHash(name string) string {
	if i := strings.LastIndex(name, "-rev-"); i >= 0 {
		return name[i+len("-rev-"):]
	}
	return query.RevisionHashFromControllerRevisionName(name)
}

// publicationOf reads every member's publication before the pass.
func publicationOf(view replay.TickView) map[string]replicaView {
	out := map[string]replicaView{}
	for c, rep := range view.Replicas {
		if rep == nil {
			out[string(c)] = replicaView{}
			continue
		}
		v := replicaView{
			present: true, current: rep.Status.CurrentRevision, update: rep.Status.UpdateRevision,
			replicas: rep.Status.Replicas, ready: rep.Status.ReadyReplicas,
			updated: rep.Status.UpdatedReplicas, updatedReady: rep.Status.UpdatedReadyReplicas,
			stale: rep.Status.ObservedGeneration < rep.Generation, pods: view.Pods[c],
		}
		for _, row := range rep.Status.InstanceStatuses {
			if row.Phase == v1beta1.OMENativeInstanceFailed {
				v.failed = true
			}
		}
		out[string(c)] = v
	}
	return out
}

// standingFacts lists the facts the pass reads off the units and the
// publications it finds, every tick they hold: a unit done, rolled back or
// failed, a group resting Staged or Idle, a replica converged, trailing,
// stale, missing or carrying a Failed row. The tables read these as events
// of every pass that finds them.
func standingFacts(before serviceSnapshot, published map[string]replicaView) []tickEvent {
	var out []tickEvent
	for _, state := range before.groups {
		switch state {
		case string(v1beta1.CoordinationPhaseStaged):
			out = append(out, derived("coord.staged"))
		case string(v1beta1.CoordinationPhaseIdle):
			out = append(out, derived("coord.settled"))
		}
	}
	for _, unit := range before.canaries {
		out = append(out, canaryFacts(unit)...)
	}
	names := make([]string, 0, len(published))
	for c := range published {
		names = append(names, c)
	}
	sort.Strings(names)
	for _, c := range names {
		out = append(out, replicaFacts(published[c])...)
	}
	return out
}

// canaryFacts reads one unit's standing state as the events the tables
// name for it.
func canaryFacts(unit canaryUnit) []tickEvent {
	var out []tickEvent
	switch unit.family() {
	case string(rollout.CanaryStateDone):
		out = append(out, derived("canary.completed"))
	case string(rollout.CanaryStateRollingBack):
		out = append(out, tickEvent{id: "canary.rolledBack", variant: "inFlight"})
	case string(rollout.CanaryStateRolledBack):
		out = append(out, tickEvent{id: "canary.rolledBack", variant: "settled"})
	case string(rollout.CanaryStateFailed):
		out = append(out, derived("canary.failed"))
		if unit.states[0] == string(rollout.CanaryStateFailed)+"/StableMissing" {
			out = append(out, derived("canary.parked"))
		}
	}
	return out
}

// replicaFacts reads one member's publication as the standing facts the
// run and coordination tables name.
func replicaFacts(v replicaView) []tickEvent {
	if !v.present {
		return []tickEvent{derived("ir.missing")}
	}
	var out []tickEvent
	if v.stale {
		out = append(out, derived("ir.stale"))
	}
	if v.converged() && v.updated >= v.replicas {
		out = append(out, derived("ir.converged"))
	}
	if v.converged() && v.updated < v.replicas {
		out = append(out, derived("ir.straggling"))
	}
	if v.failed {
		out = append(out, derived("member.failed"))
	}
	return out
}

// derivedServiceEvents are the events the engines produce inside a pass,
// or read off the member publications, that the reader derives; every
// other produced event has no signal here.
var derivedServiceEvents = map[string]struct{}{
	"ctrl.resync": {}, "pass.resync": {},
	"run.open": {}, "run.adopted": {}, "run.close": {}, "run.retarget": {}, "target.new": {},
	"coord.staged": {}, "coord.settled": {},
	"canary.armed": {}, "canary.progress": {}, "canary.completed": {}, "canary.rolledBack": {},
	"canary.failed": {}, "canary.parked": {}, "canary.cutoverCleared": {},
	"ir.missing": {}, "ir.stale": {}, "ir.converged": {}, "ir.straggling": {},
	"member.converged": {}, "replica.currentPromoted": {}, "member.targetChanged": {}, "replica.targetBumped": {},
	"member.rollback": {}, "replica.currentWithdrawn": {}, "member.surgePodCreated": {}, "member.readyOnTarget": {},
	"member.oldPodsGone": {}, "member.failed": {}, "member.recovered": {}, "member.capacityLost": {},
	"pod.stableGone": {}, "spec.revision": {},
	"capacity.reached": {}, "capacity.budgetSpent": {}, "pod.lastStableRolled": {}, "pod.rejectedGone": {},
	"run.lost": {}, "stable.crMissing": {},
	"verb.promote": {}, "verb.promoteForce": {}, "verb.resume": {}, "verb.rollback": {}, "verb.repin": {}, "plan.repin": {},
}

// publicationEvents reads the events the pass finds in the member
// publications, from what changed since the previous tick's publications.
func publicationEvents(prev, cur map[string]replicaView) []tickEvent {
	names := make([]string, 0, len(cur))
	for c := range cur {
		names = append(names, c)
	}
	sort.Strings(names)
	var out []tickEvent
	for _, c := range names {
		p, n := prev[c], cur[c]
		out = append(out, revisionPairEvents(p, n)...)
		out = append(out, counterEvents(p, n)...)
	}
	return out
}

// revisionPairEvents reads a member's revision pair: a target moved, a
// target that returned to the current revision, a current revision
// promoted or dropped.
func revisionPairEvents(p, n replicaView) []tickEvent {
	var out []tickEvent
	add := func(ids ...string) {
		for _, id := range ids {
			out = append(out, derived(id))
		}
	}
	if !n.present {
		return out
	}
	// A push back returns the update revision to the revision the current
	// one named. The replica keeps its current revision when every Instance
	// still runs the returned revision (settled) and empties it in the same
	// write while an Instance is off it (inFlight), so the pair after it is
	// converged in the first case only.
	pushedBack := n.update != "" && n.update != p.update && n.update == p.current && p.update != p.current
	if pushedBack {
		variant := "inFlight"
		if n.converged() {
			variant = "settled"
		}
		out = append(out, tickEvent{id: "member.rollback", variant: variant})
		out = append(out, tickEvent{id: "spec.revision", variant: "revert"})
	} else if n.update != "" && n.update != p.update && n.update != n.current {
		add("member.targetChanged", "replica.targetBumped", "spec.revision")
	}
	if n.converged() && !p.converged() {
		add("member.converged", "replica.currentPromoted")
	}
	if p.current != "" && n.present && n.current == "" {
		add("replica.currentWithdrawn")
	}
	return out
}

// counterEvents reads a member's counters and rows: the first new pod,
// every new pod Ready, the last old pod gone, readiness lost, and no row
// Failed any more.
func counterEvents(p, n replicaView) []tickEvent {
	if !n.present {
		return nil
	}
	var out []tickEvent
	add := func(id string) { out = append(out, derived(id)) }
	if p.updated == 0 && n.updated > 0 && n.update != n.current {
		add("member.surgePodCreated")
	}
	if n.updated > 0 && n.updatedReady == n.updated && !(p.updated > 0 && p.updatedReady == p.updated) {
		add("member.readyOnTarget")
	}
	if n.updated > 0 && n.updated == n.replicas && !(p.updated > 0 && p.updated == p.replicas) {
		add("member.oldPodsGone")
	}
	if n.ready < p.ready {
		add("member.capacityLost")
	}
	if !n.failed && p.failed {
		add("member.recovered")
	}
	return out
}

// derivedEvents reads the edges off the move from the units before the
// pass to the units after it: the run layer's own events, a unit's moves,
// the gates a unit's move says the pass passed, and a new target for a
// unit (the run's revision for its primary moved, or the bind presented
// the unit a new target set while the primary kept its revision). Every
// one of them is the pass's own doing.
func derivedEvents(before, after serviceSnapshot, view replay.TickView, forced bool) []tickEvent {
	out := runEvents(before, after, view)
	reopened := view.Run.Opened && !view.Run.Adopted && runActive(before.run) && before.runID != after.runID
	for primary, unit := range after.canaries {
		unitEvents := canaryEvents(before.canaries[primary], unit)
		unitEvents = append(unitEvents, canaryGateEvents(before.canaries[primary], unit, forced)...)
		switch {
		case before.targets[primary] != after.targets[primary], before.canaries[primary].targetID != unit.targetID:
			unitEvents = append(unitEvents, derived("target.new"))
		case reopened && after.targets[primary] != "" && unit.family() != string(rollout.CanaryStateIdle):
			// Another unit's push reopened the run with this unit recorded
			// at the target it already holds.
			unitEvents = append(unitEvents, tickEvent{id: "target.new", variant: reopenVariant(before.canaries[primary], unit)})
		}
		for i := range unitEvents {
			unitEvents[i].unit = primary
		}
		out = append(out, unitEvents...)
	}
	for i := range out {
		out[i].produced = true
	}
	return out
}

// reopenVariant names how a reopen met a kept record: with the step list
// the unit ran under, or with an edited one, read into the new list as the
// plan verb's clamp reads it: a unit that had finished stays past the end,
// a kept step above the traffic on record sets the pre-step hold, and any
// other kept step holds or lowers the traffic.
func reopenVariant(before, after canaryUnit) string {
	switch {
	case equality.Semantic.DeepEqual(before.steps, after.steps):
		return "otherGroup"
	case before.family() == string(rollout.CanaryStateDone):
		return "otherGroupPastDone"
	case after.preHold && !before.preHold:
		return "otherGroupRaise"
	}
	return "otherGroupHoldOrTighten"
}

func runActive(state string) bool {
	return state == runOpen || state == runAdopted || state == runVerbPending
}

// runEvents reads the run layer's own events: an open or an adopt the
// pass reported, a close when the run before the pass is gone or replaced
// after it, a retarget when a run stands before and after with a new id
// or new targets.
func runEvents(before, after serviceSnapshot, view replay.TickView) []tickEvent {
	var out []tickEvent
	switch {
	case view.Run.Adopted:
		out = append(out, derived("run.adopted"))
	case view.Run.Opened:
		out = append(out, derived("run.open"))
	}
	if runActive(before.run) && (!runActive(after.run) || before.runID != after.runID) {
		out = append(out, derived("run.close"))
	}
	if runActive(before.run) && runActive(after.run) && (before.runID != after.runID || !sameTargets(before.targets, after.targets)) {
		out = append(out, derived("run.retarget"))
	}
	return out
}

func sameTargets(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// canaryGateEvents reads the gate a unit's move says the pass passed: a
// staging step whose capacity came up (capacity.reached, unless a forced
// promote opened the step before it), a cutover that completed with every member's
// target serving its whole capacity (pod.lastStableRolled[full]), and a
// revert that completed with the rejected pods gone (pod.rejectedGone).
func canaryGateEvents(prev, cur canaryUnit, forced bool) []tickEvent {
	if len(prev.states) == 0 || len(cur.states) == 0 {
		return nil
	}
	var out []tickEvent
	p, c := prev.family(), cur.family()
	staging, serving := string(rollout.CanaryStateStaging), string(rollout.CanaryStateServing)
	draining, done := string(rollout.CanaryStateDraining), string(rollout.CanaryStateDone)
	leftStaging := c == serving || c == draining || c == done || (c == staging && cur.step > prev.step)
	if p == staging && leftStaging && !forced {
		out = append(out, derived("capacity.reached"))
	}
	if c == staging && cur.budgetHeld {
		out = append(out, derived("capacity.budgetSpent"))
	}
	if prev.states[0] == done+"/Rolling" && cur.states[0] == done {
		out = append(out, tickEvent{id: "pod.lastStableRolled", variant: "full"})
	}
	if p == string(rollout.CanaryStateRollingBack) && c == string(rollout.CanaryStateRolledBack) {
		out = append(out, derived("pod.rejectedGone"))
	}
	return out
}

// canaryEvents reads one unit's edges off its move: the unit started, a
// step advanced, the cutover's stable identity dropped.
func canaryEvents(prev, cur canaryUnit) []tickEvent {
	var out []tickEvent
	add := func(id, variant string) {
		out = append(out, tickEvent{id: id, variant: variant, anyVariant: variant == ""})
	}
	p, c := prev.family(), cur.family()
	idle, done := string(rollout.CanaryStateIdle), string(rollout.CanaryStateDone)
	switch {
	case (p == "" || p == idle) && c != idle:
		add("canary.armed", "")
	case cur.step > prev.step && c != done:
		add("canary.progress", "")
	}
	if cur.states[0] == done && (p != done || prev.states[0] == done+"/Rolling") {
		add("canary.cutoverCleared", "")
	}
	return out
}
