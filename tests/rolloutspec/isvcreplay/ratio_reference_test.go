package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A ratio group measures its roll against the counts the spec asks for
// now. This is the stale-reference kind of reading N, made on every walk
// of the lane with no row per walk. The rule, in one sentence: while a
// member of a group that keeps a ratio holds on gate Ratio, the counts the
// group's status measures the roll against are the counts the members'
// specs ask for now.
//
// The words, as the count reads them off one tick's view:
//
//   - The reference is observedRatio.original of the group's status, as
//     the pass of the tick wrote it. A group that keeps no ratio carries
//     none and is not read.
//   - The count a member asks for is the replica count of its replica's
//     spec, read once the pass has run.
//   - The engine keeps the recorded reference while a member's replica is
//     absent or asks for no Instance, and writes it again once every
//     member has a count. Such a group is counted apart and not read.
//
// The rule names a Ratio hold because that is when a stale reference holds
// a side for good. A tick's view of this lane shows no hold: the stand-in
// for the replica controller publishes none. So the count reads the
// reference on every tick, with or without a Ratio hold.
//
// The count waits no settle window. The pass that reads a resize writes the
// reference, so the count refuses a reference on the first tick that shows
// it stale.
//
// The count does not read one thing: what the gate does with the reference.
// A gate that reads the right reference and still holds a side against the
// old counts is a finding of the ratio readings, not of this one.

// A reference sample pairs the group's saved counts with the specs read on the same tick.
type ratioReferenceSample struct {
	tick         int
	group        string
	saved, asked map[v1beta1.ComponentType]int32
}

func ratioReferenceAt(view replay.TickView, group v1beta1.RolloutCoordinationGroupStatus) (ratioReferenceSample, bool) {
	asked, whole := countsAsked(group.Components, view.Replicas)
	return ratioReferenceSample{tick: view.Tick, group: group.Name, saved: group.ObservedRatio.Original, asked: asked}, whole
}

func (s ratioReferenceSample) matches() bool { return maps.Equal(s.saved, s.asked) }

func (s ratioReferenceSample) comparison() string {
	return fmt.Sprintf("the group %s measures the roll against %s, and the spec asks for %s",
		s.group, countsInWords(s.saved), countsInWords(s.asked))
}

// referenceRead is what the watch read off one walk.
type referenceRead struct {
	// refused are the references the rule refuses.
	refused []string
	// held counts the groups read, tick by tick. unread counts the groups
	// with a reference and a member whose replica is absent or asks for no
	// Instance, which the engine does not write again until every member
	// has a count.
	held, unread int
}

// says are the refused references as sentences, in tick order.
func (r referenceRead) says() []string {
	return slices.Clone(r.refused)
}

// referenceWatch reads one walk, tick by tick, for a group that measures
// its roll against counts the spec does not ask for.
type referenceWatch struct{ read referenceRead }

func (w *referenceWatch) observe(view replay.TickView) {
	if view.Service == nil || view.Service.Status.RolloutCoordination == nil {
		return
	}
	for _, group := range view.Service.Status.RolloutCoordination.Groups {
		if group.ObservedRatio == nil || len(group.ObservedRatio.Original) == 0 {
			continue
		}
		sample, whole := ratioReferenceAt(view, group)
		if !whole {
			w.read.unread++
			continue
		}
		w.read.held++
		if !sample.matches() {
			w.read.refused = append(w.read.refused, fmt.Sprintf("tick %d: %s", sample.tick, sample.comparison()))
		}
	}
}

// countsAsked are the Instance counts the members' replicas ask for, and
// whether every member has one.
func countsAsked(members []v1beta1.ComponentType, replicas map[v1beta1.ComponentType]*v1beta1.InferenceReplica) (map[v1beta1.ComponentType]int32, bool) {
	asked := make(map[v1beta1.ComponentType]int32, len(members))
	for _, c := range members {
		replica := replicas[c]
		if replica == nil || replica.Spec.Replicas == nil || *replica.Spec.Replicas <= 0 {
			return nil, false
		}
		asked[c] = *replica.Spec.Replicas
	}
	return asked, true
}

// countsInWords are counts by Component as a finding words them, in
// Component order.
func countsInWords(counts map[v1beta1.ComponentType]int32) string {
	if len(counts) == 0 {
		return "no count"
	}
	parts := make([]string, 0, len(counts))
	for _, c := range slices.Sorted(maps.Keys(counts)) {
		parts = append(parts, fmt.Sprintf("%s %d", c, counts[c]))
	}
	return strings.Join(parts, ", ")
}

// staleReferenceKinds are the kinds of step behind a listed reference, by
// the key the list file names each with.
var staleReferenceKinds = map[string]string{}

// staleReferences lists the walks whose recording shows a group that
// measures its roll against counts the spec does not ask for.
var staleReferences = &findingsList{File: "ratio-references-off-the-spec.tsv", Kinds: staleReferenceKinds}

func init() {
	declareHeld(heldReading{
		Reading: "N stale-reference", Probe: "TestNoWalkMeasuresARollAgainstCountsTheSpecLeft", By: "referenceRead.says",
		Counts: "reads, on every tick, the counts each ratio group's status measures its roll against (observedRatio.original) " +
			"and the replica counts the members' specs ask for once the pass has run. The two must be equal. A walk is listed when " +
			"the count read a group on it. A tick's view shows no hold, so the count reads the reference with or without a Ratio " +
			"hold. It does not read what the gate does with the reference, so it does not cover a side held against the old counts.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return staleReferences.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.reference.held > 0 }))
		},
		Named: staleReferences.Names, Refuses: referenceRefusesOneTick,
	})
}

// TestNoWalkMeasuresARollAgainstCountsTheSpecLeft reads every walk of the
// lane on every tick. The counts a ratio group measures its roll against
// are the counts the members' specs ask for.
func TestNoWalkMeasuresARollAgainstCountsTheSpecLeft(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		staleReferences.HoldWalk(t, tc.name, r.reference.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	staleReferences.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.Add(r.reference.held, r.reference.unread)
		}
	}
	t.Logf("ratio references: %d walks read, %d with a group held and %d with none; %d groups held to the spec tick by tick; "+
		"%d groups not read: a member's replica is absent or asks for no Instance; %d walks are listed with a reference off the spec",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], len(staleReferences.Names()))
	if sum.Of[0] == 0 {
		t.Fatalf("the count held %d groups, so it reads nothing", sum.Of[0])
	}
}
