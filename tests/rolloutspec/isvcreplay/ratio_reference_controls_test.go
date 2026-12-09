package isvcreplay_test

import (
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// referenceShown reads the named walk for a ratio reference off the spec,
// with each tick's view handed to the watch as shown returns it.
func referenceShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) []string {
	t.Helper()
	watch := &referenceWatch{}
	observeWalk(t, name, func(view replay.TickView) { watch.observe(shown(view)) })
	return watch.read.says()
}

// oneReferenceOffTheSpec is the control of "every tick". The walk pushes a
// new version to six prefill and two decode Instances that keep their
// ratio. On one tick in the middle the watch is shown the group's
// reference with one prefill Instance more than the spec asks for.
var oneReferenceOffTheSpec = oneTickControl{
	walk: "prefill-decode-recreate-ratio-tolerance-twenty-first-decode-drain", tick: 3, refused: "tick 3: the group 0 measures the roll against decoder 2, engine 7, and the spec asks for decoder 2, engine 6",
}

// oneReferenceShownOff is a tick's view in which every ratio group's
// reference counts one prefill Instance more.
func oneReferenceShownOff(view replay.TickView) replay.TickView {
	if view.Service == nil || view.Service.Status.RolloutCoordination == nil {
		return view
	}
	service := view.Service.DeepCopy()
	for i := range service.Status.RolloutCoordination.Groups {
		if ratio := service.Status.RolloutCoordination.Groups[i].ObservedRatio; ratio != nil && ratio.Original != nil {
			ratio.Original[v1beta1.EngineComponent]++
		}
	}
	view.Service = service
	return view
}

// referenceRefusesOneTick hands the count that walk with the reference
// shown off the spec on the one tick, and returns what the count finds.
func referenceRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := oneReferenceOffTheSpec
	return referenceShown(t, control.walk, control.shownBroken(oneReferenceShownOff))
}

// TestAReferenceOffTheSpecOnOneTickIsRefusedAtThatTick holds the count to
// that one tick. It must refuse the tick by its number and nothing else.
func TestAReferenceOffTheSpecOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneReferenceOffTheSpec
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return referenceShown(t, control.walk, shown)
	}, oneReferenceShownOff)
}

// The staged pictures below hand the watch ticks built by hand, one group
// of a prefill and a decode side each, so each rule is read apart from any
// recording.

// pairOfCounts are counts for the prefill side and the decode side, in that
// order. A side at -1 has no replica.
type pairOfCounts [2]int32

// counts are the pair as counts by Component, a side with no replica left
// out.
func (s pairOfCounts) counts() map[v1beta1.ComponentType]int32 {
	out := map[v1beta1.ComponentType]int32{}
	for i, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if s[i] >= 0 {
			out[c] = s[i]
		}
	}
	return out
}

// stagedReference is one tick built by hand: the reference the group's
// status carries, nil for none, and the counts the replicas ask for.
type stagedReference struct {
	reference map[v1beta1.ComponentType]int32
	asked     pairOfCounts
}

// view is the tick as the watch reads it.
func (s stagedReference) view(tick int) replay.TickView {
	group := v1beta1.RolloutCoordinationGroupStatus{
		Name:       "pair",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
	}
	if s.reference != nil {
		group.ObservedRatio = &v1beta1.RolloutCoordinationRatio{Original: s.reference}
	}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc"}}
	service.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{group}}
	replicas := map[v1beta1.ComponentType]*v1beta1.InferenceReplica{}
	for c, n := range s.asked.counts() {
		replica := &v1beta1.InferenceReplica{}
		replica.Spec.Replicas = &n
		replicas[c] = replica
	}
	return replay.TickView{Tick: tick, Service: service, Replicas: replicas}
}

// referencePicture is one rule of the count as a picture: the ticks, what
// the watch must refuse, word for word, and how many groups it must hold
// and leave unread.
type referencePicture = stagedPicture[stagedReference]

// staged is what the watch read off a staged picture.
func (w *referenceWatch) staged() (says []string, held, unread int) {
	return w.read.says(), w.read.held, w.read.unread
}

// referenceSays is the sentence of a refused reference of the staged
// group.
func referenceSays(tick int, reference, asked string) string {
	return fmt.Sprintf("tick %d: the group pair measures the roll against %s, and the spec asks for %s", tick, reference, asked)
}

// referenceRules are the rules of the count, one picture each.
func referenceRules() []referencePicture {
	level := stagedReference{reference: pairOfCounts{15, 15}.counts(), asked: pairOfCounts{15, 15}}
	resized := stagedReference{reference: pairOfCounts{15, 15}.counts(), asked: pairOfCounts{30, 10}}
	stale := "decoder 15, engine 15"
	return []referencePicture{
		{name: "a reference at the counts the spec asks for is held", ticks: []stagedReference{level, level}, held: 2},
		{
			name: "a reference at the counts the spec asked for before a resize is refused", ticks: []stagedReference{resized}, held: 1,
			refused: []string{referenceSays(1, stale, "decoder 10, engine 30")},
		},
		{
			name: "a reference that leaves a member out is refused", held: 1,
			ticks:   []stagedReference{{reference: pairOfCounts{15, -1}.counts(), asked: pairOfCounts{15, 15}}},
			refused: []string{referenceSays(1, "engine 15", stale)},
		},
		{name: "a group that keeps no ratio carries no reference and is not read", ticks: []stagedReference{{asked: pairOfCounts{30, 10}}}},
		{name: "a group with a member that has no replica is not read", ticks: []stagedReference{{reference: pairOfCounts{15, 15}.counts(), asked: pairOfCounts{30, -1}}}, unread: 1},
		{name: "a group with a member that asks for no Instance is not read", ticks: []stagedReference{{reference: pairOfCounts{15, 15}.counts(), asked: pairOfCounts{30, 0}}}, unread: 1},
		{
			name: "only the tick in the middle is refused, and by its number", ticks: []stagedReference{level, resized, level}, held: 3,
			refused: []string{referenceSays(2, stale, "decoder 10, engine 30")},
		},
	}
}

// TestRatioReferencesOnStagedPictures holds the watch to its rules on
// ticks built by hand. A picture that names a refusal is a control: the
// watch must refuse it, in those words and at that tick.
func TestRatioReferencesOnStagedPictures(t *testing.T) {
	holdStagedPictures(t, "group(s)", referenceRules(), func() stagedWatch { return &referenceWatch{} })
}
