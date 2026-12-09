package isvcreplay_test

import (
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A corpus count of this lane checks one reading on every walk, on every
// tick, with no row per walk. It keeps its findings in a
// list file, which rolloutspec.FindingsList reads and states the contract
// of. This file ties a list to the lane's walks and replays a walk for a
// control.

// findingsList is the list file of one count.
type findingsList = rolloutspec.FindingsList

// walkNames are the lane's walks in order.
func walkNames(t *testing.T) []string {
	t.Helper()
	scenarios := loadScenarios(t)
	names := make([]string, 0, len(scenarios))
	for _, tc := range scenarios {
		names = append(names, tc.name)
	}
	return names
}

// walksAsked are the walks on which a count put its question, as put says
// of a walk's replay. A walk that gave the question nothing to read is not
// among them, and neither is a walk whose replay failed.
func walksAsked(put func(r *observedReplay) bool) []string {
	var out []string
	for i, r := range replayedCorpus(func(string, ...any) {}) {
		if r.err == nil && put(r) {
			out = append(out, corpus.scenarios[i].name)
		}
	}
	return out
}

// tickAsRecorded shows a control's reader every tick as the replay made it.
func tickAsRecorded(view replay.TickView) replay.TickView { return view }

// oneTickControl is the control of "every tick" for one count: a recorded
// walk, the tick its reader is shown broken, and the one sentence the
// count must then say.
type oneTickControl struct {
	walk    string
	tick    int
	refused string
}

// shownBroken shows a control's reader the control's tick as broken
// returns it, and every other tick as the replay made it.
func (c oneTickControl) shownBroken(broken func(view replay.TickView) replay.TickView) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick != c.tick {
			return view
		}
		return broken(view)
	}
}

// hold holds a count to its control. says reads the walk with each tick
// shown as its argument returns it. The walk must pass as recorded, and
// with the one tick shown broken the count must say the one sentence and
// nothing else: a count read off the last tick finds no fault with the
// walk.
func (c oneTickControl) hold(t *testing.T, says func(shown func(view replay.TickView) replay.TickView) []string, broken func(view replay.TickView) replay.TickView) {
	t.Helper()
	if recorded := says(tickAsRecorded); len(recorded) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(recorded, "\n"))
	}
	got := says(c.shownBroken(broken))
	if len(got) != 1 || got[0] != c.refused {
		t.Fatalf("with tick %d alone shown broken, the count must say exactly\n%s\nand it says:\n%s", c.tick, c.refused, strings.Join(got, "\n"))
	}
}

// stagedTick is one tick of a staged picture, built by hand: it gives the
// view a watch reads at a tick's number.
type stagedTick interface {
	view(tick int) replay.TickView
}

// stagedPicture is one rule of a count as a picture: the ticks, what the
// watch must refuse, word for word, and how many things it must hold and
// leave unread.
type stagedPicture[T stagedTick] struct {
	name         string
	ticks        []T
	refused      []string
	held, unread int
}

// stagedWatch is a watch as a staged picture drives it. It reads one tick
// after the other, and staged tells what it then refused, held and left
// unread.
type stagedWatch interface {
	observe(view replay.TickView)
	staged() (says []string, held, unread int)
}

// holdStagedPictures shows the ticks of each picture to a fresh watch and
// holds what the watch read to what the picture names. things are what the
// count holds, for the message.
func holdStagedPictures[T stagedTick](t *testing.T, things string, pictures []stagedPicture[T], fresh func() stagedWatch) {
	for _, picture := range pictures {
		t.Run(picture.name, func(t *testing.T) {
			watch := fresh()
			for i, tick := range picture.ticks {
				watch.observe(tick.view(i + 1))
			}
			says, held, unread := watch.staged()
			if !slices.Equal(says, picture.refused) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(picture.refused, "\n"), strings.Join(says, "\n"))
			}
			if held != picture.held || unread != picture.unread {
				t.Errorf("the watch holds %d %s and leaves %d unread, and the picture has %d and %d", held, things, unread, picture.held, picture.unread)
			}
		})
	}
}
