package isvcreplay_test

import (
	"cmp"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The kind of a finding.
//
// A finding says that a reading saw the picture it forbids. Example:
// version 2 serves on 1 decode Instance and on no prefill Instance for a
// minute. The kind says what the walk was doing at that moment, read off
// the tick: the operator had paused the roll, or a canary step was landing,
// or the service had been scaled up since the roll opened. One kind stands
// for one behaviour of the engine. The kinds file says, per reading and
// kind, in one sentence what the engine does there.

// The kinds every reading shares, in the order kindOf tries them.
const (
	// kindPaused: a pause of the operator stood while the picture stood.
	kindPaused = "paused"
	// kindLeavingVersion: the picture is of the version the roll moves away
	// from, and no canary group lists both sides.
	kindLeavingVersion = "leaving-version"
	// kindScaleUp and kindScaleDown: the service asks for more, or for
	// fewer, Instances of a side than when the roll opened.
	kindScaleUp   = "scale-up"
	kindScaleDown = "scale-down"
	// kindLeavingVersionCanary: the picture is of the version the roll moves
	// away from, under a canary group.
	kindLeavingVersionCanary = "leaving-version-canary"
	// kindCanaryStepAtRest: a canary group lists both sides, no pod of
	// either side is starting or leaving, and the version stands within the
	// group's tolerance. kindCanaryStep is any other picture under such a
	// group.
	kindCanaryStepAtRest = "canary-step-at-rest"
	kindCanaryStep       = "canary-step"
	// kindProtocolChange: serving pods carry two pairing protocols.
	kindProtocolChange = "protocol-change"
	// kindPushBack: a side rolls back to a revision it ran before.
	kindPushBack = "push-back"
)

// The kinds one reading alone gives. Reading P names a picture that no
// shared kind explains by the allowance the version is past. Reading N
// names a lead within the whole budget of the side ahead one batch ahead,
// and a larger lead out of step. Reading T names the first side alone, and
// has two kinds more: a partner that is Ready and not listed yet, and a
// walk that stages no start for the side a version lacks.
const (
	kindAheadPastTheTolerance   = "ahead-past-the-tolerance"
	kindAheadWithinTheTolerance = "ahead-within-the-tolerance"
	kindOneBatchAhead           = "one-batch-ahead"
	kindOutOfStep               = "out-of-step"
	kindFirstSideAlone          = "first-side-alone"
	kindPartnerNotListed        = "partner-not-listed"
	kindNoStartStaged           = "no-start-staged"
)

// kindOf names what the walk does around a finding. version is the version
// the finding is about, empty for a finding about the new version on both
// sides. since is when the picture first stood, and plain the kind of a
// picture that nothing on the tick explains. The version a roll moves away
// from is the old one, or the new one once a side rolls back. Under a
// canary group a version leaves only at the last shift, so a count the
// operator changed comes first there. byProtocol says whether two pairing
// protocols name the kind. They do not for reading P: it takes out the one
// lead a change of protocol needs before it finds anything, and what is
// left is the picture the walk shows without the change. Under a canary
// group a picture at rest has a kind of its own only when plain says that
// the version stands within the tolerance.
func (w *twoSidesWatch) kindOf(p *twoSidesPicture, version string, since time.Duration, byProtocol bool, plain string) string {
	leaving := version != "" && (version == versionOld) != p.goesBack
	switch {
	case w.pausedAt != nil && *w.pausedAt >= since:
		return kindPaused
	case leaving && !p.group.canary:
		return kindLeavingVersion
	case p.asksMore:
		return kindScaleUp
	case p.asksFewer:
		return kindScaleDown
	case leaving:
		return kindLeavingVersionCanary
	case p.group.canary && plain == kindAheadWithinTheTolerance && p.atRest():
		return kindCanaryStepAtRest
	case p.group.canary:
		return kindCanaryStep
	case byProtocol && p.protocolChange:
		return kindProtocolChange
	case p.goesBack:
		return kindPushBack
	default:
		return plain
	}
}

// twoSidesKindsFileName is the list of kinds, written by hand: per reading
// and kind, what the engine does there.
const twoSidesKindsFileName = "two_sides_ratio_kinds.tsv"

// fewestEngineWords is the fewest words that say what the engine does.
const fewestEngineWords = 6

var twoSidesKindColumns = []string{"reading", "kind", "engine"}

// twoSidesKind is one line of the kinds file.
type twoSidesKind struct {
	reading, kind, engine string
}

// kindKey names a kind of one reading: the reading's letter and the kind.
type kindKey struct {
	letter, kind string
}

// twoSidesKindList is the kinds file as the tests read it.
type twoSidesKindList struct {
	lines []twoSidesKind
	byKey map[kindKey]twoSidesKind
	err   error
}

// problem says what is wrong with the form of a line, empty for nothing.
func (k twoSidesKind) problem() string {
	letters := map[string]bool{}
	for reading := range twoSidesReadings {
		letters[reading[:1]] = true
	}
	switch {
	case !letters[k.reading]:
		return fmt.Sprintf("%q is no letter of a two-sides reading", k.reading)
	case k.kind == "" || strings.ContainsAny(k.kind, " \t"):
		return fmt.Sprintf("%q is no kind", k.kind)
	case len(strings.Fields(k.engine)) < fewestEngineWords:
		return "the last field says in a sentence what the engine does"
	}
	return ""
}

// parseTwoSidesKinds reads the kinds file and keeps the first thing wrong
// with its form.
func parseTwoSidesKinds(data []byte) *twoSidesKindList {
	list := &twoSidesKindList{byKey: map[kindKey]twoSidesKind{}}
	list.err = tsvLines(data, twoSidesKindColumns, func(fields []string) string {
		kind := twoSidesKind{reading: fields[0], kind: fields[1], engine: fields[2]}
		if problem := kind.problem(); problem != "" {
			return problem
		}
		key := kindKey{letter: kind.reading, kind: kind.kind}
		if _, twice := list.byKey[key]; twice {
			return fmt.Sprintf("reading %s has two lines for the kind %s", kind.reading, kind.kind)
		}
		list.lines = append(list.lines, kind)
		list.byKey[key] = kind
		return ""
	})
	return list
}

var twoSidesKinds struct {
	once sync.Once
	list *twoSidesKindList
}

// twoSidesKindsFile is the kinds file, read once per test binary. A file
// that cannot be read is an empty list that carries the error.
func twoSidesKindsFile() *twoSidesKindList {
	twoSidesKinds.once.Do(func() {
		data, err := os.ReadFile(twoSidesKindsFileName)
		twoSidesKinds.list = parseTwoSidesKinds(data)
		if err != nil {
			twoSidesKinds.list.err = err
		}
	})
	return twoSidesKinds.list
}

// kindsNamed lists, per reading and kind, the walks on which the walks file
// names a finding.
func kindsNamed(record *twoSidesRecord) map[kindKey][]string {
	walks := map[kindKey][]string{}
	for _, line := range record.lines {
		if !line.namesAFinding() {
			continue
		}
		key := kindKey{letter: line.reading[:1], kind: line.kind}
		if !slices.Contains(walks[key], line.walk) {
			walks[key] = append(walks[key], line.walk)
		}
	}
	return walks
}

// TestTwoSidesKindsFile holds the kinds file to the walks file. Every kind
// the walks file names for a reading has a line in the kinds file. The test
// logs the lines no walk shows.
func TestTwoSidesKindsFile(t *testing.T) {
	loadScenarios(t)
	kinds, record := twoSidesKindsFile(), twoSidesWalksFile()
	if kinds.err != nil {
		t.Fatalf("%s: %v", twoSidesKindsFileName, kinds.err)
	}
	if record.err != nil {
		t.Fatalf("%s: %v; %s", twoSidesWalksFileName, record.err, twoSidesRewrite)
	}
	walks := kindsNamed(record)
	keys := slices.SortedFunc(maps.Keys(walks), func(a, b kindKey) int {
		return cmp.Or(cmp.Compare(a.letter, b.letter), cmp.Compare(a.kind, b.kind))
	})
	for _, key := range keys {
		if _, listed := kinds.byKey[key]; !listed {
			t.Errorf("%s names findings of reading %s with the kind %s on %d walk(s), first on %s, and %s has no line for that kind. Add one that says what the engine does there",
				twoSidesWalksFileName, key.letter, key.kind, len(walks[key]), walks[key][0], twoSidesKindsFileName)
		}
	}
	for _, kind := range kinds.lines {
		if len(walks[kindKey{letter: kind.reading, kind: kind.kind}]) == 0 {
			t.Logf("%s has a line for reading %s, kind %s, and %s names no such finding; the line holds nothing",
				twoSidesKindsFileName, kind.reading, kind.kind, twoSidesWalksFileName)
		}
	}
}

// TestTwoSidesKindControls holds kindOf to one picture per kind. The first
// fact that is true names the kind, and a picture with none of them gets
// the kind its reading passes.
func TestTwoSidesKindControls(t *testing.T) {
	canary := pairGroup{canary: true}
	since := time.Minute
	// starting is a side with one Instance whose pod of version 2 does not
	// serve yet.
	starting := map[v1beta1.ComponentType]map[int32]*instancePods{
		v1beta1.EngineComponent: {0: {pods: map[string]int{"v2": 1}, ready: map[string]int{}, serving: map[string]int{}}},
	}
	for _, picture := range []struct {
		name       string
		pausedAt   time.Duration
		picture    twoSidesPicture
		version    string
		byProtocol bool
		want       string
	}{
		{"a pause that stood after the picture first stood", since + clusterSample, twoSidesPicture{group: canary, asksMore: true}, versionOld, true, kindPaused},
		{"a pause that ended before the picture first stood", since - clusterSample, twoSidesPicture{}, versionNew, true, "plain"},
		{"the old version of a roll that goes forward", 0, twoSidesPicture{asksMore: true}, versionOld, true, kindLeavingVersion},
		{"the old version under a canary group", 0, twoSidesPicture{group: canary}, versionOld, true, kindLeavingVersionCanary},
		{"the old version under a canary group, with fewer Instances asked for", 0, twoSidesPicture{group: canary, asksFewer: true}, versionOld, true, kindScaleDown},
		{"the new version of a roll that goes back", 0, twoSidesPicture{goesBack: true}, versionNew, true, kindLeavingVersion},
		{"the old version of a roll that goes back", 0, twoSidesPicture{goesBack: true}, versionOld, true, kindPushBack},
		{"more Instances asked for than when the roll opened", 0, twoSidesPicture{asksMore: true, asksFewer: true, group: canary}, versionNew, true, kindScaleUp},
		{"fewer Instances asked for than when the roll opened", 0, twoSidesPicture{asksFewer: true, protocolChange: true}, versionNew, true, kindScaleDown},
		{"a canary group over both sides, a pod starting", 0, twoSidesPicture{group: canary, protocolChange: true, pods: starting}, versionNew, true, kindCanaryStep},
		{"a canary group over both sides, every pod serving, a version past the tolerance", 0, twoSidesPicture{group: canary, protocolChange: true}, versionNew, true, kindCanaryStep},
		{"two pairing protocols", 0, twoSidesPicture{protocolChange: true}, versionNew, true, kindProtocolChange},
		{"two pairing protocols, for a reading they name no kind for", 0, twoSidesPicture{protocolChange: true}, versionNew, false, "plain"},
		{"the new version on both sides, scaled up", 0, twoSidesPicture{asksMore: true}, "", true, kindScaleUp},
		{"nothing on the tick", 0, twoSidesPicture{}, versionNew, true, "plain"},
	} {
		w := &twoSidesWatch{}
		if picture.pausedAt > 0 {
			w.pausedAt = &picture.pausedAt
		}
		if got := w.kindOf(&picture.picture, picture.version, since, picture.byProtocol, "plain"); got != picture.want {
			t.Errorf("%s: kind %s, want %s", picture.name, got, picture.want)
		}
	}
	atRestKindControl(t, canary, starting)
}

// atRestKindControl holds the kind of a version that stands within the
// tolerance under a canary group. With every pod serving it has a kind of
// its own, and a pod that starts takes that kind away.
func atRestKindControl(t *testing.T, canary pairGroup, starting map[v1beta1.ComponentType]map[int32]*instancePods) {
	t.Helper()
	for _, picture := range []struct {
		name    string
		picture twoSidesPicture
		want    string
	}{
		{"every pod serving", twoSidesPicture{group: canary}, kindCanaryStepAtRest},
		{"a pod starting", twoSidesPicture{group: canary, pods: starting}, kindCanaryStep},
	} {
		got := (&twoSidesWatch{}).kindOf(&picture.picture, versionNew, time.Minute, false, kindAheadWithinTheTolerance)
		if got != picture.want {
			t.Errorf("a canary group over both sides, a version within the tolerance, %s: kind %s, want %s", picture.name, got, picture.want)
		}
	}
}
