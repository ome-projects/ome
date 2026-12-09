package replay_test

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The serving count a row publishes follows its pods. The test reads this
// on every walk of the lane, with no row per walk. The rule, in one
// sentence: a row's servingPodCount may not exceed the pods of its Instance
// that are standing, Ready and gated, nor fall short of those of them a
// Service can publish, and it reads zero exactly when none of those serve.
//
// The words, as the count reads them off one tick's view:
//
//   - A pod serves while its phase is nonterminal, no delete is in flight, its PodReady
//     condition is True and its serving gate is True.
//   - A Service can publish every pod but a gang's worker. A gang whose
//     leader is gone serves nothing, however many workers keep the gate.
//   - The count is the servingPodCount the publication of the tick wrote
//     onto the row.
//
// The publication counts the pods the pass started from, so the count may
// trail the pods by one pass, and only when something touched them. The
// count is therefore held to the pods on every tick on which nothing did:
// no event of the tick names a pod of the Instance, and its pods read
// after the pass as they read on the tick before. On such a tick the pass
// started from the pods the view shows.
//
// The count reads a row in every phase: on a tick nothing touched the
// pods, the phase does not matter.
//
// The count does not read two things. First, a row is not read on a tick
// that touches its pods. A count that is off only while its pods change is
// therefore never read, and a walk whose every tick touches every Instance
// holds no row at all.
// Second, the lane's driver publishes each row with the engine's counting
// function. The controller's own write of the count to the status is in no
// walk, so a write that comes late, is lost or is stale is not read here.

// servingCount is one row whose published serving count is off its pods on
// a tick nothing touched them.
type servingCount struct {
	tick  int
	index int32
	phase types.InstancePhase
	// claimed is the count the row publishes, serving the pods that serve
	// and publishable those of them a Service can publish.
	claimed, serving, publishable int32
}

// off says how the published count disagrees with the pods, and nothing
// when it agrees.
func (c servingCount) off() string {
	switch {
	case c.claimed == 0 && c.publishable > 0:
		return fmt.Sprintf("0 while %d pod(s) a Service can publish serve", c.publishable)
	case c.claimed > 0 && c.publishable == 0:
		return fmt.Sprintf("%d while no pod a Service can publish serves and %d other(s) keep the gate", c.claimed, c.serving)
	case c.claimed > c.serving:
		return fmt.Sprintf("%d while %d pod(s) are standing, Ready and gated", c.claimed, c.serving)
	case c.claimed < c.publishable:
		return fmt.Sprintf("%d while %d pod(s) a Service can publish serve", c.claimed, c.publishable)
	}
	return ""
}

func (c servingCount) String() string {
	return fmt.Sprintf("tick %d: the %s row of Instance %d publishes servingPodCount=%s, and nothing touched its pods on this tick",
		c.tick, c.phase, c.index, c.off())
}

// servingCountRead is what the watch read off one walk.
type servingCountRead struct {
	// refused are the rows the rule refuses.
	refused []servingCount
	// held counts the rows read against their pods. unread counts the rows
	// on a tick something touched their pods, which the rule leaves to the
	// next pass, and trailing those of them off their pods.
	held, unread, trailing int
}

// says are the refused rows as sentences, in tick order.
func (r servingCountRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// servingCountWatch reads one walk, tick by tick, for a published serving
// count that is off the pods.
type servingCountWatch struct {
	timeline []replay.Tick
	// last is each Instance's pods as the tick before showed them, and
	// lastTick that tick.
	last     map[int32]string
	lastTick int
	read     servingCountRead
}

func newServingCountWatch(scenario *replay.Scenario) *servingCountWatch {
	return &servingCountWatch{timeline: scenario.Timeline}
}

func (w *servingCountWatch) observe(view replay.TickView) {
	named := w.namedSince(view.Tick)
	pictures := make(map[int32]string, len(view.Pods))
	for index, pods := range view.Pods {
		pictures[index] = servingPicture(pods)
	}
	for i := range view.Rows {
		row := &view.Rows[i]
		count := servingCount{tick: view.Tick, index: row.Index, phase: row.Phase, claimed: row.ServingPodCount}
		for _, pod := range view.Pods[row.Index] {
			if !podServes(pod) {
				continue
			}
			count.serving++
			if query.RoutedRunner(pod) {
				count.publishable++
			}
		}
		before, seen := w.last[row.Index]
		touched := w.last == nil || named[row.Index] || (seen && before != pictures[row.Index]) || (!seen && pictures[row.Index] != "")
		switch {
		case touched:
			w.read.unread++
			if count.off() != "" {
				w.read.trailing++
			}
		case count.off() != "":
			w.read.held++
			w.read.refused = append(w.read.refused, count)
		default:
			w.read.held++
		}
	}
	w.last, w.lastTick = pictures, view.Tick
}

// namedSince are the Instances whose pods an event named since the tick
// before, the tick's own events included.
func (w *servingCountWatch) namedSince(tick int) map[int32]bool {
	named := map[int32]bool{}
	for at := max(w.lastTick+1, 1); at <= tick && at <= len(w.timeline); at++ {
		for _, event := range w.timeline[at-1].Events {
			if event.Args.Pod != nil {
				named[event.Args.Pod.Index] = true
			}
		}
	}
	return named
}

// A terminal pod leaves rotation even while both readiness conditions still read True.
func podServes(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && !rolloutspec.PodEnded(pod) && podreadiness.IsPodReady(pod) && podreadiness.IsServing(pod)
}

// servingPicture is what the count reads of one Instance's pods: each pod,
// whether it serves and whether a Service can publish it.
func servingPicture(pods []*corev1.Pod) string {
	parts := make([]string, 0, len(pods))
	for _, pod := range pods {
		parts = append(parts, fmt.Sprintf("%s serves=%t publishable=%t", pod.UID, podServes(pod), query.RoutedRunner(pod)))
	}
	sort.Strings(parts)
	return strings.Join(parts, "\n")
}

// servingCountKinds are the kinds of step behind a listed serving count, by
// the key the list file names each with.
var servingCountKinds = map[string]string{}

// servingCounts lists the walks whose recording shows a published serving
// count off the pods on a tick nothing touched them.
var servingCounts = &findingsList{File: "serving-counts-off-their-pods.tsv", Kinds: servingCountKinds}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "A serving-count-drift", Probe: "TestNoWalkPublishesAServingCountOffItsPods", By: "servingCountRead.says",
		Counts: "counts the pods of each Instance that are standing, Ready and gated, and those of them a Service can publish, on every tick " +
			"on which nothing touched those pods. A row whose servingPodCount is above the first count, below the second, or zero beside " +
			"a pod of the second fails. A walk is listed when the count holds a row of it. A row is not read on a tick that touches its " +
			"pods, so a count that is off only while its pods change is not read. The lane's driver publishes the count with the " +
			"engine's counting function, so the count does not read the controller's own write of it.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return servingCounts.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.serving.held > 0 }))
		},
		Named: servingCounts.Names, Refuses: servingCountRefusesOneTick,
	})
}

// TestNoWalkPublishesAServingCountOffItsPods reads every walk of the lane
// on every tick. On a tick nothing touched an Instance's pods, the serving
// count its row publishes is within what those pods show.
func TestNoWalkPublishesAServingCountOffItsPods(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		servingCounts.HoldWalk(t, tc.name, r.serving.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	servingCounts.HoldToWalks(t, walkNames(t))
	walks, withRow, held, unread, trailing := 0, 0, 0, 0, 0
	for _, r := range observedCorpus(t) {
		if r.err != nil {
			continue
		}
		walks++
		if r.serving.held > 0 {
			withRow++
		}
		held += r.serving.held
		unread += r.serving.unread
		trailing += r.serving.trailing
	}
	t.Logf("the published serving count: %d walks read, %d with a row held and %d with none; "+
		"%d rows held to their pods on a tick nothing touched them; %d rows not read on a tick something did, "+
		"%d of them off their pods and left to the next pass; %d walks are listed with a count off its pods",
		walks, withRow, walks-withRow, held, unread, trailing, len(servingCounts.Names()))
	if held == 0 || trailing == 0 {
		t.Fatalf("the count held %d rows and left %d to the next pass, so it reads nothing", held, trailing)
	}
}
