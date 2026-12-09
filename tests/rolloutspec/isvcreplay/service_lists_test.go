package isvcreplay_test

import (
	"context"
	"flag"
	"maps"
	"slices"
	"sync"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

var (
	updateServiceListWalks = flag.Bool(rolloutspec.ServiceListWalksUpdateFlag, false,
		"rewrite "+rolloutspec.ServiceListWalksFileName+" from one replay of every walk")
	serviceListWalksNamed = flag.String(rolloutspec.ServiceListWalksReplayFlag, "",
		"comma-separated walks, or all, to replay with the Service lists alone and hold to "+rolloutspec.ServiceListWalksFileName)
)

// readingMissingEndpoint is reading B as rolloutspec.Readings spells it.
const readingMissingEndpoint = "B missing-endpoint"

// serviceListWatch reads the Service lists of one walk of this lane. The
// lane's pass creates the Service of each version with production code,
// but a tick's view shows the pods and not the Services. So each selector
// comes from the same production builder the pass calls. The pods are the
// stand-in's: it renders them with the production renderer and writes
// their readiness and their serving gate from its own model.
//
// What that means for a line of this lane. No engine code opens or closes
// a serving gate here, and no walk of the lane has a gang worker. So an
// every-tick line keeps two things: each Service selects the pods of its
// own version and of no other, and the service controller's own count of
// a version equals the version's list. The line does not keep the serving
// gate, and it does not keep the filter that lists a gang's leader alone.
// An engine that leaves a gate on looks the same in this lane, and so does
// a Service that selects workers. The Instance lane keeps both.
type serviceListWatch struct {
	rolloutspec.ListWatch
	tracing bool
	trace   []string
}

func newServiceListWatch(tc loaded) *serviceListWatch {
	w := &serviceListWatch{}
	w.Delayed = delaysItsListByHand(tc.scenario)
	return w
}

// delaysItsListByHand reports a walk that tells the stand-in to list a pod
// some time after the pod turns Ready. The stand-in keeps that list in
// EndpointSlices no tick's view shows.
func delaysItsListByHand(s *replay.Scenario) bool {
	for _, member := range s.Initial.Replicas {
		for _, pod := range member.Pods {
			if pod.ListedAfter != "" {
				return true
			}
		}
	}
	for _, tick := range s.Timeline {
		for _, event := range tick.Events {
			if event.Args.ListedAfter != "" {
				return true
			}
		}
	}
	return false
}

// serviceListClasses says in the record's header what a line of this lane
// keeps and what it does not.
const serviceListClasses = `#
# What a line of the service lane keeps. A stand-in makes this lane's pods
# and writes each pod's Ready condition and serving gate together. No engine
# code opens or closes a gate here, and no walk of the lane has a gang
# worker. So an every-tick line keeps the version in each Service's selector
# and the service controller's own counts. It does not keep the serving
# gate, and it does not keep the filter that lists a gang's leader alone.
# The Instance lane keeps both.
`

// serviceListWatches keeps the watch of every observed replay.
var serviceListWatches rolloutspec.PerReplay[*observedReplay, *serviceListWatch]

// serviceListsOf is the watch's place in the lane's replay of every walk.
func serviceListsOf(r *observedReplay, tc loaded) *serviceListWatch {
	return serviceListWatches.Of(r, func() *serviceListWatch { return newServiceListWatch(tc) })
}

// observe reads one tick: for each Component, the derived lists against
// the engine's count of each pod and against the service controller's own
// count of each version.
func (w *serviceListWatch) observe(view replay.TickView) {
	w.Begin(view.Tick)
	defer w.End()
	if view.Service == nil {
		return
	}
	var shown []string
	for _, component := range slices.Sorted(maps.Keys(view.Pods)) {
		lists, err := rolloutspec.DeriveServiceLists(context.Background(), view.Service, component, view.Pods[component])
		if err != nil {
			w.Find(rolloutspec.ListNotDerived, err.Error())
			continue
		}
		w.Read(lists, view.Pods[component])
		shown = append(shown, string(component)+": "+lists.String())
	}
	if w.tracing {
		w.trace = append(w.trace, w.Line(shown...))
	}
}

// serviceListLane is this lane as the shared test reads it.
func serviceListLane(t *testing.T) rolloutspec.ListLane {
	scenarios := loadScenarios(t)
	lane := rolloutspec.ListLane{Lane: heldReadings.Lane, Classes: serviceListClasses}
	for _, tc := range scenarios {
		lane.Walks = append(lane.Walks, tc.name)
	}
	replays := sync.OnceValue(func() []*observedReplay { return observedCorpus(t) })
	lane.Observed = func(i int) (*rolloutspec.ListWatch, error) {
		r := replays()[i]
		if watch, read := serviceListWatches.Get(r); read && r.err == nil {
			return &watch.ListWatch, nil
		}
		return &rolloutspec.ListWatch{}, r.err
	}
	lane.Replay = func(i int, tracing bool) (*rolloutspec.ListWatch, []string, error) {
		watch := newServiceListWatch(scenarios[i])
		watch.tracing = tracing
		_, err := replay.Run(context.Background(), scenarios[i].scenario, replay.Options{Observer: watch.observe})
		return &watch.ListWatch, watch.trace, err
	}
	return lane
}

// TestServiceListsDerivedFromThePods holds one half of reading B on every
// tick of every walk: every pod that is live, Ready and serving is listed in
// the Service of its version. The lane's view shows no Service and no entry,
// so the test derives each Service's list from the pods. In this lane that
// keeps the selector and the counts, and not the serving gate:
// serviceListWatch says why. The other half of the reading says that no
// Service entry points at a pod that is gone. A derived list cannot hold
// such a pod, so the test does not read that half.
// rolloutspec.HoldServiceLists says how the test runs and what the record
// beside it holds.
func TestServiceListsDerivedFromThePods(t *testing.T) {
	rolloutspec.HoldServiceLists(t, serviceListLane(t), *updateServiceListWalks, *serviceListWalksNamed)
}

func init() {
	inLane := func(walk string) bool { return corpusScenario(walk) != nil }
	declareHeld(heldReading{
		Reading: readingMissingEndpoint, Probe: rolloutspec.ServiceListsTest, By: "serviceListWatch.observe",
		Counts: "derives each version's Service list from the pods on every tick, and fails when a pod OME counts as serving is not in the list of its own version, " +
			"when a list holds a pod of another version, and when the service controller's own count of a version differs from the version's list. " +
			"A stand-in writes this lane's pods, so a line keeps the version selector and the counts, and not the serving gate or the leader filter. " +
			"The test works the list out itself, so it has no reading for an entry that outlives its pod.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string { return rolloutspec.ReadListRecord(".").Walks(rolloutspec.CountedEveryTick, inLane) },
		Named: func() []string { return rolloutspec.ReadListRecord(".").Walks(rolloutspec.CountedNamed, inLane) },
		Refuses: func(t *testing.T) []string {
			_, problems := serviceListRefusesALostLabel(t)
			return problems
		},
	})
}
