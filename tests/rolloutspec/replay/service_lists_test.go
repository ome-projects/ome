package replay_test

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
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

// staleSamplesCharged is how many ticks in a row an Instance's row may
// keep a pod in its serving count before the test charges it. One tick is
// the row's own delay: it counts the pods a pass starts from. So the test
// charges the count from the second tick in a row.
const staleSamplesCharged = 2

// The two endpoint events a walk writes by hand, as the scenario
// vocabulary names them after "endpoint.".
const (
	rotationIn  = "rotationIn"
	rotationOut = "rotationOut"
)

// The classes of finding this lane adds to the shared ones.
const (
	classDeletedWithGateOn = "deleted-with-its-gate-on"
	classCountKeepsAPod    = "published-count-keeps-a-pod"
	classHandListOnly      = "hand-list-only"
	classDerivedListOnly   = "derived-list-only"
	classOtherService      = "other-service"
	// reasonATickAfter marks an event read at the end of the tick after
	// its own, because the engine wrote the pod in the pass of its tick.
	reasonATickAfter = "a-tick-after-the-engine-wrote"
)

const serviceListClasses = `#
# The classes of the Instance lane:
#   deleted-with-its-gate-on  The engine deleted a pod whose serving gate was
#                         on and whose Ready condition was True. The Service
#                         listed the pod up to the delete, so a user would
#                         see traffic sent to a pod that is going away.
#   published-count-keeps-a-pod  An Instance's row keeps a pod in its serving
#                         count on 2 ticks in a row after the pod left the
#                         list. One tick is the row's own delay, so the
#                         test charges a stale entry from the second tick.
#   rotationIn/hand-list-only[<why>]  The walk lists a pod by hand with
#                         endpoint.rotationIn, and the pod's own state does
#                         not list it.
#   rotationOut/derived-list-only  The walk takes a pod out by hand with
#                         endpoint.rotationOut, and the pod's own state
#                         still lists it.
#   rotationIn/other-service  The walk's event leaves the pod in the Service
#                         of one version, and the pod's labels list it in
#                         the Service of another.
# An event is read at the end of its tick. A lane applies a tick's events
# before the engine's pass, so the engine's own write can stand between the
# event and that reading: it writes the pod's serving gate, relabels the pod
# or deletes it. Then the walk could not have known, and the event is read
# at the end of the next tick instead. A difference that still stands there
# carries the reason a-tick-after-the-engine-wrote.
`

// serviceListWatch derives each Service's endpoints from pod labels and
// readiness using the engine's own selector. It compares that list with
// the endpoint changes the walk stages.
type serviceListWatch struct {
	rolloutspec.ListWatch
	isvc      *v1beta1.InferenceService
	component v1beta1.ComponentType
	// written maps a tick to the pods its hand-written endpoint events
	// name, each with the event that names it last.
	written map[int]map[string]string
	// later holds the pods whose event waits for the end of the next tick,
	// each with that event.
	later map[string]string
	// deleting maps a pod's UID to what the ticks showed of its deletion.
	deleting map[k8stypes.UID]*deletedPod
	read     bool
	tracing  bool
	trace    []string
}

// deletedPod is a pod whose deletion some tick showed.
type deletedPod struct {
	// first is the first tick that showed the deletion.
	first        int
	pod, service string
	// gateOn lists the ticks on which only the deletion kept the pod out
	// of its Service's list, when the first tick was one of them: the pod
	// was deleted with its serving gate on. finish keeps the pods the
	// engine deleted itself.
	gateOn []int
}

func newServiceListWatch(tc loaded) *serviceListWatch {
	opts := replay.DefaultOptions()
	// The walk's own component names the Services its pods stand in,
	// the same value the replay builds those pods from. A walk that
	// declares none is read as the default engine.
	if component := tc.scenario.Initial.Spec.Component; component != "" {
		opts.Component = types.ComponentType(component)
	}
	w := &serviceListWatch{
		isvc:      &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: opts.Namespace, Name: opts.OwnerName}},
		component: v1beta1.ComponentType(opts.Component),
		written:   map[int]map[string]string{},
		later:     map[string]string{},
		deleting:  map[k8stypes.UID]*deletedPod{},
	}
	for _, tick := range tc.scenario.Timeline {
		for _, event := range tick.Events {
			way, isEndpoint := strings.CutPrefix(event.ID, "endpoint.")
			if !isEndpoint || event.Args.Pod == nil || (way != rotationIn && way != rotationOut) {
				continue
			}
			pod := event.Args.Pod
			name := query.PodName(opts.OwnerName, opts.Component, pod.Index, pod.RunnerName(), pod.Ordinal)
			if w.written[tick.Tick] == nil {
				w.written[tick.Tick] = map[string]string{}
			}
			w.written[tick.Tick][name] = way
		}
	}
	return w
}

// serviceListWatches keeps the watch of every observed replay.
var serviceListWatches rolloutspec.PerReplay[*observedReplay, *serviceListWatch]

// serviceListsOf is the watch's place in the lane's replay of every walk.
func serviceListsOf(r *observedReplay, tc loaded) *serviceListWatch {
	return serviceListWatches.Of(r, func() *serviceListWatch { return newServiceListWatch(tc) })
}

func podsInNameOrder(byInstance map[int32][]*corev1.Pod) []*corev1.Pod {
	var pods []*corev1.Pod
	for _, list := range byInstance {
		pods = append(pods, list...)
	}
	slices.SortFunc(pods, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return pods
}

// observe reads one tick: the derived lists against OME's own counts, the
// pods being deleted, the hand-written endpoint events against the lists,
// and each row's published serving count.
func (w *serviceListWatch) observe(view replay.TickView) {
	w.Begin(view.Tick)
	defer w.End()
	pods := podsInNameOrder(view.Pods)
	lists, err := rolloutspec.DeriveServiceLists(context.Background(), w.isvc, w.component, pods)
	if err != nil {
		w.Find(rolloutspec.ListNotDerived, err.Error())
		return
	}
	w.Read(lists, pods)
	w.readDeleting(view.Tick, lists, pods)
	w.readWritten(view, lists, pods)
	for i := range view.Rows {
		row := view.Rows[i]
		if shown := status.CountServingPods(view.Pods[row.Index]); row.ServingPodCount > shown {
			w.Stands(classCountKeepsAPod, strconv.Itoa(int(row.Index)),
				fmt.Sprintf("the row of Instance %d publishes %d serving pod(s) and its pods show %d", row.Index, row.ServingPodCount, shown), staleSamplesCharged)
		}
	}
	if w.tracing {
		w.trace = append(w.trace, w.Line(lists.String(), "by hand ["+strings.Join(slices.Sorted(maps.Keys(view.Routed)), " ")+"]"))
	}
}

// readWritten holds each pod that a hand-written endpoint event names to
// the derived lists: the walk's list and the pod's own state agree on
// whether a Service lists the pod, and on which one. A worker of a gang is
// in no version's Service either way.
//
// An event is read at the end of its tick. A lane applies a tick's events
// before the engine's pass, so the engine's own write of that tick can
// stand between the event and the reading. The walk could not have known
// of that write, so such an event is read at the end of the next tick
// instead, unless that tick's own events name the pod again.
func (w *serviceListWatch) readWritten(view replay.TickView, lists *rolloutspec.DerivedLists, pods []*corev1.Pod) {
	events, waiting := w.written[view.Tick], w.later
	w.later = map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(events)) {
		w.Events++
		switch class, picture, engine := w.differs(view, lists, pods, name, events[name], false); {
		case class == "":
		case engine:
			w.later[name] = events[name]
			w.Later++
		default:
			w.Find(class, picture)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(waiting)) {
		if _, again := events[name]; again {
			continue
		}
		if class, picture, _ := w.differs(view, lists, pods, name, waiting[name], true); class != "" {
			w.Find(class, picture)
		}
	}
}

// differs says how the walk's list and the derived list differ on one pod
// at the end of a tick, as a class and in words. The class is empty when
// they agree. engine reports that the engine's own write of the tick
// explains the difference: it wrote the gate that keeps the pod out or
// lets it in, deleted the pod, or relabelled it. waited marks an event
// that already waited a tick for that reason.
func (w *serviceListWatch) differs(view replay.TickView, lists *rolloutspec.DerivedLists, pods []*corev1.Pod, name, way string, waited bool) (class, picture string, engine bool) {
	byHand, derived := view.Routed[name], lists.ListedIn(name)
	if byHand == derived {
		return "", "", false
	}
	gate, labels, deleted := w.engineWrote(view, pods, name)
	var reasons []string
	switch {
	case derived == "":
		key, words := "no-pod", "the pod is gone"
		if i := slices.IndexFunc(pods, func(pod *corev1.Pod) bool { return pod.Name == name }); i >= 0 {
			key, words = lists.WhyNotListed(pods[i])
		}
		class, reasons = classHandListOnly, []string{key}
		picture = fmt.Sprintf("the walk's endpoint.%s leaves pod %s in Service %s by hand, and the pod's own state does not list it: %s", way, name, byHand, words)
		engine = (key == "gate-closed" && gate) || (key == "being-deleted" && deleted)
	case byHand == "":
		class, engine = classDerivedListOnly, gate
		picture = fmt.Sprintf("the walk's endpoint.%s leaves pod %s out of every Service by hand, and the pod's own state lists it in %s", way, name, derived)
	default:
		class, engine = classOtherService, labels
		picture = fmt.Sprintf("the walk's endpoint.%s leaves pod %s in Service %s by hand, and the pod's labels list it in %s", way, name, byHand, derived)
	}
	if waited {
		reasons = append(reasons, reasonATickAfter)
		picture += ", a tick after the engine's own write"
	}
	if len(reasons) > 0 {
		class += "[" + strings.Join(reasons, ",") + "]"
	}
	return way + "/" + class, picture, engine
}

// engineWrote says what the engine itself did to a pod in the pass of the
// tick: wrote its status, where the serving gate lives, wrote its labels,
// or asked for its deletion.
func (w *serviceListWatch) engineWrote(view replay.TickView, pods []*corev1.Pod, name string) (gate, labels, deleted bool) {
	for _, write := range view.PodWrites {
		if write.Pod == nil || write.Pod.Name != name {
			continue
		}
		if strings.HasPrefix(write.Verb, "status-") {
			gate = true
		} else {
			labels = true
		}
	}
	if i := slices.IndexFunc(pods, func(pod *corev1.Pod) bool { return pod.Name == name }); i >= 0 {
		seen := w.deleting[pods[i].UID]
		deleted = seen != nil && seen.first == view.Tick
	}
	return gate, labels, deleted
}

// readDeleting notes each pod that is being deleted while only the
// deletion keeps it out of its Service's list: its serving gate is on and
// it is Ready.
func (w *serviceListWatch) readDeleting(tick int, lists *rolloutspec.DerivedLists, pods []*corev1.Pod) {
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil {
			continue
		}
		gateOn := lists.ListedButForDeletion(pod)
		seen := w.deleting[pod.UID]
		if seen == nil {
			seen = &deletedPod{first: tick, pod: pod.Name, service: lists.ServiceOf(pod)}
			w.deleting[pod.UID] = seen
		}
		// A pod that turns Ready after its deletion was asked was not
		// deleted with its gate on.
		if gateOn && (seen.first == tick || len(seen.gateOn) > 0) {
			seen.gateOn = append(seen.gateOn, tick)
		}
	}
}

// engineDelete matches the trace line of a pod delete the engine issued. A
// deletion a walk stages as a fault has another line.
var engineDelete = regexp.MustCompile(`(?m)^tick=(\d+) pod delete name=(\S+)`)

// finish reads the engine's own deletes off the walk's trace and keeps, of
// the pods seen deleted with the gate on, those the engine deleted itself.
// A fault that takes a serving pod is the walk's doing, not OME's.
func (w *serviceListWatch) finish(trace func() string) *rolloutspec.ListWatch {
	var gateOn []*deletedPod
	for _, seen := range w.deleting {
		if len(seen.gateOn) > 0 {
			gateOn = append(gateOn, seen)
		}
	}
	if w.read || len(gateOn) == 0 {
		return &w.ListWatch
	}
	w.read = true
	slices.SortFunc(gateOn, func(a, b *deletedPod) int {
		return cmp.Or(cmp.Compare(a.first, b.first), strings.Compare(a.pod, b.pod))
	})
	deleted := map[string]bool{}
	for _, match := range engineDelete.FindAllStringSubmatch(trace(), -1) {
		deleted[match[1]+" "+match[2]] = true
	}
	for _, seen := range gateOn {
		if !deleted[strconv.Itoa(seen.first)+" "+seen.pod] {
			continue
		}
		for _, tick := range seen.gateOn {
			w.FindAt(tick, classDeletedWithGateOn,
				fmt.Sprintf("the engine deleted pod %s on tick %d with its serving gate on and its Ready condition True: Service %s listed it up to the delete", seen.pod, seen.first, seen.service))
		}
	}
	return &w.ListWatch
}

// serviceListLane is this lane as the shared test reads it.
func serviceListLane(t *testing.T) rolloutspec.ListLane {
	scenarios := loadScenarios(t)
	walks := make([]string, len(scenarios))
	for i, tc := range scenarios {
		walks[i] = tc.name
	}
	replays := sync.OnceValue(func() []*observedReplay { return observedCorpus(t) })
	return rolloutspec.ListLane{
		Lane: heldReadings.Lane, Classes: serviceListClasses, Walks: walks,
		Observed: func(i int) (*rolloutspec.ListWatch, error) {
			r := replays()[i]
			if r.err != nil {
				return nil, r.err
			}
			watch, read := serviceListWatches.Get(r)
			if !read {
				return &rolloutspec.ListWatch{}, nil
			}
			// The observed replay's trace is the recorded one, so the
			// engine's deletes are read off the file.
			return watch.finish(func() string {
				recorded, _ := os.ReadFile(scenarios[i].golden)
				return string(recorded)
			}), nil
		},
		Replay: func(i int, tracing bool) (*rolloutspec.ListWatch, []string, error) {
			watch := newServiceListWatch(scenarios[i])
			watch.tracing = tracing
			trace, err := replay.Run(context.Background(), scenarios[i].scenario, replay.Options{Observer: watch.observe})
			return watch.finish(func() string { return trace }), watch.trace, err
		},
	}
}

// TestServiceListsDerivedFromThePods holds one half of reading B on every
// tick of every walk: every pod that is live, Ready and serving is listed
// in the Service of its version. The lane runs no endpoints controller, so
// the test derives each Service's list from the pods. The other half of
// the reading says that no Service entry points at a pod that is gone. A
// derived list cannot hold such a pod, so the test has no reading for that
// half. rolloutspec.HoldServiceLists says how the test runs and what the
// record beside it holds.
func TestServiceListsDerivedFromThePods(t *testing.T) {
	rolloutspec.HoldServiceLists(t, serviceListLane(t), *updateServiceListWalks, *serviceListWalksNamed)
}

// serviceListWalksCounted lists the walks of the lane that the record
// counts in one way.
func serviceListWalksCounted(counted string) []string {
	inLane := map[string]bool{}
	for _, tc := range corpus.scenarios {
		inLane[tc.name] = true
	}
	return rolloutspec.ReadListRecord(".").Walks(counted, func(walk string) bool { return inLane[walk] })
}

func init() {
	heldReadings.Declare(heldReading{
		Reading: readingMissingEndpoint, Probe: rolloutspec.ServiceListsTest, By: "serviceListWatch.observe",
		Counts: "derives each version's Service list from the pods on every tick, and fails when a pod OME counts as serving is not in the list of its own version, " +
			"when a list holds a pod of another version, when the engine deletes a pod it has not taken out of the list, and when a hand-written endpoint event differs from the list. " +
			"It works the list out itself, so it has no reading for an entry that outlives its pod.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks:   func() []string { return serviceListWalksCounted(rolloutspec.CountedEveryTick) },
		Named:   func() []string { return serviceListWalksCounted(rolloutspec.CountedNamed) },
		Refuses: func(t *testing.T) []string { return serviceListRefusesALostLabel(t).problems },
	})
}

func TestDecoderServiceListWalksCanPublishTheirEndpoints(t *testing.T) {
	checkPublishingWalks(t, func(s *replay.Scenario) bool {
		return s.Initial.Spec.Component == string(v1beta1.DecoderComponent)
	})
}

func TestPlacedGangsCanPublishTheirEndpoints(t *testing.T) {
	checkPublishingWalks(t, func(s *replay.Scenario) bool {
		for _, tick := range s.Timeline {
			if slices.ContainsFunc(tick.Events, func(event replay.TimelineEvent) bool { return event.ID == "gang.place" }) {
				return true
			}
		}
		return false
	})
}

func checkPublishingWalks(t *testing.T, include func(*replay.Scenario) bool) {
	t.Helper()
	record := rolloutspec.ReadListRecord(".")
	if record.Err != nil {
		t.Fatal(record.Err)
	}
	for _, tc := range loadScenarios(t) {
		if !include(tc.scenario) {
			continue
		}
		lines := record.Of(tc.name)
		if len(lines) == 1 && lines[0].Counted == rolloutspec.CountedEveryTick {
			t.Run(tc.name, func(t *testing.T) { checkEndpointInputs(t, tc) })
		}
	}
}

func checkEndpointInputs(t *testing.T, tc loaded) {
	t.Helper()
	opts := replay.DefaultOptions()
	component := cmp.Or(types.ComponentType(tc.scenario.Initial.Spec.Component), opts.Component)
	served := false
	_, err := replay.Run(context.Background(), tc.scenario, replay.Options{
		ReadServices: true,
		Observer: func(view replay.TickView) {
			for _, pod := range podsInNameOrder(view.Pods) {
				if !rolloutspec.CountedServing(pod) {
					continue
				}
				served = true
				if pod.Spec.NodeName == "" {
					t.Errorf("tick %d: %s pod %s serves before a node runs it", view.Tick, component, pod.Name)
				}
				name := query.RoutedServiceForPod(opts.OwnerName, component, pod)
				selected := slices.ContainsFunc(view.Services, func(svc corev1.Service) bool {
					return svc.Name == name && svc.Spec.ClusterIP != corev1.ClusterIPNone &&
						len(svc.Spec.Ports) > 0 && len(svc.Spec.Selector) > 0 &&
						labels.SelectorFromSet(svc.Spec.Selector).Matches(labels.Set(pod.Labels))
				})
				if !selected {
					t.Errorf("tick %d: routing Service %s must exist and select %s pod %s", view.Tick, name, component, pod.Name)
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !served {
		t.Fatalf("the walk reached no serving %s pod", component)
	}
}
