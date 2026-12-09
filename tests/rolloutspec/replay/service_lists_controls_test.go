package replay_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// serviceListControlWalk is the roll the controls break. On many of its
// ticks the Services of two versions each list a pod, it writes endpoint
// events by hand, and the test finds nothing on it.
const serviceListControlWalk = "twenty-four-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod"

// brokenTick is what a control did and what the test then says of the
// walk: the tick the finding must name, its class, and the test's problems.
type brokenTick struct {
	tick     int
	class    string
	problems []string
}

// TestServiceListControls proves that the test of the Service lists
// refuses what it must. The walk as it stands shows nothing. A serving pod
// that loses its version label on one tick in the middle of the roll is
// found on that tick. So is a pod the engine deletes with its serving gate
// on, and a pod the walk's list leaves out on the tick of its
// endpoint.rotationIn. When the engine wrote that pod's gate in the same
// pass, the tick of the write is not charged and the tick after it is.
func TestServiceListControls(t *testing.T) {
	loadScenarios(t)
	t.Run("the walk as it stands shows nothing", func(t *testing.T) {
		recorded := rolloutspec.ReadListRecord(".").Of(serviceListControlWalk)
		if len(recorded) != 1 || recorded[0].Counted != rolloutspec.CountedEveryTick {
			t.Errorf("%s has %d line(s) of %s, want one %s line: pick a roll the test finds nothing on", rolloutspec.ServiceListWalksFileName, len(recorded), serviceListControlWalk, rolloutspec.CountedEveryTick)
		}
		for _, problem := range controlProblems(serviceListControl(t, serviceListControlWalk, nil, nil)) {
			t.Error(problem)
		}
	})
	controls := map[string]func(*testing.T) brokenTick{
		"a serving pod that loses its version label is found on that tick": serviceListRefusesALostLabel,
		"a pod the engine deletes with its gate on is found on that tick":  serviceListRefusesAGateOnDelete,
		"a pod the walk leaves out of its list is found on that tick": func(t *testing.T) brokenTick {
			return serviceListRefusesAPodLeftOut(t, false)
		},
		"a pod left out after the engine's own write is found a tick later": func(t *testing.T) brokenTick {
			return serviceListRefusesAPodLeftOut(t, true)
		},
	}
	for name, control := range controls {
		t.Run(name, func(t *testing.T) {
			broken := control(t)
			for _, complaint := range rolloutspec.ListControlComplaints(broken.problems, broken.tick, broken.class) {
				t.Error(complaint)
			}
			t.Logf("tick %d: %s", broken.tick, strings.Join(broken.problems, " | "))
		})
	}
}

// serviceListControl replays one walk with the Service-list reader.
// A control can change the pods and endpoints on a tick or add a deletion to the trace.
func serviceListControl(t *testing.T, walk string, change func(*serviceListWatch, replay.TickView) replay.TickView, added func() string) *rolloutspec.ListWatch {
	t.Helper()
	i := slices.IndexFunc(loadScenarios(t), func(tc loaded) bool { return tc.name == walk })
	if i < 0 {
		t.Fatalf("the control walk %s is not in the corpus: pick another roll", walk)
	}
	tc := loadScenarios(t)[i]
	watch := newServiceListWatch(tc)
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: func(view replay.TickView) {
		if change != nil {
			view = change(watch, view)
		}
		watch.observe(view)
	}})
	if err != nil {
		t.Fatalf("run %s for a control: %v\npartial trace:\n%s", tc.name, err, trace)
	}
	return watch.finish(func() string {
		if added != nil {
			trace += added()
		}
		return trace
	})
}

// middleOfTheControlRoll is the middle one of the ticks on which the
// Services of two versions each list a pod.
func middleOfTheControlRoll(t *testing.T) int {
	t.Helper()
	tick, rolls := serviceListControl(t, serviceListControlWalk, nil, nil).MiddleOfTheRoll()
	if !rolls {
		t.Fatalf("on no tick of %s do two Services each list a pod: pick a walk that rolls", serviceListControlWalk)
	}
	return tick
}

// controlProblems is what the test says of the control walk after a
// control broke it.
func controlProblems(watch *rolloutspec.ListWatch) []string {
	return watch.Hold(serviceListControlWalk, rolloutspec.ReadListRecord(".").Of(serviceListControlWalk))
}

// serviceListRefusesALostLabel breaks one tick in the middle of the roll:
// on that tick alone the first serving pod carries no version label.
func serviceListRefusesALostLabel(t *testing.T) brokenTick {
	t.Helper()
	tick := middleOfTheControlRoll(t)
	broken := serviceListControl(t, serviceListControlWalk, func(_ *serviceListWatch, view replay.TickView) replay.TickView {
		if view.Tick == tick {
			view.Pods = rolloutspec.WithChangedPod(view.Pods, rolloutspec.FirstServingPod(view.Pods), func(pod *corev1.Pod) {
				delete(pod.Labels, query.LabelRevisionHash)
			})
		}
		return view
	}, nil)
	return brokenTick{tick: tick, class: rolloutspec.ListServingNotListed + "[no-version-label]", problems: controlProblems(broken)}
}

// serviceListRefusesAGateOnDelete has the engine delete the first serving
// pod in the middle of the roll with its serving gate still on: the pod
// carries a deletion on that tick, and the trace a delete of the engine.
func serviceListRefusesAGateOnDelete(t *testing.T) brokenTick {
	t.Helper()
	tick := middleOfTheControlRoll(t)
	name := ""
	broken := serviceListControl(t, serviceListControlWalk, func(_ *serviceListWatch, view replay.TickView) replay.TickView {
		if view.Tick == tick {
			name = rolloutspec.FirstServingPod(view.Pods)
			asked := metav1.NewTime(view.Now)
			view.Pods = rolloutspec.WithChangedPod(view.Pods, name, func(pod *corev1.Pod) { pod.DeletionTimestamp = &asked })
		}
		return view
	}, func() string { return fmt.Sprintf("\ntick=%d pod delete name=%s grace=default\n", tick, name) })
	return brokenTick{tick: tick, class: classDeletedWithGateOn, problems: controlProblems(broken)}
}

// listedByAnEvent names the first pod that an endpoint.rotationIn event of
// the tick lists by hand and that the engine did not write in the tick's
// pass. It is empty when the tick has none.
func listedByAnEvent(w *serviceListWatch, view replay.TickView) string {
	for _, name := range slices.Sorted(maps.Keys(w.written[view.Tick])) {
		gate, labels, _ := w.engineWrote(view, nil, name)
		if !gate && !labels && w.written[view.Tick][name] == rotationIn && view.Routed[name] != "" {
			return name
		}
	}
	return ""
}

// withoutAnEntry is a tick's view in which the walk's list lacks one pod.
func withoutAnEntry(view replay.TickView, pod string) replay.TickView {
	routed := maps.Clone(view.Routed)
	delete(routed, pod)
	view.Routed = routed
	return view
}

// serviceListRefusesAPodLeftOut takes one pod out of the walk's list on
// the tick whose endpoint.rotationIn event lists it, while the pod's own
// state lists it. The finding names that tick. With afterAWrite set the
// watch is also shown a write of the engine to the pod's serving gate in
// that tick's pass, and the pod stays out one tick longer. Then the tick
// of the write is not charged, and the finding names the tick after it.
func serviceListRefusesAPodLeftOut(t *testing.T, afterAWrite bool) brokenTick {
	t.Helper()
	pod, first, next := "", -1, -1
	broken := serviceListControl(t, serviceListControlWalk, func(w *serviceListWatch, view replay.TickView) replay.TickView {
		switch {
		case pod == "":
			if pod = listedByAnEvent(w, view); pod == "" {
				return view
			}
			first = view.Tick
			if afterAWrite {
				pods := podsInNameOrder(view.Pods)
				i := slices.IndexFunc(pods, func(p *corev1.Pod) bool { return p.Name == pod })
				view.PodWrites = append(slices.Clone(view.PodWrites), replay.PodWrite{Verb: "status-patch", Pod: pods[i]})
			}
		case next < 0:
			next = view.Tick
			if !afterAWrite {
				return view
			}
		default:
			return view
		}
		return withoutAnEntry(view, pod)
	}, nil)
	if next < 0 {
		t.Fatalf("no endpoint.rotationIn event of %s lists a pod the engine left alone on that tick, with a tick after it: pick a walk that writes one", serviceListControlWalk)
	}
	class := rotationIn + "/" + classDerivedListOnly
	if afterAWrite {
		return brokenTick{tick: next, class: class + "[" + reasonATickAfter + "]", problems: controlProblems(broken)}
	}
	return brokenTick{tick: first, class: class, problems: controlProblems(broken)}
}

func TestDecoderWalkChecksItsEndpointEvents(t *testing.T) {
	const walk = "pairing-two-grouped-decoder-protocol-change"
	owner := replay.DefaultOptions().OwnerName
	source := query.PodName(owner, types.ComponentDecoder, 0, replay.DefaultRunner, 0)
	target := query.PodName(owner, types.ComponentDecoder, 0, replay.DefaultRunner, 1)
	var sourceService string
	watch := serviceListControl(t, walk, func(_ *serviceListWatch, view replay.TickView) replay.TickView {
		switch view.Tick {
		case 1:
			sourceService = view.Routed[source]
			view.Pods = rolloutspec.WithChangedPod(view.Pods, source, func(pod *corev1.Pod) {
				delete(pod.Labels, query.LabelRevisionHash)
			})
		case 4:
			view.Routed = maps.Clone(view.Routed)
			view.Routed[target] = sourceService
		case 5, 6:
			view.Routed = maps.Clone(view.Routed)
			view.Routed[source] = sourceService
		}
		return view
	}, nil)
	want := []struct {
		tick  int
		pod   string
		class string
	}{
		{1, source, rolloutspec.ListServingNotListed + "[no-version-label]"},
		{4, target, rotationIn + "/" + classOtherService},
		{6, source, rotationOut + "/" + classHandListOnly + "[no-pod," + reasonATickAfter + "]"},
	}
	if len(watch.Seen) != len(want) {
		t.Fatalf("got %d findings, want %d: %+v", len(watch.Seen), len(want), watch.Seen)
	}
	for i, got := range watch.Seen {
		w := want[i]
		if got.Tick != w.tick || got.Class != w.class || !strings.Contains(got.Picture, w.pod) {
			t.Errorf("got %+v, want %s for %s on tick %d", got, w.class, w.pod, w.tick)
		}
	}
}
