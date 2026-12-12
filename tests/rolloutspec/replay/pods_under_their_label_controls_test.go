package replay_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// labelShown reads the named walk for a pod apart from its revision label,
// with each tick's view handed to the watch as shown returns it.
func labelShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) []string {
	t.Helper()
	watch := newLabelWatch()
	recordedWalkShown(t, name, shown, func(*replay.Scenario) replay.TickObserver { return watch.observe })
	return watch.read.says()
}

// imageOfNoRevision is an image no revision of a walk names.
const imageOfNoRevision = "registry.example.com/runtime:of-no-revision"

// onePodAtAnotherImage is the control of "every tick". The walk is a plain
// roll of three Instances, one at a time. On tick 7 Instance 1 is in the
// middle of its move, and Instance 0 runs version 2 as it has since tick
// 5. On tick 7 alone the watch is shown the pod of Instance 0 at an image
// no revision names.
var onePodAtAnotherImage = struct {
	oneTickControl
	pod string
}{
	oneTickControl: oneTickControl{
		walk: "surge-three-instances-max-surge-and-max-unavailable-twenty-five-percent", tick: 7,
		refused: "tick 7: pod svc-a-engine-0-default-1 of Instance 0 carries the revision label 6f8b1e6c and runs container main at " +
			imageOfNoRevision + ", where the stored revision has registry.example.com/runtime:v2",
	},
	pod: "svc-a-engine-0-default-1",
}

// onePodShownAtAnotherImage is a tick's view with that pod at the image no
// revision names.
func onePodShownAtAnotherImage(view replay.TickView) replay.TickView {
	return withPodChanged(view, onePodAtAnotherImage.pod, func(pod *corev1.Pod) { pod.Spec.Containers[0].Image = imageOfNoRevision })
}

// labelRefusesOneTick hands the count that walk with the one pod shown at
// the other image on the one tick, and returns what the count finds.
func labelRefusesOneTick(t *testing.T) []string {
	t.Helper()
	control := onePodAtAnotherImage
	return labelShown(t, control.walk, onTick(control.tick, onePodShownAtAnotherImage))
}

// TestAPodApartFromItsLabelOnOneTickIsRefusedAtThatTick holds the count to
// that one tick. It must refuse tick 7 by its number and nothing else.
func TestAPodApartFromItsLabelOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := onePodAtAnotherImage
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return labelShown(t, control.walk, shown)
	}, onePodShownAtAnotherImage)
}

func TestPodImageLabelCheckFollowsOnlyTheWrittenPodAndRevision(t *testing.T) {
	const walk = `scenario: one-written-pod
cells: [instance/Ready/spec.revision/before]
initial:
  spec: {replicas: 2, strategy: RecreatePod, paused: true, image: ` + stagedImageOne + `}
  rows:
    - {index: 0, phase: Ready, runningRevision: current}
    - {index: 1, phase: Ready, runningRevision: current}
  pods:
    - {index: 0, ready: true, serving: true, routed: true}
    - {index: 1, ready: true, serving: true, routed: true}
timeline:
  - tick: 1
    events:
      - pod.image: {pod: {index: 0}, image: ` + imageOfNoRevision + `}
  - tick: 2
    events:
      - spec.revision: {image: ` + stagedImageTwo + `}
`
	scenario, err := replay.Parse([]byte(walk), vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	var view replay.TickView
	_, err = replay.Run(t.Context(), scenario, replay.Options{Observer: func(v replay.TickView) { view = v }})
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Pods[0]) != 1 || len(view.Pods[1]) != 1 {
		t.Fatalf("want one pod for each of two Instances, got %v", view.Pods)
	}
	written, peer := view.Pods[0][0], view.Pods[1][0]
	if written.Spec.Containers[0].Image != imageOfNoRevision || peer.Spec.Containers[0].Image != stagedImageOne {
		t.Fatal("the walk must change only the first pod's image")
	}
	check := func(shown replay.TickView, want ...podApart) {
		t.Helper()
		watch := newLabelWatch()
		watch.observe(shown)
		if watch.read.held != 2 || !slices.Equal(watch.read.refused, want) {
			t.Errorf("read %d pods and refused %v, want both pods read and %v refused", watch.read.held, watch.read.refused, want)
		}
	}
	check(view)
	const mismatch = "runs container main at " + imageOfNoRevision + ", where the stored revision has "
	check(withPodChanged(view, peer.Name, func(p *corev1.Pod) { p.Spec.Containers[0].Image = imageOfNoRevision }),
		podApart{tick: 2, index: 1, pod: peer.Name, label: peer.Labels[query.LabelRevisionHash], how: mismatch + stagedImageOne})
	next := query.RevisionHashFromControllerRevisionName(view.RollTarget)
	check(withPodChanged(view, written.Name, func(p *corev1.Pod) { p.Labels[query.LabelRevisionHash] = next }),
		podApart{tick: 2, index: 0, pod: written.Name, label: next, how: mismatch + stagedImageTwo})
}

// entryOffItsRevision is a control of "every tick" for one entry a stored
// revision sets: a recorded walk, the tick, the pod shown apart on that
// tick alone, and how it is shown.
type entryOffItsRevision struct {
	oneTickControl
	whose string
	pod   string
	shown func(pod *corev1.Pod)
}

// entryOff is the control that shows a pod of Instance 0 apart on one tick
// of a walk, with the revision label the pod carries then and what the
// count must say of it.
func entryOff(whose, walk string, tick int, pod, label, how string, shown func(pod *corev1.Pod)) entryOffItsRevision {
	return entryOffItsRevision{
		oneTickControl: oneTickControl{walk: walk, tick: tick, refused: labelSays(tick, pod, label, how)},
		whose:          whose,
		pod:            pod,
		shown:          shown,
	}
}

// atEnv shows a pod's first container with one env value changed.
func atEnv(name, value string) func(pod *corev1.Pod) {
	return func(pod *corev1.Pod) {
		env := pod.Spec.Containers[0].Env
		for i := range env {
			if env[i].Name == name {
				env[i].Value = value
			}
		}
	}
}

// atRequest shows a pod's first container asking for another amount of one
// resource.
func atRequest(name corev1.ResourceName, amount string) func(pod *corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Spec.Containers[0].Resources.Requests[name] = resource.MustParse(amount)
	}
}

// envOffItsRevision are the controls of "every tick" for the env a
// revision sets. The first walk gives the runtime of one Instance a new env
// value, which renders a new revision, and the engine builds the pod again
// at tick 4. The second rebuilds four gangs of a leader and one worker, one
// gang at a time, onto a revision with another env value, and gang 0 runs
// it from tick 4. On one later tick alone the watch is shown the pod, or
// the worker of gang 0, with the old value.
var envOffItsRevision = []entryOffItsRevision{
	entryOff("a single pod", "one-engine-recreate-a-quarter-runtime-edit", 6, "svc-a-engine-0-default-0", "7a347193",
		"has the env RUNTIME_EDIT of container ome-container at v1, where the stored revision has v2", atEnv("RUNTIME_EDIT", "v1")),
	entryOff("the worker of a gang", "in-place-only-four-gangs-env-edit-rebuilds-each-gang-none", 7, "svc-a-engine-0-worker-0", "bf236c7c",
		"has the env LOG_LEVEL of container ome-container at info, where the stored revision has debug", atEnv("LOG_LEVEL", "info")),
}

// requestOffItsRevision are the controls of "every tick" for the resource
// requests a revision sets. In the first walk one Instance of one pod asks
// for 8Gi of memory, the runtime it renders from then asks for 16Gi, and
// the engine builds the pod again at tick 4. The second rebuilds four gangs
// of a leader and one worker, one gang at a time, onto a revision that asks
// for 60m of cpu where the gangs asked for 50m, and gang 0 runs it from
// tick 4. On one later tick alone the watch is shown the pod, or the worker
// of gang 0, at the old request.
var requestOffItsRevision = []entryOffItsRevision{
	entryOff("a single pod", "one-engine-recreate-a-larger-memory-request", 6, "svc-a-engine-0-default-0", "56941785",
		"has the request for memory of container ome-container at 8Gi, where the stored revision has 16Gi", atRequest(corev1.ResourceMemory, "8Gi")),
	entryOff("the worker of a gang", "in-place-only-four-gangs-request-edit-rebuilds-each-gang-none", 7, "svc-a-engine-0-worker-0", "15a767a4",
		"has the request for cpu of container ome-container at 50m, where the stored revision has 60m", atRequest(corev1.ResourceCPU, "50m")),
}

// holdEntries holds the count to each control. The walk must pass as
// recorded. With the one pod shown apart on the one tick, the count must
// refuse that tick by its number, in the words of the stored revision, and
// nothing else.
func holdEntries(t *testing.T, controls []entryOffItsRevision) {
	t.Helper()
	for _, control := range controls {
		t.Run(control.whose, func(t *testing.T) {
			control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
				return labelShown(t, control.walk, shown)
			}, func(view replay.TickView) replay.TickView { return withPodChanged(view, control.pod, control.shown) })
		})
	}
}

// TestAnEnvValueOffItsRevisionOnOneTickIsRefusedAtThatTick holds the count
// to the env values a stored revision sets, on a single pod and on the
// worker of a gang.
func TestAnEnvValueOffItsRevisionOnOneTickIsRefusedAtThatTick(t *testing.T) {
	holdEntries(t, envOffItsRevision)
}

// TestARequestOffItsRevisionOnOneTickIsRefusedAtThatTick holds the count to
// the resource requests a stored revision sets, on a single pod and on the
// worker of a gang.
func TestARequestOffItsRevisionOnOneTickIsRefusedAtThatTick(t *testing.T) {
	holdEntries(t, requestOffItsRevision)
}

func TestRepairOnFirstRevisionRejectsTheNewTemplateAnnotation(t *testing.T) {
	const walk = "eight-engines-repair-during-an-annotation-rollout"
	const key = "perm.test/rev"
	var original *corev1.Pod
	var want podApart
	recorded, changed := newLabelWatch(), newLabelWatch()
	observeWalk(t, walk, func(view replay.TickView) {
		recorded.observe(view)
		switch view.Tick {
		case 1:
			if len(view.Pods[0]) != 1 {
				t.Fatalf("want one starting pod for engine 0, got %d", len(view.Pods[0]))
			}
			original = view.Pods[0][0]
		case 10:
			if original == nil || len(view.Pods[0]) != 1 || len(view.Pods[7]) != 1 {
				t.Fatal("the repair must leave one pod each for engines 0 and 7")
			}
			repair, canary := view.Pods[0][0], view.Pods[7][0]
			label := repair.Labels[query.LabelRevisionHash]
			if repair.UID == "" || repair.UID == original.UID || label == "" || label != original.Labels[query.LabelRevisionHash] {
				t.Fatalf("want a replacement for engine 0 on its first revision, got UID %q and revision %q", repair.UID, label)
			}
			next := canary.Labels[query.LabelRevisionHash]
			if next == label || next != query.RevisionHashFromControllerRevisionName(view.RollTarget) || next == "" {
				t.Fatalf("want engine 7 on the new rollout target %q, got revision %q", view.RollTarget, next)
			}
			image := original.Spec.Containers[0].Image
			if canary.Annotations[key] != "v2" || repair.Spec.Containers[0].Image != image || canary.Spec.Containers[0].Image != image {
				t.Fatalf("want image %q on both engines and %s=v2 on engine 7", image, key)
			}
			want = podApart{tick: view.Tick, index: 0, pod: repair.Name, label: label,
				how: "has the annotation perm.test/rev=v2, where the stored revision has nothing"}
			view = withPodChanged(view, repair.Name, func(p *corev1.Pod) {
				if p.Annotations == nil {
					p.Annotations = make(map[string]string)
				}
				p.Annotations[key] = canary.Annotations[key]
			})
		}
		changed.observe(view)
	})
	if len(recorded.read.refused) > 0 {
		t.Errorf("OME's pods must match their revisions on every tick: %v", recorded.read.refused)
	}
	if want.pod == "" || !slices.Equal(changed.read.refused, []podApart{want}) {
		t.Errorf("want only the version 1 replacement refused: %v\ngot %v", want, changed.read.refused)
	}
}

func TestRepairAnnotationsAfterAMissingRevisionListEntry(t *testing.T) {
	const key = "example.com/release"
	first := podUnder("original", labelOne, replay.DefaultRunner, stagedImageOne)
	repair := podUnder("replacement", labelOne, replay.DefaultRunner, stagedImageOne)
	repair.Annotations = map[string]string{key: "v2"}
	target := map[string]replay.RevisionTemplate{labelGang: {Annotations: map[string]string{key: "v2"}}}
	for _, tc := range []struct {
		name         string
		before, next map[string]replay.RevisionTemplate
		initialPods  []*corev1.Pod
		expected     string
		correct      map[string]string
	}{
		{"only the first pod shows version one", nil, target, []*corev1.Pod{first}, "pod original has nothing", nil},
		{"the target leaves the list", target, map[string]replay.RevisionTemplate{labelOne: {}}, nil, "the stored revision has nothing", nil},
		{"the source leaves the list", map[string]replay.RevisionTemplate{labelOne: {Annotations: map[string]string{key: "v1"}}}, target, nil, "the stored revision has v1", map[string]string{key: "v1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			watch := newLabelWatch()
			watch.observe(replay.TickView{Tick: 1, Revisions: tc.before, Pods: map[int32][]*corev1.Pod{0: tc.initialPods}})
			watch.observe(replay.TickView{Tick: 2, Revisions: tc.next, Pods: map[int32][]*corev1.Pod{0: {repair}}})
			corrected := repair.DeepCopy()
			corrected.Annotations = tc.correct
			watch.observe(replay.TickView{Tick: 3, Revisions: tc.next, Pods: map[int32][]*corev1.Pod{0: {corrected}}})
			want := []podApart{{tick: 2, index: 0, pod: repair.Name, label: labelOne,
				how: "has the annotation " + key + "=v2, where " + tc.expected}}
			if !slices.Equal(watch.read.refused, want) {
				t.Errorf("got %v, want %v", watch.read.refused, want)
			}
		})
	}
}

func TestPodAnnotationPresenceFollowsItsRevision(t *testing.T) {
	const key = "example.com/release"
	revisions := map[string]replay.RevisionTemplate{
		labelOne:  {},
		labelGang: {Annotations: map[string]string{key: ""}},
		labelAsks: {Annotations: map[string]string{key: "v2"}},
	}
	for _, tc := range []struct {
		name, label string
		annotations map[string]string
		want        string
	}{
		{"an admission annotation", labelOne, map[string]string{"example.com/admitted": "yes"}, ""},
		{"an empty value on its revision", labelGang, map[string]string{key: ""}, ""},
		{"a different value on the pod", labelAsks, map[string]string{key: "v1"},
			"has the annotation example.com/release=v1, where the stored revision has v2"},
		{"an empty value on the other revision", labelOne, map[string]string{key: ""},
			"has the annotation example.com/release=the empty value, where the stored revision has nothing"},
		{"a missing empty value", labelGang, nil,
			"has the annotation example.com/release=nothing, where the stored revision has the empty value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := podUnder("engine", tc.label, replay.DefaultRunner, stagedImageOne)
			pod.Annotations = tc.annotations
			watch := newLabelWatch()
			watch.observe(replay.TickView{Tick: 1, Revisions: revisions, Pods: map[int32][]*corev1.Pod{0: {pod}}})
			var want []podApart
			if tc.want != "" {
				want = []podApart{{tick: 1, index: 0, pod: pod.Name, label: tc.label, how: tc.want}}
			}
			if !slices.Equal(watch.read.refused, want) {
				t.Errorf("got %v, want %v", watch.read.refused, want)
			}
		})
	}
}

// The staged pictures below hand the watch ticks built by hand, one
// Instance each, so each rule is read apart from any recording.

// The container, the images and the revision labels of the staged pods.
const (
	stagedContainer = "main"
	stagedImageOne  = "registry.example.com/runtime:v1"
	stagedImageTwo  = "registry.example.com/runtime:v2"
	labelOne        = "1111aaaa"
	labelGang       = "2222bbbb"
	labelUnstored   = "3333cccc"
	labelAsks       = "4444dddd"
)

// podUnder is a pod that stands under a revision label and runner name and
// runs one container at the image, with env given as names and values in
// turn.
func podUnder(name, label, runner, image string, env ...string) *corev1.Pod {
	container := corev1.Container{Name: stagedContainer, Image: image}
	for i := 0; i+1 < len(env); i += 2 {
		container.Env = append(container.Env, corev1.EnvVar{Name: env[i], Value: env[i+1]})
	}
	labels := map[string]string{query.LabelRunner: runner}
	if label != "" {
		labels[query.LabelRevisionHash] = label
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{container}},
	}
}

// withPodLabel is the pod with one more label.
func withPodLabel(pod *corev1.Pod, key, value string) *corev1.Pod {
	pod.Labels[key] = value
	return pod
}

// requestsOf are resource requests, given as names and amounts in turn.
func requestsOf(pairs ...string) corev1.ResourceList {
	list := corev1.ResourceList{}
	for i := 0; i+1 < len(pairs); i += 2 {
		list[corev1.ResourceName(pairs[i])] = resource.MustParse(pairs[i+1])
	}
	return list
}

// asking is a pod under the staged revision that sets env values and
// requests, with its env given as names and values in turn and its
// requests as names and amounts.
func asking(name, runner string, env, requests []string) *corev1.Pod {
	pod := podUnder(name, labelAsks, runner, stagedImageOne, env...)
	if len(requests) > 0 {
		pod.Spec.Containers[0].Resources.Requests = requestsOf(requests...)
	}
	return pod
}

// labelPicture is one rule of the count as a picture: the stored
// revisions, the pods of Instance 0 tick by tick, what the watch must
// refuse, word for word, and how many pods it must read.
type labelPicture struct {
	name      string
	revisions map[string]replay.RevisionTemplate
	ticks     [][]*corev1.Pod
	refused   []string
	held      int
}

// labelSays is the sentence of a refused pod of Instance 0.
func labelSays(tick int, pod, label, how string) string {
	return fmt.Sprintf("tick %d: pod %s of Instance 0 carries the revision label %s and %s", tick, pod, label, how)
}

// storedRevisions are the stored revisions of the staged pictures: one
// with a template label and a template annotation beside the annotation of
// an in-place change, one of a gang whose workers run another image, and
// one whose leader and worker templates set env values and requests.
func storedRevisions() map[string]replay.RevisionTemplate {
	one := map[string]string{stagedContainer: stagedImageOne}
	two := map[string]string{stagedContainer: stagedImageTwo}
	return map[string]replay.RevisionTemplate{
		labelOne: {
			Images:      one,
			Labels:      map[string]string{"team": "a", query.LabelRunner: "another-runner"},
			Annotations: map[string]string{"note": "a", constants.InferenceServiceInPlaceImageTransitionAnnotationKey: "in-flight"},
		},
		labelGang: {Images: one, WorkerImages: two},
		labelAsks: {
			Images: one, WorkerImages: one,
			Env:            map[string]map[string]string{stagedContainer: {"MODE": "a", rendererEnvPrefix + "INDEX": "0"}},
			WorkerEnv:      map[string]map[string]string{stagedContainer: {"MODE": "w"}},
			Requests:       map[string]corev1.ResourceList{stagedContainer: requestsOf("cpu", "1", "memory", "2Gi")},
			WorkerRequests: map[string]corev1.ResourceList{stagedContainer: requestsOf("memory", "1Gi")},
		},
	}
}

// templatePod is a pod that carries the template label and annotation of
// the first stored revision.
func templatePod(name, image string) *corev1.Pod {
	pod := withPodLabel(podUnder(name, labelOne, replay.DefaultRunner, image), "team", "a")
	pod.Annotations = map[string]string{"note": "a"}
	return pod
}

// labelRules are the rules of the count on images, on template metadata
// and on the first pod under a label, one picture each.
func labelRules() []labelPicture {
	stored := storedRevisions()
	good := []*corev1.Pod{templatePod("p0", stagedImageOne)}
	otherImage := []*corev1.Pod{templatePod("p0", stagedImageTwo)}
	otherTeam := withPodLabel(templatePod("p0", stagedImageOne), "team", "b")
	noNote := templatePod("p0", stagedImageOne)
	noNote.Annotations = nil
	atImageTwo := labelSays(1, "p0", labelOne, "runs container main at "+stagedImageTwo+", where the stored revision has "+stagedImageOne)
	env := func(name, value string) *corev1.Pod {
		return podUnder(name, labelUnstored, replay.DefaultRunner, stagedImageOne, "MODE", value)
	}
	perPod := func(name, value string) *corev1.Pod {
		return podUnder(name, labelUnstored, replay.DefaultRunner, stagedImageOne, rendererEnvPrefix+"INDEX", value)
	}
	return []labelPicture{
		{name: "a pod at the image, label and annotation of its stored revision is held", revisions: stored, ticks: [][]*corev1.Pod{good, good}, held: 2},
		{name: "a pod at another image than its stored revision names is refused", revisions: stored, ticks: [][]*corev1.Pod{otherImage}, held: 1, refused: []string{atImageTwo}},
		{
			name: "a pod whose delete is in flight is not read", revisions: stored,
			ticks: [][]*corev1.Pod{{servingDeleteInFlight(templatePod("p0", stagedImageTwo))}},
		},
		{name: "a pod with no revision label is not read", revisions: stored, ticks: [][]*corev1.Pod{{podUnder("p0", "", replay.DefaultRunner, stagedImageTwo)}}},
		{
			name: "a leader and a worker are each read against their own template", revisions: stored, held: 2,
			ticks: [][]*corev1.Pod{{podUnder("l", labelGang, replay.RunnerLeader, stagedImageOne), podUnder("w", labelGang, replay.RunnerWorker, stagedImageTwo)}},
		},
		{
			name: "a worker at the leader's image is refused", revisions: stored, held: 1,
			ticks:   [][]*corev1.Pod{{podUnder("w", labelGang, replay.RunnerWorker, stagedImageOne)}},
			refused: []string{labelSays(1, "w", labelGang, "runs container main at "+stagedImageOne+", where the stored revision has "+stagedImageTwo)},
		},
		{
			name: "a template label at another value is refused, and a label the workload writes is not read", revisions: stored, held: 1,
			ticks:   [][]*corev1.Pod{{otherTeam}},
			refused: []string{labelSays(1, "p0", labelOne, "has the label team=b, where the stored revision has a")},
		},
		{
			name: "a template annotation the pod lacks is refused, and the annotation of an in-place change is not read", revisions: stored, held: 1,
			ticks:   [][]*corev1.Pod{{noNote}},
			refused: []string{labelSays(1, "p0", labelOne, "has the annotation note=nothing, where the stored revision has a")},
		},
		{
			name: "with no stored revision in view, a second pod at another env value is refused", held: 2,
			ticks: [][]*corev1.Pod{{env("p0", "a"), env("p1", "b")}},
			refused: []string{labelSays(1, "p1", labelUnstored,
				"has the env MODE of container main at b, where pod p0, the first seen under that label, has it at a")},
		},
		{
			name: "a pod with an env value the first pod under its label lacks is refused", held: 2,
			ticks: [][]*corev1.Pod{{podUnder("p0", labelUnstored, replay.DefaultRunner, stagedImageOne), env("p1", "b")}},
			refused: []string{labelSays(1, "p1", labelUnstored,
				"has the env MODE of container main at b, which pod p0, the first seen under that label, does not have")},
		},
		{name: "env the renderer writes for each pod is left out", held: 2, ticks: [][]*corev1.Pod{{perPod("p0", "0"), perPod("p1", "1")}}},
		{
			name: "a pod whose env changes under one label is refused against itself", held: 2,
			ticks: [][]*corev1.Pod{{env("p0", "a")}, {env("p0", "b")}},
			refused: []string{labelSays(2, "p0", labelUnstored,
				"has the env MODE of container main at b, where pod p0, the first seen under that label, has it at a")},
		},
		{
			name: "only the tick in the middle is refused, and by its number", revisions: stored, held: 3,
			ticks:   [][]*corev1.Pod{good, otherImage, good},
			refused: []string{strings.Replace(atImageTwo, "tick 1:", "tick 2:", 1)},
		},
	}
}

// templateEntryRules are the rules of the count on the env values and the
// resource requests a stored revision sets, one picture each. Every
// picture has one tick, and a refusal names its first pod.
func templateEntryRules() []labelPicture {
	leaderEnv, leaderAsks := []string{"MODE", "a"}, []string{"cpu", "1", "memory", "2Gi"}
	workerEnv, workerAsks := []string{"MODE", "w"}, []string{"memory", "1Gi"}
	leader := func(env, requests []string) *corev1.Pod { return asking("p0", replay.DefaultRunner, env, requests) }
	picture := func(name, refused string, pods ...*corev1.Pod) labelPicture {
		out := labelPicture{name: name, revisions: storedRevisions(), ticks: [][]*corev1.Pod{pods}, held: len(pods)}
		if refused != "" {
			out.refused = []string{labelSays(1, pods[0].Name, labelAsks, refused)}
		}
		return out
	}
	return []labelPicture{
		picture("a pod with the env values and requests its stored revision sets is held, and what it carries beside them is not read", "",
			leader([]string{"MODE", "a", "EXTRA", "1"}, []string{"cpu", "1", "memory", "2Gi", "ephemeral-storage", "1Gi"})),
		picture("a pod at another env value than its stored revision sets is refused",
			"has the env MODE of container main at b, where the stored revision has a", leader([]string{"MODE", "b"}, leaderAsks)),
		picture("a pod without an env value its stored revision sets is refused",
			"has the env MODE of container main at nothing, where the stored revision has a", leader(nil, leaderAsks)),
		picture("an env value the renderer writes for each pod is not read against the stored revision", "",
			leader([]string{"MODE", "a", rendererEnvPrefix + "INDEX", "7"}, leaderAsks)),
		picture("a pod at another request than its stored revision sets is refused",
			"has the request for memory of container main at 1Gi, where the stored revision has 2Gi", leader(leaderEnv, []string{"cpu", "1", "memory", "1Gi"})),
		picture("a request written another way for the same amount is held", "", leader(leaderEnv, []string{"cpu", "1000m", "memory", "2048Mi"})),
		picture("a pod with no request where its stored revision sets one is refused",
			"has the request for cpu of container main at nothing, where the stored revision has 1", leader(leaderEnv, nil)),
		picture("a leader and a worker are each read against the env values and requests of their own template", "",
			asking("l", replay.RunnerLeader, leaderEnv, leaderAsks), asking("w", replay.RunnerWorker, workerEnv, workerAsks)),
		picture("a worker at the leader's env value is refused",
			"has the env MODE of container main at a, where the stored revision has w", asking("w", replay.RunnerWorker, leaderEnv, workerAsks)),
		picture("a worker at the leader's request is refused",
			"has the request for memory of container main at 2Gi, where the stored revision has 1Gi", asking("w", replay.RunnerWorker, workerEnv, leaderAsks)),
	}
}

// TestPodsUnderTheirLabelOnStagedPictures holds the watch to its rules on
// ticks built by hand. A picture that names a refusal is a control: the
// watch must refuse it, in those words and at that tick.
func TestPodsUnderTheirLabelOnStagedPictures(t *testing.T) {
	for _, picture := range slices.Concat(labelRules(), templateEntryRules()) {
		t.Run(picture.name, func(t *testing.T) {
			watch := newLabelWatch()
			for i, pods := range picture.ticks {
				watch.observe(replay.TickView{Tick: i + 1, Pods: map[int32][]*corev1.Pod{0: pods}, Revisions: picture.revisions})
			}
			if says := watch.read.says(); !slices.Equal(says, picture.refused) {
				t.Errorf("the watch must say exactly\n%s\nand it says:\n%s", strings.Join(picture.refused, "\n"), strings.Join(says, "\n"))
			}
			if watch.read.held != picture.held {
				t.Errorf("the watch reads %d pod(s), and the picture has %d", watch.read.held, picture.held)
			}
		})
	}
}
