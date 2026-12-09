package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const imageRestartScenario = `scenario: one-prefill-restarts
arrows: [T-ready-inplace]
initial:
  spec: {replicas: 1, image: example.com/runner:v1, strategy: InPlaceIfPossible, maxUnavailable: "1", maxSurge: "0"}
  rows:
    - {index: 0, phase: Ready, runningRevision: current}
  pods:
    - {index: 0, ready: true, serving: true, node: node-a, routed: true}
timeline:
  - tick: 1
    events:
      - spec.revision: {image: example.com/runner:v2}
  - tick: 2
  - tick: 3
    events:
      - endpoint.rotationOut[source]: {pod: {index: 0}}
  - tick: 4
  - tick: 5
    events:
      - clock.advance: 3s
      - pod.imageRestarted: {pod: {index: 0}}
`

func TestImageRestartPreservesThePodAndItsOtherContainer(t *testing.T) {
	s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	pod, d, err := readPodBeforeEvent(ctx, s, 5, 1, Options{})
	require.NoError(t, err)
	require.NoError(t, d.patchPod(ctx, pod.Name, func(p *corev1.Pod) {
		sidecar := corev1.Container{Name: "metrics", Image: "example.com/metrics:v1"}
		p.Spec.Containers = append([]corev1.Container{sidecar}, p.Spec.Containers...)
		status := corev1.ContainerStatus{Name: sidecar.Name, Image: sidecar.Image, Ready: true}
		p.Status.ContainerStatuses = append([]corev1.ContainerStatus{status}, p.Status.ContainerStatuses...)
	}))
	before, err := d.getPod(ctx, pod.Name)
	require.NoError(t, err)
	ev := s.Timeline[4].Events[1]
	ev.Args.UID = string(before.UID)
	require.NoError(t, d.apply(ctx, ev))
	after, err := d.getPod(ctx, pod.Name)
	require.NoError(t, err)
	require.Equal(t, before.UID, after.UID)
	require.Equal(t, before.Spec, after.Spec)
	require.Equal(t, before.Annotations, after.Annotations)
	require.Equal(t, before.Labels, after.Labels)
	require.Equal(t, before.Status.ContainerStatuses[0], after.Status.ContainerStatuses[0])
	require.Equal(t, findCondition(before, query.ServingConditionType), findCondition(after, query.ServingConditionType))
	old, cs := before.Status.ContainerStatuses[1], after.Status.ContainerStatuses[1]
	require.Equal(t, before.Spec.Containers[1].Image, cs.Image)
	require.Equal(t, old.RestartCount+1, cs.RestartCount)
	require.False(t, cs.Ready)
	require.Equal(t, old.State.Running.StartedAt, cs.LastTerminationState.Terminated.StartedAt)
	require.Equal(t, cs.State.Running.StartedAt, cs.LastTerminationState.Terminated.FinishedAt)
	require.True(t, cs.State.Running.StartedAt.Time.Equal(d.clock.Now()))
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		cond := findCondition(after, kind)
		require.Equal(t, corev1.ConditionFalse, cond.Status)
		require.Equal(t, containersNotReadyReason, cond.Reason)
		require.Equal(t, "containers with unready status: ["+cs.Name+"]", cond.Message)
		require.True(t, cond.LastTransitionTime.Time.Equal(d.clock.Now()))
	}
	require.ErrorContains(t, d.apply(ctx, ev), "patch the image")
}

func TestImageRestartReadinessWaitsForTheServingGate(t *testing.T) {
	s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	before, d, err := readPodBeforeEvent(ctx, s, 5, 1, Options{})
	require.NoError(t, err)
	ev := s.Timeline[4].Events[1]
	require.NoError(t, d.apply(ctx, ev))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ev.Args}))
	pod, err := d.getPod(ctx, before.Name)
	require.NoError(t, err)
	require.Equal(t, corev1.ConditionFalse, findCondition(pod, query.ServingConditionType).Status)
	require.Equal(t, corev1.ConditionTrue, findCondition(pod, corev1.ContainersReady).Status)
	ready := findCondition(pod, corev1.PodReady)
	require.Equal(t, corev1.ConditionFalse, ready.Status)
	require.Equal(t, "ReadinessGatesNotReady", ready.Reason)
	require.NoError(t, d.runTick(ctx, Tick{Tick: 6}))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ev.Args}))
	pod, err = d.getPod(ctx, before.Name)
	require.NoError(t, err)
	require.Equal(t, corev1.ConditionTrue, findCondition(pod, corev1.PodReady).Status)
	require.Empty(t, findCondition(pod, corev1.PodReady).Reason)
}

func TestImageRestartRequiresThePatchOnTheSameLivePod(t *testing.T) {
	for _, tc := range []struct {
		name, extra, want string
	}{
		{"before the patch", "", "patch the image"},
		{"wrong uid", "", "has UID"},
		{"replacement", "pod.uidRotated", "patch the image"},
		{"another image write", "pod.image", "patch the image"},
		{"terminating", "pod.terminating", "live, bound"},
		{"runner waiting", "pod.waiting", "running container"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
			require.NoError(t, err)
			ctx := t.Context()
			d, err := newDriver(ctx, s, Options{})
			require.NoError(t, err)
			ev := s.Timeline[4].Events[1]
			last := 4
			if tc.name == "before the patch" {
				last = 3
			}
			for _, tick := range s.Timeline[:last] {
				require.NoError(t, d.runTick(ctx, tick))
			}
			if tc.extra != "" {
				change := TimelineEvent{ID: tc.extra, Args: ev.Args}
				if tc.extra == "pod.image" {
					change.Args.Image = "example.com/runner:v3"
				}
				if tc.extra == "pod.waiting" {
					change.Variant = "ImagePullBackOff"
					change.Args.Reason = "Error"
				}
				require.NoError(t, d.apply(ctx, change))
				if tc.extra == "pod.uidRotated" {
					require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.scheduled", Args: ev.Args}))
					require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ev.Args}))
				}
			}
			if tc.name == "wrong uid" {
				ev.Args.UID = "another-pod"
			}
			name := d.podName(*ev.Args.Pod)
			before, err := d.getPod(ctx, name)
			require.NoError(t, err)
			require.ErrorContains(t, d.apply(ctx, ev), tc.want)
			after, err := d.getPod(ctx, name)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestParseImageRestart(t *testing.T) {
	const event = "pod.imageRestarted: {pod: {index: 0}}"
	for _, tc := range []struct{ event, want string }{
		{event, ""},
		{"pod.imageRestarted: {}", "needs a pod reference"},
		{"pod.imageRestarted[source]: {pod: {index: 0}}", "takes no variant"},
		{"pod.imageRestarted: {pod: {index: -1}}", "nonnegative"},
		{"pod.imageRestarted: {pod: {index: 0}, image: ' app'}", "whitespace"},
	} {
		_, err := Parse([]byte(strings.Replace(imageRestartScenario, event, tc.event, 1)), Vocabulary{Events: map[string][]string{
			"spec.revision": {}, "endpoint.rotationOut": {"source"},
		}})
		if tc.want == "" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, tc.want)
		}
	}
}

func TestImageRestartUsesTheRunnerAgeWithASidecar(t *testing.T) {
	s, err := Parse([]byte(imageRestartScenario), Vocabulary{})
	require.NoError(t, err)
	ctx := t.Context()
	before, d, err := readPodBeforeEvent(ctx, s, 5, 1, Options{})
	require.NoError(t, err)
	sidecar := before.Status.ContainerStatuses[0]
	sidecar.Name, sidecar.Image = "metrics", "example.com/metrics:v1"
	require.NoError(t, d.patchPod(ctx, before.Name, func(p *corev1.Pod) {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: sidecar.Name, Image: sidecar.Image})
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, sidecar)
	}))
	restart := s.Timeline[4].Events[1]
	require.NoError(t, d.apply(ctx, restart))
	require.NoError(t, d.apply(ctx, TimelineEvent{ID: ClockAdvance, Args: EventArgs{Duration: "15s"}}))
	probe := TimelineEvent{ID: "pod.containersReady", Args: restart.Args}
	probe.Args.RunningFor = "18s"
	require.Error(t, d.apply(ctx, probe))
	probe.Args.RunningFor = "15s"
	require.NoError(t, d.apply(ctx, probe))
	after, err := d.getPod(ctx, before.Name)
	require.NoError(t, err)
	require.Equal(t, sidecar, after.Status.ContainerStatuses[1])
}

const (
	runnerImageOne   = "example.com/runner:v1"
	runnerImageTwo   = "example.com/runner:v2"
	runnerImageThree = "example.com/runner:v3"
	metricsImageOne  = "example.com/metrics:v1"
	metricsImageTwo  = "example.com/metrics:v2"
)

type imagePatchMap = map[k8stypes.UID]string

func namedContainer(name, image string) corev1.Container {
	return corev1.Container{Name: name, Image: image}
}

// podWithTransition builds a pod whose transition annotation is present,
// with the given value even when that value is empty.
func podWithTransition(uid, transition string, containers ...corev1.Container) *corev1.Pod {
	pod := podWithoutTransition(uid, containers...)
	key := constants.InferenceServiceInPlaceImageTransitionAnnotationKey
	pod.Annotations = map[string]string{key: transition}
	return pod
}

func podWithoutTransition(uid string, containers ...corev1.Container) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: k8stypes.UID(uid)},
		Spec:       corev1.PodSpec{Containers: containers},
	}
}

type rememberImagePatchCase struct {
	name            string
	patches         imagePatchMap
	specContainer   string
	noContainerName bool
	before, after   *corev1.Pod
	want            imagePatchMap
}

// TestRememberImagePatch holds every rule for remembering an image the
// engine patched into a pod. The whole map is compared, so an absent
// entry and an entry holding an empty image stay different results.
func TestRememberImagePatch(t *testing.T) {
	cases := rememberImagePatchNewEntryCases()
	cases = append(cases, rememberImagePatchTransitionCases()...)
	cases = append(cases, rememberImagePatchKeptEntryCases()...)
	cases = append(cases, rememberImagePatchContainerCases()...)
	cases = append(cases, rememberImagePatchIdentityCases()...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := DefaultOptions()
			if tc.noContainerName {
				opts.ContainerName = ""
			}
			d := &driver{
				opts:         opts,
				spec:         SpecState{ContainerName: tc.specContainer},
				imagePatches: maps.Clone(tc.patches),
			}
			before, after := tc.before.DeepCopy(), tc.after.DeepCopy()
			d.rememberImagePatch(tc.before, tc.after)
			require.Equal(t, tc.want, d.imagePatches)
			require.Equal(t, before, tc.before, "the pod before the write is not changed")
			require.Equal(t, after, tc.after, "the pod after the write is not changed")
		})
	}
}

func mainContainerWithImage(image string) corev1.Container {
	return namedContainer("main", image)
}

func rememberImagePatchNewEntryCases() []rememberImagePatchCase {
	pod := podWithTransition
	return []rememberImagePatchCase{
		{
			name:   "no map records nothing",
			before: pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
		},
		{
			name:    "a changed runner image under a transition is remembered",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "an unchanged runner image creates no entry",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{},
		},
		{
			name:    "a runner image changed to empty creates no entry",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage("")),
			want:    imagePatchMap{},
		},
		{
			name:    "a missing runner after the write creates no entry",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", namedContainer("metrics", metricsImageTwo)),
			want:    imagePatchMap{},
		},
		{
			name:    "a runner missing before the write reads as an empty image",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", namedContainer("metrics", metricsImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "no containers at all creates no entry",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a"),
			after:   pod("pod-uid", "a"),
			want:    imagePatchMap{},
		},
	}
}

func rememberImagePatchTransitionCases() []rememberImagePatchCase {
	pod := podWithTransition
	return []rememberImagePatchCase{
		{
			name:    "an empty transition after the write records nothing",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{},
		},
		{
			name:    "no annotations after the write records nothing",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   podWithoutTransition("pod-uid", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{},
		},
		{
			name:    "a changed transition alone creates no empty entry",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{},
		},
		{
			name:    "a changed transition with a changed image remembers the image",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "an empty entry takes a changed image",
			patches: imagePatchMap{"pod-uid": ""},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "an empty entry stays present when the transition changes",
			patches: imagePatchMap{"pod-uid": ""},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": ""},
		},
	}
}

func rememberImagePatchKeptEntryCases() []rememberImagePatchCase {
	pod := podWithTransition
	kept := imagePatchMap{"pod-uid": runnerImageTwo}
	return []rememberImagePatchCase{
		{
			name:    "a remembered image stays when nothing changes",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "a remembered image stays when the pod already holds another",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageThree)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "a later changed image replaces the remembered one",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": runnerImageThree},
		},
		{
			name:    "a changed transition empties a remembered image",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": ""},
		},
		{
			name:    "a changed transition and image remember the new image",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": runnerImageThree},
		},
		{
			name:    "a transition removed by emptying it empties the entry",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": ""},
		},
		{
			name:    "a transition removed with the annotations empties the entry",
			patches: kept,
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   podWithoutTransition("pod-uid", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": ""},
		},
		{
			name:    "an empty transition on both sides keeps the remembered image",
			patches: kept,
			before:  pod("pod-uid", "", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "an absent and an empty transition read as the same value",
			patches: kept,
			before:  podWithoutTransition("pod-uid", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "", mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "a transition appearing empties a remembered image",
			patches: kept,
			before:  pod("pod-uid", "", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": ""},
		},
	}
}

func rememberImagePatchContainerCases() []rememberImagePatchCase {
	metrics := func(image string) corev1.Container { return namedContainer("metrics", image) }
	pod := podWithTransition
	return []rememberImagePatchCase{
		{
			name:    "only a sidecar image changing creates no entry",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), metrics(metricsImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), metrics(metricsImageTwo)),
			want:    imagePatchMap{},
		},
		{
			name:    "the runner is found behind a sidecar",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", metrics(metricsImageOne), mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", metrics(metricsImageTwo), mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "the first container with the runner name gives the image",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageOne), mainContainerWithImage(runnerImageThree)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "a second container with the runner name is not read",
			patches: imagePatchMap{},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), mainContainerWithImage(runnerImageThree)),
			want:    imagePatchMap{},
		},
		{
			name:          "the scenario container name wins over the option",
			patches:       imagePatchMap{},
			specContainer: "worker",
			before:        pod("pod-uid", "a", mainContainerWithImage(runnerImageOne), namedContainer("worker", metricsImageOne)),
			after:         pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), namedContainer("worker", metricsImageTwo)),
			want:          imagePatchMap{"pod-uid": metricsImageTwo},
		},
		{
			name:            "an empty container name matches an unnamed container",
			patches:         imagePatchMap{},
			noContainerName: true,
			before:          pod("pod-uid", "a", mainContainerWithImage(runnerImageOne), namedContainer("", metricsImageOne)),
			after:           pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo), namedContainer("", metricsImageTwo)),
			want:            imagePatchMap{"pod-uid": metricsImageTwo},
		},
		{
			name:    "an image changed to empty keeps a remembered image",
			patches: imagePatchMap{"pod-uid": runnerImageTwo},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "a", mainContainerWithImage("")),
			want:    imagePatchMap{"pod-uid": runnerImageTwo},
		},
		{
			name:    "a changed transition empties the entry when the image empties",
			patches: imagePatchMap{"pod-uid": runnerImageTwo},
			before:  pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage("")),
			want:    imagePatchMap{"pod-uid": ""},
		},
	}
}

func rememberImagePatchIdentityCases() []rememberImagePatchCase {
	pod := podWithTransition
	return []rememberImagePatchCase{
		{
			name:    "the entry is keyed by the pod after the write",
			patches: imagePatchMap{"other-uid": runnerImageThree},
			before:  pod("before-uid", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("pod-uid", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"other-uid": runnerImageThree, "pod-uid": runnerImageTwo},
		},
		{
			name:    "emptying touches only the entry of the pod after the write",
			patches: imagePatchMap{"before-uid": runnerImageTwo, "pod-uid": runnerImageTwo},
			before:  pod("before-uid", "a", mainContainerWithImage(runnerImageTwo)),
			after:   pod("pod-uid", "b", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"before-uid": runnerImageTwo, "pod-uid": ""},
		},
		{
			name:    "an empty pod identity is a map key like any other",
			patches: imagePatchMap{},
			before:  pod("", "a", mainContainerWithImage(runnerImageOne)),
			after:   pod("", "a", mainContainerWithImage(runnerImageTwo)),
			want:    imagePatchMap{"": runnerImageTwo},
		},
	}
}

var (
	imageRestartEarlier = time.Unix(0, 0).UTC()
	imageRestartStarted = imageRestartEarlier.Add(4 * time.Minute)
	imageRestartNow     = imageRestartStarted.Add(5 * time.Minute)
)

const (
	imageRestartPodName    = "svc-a-engine-0-default-0"
	imageRestartGetCall    = "get ns-a/" + imageRestartPodName + " same-context=true quiet=false"
	imageRestartUpdateCall = "status-update ns-a/" + imageRestartPodName + " uid=pod-uid same-context=true quiet=true"
)

// imageRestartBasePod is a live, bound, running pod whose runner image
// was patched to the second image while the first still runs.
func imageRestartBasePod() *corev1.Pod {
	pod := podWithTransition("pod-uid", "transition-a", namedContainer("main", runnerImageTwo))
	pod.Namespace, pod.Name = "ns-a", imageRestartPodName
	pod.Labels = map[string]string{"example.com/team": "team-a"}
	pod.Spec.NodeName = "node-a"
	started := metav1.NewTime(imageRestartEarlier)
	pod.Status = corev1.PodStatus{
		Phase:             corev1.PodRunning,
		HostIP:            "192.0.2.1",
		PodIP:             "192.0.2.2",
		StartTime:         &started,
		Conditions:        imageRestartReadyConditions(),
		ContainerStatuses: []corev1.ContainerStatus{runningMainStatus()},
	}
	return pod
}

func runningMainStatus() corev1.ContainerStatus {
	started := true
	return corev1.ContainerStatus{
		Name: "main",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
			StartedAt: metav1.NewTime(imageRestartStarted),
		}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode:    7,
			Signal:      9,
			Reason:      "Error",
			Message:     "the earlier run failed",
			StartedAt:   metav1.NewTime(imageRestartEarlier),
			FinishedAt:  metav1.NewTime(imageRestartStarted),
			ContainerID: "earlier-container",
		}},
		Ready:        true,
		RestartCount: 2,
		Image:        runnerImageOne,
		ImageID:      "runner-image-id",
		ContainerID:  "runner-container",
		Started:      &started,
		VolumeMounts: []corev1.VolumeMountStatus{{Name: "data", MountPath: "/data"}},
	}
}

// restartedMainStatus is the runner status after a restart reporting
// image: the old run becomes the last termination, with none of the
// earlier termination's fields kept.
func restartedMainStatus(image string) corev1.ContainerStatus {
	status := runningMainStatus()
	status.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{
		StartedAt: metav1.NewTime(imageRestartNow),
	}}
	status.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		StartedAt:  metav1.NewTime(imageRestartStarted),
		FinishedAt: metav1.NewTime(imageRestartNow),
	}}
	status.Ready, status.RestartCount, status.Image = false, 3, image
	return status
}

func runningStatus(name, image string, ready bool, restarts int32) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name: name,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
			StartedAt: metav1.NewTime(imageRestartStarted),
		}},
		Ready:        ready,
		RestartCount: restarts,
		Image:        image,
	}
}

func restartedStatus(name, image string, restarts int32) corev1.ContainerStatus {
	status := runningStatus(name, image, false, restarts)
	status.State.Running.StartedAt = metav1.NewTime(imageRestartNow)
	status.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		StartedAt:  metav1.NewTime(imageRestartStarted),
		FinishedAt: metav1.NewTime(imageRestartNow),
	}}
	return status
}

func waitingStatus(name, image string) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:  name,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
		Image: image,
	}
}

func podCondition(kind corev1.PodConditionType, status corev1.ConditionStatus, reason, message string, at time.Time) corev1.PodCondition {
	return corev1.PodCondition{
		Type:               kind,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.NewTime(at),
	}
}

func imageRestartReadyConditions() []corev1.PodCondition {
	return []corev1.PodCondition{
		podCondition(corev1.PodInitialized, corev1.ConditionTrue, "", "", imageRestartEarlier),
		podCondition(corev1.ContainersReady, corev1.ConditionTrue, "", "", imageRestartEarlier),
		podCondition(corev1.PodReady, corev1.ConditionTrue, "", "", imageRestartEarlier),
	}
}

// imageRestartNotReadyConditions keeps the order of the ready
// conditions. Only the two readiness conditions move.
func imageRestartNotReadyConditions(unready string) []corev1.PodCondition {
	message := "containers with unready status: [" + unready + "]"
	return []corev1.PodCondition{
		podCondition(corev1.PodInitialized, corev1.ConditionTrue, "", "", imageRestartEarlier),
		podCondition(corev1.ContainersReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartNow),
		podCondition(corev1.PodReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartNow),
	}
}

type applyImageRestartedCase struct {
	name            string
	event           TimelineEvent
	mutate          func(*corev1.Pod)
	noPod           bool
	patches         imagePatchMap
	nilPatches      bool
	specContainer   string
	noContainerName bool
	getErr          error
	updateErr       error
	wantDetail      string
	wantErr         string
	wantCalls       []string
	wantPatches     imagePatchMap
	wantStatuses    []corev1.ContainerStatus
	wantConditions  []corev1.PodCondition
}

type imageRestartCallLog struct {
	calls           []string
	sent            *corev1.Pod
	patchesAtUpdate imagePatchMap
}

// TestApplyImageRestarted holds every rule for staging a container
// restart after an image patch. Each row compares the detail and the
// error word for word, every request in order, the whole remembered
// map, the pod sent to the status update and the pod left stored.
func TestApplyImageRestarted(t *testing.T) {
	cases := applyImageRestartedReadCases()
	cases = append(cases, applyImageRestartedPatchMapCases()...)
	cases = append(cases, applyImageRestartedPatchPodCases()...)
	cases = append(cases, applyImageRestartedPodCases()...)
	cases = append(cases, applyImageRestartedContainerCases()...)
	cases = append(cases, applyImageRestartedContainerNameCases()...)
	cases = append(cases, applyImageRestartedSuccessCases()...)
	cases = append(cases, applyImageRestartedSuccessStatusCases()...)
	cases = append(cases, applyImageRestartedSuccessConditionCases()...)
	cases = append(cases, applyImageRestartedSuccessNameCases()...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runApplyImageRestartedCase(t, tc)
		})
	}
}

func runApplyImageRestartedCase(t *testing.T, tc applyImageRestartedCase) {
	t.Helper()
	pod := imageRestartBasePod()
	if tc.mutate != nil {
		tc.mutate(pod)
	}
	// A terminating object stays stored only while a finalizer holds it.
	if pod.DeletionTimestamp != nil && len(pod.Finalizers) == 0 {
		pod.Finalizers = []string{"example.com/hold"}
	}
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	builder := fake.NewClientBuilder().WithScheme(scheme)
	if !tc.noPod {
		builder = builder.WithObjects(pod)
	}
	backend := builder.Build()
	var before *corev1.Pod
	if !tc.noPod {
		before = &corev1.Pod{}
		require.NoError(t, backend.Get(t.Context(), client.ObjectKeyFromObject(pod), before))
	}
	patches := tc.patches
	if patches == nil && !tc.nilPatches {
		patches = imagePatchMap{"pod-uid": runnerImageTwo}
	}
	initialPatches := maps.Clone(patches)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	log := &imageRestartCallLog{}
	d := imageRestartTestDriver(tc, backend, ctx, patches, log)
	event := tc.event
	if event.ID == "" {
		event = TimelineEvent{ID: imageRestarted, Args: EventArgs{Pod: &PodRef{Index: 0}}}
	}
	detail, err := applyImageRestarted(ctx, d, event)
	require.Equal(t, tc.wantDetail, detail)
	if tc.wantErr == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, tc.wantErr)
	}
	if tc.getErr != nil {
		require.ErrorIs(t, err, tc.getErr)
	}
	if tc.updateErr != nil {
		require.Same(t, tc.updateErr, err)
	}
	require.Equal(t, tc.wantCalls, log.calls)
	require.Equal(t, tc.wantPatches, d.imagePatches)
	require.False(t, d.quiet, "the driver is not left staging")
	require.True(t, d.clock.Now().Equal(imageRestartNow), "the clock does not move")
	checkImageRestartSentAndStored(t, tc, backend, pod, before, initialPatches, log)
}

func checkImageRestartSentAndStored(
	t *testing.T,
	tc applyImageRestartedCase,
	backend client.Client,
	pod, before *corev1.Pod,
	initialPatches imagePatchMap,
	log *imageRestartCallLog,
) {
	t.Helper()
	if tc.wantStatuses == nil {
		require.Nil(t, log.sent, "no status update is sent")
	} else {
		require.NotNil(t, log.sent, "a status update is sent")
		want := &corev1.Pod{Status: corev1.PodStatus{
			ContainerStatuses: tc.wantStatuses, Conditions: tc.wantConditions,
		}}
		want, sent := inUTC(want.DeepCopy()), inUTC(log.sent.DeepCopy())
		require.Equal(t, want.Status.ContainerStatuses, sent.Status.ContainerStatuses)
		require.Equal(t, want.Status.Conditions, sent.Status.Conditions)
		require.Equal(t, initialPatches, log.patchesAtUpdate,
			"the remembered image is still held while the update runs")
		wantRest, gotRest := inUTC(before.DeepCopy()), inUTC(log.sent.DeepCopy())
		wantRest.Status.ContainerStatuses, wantRest.Status.Conditions = nil, nil
		gotRest.Status.ContainerStatuses, gotRest.Status.Conditions = nil, nil
		require.Equal(t, wantRest, gotRest, "only the statuses and conditions are sent changed")
	}
	stored := &corev1.Pod{}
	err := backend.Get(t.Context(), client.ObjectKeyFromObject(pod), stored)
	if tc.noPod {
		require.ErrorContains(t, err, "not found")
		return
	}
	require.NoError(t, err)
	if log.sent != nil && tc.updateErr == nil {
		sent := inUTC(log.sent.DeepCopy())
		stored.ResourceVersion, sent.ResourceVersion = "", ""
		require.Equal(t, sent, inUTC(stored), "the sent pod is the stored pod")
		return
	}
	require.Equal(t, inUTC(before.DeepCopy()), inUTC(stored), "the stored pod is unchanged")
}

// inUTC rewrites every time of a pod in UTC. A stored pod's times come
// back with a location of their own, and the comparison is about the
// instant each time names.
func inUTC(pod *corev1.Pod) *corev1.Pod {
	pod.CreationTimestamp = metav1.NewTime(pod.CreationTimestamp.Time.UTC())
	if pod.DeletionTimestamp != nil {
		at := metav1.NewTime(pod.DeletionTimestamp.Time.UTC())
		pod.DeletionTimestamp = &at
	}
	if pod.Status.StartTime != nil {
		at := metav1.NewTime(pod.Status.StartTime.Time.UTC())
		pod.Status.StartTime = &at
	}
	for i := range pod.Status.Conditions {
		cond := &pod.Status.Conditions[i]
		cond.LastProbeTime = metav1.NewTime(cond.LastProbeTime.Time.UTC())
		cond.LastTransitionTime = metav1.NewTime(cond.LastTransitionTime.Time.UTC())
	}
	for i := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[i]
		stateInUTC(&status.State)
		stateInUTC(&status.LastTerminationState)
	}
	return pod
}

func stateInUTC(state *corev1.ContainerState) {
	if state.Running != nil {
		state.Running.StartedAt = metav1.NewTime(state.Running.StartedAt.Time.UTC())
	}
	if state.Terminated != nil {
		state.Terminated.StartedAt = metav1.NewTime(state.Terminated.StartedAt.Time.UTC())
		state.Terminated.FinishedAt = metav1.NewTime(state.Terminated.FinishedAt.Time.UTC())
	}
}

// imageRestartTestDriver records every request the function makes, in
// order, with the context it carried and whether the driver was
// staging its own write at the time.
func imageRestartTestDriver(
	testCase applyImageRestartedCase,
	backend client.WithWatch,
	requestContext context.Context,
	patches imagePatchMap,
	log *imageRestartCallLog,
) *driver {
	options := DefaultOptions()
	if testCase.noContainerName {
		options.ContainerName = ""
	}
	d := &driver{
		opts:         options,
		clock:        clocktesting.NewFakeClock(imageRestartNow),
		spec:         SpecState{ContainerName: testCase.specContainer},
		imagePatches: maps.Clone(patches),
	}
	unexpected := func(kind string, got context.Context, object client.Object) error {
		log.calls = append(log.calls, fmt.Sprintf("%s %s/%s same-context=%t quiet=%t",
			kind, object.GetNamespace(), object.GetName(), got == requestContext, d.quiet))
		return errors.New("unexpected " + kind)
	}
	d.cli = interceptor.NewClient(backend, interceptor.Funcs{
		Get: func(got context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			log.calls = append(log.calls, fmt.Sprintf("get %s/%s same-context=%t quiet=%t",
				key.Namespace, key.Name, got == requestContext, d.quiet))
			if testCase.getErr != nil {
				return testCase.getErr
			}
			return c.Get(got, key, object, options...)
		},
		SubResourceUpdate: func(got context.Context, c client.Client, subresource string, object client.Object, options ...client.SubResourceUpdateOption) error {
			log.calls = append(log.calls, fmt.Sprintf("%s-update %s/%s uid=%s same-context=%t quiet=%t",
				subresource, object.GetNamespace(), object.GetName(), object.GetUID(), got == requestContext, d.quiet))
			log.sent = object.(*corev1.Pod).DeepCopy()
			log.patchesAtUpdate = maps.Clone(d.imagePatches)
			if testCase.updateErr != nil {
				return testCase.updateErr
			}
			return c.SubResource(subresource).Update(got, object, options...)
		},
		Create: func(got context.Context, _ client.WithWatch, object client.Object, _ ...client.CreateOption) error {
			return unexpected("create", got, object)
		},
		Update: func(got context.Context, _ client.WithWatch, object client.Object, _ ...client.UpdateOption) error {
			return unexpected("update", got, object)
		},
		Patch: func(got context.Context, _ client.WithWatch, object client.Object, _ client.Patch, _ ...client.PatchOption) error {
			return unexpected("patch", got, object)
		},
		Delete: func(got context.Context, _ client.WithWatch, object client.Object, _ ...client.DeleteOption) error {
			return unexpected("delete", got, object)
		},
		List: func(got context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
			log.calls = append(log.calls, fmt.Sprintf("list same-context=%t quiet=%t", got == requestContext, d.quiet))
			return errors.New("unexpected list")
		},
	})
	return d
}

func applyImageRestartedReadCases() []applyImageRestartedCase {
	getOnly := []string{imageRestartGetCall}
	kept := imagePatchMap{"pod-uid": runnerImageTwo}
	return []applyImageRestartedCase{
		{
			name:        "an event with no pod reference reads nothing",
			event:       TimelineEvent{ID: imageRestarted},
			wantErr:     "replay: event pod.imageRestarted needs a pod reference",
			wantPatches: kept,
		},
		{
			name:        "a variant is named when the pod reference is missing",
			event:       TimelineEvent{ID: imageRestarted, Variant: "source"},
			wantErr:     "replay: event pod.imageRestarted[source] needs a pod reference",
			wantPatches: kept,
		},
		{
			name:        "a pod that is not stored fails the read",
			noPod:       true,
			wantErr:     `replay: get pod svc-a-engine-0-default-0: pods "svc-a-engine-0-default-0" not found`,
			wantCalls:   getOnly,
			wantPatches: kept,
		},
		{
			name:        "a failed read is reported with the pod name",
			getErr:      errors.New("read failed"),
			wantErr:     "replay: get pod svc-a-engine-0-default-0: read failed",
			wantCalls:   getOnly,
			wantPatches: kept,
		},
		{
			name:    "the reference names the pod that is read",
			event:   TimelineEvent{ID: imageRestarted, Args: EventArgs{Pod: &PodRef{Index: 2, Runner: "worker", Ordinal: 3}}},
			wantErr: `replay: get pod svc-a-engine-2-worker-3: pods "svc-a-engine-2-worker-3" not found`,
			wantCalls: []string{
				"get ns-a/svc-a-engine-2-worker-3 same-context=true quiet=false",
			},
			wantPatches: kept,
		},
		{
			name:    "a negative reference is read as written",
			event:   TimelineEvent{ID: imageRestarted, Args: EventArgs{Pod: &PodRef{Index: -1, Ordinal: -2}}},
			wantErr: `replay: get pod svc-a-engine--1-default--2: pods "svc-a-engine--1-default--2" not found`,
			wantCalls: []string{
				"get ns-a/svc-a-engine--1-default--2 same-context=true quiet=false",
			},
			wantPatches: kept,
		},
		{
			name: "a wrong identity is reported before every other check",
			event: TimelineEvent{ID: imageRestarted, Args: EventArgs{
				Pod: &PodRef{Index: 0}, UID: "other-uid",
			}},
			mutate: func(pod *corev1.Pod) {
				at := metav1.NewTime(imageRestartNow)
				pod.DeletionTimestamp = &at
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{waitingStatus("main", runnerImageOne)}
			},
			patches:     imagePatchMap{},
			wantErr:     "replay: svc-a-engine-0-default-0 has UID pod-uid, expected other-uid",
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{},
		},
		{
			name: "an empty stored identity does not match a named one",
			event: TimelineEvent{ID: imageRestarted, Args: EventArgs{
				Pod: &PodRef{Index: 0}, UID: "expected-uid",
			}},
			mutate:      func(pod *corev1.Pod) { pod.UID = "" },
			patches:     imagePatchMap{"": runnerImageTwo},
			wantErr:     "replay: svc-a-engine-0-default-0 has UID , expected expected-uid",
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{"": runnerImageTwo},
		},
	}
}

func applyImageRestartedPatchMapCases() []applyImageRestartedCase {
	getOnly := []string{imageRestartGetCall}
	wantErr := "replay: pod.imageRestarted needs the replica to patch the image on pod svc-a-engine-0-default-0 first"
	return []applyImageRestartedCase{
		{
			name:       "no remembered map needs the patch first",
			nilPatches: true,
			wantErr:    wantErr,
			wantCalls:  getOnly,
		},
		{
			name:        "an entry for another pod needs the patch first",
			patches:     imagePatchMap{"other-uid": runnerImageTwo},
			wantErr:     wantErr,
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{"other-uid": runnerImageTwo},
		},
		{
			name:        "an empty entry needs the patch first",
			patches:     imagePatchMap{"pod-uid": ""},
			wantErr:     wantErr,
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{"pod-uid": ""},
		},
		{
			name:        "a remembered image the pod does not hold needs the patch first",
			patches:     imagePatchMap{"pod-uid": runnerImageThree},
			wantErr:     wantErr,
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{"pod-uid": runnerImageThree},
		},
		{
			name: "the patch check comes before the pod and container checks",
			event: TimelineEvent{ID: "example.event", Variant: "source", Args: EventArgs{
				Pod: &PodRef{Index: 0},
			}},
			mutate: func(pod *corev1.Pod) {
				at := metav1.NewTime(imageRestartNow)
				pod.DeletionTimestamp, pod.Spec.NodeName = &at, ""
				pod.Status.Phase = corev1.PodPending
				pod.Status.ContainerStatuses = nil
			},
			patches:     imagePatchMap{},
			wantErr:     "replay: example.event needs the replica to patch the image on pod svc-a-engine-0-default-0 first",
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{},
		},
	}
}

func applyImageRestartedPatchPodCases() []applyImageRestartedCase {
	getOnly := []string{imageRestartGetCall}
	kept := imagePatchMap{"pod-uid": runnerImageTwo}
	wantErr := "replay: pod.imageRestarted needs the replica to patch the image on pod svc-a-engine-0-default-0 first"
	key := constants.InferenceServiceInPlaceImageTransitionAnnotationKey
	return []applyImageRestartedCase{
		{
			name: "a pod with no runner container needs the patch first",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{namedContainer("metrics", runnerImageTwo)}
			},
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "a runner with an empty image needs the patch first",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{namedContainer("main", "")}
			},
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "an empty remembered image matching an empty pod image needs the patch first",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{namedContainer("main", "")}
			},
			patches:     imagePatchMap{"pod-uid": ""},
			wantErr:     wantErr,
			wantCalls:   getOnly,
			wantPatches: imagePatchMap{"pod-uid": ""},
		},
		{
			name: "the first runner container gives the image to compare",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageThree), namedContainer("main", runnerImageTwo),
				}
			},
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:          "the scenario container name gives the image to compare",
			specContainer: "worker",
			wantErr:       wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "no transition annotation needs the patch first",
			mutate:  func(pod *corev1.Pod) { pod.Annotations = nil },
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "another annotation is not the transition",
			mutate: func(pod *corev1.Pod) {
				pod.Annotations = map[string]string{"example.com/other": "transition-a"}
			},
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "an empty transition needs the patch first",
			mutate:  func(pod *corev1.Pod) { pod.Annotations[key] = "" },
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
	}
}

func applyImageRestartedPodCases() []applyImageRestartedCase {
	getOnly := []string{imageRestartGetCall}
	kept := imagePatchMap{"pod-uid": runnerImageTwo}
	wantErr := "replay: pod.imageRestarted needs a live, bound, running pod"
	return []applyImageRestartedCase{
		{
			name: "a terminating pod needs a live pod",
			mutate: func(pod *corev1.Pod) {
				at := metav1.NewTime(imageRestartNow)
				pod.DeletionTimestamp = &at
			},
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "an unbound pod needs a bound pod",
			event: TimelineEvent{ID: "example.event", Variant: "source", Args: EventArgs{
				Pod: &PodRef{Index: 0},
			}},
			mutate:    func(pod *corev1.Pod) { pod.Spec.NodeName = "" },
			wantErr:   "replay: example.event needs a live, bound, running pod",
			wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "a pending pod needs a running pod",
			mutate:  func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodPending },
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "a failed pod needs a running pod",
			mutate:  func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed },
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "a pod with no phase needs a running pod",
			mutate:  func(pod *corev1.Pod) { pod.Status.Phase = "" },
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "the pod check comes before the container check",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodSucceeded
				pod.Status.ContainerStatuses = nil
			},
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
	}
}

func applyImageRestartedContainerCases() []applyImageRestartedCase {
	getOnly := []string{imageRestartGetCall}
	kept := imagePatchMap{"pod-uid": runnerImageTwo}
	wantErr := "replay: pod.imageRestarted needs a running container main on pod svc-a-engine-0-default-0"
	statuses := func(list ...corev1.ContainerStatus) func(*corev1.Pod) {
		return func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses = append([]corev1.ContainerStatus{}, list...)
		}
	}
	return []applyImageRestartedCase{
		{
			name:    "no container statuses needs a running container",
			mutate:  func(pod *corev1.Pod) { pod.Status.ContainerStatuses = nil },
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "only a sidecar running needs a running runner",
			mutate:  statuses(runningStatus("metrics", metricsImageOne, true, 0)),
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "a waiting runner needs a running container",
			event: TimelineEvent{ID: "example.event", Variant: "source", Args: EventArgs{
				Pod: &PodRef{Index: 0},
			}},
			mutate:    statuses(waitingStatus("main", runnerImageOne)),
			wantErr:   "replay: example.event needs a running container main on pod svc-a-engine-0-default-0",
			wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "a terminated runner needs a running container",
			mutate: statuses(corev1.ContainerStatus{
				Name: "main",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1, FinishedAt: metav1.NewTime(imageRestartStarted),
				}},
				Image: runnerImageOne,
			}),
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:    "a runner with no state needs a running container",
			mutate:  statuses(corev1.ContainerStatus{Name: "main", Ready: true, Image: runnerImageOne}),
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
		{
			name: "a waiting runner beside a running sidecar needs a running runner",
			mutate: statuses(
				runningStatus("metrics", metricsImageOne, true, 0),
				waitingStatus("main", runnerImageOne),
			),
			wantErr: wantErr, wantCalls: getOnly, wantPatches: kept,
		},
	}
}

func applyImageRestartedContainerNameCases() []applyImageRestartedCase {
	getOnly := []string{imageRestartGetCall}
	kept := imagePatchMap{"pod-uid": runnerImageTwo}
	return []applyImageRestartedCase{
		{
			name: "a container name in another case is not the runner",
			mutate: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runningStatus("Main", runnerImageOne, true, 0),
				}
			},
			wantErr:   "replay: pod.imageRestarted needs a running container main on pod svc-a-engine-0-default-0",
			wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:          "the scenario container name is the one that must run",
			specContainer: "worker",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageThree), namedContainer("worker", runnerImageTwo),
				}
			},
			wantErr:   "replay: pod.imageRestarted needs a running container worker on pod svc-a-engine-0-default-0",
			wantCalls: getOnly, wantPatches: kept,
		},
		{
			name:            "an empty container name needs an unnamed running container",
			noContainerName: true,
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageThree), namedContainer("", runnerImageTwo),
				}
			},
			wantErr:   "replay: pod.imageRestarted needs a running container  on pod svc-a-engine-0-default-0",
			wantCalls: getOnly, wantPatches: kept,
		},
	}
}

func applyImageRestartedSuccessCases() []applyImageRestartedCase {
	calls := []string{imageRestartGetCall, imageRestartUpdateCall}
	detail := "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=3"
	return []applyImageRestartedCase{
		{
			name: "a matching identity restarts the runner on the patched image",
			event: TimelineEvent{ID: imageRestarted, Args: EventArgs{
				Pod: &PodRef{Index: 0}, UID: "pod-uid",
			}},
			patches:        imagePatchMap{"pod-uid": runnerImageTwo, "other-uid": runnerImageThree},
			wantDetail:     detail,
			wantCalls:      calls,
			wantPatches:    imagePatchMap{"pod-uid": "", "other-uid": runnerImageThree},
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name: "a runner already reporting the patched image still restarts",
			mutate: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses[0].Image = runnerImageTwo
			},
			wantDetail:     detail,
			wantCalls:      calls,
			wantPatches:    imagePatchMap{"pod-uid": ""},
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name: "a reported image wins over the patched image",
			event: TimelineEvent{ID: "example.event", Variant: "source", Args: EventArgs{
				Pod: &PodRef{Index: 0}, Image: runnerImageThree,
			}},
			wantDetail:     "pod=svc-a-engine-0-default-0 image=example.com/runner:v3 restarts=3",
			wantCalls:      calls,
			wantPatches:    imagePatchMap{"pod-uid": ""},
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageThree)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name: "a reported image is written as given",
			event: TimelineEvent{ID: imageRestarted, Args: EventArgs{
				Pod: &PodRef{Index: 0}, Image: " example.com/runner:v9 ",
			}},
			wantDetail:     "pod=svc-a-engine-0-default-0 image= example.com/runner:v9  restarts=3",
			wantCalls:      calls,
			wantPatches:    imagePatchMap{"pod-uid": ""},
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(" example.com/runner:v9 ")},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name:           "a failed status update keeps the remembered image",
			updateErr:      errors.New("status update failed"),
			wantErr:        "status update failed",
			wantCalls:      calls,
			wantPatches:    imagePatchMap{"pod-uid": runnerImageTwo},
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name:       "an empty identity on both sides restarts the runner",
			mutate:     func(pod *corev1.Pod) { pod.UID = "" },
			patches:    imagePatchMap{"": runnerImageTwo},
			wantDetail: detail,
			wantCalls: []string{
				imageRestartGetCall,
				"status-update ns-a/svc-a-engine-0-default-0 uid= same-context=true quiet=true",
			},
			wantPatches:    imagePatchMap{"": ""},
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
	}
}

func applyImageRestartedSuccessStatusCases() []applyImageRestartedCase {
	calls := []string{imageRestartGetCall, imageRestartUpdateCall}
	cleared := imagePatchMap{"pod-uid": ""}
	detail := "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=3"
	zeroStart := restartedStatus("main", runnerImageTwo, 1)
	zeroStart.LastTerminationState.Terminated.StartedAt = metav1.Time{}
	return []applyImageRestartedCase{
		{
			name: "an unready sidecar before the runner is named first",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("metrics", metricsImageOne), namedContainer("main", runnerImageTwo),
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runningStatus("metrics", metricsImageOne, false, 1), runningMainStatus(),
				}
			},
			wantDetail: detail, wantCalls: calls, wantPatches: cleared,
			wantStatuses: []corev1.ContainerStatus{
				runningStatus("metrics", metricsImageOne, false, 1), restartedMainStatus(runnerImageTwo),
			},
			wantConditions: imageRestartNotReadyConditions("metrics main"),
		},
		{
			name: "a ready sidecar after the runner is left alone",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageTwo), namedContainer("metrics", metricsImageOne),
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runningMainStatus(), runningStatus("metrics", metricsImageOne, true, 1),
				}
			},
			wantDetail: detail, wantCalls: calls, wantPatches: cleared,
			wantStatuses: []corev1.ContainerStatus{
				restartedMainStatus(runnerImageTwo), runningStatus("metrics", metricsImageOne, true, 1),
			},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name: "a waiting runner status is passed over for a running one",
			mutate: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					waitingStatus("main", runnerImageOne), runningMainStatus(),
				}
			},
			wantDetail: detail, wantCalls: calls, wantPatches: cleared,
			wantStatuses: []corev1.ContainerStatus{
				waitingStatus("main", runnerImageOne), restartedMainStatus(runnerImageTwo),
			},
			wantConditions: imageRestartNotReadyConditions("main main"),
		},
		{
			name: "only the first running runner status restarts",
			mutate: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runningMainStatus(), runningStatus("main", runnerImageOne, true, 5),
				}
			},
			wantDetail: detail, wantCalls: calls, wantPatches: cleared,
			wantStatuses: []corev1.ContainerStatus{
				restartedMainStatus(runnerImageTwo), runningStatus("main", runnerImageOne, true, 5),
			},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name: "a first restart counts from zero and keeps a zero start",
			mutate: func(pod *corev1.Pod) {
				status := runningStatus("main", runnerImageOne, false, 0)
				status.State.Running.StartedAt = metav1.Time{}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{status}
			},
			wantDetail:     "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=1",
			wantCalls:      calls,
			wantPatches:    cleared,
			wantStatuses:   []corev1.ContainerStatus{zeroStart},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
	}
}

func applyImageRestartedSuccessConditionCases() []applyImageRestartedCase {
	calls := []string{imageRestartGetCall, imageRestartUpdateCall}
	cleared := imagePatchMap{"pod-uid": ""}
	detail := "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=3"
	message := "containers with unready status: [main]"
	statuses := []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)}
	return []applyImageRestartedCase{
		{
			name: "readiness already false keeps its times and takes the new words",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Conditions = []corev1.PodCondition{
					podCondition(corev1.PodInitialized, corev1.ConditionTrue, "", "", imageRestartEarlier),
					podCondition(corev1.ContainersReady, corev1.ConditionFalse, "OldReason", "old words", imageRestartEarlier),
					podCondition(corev1.PodReady, corev1.ConditionFalse, "OldReason", "old words", imageRestartStarted),
				}
			},
			wantDetail: detail, wantCalls: calls, wantPatches: cleared, wantStatuses: statuses,
			wantConditions: []corev1.PodCondition{
				podCondition(corev1.PodInitialized, corev1.ConditionTrue, "", "", imageRestartEarlier),
				podCondition(corev1.ContainersReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartEarlier),
				podCondition(corev1.PodReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartStarted),
			},
		},
		{
			name:       "missing readiness conditions are added in type order",
			mutate:     func(pod *corev1.Pod) { pod.Status.Conditions = nil },
			wantDetail: detail, wantCalls: calls, wantPatches: cleared, wantStatuses: statuses,
			wantConditions: []corev1.PodCondition{
				podCondition(corev1.ContainersReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartNow),
				podCondition(corev1.PodReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartNow),
			},
		},
		{
			name: "one missing readiness condition sorts the list as it is added",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Conditions = []corev1.PodCondition{
					podCondition(corev1.PodReady, corev1.ConditionTrue, "", "", imageRestartEarlier),
					podCondition(corev1.PodInitialized, corev1.ConditionTrue, "", "", imageRestartEarlier),
				}
			},
			wantDetail: detail, wantCalls: calls, wantPatches: cleared, wantStatuses: statuses,
			wantConditions: []corev1.PodCondition{
				podCondition(corev1.ContainersReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartNow),
				podCondition(corev1.PodInitialized, corev1.ConditionTrue, "", "", imageRestartEarlier),
				podCondition(corev1.PodReady, corev1.ConditionFalse, "ContainersNotReady", message, imageRestartNow),
			},
		},
	}
}

func applyImageRestartedSuccessNameCases() []applyImageRestartedCase {
	calls := []string{imageRestartGetCall, imageRestartUpdateCall}
	cleared := imagePatchMap{"pod-uid": ""}
	return []applyImageRestartedCase{
		{
			name:          "the scenario container name is the one that restarts",
			specContainer: "worker",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageThree), namedContainer("worker", runnerImageTwo),
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runningStatus("main", runnerImageThree, true, 0),
					runningStatus("worker", runnerImageOne, true, 4),
				}
			},
			wantDetail:  "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=5",
			wantCalls:   calls,
			wantPatches: cleared,
			wantStatuses: []corev1.ContainerStatus{
				runningStatus("main", runnerImageThree, true, 0),
				restartedStatus("worker", runnerImageTwo, 5),
			},
			wantConditions: imageRestartNotReadyConditions("worker"),
		},
		{
			name:            "an empty container name restarts the unnamed container",
			noContainerName: true,
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageThree), namedContainer("", runnerImageTwo),
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{
					runningStatus("main", runnerImageThree, true, 0),
					runningStatus("", runnerImageOne, true, 0),
				}
			},
			wantDetail:  "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=1",
			wantCalls:   calls,
			wantPatches: cleared,
			wantStatuses: []corev1.ContainerStatus{
				runningStatus("main", runnerImageThree, true, 0),
				restartedStatus("", runnerImageTwo, 1),
			},
			wantConditions: imageRestartNotReadyConditions(""),
		},
		{
			name:       "the reference names the pod that is read and updated",
			event:      TimelineEvent{ID: imageRestarted, Args: EventArgs{Pod: &PodRef{Index: 2, Runner: "worker", Ordinal: 3}}},
			mutate:     func(pod *corev1.Pod) { pod.Name = "svc-a-engine-2-worker-3" },
			wantDetail: "pod=svc-a-engine-2-worker-3 image=example.com/runner:v2 restarts=3",
			wantCalls: []string{
				"get ns-a/svc-a-engine-2-worker-3 same-context=true quiet=false",
				"status-update ns-a/svc-a-engine-2-worker-3 uid=pod-uid same-context=true quiet=true",
			},
			wantPatches:    cleared,
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
		{
			name: "the first runner container can be the patched one",
			mutate: func(pod *corev1.Pod) {
				pod.Spec.Containers = []corev1.Container{
					namedContainer("main", runnerImageTwo), namedContainer("main", runnerImageThree),
				}
			},
			wantDetail:     "pod=svc-a-engine-0-default-0 image=example.com/runner:v2 restarts=3",
			wantCalls:      calls,
			wantPatches:    cleared,
			wantStatuses:   []corev1.ContainerStatus{restartedMainStatus(runnerImageTwo)},
			wantConditions: imageRestartNotReadyConditions("main"),
		},
	}
}
