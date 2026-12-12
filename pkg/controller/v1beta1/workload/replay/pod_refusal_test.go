package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestPodRefusalCannotMoveToANewUIDDuringTheWrite(t *testing.T) {
	ctx := t.Context()
	d := mustDriver(t, podsOnTwoNodes)
	ref := EventArgs{Pod: &PodRef{Index: 1}}
	name := d.podName(*ref.Pod)
	replace := func() *corev1.Pod {
		t.Helper()
		require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.uidRotated", Args: ref}))
		bind := EventArgs{Pod: ref.Pod, Message: "worker-a"}
		require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.scheduled", Args: bind}))
		require.NoError(t, d.apply(ctx, TimelineEvent{ID: "pod.ready", Args: ref}))
		pod, err := d.getPod(ctx, name)
		require.NoError(t, err)
		return pod
	}
	first := replace()
	backend := d.cli
	var replacement *corev1.Pod
	d.cli = interceptor.NewClient(backend.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			d.cli = backend
			replacement = replace()
			return err
		},
	})
	ref.UID = string(first.UID)
	err := d.apply(ctx, TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity", Args: ref})
	require.NotNil(t, replacement)
	require.NotEqual(t, first.UID, replacement.UID)
	got, readErr := d.getPod(ctx, name)
	require.NoError(t, readErr)
	require.Error(t, err)
	require.Equal(t, replacement, got)
}

func TestPodRefusalPreservesANewerReportOnTheSamePod(t *testing.T) {
	ctx := t.Context()
	d := mustDriver(t, podsOnTwoNodes)
	ref := PodRef{Index: 1}
	backend := d.cli
	var newer *corev1.Pod
	d.cli = interceptor.NewClient(backend.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			d.cli = backend
			newer = obj.(*corev1.Pod).DeepCopy()
			newer.Status.Message = "container report from the kubelet"
			return c.Status().Update(ctx, newer)
		},
	})
	err := d.apply(ctx, TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity", Args: EventArgs{Pod: &ref}})
	require.NotNil(t, newer)
	require.Error(t, err)
	got, err := d.getPod(ctx, d.podName(ref))
	require.NoError(t, err)
	require.Equal(t, newer, got)
}

func TestPodRefusalBetweenContainerReports(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
		moment string
		stop   string
	}{
		{"affinity as the push lands", "NodeAffinity", "push", "after reconcile"},
		{"affinity while two old pods drain", "NodeAffinity", "draining", "after reconcile"},
		{"controller reads the running container", "UnexpectedAdmissionError", "first replacement", "after reconcile"},
		{"kubelet stops the container before the pass", "UnexpectedAdmissionError", "first replacement", "before reconcile"},
		{"refusal arrives after the exit", "UnexpectedAdmissionError", "first replacement", "before refusal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, nextTick := prefillRollAtRefusal(t, tc.moment)
			ref := PodRef{Index: 11}
			name := d.podName(ref)
			readPod := func() *corev1.Pod {
				t.Helper()
				pod, err := d.getPod(t.Context(), name)
				require.NoError(t, err)
				return pod
			}
			original := readPod()
			require.Equal(t, "example.com/runner:v1", original.Spec.Containers[0].Image)
			require.NotEmpty(t, original.Spec.NodeName)
			require.NotNil(t, original.Status.ContainerStatuses[0].State.Running)
			stop := TimelineEvent{ID: "pod.phaseTerminal", Variant: "Failed", Args: EventArgs{Pod: &ref}}
			if tc.stop == "before refusal" {
				require.NoError(t, d.apply(t.Context(), stop))
			}
			before := readPod()
			message := fmt.Sprintf("Pod was rejected: the kubelet refused to admit the pod (%s); written by the test", tc.reason)
			event := fmt.Sprintf("pod.refusalStatus[%s]: {pod: {index: 11}, uid: %q, message: %q}", tc.reason, original.UID, message)
			require.NoError(t, stageRefusal(t, d, event))
			require.Contains(t, d.trace.String(), fmt.Sprintf("apply pod.refusalStatus[%s] pod=%s reason=%s uid=%s message=%q",
				tc.reason, name, tc.reason, d.norm.uid(string(original.UID)), message))
			want := before.DeepCopy()
			want.Status.Phase, want.Status.Reason, want.Status.Message = corev1.PodFailed, tc.reason, message
			got := readPod()
			want.ResourceVersion = got.ResourceVersion
			require.Equal(t, want, got, "the refusal changes only phase, reason and message on the bound pod")

			if tc.stop == "before reconcile" {
				require.NoError(t, d.apply(t.Context(), stop))
			}
			report := readPod().Status.ContainerStatuses
			if tc.stop == "after reconcile" {
				require.NotNil(t, report[0].State.Running)
			} else {
				require.NotNil(t, report[0].State.Terminated)
			}
			require.NoError(t, d.runTick(t.Context(), Tick{Tick: nextTick}))
			seen := readPod()
			require.Equal(t, original.UID, seen.UID)
			require.Equal(t, report, seen.Status.ContainerStatuses)
			require.Nil(t, seen.DeletionTimestamp)
			require.Zero(t, d.overlayPublished(d.store.Rows())[ref.Index].ServingPodCount)
			checkRefusalDeletion(t, d, ref, tc.reason, tc.moment == "push", nextTick+1)
			require.NotNil(t, readPod().DeletionTimestamp)
			if tc.moment != "push" {
				checkRefusalFailure(t, d, ref, tc.reason, report[0])
			}
			if tc.stop == "after reconcile" {
				require.NoError(t, d.apply(t.Context(), stop))
			}
			stopped := readPod()
			require.Equal(t, original.UID, stopped.UID)
			require.Equal(t, tc.reason, stopped.Status.Reason)
			require.Equal(t, message, stopped.Status.Message)
			exit := stopped.Status.ContainerStatuses[0].State.Terminated
			require.NotNil(t, exit)
			require.EqualValues(t, 1, exit.ExitCode)
		})
	}
}

func checkRefusalDeletion(t *testing.T, d *driver, ref PodRef, reason string, rollCanStart bool, nextTick int) {
	t.Helper()
	tick := Tick{Tick: nextTick}
	if rollCanStart {
		require.Contains(t, d.trace.String(), "RecreateUpdateStarted OMENative component=engine instance=11")
		tick.Events = []TimelineEvent{{ID: "endpoint.rotationOut", Variant: "source", Args: EventArgs{Pod: &ref}}}
	}
	require.NoError(t, d.runTick(t.Context(), tick))
	trace := d.trace.String()
	name := d.podName(ref)
	require.Contains(t, trace, "pod delete name="+name+" ")
	if rollCanStart {
		require.NotContains(t, trace, "TerminalPodRecycled")
	} else {
		require.Contains(t, trace, "TerminalPodRecycled OMENative component=engine instance=11 deleted terminal pod(s) "+name+" (Failed/"+reason+")")
	}
}

func prefillRollAtRefusal(t *testing.T, moment string) (*driver, int) {
	t.Helper()
	initial := Initial{CurrentRevision: "current", Spec: SpecState{
		Component: "engine", Replicas: 12, Image: "example.com/runner:v1", ContainerName: "ome-container",
		Strategy: "RecreatePod", RestartPolicy: "RecreateInstanceOnPodRestart", MaxSurge: "0", MaxUnavailable: "10%",
		InstanceReadyTimeout: "30m",
	}}
	for index := range initial.Spec.Replicas {
		initial.Rows = append(initial.Rows, RowSpec{Index: index, Phase: "Ready", RunningRevision: "current", ReadySince: "0s"})
		initial.Pods = append(initial.Pods, PodSpec{Index: index, Node: "node-a", Ready: true, Serving: true, Routed: true})
	}
	d, err := newDriver(t.Context(), &Scenario{Initial: initial}, DefaultOptions())
	require.NoError(t, err)
	push := TimelineEvent{ID: "spec.revision", Args: EventArgs{Image: "example.com/runner:v2"}}
	if moment == "push" {
		require.NoError(t, d.apply(t.Context(), push))
		return d, 1
	}
	require.NoError(t, d.runTick(t.Context(), Tick{Tick: 1, Events: []TimelineEvent{push}}))
	if moment == "draining" {
		return d, 2
	}
	ref := EventArgs{Pod: &PodRef{Index: 0}}
	require.NoError(t, d.runTick(t.Context(), Tick{Tick: 2, Events: []TimelineEvent{{ID: "endpoint.rotationOut", Variant: "source", Args: ref}}}))
	require.NoError(t, d.runTick(t.Context(), Tick{Tick: 3, Events: []TimelineEvent{{ID: "pod.deleted", Variant: "source", Args: ref}}}))
	pod, err := d.getPod(t.Context(), d.podName(*ref.Pod))
	require.NoError(t, err)
	require.Equal(t, "example.com/runner:v2", pod.Spec.Containers[0].Image)
	return d, 4
}

func checkRefusalFailure(t *testing.T, d *driver, ref PodRef, reason string, report corev1.ContainerStatus) {
	t.Helper()
	failure := d.store.Rows()[ref.Index].LastFailure
	require.NotNil(t, failure)
	require.Equal(t, d.podName(ref), failure.PodName)
	if report.State.Running != nil {
		require.Empty(t, failure.ContainerName)
		require.Nil(t, failure.ExitCode)
		require.Equal(t, reason, failure.Reason)
		return
	}
	require.Equal(t, report.Name, failure.ContainerName)
	require.NotNil(t, failure.ExitCode)
	require.Equal(t, report.State.Terminated.ExitCode, *failure.ExitCode)
}

func TestPodRefusalOnTheFirstOldPrefillPod(t *testing.T) {
	for _, tc := range []struct {
		moment, reason string
		index          int32
	}{
		{"push", "NodeAffinity", 0},
		{"first replacement", "UnexpectedAdmissionError", 1},
	} {
		t.Run(tc.moment, func(t *testing.T) {
			ctx := t.Context()
			d, tick := prefillRollAtRefusal(t, tc.moment)
			ref := firstOldPrefillPod(t, d)
			require.Equal(t, tc.index, ref.Index)
			name := d.podName(ref)
			refusal := TimelineEvent{ID: podRefusalStatus, Variant: tc.reason,
				Args: EventArgs{Pod: &ref, Message: "refused by the node"}}
			require.NoError(t, d.runTick(ctx, Tick{Tick: tick, Events: []TimelineEvent{refusal}}))
			require.NoError(t, d.runTick(ctx, Tick{Tick: tick + 1}))
			pod, err := d.getPod(ctx, name)
			require.NoError(t, err)
			require.Nil(t, pod.DeletionTimestamp, "the routed endpoint still names this pod")
			require.NotNil(t, pod.Status.ContainerStatuses[0].State.Running)
			out := TimelineEvent{ID: "endpoint.rotationOut", Variant: "source", Args: EventArgs{Pod: &ref}}
			require.NoError(t, d.runTick(ctx, Tick{Tick: tick + 2, Events: []TimelineEvent{out}}))
			gone, err := d.getPod(ctx, name)
			require.NoError(t, err)
			require.Equal(t, pod.UID, gone.UID)
			require.NotNil(t, gone.DeletionTimestamp)
			require.NotContains(t, d.trace.String(), "deleted terminal pod(s) "+name+" ")
		})
	}
}

// firstOldPrefillPod returns the live pod on the old image whose name sorts first.
func firstOldPrefillPod(t *testing.T, d *driver) PodRef {
	t.Helper()
	pods, err := d.podsByInstanceFrom(t.Context(), d.cli)
	require.NoError(t, err)
	var first string
	var ref PodRef
	for index, members := range pods {
		for _, pod := range members {
			if pod.DeletionTimestamp != nil || pod.Spec.Containers[0].Image != "example.com/runner:v1" {
				continue
			}
			if first == "" || pod.Name < first {
				first, ref = pod.Name, PodRef{Index: index}
			}
		}
	}
	require.NotEmpty(t, first)
	return ref
}

func stageRefusal(t *testing.T, d *driver, event string) error {
	t.Helper()
	scenario, err := Parse([]byte(minimalScenario+"    events:\n      - "+event+"\n"), Vocabulary{Events: map[string][]string{}})
	if err != nil {
		return err
	}
	return d.apply(t.Context(), scenario.Timeline[0].Events[0])
}

func TestPodRefusalStatusUsesTheBoundUID(t *testing.T) {
	d := mustDriver(t, podsOnTwoNodes)
	ref := EventArgs{Pod: &PodRef{Index: 1}}
	name := d.podName(*ref.Pod)
	original, err := d.getPod(t.Context(), name)
	require.NoError(t, err)
	require.NoError(t, d.apply(t.Context(), TimelineEvent{ID: "pod.uidRotated", Args: ref}))
	evict := "pod.refusalStatus[Evicted]: {pod: {index: 1}, message: pressure}"
	require.ErrorContains(t, stageRefusal(t, d, evict), "not bound")
	bind := EventArgs{Pod: ref.Pod, Message: "worker-a"}
	require.NoError(t, d.apply(t.Context(), TimelineEvent{ID: "pod.scheduled", Args: bind}))
	bound, err := d.getPod(t.Context(), name)
	require.NoError(t, err)
	require.NotEqual(t, original.UID, bound.UID)
	for _, tc := range []struct{ event, problem string }{
		{fmt.Sprintf("pod.refusalStatus[Evicted]: {pod: {index: 1}, uid: %q}", original.UID), "expected"},
		{"pod.refusalStatus[OutOfResource]: {pod: {index: 1}}", "needs the resource"},
		{"pod.refusalStatus[NodeAffinity]: {pod: {index: 1}, resource: cpu}", "names no resource"},
		{"pod.refusalStatus[Unknown]: {pod: {index: 1}}", "refusal reason"},
		{"pod.refusalStatus[Evicted]: {}", "needs a pod reference"},
	} {
		require.ErrorContains(t, stageRefusal(t, d, tc.event), tc.problem)
	}
	after, err := d.getPod(t.Context(), name)
	require.NoError(t, err)
	require.Equal(t, bound, after)
	require.NoError(t, d.apply(t.Context(), TimelineEvent{ID: "pod.ready", Args: ref}))
	ready, err := d.getPod(t.Context(), name)
	require.NoError(t, err)
	peerName := d.podName(PodRef{Index: 0})
	peer, err := d.getPod(t.Context(), peerName)
	require.NoError(t, err)
	for _, tc := range []struct{ event, reason, message string }{
		{evict, "Evicted", "pressure"},
		{"pod.refusalStatus[OutOfResource]: {pod: {index: 1}, resource: cpu, message: short}", "OutOfcpu", "short"},
	} {
		require.NoError(t, stageRefusal(t, d, tc.event))
		pod, err := d.getPod(t.Context(), name)
		require.NoError(t, err)
		want := ready.DeepCopy()
		want.ResourceVersion = pod.ResourceVersion
		want.Status.Phase, want.Status.Reason, want.Status.Message = corev1.PodFailed, tc.reason, tc.message
		require.Equal(t, want, pod)
	}
	after, err = d.getPod(t.Context(), peerName)
	require.NoError(t, err)
	require.Equal(t, peer, after)
}

func TestPodRefusalArgumentsAreCheckedWhenTheWalkLoads(t *testing.T) {
	for _, tc := range []struct{ event, problem string }{
		{"pod.refusalStatus[NodeAffinity]: {}", "needs a pod reference"},
		{"pod.refusalStatus[OutOfResource]: {pod: {index: 0}}", "needs the resource"},
		{"pod.refusalStatus[Evicted]: {pod: {index: 0}, resource: cpu}", "names no resource"},
		{"pod.refusalStatus[Unknown]: {pod: {index: 0}}", "refusal reason"},
	} {
		scenario := minimalScenario + "    events:\n      - " + tc.event + "\n"
		_, err := Parse([]byte(scenario), Vocabulary{Events: map[string][]string{}})
		require.ErrorContains(t, err, tc.problem)
	}
}

// refusalReasonRows holds the reason or the exact error for every event,
// variant and resource combination that decides a refusal reason.
var refusalReasonRows = []struct {
	name    string
	event   TimelineEvent
	reason  string
	problem string
}{
	{name: "the eviction event reports Evicted with no variant",
		event: TimelineEvent{ID: "pod.evicted"}, reason: "Evicted"},
	{name: "the eviction event ignores an unknown variant and a resource",
		event: TimelineEvent{ID: "pod.evicted", Variant: "Unknown", Args: EventArgs{Resource: "cpu"}}, reason: "Evicted"},
	{name: "the eviction event ignores a resource variant with no resource",
		event: TimelineEvent{ID: "pod.evicted", Variant: "OutOfResource"}, reason: "Evicted"},
	{name: "the eviction event ignores a variant another event must report",
		event: TimelineEvent{ID: "pod.evicted", Variant: "NodeAffinity", Args: EventArgs{Resource: "cpu"}}, reason: "Evicted"},
	{name: "a one-letter resource is reported as written",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "OutOfResource", Args: EventArgs{Resource: "x"}}, reason: "OutOfx"},
	{name: "a refusal status names the resource the node ran out of",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "OutOfResource", Args: EventArgs{Resource: "cpu"}}, reason: "OutOfcpu"},
	{name: "an admission refusal names a resource with a slash in it",
		event: TimelineEvent{ID: "pod.admissionRejected", Variant: "OutOfResource", Args: EventArgs{Resource: "example.com/gpu"}}, reason: "OutOfexample.com/gpu"},
	{name: "any other event may name the resource the node ran out of",
		event: TimelineEvent{ID: "pod.other", Variant: "OutOfResource", Args: EventArgs{Resource: "memory"}}, reason: "OutOfmemory"},
	{name: "the resource is kept word for word",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "OutOfResource", Args: EventArgs{Resource: "cpu "}}, reason: "OutOfcpu "},
	{name: "a resource refusal with no resource is refused",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "OutOfResource"},
		problem: "replay: pod.refusalStatus[OutOfResource] needs the resource the node ran out of"},
	{name: "an admission resource refusal with no resource names its event",
		event:   TimelineEvent{ID: "pod.admissionRejected", Variant: "OutOfResource"},
		problem: "replay: pod.admissionRejected[OutOfResource] needs the resource the node ran out of"},
	{name: "a refusal status reports node affinity as written",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity"}, reason: "NodeAffinity"},
	{name: "a refusal status reports an eviction as written",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "Evicted"}, reason: "Evicted"},
	{name: "node affinity through another event is refused",
		event:   TimelineEvent{ID: "pod.admissionRejected", Variant: "NodeAffinity"},
		problem: "replay: pod.admissionRejected[NodeAffinity] requires pod.refusalStatus to report this reason"},
	{name: "an eviction variant through another event is refused",
		event:   TimelineEvent{ID: "pod.other", Variant: "Evicted"},
		problem: "replay: pod.other[Evicted] requires pod.refusalStatus to report this reason"},
	{name: "the event is checked before the resource of node affinity",
		event:   TimelineEvent{ID: "pod.admissionRejected", Variant: "NodeAffinity", Args: EventArgs{Resource: "cpu"}},
		problem: "replay: pod.admissionRejected[NodeAffinity] requires pod.refusalStatus to report this reason"},
	{name: "node affinity names no resource",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity", Args: EventArgs{Resource: "cpu"}},
		problem: "replay: pod.refusalStatus[NodeAffinity] names no resource"},
	{name: "an eviction variant names no resource",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "Evicted", Args: EventArgs{Resource: "cpu"}},
		problem: "replay: pod.refusalStatus[Evicted] names no resource"},
	{name: "a refusal status reports an unexpected admission error as written",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "UnexpectedAdmissionError"}, reason: "UnexpectedAdmissionError"},
	{name: "an admission refusal reports an unexpected admission error as written",
		event: TimelineEvent{ID: "pod.admissionRejected", Variant: "UnexpectedAdmissionError"}, reason: "UnexpectedAdmissionError"},
	{name: "any other event reports an unexpected admission error as written",
		event: TimelineEvent{ID: "pod.other", Variant: "UnexpectedAdmissionError"}, reason: "UnexpectedAdmissionError"},
	{name: "an unexpected admission error names no resource",
		event:   TimelineEvent{ID: "pod.admissionRejected", Variant: "UnexpectedAdmissionError", Args: EventArgs{Resource: "cpu"}},
		problem: "replay: pod.admissionRejected[UnexpectedAdmissionError] names no resource"},
	{name: "an unknown variant is refused by event and variant",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "Unknown"},
		problem: `replay: pod.refusalStatus has no refusal reason "Unknown"`},
	{name: "an unknown variant is refused before its resource is read",
		event:   TimelineEvent{ID: "pod.admissionRejected", Variant: "Unknown", Args: EventArgs{Resource: "cpu"}},
		problem: `replay: pod.admissionRejected has no refusal reason "Unknown"`},
	{name: "a variant in the wrong case is unknown",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "nodeaffinity"},
		problem: `replay: pod.refusalStatus has no refusal reason "nodeaffinity"`},
	{name: "no variant is unknown",
		event:   TimelineEvent{ID: "pod.admissionRejected"},
		problem: `replay: pod.admissionRejected has no refusal reason ""`},
	{name: "no event and no variant is unknown",
		event:   TimelineEvent{},
		problem: `replay:  has no refusal reason ""`},
}

func TestRefusalReasonForEveryEventAndVariant(t *testing.T) {
	for _, tc := range refusalReasonRows {
		t.Run(tc.name, func(t *testing.T) {
			reason, err := refusalReason(tc.event)
			if tc.problem == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.problem)
			}
			require.Equal(t, tc.reason, reason)
		})
	}
}

// patchPodRefusalRow is one refusal and everything it must report, request
// and store. The words {pod} and {uid} in a text stand for the target pod.
type patchPodRefusalRow struct {
	name         string
	event        TimelineEvent
	containers   string
	olderStatus  bool
	readProblem  error
	writeProblem error
	detail       string
	problem      string
	calls        []string
	stored       string
	reason       string
	callback     int
}

// refusalPods places a ready bound pod, an unbound pod and a bound
// pending pod for the refusal rows below.
const refusalPods = `
scenario: refusal-pods
arrows: [T-empty-create]
initial:
  spec: {replicas: 3, image: registry.example.com/runtime:v1}
  pods:
    - {index: 0, node: worker-a, ready: true, serving: true, routed: true}
    - {index: 1, node: worker-a, ready: true, serving: true, routed: true}
    - {index: 1, ordinal: 1, phase: Pending}
    - {index: 2, node: worker-b, phase: Pending}
timeline:
  - tick: 1
`

// The pod references and request texts of the refusal rows below.
var (
	refusalBoundPod   = &PodRef{Index: 1}
	refusalUnboundPod = &PodRef{Index: 1, Ordinal: 1}
	refusalPendingPod = &PodRef{Index: 2}
	refusalMissingPod = &PodRef{Index: 9}
)

const (
	refusalReadCall  = "get {pod} quiet=false"
	refusalWriteCall = "patch status {pod} quiet=true"
)

// patchPodRefusalRows holds every check, its exact error, the requests in
// order, the detail text and the stored pod of one refusal.
var patchPodRefusalRows = []patchPodRefusalRow{
	{name: "a missing pod reference is refused before the reason is read",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "Unknown", Args: EventArgs{Resource: "cpu"}},
		problem: "replay: event pod.refusalStatus[Unknown] needs a pod reference", stored: "unchanged"},
	{name: "an unknown reason is refused before the pod is read",
		event:      TimelineEvent{ID: podRefusalStatus, Variant: "Unknown", Args: EventArgs{Pod: refusalBoundPod}},
		containers: "clear", problem: `replay: pod.refusalStatus has no refusal reason "Unknown"`, stored: "unchanged"},
	{name: "an unknown reason for a missing pod is refused before the read",
		event:   TimelineEvent{ID: "pod.admissionRejected", Variant: "Unknown", Args: EventArgs{Pod: refusalMissingPod}},
		problem: `replay: pod.admissionRejected has no refusal reason "Unknown"`, stored: "missing"},
	{name: "a missing pod fails the read and nothing is written",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity", Args: EventArgs{Pod: refusalMissingPod}},
		problem: `replay: get pod {pod}: pods "{pod}" not found`, calls: []string{refusalReadCall}, stored: "missing"},
	{name: "a failed read is reported with the pod name",
		event:       TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity", Args: EventArgs{Pod: refusalBoundPod}},
		readProblem: errors.New("the read was refused by the test"),
		problem:     "replay: get pod {pod}: the read was refused by the test", calls: []string{refusalReadCall}, stored: "unchanged"},
	{name: "an unbound pod is refused before its UID is checked",
		event:   TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity", Args: EventArgs{Pod: refusalUnboundPod, UID: "another-uid"}},
		problem: "replay: pod.refusalStatus: pod {pod} is not bound to a node", calls: []string{refusalReadCall}, stored: "unchanged"},
	{name: "an unbound pod cannot be evicted and its containers are not reported",
		event:      TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: refusalUnboundPod, Message: "pressure"}},
		containers: "clear", problem: "replay: pod.evicted: pod {pod} is not bound to a node",
		calls: []string{refusalReadCall}, stored: "unchanged"},
	{name: "a pod with another UID is refused before its containers are reported",
		event:      TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: refusalBoundPod, UID: "another-uid", Message: "pressure"}},
		containers: "clear", problem: `replay: pod.evicted: pod {pod} has UID "{uid}", expected "another-uid"`,
		calls: []string{refusalReadCall}, stored: "unchanged"},
	{name: "a status refusal with the matching UID changes only three fields",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity",
			Args: EventArgs{Pod: refusalBoundPod, UID: "matching-uid", Message: "refused by the node"}},
		olderStatus: true, detail: `pod={pod} reason=NodeAffinity uid=uid#2 message="refused by the node"`,
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "refusalOnly", reason: "NodeAffinity"},
	{name: "a status refusal with no UID and no message clears the older message",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "OutOfResource",
			Args: EventArgs{Pod: refusalBoundPod, Resource: "cpu"}},
		olderStatus: true, detail: `pod={pod} reason=OutOfcpu uid=uid#2 message=""`,
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "refusalOnly", reason: "OutOfcpu"},
	{name: "a status refusal carries comparison signs and an ampersand",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity",
			Args: EventArgs{Pod: refusalBoundPod, Message: "cpu < 2 & disk > 0"}},
		detail: `pod={pod} reason=NodeAffinity uid=uid#2 message="cpu < 2 & disk > 0"`,
		calls:  []string{refusalReadCall, refusalWriteCall}, stored: "refusalOnly", reason: "NodeAffinity"},
	{name: "a status refusal quotes a message with a quote and a new line",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "Evicted",
			Args: EventArgs{Pod: refusalBoundPod, Message: "refused \"here\"\nby the node"}},
		detail: `pod={pod} reason=Evicted uid=uid#2 message="refused \"here\"\nby the node"`,
		calls:  []string{refusalReadCall, refusalWriteCall}, stored: "refusalOnly", reason: "Evicted"},
	{name: "a complete eviction report clears readiness and the containers",
		event:      TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: refusalBoundPod, Message: "pressure"}},
		containers: "clear", olderStatus: true, detail: "pod={pod} reason=Evicted",
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "complete", reason: "Evicted", callback: 1},
	{name: "a complete report with no message clears the older message",
		event:      TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: refusalBoundPod}},
		containers: "clear", olderStatus: true, detail: "pod={pod} reason=Evicted",
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "complete", reason: "Evicted", callback: 1},
	{name: "the container report runs after the status and readiness are set",
		event: TimelineEvent{ID: "pod.admissionRejected", Variant: "UnexpectedAdmissionError",
			Args: EventArgs{Pod: refusalBoundPod, UID: "matching-uid", Message: "refused"}},
		containers: "overwrite", detail: "pod={pod} reason=UnexpectedAdmissionError",
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "overwritten", reason: "UnexpectedAdmissionError", callback: 1},
	{name: "a complete report on a bound pending pod adds both readiness conditions",
		event: TimelineEvent{ID: "pod.admissionRejected", Variant: "OutOfResource",
			Args: EventArgs{Pod: refusalPendingPod, Resource: "example.com/gpu", Message: "refused"}},
		containers: "clear", detail: "pod={pod} reason=OutOfexample.com/gpu",
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "complete", reason: "OutOfexample.com/gpu", callback: 1},
	{name: "a failed complete write still returns its detail",
		event:      TimelineEvent{ID: "pod.evicted", Args: EventArgs{Pod: refusalBoundPod, Message: "pressure"}},
		containers: "clear", writeProblem: errors.New("the write was refused by the test"),
		detail: "pod={pod} reason=Evicted", problem: "the write was refused by the test",
		calls: []string{refusalReadCall, refusalWriteCall}, stored: "unchanged", reason: "Evicted", callback: 1},
	{name: "a failed status write still returns its detail and UID name",
		event: TimelineEvent{ID: podRefusalStatus, Variant: "NodeAffinity",
			Args: EventArgs{Pod: refusalBoundPod, Message: "refused"}},
		writeProblem: errors.New("the write was refused by the test"),
		detail:       `pod={pod} reason=NodeAffinity uid=uid#2 message="refused"`,
		problem:      "the write was refused by the test", calls: []string{refusalReadCall, refusalWriteCall},
		stored: "unchanged", reason: "NodeAffinity"},
}

func TestPatchPodRefusalChecksAndWrites(t *testing.T) {
	for _, tc := range patchPodRefusalRows {
		t.Run(tc.name, func(t *testing.T) {
			runPatchPodRefusalRow(t, tc)
		})
	}
}

// refusalRun is one refusal row while it runs: the driver, the pod before
// the refusal, and every request and container report it makes.
type refusalRun struct {
	d           *driver
	backend     client.Client
	before      *corev1.Pod
	name        string
	event       TimelineEvent
	calls       []string
	patch       client.Patch
	patchPod    *corev1.Pod
	callback    int
	callbackPod *corev1.Pod
}

func runPatchPodRefusalRow(t *testing.T, tc patchPodRefusalRow) {
	t.Helper()
	run := startRefusalRun(t, tc)
	detail, err := patchPodRefusal(t.Context(), run.d, run.event, run.containers(tc))
	run.d.cli = run.backend
	require.False(t, run.d.quiet, "the driver records again after the refusal")
	require.Equal(t, run.text(tc.detail), detail)
	if tc.problem == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, run.text(tc.problem))
	}
	if tc.readProblem != nil {
		require.ErrorIs(t, err, tc.readProblem)
	}
	if tc.writeProblem != nil {
		require.ErrorIs(t, err, tc.writeProblem)
	}
	var calls []string
	for _, call := range tc.calls {
		calls = append(calls, run.text(call))
	}
	require.Equal(t, calls, run.calls)
	require.Equal(t, tc.callback, run.callback)
	run.checkCallback(t, tc)
	run.checkPatch(t, tc)
	run.checkStored(t, tc)
	require.Equal(t, "uid#5", run.d.norm.uid("a-different-uid"),
		"the refusal names no UID beyond the four seeded pods")
}

// text puts the target pod name and UID into a row text.
func (run *refusalRun) text(text string) string {
	text = strings.ReplaceAll(text, "{pod}", run.name)
	if run.before != nil {
		text = strings.ReplaceAll(text, "{uid}", string(run.before.UID))
	}
	return text
}

// startRefusalRun builds the driver, reads the target pod and records the
// requests the refusal makes from here on.
func startRefusalRun(t *testing.T, tc patchPodRefusalRow) *refusalRun {
	t.Helper()
	d := mustDriver(t, refusalPods)
	run := &refusalRun{d: d, backend: d.cli, event: tc.event}
	target := refusalBoundPod
	if tc.event.Args.Pod != nil {
		target = tc.event.Args.Pod
	}
	run.name = d.podName(*target)
	if tc.stored != "missing" {
		before, err := d.getPod(t.Context(), run.name)
		require.NoError(t, err)
		run.before = before
	}
	if tc.olderStatus {
		older := run.before.DeepCopy()
		older.Status.Phase = corev1.PodRunning
		older.Status.Reason = "OlderReason"
		older.Status.Message = "older message"
		require.NoError(t, d.staging(func() error { return d.cli.Status().Update(t.Context(), older) }))
		before, err := d.getPod(t.Context(), run.name)
		require.NoError(t, err)
		run.before = before
	}
	if run.event.Args.UID == "matching-uid" {
		run.event.Args.UID = string(run.before.UID)
	}
	require.Len(t, d.norm.uids, 4, "the four seeded pods have trace names before the refusal")
	d.cli = interceptor.NewClient(run.backend.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			run.calls = append(run.calls, fmt.Sprintf("get %s quiet=%t", key.Name, d.quiet))
			if tc.readProblem != nil {
				return tc.readProblem
			}
			return c.Get(ctx, key, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption) error {
			run.calls = append(run.calls, fmt.Sprintf("patch %s %s quiet=%t", sub, obj.GetName(), d.quiet))
			run.patch, run.patchPod = patch, obj.(*corev1.Pod).DeepCopy()
			if tc.writeProblem != nil {
				return tc.writeProblem
			}
			return c.Status().Patch(ctx, obj, patch, opts...)
		},
	})
	return run
}

// containers is the container report of a row, or nil for a refusal that
// writes only the three status fields.
func (run *refusalRun) containers(tc patchPodRefusalRow) func(*corev1.Pod) {
	if tc.containers == "" {
		return nil
	}
	return func(pod *corev1.Pod) {
		run.callback++
		run.callbackPod = pod.DeepCopy()
		pod.Status.ContainerStatuses = nil
		if tc.containers == "overwrite" {
			pod.Status.Reason = "ContainerReport"
			pod.Status.Message = "container report"
			for i := range pod.Status.Conditions {
				if pod.Status.Conditions[i].Type == corev1.PodReady {
					pod.Status.Conditions[i].Status = corev1.ConditionTrue
				}
			}
		}
	}
}

// refusalCondition returns one condition of a pod, failing when it is absent.
func refusalCondition(t *testing.T, pod *corev1.Pod, kind corev1.PodConditionType) corev1.PodCondition {
	t.Helper()
	for _, condition := range pod.Status.Conditions {
		if condition.Type == kind {
			return condition
		}
	}
	t.Fatalf("pod %s has no %s condition: %v", pod.Name, kind, pod.Status.Conditions)
	return corev1.PodCondition{}
}

// checkCallback holds the pod the container report was handed: the refusal
// status and cleared readiness are set, and the containers are untouched.
func (run *refusalRun) checkCallback(t *testing.T, tc patchPodRefusalRow) {
	t.Helper()
	if tc.callback == 0 {
		require.Nil(t, run.callbackPod)
		return
	}
	pod := run.callbackPod
	require.Equal(t, corev1.PodFailed, pod.Status.Phase)
	require.Equal(t, tc.reason, pod.Status.Reason)
	require.Equal(t, tc.event.Args.Message, pod.Status.Message)
	require.Equal(t, run.before.Status.ContainerStatuses, pod.Status.ContainerStatuses)
	for _, kind := range []corev1.PodConditionType{corev1.ContainersReady, corev1.PodReady} {
		condition := refusalCondition(t, pod, kind)
		require.Equal(t, corev1.ConditionFalse, condition.Status, string(kind))
		require.True(t, condition.LastTransitionTime.Time.Equal(run.d.clock.Now()),
			"%s changed at %s, want %s", kind, condition.LastTransitionTime.Time, run.d.clock.Now())
	}
}

// checkPatch holds the one request that writes the refusal: a merge patch
// from the pod as read for a complete report, and a patch that tests the
// UID and resource version before it adds the three fields otherwise.
func (run *refusalRun) checkPatch(t *testing.T, tc patchPodRefusalRow) {
	t.Helper()
	if run.patch == nil {
		require.Nil(t, run.patchPod)
		return
	}
	require.Equal(t, run.before.UID, run.patchPod.UID)
	require.Equal(t, run.before.ResourceVersion, run.patchPod.ResourceVersion)
	data, err := run.patch.Data(run.patchPod)
	require.NoError(t, err)
	if tc.containers == "" {
		require.Equal(t, "application/json-patch+json", string(run.patch.Type()))
		want := []struct {
			Operation string `json:"op"`
			Path      string `json:"path"`
			Value     string `json:"value"`
		}{
			{"test", "/metadata/uid", string(run.before.UID)},
			{"test", "/metadata/resourceVersion", run.before.ResourceVersion},
			{"add", "/status/phase", "Failed"},
			{"add", "/status/reason", tc.reason},
			{"add", "/status/message", tc.event.Args.Message},
		}
		expected, err := json.Marshal(want)
		require.NoError(t, err)
		require.Equal(t, string(expected), string(data))
		return
	}
	require.Equal(t, "application/merge-patch+json", string(run.patch.Type()))
	want := run.podWithContainerReport(tc)
	expected, err := client.MergeFromWithOptions(run.before, client.MergeFromWithOptimisticLock{}).Data(want)
	require.NoError(t, err)
	require.Equal(t, string(expected), string(data))
}

// checkStored holds the pod as stored after the refusal: untouched after a
// refusal or a failed write, and otherwise changed in exactly the fields
// the row names.
func (run *refusalRun) checkStored(t *testing.T, tc patchPodRefusalRow) {
	t.Helper()
	after, err := run.d.getPod(t.Context(), run.name)
	if tc.stored == "missing" {
		require.EqualError(t, err, run.text(`replay: get pod {pod}: pods "{pod}" not found`))
		return
	}
	require.NoError(t, err)
	want := run.before.DeepCopy()
	switch tc.stored {
	case "unchanged":
	case "refusalOnly":
		want.Status.Phase, want.Status.Reason, want.Status.Message = corev1.PodFailed, tc.reason, tc.event.Args.Message
	case "complete", "overwritten":
		want = run.podWithContainerReport(tc)
	default:
		t.Fatalf("unknown stored kind %q", tc.stored)
	}
	if tc.stored != "unchanged" {
		require.NotEqual(t, run.before.ResourceVersion, after.ResourceVersion, "the write moves the resource version")
		want.ResourceVersion = after.ResourceVersion
	}
	// A stored time comes back in the local time zone. Compare the
	// instants in UTC so the test reads the same in every time zone.
	for _, pod := range []*corev1.Pod{want, after} {
		for i := range pod.Status.Conditions {
			condition := &pod.Status.Conditions[i]
			condition.LastProbeTime.Time = condition.LastProbeTime.Time.UTC()
			condition.LastTransitionTime.Time = condition.LastTransitionTime.Time.UTC()
		}
	}
	require.Equal(t, want, after)
}

func (run *refusalRun) podWithContainerReport(row patchPodRefusalRow) *corev1.Pod {
	want := run.before.DeepCopy()
	want.Status.Phase, want.Status.Reason, want.Status.Message = corev1.PodFailed, row.reason, row.event.Args.Message
	setPodCondition(want, corev1.ContainersReady, corev1.ConditionFalse, run.d.clock.Now())
	setPodCondition(want, corev1.PodReady, corev1.ConditionFalse, run.d.clock.Now())
	want.Status.ContainerStatuses = nil
	if row.containers == "overwrite" {
		want.Status.Reason, want.Status.Message = "ContainerReport", "container report"
		for i := range want.Status.Conditions {
			if want.Status.Conditions[i].Type == corev1.PodReady {
				want.Status.Conditions[i].Status = corev1.ConditionTrue
			}
		}
	}
	return want
}
