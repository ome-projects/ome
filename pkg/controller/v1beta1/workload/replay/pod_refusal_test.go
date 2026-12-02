package replay

import (
	"context"
	"fmt"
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
