package inferenceservice

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/tests/integration/util"
)

type deleteTestFixtures struct {
	Namespace, Fixtures, MissingImage, ShellLessImage, ExitEnv, UnreadyEnv string
	PollSeconds                                                            float64
}

type caseKubelet struct {
	deleteTestFixtures
	client    client.Client
	binder    *util.PodBinder
	addresses map[types.UID]string
	nextIP    netip.Addr
}

func newCaseKubelet(settings deleteTestFixtures, c client.Client, cs kubernetes.Interface) *caseKubelet {
	return &caseKubelet{deleteTestFixtures: settings, client: c, binder: util.NewPodBinder(cs),
		addresses: make(map[types.UID]string), nextIP: netip.MustParseAddr("192.0.2.1")}
}

func (k *caseKubelet) start(parent context.Context) (context.Context, func() error) {
	ctx, cancel := context.WithCancelCause(parent)
	done := make(chan error, 1)
	go func() {
		err := k.run(ctx)
		if err != nil {
			cancel(fmt.Errorf("case kubelet stopped: %w", err))
		}
		done <- err
	}()
	return ctx, func() error {
		cancel(nil)
		return <-done
	}
}

func (k *caseKubelet) run(ctx context.Context) error {
	createNode := func() error {
		return k.client.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: util.SimNodeNames[0]}})
	}
	err := createNode()
	nodeReady := err == nil
	tick := time.NewTicker(time.Duration(k.PollSeconds * float64(time.Second)))
	defer tick.Stop()
	failures := 0
	for ctx.Err() == nil {
		switch {
		case err == nil:
			failures = 0
		case !util.IsTransientAPIError(err):
			return err
		default:
			failures++
			if failures == retry.DefaultRetry.Steps {
				return fmt.Errorf("%d consecutive attempts failed: %w", failures, err)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case now := <-tick.C:
			if nodeReady {
				err = k.step(ctx, now)
			} else {
				// This kubelet is the only creator of its node. The timed-out create may have succeeded.
				err = client.IgnoreAlreadyExists(createNode())
				nodeReady = err == nil
			}
		}
	}
	return nil
}

func (k *caseKubelet) step(ctx context.Context, now time.Time) error {
	var pods corev1.PodList
	if err := k.client.List(ctx, &pods, client.InNamespace(k.Namespace), client.HasLabels{constants.InferenceServicePodLabelKey}); err != nil {
		return err
	}
	sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
	for i := range pods.Items {
		err := k.advance(ctx, &pods.Items[i], now)
		if err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			return err
		}
	}
	if err := publishCaseEndpoints(ctx, k.client, k.Namespace, pods.Items); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return collectDeletedOwners(ctx, k.client, k.Namespace)
}

var caseEtcdTimeout = apierrors.NewInternalError(errors.New("etcdserver: request timed out"))

func TestCaseKubeletKeepsDriversRunningAfterOneTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test", UID: "pod-uid",
				Labels: map[string]string{constants.InferenceServicePodLabelKey: "service"}},
			Spec: corev1.PodSpec{NodeName: util.SimNodeNames[0]},
		}
		pods := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
		services := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.ServiceList{})
		c := fakeclient.New(t, fakeclient.WithObjects(pod), pods, services, fakeclient.FailingVerb(fakeclient.List, 1, caseEtcdTimeout).OnKind(&corev1.PodList{}))
		k := newCaseKubelet(deleteTestFixtures{Namespace: pod.Namespace, PollSeconds: 1}, c, nil)
		ctx, stop := k.start(t.Context())
		defer func() { require.NoError(t, stop()) }()
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, 1, pods.Count(), "the first pod list must time out")
		require.Zero(t, services.Count(), "the kubelet must wait for a pod list before publishing endpoints")
		time.Sleep(time.Second)
		synctest.Wait()
		require.NoError(t, context.Cause(ctx), "driver context canceled after one pod list timed out")
		require.Positive(t, services.Count(), "the next tick must reach the services")
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
		require.True(t, util.HasCondition(pod.Status.Conditions, corev1.PodReady, corev1.ConditionTrue),
			"the next tick must make the waiting pod ready")
	})
}

func TestCaseKubeletReportsConsecutiveTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var last error
		calls := 0
		limit := retry.DefaultRetry.Steps
		c := fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*autoscalingv2.HorizontalPodAutoscalerList); ok {
					calls++
					if calls != limit {
						last = fmt.Errorf("list %d: %w", calls, caseEtcdTimeout)
						return last
					}
				}
				return c.List(ctx, list, opts...)
			},
		}))
		ctx, cancel := context.WithTimeout(t.Context(), util.LongTimeout)
		defer cancel()
		err := newCaseKubelet(deleteTestFixtures{PollSeconds: 1}, c, nil).run(ctx)
		require.Equal(t, 2*limit, calls, "a successful step starts a fresh count")
		require.ErrorIs(t, err, last)
		require.ErrorContains(t, err, fmt.Sprintf("%d consecutive attempts", limit))
		require.Equal(t, time.Duration(calls)*time.Second, time.Since(start))
	})
}

func TestCaseKubeletReturnsPermanentErrorsAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		verb fakeclient.Verb
		kind any
		err  error
		wait time.Duration
	}{
		{"duplicate node on first create", fakeclient.Create, &corev1.Node{}, apierrors.NewAlreadyExists(corev1.Resource("nodes"), util.SimNodeNames[0]), 0},
		{"pod list denied", fakeclient.List, &corev1.PodList{}, apierrors.NewForbidden(corev1.Resource("pods"), "", errors.New("denied")), time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := fakeclient.CountingVerb(tc.verb).OnKind(tc.kind)
				c := fakeclient.New(t, calls, fakeclient.FailingVerb(tc.verb, fakeclient.EveryCall, tc.err).OnKind(tc.kind))
				ctx, cancel := context.WithTimeout(t.Context(), util.LongTimeout)
				defer cancel()
				start := time.Now()
				err := newCaseKubelet(deleteTestFixtures{PollSeconds: 1}, c, nil).run(ctx)
				require.ErrorIs(t, err, tc.err)
				require.Equal(t, 1, calls.Count())
				require.Equal(t, tc.wait, time.Since(start))
			})
		})
	}
}

func TestCaseKubeletRetriesAnAppliedNodeCreate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pods := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
		var replies []error
		c := fakeclient.New(t, pods, fakeclient.WithInterceptors(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				err := c.Create(ctx, obj, opts...)
				replies = append(replies, err)
				if err == nil {
					return caseEtcdTimeout
				}
				return err
			},
		}))
		ctx, stop := newCaseKubelet(deleteTestFixtures{PollSeconds: 1}, c, nil).start(t.Context())
		defer func() { require.NoError(t, stop()) }()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.NoError(t, context.Cause(ctx))
		require.Len(t, replies, 2)
		require.NoError(t, replies[0])
		require.True(t, apierrors.IsAlreadyExists(replies[1]))
		require.Positive(t, pods.Count(), "the kubelet must reach the pods after the node exists")
	})
}

func TestCaseKubeletStopsWhenNodeCreatesOrPodListsKeepTimingOut(t *testing.T) {
	for _, tc := range []struct {
		name string
		verb fakeclient.Verb
		kind any
	}{
		{"node create", fakeclient.Create, &corev1.Node{}},
		{"pod list", fakeclient.List, &corev1.PodList{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := fakeclient.CountingVerb(tc.verb).OnKind(tc.kind)
				failure := fakeclient.FailingVerb(tc.verb, fakeclient.EveryCall, caseEtcdTimeout).OnKind(tc.kind)
				c := fakeclient.New(t, calls, failure)
				ctx, cancel := context.WithTimeout(t.Context(), util.LongTimeout)
				defer cancel()
				err := newCaseKubelet(deleteTestFixtures{PollSeconds: 1}, c, nil).run(ctx)
				require.ErrorIs(t, err, caseEtcdTimeout)
				require.Equal(t, retry.DefaultRetry.Steps, calls.Count())
			})
		})
	}
}

// The kubelet reports PodReady when the containers and all readiness gates are ready.
// https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-readiness-gate
func (k *caseKubelet) advance(ctx context.Context, p *corev1.Pod, now time.Time) error {
	if !p.DeletionTimestamp.IsZero() {
		return reapExpiredPod(ctx, k.client, p, now)
	}
	if p.Spec.NodeName == "" {
		if len(p.Spec.SchedulingGates) != 0 {
			return nil
		}
		return k.binder.Bind(ctx, p.Namespace, p.Name, util.SimNodeNames[0])
	}
	next := p.DeepCopy()
	if next.Status.StartTime == nil {
		next.Status.StartTime = &metav1.Time{Time: now.Truncate(time.Second)}
	}
	if _, ok := k.addresses[p.UID]; !ok {
		k.addresses[p.UID] = k.nextIP.String()
		k.nextIP = k.nextIP.Next()
	}
	next.Status.PodIP = k.addresses[p.UID]
	next.Status.PodIPs = []corev1.PodIP{{IP: next.Status.PodIP}}
	next.Status.Phase = corev1.PodRunning
	next.Status.ContainerStatuses = nil
	containersReady := true
	for _, ctr := range p.Spec.Containers {
		status, err := k.containerStatus(ctx, p.Namespace, ctr, next.Status.StartTime.Time, now)
		if err != nil {
			return err
		}
		if status.State.Waiting != nil && status.RestartCount == 0 {
			next.Status.Phase = corev1.PodPending
		}
		next.Status.ContainerStatuses = append(next.Status.ContainerStatuses, status)
		containersReady = containersReady && status.Ready
	}
	publishCondition(next, corev1.ContainersReady, containersReady, now)
	ready := containersReady
	for _, gate := range p.Spec.ReadinessGates {
		ready = ready && util.HasCondition(p.Status.Conditions, gate.ConditionType, corev1.ConditionTrue)
	}
	publishCondition(next, corev1.PodReady, ready, now)
	if apiequality.Semantic.DeepEqual(p.Status, next.Status) {
		return nil
	}
	return k.client.Status().Update(ctx, next)
}

func publishCondition(p *corev1.Pod, kind corev1.PodConditionType, yes bool, now time.Time) {
	status := corev1.ConditionFalse
	if yes {
		status = corev1.ConditionTrue
	}
	condition := corev1.PodCondition{Type: kind, Status: status, LastTransitionTime: metav1.NewTime(now)}
	for i, c := range p.Status.Conditions {
		if c.Type == kind {
			if c.Status != status {
				p.Status.Conditions[i] = condition
			}
			return
		}
	}
	p.Status.Conditions = append(p.Status.Conditions, condition)
}

func (k *caseKubelet) containerStatus(ctx context.Context, ns string, ctr corev1.Container, born, now time.Time) (corev1.ContainerStatus, error) {
	s := corev1.ContainerStatus{Name: ctr.Name, Image: ctr.Image, Started: ptr.To(false)}
	values := map[string]string{}
	for _, env := range ctr.Env {
		values[env.Name] = env.Value
		if env.ValueFrom != nil && env.ValueFrom.ConfigMapKeyRef != nil {
			reference := env.ValueFrom.ConfigMapKeyRef
			var config corev1.ConfigMap
			err := k.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: reference.Name}, &config)
			if err != nil && !apierrors.IsNotFound(err) {
				return s, err
			}
			if _, exists := config.Data[reference.Key]; !exists && !ptr.Deref(reference.Optional, false) {
				s.State.Waiting = &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}
				return s, nil
			}
		}
	}
	if ctr.Image == k.MissingImage {
		s.State.Waiting = &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}
		return s, nil
	}
	delay, err := fixtureSeconds(values["TEST_STARTUP_DELAY"])
	if err != nil {
		return s, err
	}
	exitAfter, err := fixtureSeconds(values[k.ExitEnv])
	if err != nil {
		return s, err
	}
	if ctr.Image == k.ShellLessImage || exitAfter > 0 {
		lifetime := delay + exitAfter
		failure := corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}
		if ctr.Image == k.ShellLessImage {
			lifetime = 0
			failure = corev1.ContainerStateTerminated{ExitCode: 128, Reason: "StartError"}
		}
		born = caseContainerRestarts(&s, born, now, lifetime, failure)
		if s.State.Waiting != nil {
			return s, nil
		}
	}
	s.State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(born)}
	started := caseProbeDelay(ctr.StartupProbe, delay)
	ready := caseProbeDelay(ctr.ReadinessProbe, max(delay, started))
	s.Started = ptr.To(!now.Before(born.Add(started)))
	s.Ready = *s.Started && !now.Before(born.Add(ready))
	if s.Ready && values[k.UnreadyEnv] != "" {
		s.Ready, err = readyWithSwitch(ctr.ReadinessProbe, k.UnreadyEnv)
	}
	return s, err
}

// Only the fixture's shell probe reads the switch. A running container
// without a readiness probe is ready as soon as startup succeeds.
func readyWithSwitch(probe *corev1.Probe, name string) (bool, error) {
	if probe == nil {
		return true, nil
	}
	var command []string
	if probe.Exec != nil {
		command = probe.Exec.Command
	}
	if len(command) == 3 && command[0] == "sh" && command[1] == "-c" {
		terms := strings.Split(command[2], " && ")
		if terms[0] == `[ -z "$`+name+`" ]` && !strings.ContainsAny(strings.Join(terms[1:], " "), "|;&\r\n") {
			return false, nil
		}
	}
	return false, fmt.Errorf("cannot determine whether the container's readiness probe checks %s", name)
}

func TestCaseReadinessUsesTheContainersProbe(t *testing.T) {
	k := caseKubelet{deleteTestFixtures: deleteTestFixtures{UnreadyEnv: "TEST_UNREADY"}}
	now := time.Unix(100, 0)
	shell := func(script string) *corev1.Probe {
		return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"sh", "-c", script}}}, PeriodSeconds: 1, SuccessThreshold: 1}
	}
	for _, tc := range []struct {
		name               string
		probe              *corev1.Probe
		ready, unsupported bool
	}{
		{name: "no probe", ready: true},
		{name: "probe checks the switch", probe: shell(`[ -z "$TEST_UNREADY" ] && true`)},
		{name: "unknown command", probe: shell("true"), unsupported: true},
		{name: "probe can succeed with the switch set", probe: shell(`[ -z "$TEST_UNREADY" ] && true || true`), unsupported: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctr := corev1.Container{Image: "example", Env: []corev1.EnvVar{{Name: k.UnreadyEnv, Value: "1"}}, ReadinessProbe: tc.probe}
			s, err := k.containerStatus(t.Context(), "", ctr, now, now)
			if tc.unsupported {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.ready, s.Ready)
		})
	}
}

// Startup and readiness follow the probe periods on the admitted pod.
// https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/
func caseProbeDelay(probe *corev1.Probe, available time.Duration) time.Duration {
	if probe == nil {
		return 0
	}
	period := time.Duration(probe.PeriodSeconds) * time.Second
	first := max(available, time.Duration(probe.InitialDelaySeconds)*time.Second)
	ticks := (first + period - 1) / period
	return (ticks + time.Duration(probe.SuccessThreshold-1)) * period
}

func fixtureSeconds(value string) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds < 0 {
		return 0, fmt.Errorf("invalid runner delay %q", value)
	}
	return time.Duration(seconds) * time.Second, nil
}

// The default kubelet restarts failed containers with exponential backoff from
// ten seconds to five minutes. https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#container-restarts
func caseContainerRestarts(s *corev1.ContainerStatus, born, now time.Time, lifetime time.Duration, failure corev1.ContainerStateTerminated) time.Time {
	var delay time.Duration
	for ended := born.Add(lifetime); !now.Before(ended); ended = born.Add(lifetime) {
		if lifetime > 0 {
			failure.StartedAt = metav1.NewTime(born)
		}
		failure.FinishedAt = metav1.NewTime(ended)
		s.LastTerminationState.Terminated = &failure
		if now.Before(ended.Add(delay)) {
			s.State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
			return born
		}
		s.RestartCount++
		born = ended.Add(delay)
		delay = max(10*time.Second, min(2*delay, 5*time.Minute))
	}
	return born
}
