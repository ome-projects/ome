package runner

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestAdmitReadinessProbes(t *testing.T) {
	exec := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"false"}}}}
	get := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(8080)}}}
	tests := []struct {
		name string
		// wantError names the refused field. wantTimeout is the timeout the
		// admitted pod carries. The API server refuses any other shape.
		probe       *corev1.Probe
		wantError   string
		wantTimeout int32
	}{
		{name: "one action passes", probe: exec.DeepCopy(), wantTimeout: 1},
		{name: "no action is refused", probe: &corev1.Probe{PeriodSeconds: 2}, wantError: "readinessProbe"},
		{name: "two actions are refused", probe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
			Exec: exec.ProbeHandler.Exec, HTTPGet: get.ProbeHandler.HTTPGet,
		}}, wantError: "readinessProbe"},
		{name: "an unset timeout reads as one second", probe: get.DeepCopy(), wantTimeout: 1},
		{name: "a set timeout stays", probe: &corev1.Probe{
			ProbeHandler: exec.ProbeHandler, TimeoutSeconds: 5,
		}, wantTimeout: 5},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "only", ReadinessProbe: tc.probe},
			}}}
			err := AdmitReadinessProbes(pod)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Same(t, tc.probe, pod.Spec.Containers[0].ReadinessProbe)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, tc.wantTimeout, pod.Spec.Containers[0].ReadinessProbe.TimeoutSeconds)
		})
	}
}

func TestAdmitReadinessProbesKeepsTheAuthoredProbe(t *testing.T) {
	probe := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Port: intstr.FromInt32(8080)},
	}}
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: "first", ReadinessProbe: probe},
		{Name: "second", ReadinessProbe: &corev1.Probe{}},
	}}}
	require.ErrorContains(t, AdmitReadinessProbes(pod), "readinessProbe")
	require.Same(t, probe, pod.Spec.Containers[0].ReadinessProbe)
	require.Zero(t, probe.TimeoutSeconds)
	pod.Spec.Containers[1].ReadinessProbe = nil
	require.NoError(t, AdmitReadinessProbes(pod))
	require.EqualValues(t, 1, pod.Spec.Containers[0].ReadinessProbe.TimeoutSeconds)
	require.Zero(t, probe.TimeoutSeconds)
}

type probeActions struct {
	exec, httpGet, tcpSocket, grpc bool
}

func (actions probeActions) readinessProbe() *corev1.Probe {
	probe := &corev1.Probe{}
	if actions.exec {
		probe.Exec = &corev1.ExecAction{Command: []string{"check"}}
	}
	if actions.httpGet {
		probe.HTTPGet = &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(8080)}
	}
	if actions.tcpSocket {
		probe.TCPSocket = &corev1.TCPSocketAction{Port: intstr.FromInt32(8080)}
	}
	if actions.grpc {
		probe.GRPC = &corev1.GRPCAction{Port: 8080}
	}
	return probe
}

func TestAdmitReadinessProbesEveryActionCombination(t *testing.T) {
	const refused = `Pod "pod-a" is invalid: spec.containers[0].readinessProbe: Invalid value: "": must name exactly one action`
	tests := []struct {
		name        string
		actions     probeActions
		wantRefused bool
	}{
		{name: "no action is refused", wantRefused: true},
		{name: "exec alone passes", actions: probeActions{exec: true}},
		{name: "http get alone passes", actions: probeActions{httpGet: true}},
		{name: "tcp socket alone passes", actions: probeActions{tcpSocket: true}},
		{name: "grpc alone passes", actions: probeActions{grpc: true}},
		{name: "exec and http get are refused", actions: probeActions{exec: true, httpGet: true}, wantRefused: true},
		{name: "exec and tcp socket are refused", actions: probeActions{exec: true, tcpSocket: true}, wantRefused: true},
		{name: "exec and grpc are refused", actions: probeActions{exec: true, grpc: true}, wantRefused: true},
		{name: "http get and tcp socket are refused", actions: probeActions{httpGet: true, tcpSocket: true}, wantRefused: true},
		{name: "http get and grpc are refused", actions: probeActions{httpGet: true, grpc: true}, wantRefused: true},
		{name: "tcp socket and grpc are refused", actions: probeActions{tcpSocket: true, grpc: true}, wantRefused: true},
		{name: "exec http get and tcp socket are refused", actions: probeActions{exec: true, httpGet: true, tcpSocket: true}, wantRefused: true},
		{name: "exec http get and grpc are refused", actions: probeActions{exec: true, httpGet: true, grpc: true}, wantRefused: true},
		{name: "exec tcp socket and grpc are refused", actions: probeActions{exec: true, tcpSocket: true, grpc: true}, wantRefused: true},
		{name: "http get tcp socket and grpc are refused", actions: probeActions{httpGet: true, tcpSocket: true, grpc: true}, wantRefused: true},
		{name: "all four actions are refused", actions: probeActions{exec: true, httpGet: true, tcpSocket: true, grpc: true}, wantRefused: true},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			probe := testCase.actions.readinessProbe()
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "pod-a"},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "only", ReadinessProbe: probe}}},
			}
			admissionError := AdmitReadinessProbes(pod)
			if testCase.wantRefused {
				require.EqualError(t, admissionError, refused)
				require.True(t, apierrors.IsInvalid(admissionError))
				require.Same(t, probe, pod.Spec.Containers[0].ReadinessProbe)
				require.Zero(t, probe.TimeoutSeconds)
				return
			}
			require.NoError(t, admissionError)
			require.NotSame(t, probe, pod.Spec.Containers[0].ReadinessProbe)
			require.EqualValues(t, 1, pod.Spec.Containers[0].ReadinessProbe.TimeoutSeconds)
			require.Zero(t, probe.TimeoutSeconds)
		})
	}
}

func TestAdmitReadinessProbesRefusalNamesEveryBadContainerInOrder(t *testing.T) {
	valid := func() *corev1.Probe { return (probeActions{exec: true}).readinessProbe() }
	invalid := func() *corev1.Probe { return (probeActions{}).readinessProbe() }
	twoActions := func() *corev1.Probe { return (probeActions{exec: true, grpc: true}).readinessProbe() }
	tests := []struct {
		name       string
		podName    string
		probes     []*corev1.Probe
		wantError  string
		wantFields []string
	}{
		{
			name: "an unnamed pod is named as empty", probes: []*corev1.Probe{invalid()},
			wantError:  `Pod "" is invalid: spec.containers[0].readinessProbe: Invalid value: "": must name exactly one action`,
			wantFields: []string{"spec.containers[0].readinessProbe"},
		},
		{
			name: "the field carries the container index", podName: "pod-a",
			probes:     []*corev1.Probe{nil, valid(), invalid()},
			wantError:  `Pod "pod-a" is invalid: spec.containers[2].readinessProbe: Invalid value: "": must name exactly one action`,
			wantFields: []string{"spec.containers[2].readinessProbe"},
		},
		{
			name: "two bad containers are both named in order", podName: "pod-a",
			probes:     []*corev1.Probe{invalid(), nil, twoActions()},
			wantError:  `Pod "pod-a" is invalid: [spec.containers[0].readinessProbe: Invalid value: "": must name exactly one action, spec.containers[2].readinessProbe: Invalid value: "": must name exactly one action]`,
			wantFields: []string{"spec.containers[0].readinessProbe", "spec.containers[2].readinessProbe"},
		},
		{
			name: "a bad container after a good one still refuses the pod", podName: "pod-b",
			probes:     []*corev1.Probe{valid(), invalid(), valid()},
			wantError:  `Pod "pod-b" is invalid: spec.containers[1].readinessProbe: Invalid value: "": must name exactly one action`,
			wantFields: []string{"spec.containers[1].readinessProbe"},
		},
		{
			name: "three bad containers are all named in order", podName: "pod-a",
			probes:     []*corev1.Probe{twoActions(), invalid(), twoActions()},
			wantError:  `Pod "pod-a" is invalid: [spec.containers[0].readinessProbe: Invalid value: "": must name exactly one action, spec.containers[1].readinessProbe: Invalid value: "": must name exactly one action, spec.containers[2].readinessProbe: Invalid value: "": must name exactly one action]`,
			wantFields: []string{"spec.containers[0].readinessProbe", "spec.containers[1].readinessProbe", "spec.containers[2].readinessProbe"},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			containers := make([]corev1.Container, len(testCase.probes))
			for index, probe := range testCase.probes {
				containers[index] = corev1.Container{ReadinessProbe: probe}
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: testCase.podName},
				Spec:       corev1.PodSpec{Containers: containers},
			}
			admissionError := AdmitReadinessProbes(pod)
			require.EqualError(t, admissionError, testCase.wantError)
			require.True(t, apierrors.IsInvalid(admissionError))
			status, hasStatus := admissionError.(apierrors.APIStatus)
			require.True(t, hasStatus)
			got := status.Status()
			require.Equal(t, metav1.StatusFailure, got.Status)
			require.Equal(t, metav1.StatusReasonInvalid, got.Reason)
			require.EqualValues(t, 422, got.Code)
			require.NotNil(t, got.Details)
			require.Equal(t, testCase.podName, got.Details.Name)
			require.Empty(t, got.Details.Group)
			require.Equal(t, "Pod", got.Details.Kind)
			require.Len(t, got.Details.Causes, len(testCase.wantFields))
			for index, field := range testCase.wantFields {
				require.Equal(t, metav1.CauseTypeFieldValueInvalid, got.Details.Causes[index].Type)
				require.Equal(t, `Invalid value: "": must name exactly one action`, got.Details.Causes[index].Message)
				require.Equal(t, field, got.Details.Causes[index].Field)
			}
			for index, probe := range testCase.probes {
				if probe == nil {
					require.Nil(t, pod.Spec.Containers[index].ReadinessProbe)
					continue
				}
				require.Same(t, probe, pod.Spec.Containers[index].ReadinessProbe)
				require.Zero(t, probe.TimeoutSeconds)
			}
		})
	}
}

func TestAdmitReadinessProbesTimeoutValues(t *testing.T) {
	tests := []struct {
		name        string
		timeout     int32
		wantTimeout int32
		wantCopy    bool
	}{
		{name: "a timeout of minus two stays", timeout: -2, wantTimeout: -2},
		{name: "a timeout of minus one stays", timeout: -1, wantTimeout: -1},
		{name: "an unset timeout reads as one second on a copy", timeout: 0, wantTimeout: 1, wantCopy: true},
		{name: "a timeout of one second stays on the authored probe", timeout: 1, wantTimeout: 1},
		{name: "a timeout of two seconds stays", timeout: 2, wantTimeout: 2},
		{name: "a timeout of five seconds stays", timeout: 5, wantTimeout: 5},
		{name: "a timeout of an hour stays", timeout: 3600, wantTimeout: 3600},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			probe := (probeActions{httpGet: true}).readinessProbe()
			probe.TimeoutSeconds = testCase.timeout
			probe.InitialDelaySeconds = 3
			probe.PeriodSeconds = 7
			probe.SuccessThreshold = 2
			probe.FailureThreshold = 4
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "only", ReadinessProbe: probe},
			}}}
			require.NoError(t, AdmitReadinessProbes(pod))
			got := pod.Spec.Containers[0].ReadinessProbe
			if testCase.wantCopy {
				require.NotSame(t, probe, got)
			} else {
				require.Same(t, probe, got)
			}
			require.Equal(t, testCase.wantTimeout, got.TimeoutSeconds)
			require.Equal(t, testCase.timeout, probe.TimeoutSeconds)
			require.EqualValues(t, 3, got.InitialDelaySeconds)
			require.EqualValues(t, 7, got.PeriodSeconds)
			require.EqualValues(t, 2, got.SuccessThreshold)
			require.EqualValues(t, 4, got.FailureThreshold)
			require.Equal(t, probe.HTTPGet, got.HTTPGet)
		})
	}
}

func TestAdmitReadinessProbesContainerShapes(t *testing.T) {
	withTimeout := func(timeout int32) *corev1.Probe {
		probe := (probeActions{exec: true}).readinessProbe()
		probe.TimeoutSeconds = timeout
		return probe
	}
	tests := []struct {
		name         string
		containers   []corev1.Container
		wantTimeouts []int32
		wantCopies   []bool
	}{
		{name: "a pod with no containers passes"},
		{name: "a pod with an empty container list passes", containers: []corev1.Container{}},
		{
			name:       "a container with no readiness probe passes",
			containers: []corev1.Container{{Name: "only"}},
		},
		{
			name:       "containers with no readiness probes pass",
			containers: []corev1.Container{{Name: "first"}, {Name: "second"}, {Name: "third"}},
		},
		{
			name: "each container keeps its own timeout decision",
			containers: []corev1.Container{
				{Name: "first", ReadinessProbe: withTimeout(0)},
				{Name: "second"},
				{Name: "third", ReadinessProbe: withTimeout(5)},
				{Name: "fourth", ReadinessProbe: withTimeout(-1)},
				{Name: "fifth", ReadinessProbe: withTimeout(0)},
			},
			wantTimeouts: []int32{1, 0, 5, -1, 1},
			wantCopies:   []bool{true, false, false, false, true},
		},
		{
			name: "every unset timeout in the pod reads as one second",
			containers: []corev1.Container{
				{Name: "first", ReadinessProbe: withTimeout(0)},
				{Name: "second", ReadinessProbe: withTimeout(0)},
				{Name: "third", ReadinessProbe: withTimeout(0)},
			},
			wantTimeouts: []int32{1, 1, 1},
			wantCopies:   []bool{true, true, true},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			authored := make([]*corev1.Probe, len(testCase.containers))
			for index := range testCase.containers {
				authored[index] = testCase.containers[index].ReadinessProbe
			}
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: testCase.containers}}
			require.NoError(t, AdmitReadinessProbes(pod))
			require.Len(t, pod.Spec.Containers, len(testCase.containers))
			for index, probe := range authored {
				got := pod.Spec.Containers[index].ReadinessProbe
				if probe == nil {
					require.Nil(t, got)
					continue
				}
				require.Equal(t, testCase.wantTimeouts[index], got.TimeoutSeconds)
				if testCase.wantCopies[index] {
					require.NotSame(t, probe, got)
					require.Zero(t, probe.TimeoutSeconds)
				} else {
					require.Same(t, probe, got)
				}
			}
		})
	}
}

func TestAdmitReadinessProbesCopySharesNothingWithTheAuthoredProbe(t *testing.T) {
	grace := int64(9)
	probe := &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path: "/ready", Port: intstr.FromString("health"), Host: "example.com",
			Scheme:      corev1.URISchemeHTTPS,
			HTTPHeaders: []corev1.HTTPHeader{{Name: "X-Check", Value: "ready"}},
		}},
		InitialDelaySeconds: 3, PeriodSeconds: 7, SuccessThreshold: 2, FailureThreshold: 4,
		TerminationGracePeriodSeconds: &grace,
	}
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: "first", Image: "example-image", ReadinessProbe: probe},
		{Name: "second", ReadinessProbe: probe},
	}}}
	require.NoError(t, AdmitReadinessProbes(pod))
	first := pod.Spec.Containers[0].ReadinessProbe
	second := pod.Spec.Containers[1].ReadinessProbe
	require.NotSame(t, probe, first)
	require.NotSame(t, probe, second)
	require.NotSame(t, first, second)
	require.Equal(t, "example-image", pod.Spec.Containers[0].Image)
	for _, got := range []*corev1.Probe{first, second} {
		require.EqualValues(t, 1, got.TimeoutSeconds)
		require.Equal(t, probe.HTTPGet, got.HTTPGet)
		require.NotSame(t, probe.HTTPGet, got.HTTPGet)
		require.NotSame(t, probe.TerminationGracePeriodSeconds, got.TerminationGracePeriodSeconds)
		require.EqualValues(t, 9, *got.TerminationGracePeriodSeconds)
		require.EqualValues(t, 3, got.InitialDelaySeconds)
		require.EqualValues(t, 7, got.PeriodSeconds)
		require.EqualValues(t, 2, got.SuccessThreshold)
		require.EqualValues(t, 4, got.FailureThreshold)
	}
	first.HTTPGet.Path = "/changed"
	first.HTTPGet.HTTPHeaders[0].Value = "changed"
	*first.TerminationGracePeriodSeconds = 11
	require.Equal(t, "/ready", probe.HTTPGet.Path)
	require.Equal(t, "ready", probe.HTTPGet.HTTPHeaders[0].Value)
	require.EqualValues(t, 9, *probe.TerminationGracePeriodSeconds)
	require.Zero(t, probe.TimeoutSeconds)
	require.Equal(t, "/ready", second.HTTPGet.Path)
}

func TestAdmitReadinessProbesLeavesOtherProbesAndContainerKindsAlone(t *testing.T) {
	readiness := (probeActions{exec: true}).readinessProbe()
	liveness := (probeActions{}).readinessProbe()
	startup := (probeActions{exec: true, httpGet: true}).readinessProbe()
	initReadiness := (probeActions{}).readinessProbe()
	ephemeralReadiness := (probeActions{exec: true, httpGet: true, tcpSocket: true, grpc: true}).readinessProbe()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-a", Labels: map[string]string{"app": "example"}},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "only", ReadinessProbe: readiness,
				LivenessProbe: liveness, StartupProbe: startup,
			}},
			InitContainers: []corev1.Container{{
				Name: "setup", ReadinessProbe: initReadiness,
			}},
			EphemeralContainers: []corev1.EphemeralContainer{{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name: "debug", ReadinessProbe: ephemeralReadiness,
				},
			}},
		},
	}
	require.NoError(t, AdmitReadinessProbes(pod))
	require.Equal(t, "pod-a", pod.Name)
	require.Equal(t, map[string]string{"app": "example"}, pod.Labels)
	require.NotSame(t, readiness, pod.Spec.Containers[0].ReadinessProbe)
	require.EqualValues(t, 1, pod.Spec.Containers[0].ReadinessProbe.TimeoutSeconds)
	require.Same(t, liveness, pod.Spec.Containers[0].LivenessProbe)
	require.Same(t, startup, pod.Spec.Containers[0].StartupProbe)
	require.Same(t, initReadiness, pod.Spec.InitContainers[0].ReadinessProbe)
	require.Same(t, ephemeralReadiness, pod.Spec.EphemeralContainers[0].ReadinessProbe)
	for _, probe := range []*corev1.Probe{readiness, liveness, startup, initReadiness, ephemeralReadiness} {
		require.Zero(t, probe.TimeoutSeconds)
	}
}

func TestAdmitReadinessProbesKeepsActionDataOnSeparateCopies(t *testing.T) {
	service := "health"
	tests := []struct {
		name   string
		action corev1.ProbeHandler
		edit   func(*corev1.Probe)
	}{
		{
			name:   "command",
			action: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"check", "ready"}}},
			edit:   func(probe *corev1.Probe) { probe.Exec.Command[1] = "other" },
		},
		{
			name:   "TCP socket",
			action: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("health")}},
			edit:   func(probe *corev1.Probe) { probe.TCPSocket.Port = intstr.FromString("other") },
		},
		{
			name:   "gRPC service",
			action: corev1.ProbeHandler{GRPC: &corev1.GRPCAction{Port: 8080, Service: &service}},
			edit:   func(probe *corev1.Probe) { *probe.GRPC.Service = "other" },
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			authored := &corev1.Probe{ProbeHandler: testCase.action}
			original := authored.DeepCopy()
			want := authored.DeepCopy()
			want.TimeoutSeconds = 1
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{ReadinessProbe: authored}, {ReadinessProbe: authored},
			}}}

			require.NoError(t, AdmitReadinessProbes(pod))
			first := pod.Spec.Containers[0].ReadinessProbe
			second := pod.Spec.Containers[1].ReadinessProbe
			require.Equal(t, want, first)
			require.Equal(t, want, second)
			testCase.edit(first)
			require.Equal(t, original, authored)
			require.Equal(t, want, second)
		})
	}
}
