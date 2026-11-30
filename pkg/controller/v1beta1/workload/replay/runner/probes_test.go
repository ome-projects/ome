package runner

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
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
