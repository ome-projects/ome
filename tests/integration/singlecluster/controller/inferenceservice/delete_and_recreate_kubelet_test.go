package inferenceservice

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type deleteTestFixtures struct {
	Namespace, Fixtures, MissingImage, ShellLessImage, ExitEnv, UnreadyEnv string
	PollSeconds                                                            float64
}

type caseKubelet struct {
	deleteTestFixtures
	client client.Client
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
