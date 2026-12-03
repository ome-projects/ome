package pod

import (
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func makePod(annos map[string]string, containers ...v1.Container) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Annotations: annos},
		Spec:       v1.PodSpec{Containers: containers},
	}
}

func defaultContainer() v1.Container {
	return v1.Container{Name: DefaultContainerName}
}

// =========================================================================
// SHM
// =========================================================================

func TestShmInjector_NoAnnotation_NoOp(t *testing.T) {
	pod := makePod(nil, defaultContainer())
	assert.NoError(t, injectShm(pod))
	assert.Empty(t, pod.Spec.Volumes)
	assert.Empty(t, pod.Spec.Containers[0].VolumeMounts)
}

func TestShmInjector_DefaultProfile_AddsVolumeAndMount(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeShmProfileAnnotationKey: "default",
	}, defaultContainer())
	assert.NoError(t, injectShm(pod))
	assert.Len(t, pod.Spec.Volumes, 1)
	assert.Equal(t, DshmVolumeName, pod.Spec.Volumes[0].Name)
	assert.Equal(t, v1.StorageMediumMemory, pod.Spec.Volumes[0].EmptyDir.Medium)
	assert.Nil(t, pod.Spec.Volumes[0].EmptyDir.SizeLimit, "default profile must not set SizeLimit")
	assert.Len(t, pod.Spec.Containers[0].VolumeMounts, 1)
	assert.Equal(t, "/dev/shm", pod.Spec.Containers[0].VolumeMounts[0].MountPath)
}

func TestShmInjector_UnknownProfile_Errors(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeShmProfileAnnotationKey: "bogus",
	}, defaultContainer())
	err := injectShm(pod)
	assert.Error(t, err)
}

func TestShmInjector_ExistingVolumeNotDuplicated(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeShmProfileAnnotationKey: "default",
	}, defaultContainer())
	pod.Spec.Volumes = []v1.Volume{
		{Name: DshmVolumeName, VolumeSource: v1.VolumeSource{
			EmptyDir: &v1.EmptyDirVolumeSource{},
		}},
	}
	pod.Spec.Containers[0].VolumeMounts = []v1.VolumeMount{
		{Name: DshmVolumeName, MountPath: "/dev/shm"},
	}
	assert.NoError(t, injectShm(pod))
	assert.Len(t, pod.Spec.Volumes, 1, "should not duplicate dshm volume")
	assert.Len(t, pod.Spec.Containers[0].VolumeMounts, 1, "should not duplicate dshm mount")
}

func TestShmInjector_TargetContainerMissing_NoOp(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeShmProfileAnnotationKey:    "default",
		constants.RuntimeContainerNameAnnotationKey: "missing",
	}, defaultContainer())
	assert.NoError(t, injectShm(pod))
	assert.Empty(t, pod.Spec.Volumes, "no work if target container is absent")
}

// =========================================================================
// PROBE
// =========================================================================

func TestProbeInjector_NoAnnotation_NoOp(t *testing.T) {
	pod := makePod(nil, defaultContainer())
	assert.NoError(t, injectProbes(pod, shippedRuntimeProfiles(t)))
	assert.Nil(t, pod.Spec.Containers[0].ReadinessProbe)
	assert.Nil(t, pod.Spec.Containers[0].LivenessProbe)
	assert.Nil(t, pod.Spec.Containers[0].StartupProbe)
}

func TestProbeInjector_SglangHttp_DefaultPort(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "sglang-http",
	}, defaultContainer())
	assert.NoError(t, injectProbes(pod, shippedRuntimeProfiles(t)))
	c := pod.Spec.Containers[0]
	for _, probe := range []*v1.Probe{c.ReadinessProbe, c.LivenessProbe, c.StartupProbe} {
		if assert.NotNil(t, probe) {
			assert.Equal(t, "/health", probe.HTTPGet.Path)
			assert.Equal(t, intstr.FromInt32(shippedRuntimeProfiles(t).DefaultPort), probe.HTTPGet.Port)
		}
	}
}

func TestProbeInjector_PortOverride(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "sglang-http",
		constants.RuntimeProbePortAnnotationKey:    "8080",
	}, defaultContainer())
	assert.NoError(t, injectProbes(pod, shippedRuntimeProfiles(t)))
	assert.Equal(t, intstr.FromInt32(8080), pod.Spec.Containers[0].ReadinessProbe.HTTPGet.Port)
}

func TestProbeInjector_InvalidPort_Errors(t *testing.T) {
	for _, bad := range []string{"abc", "0", "70000", "-1"} {
		pod := makePod(map[string]string{
			constants.RuntimeProbeProfileAnnotationKey: "sglang-http",
			constants.RuntimeProbePortAnnotationKey:    bad,
		}, defaultContainer())
		assert.Error(t, injectProbes(pod, shippedRuntimeProfiles(t)), "port=%q should error", bad)
	}
}

func TestProbeInjector_DoesNotOverrideExistingProbe(t *testing.T) {
	existing := &v1.Probe{ProbeHandler: v1.ProbeHandler{
		HTTPGet: &v1.HTTPGetAction{Path: "/custom", Port: intstr.FromInt32(9999)},
	}}
	c := defaultContainer()
	c.ReadinessProbe = existing
	pod := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "sglang-http",
	}, c)
	assert.NoError(t, injectProbes(pod, shippedRuntimeProfiles(t)))
	got := pod.Spec.Containers[0].ReadinessProbe
	assert.Equal(t, "/custom", got.HTTPGet.Path, "existing readinessProbe must not be overwritten")
	assert.NotNil(t, pod.Spec.Containers[0].LivenessProbe, "missing liveness still gets injected")
}

func TestProbeInjector_UnknownProfile_Errors(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "bogus",
	}, defaultContainer())
	assert.Error(t, injectProbes(pod, shippedRuntimeProfiles(t)))
}

// =========================================================================
// OBSERVABILITY
// =========================================================================

func TestObservabilityInjector_NoAnnotation_NoOp(t *testing.T) {
	pod := makePod(nil, defaultContainer())
	assert.NoError(t, injectObservability(pod, shippedRuntimeProfiles(t)))
	assert.Empty(t, pod.Annotations)
}

func TestObservabilityInjector_PrometheusProfile_SetsAnnotations(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
		constants.RuntimeObservabilityPortAnnotationKey:    "8080",
	}, defaultContainer())
	assert.NoError(t, injectObservability(pod, shippedRuntimeProfiles(t)))
	assert.Equal(t, "true", pod.Annotations[constants.PrometheusScrapeAnnotationKey])
	assert.Equal(t, "8080", pod.Annotations[constants.PrometheusPortAnnotationKey])
	assert.Equal(t, "/metrics", pod.Annotations[constants.PrometheusPathAnnotationKey])
}

func TestObservabilityInjector_DefaultPort(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
	}, defaultContainer())
	assert.NoError(t, injectObservability(pod, shippedRuntimeProfiles(t)))
	assert.Equal(t, strconv.Itoa(int(shippedRuntimeProfiles(t).DefaultPort)), pod.Annotations[constants.PrometheusPortAnnotationKey])
}

func TestObservabilityInjector_DoesNotOverrideExisting(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
		constants.PrometheusPortAnnotationKey:              "9999", // operator-set
	}, defaultContainer())
	assert.NoError(t, injectObservability(pod, shippedRuntimeProfiles(t)))
	assert.Equal(t, "9999", pod.Annotations[constants.PrometheusPortAnnotationKey],
		"operator-set port must be preserved")
}

func TestObservabilityInjector_UnknownProfile_Errors(t *testing.T) {
	pod := makePod(map[string]string{
		constants.RuntimeObservabilityProfileAnnotationKey: "bogus",
	}, defaultContainer())
	assert.Error(t, injectObservability(pod, shippedRuntimeProfiles(t)))
}

// The configuration supplies probe timings and the default serving port.

func TestMutate_ProbeTimingsAndDefaultPortComeFromTheConfigMap(t *testing.T) {
	configMap := &v1.ConfigMap{Data: map[string]string{"runtimeProfiles": `{
  "defaultPort": 7000,
  "probes": {
    "readiness": {"initialDelaySeconds": 1, "periodSeconds": 2, "timeoutSeconds": 3, "failureThreshold": 4, "successThreshold": 1},
    "liveness": {"periodSeconds": 5, "timeoutSeconds": 6, "failureThreshold": 7},
    "startup": {"initialDelaySeconds": 8, "periodSeconds": 9, "timeoutSeconds": 10, "failureThreshold": 11}
  }
}`}}
	pod := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey:         "sglang-http",
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
	}, defaultContainer())

	require.NoError(t, (&Mutator{Client: fakeclient.New(t)}).mutate(pod, configMap))

	c := pod.Spec.Containers[0]
	assert.Equal(t, intstr.FromInt32(7000), c.ReadinessProbe.HTTPGet.Port, "the probe port is the ConfigMap's default port")
	assert.Equal(t, int32(2), c.ReadinessProbe.PeriodSeconds)
	assert.Equal(t, int32(7), c.LivenessProbe.FailureThreshold)
	assert.Equal(t, int32(11), c.StartupProbe.FailureThreshold)
	assert.Equal(t, "7000", pod.Annotations[constants.PrometheusPortAnnotationKey], "the scrape port is the ConfigMap's default port")
}

func TestInjectProbes_AbsentBlockInjectsNothingButStillRefusesABadPort(t *testing.T) {
	pod := makePod(map[string]string{constants.RuntimeProbeProfileAnnotationKey: "sglang-http"}, defaultContainer())
	require.NoError(t, injectProbes(pod, nil))
	assert.Nil(t, pod.Spec.Containers[0].ReadinessProbe, "no timings, no probes")

	withPort := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "sglang-http",
		constants.RuntimeProbePortAnnotationKey:    "8080",
	}, defaultContainer())
	require.NoError(t, injectProbes(withPort, nil))
	assert.Nil(t, withPort.Spec.Containers[0].ReadinessProbe, "a port alone does not give the timings")

	badPort := makePod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "sglang-http",
		constants.RuntimeProbePortAnnotationKey:    "not-a-number",
	}, defaultContainer())
	assert.Error(t, injectProbes(badPort, nil), "the pod's own annotation is checked whatever the ConfigMap holds")
}

func TestInjectObservability_AbsentBlockServesOnlyPodsThatNameAPort(t *testing.T) {
	unnamed := makePod(map[string]string{constants.RuntimeObservabilityProfileAnnotationKey: "prometheus"}, defaultContainer())
	require.NoError(t, injectObservability(unnamed, nil))
	assert.NotContains(t, unnamed.Annotations, constants.PrometheusScrapeAnnotationKey, "no default port, no scrape annotations")

	named := makePod(map[string]string{
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
		constants.RuntimeObservabilityPortAnnotationKey:    "9090",
	}, defaultContainer())
	require.NoError(t, injectObservability(named, nil))
	assert.Equal(t, "9090", named.Annotations[constants.PrometheusPortAnnotationKey])
	assert.Equal(t, "/metrics", named.Annotations[constants.PrometheusPathAnnotationKey])
}

func TestInjectProbes_BlockWithoutADefaultPortInjectsNothingForAnUnnamedPort(t *testing.T) {
	profiles := &RuntimeProfilesConfig{Probes: ProbeTimings{Readiness: ProbeTiming{PeriodSeconds: 5}}}
	pod := makePod(map[string]string{constants.RuntimeProbeProfileAnnotationKey: "sglang-http"}, defaultContainer())

	require.NoError(t, injectProbes(pod, profiles))

	assert.Nil(t, pod.Spec.Containers[0].ReadinessProbe)
}

func TestNewRuntimeProfilesConfig_AbsentBlockIsNil(t *testing.T) {
	profiles, err := newRuntimeProfilesConfig(&v1.ConfigMap{})
	require.NoError(t, err)
	assert.Nil(t, profiles, "nil data has no runtimeProfiles block")

	profiles, err = newRuntimeProfilesConfig(&v1.ConfigMap{Data: map[string]string{RDMAConfigKeyName: "{"}})
	require.NoError(t, err)
	assert.Nil(t, profiles, "another block, even a malformed one, is not this block")
}

func TestNewRuntimeProfilesConfig_MalformedBlockIsRefused(t *testing.T) {
	refused := []struct{ name, raw, wantErr string }{
		{"empty block", "", "unable to unmarshal runtimeProfiles json string: unexpected end of JSON input"},
		{"malformed block", `{"probes": [}`, "unable to unmarshal runtimeProfiles json string: invalid character '}' looking for beginning of value"},
		{"wrong field type", `{"defaultPort":"7000"}`, "unable to unmarshal runtimeProfiles json string: json: cannot unmarshal string into Go struct field RuntimeProfilesConfig.defaultPort of type int32"},
		{"trailing data", "{} {", "unable to unmarshal runtimeProfiles json string: invalid character '{' after top-level value"},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			profiles, err := newRuntimeProfilesConfig(&v1.ConfigMap{Data: map[string]string{RuntimeProfilesConfigKeyName: tt.raw}})
			require.EqualError(t, err, tt.wantErr)
			assert.Nil(t, profiles)
			assert.NotNil(t, errors.Unwrap(err), "the error wraps the parsing error")
		})
	}
}

func TestNewRuntimeProfilesConfig_PresentBlockIsParsedAsWritten(t *testing.T) {
	profiles, err := newRuntimeProfilesConfig(&v1.ConfigMap{Data: map[string]string{RuntimeProfilesConfigKeyName: `{
		"defaultPort": 7000, "extra": true,
		"probes": {
			"readiness": {"initialDelaySeconds": 1, "periodSeconds": 2, "timeoutSeconds": 3, "failureThreshold": 4, "successThreshold": 5},
			"liveness": {"initialDelaySeconds": 6, "periodSeconds": 7, "timeoutSeconds": 8, "failureThreshold": 9, "successThreshold": 10},
			"startup": {"initialDelaySeconds": 11, "periodSeconds": 12, "timeoutSeconds": 13, "failureThreshold": 14, "successThreshold": 15}
		}}`}})
	require.NoError(t, err)
	assert.Equal(t, &RuntimeProfilesConfig{DefaultPort: 7000, Probes: ProbeTimings{
		Readiness: ProbeTiming{InitialDelaySeconds: 1, PeriodSeconds: 2, TimeoutSeconds: 3, FailureThreshold: 4, SuccessThreshold: 5},
		Liveness:  ProbeTiming{InitialDelaySeconds: 6, PeriodSeconds: 7, TimeoutSeconds: 8, FailureThreshold: 9, SuccessThreshold: 10},
		Startup:   ProbeTiming{InitialDelaySeconds: 11, PeriodSeconds: 12, TimeoutSeconds: 13, FailureThreshold: 14, SuccessThreshold: 15},
	}}, profiles, "every field is read and an unknown field is ignored")

	for _, raw := range []string{"{}", "null"} {
		profiles, err = newRuntimeProfilesConfig(&v1.ConfigMap{Data: map[string]string{RuntimeProfilesConfigKeyName: raw}})
		require.NoError(t, err, "block %q", raw)
		assert.Equal(t, &RuntimeProfilesConfig{}, profiles, "block %q is a zero config, not an absent block", raw)
	}
}
