package render

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

func TestTFewPathMayComeFromTheRunner(t *testing.T) {
	const accelerator = "example-gpu"
	path := corev1.EnvVar{Name: constants.TFewWeightPathEnvVarKey, Value: "/adapters/format/version"}
	fromConfig := corev1.EnvVar{Name: path.Name, ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "runner"}, Key: "path",
	}}}
	podFromConfig := []corev1.Container{{Name: "runner", Env: []corev1.EnvVar{fromConfig}}}
	acceleratorPath := map[string]string{path.Name: path.Value}
	meta := &metav1.ObjectMeta{Annotations: map[string]string{
		constants.BaseModelVendorAnnotationKey: string(constants.Cohere), constants.FineTunedWeightFTStrategyKey: string(constants.TFewTrainingStrategy),
		constants.BaseModelFormat: "format", constants.FineTunedAdapterInjectionKey: "weight",
	}}
	for _, tc := range []struct {
		name       string
		configPath string
		runner     []corev1.EnvVar
		pod        []corev1.Container
		override   map[string]string
		want       *corev1.EnvVar
	}{
		{name: "runner", runner: []corev1.EnvVar{path}, want: &path},
		{name: "container", pod: podFromConfig, want: &fromConfig},
		{name: "accelerator", override: acceleratorPath, want: &path},
		{name: "container reference with default", configPath: "/default/version", pod: podFromConfig, want: &fromConfig},
		{name: "container reference with accelerator", pod: podFromConfig, override: acceleratorPath, want: &fromConfig},
		{name: "container literal with runner reference", runner: []corev1.EnvVar{fromConfig}, pod: []corev1.Container{{Name: "runner", Env: []corev1.EnvVar{path}}}, want: &path},
		{name: "another container", pod: []corev1.Container{{Name: "other", Env: []corev1.EnvVar{path}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Piece{
				BaseModel:        &v1beta1.BaseModelSpec{ModelExtensionSpec: v1beta1.ModelExtensionSpec{Vendor: ptr.To(string(constants.Cohere))}},
				FineTunedServing: true,
				InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{ModelPaths: controllerconfig.ModelPathsConfig{
					ModelMountPath: "/models", TFewWeightMountPath: "/adapters", TFewWeightPath: tc.configPath,
				}},
				AcceleratorClassName: accelerator, SupportedModelFormat: &v1beta1.SupportedModelFormat{
					AcceleratorConfig: map[string]*v1beta1.AcceleratorModelConfig{accelerator: {EnvironmentOverride: tc.override}},
				},
			}
			spec := &v1beta1.EngineSpec{PodSpec: v1beta1.PodSpec{Containers: tc.pod},
				Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Env: tc.runner}},
			}
			pod, err := EnginePodSpec(p, &v1beta1.InferenceService{}, spec, meta)
			if tc.want == nil {
				require.ErrorContains(t, err, "modelPaths.tfewWeightPath")
				require.Nil(t, pod)
				return
			}
			require.NoError(t, err)
			require.Contains(t, pod.Containers[0].Env, *tc.want)
			require.Contains(t, pod.Containers[0].VolumeMounts, corev1.VolumeMount{
				Name: constants.ModelEmptyDirVolumeName, MountPath: "/adapters/format", SubPath: constants.FineTunedWeightVolumeMountSubPath, ReadOnly: true,
			})
		})
	}
}
