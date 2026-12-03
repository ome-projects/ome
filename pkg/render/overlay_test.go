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
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
)

// Overlay volumes depend on the available local model path.

func TestOverlayWithoutLocalStorageLeavesThePrimaryAvailable(t *testing.T) {
	overlay := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "extra", Namespace: "team-a"},
		Spec:       v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("s3://bucket/weights")}},
	}
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: overlay.Namespace},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Overlays: []v1beta1.ModelOverlayRef{{Name: overlay.Name}}}},
	}
	overlays, err := ResolveOverlays(t.Context(), Inputs{Service: service, Client: newRenderClient(t, overlay)})
	require.NoError(t, err)
	require.Len(t, overlays, 1)
	for _, prefix := range []string{"", "/addons"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			piece := &Piece{
				Overlays: overlays, BaseModelMeta: &metav1.ObjectMeta{Name: "primary"},
				BaseModel:              &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{Path: ptr.To("/node/weights")}},
				InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{ModelPaths: controllerconfig.ModelPathsConfig{OverlayMountPathPrefix: prefix}},
			}
			spec := &v1beta1.EngineSpec{Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner"}}}
			pod, err := EnginePodSpec(piece, service, spec, &metav1.ObjectMeta{})
			require.NoError(t, err)
			require.Len(t, pod.Volumes, 1)
			require.Equal(t, "primary", pod.Volumes[0].Name)
			require.Equal(t, &corev1.HostPathVolumeSource{Path: "/node/weights"}, pod.Volumes[0].HostPath)
			require.Contains(t, pod.Containers[0].VolumeMounts, corev1.VolumeMount{
				Name: "primary", MountPath: "/node/weights", ReadOnly: true,
			})
			require.Contains(t, pod.Containers[0].Env, corev1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: "/node/weights"})
			for _, env := range pod.Containers[0].Env {
				require.NotEqual(t, isvcutils.OverlayEnvVarName(overlay.Name), env.Name)
			}
			require.True(t, overlays[0].Skipped())
			require.Equal(t, `overlay "extra" has no volume claim or node path`, overlays[0].SkipReason)
			require.Empty(t, MountedOverlaySummary(prefix, overlays))
		})
	}
}

func TestOverlayWithAnEmptyNodePathHasNoVolume(t *testing.T) {
	overlay := isvcutils.ResolvedOverlay{
		Ref:  v1beta1.ModelOverlayRef{Name: "extra"},
		Spec: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{Path: ptr.To("")}},
	}
	_, _, mounted := overlayVolume(overlay)
	require.False(t, mounted)
}
