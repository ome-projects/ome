package components

import (
	"testing"

	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/render"
)

func TestModelMountPathComesFromTheModelPathsBlock(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	b := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")
	b.InferenceServiceConfig = &controllerconfig.InferenceServicesConfig{ModelPaths: controllerconfig.ModelPathsConfig{ModelMountPath: "/models/primary"}}

	container := &v1.Container{Name: "main"}
	g.Expect(render.UpdateVolumeMounts(&b.Piece, &v1beta1.InferenceService{}, container, &metav1.ObjectMeta{})).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(&b.Piece, &v1beta1.InferenceService{}, container, &metav1.ObjectMeta{})).To(gomega.Succeed())
	g.Expect(container.VolumeMounts).To(gomega.HaveLen(1))
	g.Expect(container.VolumeMounts[0].MountPath).To(gomega.Equal("/models/primary"))
	g.Expect(container.Env).To(gomega.ContainElement(v1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: "/models/primary"}))

	bare := newPVCBaseComponent(t, "pvc://my-pvc/models/llama")
	bare.InferenceServiceConfig = &controllerconfig.InferenceServicesConfig{}
	err := render.UpdateVolumeMounts(&bare.Piece, &v1beta1.InferenceService{}, &v1.Container{Name: "main"}, &metav1.ObjectMeta{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.modelMountPath")))
	err = render.UpdateEnvVariables(&bare.Piece, &v1beta1.InferenceService{}, &v1.Container{Name: "main"}, &metav1.ObjectMeta{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.modelMountPath")))
	pod, err := render.EnginePodSpec(&bare.Piece, &v1beta1.InferenceService{}, &v1beta1.EngineSpec{Runner: &v1beta1.RunnerSpec{}}, &metav1.ObjectMeta{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.modelMountPath")))
	g.Expect(pod).To(gomega.BeNil())
}

func TestOverlayMountPrefixComesFromTheModelPathsBlock(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	overlays := []isvcutils.ResolvedOverlay{pvcOverlay("foo-pvc", "default", "data-pvc", "weights/v1")}
	piece := &render.Piece{InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{ModelPaths: controllerconfig.ModelPathsConfig{OverlayMountPathPrefix: "/overlays"}}}
	c := &v1.Container{}
	g.Expect(render.AppendOverlayVolumeMounts(piece, overlays, c)).To(gomega.Succeed())
	g.Expect(render.AppendOverlayEnvVars(piece, overlays, c)).To(gomega.Succeed())
	g.Expect(c.VolumeMounts[0].MountPath).To(gomega.Equal("/overlays/foo-pvc"))
	g.Expect(c.Env[0].Value).To(gomega.Equal("/overlays/foo-pvc"))

	empty := &render.Piece{}
	err := render.AppendOverlayVolumeMounts(empty, overlays, &v1.Container{})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.overlayMountPathPrefix")))
	g.Expect(render.AppendOverlayVolumeMounts(empty, []isvcutils.ResolvedOverlay{shardedOverlay("foo-sharded", "s3://bucket/tree")}, &v1.Container{})).To(gomega.Succeed())
	g.Expect(render.AppendOverlayEnvVars(empty, overlays, &v1.Container{})).To(gomega.MatchError(gomega.ContainSubstring("modelPaths.overlayMountPathPrefix")))
	mounted, err := render.MountedOverlays("/overlays", overlays)
	g.Expect(err).ToNot(gomega.HaveOccurred())
	g.Expect(mounted[0].MountPath).To(gomega.Equal("/overlays/foo-pvc"))
	g.Expect(render.MountedOverlaySummary("/overlays", overlays)).To(gomega.Equal(mounted))
	remote := &v1.Container{}
	sharded := []isvcutils.ResolvedOverlay{shardedOverlay("foo-sharded", "s3://bucket/tree")}
	g.Expect(render.AppendOverlayEnvVars(empty, sharded, remote)).To(gomega.Succeed())
	g.Expect(remote.Env[0].Value).To(gomega.Equal("s3://bucket/tree"))
}

func TestHostModelPathComesFromStorage(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	host := "/node/weights"
	p := &render.Piece{
		BaseModel:     &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{Path: &host}},
		BaseModelMeta: &metav1.ObjectMeta{Name: "weights"},
	}
	pod := &v1.Container{}
	isvc, meta := &v1beta1.InferenceService{}, &metav1.ObjectMeta{}
	g.Expect(render.UpdateVolumeMounts(p, isvc, pod, meta)).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(p, isvc, pod, meta)).To(gomega.Succeed())
	g.Expect(pod.VolumeMounts).To(gomega.ContainElement(v1.VolumeMount{Name: "weights", MountPath: host, ReadOnly: true}))
	g.Expect(pod.Env).To(gomega.ContainElement(v1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: host}))
}

func TestFineTunedRunnerPathsComeFromTheModelPathsBlock(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	paths := controllerconfig.ModelPathsConfig{
		ModelMountPath: "/models", ServedModelNamePrefix: "/served",
		TFewWeightMountPath: "/adapters", TFewWeightPath: "/adapters/format/version",
	}
	vendor := string(constants.Meta)
	p := &render.Piece{
		FineTunedServing:       true,
		BaseModel:              &v1beta1.BaseModelSpec{},
		InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{ModelPaths: paths},
	}
	p.BaseModel.Vendor = &vendor
	isvc := &v1beta1.InferenceService{}
	meta := &metav1.ObjectMeta{Annotations: map[string]string{constants.FineTunedAdapterInjectionKey: "weight"}}
	container := &v1.Container{}
	g.Expect(render.UpdateVolumeMounts(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(container.VolumeMounts).To(gomega.ContainElement(v1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: "/models"}))
	g.Expect(container.Env).To(gomega.ContainElements(
		v1.EnvVar{Name: constants.ModelPathEnvVarKey, Value: "/models"},
		v1.EnvVar{Name: constants.ServedModelNameEnvVarKey, Value: "/served/weight"},
	))

	vendor = string(constants.Cohere)
	meta.Annotations[constants.BaseModelVendorAnnotationKey] = vendor
	meta.Annotations[constants.FineTunedWeightFTStrategyKey] = string(constants.TFewTrainingStrategy)
	meta.Annotations[constants.BaseModelFormat] = "format"
	container = &v1.Container{}
	g.Expect(render.UpdateVolumeMounts(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(render.UpdateEnvVariables(p, isvc, container, meta)).To(gomega.Succeed())
	g.Expect(container.VolumeMounts).To(gomega.ContainElements(
		v1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: "/models/format", SubPath: constants.BaseModelVolumeMountSubPath},
		v1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: "/adapters/format", SubPath: constants.FineTunedWeightVolumeMountSubPath, ReadOnly: true},
	))
	g.Expect(container.Env).To(gomega.ContainElement(v1.EnvVar{Name: constants.TFewWeightPathEnvVarKey, Value: "/adapters/format/version"}))
}

func TestFineTunedRunnerNamesMissingPaths(t *testing.T) {
	for _, tc := range []struct {
		name, vendor string
		clear        func(*controllerconfig.ModelPathsConfig)
	}{
		{"servedModelNamePrefix", string(constants.Meta), func(p *controllerconfig.ModelPathsConfig) { p.ServedModelNamePrefix = "" }},
		{"tfewWeightMountPath", string(constants.Cohere), func(p *controllerconfig.ModelPathsConfig) { p.TFewWeightMountPath = "" }},
		{"tfewWeightPath", string(constants.Cohere), func(p *controllerconfig.ModelPathsConfig) { p.TFewWeightPath = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			p := &render.Piece{FineTunedServing: true, BaseModel: &v1beta1.BaseModelSpec{}, InferenceServiceConfig: testModelPathsConfig(t)}
			p.BaseModel.Vendor = &tc.vendor
			tc.clear(&p.InferenceServiceConfig.ModelPaths)
			meta := &metav1.ObjectMeta{Annotations: map[string]string{
				constants.FineTunedAdapterInjectionKey: "weight", constants.BaseModelVendorAnnotationKey: tc.vendor,
				constants.BaseModelFormat: "format", constants.FineTunedWeightFTStrategyKey: string(constants.TFewTrainingStrategy),
			}}
			spec := &v1beta1.EngineSpec{Runner: &v1beta1.RunnerSpec{Container: v1.Container{Name: "runner"}}}
			pod, err := render.EnginePodSpec(p, &v1beta1.InferenceService{}, spec, meta)
			g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("modelPaths." + tc.name)))
			g.Expect(pod).To(gomega.BeNil())
		})
	}
}
