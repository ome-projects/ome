package render

import (
	"path/filepath"

	"github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/utils"
)

func (p *Piece) modelPaths() controllerconfig.ModelPathsConfig {
	if p == nil || p.InferenceServiceConfig == nil {
		return controllerconfig.ModelPathsConfig{}
	}
	return p.InferenceServiceConfig.ModelPaths
}

// UpdateVolumeMounts mounts the model and its overlays where the runner reads them.
func UpdateVolumeMounts(p *Piece, isvc *v1beta1.InferenceService, container *corev1.Container, objectMeta *metav1.ObjectMeta) error {
	if container == nil {
		p.Log.Error(errors.New("container is nil"), "UpdateVolumeMounts: container is nil")
		return nil
	}

	if volume, subPath, ok := modelVolume(p); ok && isvcutils.IsOriginalModelVolumeMountNecessary(objectMeta.Annotations) {
		path := p.modelPaths().ModelMountPath
		if volume.HostPath != nil {
			path = volume.HostPath.Path
		} else if path == "" {
			return controllerconfig.ModelPathNotSet("modelMountPath")
		}
		isvcutils.AppendVolumeMount(container, &corev1.VolumeMount{Name: volume.Name, MountPath: path, SubPath: subPath, ReadOnly: true})
	}
	if err := AppendOverlayVolumeMounts(p, p.Overlays, container); err != nil {
		return err
	}
	if p.FineTunedServing {
		return mountFineTunedWeights(p.modelPaths(), container, objectMeta)
	}
	return nil
}

func mountFineTunedWeights(paths controllerconfig.ModelPathsConfig, container *corev1.Container, meta *metav1.ObjectMeta) error {
	if paths.ModelMountPath == "" {
		return controllerconfig.ModelPathNotSet("modelMountPath")
	}
	model := corev1.VolumeMount{Name: constants.ModelEmptyDirVolumeName, MountPath: paths.ModelMountPath}
	if !isvcutils.IsCohereCommand1TFewFTServing(meta) {
		isvcutils.AppendVolumeMountIfNotExist(container, &model)
		return nil
	}
	if paths.TFewWeightMountPath == "" {
		return controllerconfig.ModelPathNotSet("tfewWeightMountPath")
	}
	// Stacked serving reads the base model and the adapter from separate subdirectories of one volume.
	format := meta.Annotations[constants.BaseModelFormat]
	model.MountPath = filepath.Join(paths.ModelMountPath, format)
	model.SubPath = constants.BaseModelVolumeMountSubPath
	isvcutils.UpdateVolumeMount(container, &model)
	isvcutils.AppendVolumeMount(container, &corev1.VolumeMount{
		Name: constants.ModelEmptyDirVolumeName, MountPath: filepath.Join(paths.TFewWeightMountPath, format),
		ReadOnly: true, SubPath: constants.FineTunedWeightVolumeMountSubPath,
	})
	return nil
}

// UpdateEnvVariables tells the runner where its model files live and applies its accelerator settings.
func UpdateEnvVariables(p *Piece, isvc *v1beta1.InferenceService, container *corev1.Container, objectMeta *metav1.ObjectMeta) error {
	return updateRunnerEnv(p, isvc, container, objectMeta, nil)
}

func updateRunnerEnv(p *Piece, isvc *v1beta1.InferenceService, container *corev1.Container, objectMeta *metav1.ObjectMeta, podContainers []corev1.Container) error {
	if container == nil {
		p.Log.Error(errors.New("container is nil"), "UpdateEnvVariables: container is nil")
		return nil
	}
	overrides := acceleratorEnvOverrides(p)
	var podPath *corev1.EnvVar
	if p.FineTunedServing {
		podPath = matchingPodTFewPath(objectMeta, container.Name, podContainers)
		if err := fineTunedModelEnv(p, container, objectMeta, podPath, overrides); err != nil {
			return err
		}
	} else if err := baseModelEnv(p, isvc, container, objectMeta); err != nil {
		return err
	}

	// Keep map-derived additions stable without moving existing entries.
	for _, envVar := range ConfigEnvVars(overrides) {
		isvcutils.UpdateEnvVars(container, &envVar)
	}
	if podPath != nil {
		// The matching pod container supplies the whole variable. The merge must keep a literal and a valueFrom separate.
		if runnerPath := tfewPath(container.Env); runnerPath != nil {
			*runnerPath = *podPath
		}
	}
	return nil
}

func acceleratorEnvOverrides(p *Piece) map[string]string {
	if p.SupportedModelFormat != nil && p.AcceleratorClassName != "" {
		if cfg := p.SupportedModelFormat.GetAcceleratorConfig(p.AcceleratorClassName); cfg != nil {
			return cfg.EnvironmentOverride
		}
	}
	return nil
}

func baseModelEnv(p *Piece, isvc *v1beta1.InferenceService, container *corev1.Container, meta *metav1.ObjectMeta) error {
	modelPath, ok, err := modelPathEnvValue(p, meta)
	if err != nil {
		return err
	}
	if ok {
		p.Log.V(1).Info("Base model serving - adding MODEL_PATH env variable if not provided", "inference service", isvc.Name, "namespace", isvc.Namespace)
		isvcutils.AppendEnvVarsIfNotExist(container, &[]corev1.EnvVar{{Name: constants.ModelPathEnvVarKey, Value: modelPath}})
	}
	return AppendOverlayEnvVars(p, p.Overlays, container)
}

func fineTunedModelEnv(p *Piece, container *corev1.Container, meta *metav1.ObjectMeta, podPath *corev1.EnvVar, overrides map[string]string) error {
	if p.BaseModel == nil || p.BaseModel.Vendor == nil {
		p.Log.Info("Warning: no vendor given in base model spec - no env var added/updated")
		return nil
	}
	paths := p.modelPaths()
	switch *p.BaseModel.Vendor {
	case string(constants.Meta):
		if paths.ServedModelNamePrefix == "" {
			return controllerconfig.ModelPathNotSet("servedModelNamePrefix")
		}
		if paths.ModelMountPath == "" {
			return controllerconfig.ModelPathNotSet("modelMountPath")
		}
		isvcutils.UpdateEnvVars(container, &corev1.EnvVar{
			Name: constants.ServedModelNameEnvVarKey, Value: filepath.Join(paths.ServedModelNamePrefix, meta.Annotations[constants.FineTunedAdapterInjectionKey]),
		})
		isvcutils.AppendEnvVarsIfNotExist(container, &[]corev1.EnvVar{{Name: constants.ModelPathEnvVarKey, Value: paths.ModelMountPath}})
	case string(constants.Cohere):
		if isvcutils.IsCohereCommand1TFewFTServing(meta) {
			if paths.TFewWeightPath == "" {
				return requireRunnerTFewPath(container, podPath, overrides)
			}
			isvcutils.AppendEnvVarsIfNotExist(container, &[]corev1.EnvVar{{Name: constants.TFewWeightPathEnvVarKey, Value: paths.TFewWeightPath}})
		}
	}
	return nil
}

// The runner, its matching pod container or an accelerator setting can supply TFEW_PATH.
func requireRunnerTFewPath(runner *corev1.Container, podPath *corev1.EnvVar, overrides map[string]string) error {
	if _, ok := overrides[constants.TFewWeightPathEnvVarKey]; ok || podPath != nil || tfewPath(runner.Env) != nil {
		return nil
	}
	return controllerconfig.ModelPathNotSet("tfewWeightPath")
}

func matchingPodTFewPath(meta *metav1.ObjectMeta, runnerName string, podContainers []corev1.Container) *corev1.EnvVar {
	if meta == nil || !isvcutils.IsCohereCommand1TFewFTServing(meta) {
		return nil
	}
	for _, c := range podContainers {
		if c.Name == runnerName {
			return tfewPath(c.Env)
		}
	}
	return nil
}

func tfewPath(env []corev1.EnvVar) *corev1.EnvVar {
	for i := range env {
		if env[i].Name == constants.TFewWeightPathEnvVarKey {
			return &env[i]
		}
	}
	return nil
}

// UpdatePodSpecVolumes updates pod spec with common volumes
func UpdatePodSpecVolumes(p *Piece, isvc *v1beta1.InferenceService, podSpec *corev1.PodSpec, objectMeta *metav1.ObjectMeta) {
	if volume, _, ok := modelVolume(p); ok {
		podSpec.Volumes = append(podSpec.Volumes, volume)
	}

	AppendOverlayVolumes(p, p.Overlays, podSpec)

	// Add empty model directory volume if required for fine-tuned serving
	if isvcutils.IsEmptyModelDirVolumeRequired(objectMeta.Annotations) {
		emptyModelDirVolume := corev1.Volume{
			Name: constants.ModelEmptyDirVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		}
		podSpec.Volumes = utils.AppendVolumeIfNotExists(podSpec.Volumes, emptyModelDirVolume)
	}
}

// modelVolume returns the primary model's volume and the subdirectory selected by its storage URI.
func modelVolume(p *Piece) (corev1.Volume, string, bool) {
	if p.BaseModel == nil || isvcutils.IsShardedBaseModel(p.BaseModel) || p.BaseModel.Storage == nil || p.BaseModelMeta == nil {
		return corev1.Volume{}, "", false
	}
	source, subPath, ok := storageSource(p.BaseModel.Storage)
	if !ok {
		return corev1.Volume{}, "", false
	}
	return corev1.Volume{Name: p.BaseModelMeta.Name, VolumeSource: source}, subPath, true
}

// storageSource reads where a storage spec keeps a model's bytes: a
// PersistentVolumeClaim, with the sub-path inside the claim, or a path on the
// node. ok is false when the spec names neither.
func storageSource(s *v1beta1.StorageSpec) (source corev1.VolumeSource, subPath string, ok bool) {
	if pvc := parsePVCStorage(s); pvc != nil {
		return corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.PVCName, ReadOnly: true}}, pvc.SubPath, true
	}
	if s != nil && s.Path != nil {
		return corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: *s.Path}}, "", true
	}
	return corev1.VolumeSource{}, "", false
}

// modelPathEnvValue selects the storage URI, claim mount or node path that holds the model.
func modelPathEnvValue(p *Piece, objectMeta *metav1.ObjectMeta) (string, bool, error) {
	if p == nil || p.BaseModel == nil || p.BaseModel.Storage == nil {
		return "", false, nil
	}
	if isvcutils.IsShardedBaseModel(p.BaseModel) {
		return shardedModelPath(p.BaseModel.Storage)
	}
	if objectMeta == nil || !isvcutils.IsOriginalModelVolumeMountNecessary(objectMeta.Annotations) {
		return "", false, nil
	}
	if isPVCStorage(p.BaseModel.Storage) {
		return claimModelPath(p.modelPaths())
	}
	return nodeModelPath(p.BaseModel.Storage)
}

// shardedModelPath leaves MODEL_PATH unset when the sharded model has no storage address.
func shardedModelPath(storage *v1beta1.StorageSpec) (string, bool, error) {
	if storage.StorageUri == nil || *storage.StorageUri == "" {
		return "", false, nil
	}
	return *storage.StorageUri, true, nil
}

// claimModelPath requires a configured mount directory for a claim-backed model.
func claimModelPath(paths controllerconfig.ModelPathsConfig) (string, bool, error) {
	if paths.ModelMountPath == "" {
		return "", false, controllerconfig.ModelPathNotSet("modelMountPath")
	}
	return paths.ModelMountPath, true, nil
}

// nodeModelPath leaves MODEL_PATH unset when the model has no path on the node.
func nodeModelPath(storage *v1beta1.StorageSpec) (string, bool, error) {
	if storage.Path == nil || *storage.Path == "" {
		return "", false, nil
	}
	return *storage.Path, true, nil
}
