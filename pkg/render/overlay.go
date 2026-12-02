package render

import (
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/utils"
)

func overlayVolumeName(modelName string) string {
	return "model-overlay-" + modelName
}

// AppendOverlayVolumes declares the volumes shared by the runners on this pod.
func AppendOverlayVolumes(p *Piece, overlays []isvcutils.ResolvedOverlay, podSpec *corev1.PodSpec) {
	if podSpec == nil {
		return
	}
	for _, ov := range overlays {
		if vol, _, ok := overlayVolume(ov); ok {
			podSpec.Volumes = utils.AppendVolumeIfNotExists(podSpec.Volumes, vol)
		}
	}
}

// AppendOverlayVolumeMounts mounts each available local overlay under the configured directory.
func AppendOverlayVolumeMounts(p *Piece, overlays []isvcutils.ResolvedOverlay, container *corev1.Container) error {
	if container == nil {
		return nil
	}
	prefix := p.modelPaths().OverlayMountPathPrefix
	for _, ov := range overlays {
		vol, subPath, ok := overlayVolume(ov)
		if !ok {
			continue
		}
		if prefix == "" {
			return controllerconfig.ModelPathNotSet("overlayMountPathPrefix")
		}
		isvcutils.AppendVolumeMount(container, &corev1.VolumeMount{
			Name: vol.Name, MountPath: isvcutils.OverlayMountPath(prefix, ov.Ref.Name), ReadOnly: true, SubPath: subPath,
		})
	}
	return nil
}

// AppendOverlayEnvVars gives the runner the path or storage URI of each available overlay.
func AppendOverlayEnvVars(p *Piece, overlays []isvcutils.ResolvedOverlay, container *corev1.Container) error {
	if container == nil {
		return nil
	}
	prefix := p.modelPaths().OverlayMountPathPrefix
	envs := make([]corev1.EnvVar, 0, len(overlays))
	for _, ov := range overlays {
		path, ok, err := overlayEffectivePath(ov, prefix)
		if err != nil {
			return err
		}
		if ok {
			envs = append(envs, corev1.EnvVar{
				Name:  isvcutils.OverlayEnvVarName(ov.Ref.Name),
				Value: path,
			})
		}
	}
	if len(envs) > 0 {
		isvcutils.AppendEnvVarsIfNotExist(container, &envs)
	}
	return nil
}

// AnyOverlayIsSharded reports whether any resolved overlay is a Sharded
// model. A Sharded overlay needs the model cache client even when the
// primary model is not Sharded, because its data is fetched at runtime.
func AnyOverlayIsSharded(overlays []isvcutils.ResolvedOverlay) bool {
	for _, ov := range overlays {
		if !ov.Skipped() && isvcutils.IsShardedBaseModel(ov.Spec) {
			return true
		}
	}
	return false
}

// MountedOverlaySummary returns the mount list, or nil if a local overlay lacks its mount prefix.
func MountedOverlaySummary(prefix string, overlays []isvcutils.ResolvedOverlay) []v1beta1.MountedOverlay {
	mounted, _ := MountedOverlays(prefix, overlays)
	return mounted
}

// MountedOverlays builds the rows for service status and reports a missing local mount prefix.
func MountedOverlays(prefix string, overlays []isvcutils.ResolvedOverlay) ([]v1beta1.MountedOverlay, error) {
	out := make([]v1beta1.MountedOverlay, 0, len(overlays))
	for _, ov := range overlays {
		if ov.Skipped() {
			continue
		}
		entry := v1beta1.MountedOverlay{
			Name:         ov.Ref.Name,
			EnvVar:       isvcutils.OverlayEnvVarName(ov.Ref.Name),
			Distribution: overlayDistributionString(ov.Spec),
		}
		if !isvcutils.IsShardedBaseModel(ov.Spec) {
			path, available, err := overlayEffectivePath(ov, prefix)
			if err != nil {
				return nil, err
			}
			if !available {
				continue
			}
			entry.MountPath = path
		}
		out = append(out, entry)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func SkippedOverlayReasons(overlays []isvcutils.ResolvedOverlay) []string {
	var out []string
	for _, ov := range overlays {
		if ov.Skipped() {
			out = append(out, ov.SkipReason)
		}
	}
	return out
}

func overlayEffectivePath(ov isvcutils.ResolvedOverlay, prefix string) (string, bool, error) {
	if ov.Skipped() || ov.Spec == nil || ov.Spec.Storage == nil {
		return "", false, nil
	}
	if isvcutils.IsShardedBaseModel(ov.Spec) {
		if ov.Spec.Storage.StorageUri == nil || *ov.Spec.Storage.StorageUri == "" {
			return "", false, nil
		}
		return *ov.Spec.Storage.StorageUri, true, nil
	}
	if _, _, mounted := overlayVolume(ov); !mounted {
		return "", false, nil
	}
	if prefix == "" {
		return "", false, controllerconfig.ModelPathNotSet("overlayMountPathPrefix")
	}
	return isvcutils.OverlayMountPath(prefix, ov.Ref.Name), true, nil
}

// overlayVolume returns the volume and subdirectory that supply an overlay's files.
func overlayVolume(ov isvcutils.ResolvedOverlay) (corev1.Volume, string, bool) {
	if ov.Skipped() || ov.Spec.Storage == nil || isvcutils.IsShardedBaseModel(ov.Spec) {
		return corev1.Volume{}, "", false
	}
	source, subPath, ok := storageSource(ov.Spec.Storage)
	if !ok || (source.HostPath != nil && source.HostPath.Path == "") {
		return corev1.Volume{}, "", false
	}
	return corev1.Volume{Name: overlayVolumeName(ov.Ref.Name), VolumeSource: source}, subPath, true
}

func overlayDistributionString(spec *v1beta1.BaseModelSpec) string {
	if spec == nil || spec.Distribution == nil {
		return string(v1beta1.DistributionPerNode)
	}
	return string(*spec.Distribution)
}
