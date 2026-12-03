package render

import (
	"testing"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

// A missing claim mount names the required setting before the runner environment changes.
func TestMissingClaimMountLeavesRunnerEnvironmentIntact(test *testing.T) {
	piece := modelPathPiece(nil, ptr.To("pvc://weights/models"), nil, "")
	existing := corev1.EnvVar{Name: "EXAMPLE", Value: "keep"}
	runner := &corev1.Container{Env: []corev1.EnvVar{existing}}
	pathError := UpdateEnvVariables(piece, &v1beta1.InferenceService{}, runner, &metav1.ObjectMeta{})

	require.EqualError(test, pathError, "modelPaths.modelMountPath is not set in inferenceservice-config")
	require.Equal(test, []corev1.EnvVar{existing}, runner.Env)
}

// TestRenderEngineAcceleratorEnvOrder holds the order of the environment
// variables an accelerator's overrides add to the runner container. An
// override of a name the container already has replaces the value in place;
// new names follow in name order. The overrides are a map, so an order taken
// from the map would differ from one render to the next and change the pod
// template of a service nobody edited.
func TestRenderEngineAcceleratorEnvOrder(t *testing.T) {
	t.Run("single pod", func(t *testing.T) { renderAcceleratorEnvOrder(t, false) })
	t.Run("leader and worker", func(t *testing.T) { renderAcceleratorEnvOrder(t, true) })
}

// renderAcceleratorEnvOrder renders one engine 64 times under seven
// accelerator overrides and requires the same pod templates every time.
func renderAcceleratorEnvOrder(t *testing.T, multiPod bool) {
	t.Helper()
	const accelerator = "test-gpu"
	format := &v1beta1.SupportedModelFormat{
		AcceleratorConfig: map[string]*v1beta1.AcceleratorModelConfig{
			accelerator: {EnvironmentOverride: map[string]string{
				"Z_NEW": "z", "M_EXISTING": "", "D_NEW": "d",
				"B_NEW": "b", "A_NEW": "a", "Z_EXISTING": "replaced", "C_NEW": "c",
			}},
		},
	}
	preservedSource := corev1.EnvVar{Name: "KEEP_SOURCE", ValueFrom: &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.name"},
	}}
	runner := func() *v1beta1.RunnerSpec {
		return &v1beta1.RunnerSpec{Container: corev1.Container{
			Name: "runner", Image: "example.com/engine:v1",
			Env: []corev1.EnvVar{
				{Name: "Z_EXISTING", ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "test-secret"}, Key: "value"},
				}},
				*preservedSource.DeepCopy(),
				{Name: "M_EXISTING", Value: "old"},
			},
		}}
	}
	spec := &v1beta1.EngineSpec{Runner: runner()}
	if multiPod {
		spec.Runner = nil
		spec.Leader = &v1beta1.LeaderSpec{Runner: runner()}
		spec.Worker = &v1beta1.WorkerSpec{Runner: runner()}
	}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a"}}
	piece := &Piece{
		Client: newRenderClient(t), Log: logr.Discard(),
		InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{},
		SupportedModelFormat:   format, AcceleratorClassName: accelerator,
	}
	beforeSpec, beforeFormat := spec.DeepCopy(), format.DeepCopy()
	wantEnv := []corev1.EnvVar{
		{Name: "Z_EXISTING", Value: "replaced"},
		preservedSource,
		{Name: "M_EXISTING", Value: ""},
		{Name: "A_NEW", Value: "a"},
		{Name: "B_NEW", Value: "b"},
		{Name: "C_NEW", Value: "c"},
		{Name: "D_NEW", Value: "d"},
		{Name: "Z_NEW", Value: "z"},
	}
	var first Templates
	for i := 0; i < 64; i++ {
		got, err := RenderEngine(t.Context(), piece, service, spec)
		if err != nil {
			t.Fatal(err)
		}
		requireRunnerEnv(t, i, got, multiPod, wantEnv)
		if i == 0 {
			first = got.Templates
		} else if diff := cmp.Diff(first, got.Templates); diff != "" {
			t.Fatalf("render %d changed the pod templates (-first +got):\n%s", i, diff)
		}
	}
	if diff := cmp.Diff(beforeSpec, spec); diff != "" {
		t.Fatalf("rendering mutated the engine input (-before +after):\n%s", diff)
	}
	if diff := cmp.Diff(beforeFormat, format); diff != "" {
		t.Fatalf("rendering mutated accelerator overrides (-before +after):\n%s", diff)
	}
}

// The runner's distribution and storage select its MODEL_PATH.
func TestModelPathBySource(test *testing.T) {
	mergedWeights := &metav1.ObjectMeta{Annotations: map[string]string{
		constants.FTServingWithMergedWeightsAnnotationKey: "true",
	}}
	separateWeights := &metav1.ObjectMeta{Annotations: map[string]string{
		constants.FTServingWithMergedWeightsAnnotationKey: "false",
	}}
	cases := unsetModelPathCases(mergedWeights)
	cases = append(cases, shardedModelPathCases(mergedWeights)...)
	cases = append(cases, claimModelPathCases()...)
	cases = append(cases, nodeModelPathCases(separateWeights)...)
	for _, example := range cases {
		test.Run(example.name, func(test *testing.T) {
			value, set, pathError := modelPathEnvValue(example.piece, example.metadata)
			require.Equal(test, example.wantValue, value)
			require.Equal(test, example.wantSet, set)
			if example.wantError == "" {
				require.NoError(test, pathError)
			} else {
				require.EqualError(test, pathError, example.wantError)
			}
		})
	}
}

type modelPathCase struct {
	name      string
	piece     *Piece
	metadata  *metav1.ObjectMeta
	wantValue string
	wantSet   bool
	wantError string
}

// Missing inputs and merged weights can leave the runner without a base model mount.
func unsetModelPathCases(mergedWeights *metav1.ObjectMeta) []modelPathCase {
	return []modelPathCase{
		{name: "no piece sets no variable", metadata: &metav1.ObjectMeta{}},
		{name: "piece without model sets no variable", piece: &Piece{}, metadata: &metav1.ObjectMeta{}},
		{name: "model without storage sets no variable", piece: &Piece{BaseModel: &v1beta1.BaseModelSpec{}}, metadata: &metav1.ObjectMeta{}},
		{
			name:     "model without object metadata sets no variable",
			piece:    modelPathPiece(nil, nil, ptr.To("/node/weights"), ""),
			metadata: nil,
		},
		{
			name:     "merged fine-tuned weights need no mount",
			piece:    modelPathPiece(nil, nil, ptr.To("/node/weights"), ""),
			metadata: mergedWeights,
		},
		{
			name:     "claim-backed model with merged weights needs no mount",
			piece:    modelPathPiece(nil, ptr.To("pvc://weights/models"), nil, "/models/primary"),
			metadata: mergedWeights,
		},
	}
}

// A sharded model uses its storage address even when the runner skips the base model mount.
func shardedModelPathCases(mergedWeights *metav1.ObjectMeta) []modelPathCase {
	sharded := ptr.To(v1beta1.DistributionSharded)
	return []modelPathCase{
		{
			name:     "sharded model without an address sets no variable",
			piece:    modelPathPiece(sharded, nil, nil, ""),
			metadata: &metav1.ObjectMeta{},
		},
		{
			name:     "sharded model with an empty address sets no variable",
			piece:    modelPathPiece(sharded, ptr.To(""), nil, ""),
			metadata: &metav1.ObjectMeta{},
		},
		{
			name:      "sharded model returns its storage address",
			piece:     modelPathPiece(sharded, ptr.To("s3://bucket/weights"), nil, ""),
			metadata:  &metav1.ObjectMeta{},
			wantValue: "s3://bucket/weights",
			wantSet:   true,
		},
		{
			name:      "sharded model returns a claim address unchanged",
			piece:     modelPathPiece(sharded, ptr.To("pvc://weights/models"), nil, ""),
			metadata:  nil,
			wantValue: "pvc://weights/models",
			wantSet:   true,
		},
		{
			name:      "sharded model ignores the merged-weights annotation",
			piece:     modelPathPiece(sharded, ptr.To("s3://bucket/weights"), nil, ""),
			metadata:  mergedWeights,
			wantValue: "s3://bucket/weights",
			wantSet:   true,
		},
	}
}

// A claim needs a configured mount directory, including when the model also names a path on the node.
func claimModelPathCases() []modelPathCase {
	missingMount := controllerconfig.ModelPathNotSet("modelMountPath").Error()
	return []modelPathCase{
		{
			name:      "claim-backed model returns the configured mount directory",
			piece:     modelPathPiece(nil, ptr.To("pvc://weights/models"), nil, "/models/primary"),
			metadata:  &metav1.ObjectMeta{},
			wantValue: "/models/primary",
			wantSet:   true,
		},
		{
			name:      "claim-backed model without mount directory fails",
			piece:     modelPathPiece(nil, ptr.To("pvc://weights/models"), nil, ""),
			metadata:  &metav1.ObjectMeta{},
			wantError: missingMount,
		},
		{
			name: "claim-backed model without configuration fails",
			piece: &Piece{BaseModel: &v1beta1.BaseModelSpec{
				Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://weights/models")},
			}},
			metadata:  &metav1.ObjectMeta{},
			wantError: missingMount,
		},
		{
			name:      "malformed claim address still reads the mount directory",
			piece:     modelPathPiece(nil, ptr.To("pvc://"), nil, "/models/primary"),
			metadata:  &metav1.ObjectMeta{},
			wantValue: "/models/primary",
			wantSet:   true,
		},
		{
			name:      "claim mount takes precedence over a node path",
			piece:     modelPathPiece(nil, ptr.To("pvc://weights/models"), ptr.To("/node/weights"), "/models/primary"),
			metadata:  &metav1.ObjectMeta{},
			wantValue: "/models/primary",
			wantSet:   true,
		},
	}
}

// A model stored on a node uses its local path even when a remote source is available.
func nodeModelPathCases(separateWeights *metav1.ObjectMeta) []modelPathCase {
	return []modelPathCase{
		{
			name:      "node-path model returns its path",
			piece:     modelPathPiece(nil, nil, ptr.To("/node/weights"), ""),
			metadata:  &metav1.ObjectMeta{},
			wantValue: "/node/weights",
			wantSet:   true,
		},
		{
			name:     "node-path model with empty path sets no variable",
			piece:    modelPathPiece(nil, nil, ptr.To(""), ""),
			metadata: &metav1.ObjectMeta{},
		},
		{
			name:     "model without path or address sets no variable",
			piece:    modelPathPiece(nil, nil, nil, ""),
			metadata: &metav1.ObjectMeta{},
		},
		{
			name:     "remote address without node path sets no variable",
			piece:    modelPathPiece(nil, ptr.To("s3://bucket/weights"), nil, ""),
			metadata: &metav1.ObjectMeta{},
		},
		{
			name:      "remote address with node path returns the path",
			piece:     modelPathPiece(nil, ptr.To("s3://bucket/weights"), ptr.To("/node/weights"), ""),
			metadata:  &metav1.ObjectMeta{},
			wantValue: "/node/weights",
			wantSet:   true,
		},
		{
			name:      "merged-weights annotation other than true keeps the mount",
			piece:     modelPathPiece(nil, nil, ptr.To("/node/weights"), ""),
			metadata:  separateWeights,
			wantValue: "/node/weights",
			wantSet:   true,
		},
	}
}

// Each example sets the model source and the directory available to claim-backed models.
func modelPathPiece(distribution *v1beta1.Distribution, address, path *string, mount string) *Piece {
	return &Piece{
		BaseModel: &v1beta1.BaseModelSpec{
			Storage:      &v1beta1.StorageSpec{StorageUri: address, Path: path},
			Distribution: distribution,
		},
		InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{
			ModelPaths: controllerconfig.ModelPathsConfig{ModelMountPath: mount},
		},
	}
}

// requireRunnerEnv requires the environment want on the one runner container
// of every pod template a render produced: the primary pod, and the worker pod
// of a leader and worker engine.
func requireRunnerEnv(t *testing.T, render int, got Rendered, multiPod bool, want []corev1.EnvVar) {
	t.Helper()
	pods := []*corev1.PodSpec{got.Primary}
	if multiPod {
		pods = append(pods, got.Worker)
	}
	for _, pod := range pods {
		if pod == nil || len(pod.Containers) != 1 {
			t.Fatalf("render %d: expected one runner container", render)
		}
		if diff := cmp.Diff(want, pod.Containers[0].Env); diff != "" {
			t.Fatalf("render %d environment (-want +got):\n%s", render, diff)
		}
	}
}

// The distribution chooses which of two available locations the runner reads.
func TestModelPathWithBothLocations(test *testing.T) {
	const address = "s3://bucket/weights"
	const directory = "/node/weights"

	for _, example := range []struct {
		distribution v1beta1.Distribution
		want         string
	}{
		{v1beta1.DistributionPerNode, directory},
		{v1beta1.DistributionSharded, address},
	} {
		test.Run(string(example.distribution), func(test *testing.T) {
			piece := modelPathPiece(&example.distribution, ptr.To(address), ptr.To(directory), "")
			value, set, pathError := modelPathEnvValue(piece, &metav1.ObjectMeta{})
			require.NoError(test, pathError)
			require.True(test, set)
			require.Equal(test, example.want, value)
		})
	}
}

// The runner can supply the model path.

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
