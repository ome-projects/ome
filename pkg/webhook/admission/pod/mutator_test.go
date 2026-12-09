package pod

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/google/uuid"
	"github.com/onsi/gomega"
	gomegaTypes "github.com/onsi/gomega/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gomodules.xyz/jsonpatch/v2"
	"google.golang.org/protobuf/proto"
	admissionv1 "k8s.io/api/admission/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestMutator_Handle(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	omeNamespace := v1.Namespace{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Namespace",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: constants.OMENamespace,
		},
		Spec:   v1.NamespaceSpec{},
		Status: v1.NamespaceStatus{},
	}

	if err := c.Create(context.TODO(), &omeNamespace); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Errorf("failed to create namespace: %v", err)
	}
	mutator := Mutator{Client: c, Clientset: clientset, Decoder: admission.NewDecoder(c.Scheme())}

	cases := map[string]struct {
		configMap v1.ConfigMap
		request   admission.Request
		pod       v1.Pod
		matcher   gomegaTypes.GomegaMatcher
	}{
		"should not mutate non isvc pods": {
			configMap: v1.ConfigMap{
				TypeMeta: metav1.TypeMeta{
					Kind:       "ConfigMap",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      constants.InferenceServiceConfigMapName,
					Namespace: constants.OMENamespace,
				},
				Immutable:  nil,
				BinaryData: nil,
			},
			request: admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					UID: types.UID(uuid.NewString()),
					Kind: metav1.GroupVersionKind{
						Group:   "",
						Version: "v1",
						Kind:    "Pod",
					},
					Resource: metav1.GroupVersionResource{
						Group:    "",
						Version:  "v1",
						Resource: "pods",
					},
					SubResource: "",
					RequestKind: &metav1.GroupVersionKind{
						Group:   "",
						Version: "v1",
						Kind:    "Pod",
					},
					RequestResource: &metav1.GroupVersionResource{
						Group:    "",
						Version:  "v1",
						Resource: "pods",
					},
					RequestSubResource: "",
					Name:               "",
					Namespace:          "default",
					Operation:          admissionv1.Create,
					Object:             runtime.RawExtension{},
					OldObject:          runtime.RawExtension{},
					DryRun:             nil,
					Options:            runtime.RawExtension{},
				},
			},
			pod: v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
			},
			matcher: gomega.Equal(admission.Response{
				Patches: nil,
				AdmissionResponse: admissionv1.AdmissionResponse{
					UID:     "",
					Allowed: true,
					Result: &metav1.Status{
						TypeMeta: metav1.TypeMeta{},
						ListMeta: metav1.ListMeta{},
						Status:   "",
						Message:  "",
						Reason:   "",
						Details:  nil,
						Code:     200,
					},
					Patch:            nil,
					PatchType:        nil,
					AuditAnnotations: nil,
					Warnings:         nil,
				},
			}),
		},
		"should mutate isvc pods": {
			configMap: v1.ConfigMap{
				TypeMeta: metav1.TypeMeta{
					Kind:       "ConfigMap",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      constants.InferenceServiceConfigMapName,
					Namespace: constants.OMENamespace,
				},
				Immutable:  nil,
				BinaryData: nil,
			},
			request: admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					UID: types.UID(uuid.NewString()),
					Kind: metav1.GroupVersionKind{
						Group:   "",
						Version: "v1",
						Kind:    "Pod",
					},
					Resource: metav1.GroupVersionResource{
						Group:    "",
						Version:  "v1",
						Resource: "pods",
					},
					SubResource: "",
					RequestKind: &metav1.GroupVersionKind{
						Group:   "",
						Version: "v1",
						Kind:    "Pod",
					},
					RequestResource: &metav1.GroupVersionResource{
						Group:    "",
						Version:  "v1",
						Resource: "pods",
					},
					RequestSubResource: "",
					Name:               "",
					Namespace:          "default",
					Operation:          admissionv1.Create,
					Object:             runtime.RawExtension{},
					OldObject:          runtime.RawExtension{},
					DryRun:             nil,
					Options:            runtime.RawExtension{},
				},
			},
			pod: v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						constants.InferenceServicePodLabelKey: "isvc-pod",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name: constants.MainContainerName,
						},
					},
				},
			},
			matcher: gomega.BeEquivalentTo(admission.Response{
				Patches: []jsonpatch.JsonPatchOperation{
					{
						Operation: "add",
						Path:      "/metadata/annotations",
						Value: map[string]interface{}{
							"ome.io/enable-metric-aggregation":  "",
							"ome.io/enable-prometheus-scraping": "",
						},
					},
					{
						Operation: "add",
						Path:      "/metadata/namespace",
						Value:     "default",
					},
				},
				AdmissionResponse: admissionv1.AdmissionResponse{
					UID:              "",
					Allowed:          true,
					Result:           nil,
					Patch:            nil,
					PatchType:        (*admissionv1.PatchType)(proto.String(string(admissionv1.PatchTypeJSONPatch))),
					AuditAnnotations: nil,
					Warnings:         nil,
				},
			}),
		},
		"should mutate training pods": {
			configMap: v1.ConfigMap{
				TypeMeta: metav1.TypeMeta{
					Kind:       "ConfigMap",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      constants.InferenceServiceConfigMapName,
					Namespace: constants.OMENamespace,
				},
				Immutable:  nil,
				BinaryData: nil,
			},
			request: admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					UID: types.UID(uuid.NewString()),
					Kind: metav1.GroupVersionKind{
						Group:   "",
						Version: "v1",
						Kind:    "Pod",
					},
					Resource: metav1.GroupVersionResource{
						Group:    "",
						Version:  "v1",
						Resource: "pods",
					},
					SubResource: "",
					RequestKind: &metav1.GroupVersionKind{
						Group:   "",
						Version: "v1",
						Kind:    "Pod",
					},
					RequestResource: &metav1.GroupVersionResource{
						Group:    "",
						Version:  "v1",
						Resource: "pods",
					},
					RequestSubResource: "",
					Name:               "",
					Namespace:          "default",
					Operation:          admissionv1.Create,
					Object:             runtime.RawExtension{},
					OldObject:          runtime.RawExtension{},
					DryRun:             nil,
					Options:            runtime.RawExtension{},
				},
			},
			pod: v1.Pod{
				TypeMeta: metav1.TypeMeta{
					Kind:       "Pod",
					APIVersion: "v1",
				},
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						constants.TrainingJobPodLabelKey: "trainingjob",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name: "trainer",
						},
					},
				},
			},
			matcher: gomega.BeEquivalentTo(admission.Response{
				Patches: []jsonpatch.JsonPatchOperation{
					{
						Operation: "add",
						Path:      "/metadata/annotations",
						Value: map[string]interface{}{
							"ome.io/enable-metric-aggregation":  "",
							"ome.io/enable-prometheus-scraping": "",
						},
					},
					{
						Operation: "add",
						Path:      "/metadata/namespace",
						Value:     "default",
					},
				},
				AdmissionResponse: admissionv1.AdmissionResponse{
					UID:              "",
					Allowed:          true,
					Result:           nil,
					Patch:            nil,
					PatchType:        (*admissionv1.PatchType)(proto.String(string(admissionv1.PatchTypeJSONPatch))),
					AuditAnnotations: nil,
					Warnings:         nil,
				},
			}),
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := c.Create(context.TODO(), &tc.configMap); err != nil {
				t.Errorf("failed to create config map: %v", err)
			}
			byteData, err := json.Marshal(tc.pod)
			if err != nil {
				t.Errorf("failed to marshal pod data: %v", err)
			}
			tc.request.Object.Raw = byteData
			res := mutator.Handle(context.TODO(), tc.request)
			sortPatches(res.Patches)
			g.Expect(res).Should(tc.matcher)
			if err := c.Delete(context.TODO(), &tc.configMap); err != nil {
				t.Errorf("failed to delete configmap %v", err)
			}
		})
	}
}

// TestMutator_Handle_MalformedInjectorConfig verifies that a bad injector
// block in inferenceservice-config surfaces as an admission error instead
// of panicking the webhook handler.
func TestMutator_Handle_MalformedInjectorConfig(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	omeNamespace := v1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: constants.OMENamespace},
	}
	if err := c.Create(context.TODO(), &omeNamespace); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("failed to create namespace: %v", err)
	}
	mutator := Mutator{Client: c, Clientset: clientset, Decoder: admission.NewDecoder(c.Scheme())}

	for name, key := range map[string]string{
		"servingSidecar":   servingSidecarConfigMapKeyName,
		"fineTunedAdapter": fineTunedAdapterConfigMapKeyName,
	} {
		t.Run(name, func(t *testing.T) {
			configMap := v1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      constants.InferenceServiceConfigMapName,
					Namespace: constants.OMENamespace,
				},
				Data: map[string]string{key: `{"image": not-json`},
			}
			if err := c.Create(context.TODO(), &configMap); err != nil {
				t.Fatalf("failed to create config map: %v", err)
			}
			defer func() {
				if err := c.Delete(context.TODO(), &configMap); err != nil {
					t.Errorf("failed to delete configmap: %v", err)
				}
			}()

			pod := v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{constants.InferenceServicePodLabelKey: "isvc-pod"},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{{Name: constants.MainContainerName}},
				},
			}
			raw, err := json.Marshal(pod)
			g.Expect(err).To(gomega.BeNil())

			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					UID:       types.UID(uuid.NewString()),
					Namespace: "default",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: raw},
				},
			}

			var res admission.Response
			g.Expect(func() { res = mutator.Handle(context.TODO(), req) }).NotTo(gomega.Panic())
			g.Expect(res.Allowed).To(gomega.BeFalse())
			g.Expect(res.Result.Code).To(gomega.Equal(int32(500)))
		})
	}
}

// sortPatches sorts the slice of patches by Path so that the comparison works
// when there are > 1 patches. Note: make sure the matcher Patches are sorted.
func sortPatches(patches []jsonpatch.JsonPatchOperation) {
	if len(patches) > 1 {
		sort.Slice(patches, func(i, j int) bool {
			return patches[i].Path < patches[j].Path
		})
	}
}

// TestMutator_Handle_MissingConfigMap verifies that admission of a
// labeled pod is denied with a 500 when inferenceservice-config is
// absent — the failurePolicy=Fail contract means a missing config
// surfaces loudly instead of admitting an uninjected pod.
func TestMutator_Handle_MissingConfigMap(t *testing.T) {
	mutator := Mutator{Client: c, Clientset: clientset, Decoder: admission.NewDecoder(c.Scheme())}

	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{constants.InferenceServicePodLabelKey: "isvc-pod"},
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{{Name: constants.MainContainerName}},
		},
	}
	raw, err := json.Marshal(pod)
	require.NoError(t, err)

	res := mutator.Handle(context.TODO(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			UID:       types.UID(uuid.NewString()),
			Namespace: "default",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	assert.False(t, res.Allowed)
	require.NotNil(t, res.Result)
	assert.Equal(t, int32(500), res.Result.Code)
}

// TestMutatorChain_ReinvocationIdempotent runs the full injector chain
// twice over one pod and requires the second pass to be a no-op. The
// webhook registers with reinvocationPolicy=IfNeeded, so any other
// mutating webhook in the cluster can trigger a re-run against the
// already-mutated pod; a non-idempotent injector would stack duplicate
// env/volumes/containers.
func TestMutatorChain_ReinvocationIdempotent(t *testing.T) {
	mutator := Mutator{Client: fakeclient.New(t)}

	configMap := configMapWithRDMAFixture(t, shippedConfigMap(t))
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "chain-pod",
			Namespace: "default",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "chain-isvc",
			},
			Annotations: map[string]string{
				constants.RDMAAutoInjectAnnotationKey:              "true",
				constants.RuntimeShmProfileAnnotationKey:           "default",
				constants.RuntimeProbeProfileAnnotationKey:         "sglang-http",
				constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
			},
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{{Name: DefaultContainerName}},
		},
	}

	require.NoError(t, mutator.mutate(pod, configMap))
	// Sanity: the first pass actually injected work for every
	// annotation-gated injector in the chain.
	require.NotEmpty(t, pod.Spec.Containers[0].Env, "rdma profile env expected")
	require.NotEmpty(t, pod.Spec.Volumes, "rdma/shm volumes expected")
	require.NotNil(t, pod.Spec.Containers[0].ReadinessProbe, "probe profile expected")
	require.Equal(t, "true", pod.Annotations[constants.PrometheusScrapeAnnotationKey])

	first := pod.DeepCopy()
	require.NoError(t, mutator.mutate(pod, configMap))
	assert.Equal(t, first, pod, "second mutate pass must be a byte-for-byte no-op")
}

// Pod admission reports which configuration blocks are missing.

func TestMutator_ReportOnce_WritesEachBlockOnce(t *testing.T) {
	mutator := &Mutator{}

	assert.True(t, mutator.reportOnce(RDMAConfigKeyName, "nothing"), "the first report of a block is written")
	assert.False(t, mutator.reportOnce(RDMAConfigKeyName, "nothing"), "the second report of the same block is not")
	assert.True(t, mutator.reportOnce(RuntimeProfilesConfigKeyName, "nothing"), "another block is reported on its own")
}

func TestMutate_EmptyConfigMapAdmitsTheWholeChainWithoutTables(t *testing.T) {
	mutator := &Mutator{Client: fakeclient.New(t)}
	pod := makePod(map[string]string{
		constants.RDMAAutoInjectAnnotationKey:              "true",
		constants.RuntimeShmProfileAnnotationKey:           "default",
		constants.RuntimeProbeProfileAnnotationKey:         "sglang-http",
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
		constants.EnableMetricAggregation:                  "true",
		constants.SetPrometheusAnnotation:                  "true",
	}, defaultContainer(), v1.Container{Name: "queue-proxy"})

	require.NoError(t, mutator.mutate(pod, &v1.ConfigMap{Data: map[string]string{}}))

	main := pod.Spec.Containers[0]
	assert.Empty(t, main.Env, "no rdma block, no env")
	assert.Nil(t, main.ReadinessProbe, "no runtimeProfiles block, no probes")
	assert.Empty(t, pod.Spec.Containers[1].Env, "no metrics ports, nothing on queue-proxy")
	assert.NotContains(t, pod.Annotations, constants.PrometheusPortAnnotationKey)
	assert.Len(t, pod.Spec.Volumes, 1, "the shm profile needs no table and still mounts /dev/shm")
	assert.Equal(t, DshmVolumeName, pod.Spec.Volumes[0].Name)
}

// The shipped configuration determines which changes a pod receives.

var updateMutatedPods = flag.Bool("update", false, "rewrite testdata/mutated_pods.golden.json from this run")

// mutationFixtures is one pod per path the annotation-gated injectors take:
// the RDMA profiles and their merge rules, the probe and observability
// profiles with and without a port, metrics aggregation and scraping in
// every combination, and the whole chain on one pod.
func mutationFixtures() []struct {
	name string
	pod  *v1.Pod
} {
	container := func(name string) v1.Container { return v1.Container{Name: name} }
	queueProxy := v1.Container{Name: "queue-proxy", Ports: []v1.ContainerPort{{Name: "http-usermetric", ContainerPort: 9091, Protocol: "TCP"}}}
	rdma := func(extra map[string]string) map[string]string {
		annos := map[string]string{constants.RDMAAutoInjectAnnotationKey: "true"}
		for k, v := range extra {
			annos[k] = v
		}
		return annos
	}
	withEnv := container(DefaultContainerName)
	withEnv.Env = []v1.EnvVar{{Name: "NCCL_DEBUG", Value: "WARN"}}
	withEnv.VolumeMounts = []v1.VolumeMount{{Name: "dshm", MountPath: "/dev/shm"}}
	withEnv.SecurityContext = &v1.SecurityContext{Capabilities: &v1.Capabilities{Add: []v1.Capability{"SYS_PTRACE"}}}
	withReadiness := container(DefaultContainerName)
	withReadiness.ReadinessProbe = &v1.Probe{ProbeHandler: v1.ProbeHandler{HTTPGet: &v1.HTTPGetAction{Path: "/custom", Port: intstr.FromInt32(1234)}}}
	networksPod := makePod(rdma(map[string]string{constants.RDMAProfileAnnotationKey: "multus-attachments", MultusNetworksAnnotation: `[{"name":"rdma0-macvlan","namespace":"multus-system"},{"name":"other","namespace":"net"}]`}), container(DefaultContainerName))
	return []struct {
		name string
		pod  *v1.Pod
	}{
		{"rdma default profile", makePod(rdma(nil), container(DefaultContainerName))},
		{"rdma default profile merges with the container's own values", makePod(rdma(nil), withEnv)},
		{"rdma default profile on a named container", makePod(rdma(map[string]string{constants.RDMAContainerNameAnnotationKey: "engine"}), container("engine"), container("sidecar"))},
		{"rdma default profile skips a pod without the container", makePod(rdma(nil), container("other"))},
		{"rdma named env-only profile", makePod(rdma(map[string]string{constants.RDMAProfileAnnotationKey: "collective-env"}), container(DefaultContainerName))},
		{"rdma named networks-only profile merges the existing annotation", networksPod},
		{"probe profile with the default port", makePod(map[string]string{constants.RuntimeProbeProfileAnnotationKey: "sglang-http"}, container(DefaultContainerName))},
		{"probe profile with a named port keeps an existing probe", makePod(map[string]string{constants.RuntimeProbeProfileAnnotationKey: "vllm-http", constants.RuntimeProbePortAnnotationKey: "8080"}, withReadiness)},
		{"observability profile with the default port", makePod(map[string]string{constants.RuntimeObservabilityProfileAnnotationKey: "prometheus"}, container(DefaultContainerName))},
		{"observability profile with a named port keeps an existing annotation", makePod(map[string]string{constants.RuntimeObservabilityProfileAnnotationKey: "prometheus", constants.RuntimeObservabilityPortAnnotationKey: "9090", constants.PrometheusPathAnnotationKey: "/own"}, container(DefaultContainerName))},
		{"metrics aggregation and scraping on", makePod(map[string]string{constants.EnableMetricAggregation: "true", constants.SetPrometheusAnnotation: "true"}, container(DefaultContainerName), queueProxy)},
		{"metrics aggregation on with the container's own port and path", makePod(map[string]string{constants.EnableMetricAggregation: "true", constants.SetPrometheusAnnotation: "true", constants.ContainerPrometheusPortKey: "9500", constants.ContainerPrometheusPathKey: "/stats"}, container(DefaultContainerName), queueProxy)},
		{"metrics scraping on without aggregation", makePod(map[string]string{constants.EnableMetricAggregation: "false", constants.SetPrometheusAnnotation: "true"}, container(DefaultContainerName), queueProxy)},
		{"metrics aggregation on without a queue-proxy", makePod(map[string]string{constants.EnableMetricAggregation: "true", constants.SetPrometheusAnnotation: "true"}, container(DefaultContainerName))},
		{"metrics switches left to the ConfigMap", makePod(nil, container(DefaultContainerName), queueProxy)},
		{"the whole chain on one pod", makePod(map[string]string{
			constants.RDMAAutoInjectAnnotationKey:              "true",
			constants.RuntimeShmProfileAnnotationKey:           "default",
			constants.RuntimeProbeProfileAnnotationKey:         "sglang-http",
			constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
			constants.EnableMetricAggregation:                  "true",
			constants.SetPrometheusAnnotation:                  "true",
		}, container(DefaultContainerName), queueProxy)},
	}
}

// TestMutate_ShippedConfigGivesTheGoldenPods runs every fixture through the
// webhook with the ConfigMap the kustomize profile ships, its empty rdma
// block filled with the fixture table the way a cluster's values file fills it,
// and compares the admitted pods with testdata/mutated_pods.golden.json, so
// the shipped tables keep producing the pods they produce today. Run with
// -update to rewrite the golden from this run.
func TestMutate_ShippedConfigGivesTheGoldenPods(t *testing.T) {
	mutator := Mutator{Client: fakeclient.New(t)}
	configMap := configMapWithRDMAFixture(t, shippedConfigMap(t))
	type entry struct {
		Name string  `json:"name"`
		Pod  *v1.Pod `json:"pod"`
	}
	var got []entry
	for _, fixture := range mutationFixtures() {
		require.NoError(t, mutator.mutate(fixture.pod, configMap), fixture.name)
		got = append(got, entry{Name: fixture.name, Pod: fixture.pod})
	}
	rendered, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	rendered = append(rendered, '\n')

	golden := filepath.Join("testdata", "mutated_pods.golden.json")
	if *updateMutatedPods {
		require.NoError(t, os.MkdirAll(filepath.Dir(golden), 0o755))
		require.NoError(t, os.WriteFile(golden, rendered, 0o644))
		return
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(rendered), "the shipped ConfigMap must give the golden pods; run with -update after a deliberate change")
}

// Pod admission applies the configured changes and reports errors.

// injectionConfig supplies distinct ports, paths and images so a patch identifies its settings.
func injectionConfig() *v1.ConfigMap {
	const agent = `"authType":"example","compartmentId":"example","region":"region-a",
		"cpuLimit":"1","cpuRequest":"100m","memoryLimit":"1Gi","memoryRequest":"100Mi"`
	return &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data: map[string]string{
			"metricsAggregator": `{"enableMetricAggregation":"true","enablePrometheusScraping":"false",
				"containerPort":7101,"aggregatePort":7102,"podPrometheusPort":7103,"path":"/stats"}`,
			"fineTunedAdapter": `{"image":"example-adapter",` + agent + `}`,
			"servingSidecar":   `{"image":"example-sidecar",` + agent + `}`,
			"modelPaths": `{"modelMountPath":"/model","fineTunedWeightDownloadPath":"/download",
				"fineTunedWeightMountPathPrefix":"/weights"}`,
			"rdma": `{"defaultProfile":"network-a","profiles":{"network-a":{
				"volumeMounts":[{"name":"device","mountPath":"/device"}]}}}`,
			"runtimeProfiles": `{"defaultPort":7200,"probes":{"readiness":{"periodSeconds":4}}}`,
		},
	}
}

// injectionPod sets both metrics switches so only the requested injections change the pod.
func injectionPod(annotations map[string]string) *v1.Pod {
	settings := map[string]string{constants.EnableMetricAggregation: "false", constants.SetPrometheusAnnotation: "false"}
	maps.Copy(settings, annotations)
	return makePod(settings, defaultContainer())
}

// podWithMounts gives both profiles an existing volume and one mount to append after.
func podWithMounts(annotations map[string]string) *v1.Pod {
	pod := injectionPod(annotations)
	for _, name := range []string{"data", "device", "dshm"} {
		pod.Spec.Volumes = append(pod.Spec.Volumes, v1.Volume{Name: name, VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}})
	}
	pod.Spec.Containers[0].VolumeMounts = []v1.VolumeMount{{Name: "data", MountPath: "/data"}}
	return pod
}

// admitInjectionPod sends a labeled pod through the webhook and serializes the response Kubernetes receives.
func admitInjectionPod(t *testing.T, pod *v1.Pod, config *v1.ConfigMap, weightClient client.Client) admission.Response {
	t.Helper()
	pod.Labels = map[string]string{constants.InferenceServicePodLabelKey: "example-service"}
	pod.Namespace = "team-a"
	raw, err := json.Marshal(pod)
	require.NoError(t, err)
	request := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: admissionv1.Create, Namespace: pod.Namespace, Object: runtime.RawExtension{Raw: raw},
	}}
	mutator := Mutator{Client: weightClient, Clientset: fake.NewClientset(config), Decoder: admission.NewDecoder(weightClient.Scheme())}
	response := mutator.Handle(t.Context(), request)
	require.NoError(t, response.Complete(request))
	return response
}

const adapterPatch = `[{"op":"add","path":"/spec/initContainers","value":[{
	"args":["fine-tuned-adapter","--config","/ome-agent.yaml","--debug"],
	"env":[{"name":"OME_AGENT_AUTH_TYPE","value":"example"},{"name":"OME_AGENT_COMPARTMENT_ID","value":"example"},
		{"name":"OME_AGENT_REGION","value":"region-a"},{"name":"OME_AGENT_UNZIPPED_FINE_TUNED_WEIGHT_DIRECTORY","value":"/model"},
		{"name":"OME_AGENT_ZIPPED_FINE_TUNED_WEIGHT_DIRECTORY","value":"/download"},{"name":"OME_AGENT_MODEL_BUCKET_NAME","value":"bucket"},
		{"name":"OME_AGENT_MODEL_NAMESPACE","value":"example"},{"name":"OME_AGENT_MODEL_OBJECT_NAME","value":"adapter"}],
	"image":"example-adapter","name":"fine-tuned-adapter",
	"resources":{"limits":{"cpu":"1","memory":"1Gi"},"requests":{"cpu":"100m","memory":"100Mi"}},
	"terminationMessagePolicy":"FallbackToLogsOnError",
	"volumeMounts":[{"mountPath":"/download","name":"model-empty-dir"},{"mountPath":"/model","name":"model-empty-dir"}]
}]}]`

const sidecarPatch = `[{"op":"add","path":"/spec/containers/1","value":{
	"args":["serving-agent","--config","/ome-agent.yaml","--debug"],
	"env":[{"name":"OME_AGENT_AUTH_TYPE","value":"example"},{"name":"OME_AGENT_COMPARTMENT_ID","value":"example"},
		{"name":"OME_AGENT_REGION","value":"region-a"},{"name":"OME_AGENT_UNZIPPED_FINE_TUNED_WEIGHT_DIRECTORY","value":"/weights/lora"},
		{"name":"OME_AGENT_ZIPPED_FINE_TUNED_WEIGHT_DIRECTORY","value":"/download"}],
	"image":"example-sidecar","name":"serving-sidecar",
	"resources":{"limits":{"cpu":"1","memory":"1Gi"},"requests":{"cpu":"100m","memory":"100Mi"}},
	"terminationMessagePolicy":"FallbackToLogsOnError",
	"volumeMounts":[{"mountPath":"/download","name":"model-empty-dir","subPath":"download"},
		{"mountPath":"/weights/lora","name":"model-empty-dir","subPath":"finetuned"}]
}}]`

// TestPodAdmissionInjectionPatches checks the wire bytes for each injection and for two ordered additions to one mount list.
func TestPodAdmissionInjectionPatches(t *testing.T) {
	const deviceMount = `{"op":"add","path":"/spec/containers/0/volumeMounts/1","value":{"mountPath":"/device","name":"device"}}`
	const sharedMount = `{"mountPath":"/dev/shm","name":"dshm"}`
	probePod := injectionPod(map[string]string{constants.RuntimeProbeProfileAnnotationKey: "vllm-http"})
	existingProbe := &v1.Probe{ProbeHandler: v1.ProbeHandler{Exec: &v1.ExecAction{Command: []string{"true"}}}}
	probePod.Spec.Containers[0].StartupProbe = existingProbe
	probePod.Spec.Containers[0].LivenessProbe = existingProbe
	weightClient := fakeClientWithWeight(t, "weight", "oci://n/example/b/bucket/o/adapter")
	cases := []struct {
		name  string
		pod   *v1.Pod
		patch string
	}{
		{"no injection requested", injectionPod(nil), ""},
		{"metrics switches from configuration", makePod(nil, defaultContainer()),
			`[{"op":"add","path":"/metadata/annotations","value":{"ome.io/enable-metric-aggregation":"true","ome.io/enable-prometheus-scraping":"false"}}]`},
		{"adapter downloads the named weight", injectionPod(map[string]string{constants.FineTunedAdapterInjectionKey: "weight"}), adapterPatch},
		{"sidecar serves the selected strategy", injectionPod(map[string]string{
			constants.ServingSidecarInjectionKey: "true", constants.FineTunedWeightFTStrategyKey: "lora"}), sidecarPatch},
		{"network profile adds its mount", podWithMounts(map[string]string{constants.RDMAAutoInjectAnnotationKey: "true"}), "[" + deviceMount + "]"},
		{"shared memory adds its mount", podWithMounts(map[string]string{constants.RuntimeShmProfileAnnotationKey: "default"}),
			`[{"op":"add","path":"/spec/containers/0/volumeMounts/1","value":` + sharedMount + `}]`},
		{"probe profile supplies readiness", probePod,
			`[{"op":"add","path":"/spec/containers/0/readinessProbe","value":{"httpGet":{"path":"/health","port":7200},"periodSeconds":4}}]`},
		{"observability supplies the scrape port", injectionPod(map[string]string{constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
			constants.PrometheusScrapeAnnotationKey: "true", constants.PrometheusPathAnnotationKey: "/custom"}),
			`[{"op":"add","path":"/metadata/annotations/prometheus.io~1port","value":"7200"}]`},
		{"network mount precedes shared memory", podWithMounts(map[string]string{
			constants.RDMAAutoInjectAnnotationKey: "true", constants.RuntimeShmProfileAnnotationKey: "default"}),
			"[" + deviceMount + `,{"op":"add","path":"/spec/containers/0/volumeMounts/2","value":` + sharedMount + `}]`},
	}
	for _, row := range cases {
		t.Run(row.name, func(t *testing.T) {
			response := admitInjectionPod(t, row.pod, injectionConfig(), weightClient)
			require.True(t, response.Allowed, response.Result.Message)
			var want bytes.Buffer
			if row.patch != "" {
				require.NoError(t, json.Compact(&want, []byte(row.patch)))
			}
			require.Equal(t, want.Bytes(), response.Patch)
		})
	}
}

func TestPodInjectionReportsMissingMetricsScrapePort(t *testing.T) {
	config := injectionConfig()
	config.Data[MetricsAggregatorConfigMapKeyName] = `{"containerPort":7101,"path":"/stats","aggregatePort":7102}`
	mutator := &Mutator{}
	require.NoError(t, mutator.mutate(injectionPod(nil), config))
	requireInjectionReports(t, mutator, []string{MetricsAggregatorConfigMapKeyName})
}

// TestPodInjectionConfigurationErrors checks which error and reports precede the first pod change or weight lookup.
func TestPodInjectionConfigurationErrors(t *testing.T) {
	const truncated = "unexpected end of JSON input"
	cases := []struct {
		block, message string
		reports        []string
	}{
		{"metricsAggregator", "unable to unmarshall metricsAggregator json string due to " + truncated + " ", nil},
		{"fineTunedAdapter", "unable to unmarshal fineTunedAdapter json string: " + truncated, []string{"metricsAggregator"}},
		{"modelPaths", `unable to parse "modelPaths" config json: ` + truncated, []string{"metricsAggregator"}},
		{"servingSidecar", "unable to unmarshal servingSidecar json string: " + truncated, []string{"metricsAggregator"}},
		{"rdma", "unable to unmarshal rdma json string: " + truncated, []string{"metricsAggregator"}},
		{"runtimeProfiles", "unable to unmarshal runtimeProfiles json string: " + truncated, []string{"metricsAggregator", "rdma"}},
	}
	for index, row := range cases {
		t.Run(row.block, func(t *testing.T) {
			config := injectionConfig()
			delete(config.Data, "metricsAggregator")
			delete(config.Data, "rdma")
			for _, invalid := range cases[index:] {
				config.Data[invalid.block] = "{"
			}
			reads := fakeclient.CountingVerb(fakeclient.Get)
			mutator := &Mutator{Client: fakeclient.New(t, reads)}
			pod := makePod(map[string]string{constants.FineTunedAdapterInjectionKey: "missing"}, defaultContainer())
			before := pod.DeepCopy()
			require.EqualError(t, mutator.mutate(pod, config), row.message)
			require.Equal(t, before, pod)
			require.Zero(t, reads.Count())
			requireInjectionReports(t, mutator, row.reports)
		})
	}
}

// requireInjectionReports checks every block the webhook has reported for this configuration.
func requireInjectionReports(t *testing.T, mutator *Mutator, want []string) {
	t.Helper()
	var got []string
	mutator.reported.Range(func(key, _ any) bool {
		got = append(got, key.(string))
		return true
	})
	require.ElementsMatch(t, want, got)
}

// TestPodInjectionReports checks the three independent reasons to log incomplete settings.
func TestPodInjectionReports(t *testing.T) {
	for _, block := range []string{"metricsAggregator", "rdma", "runtimeProfiles", "none"} {
		t.Run(block, func(t *testing.T) {
			config := injectionConfig()
			delete(config.Data, block)
			mutator := &Mutator{}
			require.NoError(t, mutator.mutate(injectionPod(nil), config))
			var want []string
			if block != "none" {
				want = []string{block}
			}
			requireInjectionReports(t, mutator, want)
		})
	}
}

func TestPodInjectionLogsMissingBlocksOnceInReadOrder(t *testing.T) {
	type notice struct{ Block, Effect string }
	var notices []notice
	previous := log
	log = funcr.NewJSON(func(line string) {
		var entry notice
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		notices = append(notices, entry)
	}, funcr.Options{})
	t.Cleanup(func() { log = previous })

	mutator := &Mutator{}
	config := &v1.ConfigMap{}
	require.NoError(t, mutator.mutate(injectionPod(nil), config))
	require.NoError(t, mutator.mutate(injectionPod(nil), config))
	require.Equal(t, []notice{
		{MetricsAggregatorConfigMapKeyName, "metrics aggregation and scraping inject nothing until containerPort, path, aggregatePort and podPrometheusPort are set"},
		{RDMAConfigKeyName, "pods that ask for RDMA injection get nothing until rdma.profiles names a profile; a chart install ships none, the cluster's values file carries its fabric table"},
		{RuntimeProfilesConfigKeyName, "probe profiles inject nothing, and observability profiles serve only pods that name a port, until it is set"},
	}, notices)
}

// TestPodAdmissionInjectionErrors checks that the first failing injection supplies the admission error.
func TestPodAdmissionInjectionErrors(t *testing.T) {
	cases := []struct {
		name        string
		annotations map[string]string
		message     string
	}{
		{"adapter before sidecar", map[string]string{constants.FineTunedAdapterInjectionKey: "missing", constants.ServingSidecarInjectionKey: "true"},
			"failed to resolve fine-tuned weight URI for missing: No FineTunedWeight with the name: missing"},
		{"sidecar before network", map[string]string{constants.ServingSidecarInjectionKey: "true", constants.RDMAAutoInjectAnnotationKey: "true", constants.RDMAProfileAnnotationKey: "other"},
			"failed to get the fine-tuned weight FT strategy for the serving sidecar"},
		{"network before shared memory", map[string]string{constants.RDMAAutoInjectAnnotationKey: "true", constants.RDMAProfileAnnotationKey: "other", constants.RuntimeShmProfileAnnotationKey: "other"},
			"unknown RDMA profile: other"},
		{"shared memory before probes", map[string]string{constants.RuntimeShmProfileAnnotationKey: "other", constants.RuntimeProbeProfileAnnotationKey: "other"},
			"unknown shm profile: other"},
		{"probes before observability", map[string]string{constants.RuntimeProbeProfileAnnotationKey: "other", constants.RuntimeObservabilityProfileAnnotationKey: "other"},
			"unknown probe profile: other"},
		{"invalid probe port", map[string]string{constants.RuntimeProbeProfileAnnotationKey: "vllm-http", constants.RuntimeProbePortAnnotationKey: "bad"},
			`invalid port "bad" (annotation runtime.ome.io/probe-port)`},
		{"unknown observability profile", map[string]string{constants.RuntimeObservabilityProfileAnnotationKey: "other"}, "unknown observability profile: other"},
		{"invalid observability port", map[string]string{constants.RuntimeObservabilityProfileAnnotationKey: "prometheus", constants.RuntimeObservabilityPortAnnotationKey: "bad"},
			`invalid port "bad" (annotation runtime.ome.io/observability-port)`},
	}
	weightClient := fakeclient.New(t)
	for _, row := range cases {
		t.Run(row.name, func(t *testing.T) {
			response := admitInjectionPod(t, injectionPod(row.annotations), injectionConfig(), weightClient)
			require.False(t, response.Allowed)
			require.EqualValues(t, http.StatusInternalServerError, response.Result.Code)
			require.Equal(t, row.message, response.Result.Message)
			require.Empty(t, response.Patch)
		})
	}
}

// TestPodInjectionStopsAtMissingWeight checks the changes made on either side of the weight lookup.
func TestPodInjectionStopsAtMissingWeight(t *testing.T) {
	reads := fakeclient.CountingVerb(fakeclient.Get)
	mutator := &Mutator{Client: fakeclient.New(t, reads)}
	pod := makePod(map[string]string{constants.FineTunedAdapterInjectionKey: "missing", constants.RuntimeShmProfileAnnotationKey: "default"}, defaultContainer())
	want := pod.DeepCopy()
	want.Annotations[constants.EnableMetricAggregation] = "true"
	want.Annotations[constants.SetPrometheusAnnotation] = "false"

	require.EqualError(t, mutator.mutate(pod, injectionConfig()), "failed to resolve fine-tuned weight URI for missing: No FineTunedWeight with the name: missing")
	require.Equal(t, []client.ObjectKey{{Name: "missing"}}, reads.Keys())
	require.Equal(t, want, pod)
}

func TestPodAdmissionUsesScrapePortWithoutRuntimeSettings(t *testing.T) {
	config := injectionConfig()
	delete(config.Data, RuntimeProfilesConfigKeyName)
	pod := injectionPod(map[string]string{
		constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
		constants.RuntimeObservabilityPortAnnotationKey:    "9123",
		constants.PrometheusScrapeAnnotationKey:            "true",
		constants.PrometheusPathAnnotationKey:              "/custom",
	})
	response := admitInjectionPod(t, pod, config, fakeclient.New(t))
	require.True(t, response.Allowed, response.Result.Message)
	require.Equal(t, `[{"op":"add","path":"/metadata/annotations/prometheus.io~1port","value":"9123"}]`, string(response.Patch))
}

// TestPodAdmissionProfileErrors checks invalid settings that require both a profile and a pod value.
func TestPodAdmissionProfileErrors(t *testing.T) {
	for _, row := range []struct {
		name, block, value string
		annotations        map[string]string
		message            string
	}{
		{"relative model directory", "modelPaths", `{"modelMountPath":"relative"}`, nil,
			`invalid modelPaths config, modelMountPath must be an absolute clean path, got "relative"`},
		{"network profile unspecified", "rdma", `{"profiles":{"network-a":{}}}`, map[string]string{constants.RDMAAutoInjectAnnotationKey: "true"},
			"no RDMA profile: the pod names none and rdma sets no defaultProfile"},
		{"invalid network attachments", "rdma", `{"defaultProfile":"network-a","profiles":{"network-a":{"networks":[{"name":"device"}]}}}`,
			map[string]string{constants.RDMAAutoInjectAnnotationKey: "true", MultusNetworksAnnotation: "["},
			"rdma-injector: k8s.v1.cni.cncf.io/networks annotation is not a valid JSON array: unexpected end of JSON input"},
	} {
		t.Run(row.name, func(t *testing.T) {
			config := injectionConfig()
			config.Data[row.block] = row.value
			response := admitInjectionPod(t, injectionPod(row.annotations), config, fakeclient.New(t))
			require.False(t, response.Allowed)
			require.Equal(t, row.message, response.Result.Message)
		})
	}
}

// TestPodAdmissionWeightErrors checks that storage errors name the weight the pod requested.
func TestPodAdmissionWeightErrors(t *testing.T) {
	for _, row := range []struct{ name, address, message string }{
		{"no storage", "", "fine-tuned weight weight has no storage URI"},
		{"wrong scheme", "s3://bucket/weight", "invalid OCI storage URI format: missing oci:// prefix"},
		{"missing segments", "oci://bucket", "invalid OCI storage URI format. Expected: oci://n/{namespace}/b/{bucket}/o/{object_path}"},
		{"empty bucket", "oci://n/example/b//o/weight", "the OCI storage URI oci://n/example/b//o/weight names no bucket"},
		{"empty object", "oci://n/example/b/bucket/o/", "the OCI storage URI oci://n/example/b/bucket/o/ names no object path after /o/"},
	} {
		t.Run(row.name, func(t *testing.T) {
			weight := &v1beta1.FineTunedWeight{ObjectMeta: metav1.ObjectMeta{Name: "weight"}}
			if row.address != "" {
				weight.Spec.Storage = &v1beta1.StorageSpec{StorageUri: &row.address}
			}
			pod := injectionPod(map[string]string{constants.FineTunedAdapterInjectionKey: "weight"})
			response := admitInjectionPod(t, pod, injectionConfig(), fakeclient.New(t, fakeclient.WithObjects(weight)))
			require.False(t, response.Allowed)
			require.Equal(t, "failed to resolve fine-tuned weight URI for weight: "+row.message, response.Result.Message)
		})
	}
}

func TestPodInjectionAcceptsRuntimeSettingsWithoutDefaultPort(t *testing.T) {
	config := injectionConfig()
	config.Data[RuntimeProfilesConfigKeyName] = `{"probes":{"readiness":{"periodSeconds":4}}}`
	pod := injectionPod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "vllm-http",
		constants.RuntimeProbePortAnnotationKey:    "8123",
	})
	mutator := &Mutator{}
	require.NoError(t, mutator.mutate(pod, config))
	requireInjectionReports(t, mutator, nil)
	probe := pod.Spec.Containers[0].ReadinessProbe
	require.NotNil(t, probe)
	require.NotNil(t, probe.HTTPGet)
	require.EqualValues(t, 8123, probe.HTTPGet.Port.IntValue())
}

// changeInjectionSetting changes one field while keeping every other setting valid.
func changeInjectionSetting(t *testing.T, config *v1.ConfigMap, block, field, value string) {
	t.Helper()
	var settings map[string]string
	require.NoError(t, json.Unmarshal([]byte(config.Data[block]), &settings))
	settings[field] = value
	raw, err := json.Marshal(settings)
	require.NoError(t, err)
	config.Data[block] = string(raw)
}

// TestPodAdmissionAgentErrors checks the refusals shared by the adapter and sidecar.
func TestPodAdmissionAgentErrors(t *testing.T) {
	weightClient := fakeClientWithWeight(t, "weight", "oci://n/example/b/bucket/o/adapter")
	for _, agent := range []struct {
		block, typeName, injector string
		annotations               map[string]string
	}{
		{"fineTunedAdapter", "FineTunedAdapterInjector", "fine-tuned adapter injector",
			map[string]string{constants.FineTunedAdapterInjectionKey: "weight"}},
		{"servingSidecar", "ServingSidecarInjector", "serving sidecar injector",
			map[string]string{constants.ServingSidecarInjectionKey: "true", constants.FineTunedWeightFTStrategyKey: "lora"}},
	} {
		for _, row := range []struct{ name, field, value, message string }{
			{"missing image", "image", "", "failed to validate " + agent.typeName + ": Key: '" + agent.typeName + ".Image' Error:Field validation for 'Image' failed on the 'required' tag"},
			{"missing service account", "authType", constants.AuthtypeOKEWorkloadIdentity, "a service account should be specified when using OKEWorkloadIdentity"},
			{"missing main container", "", "", "no main container ome-container specified"},
			{"missing CPU limit", "cpuLimit", "", agent.injector + ": cpuLimit is required"},
			{"missing memory limit", "memoryLimit", "", agent.injector + ": memoryLimit is required"},
			{"missing CPU request", "cpuRequest", "", agent.injector + ": cpuRequest is required"},
			{"missing memory request", "memoryRequest", "", agent.injector + ": memoryRequest is required"},
			{"invalid memory request", "memoryRequest", "2 units", agent.injector + `: invalid memoryRequest "2 units": quantities must match the regular expression '^([+-]?[0-9.]+)([eEinumkKMGTP]*[-+]?[0-9]*)$'`},
		} {
			t.Run(agent.block+"/"+row.name, func(t *testing.T) {
				pod := injectionPod(agent.annotations)
				config := injectionConfig()
				if row.field == "" {
					pod.Spec.Containers[0].Name = "other"
				} else {
					changeInjectionSetting(t, config, agent.block, row.field, row.value)
				}
				response := admitInjectionPod(t, pod, config, weightClient)
				require.False(t, response.Allowed)
				require.Equal(t, row.message, response.Result.Message)
			})
		}
	}
}

func TestPodAdmissionValidatesProbePortWithoutRuntimeSettings(t *testing.T) {
	config := injectionConfig()
	delete(config.Data, RuntimeProfilesConfigKeyName)
	pod := injectionPod(map[string]string{
		constants.RuntimeProbeProfileAnnotationKey: "vllm-http",
		constants.RuntimeProbePortAnnotationKey:    "0",
	})
	response := admitInjectionPod(t, pod, config, fakeclient.New(t))
	require.False(t, response.Allowed)
	require.EqualValues(t, http.StatusInternalServerError, response.Result.Code)
	require.Equal(t, `invalid port "0" (annotation runtime.ome.io/probe-port)`, response.Result.Message)
	require.Empty(t, response.Patch)
}

// TestPodAdmissionMissingModelPaths checks the directory each requested container needs.
func TestPodAdmissionMissingModelPaths(t *testing.T) {
	adapter := map[string]string{constants.FineTunedAdapterInjectionKey: "weight"}
	sidecar := map[string]string{constants.ServingSidecarInjectionKey: "true", constants.FineTunedWeightFTStrategyKey: "lora"}
	for _, row := range []struct {
		name, field string
		annotations map[string]string
	}{
		{"adapter download", "fineTunedWeightDownloadPath", adapter},
		{"model mount", "modelMountPath", adapter},
		{"sidecar download", "fineTunedWeightDownloadPath", sidecar},
		{"sidecar mount", "fineTunedWeightMountPathPrefix", sidecar},
	} {
		t.Run(row.name, func(t *testing.T) {
			config := injectionConfig()
			changeInjectionSetting(t, config, "modelPaths", row.field, "")
			response := admitInjectionPod(t, injectionPod(row.annotations), config, fakeclient.New(t))
			require.False(t, response.Allowed)
			require.Equal(t, "modelPaths."+row.field+" is not set in inferenceservice-config", response.Result.Message)
		})
	}
}

// Each sample measures one invocation. Kubernetes can call the webhook again during creation.
// The fake client serves the ConfigMap in memory.

var updateMutationAllocations = flag.Bool("update-mutation", false, "re-record testdata/mutation_allocations.json from this run")

// Both configurations serve the same pod. Only the RDMA configuration supplies a fabric profile.
type mutationCostFixture struct {
	handler   *admission.Webhook
	clientset *fake.Clientset
	ops       *fakeclient.Operations
	request   admission.Request
}

func newMutationCostFixture(tb testing.TB, configMap *v1.ConfigMap) *mutationCostFixture {
	tb.Helper()
	base := fakeclient.New(tb)
	ops := fakeclient.NewOperations()
	clientset := fake.NewClientset(configMap)
	mutator := &Mutator{
		Client:    fakeclient.Cached(tb, base, ops),
		Clientset: clientset,
		Decoder:   admission.NewDecoder(base.Scheme()),
	}
	return &mutationCostFixture{
		handler:   &admission.Webhook{Handler: mutator},
		clientset: clientset,
		ops:       ops,
		request:   mutationCostRequest(tb),
	}
}

// The pod requests metrics, RDMA, shared memory, probes and scrape annotations.
// Kubernetes sets its namespace before calling admission.
func mutationCostPod() *v1.Pod {
	resources := v1.ResourceRequirements{
		Requests: v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("8"),
			v1.ResourceMemory: resource.MustParse("64Gi"),
			"nvidia.com/gpu":  resource.MustParse("2"),
		},
		Limits: v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("8"),
			v1.ResourceMemory: resource.MustParse("64Gi"),
			"nvidia.com/gpu":  resource.MustParse("2"),
		},
	}
	return &v1.Pod{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "example-service-engine-0",
			Namespace: "team-a",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "example-service",
				constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
				"app":                                 "example-service-engine",
			},
			Annotations: map[string]string{
				constants.RDMAAutoInjectAnnotationKey:              "true",
				constants.RuntimeShmProfileAnnotationKey:           "default",
				constants.RuntimeProbeProfileAnnotationKey:         "sglang-http",
				constants.RuntimeObservabilityProfileAnnotationKey: "prometheus",
				constants.EnableMetricAggregation:                  "true",
				constants.SetPrometheusAnnotation:                  "true",
			},
		},
		Spec: v1.PodSpec{
			Hostname:           "example-service-engine-0",
			Subdomain:          "example-service-engine",
			RestartPolicy:      v1.RestartPolicyAlways,
			DNSPolicy:          v1.DNSClusterFirst,
			ServiceAccountName: "default",
			SchedulerName:      v1.DefaultSchedulerName,
			NodeSelector:       map[string]string{"example.com/pool": "gpu-a"},
			Tolerations: []v1.Toleration{
				{Key: "nvidia.com/gpu", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule},
			},
			Volumes: []v1.Volume{
				{Name: "tmp-storage", VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}},
				{Name: "model-empty-dir", VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}},
			},
			Containers: mutationCostContainers(resources),
		},
	}
}

// mutationCostContainers is the main container and queue-proxy of the
// measured pod, with the resources the main container asks for.
func mutationCostContainers(resources v1.ResourceRequirements) []v1.Container {
	return []v1.Container{
		{
			Name:            DefaultContainerName,
			Image:           "registry.example.com/inference/engine:v1",
			Args:            []string{"python3", "-m", "engine.launch_server", "--model-path", "/opt/ml/model", "--port", "30000"},
			ImagePullPolicy: v1.PullIfNotPresent,
			Ports: []v1.ContainerPort{
				{Name: "http", ContainerPort: 30000, Protocol: v1.ProtocolTCP},
				{Name: "bootstrap", ContainerPort: 8998, Protocol: v1.ProtocolTCP},
			},
			Env: []v1.EnvVar{
				{Name: "PYTHONUNBUFFERED", Value: "1"},
				{Name: "OME_INFERENCESERVICE_NAME", Value: "example-service"},
				{Name: "OME_COMPONENT", Value: string(v1beta1.EngineComponent)},
				{Name: "OME_INSTANCE_INDEX", Value: "0"},
				{Name: "OME_INSTANCE_POD_COUNT", Value: "1"},
				{Name: "OME_RUNNER", Value: "default"},
			},
			Resources: resources,
			VolumeMounts: []v1.VolumeMount{
				{Name: "tmp-storage", MountPath: "/tmp"},
				{Name: "model-empty-dir", MountPath: "/opt/ml/model"},
			},
			SecurityContext: &v1.SecurityContext{
				Capabilities: &v1.Capabilities{Add: []v1.Capability{"SYS_PTRACE"}},
			},
		},
		{
			Name:  "queue-proxy",
			Image: "registry.example.com/inference/queue-proxy:v1",
			Ports: []v1.ContainerPort{
				{Name: "http-usermetric", ContainerPort: 9091, Protocol: v1.ProtocolTCP},
			},
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceCPU: resource.MustParse("100m"), v1.ResourceMemory: resource.MustParse("128Mi"),
				},
				Limits: v1.ResourceList{
					v1.ResourceCPU: resource.MustParse("500m"), v1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
		},
	}
}

// mutationCostRequest is the request the webhook server hands the mutator
// for the creation of the measured pod.
func mutationCostRequest(tb testing.TB) admission.Request {
	tb.Helper()
	raw, err := json.Marshal(mutationCostPod())
	if err != nil {
		tb.Fatalf("marshal the pod: %v", err)
	}
	return admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UID:       types.UID("mutation-cost-request"),
		Kind:      metav1.GroupVersionKind{Version: "v1", Kind: "Pod"},
		Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
		Name:      "example-service-engine-0",
		Namespace: "team-a",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: raw},
	}}
}

// Each request starts with an empty client action history. A measured pod must receive a patch.
func (f *mutationCostFixture) admit(tb testing.TB) admission.Response {
	tb.Helper()
	f.clientset.ClearActions()
	response := f.handler.Handle(context.Background(), f.request)
	if !response.Allowed {
		tb.Fatalf("the pod was refused: %v", response.Result)
	}
	if len(response.Patch) == 0 {
		tb.Fatal("the pod was admitted with no patch")
	}
	return response
}

// reads runs the pod once and counts the reads admission made: the reads
// of the operator ConfigMap and the reads the cache served.
func (f *mutationCostFixture) reads(tb testing.TB) (configMapReads, cacheReads int) {
	tb.Helper()
	f.ops.Reset()
	f.admit(tb)
	for _, action := range f.clientset.Actions() {
		if action.GetVerb() != "get" || action.GetResource() != v1.SchemeGroupVersion.WithResource("configmaps") || action.GetSubresource() != "" {
			tb.Errorf("pod admission called %s on %v (subresource %q)", action.GetVerb(), action.GetResource(), action.GetSubresource())
			continue
		}
		configMapReads++
	}
	if calls := f.ops.APIServer(); len(calls) != 0 {
		tb.Errorf("pod admission made API calls through the cached client: %v", calls)
	}
	for _, count := range f.ops.Cache() {
		cacheReads += count
	}
	return configMapReads, cacheReads
}

// BenchmarkPodMutation is the cost of mutating one serving pod, with the
// ConfigMap reads and the cache reads one mutation makes beside the time.
func BenchmarkPodMutation(b *testing.B) {
	b.Run("shipped", func(b *testing.B) {
		benchmarkMutation(b, shippedConfigMap(b))
	})
	b.Run("rdma", func(b *testing.B) {
		benchmarkMutation(b, configMapWithRDMAFixture(b, shippedConfigMap(b)))
	})
}

func benchmarkMutation(b *testing.B, config *v1.ConfigMap) {
	fixture := newMutationCostFixture(b, config)
	configMapReads, cacheReads := fixture.reads(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		fixture.admit(b)
	}
	b.StopTimer()
	b.ReportMetric(float64(configMapReads), "configmap-reads/op")
	b.ReportMetric(float64(cacheReads), "cache-reads/op")
}

func TestPodMutationStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "mutation_allocations.json"), *updateMutationAllocations)
	defer golden.Close()
	config := shippedConfigMap(t)
	checkMutationBudget(t, golden, "shipped-pod", config, false)
	checkMutationBudget(t, golden, "serving-pod", configMapWithRDMAFixture(t, config), true)
}

func checkMutationBudget(t *testing.T, golden *allocbudget.File, name string, config *v1.ConfigMap, rdma bool) {
	t.Helper()
	fixture := newMutationCostFixture(t, config)
	checkMutationPatch(t, fixture.admit(t), rdma)
	golden.Check(name+"/allocations", func() { fixture.admit(t) })
	golden.CheckBytes(name+"/bytes", func() { fixture.admit(t) })
	configMapReads, cacheReads := fixture.reads(t)
	golden.CheckExactCount(name+"/configmap-reads", int64(configMapReads))
	golden.CheckExactCount(name+"/cache-reads", int64(cacheReads))
}

// The shipped settings leave RDMA out. Both configurations add the other requested injections.
func checkMutationPatch(t *testing.T, response admission.Response, rdma bool) {
	t.Helper()
	for _, op := range response.Patches {
		if op.Path == "/metadata/namespace" {
			t.Fatal("pod admission changed the namespace supplied by the API server")
		}
	}
	patch := string(response.Patch)
	for _, want := range []string{
		"readinessProbe", "prometheus.io~1scrape", "AGGREGATE_PROMETHEUS_METRICS_PORT", "dshm",
	} {
		if !strings.Contains(patch, want) {
			t.Fatalf("the patch carries no %q, so an injection the pod asks for did not run: %s", want, patch)
		}
	}
	for _, field := range []string{"NCCL_IB_HCA", "IPC_LOCK", "/dev/infiniband"} {
		if strings.Contains(patch, field) != rdma {
			t.Fatalf("expected RDMA field %q in the patch: %t", field, rdma)
		}
	}
}
