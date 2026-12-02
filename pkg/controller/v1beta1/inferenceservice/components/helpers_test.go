package components

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/acceleratorclassselector"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/pdb"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/specdefaults"
	pkgtest "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

// componentClient is the fake client the component tests share: the
// builder's scheme plus the KEDA and Prometheus Operator groups, which the
// autoscaler dispatch and the PodMonitor path write. A reconciler built on it
// reads its scheme from the client.
func componentClient(t testing.TB, opts ...fakeclient.Option) client.WithWatch {
	t.Helper()
	return fakeclient.New(t, append([]fakeclient.Option{fakeclient.WithTypes(kedav1.AddToScheme, monitoringv1.AddToScheme)}, opts...)...)
}

func testModelPathsConfig(t *testing.T) *controllerconfig.InferenceServicesConfig {
	t.Helper()
	cm, err := pkgtest.ShippedInferenceServiceConfigMap()
	if err != nil {
		t.Fatal(err)
	}
	paths, err := controllerconfig.ParseModelPathsConfig(cm)
	if err != nil {
		t.Fatal(err)
	}
	return &controllerconfig.InferenceServicesConfig{ModelPaths: paths}
}

// testDeployDefaults supplies the component Service and probe settings for
// these fixtures.
func testDeployDefaults() *controllerconfig.DeployConfig {
	return &controllerconfig.DeployConfig{
		DefaultContainerPort: ptr.To[int32](8080),
		DefaultReadinessProbe: &controllerconfig.ReadinessProbeDefaultsConfig{
			TimeoutSeconds: 1, PeriodSeconds: 10, SuccessThreshold: 1, FailureThreshold: 3,
		},
	}
}

// Component tests read the configured pod annotation prefixes.

func chartPodOnlyPrefixesJSON(t testing.TB) string {
	t.Helper()
	data, err := json.Marshal(pkgtest.ShippedPodOnlyAnnotationPrefixes(t))
	require.NoError(t, err)
	return string(data)
}

// Component tests share pod ports and scrape settings.

// stableSubresourcesPod is a one-container pod whose ports carry the given
// names in order; an empty name is an unnamed port.
func stableSubresourcesPod(portNames ...string) *corev1.PodSpec {
	ports := make([]corev1.ContainerPort, 0, len(portNames))
	for i, name := range portNames {
		ports = append(ports, corev1.ContainerPort{Name: name, ContainerPort: int32(8000 + i)})
	}
	return &corev1.PodSpec{Containers: []corev1.Container{{Name: "engine", Image: "engine:v1", Ports: ports}}}
}

// chartScrapeValues is the operator configuration whose podMonitor block is
// the one the chart ships, read from charts/ome-resources/values.yaml: the
// scrape path, interval and port names have no in-code default, so every
// test that expects OME's own endpoint supplies them the way a cluster does.
func chartScrapeValues(t testing.TB) *controllerconfig.InferenceServicesConfig {
	t.Helper()
	cfg := &controllerconfig.InferenceServicesConfig{}
	require.NoError(t, pkgtest.ShippedChartValue("ome.podMonitor", &cfg.PodMonitor))
	return cfg
}

// extraEndpointsAnnotation declares one more scrape endpoint on the http
// port, the way a Component's extra-endpoints annotation does.
func extraEndpointsAnnotation() map[string]string {
	return map[string]string{constants.ExtraPodMetricsEndpointsAnnotationKey: "http:/engine_metrics"}
}

// Component tests use pointers for optional counts.

// int32Ptr returns a pointer to the given int32.
func int32Ptr(i int32) *int32 {
	return &i
}

// Component tests use pointers for optional values.

// Helper functions for creating pointers
func intPtr(i int) *int {
	return &i
}

func stringPtr(s string) *string {
	return &s
}

// Component tests share disruption budget requests.

func mustComponentPDBRequest(
	t *testing.T,
	b *BaseComponentFields,
	isvc *v1beta1.InferenceService,
	mode constants.DeploymentModeType,
	component v1beta1.ComponentType,
	meta metav1.ObjectMeta,
	ext *v1beta1.ComponentExtensionSpec,
) pdb.Request {
	t.Helper()
	request, err := resolveComponentPDBRequest(b, isvc, mode, component, meta, ext)
	require.NoError(t, err)
	return request
}

// Component tests share persistent volume and sharded model overlays.

func pvcOverlay(name, ns, pvcName, subPath string) isvcutils.ResolvedOverlay {
	uri := "pvc://" + ns + ":" + pvcName + "/" + subPath
	return isvcutils.ResolvedOverlay{
		Ref:  v1beta1.ModelOverlayRef{Name: name},
		Spec: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: &uri}},
	}
}

func shardedOverlay(name, uri string) isvcutils.ResolvedOverlay {
	dist := v1beta1.DistributionSharded
	return isvcutils.ResolvedOverlay{
		Ref: v1beta1.ModelOverlayRef{Name: name},
		Spec: &v1beta1.BaseModelSpec{
			Distribution: &dist,
			Storage:      &v1beta1.StorageSpec{StorageUri: &uri},
		},
	}
}

// Autoscaling tests share services and policy references.

func holdTestISVC(ext v1beta1.ComponentExtensionSpec) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "default", UID: types.UID("llm-a-uid")},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{ComponentExtensionSpec: ext},
		},
	}
}

func refExt(minReplicas int) v1beta1.ComponentExtensionSpec {
	return v1beta1.ComponentExtensionSpec{
		MinReplicas:         ptr.To(minReplicas),
		MaxReplicas:         4,
		AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "request-activity-v1"},
	}
}

// Autoscaling tests share stored replica settings.

// storedIRBlock is a typed-KEDA block standing in for the IR's persisted
// last-known-good render.
func storedIRBlock() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerKEDA,
		Keda: &v1beta1.KedaAutoscaler{
			Triggers: []kedav1.ScaleTriggers{{
				Type:     "prometheus",
				Metadata: map[string]string{"query": "requests_in_flight", "threshold": "5", "serverAddress": "http://prometheus.example.com:9090"},
			}},
		},
	}
}

// Component tests share a service and a Kubernetes client.

func rawAutoscalerTestClientset() kubernetes.Interface {
	return fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      constants.InferenceServiceConfigMapName,
			Namespace: constants.OMENamespace,
		},
		Data: map[string]string{
			controllerconfig.IngressConfigKeyName: `{"ingressGateway":"knative-serving/knative-ingress-gateway","ingressService":"istio-ingressgateway.istio-system.svc.cluster.local","ingressDomain":"example.com","domainTemplate":"{{.Name}}.{{.Namespace}}.{{.IngressDomain}}","urlScheme":"https"}`,
		},
	})
}

func rawAutoscalerTestISVC(component v1beta1.ComponentType, ext v1beta1.ComponentExtensionSpec) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "typed-" + string(component),
			Namespace: "default",
			UID:       types.UID("typed-" + string(component) + "-uid"),
		},
	}
	switch component {
	case v1beta1.EngineComponent:
		isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: ext}
	case v1beta1.DecoderComponent:
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: ext}
	case v1beta1.RouterComponent:
		isvc.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: ext}
	}
	return isvc
}

// Component tests share disruption budget settings.

func rawPDBTestExtension() v1beta1.ComponentExtensionSpec {
	return v1beta1.ComponentExtensionSpec{
		Autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
	}
}

// Component tests share the models and runtimes used to render pods.

const (
	goldenNamespace       = "team-a"
	goldenGPU             = "example.com/gpu"
	goldenScopeUID        = types.UID("scope-uid")
	goldenAcceleratorName = "accelerator-a"
	goldenContainerName   = "ome-container"
	// excludedAnnotationKeysSeparator joins the inherited annotation keys the
	// projector records on the replica; the replica controller splits on it.
	excludedAnnotationKeysSeparator = ","
)

// renderGolden is the projector's output for one component: what an
// InferenceService writes onto its InferenceReplica, the hash inputs that
// live outside spec.runners (topology key, pairing protocol, excluded
// annotation keys), and the revision hash the replica controller derives
// from all of it.
type renderGolden struct {
	Runners                []v1beta1.Runner              `json:"runners"`
	TopologyKey            *string                       `json:"topologyKey,omitempty"`
	TopologySpread         *v1beta1.TopologySpreadPolicy `json:"topologySpread,omitempty"`
	TopologySpreadKey      *string                       `json:"topologySpreadKey,omitempty"`
	PairingProtocol        string                        `json:"pairingProtocol"`
	ExcludedAnnotationKeys []string                      `json:"excludedAnnotationKeys"`
	RevisionHash           string                        `json:"revisionHash"`
}

type goldenCase struct {
	name      string
	component v1beta1.ComponentType
	service   *v1beta1.InferenceService
	runtime   *v1beta1.ClusterServingRuntime
	model     *v1beta1.ClusterBaseModel
	extra     []client.Object
	// The guards below assert in code the rule a fixture exists for, so a
	// fixture that silently skips its path fails instead of pinning the skip.
	// wantEnv names env vars that must be present on the primary container
	// with the given values, wantWorkerEnv the same on the worker container;
	// wantNodeSelector is the primary's whole node selector; wantGPU is the
	// primary container's accelerator limit.
	wantEnv          map[string]string
	wantWorkerEnv    map[string]string
	wantNodeSelector map[string]string
	wantGPU          string
	// wantNodeAffinity is the primary's whole node affinity.
	wantNodeAffinity *corev1.NodeAffinity
}

func goldenResources(quantity string) corev1.ResourceRequirements {
	values := corev1.ResourceList{goldenGPU: resource.MustParse(quantity)}
	return corev1.ResourceRequirements{Requests: values.DeepCopy(), Limits: values}
}

func goldenContainer(quantity string) corev1.Container {
	return corev1.Container{
		Name:      goldenContainerName,
		Image:     "example.com/serving:v1",
		Ports:     []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
		Resources: goldenResources(quantity),
	}
}

// requiredNodeAffinity is one required node-affinity term: key In [value].
func requiredNodeAffinity(key, value string) *corev1.Affinity {
	return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: key, Operator: corev1.NodeSelectorOpIn, Values: []string{value}}}}}}}}
}

func goldenModel() *v1beta1.ClusterBaseModel {
	return v1beta1testing.MakeClusterBaseModel("model-a").
		StorageURI("pvc://models/model-a").
		ModelFormat("safetensors").ModelType("llama").
		ModelArchitecture("LlamaForCausalLM").ModelFramework("Transformers").Obj()
}

// goldenRuntime carries a runtime-level node selector whose "pool" key collides
// with the accelerator class and the service, so the golden shows the
// runtime < class < service precedence rather than three disjoint keys.
func goldenRuntime() *v1beta1testing.ClusterServingRuntimeWrapper {
	rt := v1beta1testing.MakeClusterServingRuntime("runtime-a").
		SupportsModelFormat("safetensors", true, 10).
		WithLastFormatArchitecture("LlamaForCausalLM")
	rt.Spec.ServingRuntimePodSpec.NodeSelector = map[string]string{"pool": "runtime", "tier": "x"}
	return rt
}

func goldenService(component v1beta1.ComponentType) *v1beta1.InferenceService {
	svc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pool-a", Namespace: goldenNamespace, UID: "service-uid", Generation: 1,
			Labels:      map[string]string{"team": "a"},
			Annotations: map[string]string{"example.com/owner": "team-a"},
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model:          &v1beta1.ModelRef{Name: "model-a", Kind: ptr.To("ClusterBaseModel")},
			Runtime:        &v1beta1.ServingRuntimeRef{Name: "runtime-a", Kind: ptr.To("ClusterServingRuntime")},
			DeploymentMode: ptr.To(constants.OMENative),
			Engine:         &v1beta1.EngineSpec{},
		},
	}
	switch component {
	case v1beta1.DecoderComponent:
		svc.Spec.Decoder = &v1beta1.DecoderSpec{}
	case v1beta1.EncoderComponent:
		svc.Spec.Encoder = &v1beta1.EncoderSpec{}
	case v1beta1.RouterComponent:
		svc.Spec.Router = &v1beta1.RouterSpec{}
	}
	return svc
}

// goldenAccelerator declares a node selector (colliding with the runtime on
// "pool") and a required node-affinity term, the two discovery inputs the
// renderer merges into a pod.
func goldenAccelerator() *v1beta1.AcceleratorClass {
	return &v1beta1.AcceleratorClass{
		ObjectMeta: metav1.ObjectMeta{Name: goldenAcceleratorName},
		Spec: v1beta1.AcceleratorClassSpec{
			Resources: []v1beta1.AcceleratorResource{{Name: goldenGPU, Quantity: resource.MustParse("8")}},
			Discovery: v1beta1.AcceleratorDiscovery{
				NodeSelector: map[string]string{"pool": "class", "accelerator": "type-a"},
				Affinity:     requiredNodeAffinity("accelerator-zone", "zone-a"),
			},
		},
	}
}

// withAccelerator makes the runtime require the golden accelerator class and
// the service select it by name.
func withAccelerator(tc *goldenCase) {
	tc.extra = append(tc.extra, goldenAccelerator())
	tc.runtime.Spec.AcceleratorRequirements = &v1beta1.AcceleratorRequirements{AcceleratorClasses: []string{goldenAcceleratorName}}
	tc.service.Spec.AcceleratorSelector = &v1beta1.AcceleratorSelector{AcceleratorClass: ptr.To(goldenAcceleratorName)}
}

func goldenCases() []goldenCase {
	single := goldenCase{name: "engine-single-model-runtime-accelerator", component: v1beta1.EngineComponent,
		service: goldenService(v1beta1.EngineComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).Obj(),
		wantEnv: map[string]string{constants.ModelPathEnvVarKey: "/opt/ml/model"},
		// The class outranks the runtime on "pool"; the class affinity term
		// fills in because the service declares no affinity.
		wantNodeSelector: map[string]string{"pool": "class", "tier": "x", "accelerator": "type-a"}}
	withAccelerator(&single)

	gang := goldenCase{name: "engine-leader-worker", component: v1beta1.EngineComponent,
		service: goldenService(v1beta1.EngineComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineLeaderRunner(goldenContainer("2")).EngineWorkerRunner(goldenContainer("3")).Obj(),
		// Two accelerators per leader pod and three per worker pod, each
		// across one leader and two workers.
		wantEnv:       map[string]string{constants.ParallelismSizeEnvVarKey: "6"},
		wantWorkerEnv: map[string]string{constants.ParallelismSizeEnvVarKey: "9"}}
	gang.runtime.Spec.EngineConfig.Worker.Size = ptr.To(2)
	gang.service.Spec.Engine.TopologyKey = ptr.To("kubernetes.io/hostname")

	decoder := goldenCase{name: "decoder-single", component: v1beta1.DecoderComponent,
		service: goldenService(v1beta1.DecoderComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).DecoderRunner(goldenContainer("4")).Obj(),
		wantEnv: map[string]string{constants.ModelPathEnvVarKey: "/opt/ml/model"}}

	decoderGang := goldenCase{name: "decoder-leader-worker", component: v1beta1.DecoderComponent,
		service: goldenService(v1beta1.DecoderComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).Obj(),
		// The class's eight accelerators replace both runners' counts, so each
		// pod sees eight across one leader and two workers.
		wantGPU:          "8",
		wantEnv:          map[string]string{constants.ParallelismSizeEnvVarKey: "24"},
		wantWorkerEnv:    map[string]string{constants.ParallelismSizeEnvVarKey: "24"},
		wantNodeSelector: map[string]string{"pool": "class", "tier": "x", "accelerator": "type-a"}}
	withAccelerator(&decoderGang)
	decoderGang.runtime.Spec.DecoderConfig = &v1beta1.DecoderSpec{
		Leader: &v1beta1.LeaderSpec{Runner: &v1beta1.RunnerSpec{Container: goldenContainer("2")}},
		Worker: &v1beta1.WorkerSpec{Size: ptr.To(2), Runner: &v1beta1.RunnerSpec{Container: goldenContainer("3")}},
	}
	decoderGang.service.Spec.Decoder.TopologyKey = ptr.To("kubernetes.io/hostname")

	// An encoder is one pod per replica: one accelerator-bearing pod, the
	// model mounted, and no worker.
	encoder := goldenCase{name: "encoder-single", component: v1beta1.EncoderComponent,
		service: goldenService(v1beta1.EncoderComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).EncoderRunner(goldenContainer("1")).Obj(),
		wantGPU: "1",
		wantEnv: map[string]string{constants.ModelPathEnvVarKey: "/opt/ml/model", constants.ParallelismSizeEnvVarKey: "1"}}
	encoder.service.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("embeddings-v1")}

	// spec.encoder sets only podAffinity, a rule that keeps the encoder near
	// the engine pods; the class's node affinity term still reaches the pod.
	encoderPodAffinity := goldenCase{name: "encoder-user-podaffinity", component: v1beta1.EncoderComponent,
		service: goldenService(v1beta1.EncoderComponent), model: goldenModel(),
		runtime:          goldenRuntime().EngineRunner(goldenContainer("2")).EncoderRunner(goldenContainer("1")).Obj(),
		wantNodeSelector: map[string]string{"pool": "class", "tier": "x", "accelerator": "type-a"},
		wantNodeAffinity: requiredNodeAffinity("accelerator-zone", "zone-a").NodeAffinity}
	withAccelerator(&encoderPodAffinity)
	encoderPodAffinity.service.Spec.Encoder.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{constants.OMEComponentLabel: string(v1beta1.EngineComponent), constants.InferenceServicePodLabelKey: "pool-a"}},
			TopologyKey:   "example.com/fabric-domain",
		}},
	}}

	// A model on per-node storage: the encoder schedules only onto a node
	// where the model agent reports the whole checkpoint Ready.
	perNodeModel := v1beta1testing.MakeClusterBaseModel("model-a").StorageURI("hf://example/model-a").
		ModelFormat("safetensors").ModelType("llama").ModelArchitecture("LlamaForCausalLM").ModelFramework("Transformers").Obj()
	perNodeModel.Spec.Storage.Path = ptr.To("/mnt/models/model-a")
	encoderPerNode := goldenCase{name: "encoder-per-node-model", component: v1beta1.EncoderComponent,
		service: goldenService(v1beta1.EncoderComponent), model: perNodeModel,
		runtime:          goldenRuntime().EngineRunner(goldenContainer("2")).EncoderRunner(goldenContainer("1")).Obj(),
		wantNodeSelector: map[string]string{"pool": "runtime", "tier": "x", constants.GetClusterBaseModelLabel("model-a"): "Ready"}}

	router := goldenCase{name: "router-config-env", component: v1beta1.RouterComponent,
		service: goldenService(v1beta1.RouterComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).RouterRunner(corev1.Container{Name: goldenContainerName, Image: "example.com/router:v1"}).Obj(),
		wantEnv: map[string]string{"ROUTER_TIMEOUT": "30"}}
	router.service.Spec.Router.Config = map[string]string{"ROUTER_TIMEOUT": "30", "ROUTER_BACKEND": "engine"}

	overlay := goldenCase{name: "engine-overlays", component: v1beta1.EngineComponent,
		service: goldenService(v1beta1.EngineComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).Obj(),
		extra:   []client.Object{v1beta1testing.MakeClusterBaseModel("overlay-a").StorageURI("pvc://models/overlay-a").ModelFormat("safetensors").Obj()},
		wantEnv: map[string]string{"OVERLAY_OVERLAY_A_MODEL_PATH": "/opt/ml/model-overlays/overlay-a"}}
	overlay.service.Spec.Model.Overlays = []v1beta1.ModelOverlayRef{{Name: "overlay-a", Kind: ptr.To("ClusterBaseModel")}}

	userAffinity := goldenCase{name: "engine-user-nodeselector-affinity", component: v1beta1.EngineComponent,
		service: goldenService(v1beta1.EngineComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).Obj(),
		// The service outranks both the class and the runtime on "pool", and
		// its own affinity keeps the class affinity term out.
		wantNodeSelector: map[string]string{"pool": "b", "tier": "x", "accelerator": "type-a"}}
	withAccelerator(&userAffinity)
	userAffinity.service.Spec.Engine.PodSpec = v1beta1.PodSpec{
		NodeSelector: map[string]string{"pool": "b"},
		Affinity:     requiredNodeAffinity("zone", "a"),
	}

	userResources := goldenCase{name: "engine-user-runner-resources", component: v1beta1.EngineComponent,
		service: goldenService(v1beta1.EngineComponent), model: goldenModel(),
		runtime: goldenRuntime().EngineRunner(goldenContainer("2")).Obj(),
		// Resources authored on the service's runner are kept as-is: neither
		// the runtime's 2 nor the class's 8 replaces them, and the parallelism
		// size follows the authored count.
		wantGPU: "1",
		wantEnv: map[string]string{constants.ParallelismSizeEnvVarKey: "1"}}
	withAccelerator(&userResources)
	userResources.service.Spec.Engine.Runner = &v1beta1.RunnerSpec{Container: corev1.Container{Name: goldenContainerName, Resources: goldenResources("1")}}

	return []goldenCase{single, gang, decoder, decoderGang, encoder, encoderPodAffinity, encoderPerNode, router, overlay, userAffinity, userResources}
}

func goldenClient(t *testing.T, tc goldenCase) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: goldenNamespace},
		Data: map[string]string{
			controllerconfig.AcceleratorResourcesConfigName:      fmt.Sprintf("[%q]", goldenGPU),
			controllerconfig.PodOnlyAnnotationPrefixesConfigName: chartPodOnlyPrefixesJSON(t),
			controllerconfig.ModelPathsConfigName:                shippedConfigBlock(t, controllerconfig.ModelPathsConfigName),
		}}
	objects := append([]client.Object{tc.runtime, cm}, tc.extra...)
	if tc.model != nil {
		objects = append(objects, tc.model)
	}
	return ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

// renderThroughProjector runs the production render path for one component
// and returns the projector's stored runners, topology fields and hash inputs.
func renderThroughProjector(t *testing.T, ctx context.Context, c client.Client, tc goldenCase) renderGolden {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: goldenNamespace, Name: constants.InferenceServiceConfigMapName}, cm); err != nil {
		t.Fatal(err)
	}
	cfg, deploy, err := controllerconfig.RenderingConfig(cm)
	if err != nil {
		t.Fatal(err)
	}
	service := tc.service.DeepCopy()
	model, modelMeta, _, err := isvcutils.ReconcileBaseModelWithStatus(c, service)
	if err != nil {
		t.Fatal(err)
	}
	selector := runtimeselector.New(c)
	rt, _, err := selector.GetRuntime(ctx, service.Spec.Runtime.Name, service.Namespace, runtimeselector.RefKind(service.Spec.Runtime))
	if err != nil {
		t.Fatal(err)
	}
	specs, err := isvcutils.MergeRuntimeRoleSpecs(service, rt, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	modes, err := isvcutils.DetermineRoleDeploymentModes(specs, service.Spec.DeploymentMode)
	if err != nil {
		t.Fatal(err)
	}
	for _, view := range specs.Declared() {
		specdefaults.Role(&view, modes[view.Type], deploy)
	}
	overlays, err := isvcutils.ResolveOverlays(c, service)
	if err != nil {
		t.Fatal(err)
	}
	piece := &render.Piece{Client: c, Log: logr.Discard(), InferenceServiceConfig: cfg, BaseModel: model, BaseModelMeta: modelMeta, Runtime: rt, RuntimeName: service.Spec.Runtime.Name, Overlays: overlays}
	// The router takes no model format and no accelerator class; the engine
	// and decoder resolve both per component.
	if tc.component != v1beta1.RouterComponent {
		ac, acName, err := acceleratorclassselector.New(c).GetAcceleratorClass(ctx, service, rt, tc.component)
		if err != nil {
			t.Fatal(err)
		}
		piece.SupportedModelFormat = selector.GetSupportedModelFormat(ctx, rt, model, true)
		piece.AcceleratorClassName = acName
		if ac != nil {
			piece.AcceleratorClass = &ac.Spec
		}
	}

	piece.DeploymentMode = modes[tc.component]
	rendered, err := render.RenderComponent(ctx, piece, service, specs, tc.component)
	if err != nil {
		t.Fatalf("render %s: %v", tc.component, err)
	}
	// The projector takes the topology from the role spec, as the components do.
	role := specs.View(tc.component)
	ir, err := irprojector.EnsureInferenceReplica(ctx, irprojector.Params{
		ISVC: service, Component: tc.component, ComponentExt: rendered.ComponentExt,
		ObjectMeta: rendered.ObjectMeta, PodSpec: rendered.Primary, WorkerPodSpec: rendered.Worker, WorkerSize: rendered.WorkerSize,
		MultiPod: rendered.MultiPod, PodOnlyAnnotationPrefixes: rendered.PodOnlyAnnotationPrefixes,
		TopologyKey: role.TopologyKey, TopologySpread: role.TopologySpread, TopologySpreadKey: role.TopologySpreadKey, Client: c,
	})
	if err != nil {
		t.Fatalf("project %s: %v", tc.component, err)
	}
	out := renderGolden{
		Runners: ir.Spec.Runners, TopologyKey: ir.Spec.TopologyKey, TopologySpread: ir.Spec.TopologySpread, TopologySpreadKey: ir.Spec.TopologySpreadKey,
		PairingProtocol: ptr.Deref(ir.Spec.PairingProtocol, ""), ExcludedAnnotationKeys: excludedAnnotationKeys(ir),
	}
	out.RevisionHash = goldenHash(t, ir, out.ExcludedAnnotationKeys)
	return out
}

// excludedAnnotationKeys reads the inherited annotation keys the projector
// records on the replica; the replica controller leaves them out of the hash.
func excludedAnnotationKeys(ir *v1beta1.InferenceReplica) []string {
	var keys []string
	for _, k := range strings.Split(ir.Annotations[constants.RevisionExcludedAnnotationKeysAnnotationKey], excludedAnnotationKeysSeparator) {
		if k != "" {
			keys = append(keys, k)
		}
	}
	return keys
}

// goldenHash mints the revision hash the replica controller derives from the
// stored runners. Hashed: the primary template (default or leader runner) and
// the worker template, the primary's template metadata minus the excluded
// inherited annotation keys, the topology key and the pairing protocol, under
// a fixed scope UID and no collision count.
func goldenHash(t *testing.T, ir *v1beta1.InferenceReplica, excluded []string) string {
	t.Helper()
	var primary, worker *corev1.PodSpec
	var meta *metav1.ObjectMeta
	for i := range ir.Spec.Runners {
		r := &ir.Spec.Runners[i]
		switch r.Name {
		case v1beta1.RunnerNameDefault, v1beta1.RunnerNameLeader:
			spec, m := r.Template.Spec, r.Template.ObjectMeta
			m.Annotations = maps.Clone(m.Annotations)
			for _, k := range excluded {
				delete(m.Annotations, k)
			}
			primary, meta = &spec, &m
		case v1beta1.RunnerNameWorker:
			spec := r.Template.Spec
			worker = &spec
		}
	}
	hash, _, err := revision.HashWithWorkerTopologyAndPairing(primary, worker, meta, ptr.Deref(ir.Spec.TopologyKey, ""), ptr.Deref(ir.Spec.PairingProtocol, ""), nil, goldenScopeUID)
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

// shippedConfigBlock is one block of config/configmap/inferenceservice.yaml,
// the inferenceservice-config the kustomize profile installs.
func shippedConfigBlock(t *testing.T, key string) string {
	t.Helper()
	shipped, err := pkgtest.ShippedInferenceServiceConfigMap()
	if err != nil {
		t.Fatal(err)
	}
	block, ok := shipped.Data[key]
	if !ok {
		t.Fatalf("the shipped ConfigMap has no %q block", key)
	}
	return block
}
