package components

import (
	"context"
	"encoding/json"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/autoscaler"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/pdb"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// listedAnnotations includes one key for each shipped prefix and each of OME's pod settings.
func listedAnnotations() map[string]string {
	return map[string]string{
		"k8s.grafana.com/scrape":           "true",
		"loki.grafana.com/scrape":          "true",
		"prometheus.io/scrape":             "true",
		"networking.gke.io/interfaces":     `[{"interfaceName":"eth0"}]`,
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
}

func unlistedAnnotations() map[string]string {
	return map[string]string{
		"editor.example.com/write-counter": "1",
		"scrape.example.com/port":          "8080",
	}
}

func chartPodOnlyPrefixes(t testing.TB) *controllerconfig.InferenceServicesConfig {
	t.Helper()
	return &controllerconfig.InferenceServicesConfig{PodOnlyAnnotationPrefixes: testingutils.ShippedPodOnlyAnnotationPrefixes(t)}
}

func chartPodOnlyPrefixesJSON(t testing.TB) string {
	t.Helper()
	data, err := json.Marshal(testingutils.ShippedPodOnlyAnnotationPrefixes(t))
	require.NoError(t, err)
	return string(data)
}

// roleSteps covers the component calls that create pod templates and the stable Service.
type roleSteps interface {
	reconcileDeployment(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, workerSize int, workerPodSpec *corev1.PodSpec, pdbRequest pdb.Request) (ctrl.Result, error)
	reconcileOMENativeSubresources(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec) error
}

type routerSteps struct{ *Router }

func (r routerSteps) reconcileDeployment(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, _ int, _ *corev1.PodSpec, pdbRequest pdb.Request) (ctrl.Result, error) {
	return r.Router.reconcileDeployment(ctx, isvc, objectMeta, podSpec, pdbRequest)
}

// The encoder shares the decoder's deployment path and supplies its own reconciler.
type encoderSteps struct{ *Encoder }

func (e encoderSteps) reconcileDeployment(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, workerSize int, workerPodSpec *corev1.PodSpec, pdbRequest pdb.Request) (ctrl.Result, error) {
	return reconcilePairedRoleDeployment(ctx, &e.BaseComponentFields, e.deploymentReconciler, isvc, e.role(), objectMeta, podSpec, workerSize, workerPodSpec, pdbRequest)
}

func (e encoderSteps) reconcileOMENativeSubresources(ctx context.Context, isvc *v1beta1.InferenceService, objectMeta metav1.ObjectMeta, podSpec *corev1.PodSpec) error {
	return ReconcileOMENativeSubresources(ctx, &e.BaseComponentFields, isvc, v1beta1.EncoderComponent, e.role().ext, objectMeta, podSpec, false)
}

type roleUnderTest struct {
	component v1beta1.ComponentType
	workers   int
	steps     roleSteps
	base      *BaseComponentFields
	ext       *v1beta1.ComponentExtensionSpec
}

// The engine and decoder use gangs. The encoder and router each use a single pod.
func rolesUnderTest(cl client.Client, mode constants.DeploymentModeType, cfg *controllerconfig.InferenceServicesConfig) []roleUnderTest {
	// The roles omit their own minimum, so the dispatch reads the configured
	// one. The chart ships 1.
	deps := &ComponentDeps{Client: cl, APIReader: cl, Clientset: rawAutoscalerTestClientset(), Scheme: cl.Scheme(), Config: cfg, AutoscalerDefaults: autoscaler.Defaults{MinReplicas: ptr.To(1)}}
	in := ComponentInputs{DeploymentMode: mode}
	engineSpec := &v1beta1.EngineSpec{ComponentExtensionSpec: rawPDBTestExtension(), Leader: &v1beta1.LeaderSpec{}, Worker: &v1beta1.WorkerSpec{Size: ptr.To(7)}}
	decoderSpec := &v1beta1.DecoderSpec{ComponentExtensionSpec: rawPDBTestExtension(), Leader: &v1beta1.LeaderSpec{}, Worker: &v1beta1.WorkerSpec{Size: ptr.To(7)}}
	routerSpec := &v1beta1.RouterSpec{ComponentExtensionSpec: rawPDBTestExtension()}
	encoderSpec := &v1beta1.EncoderSpec{ComponentExtensionSpec: rawPDBTestExtension()}
	engine := NewEngine(deps, in, engineSpec).(*Engine)
	decoder := NewDecoder(deps, in, decoderSpec).(*Decoder)
	router := NewRouter(deps, in, routerSpec).(*Router)
	encoder := NewEncoder(deps, in, encoderSpec).(*Encoder)
	return []roleUnderTest{
		{v1beta1.EngineComponent, 7, engine, &engine.BaseComponentFields, &engineSpec.ComponentExtensionSpec},
		{v1beta1.DecoderComponent, 7, decoder, &decoder.BaseComponentFields, &decoderSpec.ComponentExtensionSpec},
		{v1beta1.RouterComponent, 0, routerSteps{router}, &router.BaseComponentFields, &routerSpec.ComponentExtensionSpec},
		{v1beta1.EncoderComponent, 0, encoderSteps{encoder}, &encoder.BaseComponentFields, &encoderSpec.ComponentExtensionSpec},
	}
}

func (r roleUnderTest) service() (*v1beta1.InferenceService, metav1.ObjectMeta) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: types.UID("service-uid")}}
	annotations := listedAnnotations()
	maps.Copy(annotations, unlistedAnnotations())
	return isvc, metav1.ObjectMeta{
		Name: isvc.Name + "-" + string(r.component), Namespace: isvc.Namespace,
		Labels:      map[string]string{constants.InferenceServicePodLabelKey: isvc.Name},
		Annotations: annotations,
	}
}

func servingPod() *corev1.PodSpec {
	return &corev1.PodSpec{Containers: []corev1.Container{{
		Name: constants.MainContainerName, Image: "example.com/serving:v1",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
	}}}
}

func (r roleUnderTest) deploy(t *testing.T, mode constants.DeploymentModeType) types.NamespacedName {
	t.Helper()
	isvc, meta := r.service()
	request := mustComponentPDBRequest(t, r.base, isvc, mode, r.component, meta, r.ext)
	var worker *corev1.PodSpec
	if r.workers > 0 {
		worker = servingPod()
	}
	_, err := r.steps.reconcileDeployment(context.Background(), isvc, meta, servingPod(), r.workers, worker, request)
	require.NoError(t, err, "%s deployment step", r.component)
	return types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}
}

// Give the replica a UID so the autoscaler can refer to it after the controller fills in its runners.
func (r roleUnderTest) seedReplica(t *testing.T, cl client.Client) {
	t.Helper()
	isvc, meta := r.service()
	require.NoError(t, cl.Create(context.Background(), &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name: meta.Name, Namespace: meta.Namespace, UID: types.UID(meta.Name + "-uid"),
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Spec: v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: isvc.Name}},
	}))
}

func TestProjectedRunnerTemplatesCarryEveryListedEntry(t *testing.T) {
	cl := componentClient(t)
	for _, role := range rolesUnderTest(cl, constants.OMENative, chartPodOnlyPrefixes(t)) {
		role.seedReplica(t, cl)
		key := role.deploy(t, constants.OMENative)
		replica := &v1beta1.InferenceReplica{}
		require.NoError(t, cl.Get(context.Background(), key, replica))
		wantRunners := 1
		if role.workers > 0 {
			wantRunners = 2
		}
		require.Len(t, replica.Spec.Runners, wantRunners, "%s runners", role.component)
		for _, runner := range replica.Spec.Runners {
			require.Equal(t, listedAnnotations(), runner.Template.Annotations, "%s %s runner template", role.component, runner.Name)
		}
	}
}

func TestStableServiceDropsEveryListedEntry(t *testing.T) {
	cl := componentClient(t)
	for _, role := range rolesUnderTest(cl, constants.OMENative, chartPodOnlyPrefixes(t)) {
		isvc, meta := role.service()
		require.NoError(t, role.steps.reconcileOMENativeSubresources(context.Background(), isvc, meta, servingPod()), "%s Service step", role.component)
		service := &corev1.Service{}
		require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, service))
		require.Equal(t, unlistedAnnotations(), service.Annotations, "%s stable Service", role.component)
	}
}

func TestRawDeploymentCarriesEveryListedEntryAndItsServiceDropsThem(t *testing.T) {
	cl := componentClient(t)
	for _, role := range rolesUnderTest(cl, constants.RawDeployment, chartPodOnlyPrefixes(t)) {
		key := role.deploy(t, constants.RawDeployment)
		deployment := &appsv1.Deployment{}
		require.NoError(t, cl.Get(context.Background(), key, deployment))
		require.Equal(t, listedAnnotations(), deployment.Spec.Template.Annotations, "%s Deployment pod template", role.component)
		service := &corev1.Service{}
		require.NoError(t, cl.Get(context.Background(), key, service))
		require.Equal(t, unlistedAnnotations(), service.Annotations, "%s Service", role.component)
	}
}

func TestLeaderWorkerSetCarriesEveryListedEntryAndItsServiceDropsThem(t *testing.T) {
	cl := componentClient(t, fakeclient.WithTypes(lws.AddToScheme))
	for _, role := range rolesUnderTest(cl, constants.MultiNode, chartPodOnlyPrefixes(t))[:2] {
		key := role.deploy(t, constants.MultiNode)
		set := &lws.LeaderWorkerSet{}
		require.NoError(t, cl.Get(context.Background(), types.NamespacedName{Namespace: key.Namespace, Name: constants.LWSName(key.Name)}, set))
		templates := set.Spec.LeaderWorkerTemplate
		require.Equal(t, listedAnnotations(), templates.LeaderTemplate.Annotations, "%s leader template", role.component)
		onWorkers := listedAnnotations()
		delete(onWorkers, constants.PrometheusScrapeAnnotationKey)
		require.Equal(t, onWorkers, templates.WorkerTemplate.Annotations, "%s worker template", role.component)
		service := &corev1.Service{}
		require.NoError(t, cl.Get(context.Background(), key, service))
		require.Equal(t, unlistedAnnotations(), service.Annotations, "%s Service", role.component)
	}
}

func TestListedServiceAnnotationStaysOutsideTheRevision(t *testing.T) {
	ctx := context.Background()
	const key = "prometheus.io/port"
	tc := goldenCases()[0]
	tc.service.Annotations[key] = "8080"
	c := goldenClient(t, tc)

	first := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "8080", first.Runners[0].Template.Annotations[key], "the listed service annotation reaches the runner template")
	require.Contains(t, first.ExcludedAnnotationKeys, key, "the revision hash leaves the service's key out")

	tc.service.Annotations[key] = "9090"
	second := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "9090", second.Runners[0].Template.Annotations[key], "the new value reaches the stored runner template")
	require.Equal(t, first.RevisionHash, second.RevisionHash, "the new value mints no revision")
}
