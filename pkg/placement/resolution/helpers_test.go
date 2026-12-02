package resolution

import (
	"encoding/json"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Runtime resolution checks that each dependency still matches the observed inputs.

func fixtureClient(t *testing.T, f runtimeFixture, opts ...fakeclient.Option) client.WithWatch {
	t.Helper()
	objects := append([]client.Object{}, f.extra...)
	if f.runtime != nil {
		objects = append(objects, f.runtime)
	}
	if f.standing != nil {
		objects = append(objects, f.standing)
	}
	return fakeclient.New(t, append([]fakeclient.Option{fakeclient.WithObjects(objects...)}, opts...)...)
}

// Resolution tests share service and runtime fixtures.

type runtimeFixture struct {
	service, standing *v1beta1.InferenceService
	runtime           *v1beta1.ClusterServingRuntime
	extra             []client.Object
	namespace         string
}

func newRuntimeFixture() runtimeFixture {
	rt := &v1beta1.ClusterServingRuntime{ObjectMeta: metav1.ObjectMeta{Name: "runtime-a", UID: "runtime-uid"}, Spec: v1beta1.ServingRuntimeSpec{
		EngineConfig:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(4), MaxReplicas: 8}, Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example:v1"}}},
		DecoderConfig: &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(4), MaxReplicas: 8}},
		RouterConfig:  &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1)}},
	}}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "service-uid"}, Spec: v1beta1.InferenceServiceSpec{
		Runtime: &v1beta1.ServingRuntimeRef{Name: rt.Name, Kind: ptr.To(runtimeselector.KindClusterServingRuntime)},
		Engine:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}},
		Decoder: &v1beta1.DecoderSpec{}, Router: &v1beta1.RouterSpec{},
	}}
	return runtimeFixture{service: service, runtime: rt, namespace: "operator-system"}
}

func (f *runtimeFixture) pin(t *testing.T, explicit bool) *appsv1.ControllerRevision {
	t.Helper()
	data, err := json.Marshal(f.runtime.Spec)
	if err != nil {
		t.Fatal(err)
	}
	rev := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "runtime-pin", Namespace: f.namespace, UID: "revision-uid", Labels: map[string]string{
		constants.RuntimeRevisionOfLabelKey:     f.runtime.Name,
		constants.RuntimeRevisionOfKindLabelKey: runtimeselector.KindClusterServingRuntime,
	}}, Data: runtime.RawExtension{Raw: data}}
	f.extra = append(f.extra, rev)
	f.service.Spec.Runtime.AutoSync = ptr.To(false)
	if explicit {
		f.service.Spec.Runtime.Revision = ptr.To(rev.Name)
	} else {
		f.standing = f.service.DeepCopy()
		f.standing.ResourceVersion = "1"
		f.standing.Status.PinnedRevisionName = rev.Name
	}
	return rev
}

func (f *runtimeFixture) model() *v1beta1.ClusterBaseModel {
	f.service.Spec.Model = &v1beta1.ModelRef{Name: "model-a"}
	model := &v1beta1.ClusterBaseModel{ObjectMeta: metav1.ObjectMeta{Name: "model-a", UID: "model-uid", Generation: 1}, Spec: v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}}}
	f.extra = append(f.extra, model)
	f.runtime.Spec.SupportedModelFormats = []v1beta1.SupportedModelFormat{{ModelFormat: &v1beta1.ModelFormat{Name: "pytorch"}, AutoSelect: ptr.To(true)}}
	return model
}

func (f *runtimeFixture) sharded() *v1beta1.ClusterBaseModel {
	model := f.model()
	model.Spec.Distribution = ptr.To(v1beta1.DistributionSharded)
	model.Status.Conditions = []metav1.Condition{{Type: v1beta1.ModelConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: model.Generation}}
	return model
}

func (f *runtimeFixture) namespaced() *v1beta1.ServingRuntime {
	local := &v1beta1.ServingRuntime{ObjectMeta: metav1.ObjectMeta{Name: f.runtime.Name, Namespace: f.service.Namespace, UID: "local-runtime"}, Spec: *f.runtime.Spec.DeepCopy()}
	local.Spec.EngineConfig.Runner.Image = "example:local"
	f.extra = append(f.extra, local)
	return local
}

// Resolution tests share placement unit fixtures.

const unitGPU = "example.com/gpu"

func unitResources(quantity string) corev1.ResourceRequirements {
	values := corev1.ResourceList{unitGPU: resource.MustParse(quantity)}
	return corev1.ResourceRequirements{Requests: values.DeepCopy(), Limits: values}
}

func unitRunner(quantity string) *v1beta1.RunnerSpec {
	return &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example.com/serving:v1", Resources: unitResources(quantity)}}
}

func newUnitFixture() (runtimeFixture, *corev1.ConfigMap) {
	f := newRuntimeFixture()
	f.service.Spec.Decoder, f.service.Spec.Router = nil, nil
	f.runtime.Spec.EngineConfig.Runner = unitRunner("2")
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: f.namespace, UID: "config-uid"}, Data: map[string]string{
		controllerconfig.AcceleratorResourcesConfigName: `["example.com/gpu"]`,
		controllerconfig.ModelPathsConfigName:           `{"modelMountPath": "/models", "servedModelNamePrefix": "/served"}`,
	}}
	f.extra = append(f.extra, cm)
	return f, cm
}

func unitGang(f *runtimeFixture) {
	f.runtime.Spec.EngineConfig.Leader = &v1beta1.LeaderSpec{Runner: unitRunner("2")}
	f.runtime.Spec.EngineConfig.Worker = &v1beta1.WorkerSpec{Runner: unitRunner("3"), Size: ptr.To(4)}
}

func unitClient(t *testing.T, f runtimeFixture, opts ...fakeclient.Option) client.WithWatch {
	t.Helper()
	objects := append([]client.Object{f.runtime}, f.extra...)
	if f.standing != nil {
		objects = append(objects, f.standing)
	}
	for i := range objects {
		objects[i] = objects[i].DeepCopyObject().(client.Object)
	}
	return fakeclient.New(t, append([]fakeclient.Option{
		fakeclient.WithTypes(nodev1.AddToScheme, kueuev1beta2.AddToScheme),
		fakeclient.WithObjects(objects...),
	}, opts...)...)
}

func unitJSON(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
