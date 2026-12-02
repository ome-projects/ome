package resolution

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/placement/capacity"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func unitAccelerator(f *runtimeFixture) *v1beta1.AcceleratorClass {
	ac := &v1beta1.AcceleratorClass{ObjectMeta: metav1.ObjectMeta{Name: "accelerator-a", UID: "accelerator-uid"}, Spec: v1beta1.AcceleratorClassSpec{
		Resources: []v1beta1.AcceleratorResource{{Name: unitGPU, Quantity: resource.MustParse("8")}},
		Discovery: v1beta1.AcceleratorDiscovery{NodeSelector: map[string]string{"accelerator": "type-a"}},
	}}
	f.runtime.Spec.AcceleratorRequirements = &v1beta1.AcceleratorRequirements{AcceleratorClasses: []string{ac.Name}}
	f.service.Spec.AcceleratorSelector = &v1beta1.AcceleratorSelector{AcceleratorClass: ptr.To(ac.Name)}
	f.extra = append(f.extra, ac)
	return ac
}

func unitFineTunedWeight(f *runtimeFixture) *v1beta1.FineTunedWeight {
	f.model()
	f.service.Spec.Model.FineTunedWeights = []string{"adapter"}
	weight := &v1beta1.FineTunedWeight{ObjectMeta: metav1.ObjectMeta{Name: "adapter", UID: "adapter-uid"}, Spec: v1beta1.FineTunedWeightSpec{
		HyperParameters: runtime.RawExtension{Raw: []byte(`{"strategy":"lora"}`)},
		Configuration:   runtime.RawExtension{Raw: []byte(`{}`)},
	}}
	f.extra = append(f.extra, weight)
	return weight
}

func TestResolveRenderedUnit(t *testing.T) {
	type pod struct {
		Component v1beta1.ComponentType
		Name      string
		Count     int64
		GPU       string
		Selector  map[string]string
	}
	primary := func(gpu string) []pod {
		return []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: gpu}}
	}
	accelerated := func(gpu string) []pod {
		out := primary(gpu)
		out[0].Selector = map[string]string{"accelerator": "type-a"}
		return out
	}
	gang := []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "2"}, {Component: v1beta1.EngineComponent, Name: "workers", Count: 4, GPU: "12"}}
	for _, tt := range []struct {
		name   string
		mutate func(*runtimeFixture, *corev1.ConfigMap)
		want   []pod
	}{
		{name: "runtime runner", want: primary("2")},
		{name: "native single pod", want: primary("2"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.DeploymentMode = ptr.To(constants.OMENative)
		}},
		{name: "model readiness selector retained", want: []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "2", Selector: map[string]string{constants.GetClusterBaseModelLabel("model-a"): "Ready"}}}, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.model()
		}},
		{name: "runtime container fills runner resources", want: primary("6"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.runtime.Spec.EngineConfig.Runner.Resources = corev1.ResourceRequirements{}
			f.runtime.Spec.ServingRuntimePodSpec.Containers = []corev1.Container{{Name: "runner", Resources: unitResources("6")}}
		}},
		{name: "accelerator overrides runtime resources", want: accelerated("8"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { unitAccelerator(f) }},
		{name: "source runner resources override accelerator", want: accelerated("4"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitAccelerator(f)
			f.service.Spec.Engine.Runner = unitRunner("4")
		}},
		{name: "pod container overrides merged accelerator runner", want: accelerated("6"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitAccelerator(f)
			f.service.Spec.Engine.PodSpec.Containers = []corev1.Container{{Name: "runner", Resources: unitResources("6")}}
		}},
		{name: "additional container contributes resources", want: primary("3"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Engine.PodSpec.Containers = []corev1.Container{{Name: "sidecar", Image: "example.com/sidecar:v1", Resources: unitResources("1")}}
		}},
		{name: "initialization peak contributes resources", want: primary("6"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Engine.PodSpec.InitContainers = []corev1.Container{{Name: "init", Image: "example.com/init:v1", Resources: unitResources("6")}}
		}},
		{name: "leader and workers use their own runners", want: gang, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { unitGang(f) }},
		{name: "explicit multinode mode counts workers", want: gang, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			f.service.Spec.DeploymentMode = ptr.To(constants.MultiNode)
		}},
		{name: "raw deployment uses only primary template", want: primary("2"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			f.service.Spec.DeploymentMode = ptr.To(constants.RawDeployment)
		}},
		{name: "member worker default comes from the member's deploy block", want: []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "2"}, {Component: v1beta1.EngineComponent, Name: "workers", Count: 3, GPU: "9"}}, mutate: func(f *runtimeFixture, cm *corev1.ConfigMap) {
			unitGang(f)
			f.runtime.Spec.EngineConfig.Worker.Size = nil
			cm.Data[controllerconfig.DeployConfigName] = `{"defaultDeploymentMode":"RawDeployment","replicas":{"defaultWorkerSize":3}}`
		}},
		{name: "engine and decoder are one unit", want: append(primary("2"), pod{Component: v1beta1.DecoderComponent, Name: "primary", Count: 1, GPU: "4"}), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
			f.runtime.Spec.DecoderConfig.Runner = unitRunner("4")
		}},
		{name: "decoder leader and workers contribute to the unit", want: append(primary("2"),
			pod{Component: v1beta1.DecoderComponent, Name: "primary", Count: 1, GPU: "4"},
			pod{Component: v1beta1.DecoderComponent, Name: "workers", Count: 3, GPU: "6"}), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
			f.runtime.Spec.DecoderConfig.Leader = &v1beta1.LeaderSpec{Runner: unitRunner("4")}
			f.runtime.Spec.DecoderConfig.Worker = &v1beta1.WorkerSpec{Runner: unitRunner("2"), Size: ptr.To(3)}
		}},
		{name: "fine-tuned weights render both components", want: []pod{
			{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "2", Selector: map[string]string{constants.GetClusterBaseModelLabel("model-a"): "Ready"}},
			{Component: v1beta1.DecoderComponent, Name: "primary", Count: 1, GPU: "4", Selector: map[string]string{constants.GetClusterBaseModelLabel("model-a"): "Ready"}},
		}, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitFineTunedWeight(f)
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
			f.runtime.Spec.DecoderConfig.Runner = unitRunner("4")
		}},
		{name: "router resources excluded", want: primary("2"), mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Router = &v1beta1.RouterSpec{}
			f.runtime.Spec.RouterConfig.Runner = unitRunner("8")
		}},
		{name: "worker resources follow component override rules", want: []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "8", Selector: map[string]string{"accelerator": "type-a"}}, {Component: v1beta1.EngineComponent, Name: "workers", Count: 4, GPU: "32", Selector: map[string]string{"accelerator": "type-a"}}}, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			unitAccelerator(f)
			f.service.Spec.Engine.Worker = &v1beta1.WorkerSpec{Runner: unitRunner("6")}
		}},
		{name: "source node selector overrides class and runtime", want: []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "8", Selector: map[string]string{"accelerator": "type-b", "pool": "shared"}}}, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitAccelerator(f)
			f.runtime.Spec.ServingRuntimePodSpec.NodeSelector = map[string]string{"accelerator": "runtime", "pool": "shared"}
			f.service.Spec.Engine.NodeSelector = map[string]string{"accelerator": "type-b"}
		}},
		{name: "runtime class adds overhead and selector", want: []pod{{Component: v1beta1.EngineComponent, Name: "primary", Count: 1, GPU: "3", Selector: map[string]string{"sandbox": "enabled"}}}, mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Engine.RuntimeClassName = ptr.To("sandbox")
			f.extra = append(f.extra, &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "sandbox", UID: "class-uid"}, Handler: "sandbox-handler", Overhead: &nodev1.Overhead{PodFixed: corev1.ResourceList{unitGPU: resource.MustParse("1")}}, Scheduling: &nodev1.Scheduling{NodeSelector: map[string]string{"sandbox": "enabled"}}})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, cm := newUnitFixture()
			if tt.mutate != nil {
				tt.mutate(&f, cm)
			}
			before := unitJSON(t, []any{f.service, f.runtime, f.extra})
			writes := fakeclient.CountingWrites()
			cl := unitClient(t, f, writes, fakeclient.FailingWrites(fakeclient.EveryCall, errors.New("unexpected object write")))
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).ResolveUnit(t.Context(), f.service, f.standing)
			if err != nil {
				t.Fatal(err)
			}
			var pods []pod
			for _, demand := range got.Demand.Pods {
				quantity := demand.Requests[unitGPU]
				pods = append(pods, pod{Component: demand.Component, Name: demand.Name, Count: demand.Count, GPU: quantity.String(), Selector: demand.Spec.NodeSelector})
			}
			if diff := cmp.Diff(tt.want, pods); diff != "" {
				t.Fatalf("rendered demand (-want +got):\n%s", diff)
			}
			if err := got.Check(t.Context()); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(0, writes.Count()); diff != "" {
				t.Fatalf("writes (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(before, unitJSON(t, []any{f.service, f.runtime, f.extra})); diff != "" {
				t.Fatalf("mutated inputs (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveUnitRejectsUnknownRendering(t *testing.T) {
	for _, tt := range []struct {
		name      string
		mutate    func(*runtimeFixture, *corev1.ConfigMap)
		wantError string
	}{
		{name: "namespace missing", wantError: "operator namespace", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.namespace = "" }},
		{name: "runtime missing", wantError: "not found", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.service.Spec.Runtime.Name = "missing" }},
		{name: "engine missing", wantError: "engine component is required", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.service.Spec.Engine = nil }},
		{name: "configuration absent", wantError: "not found", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.extra = nil }},
		{name: "configuration unverified", wantError: "live identity", mutate: func(_ *runtimeFixture, cm *corev1.ConfigMap) { cm.UID = "" }},
		{name: "accelerator resources absent", wantError: "configured member accelerator", mutate: func(_ *runtimeFixture, cm *corev1.ConfigMap) { cm.Data = nil }},
		{name: "malformed accelerator resources", wantError: "config json", mutate: func(_ *runtimeFixture, cm *corev1.ConfigMap) {
			cm.Data[controllerconfig.AcceleratorResourcesConfigName] = "{"
		}},
		{name: "invalid deploy configuration", wantError: "must be an object", mutate: func(_ *runtimeFixture, cm *corev1.ConfigMap) { cm.Data[controllerconfig.DeployConfigName] = "null" }},
		{name: "a worker with no size and no member default", wantError: "positive resolved worker count", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			f.runtime.Spec.EngineConfig.Worker.Size = nil
		}},
		{name: "accelerator class missing", wantError: "not found", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitAccelerator(f)
			f.extra = f.extra[:1]
		}},
		{name: "accelerator class unverified", wantError: "live identity", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { unitAccelerator(f).UID = "" }},
		{name: "virtual deployment has no hardware shape", wantError: "no supported replica shape", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.DeploymentMode = ptr.To(constants.VirtualDeployment)
		}},
		{name: "orphan worker", wantError: "requires a leader", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			f.runtime.Spec.EngineConfig.Leader = nil
		}},
		{name: "zero worker count", wantError: "positive resolved worker", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			f.runtime.Spec.EngineConfig.Worker.Size = ptr.To(0)
		}},
		{name: "unrenderable primary", wantError: "no containers", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.runtime.Spec.EngineConfig.Runner = nil }},
		{name: "unrenderable worker", wantError: "no containers", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitGang(f)
			f.runtime.Spec.EngineConfig.Worker.Runner = nil
		}},
		{name: "unrenderable decoder", wantError: "no containers", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.service.Spec.Decoder = &v1beta1.DecoderSpec{} }},
		{name: "decoder accelerator missing", wantError: "not found", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitAccelerator(f)
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{AcceleratorOverride: &v1beta1.AcceleratorSelector{AcceleratorClass: ptr.To("missing")}}
		}},
		{name: "decoder gang incomplete", wantError: "decoder demand", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
			f.runtime.Spec.DecoderConfig.Runner = unitRunner("2")
			f.runtime.Spec.DecoderConfig.Worker = &v1beta1.WorkerSpec{Runner: unitRunner("3"), Size: ptr.To(1)}
		}},
		{name: "overlay identity missing", wantError: "live identity", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.model()
			f.service.Spec.Model.Overlays = []v1beta1.ModelOverlayRef{{Name: "overlay"}}
			f.extra = append(f.extra, &v1beta1.ClusterBaseModel{ObjectMeta: metav1.ObjectMeta{Name: "overlay"}})
		}},
		{name: "fine-tuned weight malformed", wantError: "cannot unmarshal", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitFineTunedWeight(f).Spec.Configuration = runtime.RawExtension{Raw: []byte(`[]`)}
		}},
		{name: "fine-tuned strategy absent", wantError: "hyper-parameter", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			unitFineTunedWeight(f).Spec.HyperParameters = runtime.RawExtension{Raw: []byte(`{}`)}
		}},
		{name: "unknown accelerator resource", wantError: "absent from accelerator configuration", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.runtime.Spec.EngineConfig.Runner.Resources.Limits["example.com/other"] = resource.MustParse("1")
		}},
		{name: "runtime class missing", wantError: "not found", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Engine.RuntimeClassName = ptr.To("missing")
		}},
		{name: "runtime class name empty", wantError: "name is empty", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) { f.service.Spec.Engine.RuntimeClassName = ptr.To("") }},
		{name: "overhead without class", wantError: "no identified RuntimeClass", mutate: func(f *runtimeFixture, _ *corev1.ConfigMap) {
			f.service.Spec.Engine.Overhead = corev1.ResourceList{unitGPU: resource.MustParse("1")}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, cm := newUnitFixture()
			tt.mutate(&f, cm)
			got, err := (Resolver{Client: unitClient(t, f), OperatorNamespace: f.namespace}).ResolveUnit(t.Context(), f.service, f.standing)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("error = %v, want containing %q", err, tt.wantError)
			}
			if diff := cmp.Diff(true, got == nil); diff != "" {
				t.Fatalf("no partial result (-want +got):\n%s", diff)
			}
		})
	}
}

// A runtime class supplies scheduling constraints and resource overhead for a placement unit.

func TestResolveRuntimeClass(t *testing.T) {
	resources := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")}
	toleration := corev1.Toleration{Key: "sandbox", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: ptr.To[int64](30)}
	for _, tt := range []struct {
		name    string
		pod     corev1.PodSpec
		class   nodev1.RuntimeClass
		want    corev1.PodSpec
		wantErr bool
	}{
		{name: "no runtime class"},
		{name: "class without scheduling or overhead", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox")}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox")}},
		{name: "class supplies overhead", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox")}, class: nodev1.RuntimeClass{Overhead: &nodev1.Overhead{PodFixed: resources}}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Overhead: resources}},
		{name: "matching overhead retained", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Overhead: resources}, class: nodev1.RuntimeClass{Overhead: &nodev1.Overhead{PodFixed: resources}}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Overhead: resources}},
		{name: "overhead mismatch", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Overhead: resources}, wantErr: true},
		{name: "class selector merges", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), NodeSelector: map[string]string{"accelerator": "type-a"}}, class: nodev1.RuntimeClass{Scheduling: &nodev1.Scheduling{NodeSelector: map[string]string{"sandbox": "enabled"}}}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), NodeSelector: map[string]string{"accelerator": "type-a", "sandbox": "enabled"}}},
		{name: "matching selector retained", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), NodeSelector: map[string]string{"sandbox": "enabled"}}, class: nodev1.RuntimeClass{Scheduling: &nodev1.Scheduling{NodeSelector: map[string]string{"sandbox": "enabled"}}}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), NodeSelector: map[string]string{"sandbox": "enabled"}}},
		{name: "selector conflict", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), NodeSelector: map[string]string{"sandbox": "other"}}, class: nodev1.RuntimeClass{Scheduling: &nodev1.Scheduling{NodeSelector: map[string]string{"sandbox": "enabled"}}}, wantErr: true},
		{name: "class toleration added", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox")}, class: nodev1.RuntimeClass{Scheduling: &nodev1.Scheduling{Tolerations: []corev1.Toleration{toleration}}}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Tolerations: []corev1.Toleration{toleration}}},
		{name: "duplicate toleration retained once", pod: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Tolerations: []corev1.Toleration{toleration}}, class: nodev1.RuntimeClass{Scheduling: &nodev1.Scheduling{Tolerations: []corev1.Toleration{toleration}}}, want: corev1.PodSpec{RuntimeClassName: ptr.To("sandbox"), Tolerations: []corev1.Toleration{toleration}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, _ := newUnitFixture()
			class := tt.class.DeepCopy()
			class.ObjectMeta = metav1.ObjectMeta{Name: "sandbox", UID: "class-uid"}
			class.Handler = "sandbox-handler"
			f.extra = append(f.extra, class)
			pod := tt.pod.DeepCopy()
			observed, err := capacity.ApplyRuntimeClass(t.Context(), unitClient(t, f), pod)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("runtime class error (-want +got):\n%s\n%v", diff, err)
			}
			if tt.wantErr {
				if observed != nil {
					t.Fatal("invalid runtime class returned")
				}
				return
			}
			if diff := cmp.Diff(&tt.want, pod, cmp.Comparer(func(a, b resource.Quantity) bool { return a.Cmp(b) == 0 })); diff != "" {
				t.Fatalf("runtime class defaults (-want +got):\n%s", diff)
			}
			before := unitJSON(t, pod)
			if observed != nil {
				if observed.Overhead != nil {
					observed.Overhead.PodFixed[corev1.ResourceCPU] = resource.MustParse("1")
				}
				if observed.Scheduling != nil && len(observed.Scheduling.Tolerations) > 0 {
					*observed.Scheduling.Tolerations[0].TolerationSeconds = 60
				}
			}
			if diff := cmp.Diff(before, unitJSON(t, pod)); diff != "" {
				t.Fatalf("aliased class inputs (-want +got):\n%s", diff)
			}
		})
	}
}

// A placement unit tracks changes to the inputs that affect its demand.

func TestResolveUnitRejectsIncompleteReads(t *testing.T) {
	for _, tt := range []struct {
		name      string
		operation string
	}{
		{name: "config read fails", operation: "config-error"},
		{name: "config changes during rendering", operation: "config-change"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, cm := newUnitFixture()
			unitAccelerator(&f)
			var faults []fakeclient.Option
			switch tt.operation {
			case "config-error":
				faults = append(faults, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("config read unavailable")).OnKind(&corev1.ConfigMap{}))
			case "config-change":
				changed := false
				faults = append(faults, fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
					// The accelerator class is read while the engine's render inputs
					// are built: after the rendering config, before the observation
					// is checked.
					if _, accelerator := object.(*v1beta1.AcceleratorClass); accelerator && !changed {
						fresh := &corev1.ConfigMap{}
						if err := cl.Get(ctx, client.ObjectKeyFromObject(cm), fresh); err != nil {
							return err
						}
						fresh.Data[controllerconfig.AcceleratorResourcesConfigName] = `[]`
						if err := cl.Update(ctx, fresh); err != nil {
							return err
						}
						changed = true
					}
					return cl.Get(ctx, key, object, opts...)
				}}))
			}
			cl := unitClient(t, f, faults...)
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).ResolveUnit(t.Context(), f.service, nil)
			if err == nil {
				t.Fatal("incomplete observation was accepted")
			}
			if diff := cmp.Diff(true, got == nil); diff != "" {
				t.Fatalf("no partial result (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolvedUnitDependencyFences(t *testing.T) {
	for _, tt := range []struct {
		name            string
		mutate          func(*testing.T, runtimeFixture, client.Client)
		wantInvalid     bool
		wantFingerprint bool
	}{
		{name: "unchanged"},
		{name: "status-only accelerator update", wantInvalid: true, mutate: func(t *testing.T, _ runtimeFixture, cl client.Client) {
			ac := &v1beta1.AcceleratorClass{}
			if err := cl.Get(t.Context(), client.ObjectKey{Name: "accelerator-a"}, ac); err != nil {
				t.Fatal(err)
			}
			ac.Status.AvailableAccelerators = 7
			if err := cl.Update(t.Context(), ac); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "accelerator resource shape changes", wantInvalid: true, wantFingerprint: true, mutate: func(t *testing.T, _ runtimeFixture, cl client.Client) {
			ac := &v1beta1.AcceleratorClass{}
			if err := cl.Get(t.Context(), client.ObjectKey{Name: "accelerator-a"}, ac); err != nil {
				t.Fatal(err)
			}
			ac.Spec.Resources[0].Quantity = resource.MustParse("4")
			if err := cl.Update(t.Context(), ac); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "configuration replaced", wantInvalid: true, wantFingerprint: true, mutate: func(t *testing.T, f runtimeFixture, cl client.Client) {
			cm := f.extra[0].DeepCopyObject().(*corev1.ConfigMap)
			if err := cl.Delete(t.Context(), cm); err != nil {
				t.Fatal(err)
			}
			cm.UID, cm.ResourceVersion = "replacement-config", ""
			if err := cl.Create(t.Context(), cm); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "runtime class changes", wantInvalid: true, wantFingerprint: true, mutate: func(t *testing.T, _ runtimeFixture, cl client.Client) {
			class := &nodev1.RuntimeClass{}
			if err := cl.Get(t.Context(), client.ObjectKey{Name: "sandbox"}, class); err != nil {
				t.Fatal(err)
			}
			class.Scheduling = &nodev1.Scheduling{NodeSelector: map[string]string{"sandbox": "enabled"}}
			if err := cl.Update(t.Context(), class); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "unrelated namespace config", mutate: func(t *testing.T, f runtimeFixture, cl client.Client) {
			cm := f.extra[0].DeepCopyObject().(*corev1.ConfigMap)
			cm.Namespace, cm.UID, cm.ResourceVersion = "other-system", "other-config", ""
			if err := cl.Create(t.Context(), cm); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, _ := newUnitFixture()
			unitAccelerator(&f)
			f.service.Spec.Engine.RuntimeClassName = ptr.To("sandbox")
			f.extra = append(f.extra, &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "sandbox", UID: "class-uid"}, Handler: "sandbox-handler"})
			cl := unitClient(t, f)
			resolver := Resolver{Client: cl, OperatorNamespace: f.namespace}
			original, err := resolver.ResolveUnit(t.Context(), f.service, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tt.mutate != nil {
				tt.mutate(t, f, cl)
			}
			if diff := cmp.Diff(tt.wantInvalid, original.Check(t.Context()) != nil); diff != "" {
				t.Fatalf("invalid observation (-want +got):\n%s", diff)
			}
			fresh, err := resolver.ResolveUnit(t.Context(), f.service, nil)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.wantFingerprint, original.Demand.Fingerprint != fresh.Demand.Fingerprint); diff != "" {
				t.Fatalf("changed fingerprint (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveUnitExcludesReplicaFloorsFromDemand(t *testing.T) {
	f, _ := newUnitFixture()
	resolver := Resolver{Client: unitClient(t, f), OperatorNamespace: f.namespace}
	original, err := resolver.ResolveUnit(t.Context(), f.service, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.service.Spec.Engine.MinReplicas = ptr.To(9)
	fresh, err := resolver.ResolveUnit(t.Context(), f.service, nil)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(original.Demand.Fingerprint, fresh.Demand.Fingerprint); diff != "" {
		t.Fatalf("per-replica demand fingerprint (-want +got):\n%s", diff)
	}
}

func TestResolvedUnitCheckRequiresObservation(t *testing.T) {
	for _, tt := range []struct {
		name string
		unit *ResolvedUnit
	}{
		{name: "nil"},
		{name: "empty", unit: &ResolvedUnit{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.unit.Check(t.Context()); err == nil {
				t.Fatal("unobserved unit was accepted")
			}
		})
	}
}
