package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	pkgtest "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/webhook/admission/autoscalerpolicy"
	"sigs.k8s.io/ome/pkg/webhook/admission/isvc"
	"sigs.k8s.io/ome/pkg/webhook/admission/rolloutpolicy"
	"sigs.k8s.io/ome/pkg/webhook/admission/runtimepreset"
	"sigs.k8s.io/ome/pkg/webhook/admission/servingruntime"
	"sigs.k8s.io/ome/pkg/webhook/admission/splitplan"
)

func testRepository(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func admissionTestEnvironment(t *testing.T, root string) *envtest.Environment {
	t.Helper()
	env, err := loadEnvironment(root, os.Getenv("KUBEBUILDER_ASSETS"), "127.0.0.1", time.Minute, "")
	if err != nil {
		t.Fatal(err)
	}
	return pkgtest.ForBusyHosts(env)
}

func TestAdmissionTestEnvironmentUsesSharedHostEtcdTimings(t *testing.T) {
	env := admissionTestEnvironment(t, policyTestRoot(t))
	pkgtest.CheckSharedHostEtcdTimings(t, env.ControlPlane.Etcd)
}

func TestLoadEnvironmentRuntimePresetHooks(t *testing.T) {
	for _, role := range []string{"", "control-plane"} {
		t.Run(role, func(t *testing.T) {
			env, err := loadEnvironment(testRepository(t), "", "127.0.0.1", time.Minute, role)
			if err != nil {
				t.Fatal(err)
			}
			paths := map[string]bool{}
			for _, config := range env.WebhookInstallOptions.MutatingWebhooks {
				for _, hook := range config.Webhooks {
					paths[*hook.ClientConfig.Service.Path] = true
					if hook.FailurePolicy == nil || *hook.FailurePolicy != admissionv1.Fail {
						t.Fatal("runtime preset failure policy was not retained")
					}
				}
			}
			if len(paths) != 2 || !paths["/mutate-ome-io-v1beta1-servingruntime-preset"] || !paths["/mutate-ome-io-v1beta1-clusterservingruntime-preset"] {
				t.Fatalf("unexpected runtime mutators: %v", paths)
			}
		})
	}
}

func TestLoadEnvironmentRejectsMissingPresetConfiguration(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "config", "crd"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(testRepository(t), "config", "crd", "full"), filepath.Join(root, "config", "crd", "full")); err != nil {
		t.Fatal(err)
	}
	objects, err := documents(filepath.Join(testRepository(t), "config", "webhook", "manifests.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var validators []*unstructured.Unstructured
	for _, obj := range objects {
		if obj.GetKind() == "ValidatingWebhookConfiguration" {
			validators = append(validators, obj)
		}
	}
	writeTestObjects(t, filepath.Join(root, "config", "webhook", "manifests.yaml"), validators...)
	_, err = loadEnvironment(root, "", "127.0.0.1", time.Minute, "")
	if err == nil || !strings.Contains(err.Error(), "missing runtime preset webhook") {
		t.Fatalf("missing presets were not reported: %v", err)
	}
}

func writeTestObjects(t *testing.T, path string, objects ...*unstructured.Unstructured) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	var data []byte
	for _, obj := range objects {
		encoded, err := json.Marshal(obj.Object)
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, []byte("---\n")...)
		data = append(data, encoded...)
		data = append(data, '\n')
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

// seedShippedPresets creates inferenceservice-config in the namespace the
// preset mutators read, carrying the runtimePresets table the kustomize
// profile ships; the mutators carry no table of their own.
func seedShippedPresets(t *testing.T, api client.Client) {
	t.Helper()
	shipped, err := pkgtest.ShippedInferenceServiceConfigMap()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: constants.OMENamespace}}
	if err := api.Create(ctx, namespace); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data:       map[string]string{runtimepreset.PresetsConfigKeyName: shipped.Data[runtimepreset.PresetsConfigKeyName]},
	}
	if err := api.Create(ctx, configMap); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimePresetAdmissionAndDependencyStorage(t *testing.T) {
	env, err := loadEnvironment(testRepository(t), os.Getenv("KUBEBUILDER_ASSETS"), "127.0.0.1", time.Minute, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	api, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	seedShippedPresets(t, api)
	decoder := admission.NewDecoder(scheme)
	calls := &trace{}
	server := webhook.NewServer(webhook.Options{Host: env.WebhookInstallOptions.LocalServingHost,
		Port: env.WebhookInstallOptions.LocalServingPort, CertDir: env.WebhookInstallOptions.LocalServingCertDir})
	register := func(path string, handler admission.Handler) {
		server.Register(path, &admission.Webhook{Handler: admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
			calls.Lock()
			calls.calls = append(calls.calls, hookCall{Path: path, Operation: string(req.Operation), DryRun: req.DryRun != nil && *req.DryRun})
			calls.Unlock()
			return handler.Handle(ctx, req)
		})})
	}
	register("/mutate-ome-io-v1beta1-servingruntime-preset", &runtimepreset.ServingRuntimeMutator{Decoder: decoder, Clientset: clientset})
	register("/mutate-ome-io-v1beta1-clusterservingruntime-preset", &runtimepreset.ClusterServingRuntimeMutator{Decoder: decoder, Clientset: clientset})
	register("/validate-ome-io-v1beta1-servingruntime", &servingruntime.ServingRuntimeValidator{Client: api, Decoder: decoder})
	register("/validate-ome-io-v1beta1-clusterservingruntime", &servingruntime.ClusterServingRuntimeValidator{Client: api, Decoder: decoder})
	serviceValidator := admission.WithValidator(scheme, &isvc.InferenceServiceValidator{
		Client: api, RuntimeSelector: runtimeselector.New(api)})
	register("/validate-ome-io-v1beta1-inferenceservice", admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
		service := &v1beta1.InferenceService{}
		if err := decoder.Decode(req, service); err != nil {
			return admission.Denied(err.Error())
		}
		var dependency v1beta1.ServingRuntime
		if err := api.Get(ctx, client.ObjectKey{Namespace: service.Namespace, Name: service.Spec.Runtime.Name}, &dependency); err != nil {
			return admission.Denied(err.Error())
		}
		if dependency.Spec.DecoderConfig == nil || dependency.Spec.RouterConfig == nil {
			return admission.Denied("runtime dependency has no preset defaults")
		}
		return serviceValidator.Handle(ctx, req)
	}))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, time.Minute, true, func(context.Context) (bool, error) {
		return server.StartedChecker()(nil) == nil, nil
	}); err != nil {
		t.Fatal(err)
	}

	resource := func(kind, name, engine string) *unstructured.Unstructured {
		obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ome.io/v1beta1", "kind": kind,
			"metadata": map[string]any{"name": name}, "spec": map[string]any{}}}
		if kind != "ClusterServingRuntime" {
			obj.SetNamespace("default")
		}
		if engine != "" {
			obj.SetAnnotations(map[string]string{"ome.io/engine": engine})
		}
		return obj
	}
	updated := resource("ServingRuntime", "updated-runtime", "sglang-pd")
	if err := unstructured.SetNestedField(updated.Object, "explicit-engine", "spec", "engineConfig", "runner", "name"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(updated.Object, "example.com/engine:v2", "spec", "engineConfig", "runner", "image"); err != nil {
		t.Fatal(err)
	}
	created := resource("ClusterServingRuntime", "new-runtime", "sglang-pd")
	unknown := resource("ClusterServingRuntime", "unknown-runtime", "unknown-engine")
	plain := resource("ServingRuntime", "plain-runtime", "")
	service := resource("InferenceService", "service", "")
	service.Object["spec"] = map[string]any{"runtime": map[string]any{"name": "updated-runtime"},
		"engine": map[string]any{"minReplicas": int64(1), "maxReplicas": int64(1)}}
	root := t.TempDir()
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"), resource("ServingRuntime", "updated-runtime", ""))
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"), resource("ClusterServingRuntime", "catalog-runtime", "sglang-pd"))
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), updated, created, unknown, plain, service)
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"cluster-a"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatal(err)
	}
	results, err := validateAuthored(ctx, api, calls, root, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range results {
		isUnknown := strings.Contains(result.File, "unknown-runtime")
		if result.Passed == isUnknown || !result.Unchanged {
			t.Fatalf("unexpected admission result: %+v", result)
		}
		if isUnknown && !strings.Contains(result.Error, "unknown ome.io/engine") {
			t.Fatalf("unexpected engine rejection: %s", result.Error)
		}
		if strings.Contains(result.File, "new-runtime") || strings.Contains(result.File, "updated-runtime") {
			if len(result.HookCalls) != 2 || !strings.HasPrefix(result.HookCalls[0].Path, "/mutate-") || !strings.HasPrefix(result.HookCalls[1].Path, "/validate-") {
				t.Fatalf("mutation did not precede validation: %+v", result.HookCalls)
			}
		}
	}
	for _, obj := range []*unstructured.Unstructured{updated, created, resource("ClusterServingRuntime", "catalog-runtime", "")} {
		stored := &unstructured.Unstructured{}
		stored.SetGroupVersionKind(obj.GroupVersionKind())
		if err := api.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
			t.Fatal(err)
		}
		for _, component := range []string{"engineConfig", "decoderConfig", "routerConfig"} {
			image, _, _ := unstructured.NestedString(stored.Object, "spec", component, "runner", "image")
			if image == "" {
				t.Fatalf("%s has no %s image after admission", obj.GetName(), component)
			}
			if obj.GetName() == updated.GetName() && component == "engineConfig" && image != "example.com/engine:v2" {
				t.Fatalf("explicit image was overwritten: %s", image)
			}
		}
	}
	if err := api.Get(ctx, client.ObjectKeyFromObject(unknown), unknown); !apierrors.IsNotFound(err) {
		t.Fatalf("unknown engine runtime was stored: %v", err)
	}
	if err := assertIsolation(ctx, api); err != nil {
		t.Fatal(err)
	}
}

// The admission runner checks policies and their storage dependencies.

func TestPolicyAdmissionAndDependencyStorage(t *testing.T) {
	env := admissionTestEnvironment(t, policyTestRoot(t))
	// Only policy writes are probed; keep their configurations from the loader.
	env.WebhookInstallOptions.MutatingWebhooks = nil
	hooks := env.WebhookInstallOptions.ValidatingWebhooks[:0]
	for _, config := range env.WebhookInstallOptions.ValidatingWebhooks {
		if strings.Contains(config.Name, "rolloutpolicy") || strings.Contains(config.Name, "autoscalerpolicy") {
			hooks = append(hooks, config)
		}
	}
	if len(hooks) != 2 {
		t.Fatalf("policy webhook configurations missing: %v", hooks)
	}
	env.WebhookInstallOptions.ValidatingWebhooks = hooks
	api, calls := startTestWebhookServer(t, env, func(api client.Client, scheme *runtime.Scheme) map[string]admission.Handler {
		decoder := admission.NewDecoder(scheme)
		return map[string]admission.Handler{
			"/validate-ome-io-v1beta1-rolloutpolicy":    &rolloutpolicy.Validator{Client: api, Decoder: decoder},
			"/validate-ome-io-v1beta1-autoscalerpolicy": &autoscalerpolicy.Validator{Client: api, Decoder: decoder},
		}
	})
	invalidRollout := rolloutTestPolicy("invalid-rollout")
	invalidRollout.Spec.Canary.Steps[1].Traffic = 90
	invalidAutoscaler := autoscalerTestPolicy("invalid-autoscaler")
	invalidAutoscaler.Spec.Keda.Triggers[0].Metadata["query"] = "("
	updatedRollout := rolloutTestPolicy("updated-rollout")
	updatedRollout.Spec.Canary.Steps[0].Traffic = 5
	updatedRollout.Spec.Canary.Steps[0].Capacity = intstr.FromString("5%")
	updatedAutoscaler := autoscalerTestPolicy("updated-autoscaler")
	updatedAutoscaler.Spec.Keda.Triggers[0].Metadata["query"] = "{{ .MaxReplicas }} + 1"
	kindChange := rolloutTestPolicy("referenced-rollout")
	kindChange.Spec = v1beta1.RolloutPolicySpec{BlueGreen: &v1beta1.GroupBlueGreen{}}
	consumer := toUnstructured(t, &v1beta1.InferenceService{
		TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "InferenceService"},
		ObjectMeta: metav1.ObjectMeta{Name: "consumer", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, PolicyRef: &v1beta1.RolloutPolicyRef{Name: kindChange.Name, Progression: v1beta1.RolloutProgressionCanary},
		}}}},
	})
	root := t.TempDir()
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"), toUnstructured(t, rolloutTestPolicy("updated-rollout")), toUnstructured(t, autoscalerTestPolicy("updated-autoscaler")), toUnstructured(t, rolloutTestPolicy("referenced-rollout")))
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"), consumer)
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), toUnstructured(t, rolloutTestPolicy("new-rollout")), toUnstructured(t, autoscalerTestPolicy("new-autoscaler")), toUnstructured(t, updatedRollout), toUnstructured(t, updatedAutoscaler), toUnstructured(t, invalidRollout), toUnstructured(t, invalidAutoscaler), toUnstructured(t, kindChange))
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"cluster-a"}`), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatal(err)
	}
	results, err := validateAuthored(ctx, api, calls, root, "")
	if err != nil {
		t.Fatal(err)
	}
	checkPolicyResults(t, api, results)
	unknown := toUnstructured(t, rolloutTestPolicy("unknown-field"))
	if err := unstructured.SetNestedField(unknown.Object, true, "spec", "unknownField"); err != nil {
		t.Fatal(err)
	}
	res, err := probeResource(ctx, api, calls, unknown, true)
	if err != nil || res.Allowed || !res.Unchanged || !strings.Contains(res.Error, "unknown field") {
		t.Fatalf("unknown policy field was not rejected by the API: %+v, %v", res, err)
	}
}

func checkPolicyResults(t *testing.T, api client.Client, results []result) {
	t.Helper()
	ctx := context.Background()
	if len(results) != 7 {
		t.Fatalf("expected seven policy probes, got %+v", results)
	}
	for _, res := range results {
		denied := strings.Contains(res.File, "invalid-") || strings.Contains(res.File, "referenced-rollout")
		if res.Passed == denied || !res.Unchanged || len(res.HookCalls) != 1 || !res.HookCalls[0].DryRun {
			t.Fatalf("unexpected policy result: %+v", res)
		}
		if strings.Contains(res.File, "updated-") || strings.Contains(res.File, "referenced-rollout") {
			if res.HookCalls[0].Operation != "UPDATE" {
				t.Fatalf("baseline policy was not updated: %+v", res)
			}
		}
		if strings.Contains(res.File, "referenced-rollout") && !strings.Contains(res.Error, "progression kind cannot change") {
			t.Fatalf("unexpected referenced-policy denial: %+v", res)
		}
		if !denied {
			obj := &unstructured.Unstructured{}
			parts := strings.Split(res.File, "/")
			obj.SetAPIVersion("ome.io/v1beta1")
			obj.SetKind(parts[0])
			if err := api.Get(ctx, client.ObjectKey{Namespace: parts[1], Name: parts[2]}, obj); err != nil {
				t.Fatalf("accepted policy unavailable to later probes: %v", err)
			}
		}
	}
}

func TestLoadEnvironmentPolicyHooksFollowSelectedCharts(t *testing.T) {
	root := policyTestRoot(t)
	for _, role := range []string{"", "control-plane"} {
		env, err := loadEnvironment(root, "", "127.0.0.1", time.Minute, role)
		if err != nil {
			t.Fatal(err)
		}
		if len(env.WebhookInstallOptions.ValidatingWebhooks) != expectedValidators(role)+2 {
			t.Fatalf("%q: selected policy hooks missing", role)
		}
	}
}

func policyTestRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "config", "crd"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(testRepository(t), "config", "crd", "full"), filepath.Join(root, "config", "crd", "full")); err != nil {
		t.Fatal(err)
	}
	hooks, err := documents(filepath.Join(testRepository(t), "config", "webhook", "manifests.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"rolloutpolicy", "autoscalerpolicy"} {
		data, err := os.ReadFile(filepath.Join(testRepository(t), "charts", "ome-resources", "templates", "ome-controller", "webhooks", kind+"validator.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		tmpl, err := template.New(kind).Parse(string(data))
		if err != nil {
			t.Fatal(err)
		}
		var rendered bytes.Buffer
		values := map[string]any{"Values": map[string]any{"ome": map[string]any{
			"rolloutPolicy": map[string]any{"enabled": true}, "autoscalerPolicy": map[string]any{"enabled": true},
		}}, "Release": map[string]any{"Namespace": "ome"}}
		if err := tmpl.Execute(&rendered, values); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, kind+".yaml")
		if err := os.WriteFile(path, rendered.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		objects, err := documents(path)
		if err != nil {
			t.Fatal(err)
		}
		hooks = append(hooks, objects...)
	}
	writeTestObjects(t, filepath.Join(root, "config", "webhook", "manifests.yaml"), hooks...)
	return root
}

func TestRunRejectsUnsupportedRequiredKind(t *testing.T) {
	if err := lockRun(t, map[string]string{"require-kinds": "RolloutPolicy,Pod"}); err == nil || !strings.Contains(err.Error(), `does not probe required kind "Pod"`) {
		t.Fatalf("unsupported coverage requirement accepted: %v", err)
	}
}

func rolloutTestPolicy(name string) *v1beta1.RolloutPolicy {
	return &v1beta1.RolloutPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "RolloutPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1beta1.RolloutPolicySpec{Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("10%"), Traffic: 10},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}}},
	}
}
func autoscalerTestPolicy(name string) *v1beta1.AutoscalerPolicy {
	return &v1beta1.AutoscalerPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "AutoscalerPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1beta1.AutoscalerPolicySpec{Enforcement: v1beta1.PolicyEnforcementDefault, Class: v1beta1.AutoscalerKEDA,
			Keda: &v1beta1.KedaPolicyTemplate{Triggers: []v1beta1.KedaTriggerTemplate{{Type: "prometheus",
				ProviderRef: &v1beta1.MetricProviderRef{Name: "cluster-prometheus"}, MetricType: autoscalingv2.AverageValueMetricType,
				QueryReturnsDesiredReplicas: true, Metadata: map[string]string{
					"threshold": "1", "ignoreNullValues": "false", "query": "{{ .MaxReplicas }}",
				},
			}}}},
	}
}

// Resource probes check writes, stored objects and webhook calls.

// A probeReply supplies the object, webhook calls and error for one API request.
type probeReply struct {
	object *unstructured.Unstructured
	calls  []hookCall
	err    error
}

type probeRequest struct {
	method  string
	key     client.ObjectKey
	object  *unstructured.Unstructured
	options any
}

type probeClient struct {
	client.Client
	context  context.Context
	calls    *trace
	replies  []probeReply
	requests []probeRequest
}

// reply captures the request before the API response can change its object.
func (server *probeClient) reply(requestContext context.Context, method string, key client.ObjectKey, object client.Object, options any) error {
	target := object.(*unstructured.Unstructured)
	server.requests = append(server.requests, probeRequest{method, key, target.DeepCopy(), options})
	if requestContext != server.context || len(server.replies) == 0 {
		return fmt.Errorf("unexpected %s request", method)
	}
	reply := server.replies[0]
	server.replies = server.replies[1:]
	server.calls.calls = append(server.calls.calls, reply.calls...)
	if reply.object != nil {
		reply.object.DeepCopyInto(target)
	}
	return reply.err
}

func (server *probeClient) Get(requestContext context.Context, key client.ObjectKey, destination client.Object, options ...client.GetOption) error {
	return server.reply(requestContext, "get", key, destination, (&client.GetOptions{}).ApplyOptions(options).AsGetOptions())
}

func (server *probeClient) Create(requestContext context.Context, proposed client.Object, options ...client.CreateOption) error {
	return server.reply(requestContext, "create", client.ObjectKey{}, proposed, (&client.CreateOptions{}).ApplyOptions(options).AsCreateOptions())
}

func (server *probeClient) Update(requestContext context.Context, proposed client.Object, options ...client.UpdateOption) error {
	return server.reply(requestContext, "update", client.ObjectKey{}, proposed, (&client.UpdateOptions{}).ApplyOptions(options).AsUpdateOptions())
}

type probeExample struct {
	name             string
	submittedVersion any
	before           probeReply
	write            probeReply
	after            probeReply
	webhookExpected  bool
	wantMethod       string
	wantResult       result
	wantError        error
}

// storedRuntime includes a stored field that differs from the proposed document.
func storedRuntime() *unstructured.Unstructured {
	stored := lockServingRuntime("team-a", "runtime")
	stored.SetResourceVersion("7")
	stored.Object["spec"] = map[string]any{"value": "stored"}
	return stored
}

// missingRuntime is a lookup for a runtime that the API has not stored.
func missingRuntime() probeReply {
	resource := schema.GroupResource{Group: "ome.io", Resource: "servingruntimes"}
	return probeReply{err: apierrors.NewNotFound(resource, "runtime")}
}

// check compares the full request sequence, report row, returned error and submitted document.
func (example probeExample) check(t *testing.T) {
	t.Helper()
	proposed := lockServingRuntime("team-a", "runtime")
	proposed.Object["spec"] = map[string]any{"value": "proposed"}
	if example.submittedVersion != nil {
		require.NoError(t, unstructured.SetNestedField(proposed.Object, example.submittedVersion, "metadata", "resourceVersion"))
	}
	submitted := proposed.DeepCopy()
	server := &probeClient{context: t.Context(), calls: &trace{}, replies: []probeReply{example.before, example.write, example.after}}
	answer, err := probeResource(t.Context(), server, server.calls, proposed, example.webhookExpected)
	if err != example.wantError {
		t.Fatalf("returned error %v, want %v", err, example.wantError)
	}
	if example.wantMethod != "" {
		example.wantResult.File = "ServingRuntime/team-a/runtime"
	}
	require.Equal(t, example.wantResult, answer)
	require.Equal(t, example.wantRequests(submitted), server.requests)
	require.Equal(t, submitted, proposed)
}

// wantRequests names the two reads and the single write, or just the read that failed.
func (example probeExample) wantRequests(submitted *unstructured.Unstructured) []probeRequest {
	lookup := &unstructured.Unstructured{}
	lookup.SetGroupVersionKind(submitted.GroupVersionKind())
	read := probeRequest{method: "get", key: client.ObjectKeyFromObject(submitted), object: lookup, options: &metav1.GetOptions{}}
	if example.wantMethod == "" {
		return []probeRequest{read}
	}
	dryRun := []string{metav1.DryRunAll}
	body := submitted.DeepCopy()
	write := probeRequest{method: example.wantMethod, object: body, options: &metav1.CreateOptions{DryRun: dryRun, FieldValidation: metav1.FieldValidationStrict}}
	if example.wantMethod == "update" {
		body.SetResourceVersion(example.before.object.GetResourceVersion())
		write.options = &metav1.UpdateOptions{DryRun: dryRun, FieldValidation: metav1.FieldValidationStrict}
	}
	finalRead := read
	if example.write.object != nil {
		finalRead.object = &unstructured.Unstructured{}
		finalRead.object.SetGroupVersionKind(example.write.object.GroupVersionKind())
	}
	return []probeRequest{read, write, finalRead}
}

// TestProbeResourceWrite checks which API errors stop the probe and which enter its report.
func TestProbeResourceWrite(t *testing.T) {
	missing, stored := missingRuntime(), probeReply{object: storedRuntime()}
	wrappedMissing := probeReply{err: fmt.Errorf("lookup: %w", missing.err)}
	createCalls := []hookCall{{"/mutate", "CREATE", true}, {"/validate", "CREATE", true}}
	updateCalls := []hookCall{{"/validate", "UPDATE", true}}
	refused := apierrors.NewForbidden(schema.GroupResource{Group: "ome.io", Resource: "servingruntimes"}, "runtime", errors.New("admission webhook denied the request"))
	failed := apierrors.NewInternalError(errors.New("storage unavailable"))
	invalidVersion := apierrors.NewBadRequest("metadata.resourceVersion must be a string")
	replyObject := lockInferenceService("team-b", "response")
	examples := []probeExample{
		{name: "admitted create records both webhooks in order", before: wrappedMissing, write: probeReply{calls: createCalls}, after: wrappedMissing,
			webhookExpected: true, wantMethod: "create", wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: createCalls}},
		{name: "create sends a numeric version to the server for validation", submittedVersion: int64(7), before: missing,
			write: probeReply{err: invalidVersion}, after: missing, wantMethod: "create", wantResult: result{Error: invalidVersion.Error(), Unchanged: true}},
		{name: "refused create records the refusal and still reads storage", before: missing, write: probeReply{calls: createCalls, err: refused}, after: missing,
			webhookExpected: true, wantMethod: "create", wantResult: result{Error: refused.Error(), Unchanged: true, HookCalls: createCalls}},
		{name: "update sends the stored version and reports the submitted identity", before: stored, write: probeReply{calls: updateCalls, object: replyObject}, after: stored,
			webhookExpected: true, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: updateCalls}},
		{name: "server error during update enters the report", before: stored, write: probeReply{err: failed}, after: stored,
			submittedVersion: "3", wantMethod: "update", wantResult: result{Error: failed.Error(), Unchanged: true}},
		{name: "create timeout enters the report even when the final read times out", before: missing,
			write: probeReply{err: context.DeadlineExceeded}, after: probeReply{err: context.DeadlineExceeded},
			wantMethod: "create", wantResult: result{Error: context.DeadlineExceeded.Error()}},
		{name: "server error on the first read stops before the write", before: probeReply{err: failed}, wantError: failed},
		{name: "timeout on the first read returns the deadline error", before: probeReply{err: context.DeadlineExceeded}, wantError: context.DeadlineExceeded},
	}
	for _, example := range examples {
		t.Run(example.name, example.check)
	}
}

// TestProbeResourceStoredObject checks the difference between an accepted write and a passing dry run.
func TestProbeResourceStoredObject(t *testing.T) {
	stored, missing := probeReply{object: storedRuntime()}, missingRuntime()
	newVersion, newSpec := storedRuntime(), storedRuntime()
	newVersion.SetResourceVersion("8")
	newSpec.Object["spec"] = map[string]any{"value": "changed"}
	failedRead := probeReply{object: storedRuntime(), err: errors.New("read failed")}
	examples := []probeExample{
		{name: "created object appeared in storage", before: missing, after: stored, wantMethod: "create", wantResult: result{Allowed: true}},
		{name: "final create lookup failed", before: missing, after: failedRead, wantMethod: "create", wantResult: result{Allowed: true}},
		{name: "updated object disappeared", before: stored, after: missing, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
		{name: "stored spec changed at the same version", before: stored, after: probeReply{object: newSpec}, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
		{name: "only the stored version changed", before: stored, after: probeReply{object: newVersion}, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
		{name: "final update lookup failed despite matching content", before: stored, after: failedRead, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
	}
	for _, example := range examples {
		t.Run(example.name, example.check)
	}
}

// TestProbeResourceWebhookCalls checks which calls belong to the write and whether the row passes.
func TestProbeResourceWebhookCalls(t *testing.T) {
	missing := missingRuntime()
	dry := hookCall{"/validate", "CREATE", true}
	live := hookCall{"/mutate", "CREATE", false}
	other := hookCall{"/another-resource", "UPDATE", true}
	readWithCall := probeReply{err: missing.err, calls: []hookCall{other}}
	examples := []probeExample{
		{name: "no webhook was expected or called", before: missing, after: missing, wantMethod: "create",
			wantResult: result{Allowed: true, Passed: true, Unchanged: true}},
		{name: "calls during the reads leave an empty list for the write", before: readWithCall, after: readWithCall, wantMethod: "create",
			wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: []hookCall{}}},
		{name: "expected webhook was missing", before: missing, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true}},
		{name: "unexpected webhook was called", before: missing, write: probeReply{calls: []hookCall{dry}}, after: missing, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true, HookCalls: []hookCall{dry}}},
		{name: "a dry run for another operation counts when seen during the write", before: missing, write: probeReply{calls: []hookCall{other}}, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: []hookCall{other}}},
		{name: "first webhook was not dry run", before: missing, write: probeReply{calls: []hookCall{live, dry}}, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true, HookCalls: []hookCall{live, dry}}},
		{name: "last webhook was not dry run", before: missing, write: probeReply{calls: []hookCall{dry, live}}, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true, HookCalls: []hookCall{dry, live}}},
	}
	for _, example := range examples {
		t.Run(example.name, example.check)
	}
}

// TestResourceProbeSkipsUnsupportedDocument checks that an unsupported kind makes no request or report row.
func TestResourceProbeSkipsUnsupportedDocument(t *testing.T) {
	root := lockAuthoredRoot(t, `{"cluster":"member-a"}`, lockPod("team-a", "example"))
	server := &probeClient{context: t.Context(), calls: &trace{}}
	rows, err := validateAuthored(t.Context(), server, server.calls, root, "")
	require.NoError(t, err)
	require.Nil(t, rows)
	require.Empty(t, server.requests)
}

// Admission reports describe schemas and quota decisions.

func quotaTestConfiguration(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	return toUnstructured(t, &admissionv1.ValidatingWebhookConfiguration{
		TypeMeta:   metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "ValidatingWebhookConfiguration"},
		ObjectMeta: metav1.ObjectMeta{Name: "quota-validator"},
		Webhooks: []admissionv1.ValidatingWebhook{{
			Name: "quota.example.com", AdmissionReviewVersions: []string{"v1"},
			SideEffects: ptr.To(admissionv1.SideEffectClassNone), FailurePolicy: ptr.To(admissionv1.Fail),
			ClientConfig: admissionv1.WebhookClientConfig{Service: &admissionv1.ServiceReference{
				Name: "quota-manager", Namespace: "default", Path: ptr.To(quotaValidatorPath),
			}},
			Rules: []admissionv1.RuleWithOperations{{
				Operations: []admissionv1.OperationType{admissionv1.Create, admissionv1.Update},
				Rule:       admissionv1.Rule{APIGroups: []string{"ome.io"}, APIVersions: []string{"v1beta1"}, Resources: []string{"acceleratorquotas"}},
			}},
		}},
	})
}

func quotaTestObject(t *testing.T, name, parent, nominal string) *unstructured.Unstructured {
	t.Helper()
	q := &v1beta1.AcceleratorQuota{
		TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "AcceleratorQuota"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1beta1.AcceleratorQuotaSpec{
			Role: v1beta1.AcceleratorQuotaRoleCohort,
			Budgets: []v1beta1.AcceleratorBudget{{
				ResourceName: "example.com/accelerator", ResourceFlavor: "example-chip", Nominal: resource.MustParse(nominal),
			}},
		},
	}
	if parent != "" {
		q.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: parent}
	}
	return toUnstructured(t, q)
}

func resourceTestInputs(t *testing.T, root string) {
	t.Helper()
	oldMember := splitRegistrations(t)[0]
	updatedMember := oldMember.DeepCopy()
	updatedMember.Object["spec"].(map[string]any)["clusterSource"].(map[string]any)["kubeConfig"].(map[string]any)["key"] = "updated-config"
	newMember := splitRegistrations(t)[1]
	unknown := newMember.DeepCopy()
	unknown.SetName("unknown-member")
	unknown.Object["spec"].(map[string]any)["unknownField"] = true
	wrongType := newMember.DeepCopy()
	wrongType.SetName("wrong-type-member")
	wrongType.Object["spec"] = "invalid-spec"
	unknownQuota := quotaTestObject(t, "unknown-quota", "root", "1")
	unknownQuota.Object["spec"].(map[string]any)["unknownField"] = true
	wrongTypeQuota := quotaTestObject(t, "wrong-type-quota", "root", "1")
	wrongTypeQuota.Object["spec"].(map[string]any)["budgets"] = "invalid-budgets"
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"), oldMember,
		quotaTestObject(t, "root", "", "10"), quotaTestObject(t, "group-a", "root", "6"),
		quotaTestObject(t, "updated-group", "group-a", "2"))
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"))
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), updatedMember, newMember, unknown, wrongType,
		quotaTestObject(t, "root", "", "10"), quotaTestObject(t, "group-b", "root", "4"),
		quotaTestObject(t, "new-group", "group-a", "3"), quotaTestObject(t, "updated-group", "group-a", "3"),
		quotaTestObject(t, "missing-parent", "absent", "1"), quotaTestObject(t, "oversized-group", "group-a", "7"),
		quotaTestObject(t, "group-a", "updated-group", "6"), unknownQuota, wrongTypeQuota)
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"cluster-a","quotaValidation":{"maxTreeDepth":5}}`), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestProxyKeepsItsPortDuringStartup(t *testing.T) {
	flags := completeRunnerFlags()
	options := envtest.WebhookInstallOptions{LocalServingHost: flags.host, MaxTime: flags.timeout}
	listener, err := listenForProxy(&options, net.Listen)
	require.NoError(t, err)
	defer listener.Close()
	t.Cleanup(func() { _ = options.Cleanup() })
	require.NoError(t, options.PrepWithoutInstalling())

	address := net.JoinHostPort(options.LocalServingHost, strconv.Itoa(options.LocalServingPort))
	other, bindErr := net.Listen("tcp", address)
	if bindErr == nil {
		defer other.Close()
	}
	// A connection queued during setup must reach the proxy on the same listener.
	conn, err := net.DialTimeout("tcp", address, flags.timeout)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(flags.timeout)))
	managerPort, err := freeLoopbackPort(flags.host)
	require.NoError(t, err)
	require.NotEqual(t, options.LocalServingPort, managerPort)
	proxy, err := startProxy(listener, options, managerPort, &trace{}, flags.headerTimeout, nil)
	require.NoError(t, err)
	defer proxy.Close()
	require.ErrorIs(t, bindErr, syscall.EADDRINUSE)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(options.LocalServingCAData))
	peer := tls.Client(conn, &tls.Config{RootCAs: roots, ServerName: flags.host, MinVersion: tls.VersionTLS12})
	require.NoError(t, peer.Handshake())
}

func TestProxyChoosesAnotherPortAfterAConflict(t *testing.T) {
	flags := completeRunnerFlags()
	options := envtest.WebhookInstallOptions{LocalServingHost: flags.host, MaxTime: flags.timeout}
	var first string
	listen := func(network, address string) (net.Listener, error) {
		if first == "" {
			first = address
			return nil, syscall.EADDRINUSE
		}
		require.NotEqual(t, first, address)
		return net.Listen(network, address)
	}
	listener, err := listenForProxy(&options, listen)
	require.NoError(t, err)
	defer listener.Close()
	require.NotZero(t, options.LocalServingPort)
	require.Equal(t, listener.Addr().(*net.TCPAddr).Port, options.LocalServingPort)
}

func TestProxyReportsAConflictOnARequestedPort(t *testing.T) {
	flags := completeRunnerFlags()
	taken, err := net.Listen("tcp", net.JoinHostPort(flags.host, "0"))
	require.NoError(t, err)
	defer taken.Close()
	options := envtest.WebhookInstallOptions{LocalServingHost: flags.host, LocalServingPort: taken.Addr().(*net.TCPAddr).Port, MaxTime: flags.timeout}
	attempts := 0
	listen := func(network, address string) (net.Listener, error) {
		attempts++
		require.Equal(t, 1, attempts)
		require.Equal(t, taken.Addr().String(), address)
		return net.Listen(network, address)
	}
	_, err = listenForProxy(&options, listen)
	require.ErrorIs(t, err, syscall.EADDRINUSE)
}

func TestResourceAdmissionReportsSchemasAndQuotaDecisions(t *testing.T) {
	root := policyTestRoot(t)
	objects, err := documents(filepath.Join(root, "config/webhook/manifests.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	writeTestObjects(t, filepath.Join(root, "config/webhook/manifests.yaml"), append(objects, quotaTestConfiguration(t))...)
	resourceTestInputs(t, root)
	plan, err := readPlan(filepath.Join(root, "plan.json"))
	if err != nil {
		t.Fatal(err)
	}
	env := admissionTestEnvironment(t, root)
	if err := checkAdditionalProbeCoverage(env, plan, root, "WorkloadCluster,AcceleratorQuota"); err != nil {
		t.Fatal(err)
	}
	listener, err := listenForProxy(&env.WebhookInstallOptions, net.Listen)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	t.Cleanup(func() { _ = env.Stop() })
	cfg, hooks, err := startControlPlane(env)
	if err != nil {
		t.Fatal(err)
	}
	api, err := apiClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("baseline rejects an unknown ServingRuntime field", func(t *testing.T) {
		checkBaselineRefusesUnknownField(t, api)
	})
	ctx := context.Background()
	kubeconfig, err := managerIdentity(ctx, api, cfg, t.TempDir(), "quota-checks", "readonly-checks", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	quotaHook, err := quotaWebhook(plan.QuotaValidation, kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	calls := &trace{}
	// No ordinary manager listens here: quota calls must use their own handler.
	proxy, err := startProxy(listener, env.WebhookInstallOptions, 0, calls, time.Minute, quotaHook)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	hooks.mutating = nil
	hooks.validating = hooks.validating[len(hooks.validating)-1:]
	if err := installWebhooks(ctx, api, env, cfg, hooks, root); err != nil {
		t.Fatal(err)
	}
	f := runnerFlags{root: root, output: filepath.Join(root, "report.json")}
	err = probeAndReport(ctx, api, calls, f, "", report{})
	if err == nil {
		t.Fatal("invalid objects did not fail the report")
	}
	checkResourceReport(t, f.output)
}

func checkResourceReport(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var r report
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	if len(r.Results) != 13 || !r.ControllersDisabled || !r.NoWorkloadObjects {
		t.Fatalf("incomplete resource report: %s", data)
	}
	for _, res := range r.Results {
		schemaDenied := strings.Contains(res.File, "unknown-") || strings.Contains(res.File, "wrong-type-")
		denied := schemaDenied ||
			strings.Contains(res.File, "missing-parent") || strings.Contains(res.File, "oversized-group") || res.File == "AcceleratorQuota//group-a"
		if res.Passed == denied || !res.Unchanged {
			t.Fatalf("unexpected resource result: %+v", res)
		}
		if strings.HasPrefix(res.File, "WorkloadCluster/") || schemaDenied {
			if len(res.HookCalls) != 0 {
				t.Fatalf("registration schema probe called an unrelated webhook: %+v", res)
			}
			continue
		}
		if len(res.HookCalls) != 1 || res.HookCalls[0].Path != quotaValidatorPath || !res.HookCalls[0].DryRun {
			t.Fatalf("quota validator did not handle the dry run: %+v", res)
		}
		updated := res.File == "AcceleratorQuota//root" || res.File == "AcceleratorQuota//group-a" || strings.Contains(res.File, "updated-group")
		if (res.HookCalls[0].Operation == "UPDATE") != updated {
			t.Fatalf("wrong quota request operation: %+v", res)
		}
	}
	t.Logf("private API report: %s", data)
}

func TestAdditionalResourceCoverageRequiresSchemasAndQuotaConfiguration(t *testing.T) {
	root := policyTestRoot(t)
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"))
	env, err := loadEnvironment(root, "", "127.0.0.1", time.Minute, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "WorkloadCluster"); err != nil {
		t.Fatal(err)
	}
	if err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "AcceleratorQuota"); err == nil || !strings.Contains(err.Error(), "selected quota-manager webhook") {
		t.Fatalf("schema-only quota coverage accepted: %v", err)
	}
	hook, err := canonicalValidators(quotaTestConfiguration(t), "")
	if err != nil {
		t.Fatal(err)
	}
	env.WebhookInstallOptions.ValidatingWebhooks = append(env.WebhookInstallOptions.ValidatingWebhooks, hook)
	if err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "AcceleratorQuota"); err == nil || !strings.Contains(err.Error(), "maxTreeDepth") {
		t.Fatalf("absent quota configuration accepted: %v", err)
	}
	plan := clusterPlan{QuotaValidation: &quotaValidationOptions{MaxTreeDepth: ptr.To(5)}}
	if err := checkAdditionalProbeCoverage(env, plan, root, "AcceleratorQuota"); err != nil {
		t.Fatal(err)
	}
	withoutRegistration := *env
	withoutRegistration.CRDs = nil
	if err := checkAdditionalProbeCoverage(&withoutRegistration, clusterPlan{}, root, "WorkloadCluster"); err == nil || !strings.Contains(err.Error(), "selected CRD") {
		t.Fatalf("missing registration schema accepted: %v", err)
	}
}

// The control plane validates the admission plan across clusters.

func TestLoadEnvironmentKeepsSplitPlanValidatorOnControlPlane(t *testing.T) {
	six, withPlan := lockGroups(6), lockWith(lockCanonicalHooks(), lockValidating("splitplan", splitPlanValidatorPath))
	cp, err := lockRoot(t, "control-plane", six, withPlan...)
	if err != nil || len(cp.WebhookInstallOptions.ValidatingWebhooks) != 5 {
		t.Fatalf("a control plane keeps its four validators and the Split plan validator: %v", err)
	}
	member, err := lockRoot(t, "", six, withPlan...)
	if err != nil || len(member.WebhookInstallOptions.ValidatingWebhooks) != 5 {
		t.Fatalf("a member keeps its five validators and drops the Split plan validator: %v", err)
	}
	for _, config := range member.WebhookInstallOptions.ValidatingWebhooks {
		if config.Name == "splitplan" {
			t.Fatal("a member kept the Split plan validator")
		}
	}
	if _, err := lockRoot(t, "control-plane", six, lockWith(lockCanonicalHooks()[:5], lockValidating("splitplan", splitPlanValidatorPath))...); err == nil || err.Error() != "expected 4 canonical webhook configurations, got 3" {
		t.Fatalf("the Split plan validator does not stand in for a canonical one: %v", err)
	}
}

// TestControlPlaneRefusesHeldSplitPlan probes a control plane whose proposed
// resources register three clusters: a Split service every cluster can carry
// is admitted, and one whose two decoders cannot cover the three clusters
// holding engines is refused with the planner's reason.
func TestControlPlaneRefusesHeldSplitPlan(t *testing.T) {
	root := splitPlanRoot(t)
	env, err := loadEnvironment(root, os.Getenv("KUBEBUILDER_ASSETS"), "127.0.0.1", time.Minute, "control-plane")
	if err != nil {
		t.Fatal(err)
	}
	api, calls := startSplitPlanServer(t, env, nil)
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), append(splitRegistrations(t), splitService(t, "carried", 5), splitService(t, "held", 2))...)
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"))
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"))
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"hub","managerRole":"control-plane"}`), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatal(err)
	}
	results, err := validateAuthored(ctx, api, calls, root, "control-plane")
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(splitMembers)+2 {
		t.Fatalf("want registrations and two services probed, got %+v", results)
	}
	for _, result := range results {
		if strings.HasPrefix(result.File, "WorkloadCluster/") {
			if !result.Passed || !result.Unchanged || len(result.HookCalls) != 0 {
				t.Fatalf("unexpected registration schema result: %+v", result)
			}
			continue
		}
		held := strings.HasSuffix(result.File, "/held")
		if result.Passed == held || len(result.HookCalls) != 1 || result.HookCalls[0].Path != splitPlanValidatorPath {
			t.Fatalf("unexpected admission result: %+v", result)
		}
		if held && !strings.Contains(result.Error, "decoder minimum 2 cannot give each of the 3 ") {
			t.Fatalf("the refusal does not carry the planner's reason: %s", result.Error)
		}
	}
}

// TestStrictControlPlaneReplansEveryService probes a control plane whose
// manager runs with --strict-split-plans. The baseline already holds a
// service whose two decoders cannot cover three clusters. The proposed
// resources keep it unchanged and add a service whose cluster names match no
// registration. Both are refused; a service every cluster can carry passes.
func TestStrictControlPlaneReplansEveryService(t *testing.T) {
	root := splitPlanRoot(t)
	env, err := loadEnvironment(root, os.Getenv("KUBEBUILDER_ASSETS"), "127.0.0.1", time.Minute, "control-plane")
	if err != nil {
		t.Fatal(err)
	}
	strict := &atomic.Bool{}
	api, calls := startSplitPlanServer(t, env, strict)
	typo := splitService(t, "typo", 5)
	for _, term := range typo.Object["spec"].(map[string]any)["placement"].(map[string]any)["clusterAffinity"].([]any) {
		field := term.(map[string]any)["matchFields"].([]any)[0].(map[string]any)
		field["values"] = []any{"absent-" + field["values"].([]any)[0].(string)}
	}
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"), append(splitRegistrations(t), splitService(t, "held", 2))...)
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), append(splitRegistrations(t), splitService(t, "carried", 5), splitService(t, "held", 2), typo)...)
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"))
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"hub","managerRole":"control-plane"}`), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := seedBaseline(ctx, api, root); err != nil {
		t.Fatal(err)
	}
	strict.Store(true)
	results, err := validateAuthored(ctx, api, calls, root, "control-plane")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"carried": "", "held": "decoder minimum 2 cannot give each of the 3 ", "typo": "replicas are unassigned"}
	for _, result := range results {
		if strings.HasPrefix(result.File, "WorkloadCluster/") {
			continue
		}
		name := result.File[strings.LastIndex(result.File, "/")+1:]
		reason, ok := want[name]
		if !ok || result.Passed != (reason == "") || !strings.Contains(result.Error, reason) || len(result.HookCalls) != 1 {
			t.Fatalf("unexpected admission result for %s: %+v", name, result)
		}
		delete(want, name)
	}
	if len(want) != 0 {
		t.Fatalf("services not probed: %v", want)
	}
}

// splitPlanRoot is an input root with the repository's CRDs and webhook
// manifests plus the Split plan validator configuration the chart renders on
// a control plane.
func splitPlanRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "config", "crd"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(testRepository(t), "config", "crd", "full"), filepath.Join(root, "config", "crd", "full")); err != nil {
		t.Fatal(err)
	}
	hooks, err := documents(filepath.Join(testRepository(t), "config", "webhook", "manifests.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	writeTestObjects(t, filepath.Join(root, "config", "webhook", "manifests.yaml"), append(hooks, splitPlanConfiguration(t))...)
	return root
}

// splitPlanConfiguration is the Split plan validator configuration as the
// chart renders it on a control plane.
func splitPlanConfiguration(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	path, ignore, none := splitPlanValidatorPath, admissionv1.Ignore, admissionv1.SideEffectClassNone
	return toUnstructured(t, &admissionv1.ValidatingWebhookConfiguration{
		TypeMeta:   metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "ValidatingWebhookConfiguration"},
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-splitplan.ome.io"},
		Webhooks: []admissionv1.ValidatingWebhook{{
			Name:                    "inferenceservice.ome-webhook-server.splitplan-validator",
			ClientConfig:            admissionv1.WebhookClientConfig{Service: &admissionv1.ServiceReference{Name: "ome-webhook-server-service", Namespace: "ome", Path: &path}},
			FailurePolicy:           &ignore,
			SideEffects:             &none,
			AdmissionReviewVersions: []string{"v1"},
			Rules: []admissionv1.RuleWithOperations{{
				Operations: []admissionv1.OperationType{admissionv1.Create, admissionv1.Update},
				Rule:       admissionv1.Rule{APIGroups: []string{"ome.io"}, APIVersions: []string{"v1beta1"}, Resources: []string{"inferenceservices"}},
			}},
		}},
	})
}

// startSplitPlanServer starts the private API server and a webhook server
// that serves the Split plan validator and records each call.
// A non-nil strict flag admits every service until it is set, then plans
// strictly. The runner seeds the baseline before it installs validators; the
// test sets the flag after seeding to match.
func startSplitPlanServer(t *testing.T, env *envtest.Environment, strict *atomic.Bool) (client.Client, *trace) {
	return startTestWebhookServer(t, env, func(api client.Client, scheme *runtime.Scheme) map[string]admission.Handler {
		t.Run("webhook port stays in use during setup", func(t *testing.T) {
			checkWebhookPortInUse(t, env)
		})
		lax := admission.WithValidator[*v1beta1.InferenceService](scheme, &splitplan.Validator{Reader: api})
		strictHandler := admission.WithValidator[*v1beta1.InferenceService](scheme, &splitplan.Validator{Reader: api, Strict: true})
		return map[string]admission.Handler{
			splitPlanValidatorPath: admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
				switch {
				case strict == nil:
					return lax.Handle(ctx, req)
				case strict.Load():
					return strictHandler.Handle(ctx, req)
				}
				return admission.Allowed("")
			}),
		}
	})
}

func checkWebhookPortInUse(t *testing.T, env *envtest.Environment) {
	t.Helper()
	options := env.WebhookInstallOptions
	address := net.JoinHostPort(options.LocalServingHost, strconv.Itoa(options.LocalServingPort))
	listener, err := net.Listen("tcp", address)
	if err == nil {
		_ = listener.Close()
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("a second listener on the webhook port got %v, want address already in use", err)
	}
}

func startTestWebhookServer(t *testing.T, env *envtest.Environment, handlers func(client.Client, *runtime.Scheme) map[string]admission.Handler) (client.Client, *trace) {
	t.Helper()
	t.Cleanup(func() { _ = env.Stop() })
	mux := http.NewServeMux()
	server := httptest.NewUnstartedServer(mux)
	t.Cleanup(server.Close)
	// Keep the listener open while envtest gives the API server the webhook address.
	address := server.Listener.Addr().(*net.TCPAddr)
	options := &env.WebhookInstallOptions
	options.LocalServingHost, options.LocalServingPort = address.IP.String(), address.Port
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	api, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	seedShippedPresets(t, api)
	calls := &trace{}
	hooks := webhook.NewServer(webhook.Options{WebhookMux: mux})
	for path, handler := range handlers(api, scheme) {
		hooks.Register(path, &admission.Webhook{Handler: admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
			calls.Lock()
			calls.calls = append(calls.calls, hookCall{Path: path, Operation: string(req.Operation), DryRun: req.DryRun != nil && *req.DryRun})
			calls.Unlock()
			return handler.Handle(ctx, req)
		})})
	}
	dir := options.LocalServingCertDir
	certificate, err := tls.LoadX509KeyPair(filepath.Join(dir, corev1.TLSCertKey), filepath.Join(dir, corev1.TLSPrivateKeyKey))
	if err != nil {
		t.Fatal(err)
	}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}
	server.EnableHTTP2 = true
	server.StartTLS()
	return api, calls
}

// splitService is a Split service with 6 engines, the given decoder minimum
// and 3 routers, divided equally over the three registered clusters.
func splitService(t *testing.T, name string, decoders int) *unstructured.Unstructured {
	t.Helper()
	even := &v1beta1.ReplicaRatio{Min: ptr.To[int32](1), Max: ptr.To[int32](1)}
	var terms []v1beta1.ClusterAffinityTerm
	for _, member := range splitMembers {
		terms = append(terms, v1beta1.ClusterAffinityTerm{
			Weights:     &v1beta1.ClusterAffinityWeights{Default: even, Decoder: even, Router: even},
			MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{member}}},
		})
	}
	runner := func() *v1beta1.RunnerSpec {
		return &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "img"}}
	}
	return toUnstructured(t, &v1beta1.InferenceService{
		TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "InferenceService"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Placement: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSplit, ClusterAffinity: terms},
			Engine:    &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(6)}, Runner: runner()},
			Decoder:   &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(decoders)}, Runner: runner()},
			Router:    &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}, Runner: runner()},
		},
	})
}

// The runner checks its inputs, starts the manager and reports the result.

// The rules run carries in named steps, held at the step level; the input
// and loader rules are held through run and loadEnvironment beside this file.

func completeRunnerFlags() runnerFlags {
	return runnerFlags{root: "/in", images: "/images.json", assets: "/assets", output: "/out/report.json", command: "/bin/manager",
		identityName: "probe", host: "127.0.0.1", metricsAddress: ":8080", healthAddress: ":8081",
		timeout: time.Minute, identityTTL: 2 * time.Minute, headerTimeout: time.Second, readinessInterval: time.Second}
}

func TestRunnerFlagsIncompleteRefusesEachMissingInput(t *testing.T) {
	if completeRunnerFlags().incomplete("ome", lockImage, lockRevision) {
		t.Fatal("a complete set of inputs was refused")
	}
	edits := map[string]func(f *runnerFlags){
		"root": func(f *runnerFlags) { f.root = "" }, "assets": func(f *runnerFlags) { f.assets = "" },
		"output": func(f *runnerFlags) { f.output = "" }, "command": func(f *runnerFlags) { f.command = "" },
		"identity name": func(f *runnerFlags) { f.identityName = "" }, "metrics address": func(f *runnerFlags) { f.metricsAddress = "" },
		"health address": func(f *runnerFlags) { f.healthAddress = "" }, "readiness interval": func(f *runnerFlags) { f.readinessInterval = 0 },
		"header timeout": func(f *runnerFlags) { f.headerTimeout = 0 }, "timeout": func(f *runnerFlags) { f.timeout = 0 },
		"identity lifetime equal to the timeout": func(f *runnerFlags) { f.identityTTL = f.timeout },
		"identity lifetime below the timeout":    func(f *runnerFlags) { f.identityTTL = f.timeout / 2 },
		"negative timeout":                       func(f *runnerFlags) { f.timeout = -time.Second },
		"negative readiness interval":            func(f *runnerFlags) { f.readinessInterval = -time.Second },
		"negative header timeout":                func(f *runnerFlags) { f.headerTimeout = -time.Second },
		"IPv6 loopback host":                     func(f *runnerFlags) { f.host = "::1" },
		"non-loopback host":                      func(f *runnerFlags) { f.host = "10.0.0.1" },
		"host name":                              func(f *runnerFlags) { f.host = "localhost" },
		"empty host":                             func(f *runnerFlags) { f.host = "" },
	}
	for name, edit := range edits {
		f := completeRunnerFlags()
		edit(&f)
		if !f.incomplete("ome", lockImage, lockRevision) {
			t.Errorf("%s: accepted", name)
		}
	}
	f := completeRunnerFlags()
	f.host = "127.0.0.2"
	if f.incomplete("ome", lockImage, lockRevision) {
		t.Error("a second IPv4 loopback address was refused")
	}
	for name, in := range map[string][3]string{
		"empty namespace":                       {"", lockImage, lockRevision},
		"image without a digest":                {"ome", "repo/ome:v1", lockRevision},
		"image with a short hash":               {"ome", "repo/ome@sha256:abc", lockRevision},
		"short revision":                        {"ome", lockImage, "abc"},
		"revision not hex":                      {"ome", lockImage, "g123456789"},
		"upper-case revision":                   {"ome", lockImage, strings.ToUpper(lockRevision)},
		"image with an upper-case digest":       {"ome", strings.ToUpper(lockImage), lockRevision},
		"upper-case letters in the digest":      {"ome", strings.Replace(lockImage, "abcdef", "ABCDEF", 1), lockRevision},
		"forty-one hexadecimal characters":      {"ome", lockImage, lockRevision + "a"},
		"revision longer than forty characters": {"ome", lockImage, lockRevision + "ab"},
	} {
		if !completeRunnerFlags().incomplete(in[0], in[1], in[2]) {
			t.Errorf("%s: accepted", name)
		}
	}
	if completeRunnerFlags().incomplete("ome", lockImage, lockRevision[:8]) {
		t.Error("an eight-character revision was refused")
	}
}

func TestRevisionAgreementNamesWhatTiesTheManagerToTheRevision(t *testing.T) {
	rev := lockRevision
	cases := []struct{ name, runner, embedded, want, wantErr string }{
		{"development runner without a logged commit", "", "", "development runner without embedded revision", ""},
		{"runner commit is a prefix of the revision", rev[:12], "", "matching embedded runner revision and immutable image digest", ""},
		{"runner commit equals the revision", rev, "", "matching embedded runner revision and immutable image digest", ""},
		{"runner commit differs", "ffffffffffff", "", "", "runner revision ffffffffffff does not match " + rev},
		{"logged commit is a prefix of the revision", "", rev[:10], "released revision tag, immutable digest, and matching embedded commit", ""},
		{"logged commit and runner commit both agree", rev[:12], rev[:10], "released revision tag, immutable digest, and matching embedded commit", ""},
		{"logged commit differs", "", "ffffffffff", "", `manager reports OME commit "ffffffffff"; expected ` + rev},
		{"logged commit extends the revision with non-hex characters", "", rev + "zz", "", `manager reports OME commit "` + rev + `zz"; expected ` + rev},
		{"logged commit shorter than eight characters", "", rev[:7], "", `manager reports OME commit "` + rev[:7] + `"; expected ` + rev},
		{"runner mismatch is reported before the log", "ffffffffffff", rev, "", "runner revision ffffffffffff does not match " + rev},
	}
	for _, c := range cases {
		got, err := revisionAgreement(c.runner, c.embedded, rev)
		if c.wantErr != "" {
			if err == nil || err.Error() != c.wantErr {
				t.Errorf("%s: err=%v want %q", c.name, err, c.wantErr)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s: got %q err=%v want %q", c.name, got, err, c.want)
		}
	}
}

func TestEmbeddedRevisionReadsTheFirstInitializingLine(t *testing.T) {
	log := "not json\n{\"msg\":\"other\",\"gitCommit\":\"aaaaaaaa\"}\n{\"msg\":\"Initializing\",\"gitCommit\":\"bbbbbbbb\"}\n{\"msg\":\"Initializing\",\"gitCommit\":\"cccccccc\"}\n"
	if got := embeddedRevision([]byte(log)); got != "bbbbbbbb" {
		t.Fatalf("embedded revision %q, want the first Initializing line's commit", got)
	}
	if got := embeddedRevision([]byte("{\"msg\":\"Initializing\"}\n")); got != "" {
		t.Fatalf("an Initializing line without a commit read %q", got)
	}
	if got := embeddedRevision(nil); got != "" {
		t.Fatalf("an empty log read %q", got)
	}
}

func TestManagerArgumentsAndEnvironment(t *testing.T) {
	f := completeRunnerFlags()
	want := []string{"--webhook", "--webhook-only", "--webhook-cert-dir=/certs", "--webhook-port=8443", "--metrics-bind-address=:8080", "--health-probe-addr=:8081", "--zap-encoder=json"}
	if got := managerArguments(f, "", "/certs", 8443); !reflect.DeepEqual(got, want) {
		t.Fatalf("member arguments %v, want %v", got, want)
	}
	wantCP := append(append([]string{}, want...), "--multicluster-role=control-plane", "--allow-exec-credentials=false", "--strict-split-plans", "--validate-control-plane-sources")
	if got := managerArguments(f, "control-plane", "/certs", 8443); !reflect.DeepEqual(got, wantCP) {
		t.Fatalf("control-plane arguments %v, want %v", got, wantCP)
	}
	t.Setenv("PATH", "/probe/bin")
	t.Setenv("TZ", "UTC")
	t.Setenv("EDITOR", "/probe/bin/ed")
	env := managerEnvironment("/k", "/t", "ome")
	if len(env) < 3 || env[0] != "KUBECONFIG=/k" || env[1] != "TMPDIR=/t" || env[2] != "POD_NAMESPACE=ome" {
		t.Fatalf("environment %v does not start with the kubeconfig, temp dir and namespace", env)
	}
	allowed := map[string]bool{"PATH": true, "SSL_CERT_FILE": true, "SSL_CERT_DIR": true, "LD_LIBRARY_PATH": true, "LANG": true, "TZ": true}
	seen := map[string]string{}
	for _, kv := range env[3:] {
		key, value, _ := strings.Cut(kv, "=")
		if !allowed[key] {
			t.Fatalf("environment carries %s, which the manager does not need", key)
		}
		seen[key] = value
	}
	if seen["PATH"] != "/probe/bin" || seen["TZ"] != "UTC" {
		t.Fatalf("environment %v does not carry the process PATH and TZ", env)
	}
}

func TestProxyReleasesItsPortWhenControlPlaneStartupFails(t *testing.T) {
	flags := completeRunnerFlags()
	flags.root = policyTestRoot(t)
	writeTestObjects(t, filepath.Join(flags.root, "proposed.yaml"))
	startupErr := errors.New("control plane startup failed")
	var queued net.Conn
	start := func(env *envtest.Environment) (*rest.Config, webhookConfigurations, error) {
		options := env.WebhookInstallOptions
		require.NotZero(t, options.LocalServingPort)
		address := net.JoinHostPort(options.LocalServingHost, strconv.Itoa(options.LocalServingPort))
		var err error
		queued, err = net.DialTimeout("tcp", address, flags.timeout)
		require.NoError(t, err)
		t.Cleanup(func() { _ = queued.Close() })
		return nil, webhookConfigurations{}, startupErr
	}
	require.ErrorIs(t, probeAdmissionWebhooks(flags, clusterPlan{}, "", start), startupErr)
	require.NoError(t, queued.SetReadDeadline(time.Now().Add(flags.headerTimeout)))
	var data [1]byte
	_, err := queued.Read(data[:])
	require.True(t, errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET), "queued connection after startup failed: %v", err)
}

func TestStartManagerReportsAManagerThatExited(t *testing.T) {
	dir := t.TempDir()
	falseCommand, err := exec.LookPath("false")
	if err != nil {
		t.Fatal(err)
	}
	f := completeRunnerFlags()
	f.command, f.output = falseCommand, filepath.Join(dir, "report.json")
	port, err := freeLoopbackPort("127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	exited, stop, err := startManager(context.Background(), f, "", dir, port, filepath.Join(dir, "kubeconfig"), dir, "ome")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if _, err := os.Stat(filepath.Join(dir, "manager.log")); err != nil {
		t.Fatalf("manager.log was not created beside the report: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err = awaitManagerReady(ctx, "127.0.0.1", port, nil, 20*time.Millisecond, exited)
	if err == nil || !strings.HasPrefix(err.Error(), "prebuilt manager exited: ") || !strings.HasSuffix(err.Error(), "; see manager.log") {
		t.Fatalf("a manager that exited was not reported: %v", err)
	}
}

func TestWriteReportAndFailedProbe(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "report.json")
	r := report{OMERevision: lockRevision, ManagerImage: lockImage, Results: []result{
		{Case: "c1", File: "InferenceService/ns/a", Allowed: true, Passed: true},
		{Case: "c2", File: "ServingRuntime/ns/b", Passed: false, Error: "denied"},
		{Case: "c3", File: "BaseModel/ns/c", Passed: false, Error: "also denied"},
	}}
	if err := writeReport(path, r.OMERevision, r); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(data), "}\n") {
		t.Fatalf("report does not end with a newline: %q", data[len(data)-4:])
	}
	var back report
	if err := json.Unmarshal(data, &back); err != nil || back.OMERevision != lockRevision || len(back.Results) != 3 || back.Results[1].Error != "denied" {
		t.Fatalf("report read back %+v err=%v", back, err)
	}
	if err := failedProbe(r.Results); err == nil || err.Error() != "unexpected admission result c2/ServingRuntime/ns/b: denied" {
		t.Fatalf("the first failed probe was not reported: %v", err)
	}
	if err := failedProbe(r.Results[:1]); err != nil {
		t.Fatalf("a run of passed probes reported %v", err)
	}
	if err := failedProbe(nil); err != nil {
		t.Fatalf("a run without probes reported %v", err)
	}
	if err := writeReport(filepath.Join(dir, "missing", "report.json"), lockRevision, r); err == nil {
		t.Fatal("a report path in a missing directory was accepted")
	}
}

func TestClusterImageReadsTheClusterEntry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "images.json")
	if err := os.WriteFile(path, []byte(`{"a":"img-a","b":""}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for cluster, want := range map[string]string{"a": "img-a", "b": "", "c": ""} {
		if got, err := clusterImage(path, cluster); err != nil || got != want {
			t.Errorf("cluster %s: image %q err=%v, want %q", cluster, got, err, want)
		}
	}
	if _, err := clusterImage(filepath.Join(dir, "absent.json"), "a"); err == nil {
		t.Error("an absent images file was accepted")
	}
	if err := os.WriteFile(path, []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterImage(path, "a"); err == nil {
		t.Error("a malformed images file was accepted")
	}
}
