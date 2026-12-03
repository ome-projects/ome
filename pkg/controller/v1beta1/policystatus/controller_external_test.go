package policystatus_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/autoscalerpolicy/render"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/autoscalerpolicy"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/policystatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/rolloutpolicy"
	policydigest "sigs.k8s.io/ome/pkg/rolloutpolicy"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Policy reconciliation publishes readiness and provider bindings.

// policyManager keeps the controller each policy kind registers so a test can run a single request.
type policyManager struct {
	ctrl.Manager
	store      client.Client
	controller reconcile.Reconciler
}

// Add makes the registered controller available without starting its watches.
func (m *policyManager) Add(r manager.Runnable) error {
	m.controller = r.(reconcile.Reconciler)
	return nil
}

func (m *policyManager) GetClient() client.Client { return m.store }

// GetScheme identifies the policy kind during registration.
func (m *policyManager) GetScheme() *runtime.Scheme { return m.store.Scheme() }

// GetCache leaves watches idle while the test issues requests directly.
func (*policyManager) GetCache() cache.Cache { return nil }

func (*policyManager) GetLogger() logr.Logger { return logr.Discard() }

// GetControllerOptions allows each test to register a fresh controller with the same name.
func (*policyManager) GetControllerOptions() config.Controller {
	return config.Controller{SkipNameValidation: ptr.To(true)}
}

type policyExample struct {
	unboundReason                                                         string
	unboundStatus                                                         metav1.ConditionStatus
	name, reference, readyReason, readyMessage, localMessage, configError string
	newPolicy                                                             func(t *testing.T, local bool) (client.Object, string)
	register                                                              func(ctrl.Manager, kubernetes.Interface, *controllerconfig.ConfigCache) error
	indexField                                                            string
	indexer                                                               client.IndexerFunc
}

// autoscalerExample names a metric provider unless the policy scales from local resource use.
func autoscalerExample(t *testing.T, local bool) (client.Object, string) {
	t.Helper()
	policy := &v1beta1.AutoscalerPolicy{Spec: v1beta1.AutoscalerPolicySpec{Class: v1beta1.AutoscalerHPA}}
	if !local {
		policy.Spec.Class = v1beta1.AutoscalerKEDA
		policy.Spec.Keda = &v1beta1.KedaPolicyTemplate{Triggers: []v1beta1.KedaTriggerTemplate{{
			Type: "prometheus", ProviderRef: &v1beta1.MetricProviderRef{Name: "metrics"},
			Metadata: map[string]string{"query": "requests", "threshold": "10", "ignoreNullValues": "false"},
		}}}
	}
	digest, err := render.PortableDigest(&policy.Spec)
	require.NoError(t, err)
	return policy, digest
}

// rolloutExample names a metric provider only when the rollout checks external metrics.
func rolloutExample(t *testing.T, local bool) (client.Object, string) {
	t.Helper()
	body := &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}}
	if !local {
		body.Prometheus = &v1beta1.AnalysisPrometheus{ProviderRef: &v1beta1.MetricProviderRef{Name: "metrics"}}
	}
	policy := &v1beta1.RolloutPolicy{Spec: v1beta1.RolloutPolicySpec{Canary: body}}
	digest, err := policydigest.PortableDigest(&policy.Spec)
	require.NoError(t, err)
	return policy, digest
}

// referenceService points two components and two groups at the policy, and one of each at another policy.
func referenceService(namespace string) *v1beta1.InferenceService {
	component := v1beta1.ComponentExtensionSpec{AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "shared"}}
	other := v1beta1.ComponentExtensionSpec{AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "other"}}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "service"}}
	service.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: component}
	service.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: component}
	service.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: other}
	service.Spec.Rollout = &v1beta1.RolloutSpec{}
	for _, name := range []string{"shared", "shared", "other"} {
		group := v1beta1.RolloutGroup{PolicyRef: &v1beta1.RolloutPolicyRef{Name: name}}
		service.Spec.Rollout.Groups = append(service.Spec.Rollout.Groups, group)
	}
	return service
}

// statusOf exposes the stored count under the name each policy kind gives it.
func statusOf(policy client.Object) policystatus.StatusFields {
	switch p := policy.(type) {
	case *v1beta1.AutoscalerPolicy:
		s := &p.Status
		return policystatus.StatusFields{ObservedGeneration: &s.ObservedGeneration, PortableDigest: &s.PortableDigest,
			Attached: &s.AttachedComponents, Conditions: &s.Conditions}
	case *v1beta1.RolloutPolicy:
		s := &p.Status
		return policystatus.StatusFields{ObservedGeneration: &s.ObservedGeneration, PortableDigest: &s.PortableDigest,
			Attached: &s.AttachedGroups, Conditions: &s.Conditions}
	default:
		panic(fmt.Sprintf("unexpected policy type %T", policy))
	}
}

type policyPass struct {
	name                          string
	missing, deleting, referenced bool
	local, configFails            bool
	publishedCount                *int32
	lifetime                      time.Duration
	failure                       fakeclient.Option
	cause                         error
	wantCalls, wantError          string
	wantResult                    ctrl.Result
	publish                       bool
}

// TestPolicyStatusPass checks both registered controllers against the same reads, writes and retry rules.
func TestPolicyStatusPass(t *testing.T) {
	for _, example := range policyExamples() {
		for _, pass := range policyPasses(example.configError) {
			t.Run(example.name+"/"+pass.name, func(t *testing.T) { pass.check(t, example) })
		}
	}
}

func policyExamples() []policyExample {
	const templatesValid = "templates validate and every referenced metric provider is bound"
	return []policyExample{
		{name: "AutoscalerPolicy", reference: "component",
			unboundStatus: metav1.ConditionFalse, unboundReason: v1beta1.AutoscalerPolicyReasonProviderUnknown, readyReason: "TemplatesValid",
			readyMessage: templatesValid, localMessage: templatesValid, configError: "load autoscalerPolicy config: configuration unavailable",
			newPolicy: autoscalerExample, register: autoscalerpolicy.SetupWithManager,
			indexField: autoscalerpolicy.PolicyRefIndexField, indexer: autoscalerpolicy.PolicyRefIndexer},
		{name: "RolloutPolicy", reference: "rollout group",
			unboundStatus: metav1.ConditionTrue, unboundReason: v1beta1.RolloutPolicyReasonProviderUnbound, readyReason: "BodyValid",
			readyMessage: "progression body passes plan validation and its metric provider is bound", localMessage: "progression body passes plan validation",
			configError: "configuration unavailable", newPolicy: rolloutExample, register: rolloutpolicy.SetupWithManager,
			indexField: rolloutpolicy.PolicyRefIndexField, indexer: rolloutpolicy.PolicyRefIndexer},
	}
}

func TestPolicyStatusPublishesAProviderBindingChange(t *testing.T) {
	for _, example := range policyExamples() {
		t.Run(example.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { example.checkBindingRemoval(t) })
		})
	}
}

func (example policyExample) checkBindingRemoval(t *testing.T) {
	t.Helper()
	const lifetime = 17 * time.Second
	pass := policyPass{referenced: true}
	policy, _ := pass.policies(t, example)
	store := pass.store(t, example, policy)
	var calls []string
	configuration := pass.configuration(&calls)
	writes := fakeclient.CountingWrites()
	registered := &policyManager{store: fakeclient.Wrap(t, store, writes)}
	require.NoError(t, example.register(registered, configuration, controllerconfig.NewConfigCache(lifetime)))

	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(policy)}
	bound := example.readinessAfterPass(t, registered.controller, store, request, lifetime)
	require.Equal(t, metav1.ConditionTrue, bound.Status)
	require.Equal(t, example.readyReason, bound.Reason)

	maps := configuration.CoreV1().ConfigMaps(constants.OMENamespace)
	providers, err := maps.Get(t.Context(), constants.InferenceServiceConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	providers.Data[controllerconfig.MetricProvidersConfigName] = "{}"
	_, err = maps.Update(t.Context(), providers, metav1.UpdateOptions{})
	require.NoError(t, err)
	time.Sleep(lifetime)

	unbound := example.readinessAfterPass(t, registered.controller, store, request, lifetime)
	require.Equal(t, example.unboundStatus, unbound.Status)
	require.Equal(t, example.unboundReason, unbound.Reason)
	require.Equal(t, 2, writes.Count())
}

func (example policyExample) readinessAfterPass(t *testing.T, controller reconcile.Reconciler, store client.Reader, request ctrl.Request, delay time.Duration) metav1.Condition {
	t.Helper()
	result, err := controller.Reconcile(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{RequeueAfter: delay}, result)
	stored, digest := example.newPolicy(t, false)
	require.NoError(t, store.Get(t.Context(), request.NamespacedName, stored))
	status := statusOf(stored)
	require.Equal(t, stored.GetGeneration(), *status.ObservedGeneration)
	require.Equal(t, digest, *status.PortableDigest)
	require.Equal(t, int32(2), *status.Attached)
	ready := apimeta.FindStatusCondition(*status.Conditions, "Ready")
	require.NotNil(t, ready)
	return *ready
}

// policyPasses lists when the controller should return its cache delay, retry immediately or return an error.
func policyPasses(configError string) []policyPass {
	const lifetime = 17 * time.Second
	delayed := ctrl.Result{RequeueAfter: lifetime}
	const allCalls = "get list config status"
	conflict := apierrors.NewConflict(schema.GroupResource{Group: "ome.io", Resource: "policies"}, "shared", errors.New("version changed"))
	policyReadError := errors.New("policy unavailable")
	serviceListError := errors.New("services unavailable")
	writeError := errors.New("write refused")
	return []policyPass{
		{name: "missing policy", missing: true, wantCalls: "get"},
		{name: "failed policy read", failure: fakeclient.FailingVerb(fakeclient.Get, 1, policyReadError), cause: policyReadError, wantCalls: "get", wantError: "policy unavailable"},
		{name: "deleting policy still reports use", deleting: true, referenced: true, lifetime: lifetime, wantCalls: allCalls, wantResult: delayed, publish: true},
		{name: "failed service list", failure: fakeclient.FailingVerb(fakeclient.List, 1, serviceListError), cause: serviceListError,
			wantCalls: "get list", wantError: "list the InferenceServices that reference policy team-a/shared: services unavailable"},
		{name: "no references", lifetime: lifetime, wantCalls: allCalls, wantResult: delayed, publish: true},
		{name: "two references from one service", referenced: true, lifetime: lifetime, wantCalls: allCalls, wantResult: delayed, publish: true},
		{name: "failed configuration read", configFails: true, cause: errors.New("configuration unavailable"), lifetime: lifetime, wantCalls: "get list config", wantError: configError},
		{name: "unchanged status keeps the delay", publishedCount: ptr.To(int32(2)), referenced: true, lifetime: lifetime, wantCalls: "get list config", wantResult: delayed},
		{name: "only the count differs", publishedCount: ptr.To(int32(1)), referenced: true, lifetime: lifetime, wantCalls: allCalls, wantResult: delayed},
		{name: "policy without a provider skips configuration", local: true, lifetime: lifetime, wantCalls: "get list status", publish: true},
		{name: "zero cache lifetime", wantCalls: allCalls, publish: true},
		{name: "negative cache lifetime", lifetime: -time.Second, wantCalls: allCalls, publish: true},
		{name: "conflict requests a retry", lifetime: lifetime, failure: fakeclient.FailingVerb(fakeclient.StatusUpdate, 1, conflict),
			wantCalls: allCalls, wantResult: ctrl.Result{Requeue: true}},
		{name: "failed status write drops the delay", lifetime: lifetime,
			failure: fakeclient.FailingVerb(fakeclient.StatusUpdate, 1, writeError), cause: writeError, wantCalls: allCalls, wantError: "write refused"},
	}
}

// policies prepares a prior status that must survive errors and the status expected after this pass.
func (p policyPass) policies(t *testing.T, example policyExample) (client.Object, client.Object) {
	t.Helper()
	policy, digest := example.newPolicy(t, p.local)
	policy.SetNamespace("team-a")
	policy.SetName("shared")
	policy.SetGeneration(4)
	past := metav1.NewTime(time.Unix(1, 0).UTC())
	if p.deleting {
		policy.SetFinalizers([]string{"example.com/cleanup"})
		policy.SetDeletionTimestamp(&past)
	}
	status := statusOf(policy)
	*status.PortableDigest, *status.ObservedGeneration, *status.Attached = "older", 3, 1
	*status.Conditions = []metav1.Condition{{Type: "Reviewed", Status: metav1.ConditionTrue, Reason: "Checked", LastTransitionTime: past}}
	want := policy.DeepCopyObject().(client.Object)
	if p.publish || p.publishedCount != nil {
		p.expectPublished(want, example, digest)
	}
	if p.publishedCount != nil {
		conditions := *statusOf(want).Conditions
		for i := range conditions {
			conditions[i].LastTransitionTime = past
		}
		policy = want.DeepCopyObject().(client.Object)
		*statusOf(policy).Attached = *p.publishedCount
	}
	return policy, want
}

// expectPublished describes the two conditions the operator sees beside the reference count.
func (p policyPass) expectPublished(policy client.Object, example policyExample, digest string) {
	status := statusOf(policy)
	*status.PortableDigest, *status.ObservedGeneration, *status.Attached = digest, 4, 0
	ready := metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: example.readyReason, Message: example.readyMessage, ObservedGeneration: 4}
	if p.local {
		ready.Message = example.localMessage
	}
	inUse := metav1.Condition{Type: "InUse", Status: metav1.ConditionFalse, Reason: "NoConsumers",
		Message: "no " + example.reference + " references this policy", ObservedGeneration: 4}
	if p.referenced {
		*status.Attached = 2
		inUse.Status, inUse.Reason = metav1.ConditionTrue, "Attached"
		inUse.Message = "2 " + example.reference + "(s) reference this policy"
	}
	*status.Conditions = append(*status.Conditions, ready, inUse)
}

// store exposes matching and unrelated services through the same field index the manager uses.
func (p policyPass) store(t *testing.T, example policyExample, policy client.Object) client.WithWatch {
	t.Helper()
	options := []fakeclient.Option{
		fakeclient.WithStatusSubresource(policy), fakeclient.WithObjects(referenceService("team-b")),
		fakeclient.WithIndex(&v1beta1.InferenceService{}, example.indexField, example.indexer),
	}
	if !p.missing {
		options = append(options, fakeclient.WithObjects(policy))
	}
	if p.referenced {
		options = append(options, fakeclient.WithObjects(referenceService(policy.GetNamespace())))
	}
	return fakeclient.New(t, options...)
}

// observeCalls records attempted operations, including a read or write the API refuses.
func observeCalls(t *testing.T, key client.ObjectKey, index string, calls *[]string) interceptor.Funcs {
	t.Helper()
	return interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, requested client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			*calls = append(*calls, "get")
			require.Equal(t, key, requested)
			return c.Get(ctx, requested, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			*calls = append(*calls, "list")
			options := (&client.ListOptions{}).ApplyOptions(opts)
			require.Equal(t, key.Namespace, options.Namespace)
			require.Equal(t, index+"="+key.Name, fmt.Sprint(options.FieldSelector))
			return c.List(ctx, list, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			*calls = append(*calls, name)
			require.Equal(t, key, client.ObjectKeyFromObject(obj))
			return c.SubResource(name).Update(ctx, obj, opts...)
		},
	}
}

// configuration serves the bound provider or refuses the read after recording it.
func (p policyPass) configuration(calls *[]string) kubernetes.Interface {
	clientset := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data:       map[string]string{controllerconfig.MetricProvidersConfigName: `{"metrics":{"serverAddress":"http://metrics.example.com"}}`},
	})
	clientset.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		*calls = append(*calls, "config")
		if p.configFails {
			return true, nil, p.cause
		}
		return false, nil, nil
	})
	return clientset
}

// check runs one request and checks what a separate reader sees in the store.
func (p policyPass) check(t *testing.T, example policyExample) {
	t.Helper()
	policy, want := p.policies(t, example)
	store := p.store(t, example, policy)
	view := store
	if p.failure != nil {
		view = fakeclient.Wrap(t, store, p.failure)
	}
	var calls []string
	writes := fakeclient.CountingWrites()
	key := client.ObjectKeyFromObject(policy)
	hooks := observeCalls(t, key, example.indexField, &calls)
	m := &policyManager{store: fakeclient.Wrap(t, view, writes, fakeclient.WithInterceptors(hooks))}
	require.NoError(t, example.register(m, p.configuration(&calls), controllerconfig.NewConfigCache(p.lifetime)))
	start := time.Now().Truncate(time.Second)
	result, err := m.controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	if p.wantError == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, p.wantError)
		require.ErrorIs(t, err, p.cause)
	}
	require.Equal(t, p.wantResult, result)
	require.Equal(t, p.wantCalls, strings.Join(calls, " "))
	require.Equal(t, strings.Count(p.wantCalls, "status"), writes.Count())
	p.checkStored(t, store, example, want, start)
}

// checkStored reads into a fresh object so earlier values cannot mask a missing status field.
func (p policyPass) checkStored(t *testing.T, store client.Reader, example policyExample, want client.Object, start time.Time) {
	t.Helper()
	got, _ := example.newPolicy(t, p.local)
	err := store.Get(t.Context(), client.ObjectKeyFromObject(want), got)
	if p.missing {
		require.True(t, apierrors.IsNotFound(err))
		return
	}
	require.NoError(t, err)
	checkStoredStatus(t, statusOf(want), statusOf(got), start)
}

// checkStoredStatus compares all fields and requires each new transition to fall within this pass.
func checkStoredStatus(t *testing.T, want, got policystatus.StatusFields, start time.Time) {
	t.Helper()
	require.Len(t, *got.Conditions, len(*want.Conditions))
	for i := range *want.Conditions {
		expected := &(*want.Conditions)[i]
		if expected.LastTransitionTime.IsZero() {
			observed := (*got.Conditions)[i].LastTransitionTime
			require.WithinRange(t, observed.Time, start, time.Now())
			expected.LastTransitionTime = observed
		}
	}
	require.Empty(t, cmp.Diff(want, got))
}
