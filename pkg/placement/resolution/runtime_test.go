package resolution

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/runtimeinheritance"
	"sigs.k8s.io/ome/pkg/runtimerevision"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestResolveMemberRuntimeInheritanceLimit(t *testing.T) {
	f := newRuntimeFixture()
	parent := f.runtime.DeepCopy()
	parent.Name, parent.UID = "parent", "parent-uid"
	f.runtime.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: parent.Name}
	configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: constants.InferenceServiceConfigMapName, Namespace: f.namespace, UID: "settings",
	}, Data: map[string]string{controllerconfig.ServingRuntimeConfigName: `{"inheritMaxDepth":1}`}}
	f.extra = append(f.extra, parent, configMap)
	cl := fixtureClient(t, f)
	resolver := Resolver{Client: cl, OperatorNamespace: f.namespace}
	_, err := resolver.Resolve(t.Context(), f.service, nil)
	var depthError *runtimeinheritance.MaxDepthExceededError
	if !errors.As(err, &depthError) || depthError.MaxDepth != 1 {
		t.Fatalf("expected the member's limit of one runtime, got %v", err)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(configMap), configMap); err != nil {
		t.Fatal(err)
	}
	configMap.Data[controllerconfig.ServingRuntimeConfigName] = `{"inheritMaxDepth":2}`
	if err := cl.Update(t.Context(), configMap); err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.Resolve(t.Context(), f.service, nil); err != nil {
		t.Fatalf("two runtimes fit the member's configured depth of two: %v", err)
	}
}

func TestMemberRuntimeNeedsItsNamespaceForInheritedSettings(t *testing.T) {
	f := newRuntimeFixture()
	parent := f.runtime.DeepCopy()
	parent.Name, parent.UID = "parent", "parent-uid"
	f.runtime.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: parent.Name}
	f.service.Spec.DeploymentMode = ptr.To(constants.OMENative)
	f.model()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: constants.InferenceServiceConfigMapName, Namespace: f.namespace, UID: "settings",
	}, Data: map[string]string{controllerconfig.ServingRuntimeConfigName: `{"inheritMaxDepth":1}`}}
	f.extra = append(f.extra, parent, cm)
	cl := fixtureClient(t, f)
	member := Resolver{Client: cl, OperatorNamespace: f.namespace}
	var depthError *runtimeinheritance.MaxDepthExceededError
	if _, err := member.ResolveNative(t.Context(), f.service, nil); !errors.As(err, &depthError) {
		t.Fatalf("expected the member to refuse two runtimes at depth one, got %v", err)
	}
	for _, mode := range []string{"explicit", "automatic"} {
		t.Run(mode, func(t *testing.T) {
			service := f.service.DeepCopy()
			if mode == "automatic" {
				service.Spec.Runtime = nil
			}
			placement := Resolver{Client: cl}
			got, err := placement.ResolveNative(t.Context(), service, nil)
			if got != nil || err == nil || !strings.Contains(err.Error(), "member operator namespace") {
				t.Fatalf("expected the missing namespace to prevent placement, got runtime=%t, err=%v", got != nil, err)
			}
		})
	}
}

func TestResolveRuntime(t *testing.T) {
	for _, tt := range []struct {
		name          string
		edit          func(*testing.T, *runtimeFixture)
		wantImage     string
		wantNamespace bool
		wantErr       bool
	}{
		{name: "live runtime fills declared components", wantImage: "example:v1"},
		{name: "runtime parent supplies components", edit: func(_ *testing.T, f *runtimeFixture) {
			parent := f.runtime.DeepCopy()
			parent.Name, parent.UID = "parent", "parent-uid"
			f.extra = append(f.extra, parent)
			f.runtime.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: parent.Name}
			f.runtime.Spec.DecoderConfig, f.runtime.Spec.RouterConfig = nil, nil
		}, wantImage: "example:v1"},
		{name: "explicit namespaced runtime wins scope", edit: func(_ *testing.T, f *runtimeFixture) {
			f.namespaced()
			f.service.Spec.Runtime.Kind = ptr.To(runtimeselector.KindServingRuntime)
		}, wantImage: "example:local", wantNamespace: true},
		{name: "cluster scope takes precedence", edit: func(_ *testing.T, f *runtimeFixture) { f.namespaced() }, wantImage: "example:v1"},
		{name: "unspecified scope prefers namespaced runtime", edit: func(_ *testing.T, f *runtimeFixture) {
			f.namespaced()
			f.service.Spec.Runtime.Kind = nil
		}, wantImage: "example:local", wantNamespace: true},
		{name: "live cluster scope permits namespaced fallback", edit: func(_ *testing.T, f *runtimeFixture) {
			f.namespaced()
			f.runtime = nil
		}, wantImage: "example:local", wantNamespace: true},
		{name: "explicit namespaced scope cannot fall back", edit: func(_ *testing.T, f *runtimeFixture) {
			f.service.Spec.Runtime.Kind = ptr.To(runtimeselector.KindServingRuntime)
		}, wantErr: true},
		{name: "automatic selection uses member model and catalog", edit: func(_ *testing.T, f *runtimeFixture) {
			f.model()
			f.service.Spec.Runtime = nil
		}, wantImage: "example:v1"},
		{name: "automatic selection prefers namespaced candidate", edit: func(_ *testing.T, f *runtimeFixture) {
			f.model()
			f.namespaced()
			f.service.Spec.Runtime = nil
		}, wantImage: "example:local", wantNamespace: true},
		{name: "automatic selection without matches holds", edit: func(_ *testing.T, f *runtimeFixture) {
			f.model()
			f.service.Spec.Runtime = nil
			f.runtime.Spec.SupportedModelFormats = nil
		}, wantErr: true},
		{name: "explicit runtime accepts declared format mismatch", edit: func(_ *testing.T, f *runtimeFixture) {
			f.model()
			f.runtime.Spec.SupportedModelFormats = nil
		}, wantImage: "example:v1"},
		{name: "disabled model holds", edit: func(_ *testing.T, f *runtimeFixture) { f.model().Spec.Disabled = ptr.To(true) }, wantErr: true},
		{name: "malformed model holds", edit: func(_ *testing.T, f *runtimeFixture) { f.model().Spec.ModelFormat.Name = "" }, wantErr: true},
		{name: "missing model holds", edit: func(_ *testing.T, f *runtimeFixture) { f.service.Spec.Model = &v1beta1.ModelRef{Name: "missing"} }, wantErr: true},
		{name: "unready sharded model holds", edit: func(_ *testing.T, f *runtimeFixture) { model := f.sharded(); model.Status.Conditions = nil }, wantErr: true},
		{name: "stale sharded readiness holds", edit: func(_ *testing.T, f *runtimeFixture) { model := f.sharded(); model.Generation++ }, wantErr: true},
		{name: "initial pin predicts live without writes", edit: func(_ *testing.T, f *runtimeFixture) { f.service.Spec.Runtime.AutoSync = ptr.To(false) }, wantImage: "example:v1"},
		{name: "initial pin without live source holds", edit: func(_ *testing.T, f *runtimeFixture) {
			f.service.Spec.Runtime.AutoSync = ptr.To(false)
			f.runtime = nil
		}, wantErr: true},
		{name: "source pin status does not seed member pin", edit: func(_ *testing.T, f *runtimeFixture) {
			f.service.Spec.Runtime.AutoSync = ptr.To(false)
			f.service.Status.PinnedRevisionName = "source-only-pin"
		}, wantImage: "example:v1"},
		{name: "initial pin without declared scope uses cluster runtime", edit: func(_ *testing.T, f *runtimeFixture) {
			f.service.Spec.Runtime.AutoSync = ptr.To(false)
			f.service.Spec.Runtime.Kind = nil
		}, wantImage: "example:v1"},
		{name: "initial pin with ambiguous fallback scope holds", edit: func(_ *testing.T, f *runtimeFixture) {
			f.service.Spec.Runtime.AutoSync = ptr.To(false)
			f.namespaced()
			f.runtime = nil
		}, wantErr: true},
		{name: "initial pin with unknown kind holds", edit: func(_ *testing.T, f *runtimeFixture) {
			f.service.Spec.Runtime.AutoSync = ptr.To(false)
			f.service.Spec.Runtime.Kind = ptr.To("UnknownRuntime")
		}, wantErr: true},
		{name: "explicit pin overrides changed live runtime", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, true)
			f.runtime.Spec.EngineConfig.Runner.Image = "example:v2"
		}, wantImage: "example:v1"},
		{name: "enabled pin survives disabled live runtime", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, true)
			f.runtime.Spec.Disabled = ptr.To(true)
		}, wantImage: "example:v1"},
		{name: "disabled pin holds", edit: func(t *testing.T, f *runtimeFixture) {
			f.runtime.Spec.Disabled = ptr.To(true)
			f.pin(t, true)
			f.runtime.Spec.Disabled = nil
		}, wantErr: true},
		{name: "standing pin agrees with live runtime", edit: func(t *testing.T, f *runtimeFixture) { f.pin(t, false) }, wantImage: "example:v1"},
		{name: "standing pin survives source removal", edit: func(t *testing.T, f *runtimeFixture) { f.pin(t, false); f.runtime = nil }, wantImage: "example:v1"},
		{name: "unacknowledged pin drift holds", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, false)
			f.runtime.Spec.EngineConfig.Runner.Image = "example:v2"
		}, wantErr: true},
		{name: "consumed sync token cannot advance pin", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, false)
			f.runtime.Spec.EngineConfig.Runner.Image = "example:v2"
			f.service.Annotations = map[string]string{constants.RuntimeSyncAnnotationKey: "sync-a"}
			f.standing.Status.LastRuntimeSyncToken = "sync-a"
		}, wantErr: true},
		{name: "sync acknowledgement advances predicted runtime", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, false)
			f.runtime.Spec.EngineConfig.Runner.Image = "example:v2"
			f.service.Annotations = map[string]string{constants.RuntimeSyncAnnotationKey: "sync-a"}
		}, wantImage: "example:v2"},
		{name: "unconfigured revision namespace holds", edit: func(t *testing.T, f *runtimeFixture) { f.pin(t, true); f.namespace = "" }, wantErr: true},
		{name: "foreign revision holds", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, true).Labels[constants.RuntimeRevisionOfLabelKey] = "another-runtime"
		}, wantErr: true},
		{name: "unidentified revision scope holds", edit: func(t *testing.T, f *runtimeFixture) {
			delete(f.pin(t, true).Labels, constants.RuntimeRevisionOfKindLabelKey)
		}, wantErr: true},
		{name: "missing revision holds", edit: func(t *testing.T, f *runtimeFixture) { f.pin(t, true); f.extra = nil }, wantErr: true},
		{name: "malformed revision holds", edit: func(t *testing.T, f *runtimeFixture) { f.pin(t, true).Data.Raw = []byte("{") }, wantErr: true},
		{name: "cluster revision carrying namespace holds", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, true).Labels[constants.RuntimeRevisionOfNamespaceLabelKey] = f.service.Namespace
		}, wantErr: true},
		{name: "deleted source does not permit revision scope mismatch", edit: func(t *testing.T, f *runtimeFixture) {
			f.pin(t, true)
			f.service.Spec.Runtime.Kind = ptr.To(runtimeselector.KindServingRuntime)
			f.runtime = nil
		}, wantErr: true},
		{name: "namespaced pin preserves its scope", edit: func(t *testing.T, f *runtimeFixture) {
			f.namespaced().Spec = *f.runtime.Spec.DeepCopy()
			rev := f.pin(t, true)
			rev.Labels[constants.RuntimeRevisionOfKindLabelKey] = runtimeselector.KindServingRuntime
			rev.Labels[constants.RuntimeRevisionOfNamespaceLabelKey] = f.service.Namespace
			f.service.Spec.Runtime.Kind = ptr.To(runtimeselector.KindServingRuntime)
		}, wantImage: "example:v1", wantNamespace: true},
		{name: "foreign namespaced pin holds", edit: func(t *testing.T, f *runtimeFixture) {
			rev := f.pin(t, true)
			rev.Labels[constants.RuntimeRevisionOfKindLabelKey] = runtimeselector.KindServingRuntime
			rev.Labels[constants.RuntimeRevisionOfNamespaceLabelKey] = "another-team"
			f.service.Spec.Runtime.Kind = ptr.To(runtimeselector.KindServingRuntime)
			f.runtime = nil
		}, wantErr: true},
		{name: "missing parent holds", edit: func(_ *testing.T, f *runtimeFixture) {
			f.runtime.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: "missing"}
		}, wantErr: true},
		{name: "inheritance cycle holds", edit: func(_ *testing.T, f *runtimeFixture) {
			f.runtime.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: f.runtime.Name}
		}, wantErr: true},
		{name: "disabled runtime holds", edit: func(_ *testing.T, f *runtimeFixture) { f.runtime.Spec.Disabled = ptr.To(true) }, wantErr: true},
		{name: "missing runtime holds", edit: func(_ *testing.T, f *runtimeFixture) { f.runtime = nil }, wantErr: true},
		{name: "unidentified runtime holds", edit: func(_ *testing.T, f *runtimeFixture) { f.runtime.UID = "" }, wantErr: true},
		{name: "missing runtime and model holds", edit: func(_ *testing.T, f *runtimeFixture) { f.service.Spec.Runtime = nil }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuntimeFixture()
			if tt.edit != nil {
				tt.edit(t, &f)
			}
			writes := fakeclient.CountingWrites()
			c := fixtureClient(t, f, writes)
			before, previous := f.service.DeepCopy(), f.standing.DeepCopy()
			got, err := (Resolver{Client: c, OperatorNamespace: f.namespace}).Resolve(t.Context(), f.service, f.standing)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("%s: %v", diff, err)
			}
			if diff := cmp.Diff(before, f.service); diff != "" {
				t.Errorf("desired service changed:\n%s", diff)
			}
			if diff := cmp.Diff(previous, f.standing); diff != "" {
				t.Errorf("standing service changed:\n%s", diff)
			}
			if diff := cmp.Diff(0, writes.Count()); diff != "" {
				t.Errorf("read-only resolver wrote:\n%s", diff)
			}
			if tt.wantErr {
				if got != nil {
					t.Fatal("unresolved runtime returned authority")
				}
				return
			}
			if diff := cmp.Diff(tt.wantImage, got.Engine.Runner.Image); diff != "" {
				t.Error(diff)
			}
			if diff := cmp.Diff(!tt.wantNamespace, got.IsCluster); diff != "" {
				t.Error(diff)
			}
			if diff := cmp.Diff([]v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}, declaredComponents(got)); diff != "" {
				t.Error(diff)
			}
			if diff := cmp.Diff([]int{2, 8, 4, 8, 1}, []int{*got.Engine.MinReplicas, got.Engine.MaxReplicas, *got.Decoder.MinReplicas, got.Decoder.MaxReplicas, *got.Router.MinReplicas}); diff != "" {
				t.Errorf("runtime inheritance or source override lost:\n%s", diff)
			}
			wantHash, _, err := runtimerevision.Hash(got.Spec)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(wantHash, got.Hash); diff != "" {
				t.Error(diff)
			}
			if err := got.Check(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// declaredComponents lists the roles a resolved runtime carries, in role order.
func declaredComponents(r *Runtime) []v1beta1.ComponentType {
	var out []v1beta1.ComponentType
	if r.Engine != nil {
		out = append(out, v1beta1.EngineComponent)
	}
	if r.Decoder != nil {
		out = append(out, v1beta1.DecoderComponent)
	}
	if r.Router != nil {
		out = append(out, v1beta1.RouterComponent)
	}
	return out
}

// Member resolution distinguishes status updates from changes to its inputs.

func TestMemberRuntimeInputChanges(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*v1beta1.InferenceService)
		wantErr bool
	}{
		{name: "status observation", edit: func(s *v1beta1.InferenceService) { s.Status.ObservedGeneration++ }},
		{name: "managed field bookkeeping", edit: func(s *v1beta1.InferenceService) {
			s.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "status-writer", Time: ptr.To(metav1.Now())}}
		}},
		{name: "runtime pin", edit: func(s *v1beta1.InferenceService) { s.Status.PinnedRevisionName = "replacement-pin" }, wantErr: true},
		{name: "runtime sync token", edit: func(s *v1beta1.InferenceService) { s.Status.LastRuntimeSyncToken = "acknowledged" }, wantErr: true},
		{name: "spec floor", edit: func(s *v1beta1.InferenceService) { s.Spec.Engine.MinReplicas = ptr.To(7) }, wantErr: true},
		{name: "generation", edit: func(s *v1beta1.InferenceService) { s.Generation++ }, wantErr: true},
		{name: "labels", edit: func(s *v1beta1.InferenceService) { s.Labels = map[string]string{"selected": "changed"} }, wantErr: true},
		{name: "annotations", edit: func(s *v1beta1.InferenceService) {
			s.Annotations = map[string]string{constants.RuntimeSyncAnnotationKey: "advance"}
		}, wantErr: true},
		{name: "ownership", edit: func(s *v1beta1.InferenceService) { s.OwnerReferences = []metav1.OwnerReference{{UID: "other-owner"}} }, wantErr: true},
		{name: "replacement", edit: func(s *v1beta1.InferenceService) { s.UID = "replacement" }, wantErr: true},
		{name: "deletion", edit: func(s *v1beta1.InferenceService) { s.DeletionTimestamp = ptr.To(metav1.Now()) }, wantErr: true},
		{name: "missing UID", edit: func(s *v1beta1.InferenceService) { s.UID = "" }, wantErr: true},
		{name: "missing resource version", edit: func(s *v1beta1.InferenceService) { s.ResourceVersion = "" }, wantErr: true},
	} {
		for _, phase := range []string{"during resolution", "after resolution"} {
			t.Run(tt.name+"/"+phase, func(t *testing.T) {
				f := newRuntimeFixture()
				f.pin(t, false)
				calls, checking := 0, false
				cl := fixtureClient(t, f, fakeclient.EditedRead(func(member *v1beta1.InferenceService) {
					calls++
					if (phase == "during resolution" && calls > 1) || checking {
						member.ResourceVersion = strconv.Itoa(calls + 1)
						tt.edit(member)
					}
				}))
				resolved, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).Resolve(t.Context(), f.service, f.standing)
				if phase == "after resolution" {
					if err != nil {
						t.Fatal(err)
					}
					checking = true
					err = resolved.Check(t.Context())
				}
				if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
					t.Fatalf("runtime input check (-want +got):\n%s\n%v", diff, err)
				}
			})
		}
	}
}

// Runtime resolution checks that each dependency still matches the observed inputs.

func TestResolveStandingIdentity(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*testing.T, *runtimeFixture, client.Client)
		wantErr bool
	}{
		{name: "identified standing member"},
		{name: "read live pin rather than caller status", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) {
			f.standing.Status.PinnedRevisionName = "caller-only-pin"
		}},
		{name: "unexpected existing member", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing = nil }, wantErr: true},
		{name: "different member name", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing.Name = "another" }, wantErr: true},
		{name: "different member namespace", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing.Namespace = "team-b" }, wantErr: true},
		{name: "missing member UID", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing.UID = "" }, wantErr: true},
		{name: "missing member version", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing.ResourceVersion = "" }, wantErr: true},
		{name: "different version with unchanged inputs", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing.ResourceVersion = "earlier" }},
		{name: "stale member spec", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) { f.standing.Spec.Engine.MinReplicas = ptr.To(7) }, wantErr: true},
		{name: "stale member labels", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) {
			f.standing.Labels = map[string]string{"selected": "earlier"}
		}, wantErr: true},
		{name: "stale member annotation", edit: func(_ *testing.T, f *runtimeFixture, _ client.Client) {
			f.standing.Annotations = map[string]string{constants.RuntimeSyncAnnotationKey: "earlier"}
		}, wantErr: true},
		{name: "member disappeared", edit: func(t *testing.T, f *runtimeFixture, cl client.Client) {
			if err := cl.Delete(t.Context(), f.standing); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true},
		{name: "member recreated", edit: func(t *testing.T, f *runtimeFixture, cl client.Client) {
			if err := cl.Delete(t.Context(), f.standing); err != nil {
				t.Fatal(err)
			}
			other := f.standing.DeepCopy()
			other.UID, other.ResourceVersion = "replacement", ""
			if err := cl.Create(t.Context(), other); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuntimeFixture()
			f.pin(t, false)
			cl := fixtureClient(t, f)
			if tt.edit != nil {
				tt.edit(t, &f, cl)
			}
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).Resolve(t.Context(), f.service, f.standing)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("standing identity (-want +got):\n%s\n%v", diff, err)
			}
			if tt.wantErr {
				if got != nil {
					t.Fatal("unverified standing member returned a resolution")
				}
			} else if diff := cmp.Diff("example:v1", got.Engine.Runner.Image); diff != "" {
				t.Error(diff)
			}
		})
	}
}

func TestResolveDeclaredComponents(t *testing.T) {
	for _, tt := range []struct {
		name string
		want []v1beta1.ComponentType
	}{
		{name: "none"},
		{name: "engine", want: []v1beta1.ComponentType{v1beta1.EngineComponent}},
		{name: "decoder", want: []v1beta1.ComponentType{v1beta1.DecoderComponent}},
		{name: "router", want: []v1beta1.ComponentType{v1beta1.RouterComponent}},
		{name: "engine and decoder", want: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}},
		{name: "all", want: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuntimeFixture()
			f.service.Spec.Engine, f.service.Spec.Decoder, f.service.Spec.Router = nil, nil, nil
			for _, component := range tt.want {
				switch component {
				case v1beta1.EngineComponent:
					f.service.Spec.Engine = &v1beta1.EngineSpec{}
				case v1beta1.DecoderComponent:
					f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
				case v1beta1.RouterComponent:
					f.service.Spec.Router = &v1beta1.RouterSpec{}
				}
			}
			got, err := (Resolver{Client: fixtureClient(t, f)}).Resolve(t.Context(), f.service, nil)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, declaredComponents(got)); diff != "" {
				t.Errorf("runtime created an undeclared component:\n%s", diff)
			}
		})
	}
}

func TestRuntimeResolutionDependencyCheck(t *testing.T) {
	for _, tt := range []struct {
		name  string
		setup func(*testing.T, *runtimeFixture) client.Object
	}{
		{name: "runtime", setup: func(_ *testing.T, f *runtimeFixture) client.Object { return f.runtime }},
		{name: "runtime parent", setup: func(_ *testing.T, f *runtimeFixture) client.Object {
			parent := f.runtime.DeepCopy()
			parent.Name, parent.UID = "parent", "parent-uid"
			f.runtime.Annotations = map[string]string{constants.RuntimeInheritFromAnnotationKey: parent.Name}
			f.extra = append(f.extra, parent)
			return parent
		}},
		{name: "model", setup: func(_ *testing.T, f *runtimeFixture) client.Object { return f.model() }},
		{name: "revision", setup: func(t *testing.T, f *runtimeFixture) client.Object { return f.pin(t, true) }},
		{name: "standing member", setup: func(t *testing.T, f *runtimeFixture) client.Object { f.pin(t, false); return f.standing }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuntimeFixture()
			dependency := tt.setup(t, &f)
			cl := fixtureClient(t, f)
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).Resolve(t.Context(), f.service, f.standing)
			if err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(dependency), dependency); err != nil {
				t.Fatal(err)
			}
			dependency.SetAnnotations(map[string]string{"changed": "true"})
			if err := cl.Update(t.Context(), dependency); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(true, got.Check(t.Context()) != nil); diff != "" {
				t.Errorf("changed dependency accepted:\n%s", diff)
			}
		})
	}
}

func TestResolveDependencyAdditions(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prepare func(*runtimeFixture) client.Object
		wantErr bool
	}{
		{name: "namespaced model shadows cluster model", prepare: func(f *runtimeFixture) client.Object {
			model := f.model()
			return &v1beta1.BaseModel{ObjectMeta: metav1.ObjectMeta{Name: model.Name, Namespace: f.service.Namespace, UID: "namespaced-model"}, Spec: *model.Spec.DeepCopy()}
		}, wantErr: true},
		{name: "namespaced runtime shadows cluster runtime", prepare: func(f *runtimeFixture) client.Object {
			f.service.Spec.Runtime.Kind = nil
			local := f.namespaced()
			f.extra = nil
			return local
		}, wantErr: true},
		{name: "automatic catalog gains namespaced candidate", prepare: func(f *runtimeFixture) client.Object {
			f.model()
			f.service.Spec.Runtime = nil
			local := f.namespaced()
			f.extra = f.extra[:1]
			return local
		}, wantErr: true},
		{name: "other namespace does not change automatic catalog", prepare: func(f *runtimeFixture) client.Object {
			f.model()
			f.service.Spec.Runtime = nil
			local := f.namespaced()
			local.Namespace = "team-b"
			f.extra = f.extra[:1]
			return local
		}},
		{name: "member service appears", prepare: func(f *runtimeFixture) client.Object { return f.service.DeepCopy() }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuntimeFixture()
			addition := tt.prepare(&f)
			cl := fixtureClient(t, f)
			got, err := (Resolver{Client: cl}).Resolve(t.Context(), f.service, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := cl.Create(t.Context(), addition); err != nil {
				t.Fatal(err)
			}
			err = got.Check(t.Context())
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Errorf("dependency addition:\n%s\n%v", diff, err)
			}
		})
	}
}

func TestResolveReadErrors(t *testing.T) {
	for _, target := range []string{"member", "model", "runtime", "catalog", "revision"} {
		t.Run(target, func(t *testing.T) {
			f := newRuntimeFixture()
			var kinds []any
			switch target {
			case "member":
				kinds = []any{&v1beta1.InferenceService{}}
			case "model":
				f.model()
				kinds = []any{&v1beta1.BaseModel{}, &v1beta1.ClusterBaseModel{}}
			case "runtime":
				f.service.Spec.Runtime.AutoSync = ptr.To(false)
				kinds = []any{&v1beta1.ServingRuntime{}, &v1beta1.ClusterServingRuntime{}}
			case "catalog":
				f.model()
				f.service.Spec.Runtime = nil
			case "revision":
				f.pin(t, true)
				kinds = []any{&appsv1.ControllerRevision{}}
			}
			want := errors.New("member read denied")
			var denied []fakeclient.Option
			for _, kind := range kinds {
				denied = append(denied, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, want).OnKind(kind))
			}
			if target == "catalog" {
				denied = append(denied, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, want))
			}
			cl := fixtureClient(t, f, denied...)
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).Resolve(t.Context(), f.service, nil)
			if diff := cmp.Diff(true, errors.Is(err, want)); diff != "" {
				t.Errorf("API error lost:\n%s\n%v", diff, err)
			}
			if got != nil {
				t.Fatal("failed read returned a resolution")
			}
		})
	}
}

// Resolve reads the referenced cluster runtime twice: once to resolve it and
// once in the final dependency check. A runtime whose resourceVersion differs
// between those two reads is refused.
func TestResolveInputChurn(t *testing.T) {
	f := newRuntimeFixture()
	calls := 0
	cl := fixtureClient(t, f, fakeclient.EditedRead(func(csr *v1beta1.ClusterServingRuntime) {
		calls++
		if calls >= 2 {
			csr.SetResourceVersion("changed")
		}
	}))
	got, err := (Resolver{Client: cl}).Resolve(t.Context(), f.service, nil)
	if diff := cmp.Diff(true, err != nil); diff != "" {
		t.Error(diff)
	}
	if got != nil {
		t.Fatal("changing runtime returned a resolution")
	}
	if diff := cmp.Diff(2, calls); diff != "" {
		t.Errorf("runtime reads during Resolve:\n%s", diff)
	}
}

func TestResolveMissingInputs(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*Resolver, **v1beta1.InferenceService)
	}{
		{name: "client", edit: func(r *Resolver, _ **v1beta1.InferenceService) { r.Client = nil }},
		{name: "service", edit: func(_ *Resolver, s **v1beta1.InferenceService) { *s = nil }},
		{name: "name", edit: func(_ *Resolver, s **v1beta1.InferenceService) { (*s).Name = "" }},
		{name: "namespace", edit: func(_ *Resolver, s **v1beta1.InferenceService) { (*s).Namespace = "" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuntimeFixture()
			r := Resolver{Client: fixtureClient(t, f)}
			tt.edit(&r, &f.service)
			_, err := r.Resolve(t.Context(), f.service, nil)
			if diff := cmp.Diff(true, err != nil); diff != "" {
				t.Error(diff)
			}
		})
	}
}

func TestRuntimeCheckRequiresObservation(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value *Runtime
	}{
		{name: "nil runtime"},
		{name: "unobserved runtime", value: &Runtime{}},
		{name: "empty observations", value: &Runtime{reads: &snapshotClient{}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(true, tt.value.Check(t.Context()) != nil); diff != "" {
				t.Error(diff)
			}
		})
	}
}
