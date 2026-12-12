package multicluster

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement"
	ometesting "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/validation"
	"sigs.k8s.io/ome/tests/integration/util"
)

func TestPlacementIntentStorage(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "config", "crd", "full", "ome.io_inferenceservices.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatal(err)
	}
	_, cfg := ometesting.StartOnBusyHost(t, func() *envtest.Environment {
		return &envtest.Environment{CRDs: []*apiextensionsv1.CustomResourceDefinition{crd.DeepCopy()}}
	})
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1beta1.AddToScheme, corev1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	setup := util.Fixtures{Client: cl}
	if err := setup.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}); err != nil {
		t.Fatal(err)
	}
	for i, tt := range []struct {
		name, spec                        string
		local, rejectSchema, rejectIntent bool
		rejectUpdateSchema                bool
		errContains                       string
		relabel                           bool
	}{
		{name: "ordinary local has no placement default", spec: `{}`, local: true},
		{name: "local component bounds remain independent", spec: `{"engine":{"minReplicas":2,"maxReplicas":5}}`, local: true},
		{name: "single can omit affinity", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single"}}`},
		{name: "replacement timeout requires policy", spec: `{"placement":{"mode":"Single","replacementTimeout":"5m"}}`, rejectSchema: true},
		{name: "replacement timeout without mode requires opt-in", spec: `{"placement":{"replacementTimeout":"5m"}}`, rejectSchema: true},
		{name: "single replacement timeout round trips", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","replacementTimeout":"5m0s"}}`},
		{name: "zero replacement timeout is invalid", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","replacementTimeout":"0s"}}`, rejectSchema: true},
		{name: "negative replacement timeout is invalid", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","replacementTimeout":"-1s"}}`, rejectSchema: true},
		{name: "invalid replacement duration is rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","replacementTimeout":"pending"}}`, rejectSchema: true},
		{name: "replacement timeout requires Single", spec: `{"placement":{"policy":"ClusterAffinity","mode":"All","replacementTimeout":"5m"}}`, rejectSchema: true},
		{name: "split retains explicit weights", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":{"min":3}},"matchExpressions":[{"key":"region","operator":"In","values":["west"]}]}],"maxSurge":0}}`},
		{name: "split accepts weights above one hundred", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":{"min":400,"max":400}},"matchExpressions":[{"key":"region","operator":"In","values":["west"]}]}],"maxSurge":0}}`},
		{name: "split accepts the int32 maximum weight", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":{"min":2147483647,"max":2147483647}},"matchExpressions":[{"key":"region","operator":"In","values":["west"]}]}],"maxSurge":0}}`},
		{name: "zero weight is rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":{"min":0}},"matchExpressions":[{"key":"region","operator":"In","values":["west"]}]}]}}`, rejectSchema: true},
		{name: "empty placement requires policy and mode", spec: `{"placement":{}}`, rejectSchema: true},
		{name: "placement requires explicit policy", spec: `{"placement":{"mode":"Single"}}`, rejectSchema: true},
		{name: "retired policy is rejected", spec: `{"placement":{"policy":"Legacy","mode":"All"}}`, rejectSchema: true},
		{name: "placement requires explicit mode", spec: `{"placement":{"policy":"ClusterAffinity"}}`, rejectSchema: true},
		{name: "empty affinity remains invalid", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","clusterAffinity":[]}}`, rejectSchema: true},
		{name: "null affinity cannot become match all", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","clusterAffinity":null}}`, rejectIntent: true, rejectUpdateSchema: true},
		{name: "retired empty requirements are rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","requirements":""}}`, rejectSchema: true},
		{name: "retired null requirements are rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","requirements":null}}`, rejectSchema: true},
		{name: "legacy selector is rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","clusterSelector":"region=west"}}`, rejectSchema: true},
		{name: "split caps each component by key", spec: `{"engine":{},"decoder":{},"router":{"minReplicas":2},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxPerCluster":{"default":60,"router":8}}}}`},
		{name: "an empty per-component cap map is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxPerCluster":{}}}}`, rejectSchema: true},
		{name: "a zero per-component cap is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxPerCluster":{"engine":0}}}}`, rejectSchema: true},
		{name: "an unknown component cap is an unknown field", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxPerCluster":{"prefill":4}}}}`, rejectSchema: true},
		{name: "a scalar maxReplicasPerCluster is an unknown field", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxReplicasPerCluster":60}}}`, rejectSchema: true},
		{name: "weights beside a router cap are rejected, because weights replace the split block", spec: `{"engine":{},"router":{"minReplicas":2},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"maxPerCluster":{"router":4}}}}`, rejectSchema: true, errContains: "remove split"},
		{name: "legacy false spread is rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":2,"spread":false}}}`, rejectSchema: true},
		{name: "legacy zero minimum is rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":2,"minReplicasPerCluster":0}}}`, rejectSchema: true},
		{name: "legacy null spread is rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":2,"spread":null}}}`, rejectSchema: true},
		{name: "retired empty factors are rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":2},"capacityFactors":{}}}`, rejectSchema: true},
		{name: "retired null factors are rejected", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":2},"capacityFactors":null}}`, rejectSchema: true},
		{name: "component weights are stored", spec: `{"engine":{},"decoder":{},"router":{"minReplicas":2},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":2},"decoder":{"min":1},"router":{"min":3}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`},
		{name: "a router weight without a router minimum is stored and held", spec: `{"engine":{},"decoder":{},"router":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"router":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectIntent: true},
		{name: "an unweighted Split divides its routers, so a router without a minimum is invalid", spec: `{"engine":{},"router":{},"placement":{"policy":"ClusterAffinity","mode":"Split"}}`, rejectIntent: true},
		{name: "All keeps the full router policy, so a router without a minimum is valid", spec: `{"engine":{},"router":{},"placement":{"policy":"ClusterAffinity","mode":"All"}}`},
		{name: "a scalar weight on a term is an unknown field", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weight":2,"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true},
		{name: "an empty weights block is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true},
		{name: "a zero component weight is rejected", spec: `{"engine":{},"decoder":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"decoder":{"min":0}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true},
		{name: "the per-component policy is rejected", spec: `{"engine":{},"placement":{"policy":"ComponentAffinity","mode":"Split"}}`, rejectSchema: true},
		{name: "per-component terms are rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","componentAffinity":{"engine":[{"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}}`, rejectSchema: true},
		{name: "replica ratio form alone in Split is stored", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":1,"max":3}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`},
		{name: "an integer on a plain weight key is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":2},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "weights.engine"},
		{name: "an integer on the default key is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":3},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "weights.default"},
		{name: "plain weight keys alone in Split are stored and survive a label update", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":2,"max":3}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, relabel: true},
		{name: "an unweighted Split with split replicas and maxPerCluster is stored and survives a label update", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"replicas":5,"maxPerCluster":{"engine":4}}}}`, relabel: true},
		{name: "a *Replicas weight key is an unknown field", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engineReplicas":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true},
		{name: "replica ratio form with split replicas is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"replicas":4}}}`, rejectSchema: true, errContains: "remove split"},
		{name: "replica ratio form with split maxPerCluster is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"maxPerCluster":{"engine":4}}}}`, rejectSchema: true, errContains: "remove split"},
		{name: "replica ratio form in SplitByCapacity is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"SplitByCapacity","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "allowed only in Split"},
		{name: "replica ratio form in All is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"All","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "allowed only in Split"},
		{name: "replica ratio with min and max omitted is stored", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`},
		{name: "replica ratio with only max is stored", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"max":3}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`},
		{name: "a plain key with split replicas is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"replicas":4}}}`, rejectSchema: true, errContains: "remove split"},
		{name: "a plain key with split maxPerCluster is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"maxPerCluster":{"engine":4}}}}`, rejectSchema: true, errContains: "remove split"},
		{name: "a plain key in SplitByCapacity is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"SplitByCapacity","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "allowed only in Split"},
		{name: "a plain key in All is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"All","clusterAffinity":[{"weights":{"default":{}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "allowed only in Split"},
		{name: "a plain key in Single is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Single","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "allowed only in Split"},
		{name: "a plain key with a zero maximum is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"max":0}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "engine.max in body should be greater than or equal to 1"},
		{name: "empty replica ratio with split replicas is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}],"split":{"replicas":4}}}`, rejectSchema: true, errContains: "remove split"},
		{name: "replica ratio with a zero minimum is rejected", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":0}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]}}`, rejectSchema: true, errContains: "weights.engine.min in body should be greater than or equal to 1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var spec map[string]any
			if err := json.Unmarshal([]byte(tt.spec), &spec); err != nil {
				t.Fatal(err)
			}
			object := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": v1beta1.SchemeGroupVersion.String(), "kind": "InferenceService",
				"metadata": map[string]any{"name": fmt.Sprintf("service-%d", i), "namespace": "team-a"}, "spec": spec,
			}}
			err := cl.Create(t.Context(), object, client.FieldValidation(metav1.FieldValidationStrict))
			if diff := cmp.Diff(tt.rejectSchema, err != nil); diff != "" {
				t.Fatalf("schema outcome (-want +got):\n%s; %v", diff, err)
			}
			if tt.errContains != "" && (err == nil || !strings.Contains(err.Error(), tt.errContains)) {
				t.Fatalf("error %v does not mention %q", err, tt.errContains)
			}
			if tt.rejectSchema {
				return
			}
			stored := &v1beta1.InferenceService{}
			key := client.ObjectKeyFromObject(object)
			if err := cl.Get(t.Context(), key, stored); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.rejectIntent, validation.ValidatePlacementIntent(stored) != nil); diff != "" {
				t.Fatalf("stored intent (-want +got):\n%s", diff)
			}
			if tt.local {
				before := stored.DeepCopy()
				r := &placement.Reconciler{Client: cl, APIReader: cl, Log: logr.Discard()}
				if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatal(err)
				}
				if err := cl.Get(t.Context(), key, stored); err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(before, stored); diff != "" {
					t.Fatalf("local object changed:\n%s", diff)
				}
				if stored.Spec.Placement != nil {
					t.Fatal("local service acquired placement intent")
				}
				return
			}
			// A typed update must preserve explicit invalid affinity instead of
			// turning it into an unconstrained omission.
			if tt.relabel {
				stored.Labels = map[string]string{"touched": "true"}
			}
			err = cl.Update(t.Context(), stored)
			if diff := cmp.Diff(tt.rejectUpdateSchema, err != nil); diff != "" {
				t.Fatalf("typed update outcome (-want +got):\n%s; %v", diff, err)
			}
			if err := cl.Get(t.Context(), key, stored); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.rejectIntent, validation.ValidatePlacementIntent(stored) != nil); diff != "" {
				t.Errorf("typed round trip changed intent:\n%s", diff)
			}
		})
	}
}
