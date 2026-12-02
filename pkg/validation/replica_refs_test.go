package validation

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func TestValidateReplicaRefs_RefShapes_RequiresOneEngineAndNoInlineFields(t *testing.T) {
	refs := func(engine, decoder, router []string) *v1beta1.ReplicaRefs {
		return &v1beta1.ReplicaRefs{Engine: engine, Decoder: decoder, Router: router}
	}
	for _, tc := range []struct {
		name    string
		spec    v1beta1.InferenceServiceSpec
		wantErr string
	}{
		{name: "inline service", spec: v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{}}},
		{name: "engine only", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil)}},
		{name: "router, engine and decoder", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, []string{"pool-d"}, []string{"router-a"})}},
		{name: "router and engine", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, []string{"router-a"})}},
		{name: "OMENative deployment mode", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), DeploymentMode: ptr.To(constants.OMENative)}},
		{name: "engine required", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs(nil, nil, []string{"router-a"})}, wantErr: "spec.replicaRefs.engine is required"},
		{name: "two engines", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a", "pool-b"}, nil, nil)}, wantErr: "spec.replicaRefs.engine names 2 replicas; one entry per role"},
		{name: "not a DNS label", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"Pool_A"}, nil, nil)}, wantErr: `spec.replicaRefs.engine[0] "Pool_A" must match`},
		{name: "one replica in two roles", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, []string{"pool-a"}, nil)}, wantErr: "InferenceReplica pool-a is named by both spec.replicaRefs.engine and spec.replicaRefs.decoder"},
		{name: "inline engine beside a reference", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Engine: &v1beta1.EngineSpec{}}, wantErr: "spec.engine and spec.replicaRefs cannot both be set"},
		{name: "inline router beside a reference", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Router: &v1beta1.RouterSpec{}}, wantErr: "spec.router and spec.replicaRefs cannot both be set"},
		{name: "rollout group", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}}}}}, wantErr: "spec.rollout is not accepted with spec.replicaRefs"},
		{name: "pairing protocol", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Rollout: &v1beta1.RolloutSpec{PairingProtocol: ptr.To("v1")}}, wantErr: "spec.rollout is not accepted with spec.replicaRefs"},
		{name: "model", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Model: &v1beta1.ModelRef{Name: "example-model"}}, wantErr: "spec.model is not accepted with spec.replicaRefs; the referenced replicas carry their own model and runtime"},
		{name: "runtime", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Runtime: &v1beta1.ServingRuntimeRef{Name: "example-runtime"}}, wantErr: "spec.runtime is not accepted with spec.replicaRefs; the referenced replicas carry their own model and runtime"},
		{name: "scaling policy", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), ScalingPolicy: &v1beta1.ScalingPolicy{}}, wantErr: "spec.scalingPolicy is not accepted with spec.replicaRefs; the service writes nothing on, and renders nothing for, a referenced replica"},
		{name: "accelerator selector", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), AcceleratorSelector: &v1beta1.AcceleratorSelector{}}, wantErr: "spec.acceleratorSelector is not accepted with spec.replicaRefs; the service writes nothing on, and renders nothing for, a referenced replica"},
		{name: "placement", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Placement: &v1beta1.PlacementSpec{}}, wantErr: "spec.placement is not accepted with spec.replicaRefs; the referenced replicas exist in this cluster only"},
		{name: "routing", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Routing: &v1beta1.RoutingSpec{}}, wantErr: "spec.routing is not accepted with spec.replicaRefs; the referenced replicas exist in this cluster only"},
		{name: "raw deployment mode", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), DeploymentMode: ptr.To(constants.RawDeployment)}, wantErr: "spec.deploymentMode RawDeployment is not accepted with spec.replicaRefs"},
		{name: "an inline role is named before the fields beside it", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{}, Model: &v1beta1.ModelRef{Name: "example-model"}, DeploymentMode: ptr.To(constants.RawDeployment)}, wantErr: "spec.engine and spec.replicaRefs cannot both be set"},
		{name: "the rollout is named before the model", spec: v1beta1.InferenceServiceSpec{ReplicaRefs: refs([]string{"pool-a"}, nil, nil), Rollout: &v1beta1.RolloutSpec{}, Model: &v1beta1.ModelRef{Name: "example-model"}, Placement: &v1beta1.PlacementSpec{}}, wantErr: "spec.rollout is not accepted with spec.replicaRefs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateReplicaRefs(&tc.spec)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestValidateReplicaRefsUpdate_RefsChangeAddOrDrop_Rejected(t *testing.T) {
	engine := func(names ...string) *v1beta1.InferenceServiceSpec {
		if names == nil {
			return &v1beta1.InferenceServiceSpec{}
		}
		return &v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Engine: names}}
	}
	for _, tc := range []struct {
		name     string
		old, new *v1beta1.InferenceServiceSpec
		wantErr  bool
	}{
		{name: "unchanged", old: engine("pool-a"), new: engine("pool-a")},
		{name: "inline stays inline", old: engine(), new: engine()},
		{name: "changed", old: engine("pool-a"), new: engine("pool-b"), wantErr: true},
		{name: "added", old: engine(), new: engine("pool-a"), wantErr: true},
		{name: "dropped", old: engine("pool-a"), new: engine(), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateReplicaRefsUpdate(tc.old, tc.new)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestReferencedReplicaAndProjectedBy_RefsAndOwners_ResolveNameOrEmpty(t *testing.T) {
	spec := &v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Router: []string{"router-a"}}}
	if got := ReferencedReplica(spec, v1beta1.RouterComponent); got != "" {
		t.Fatalf("a block without an engine must not apply, got %q", got)
	}
	spec.ReplicaRefs.Engine = []string{"pool-a"}
	if got := ReferencedReplica(spec, v1beta1.RouterComponent); got != "router-a" {
		t.Fatalf("router reference = %q, want router-a", got)
	}
	if got := ReferencedReplica(spec, v1beta1.DecoderComponent); got != "" {
		t.Fatalf("decoder reference = %q, want none", got)
	}
	standalone := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}}
	if got := ProjectedBy(standalone); got != "" {
		t.Fatalf("standalone replica reported as projected by %q", got)
	}
	byParent := &v1beta1.InferenceReplica{Spec: v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: "svc"}}}
	if got := ProjectedBy(byParent); got != "svc" {
		t.Fatalf("parentRef replica projected by %q, want svc", got)
	}
	byOwner := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
		APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceService", Name: "svc", Controller: ptr.To(true),
	}}}}
	if got := ProjectedBy(byOwner); got != "svc" {
		t.Fatalf("controller-owned replica projected by %q, want svc", got)
	}
}

// The sample service and its referenced replicas pass schema and admission checks.

// repoConfig is the repository's config directory, from this package's own.
var repoConfig = filepath.Join("..", "..", "config")

// The sample under config/samples/replica-refs is one service over standalone
// replicas. Every object passes the generated CRD schema the API server
// applies first; the service keeps the rules this package states; and every
// replica the sample ships is one the service names, with the component of
// its role.
func TestReplicaRefsSample_StaysAValidReferencedService(t *testing.T) {
	svc, replicas := sampleObjects(t, filepath.Join(repoConfig, "samples", "replica-refs"))
	if findings := schemaFindings(t, crdSchemaValidator(t, "ome.io_inferenceservices.yaml"), &svc); len(findings) > 0 {
		t.Fatalf("the sample service fails the InferenceService schema: %s", strings.Join(findings, "; "))
	}
	replicaSchema := crdSchemaValidator(t, "ome.io_inferencereplicas.yaml")
	if err := ValidateInferenceServiceName(svc.Name); err != nil {
		t.Fatalf("service name: %v", err)
	}
	if err := ValidateReplicaRefs(&svc.Spec); err != nil {
		t.Fatalf("the sample service breaks the referenced-form rules: %v", err)
	}
	named := map[string]bool{}
	for _, c := range ComponentRoles {
		name := ReferencedReplica(&svc.Spec, c)
		if name == "" {
			continue
		}
		named[name] = true
		checkReferencedReplica(t, &svc, c, name, replicas)
		ir := replicas[name]
		if findings := schemaFindings(t, replicaSchema, &ir); len(findings) > 0 {
			t.Fatalf("%s fails the InferenceReplica schema: %s", name, strings.Join(findings, "; "))
		}
	}
	for name := range replicas {
		if !named[name] {
			t.Fatalf("the sample ships %s, which the service does not name", name)
		}
	}
}

// checkReferencedReplica asserts the replica a role names is one the sample
// ships: in the service's namespace, standalone, of the role's component,
// with a service-shaped name and one template source.
func checkReferencedReplica(t *testing.T, svc *v1beta1.InferenceService, c v1beta1.ComponentType, name string, replicas map[string]v1beta1.InferenceReplica) {
	t.Helper()
	ir, ok := replicas[name]
	if !ok {
		t.Fatalf("%s names %s, which the sample does not ship", ReplicaRefsField(c), name)
	}
	if ir.Namespace != svc.Namespace {
		t.Fatalf("%s lives in %s; the service names replicas of its own namespace %s", name, ir.Namespace, svc.Namespace)
	}
	if ir.Spec.Component != c {
		t.Fatalf("%s names %s, whose component is %s", ReplicaRefsField(c), name, ir.Spec.Component)
	}
	if parent := ProjectedBy(&ir); parent != "" {
		t.Fatalf("%s is projected by %s; the service names standalone replicas", name, parent)
	}
	if err := ValidateInferenceServiceName(ir.Name); err != nil {
		t.Fatalf("replica name: %v", err)
	}
	if err := ValidateInferenceReplicaTemplateSource(len(ir.Spec.Runners), ir.Spec.ModelRef != nil, ir.Spec.RuntimeRef != nil, false); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

// sampleObjects decodes every document under dir into the one service the
// sample holds and its replicas by name.
func sampleObjects(t *testing.T, dir string) (v1beta1.InferenceService, map[string]v1beta1.InferenceReplica) {
	t.Helper()
	var services []v1beta1.InferenceService
	replicas := map[string]v1beta1.InferenceReplica{}
	for _, doc := range sampleDocuments(t, dir) {
		var meta metav1.TypeMeta
		if err := yaml.Unmarshal(doc, &meta); err != nil {
			t.Fatalf("decode: %v", err)
		}
		switch meta.Kind {
		case "InferenceService":
			var isvc v1beta1.InferenceService
			if err := yaml.UnmarshalStrict(doc, &isvc); err != nil {
				t.Fatalf("decode InferenceService: %v", err)
			}
			services = append(services, isvc)
		case "InferenceReplica":
			var ir v1beta1.InferenceReplica
			if err := yaml.UnmarshalStrict(doc, &ir); err != nil {
				t.Fatalf("decode InferenceReplica: %v", err)
			}
			replicas[ir.Name] = ir
		default:
			t.Fatalf("the sample carries a %q; it holds InferenceServices and InferenceReplicas only", meta.Kind)
		}
	}
	if len(services) != 1 {
		t.Fatalf("the sample holds %d InferenceServices, want 1", len(services))
	}
	return services[0], replicas
}

// sampleDocuments returns the YAML documents of every file in dir.
func sampleDocuments(t *testing.T, dir string) [][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var docs [][]byte
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		for _, doc := range strings.Split(string(data), "\n---") {
			if strings.TrimSpace(doc) != "" {
				docs = append(docs, []byte(doc))
			}
		}
	}
	return docs
}

// crdSchemaValidator builds the OpenAPI validator of one served CRD under
// config/crd/full, the check the API server runs before any webhook.
func crdSchemaValidator(t *testing.T, file string) apiservervalidation.SchemaValidator {
	t.Helper()
	path := filepath.Join(repoConfig, "crd", "full", file)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	if len(crd.Spec.Versions) != 1 || crd.Spec.Versions[0].Schema == nil || crd.Spec.Versions[0].Schema.OpenAPIV3Schema == nil {
		t.Fatalf("%s: expected exactly one served version with a schema", path)
	}
	var schema apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(crd.Spec.Versions[0].Schema.OpenAPIV3Schema, &schema, nil); err != nil {
		t.Fatalf("convert %s schema: %v", path, err)
	}
	validator, _, err := apiservervalidation.NewSchemaValidator(&schema)
	if err != nil {
		t.Fatalf("build validator for %s: %v", path, err)
	}
	return validator
}

// schemaFindings validates one object against a CRD schema and returns every
// finding worded as the API server words it.
func schemaFindings(t *testing.T, validator apiservervalidation.SchemaValidator, obj runtime.Object) []string {
	t.Helper()
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, finding := range apiservervalidation.ValidateCustomResource(nil, content, validator) {
		out = append(out, finding.Error())
	}
	return out
}
