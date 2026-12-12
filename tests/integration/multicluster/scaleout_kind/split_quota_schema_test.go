package scaleout_kind

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/kindutil"
)

// TestSplitQuotaRowsPassTheSchema holds every source the quota table creates to
// the InferenceService CRD schema, the check the apiserver runs before the
// placer sees the object. It needs no cluster, so a row the schema refuses
// fails here in milliseconds instead of at create inside a cluster run.
func TestSplitQuotaRowsPassTheSchema(t *testing.T) {
	validator := inferenceServiceSchemaValidator(t)
	for _, row := range splitQuotaRows {
		t.Run(row.name, func(t *testing.T) {
			src := runnableSourceISVC("mc-workload-schema", "svc-schema", "model", "runtime", v1beta1.PlacementModeSplit, row.desired)
			src.Spec.Placement.Split = splitWithEngineCeiling(row.ceiling)
			if errs := schemaErrors(t, validator, src); len(errs) > 0 {
				t.Fatalf("the schema refuses the row's source: %s", strings.Join(errs, "; "))
			}
		})
	}
}

// TestSplitQuotaSchemaRefusesAZeroCeiling is the control for the test above:
// the validator must refuse the one shape the table may never emit, a
// per-cluster cap of zero.
func TestSplitQuotaSchemaRefusesAZeroCeiling(t *testing.T) {
	validator := inferenceServiceSchemaValidator(t)
	src := runnableSourceISVC("mc-workload-schema", "svc-schema", "model", "runtime", v1beta1.PlacementModeSplit, 1)
	src.Spec.Placement.Split = &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](0)}}
	errs := schemaErrors(t, validator, src)
	if len(errs) != 1 || !strings.Contains(errs[0], "spec.placement.split.maxPerCluster.engine") {
		t.Fatalf("want one finding on spec.placement.split.maxPerCluster.engine, got %q", errs)
	}
}

// inferenceServiceSchemaValidator builds the OpenAPI validator of the served
// InferenceService CRD under config/crd/full, the file the suite installs on
// the control plane. The root is found from the working directory so a
// precompiled test binary resolves it too.
func inferenceServiceSchemaValidator(t *testing.T) apiservervalidation.SchemaValidator {
	t.Helper()
	root, err := kindutil.RepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "config", "crd", "full", "ome.io_inferenceservices.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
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

// schemaErrors validates one object against the schema and returns every
// finding worded as the apiserver would word it.
func schemaErrors(t *testing.T, validator apiservervalidation.SchemaValidator, obj runtime.Object) []string {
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
