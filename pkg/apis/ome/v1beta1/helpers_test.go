package v1beta1

import (
	"os"
	"path/filepath"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

// The schema helpers read fields and check validation rules.

func loadInferenceServiceCRDSchema(t *testing.T) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "config", "crd", "full", "ome.io_inferenceservices.yaml")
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
	return *crd.Spec.Versions[0].Schema.OpenAPIV3Schema
}

func requireSchemaProperty(t *testing.T, parent apiextensionsv1.JSONSchemaProps, name string) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	property, found := parent.Properties[name]
	if !found {
		t.Fatalf("schema is missing property %q", name)
	}
	return property
}

func requireSchemaRules(t *testing.T, name string, schema apiextensionsv1.JSONSchemaProps, rules ...string) {
	t.Helper()
	want := make(map[string]bool, len(rules))
	for _, rule := range rules {
		want[rule] = false
	}
	for _, validation := range schema.XValidations {
		if _, found := want[validation.Rule]; found {
			want[validation.Rule] = true
			if validation.Message == "" {
				t.Errorf("%s validation %q has no message", name, validation.Rule)
			}
		}
	}
	for rule, found := range want {
		if !found {
			t.Errorf("%s schema is missing validation rule %q", name, rule)
		}
	}
}
