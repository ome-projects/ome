package isvc

import (
	"testing"

	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func stringPtr(s string) *string { return &s }

func intPtr(i int) *int { return &i }

// Placement and deployment mode tests use a validator with a fake client.

func placementValidator(t *testing.T) *InferenceServiceValidator {
	t.Helper()
	c := fakeclient.New(t)
	return &InferenceServiceValidator{Client: c, Reader: c, RuntimeSelector: runtimeselector.New(c)}
}
