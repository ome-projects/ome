package runtimeselector

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Runtime validation explains why a runtime cannot serve a model.

// Error strings are operator-facing (kubectl events, conditions, logs);
// pin the load-bearing fragments so message regressions surface in CI.
func TestErrorMessageRendering(t *testing.T) {
	t.Run("NoRuntimeFoundError lists excluded runtimes with their reasons", func(t *testing.T) {
		err := &NoRuntimeFoundError{
			ModelName:          "example-model",
			ModelFormat:        "safetensors",
			Namespace:          "team-a",
			TotalRuntimes:      2,
			NamespacedRuntimes: 1,
			ClusterRuntimes:    1,
			ExcludedRuntimes: map[string]error{
				"rt-one": errors.New("model format 'mt:onnx' not in supported formats"),
			},
		}
		msg := err.Error()
		assert.Contains(t, msg, "no runtime found to support model example-model")
		assert.Contains(t, msg, "namespace team-a")
		assert.Contains(t, msg, "Checked 2 runtimes (1 namespace-scoped, 1 cluster-scoped)")
		assert.Contains(t, msg, "Excluded runtimes: rt-one")
		assert.Contains(t, msg, "not in supported formats")
	})

	t.Run("NoRuntimeFoundError with zero runtimes omits the checked-count clause", func(t *testing.T) {
		err := &NoRuntimeFoundError{ModelName: "m", ModelFormat: "f", Namespace: "ns"}
		assert.NotContains(t, err.Error(), "Checked")
		assert.NotContains(t, err.Error(), "Excluded")
	})

	t.Run("RuntimeNotFoundError names both scopes searched", func(t *testing.T) {
		err := &RuntimeNotFoundError{RuntimeName: "rt-x", Namespace: "team-a"}
		assert.Contains(t, err.Error(), "rt-x")
		assert.Contains(t, err.Error(), "namespace team-a")
		assert.Contains(t, err.Error(), "cluster scope")
	})

	t.Run("RuntimeNotFoundError for a ServingRuntime-kind lookup names only the namespace", func(t *testing.T) {
		err := &RuntimeNotFoundError{RuntimeName: "rt-x", Namespace: "team-a", Kind: KindServingRuntime}
		assert.Contains(t, err.Error(), "ServingRuntime rt-x")
		assert.Contains(t, err.Error(), "namespace team-a")
		assert.NotContains(t, err.Error(), "cluster scope")
	})

	t.Run("RuntimeDisabledError renders the runtime scope", func(t *testing.T) {
		assert.Contains(t, (&RuntimeDisabledError{RuntimeName: "rt-a"}).Error(), "namespace-scoped runtime rt-a is disabled")
		assert.Contains(t, (&RuntimeDisabledError{RuntimeName: "rt-b", IsCluster: true}).Error(), "cluster-scoped runtime rt-b is disabled")
	})

	t.Run("RuntimeCompatibilityError wraps and renders its detailed cause", func(t *testing.T) {
		cause := errors.New("architecture mismatch")
		err := &RuntimeCompatibilityError{
			RuntimeName:   "rt-c",
			ModelName:     "m",
			Reason:        "declared formats do not match",
			DetailedError: cause,
		}
		assert.Contains(t, err.Error(), "declared formats do not match")
		assert.Contains(t, err.Error(), "architecture mismatch")
		assert.Equal(t, cause, errors.Unwrap(err))
	})

	t.Run("ModelValidationError and ConfigurationError render their subjects", func(t *testing.T) {
		mv := &ModelValidationError{Field: "modelFormat.name", Message: "model format name is required"}
		assert.Contains(t, mv.Error(), "modelFormat.name")

		ce := &ConfigurationError{Component: "scorer", Message: "weights must be positive"}
		assert.Contains(t, ce.Error(), "configuration error in scorer")
	})
}
