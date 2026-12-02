package endpoint

import (
	"encoding/json"
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// TestReconcileReportsInvalidHostTemplate checks the message an operator gets when the service has no usable host template.
func TestReconcileReportsInvalidHostTemplate(t *testing.T) {
	settings := baseConfig()
	settings.GlobalHostTemplate = "{{.Missing"
	service := placedISVC("cluster-a", "backend.example.com")
	reconciler, _ := newReconciler(t, settings, service)
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(service)}

	var entries []string
	reconciler.Log = funcr.NewJSON(func(entry string) {
		entries = append(entries, entry)
	}, funcr.Options{})

	result, reconcileError := reconciler.Reconcile(t.Context(), request)
	require.NoError(t, reconcileError)
	require.Equal(t, ctrl.Result{}, result)
	require.Len(t, entries, 1)
	var entry struct {
		Message string `json:"msg"`
		Service string `json:"isvc"`
		Error   string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(entries[0]), &entry))
	_, templateError := settings.GlobalHostFor(service)
	require.Error(t, templateError)
	require.Equal(t, "endpoint: resolve target failed", entry.Message)
	require.Equal(t, request.String(), entry.Service)
	require.Equal(t, templateError.Error(), entry.Error)
}
