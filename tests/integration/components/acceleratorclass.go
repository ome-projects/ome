package components

import (
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"

	v1beta1acreconciler "sigs.k8s.io/ome/pkg/controller/v1beta1/acceleratorclass"
)

// SetupAcceleratorClass registers the AcceleratorClassReconciler.
// The reconciler reads no ConfigMaps; its only inputs are the
// AcceleratorClass spec and the Node list.
func SetupAcceleratorClass(mgr ctrl.Manager) error {
	r := &v1beta1acreconciler.AcceleratorClassReconciler{
		Client: mgr.GetClient(),
		Log:    ctrl.Log.WithName("AcceleratorClass"),
	}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("SetupAcceleratorClass: SetupWithManager: %w", err)
	}
	return nil
}
