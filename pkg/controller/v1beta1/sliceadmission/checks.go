package sliceadmission

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// Checks finds the AdmissionChecks this controller answers: those whose
// spec.controllerName is ControllerName. Reader is normally the manager's
// cache.
type Checks struct {
	ControllerName string
	Reader         client.Reader
}

// Names returns the names of the AdmissionChecks this controller answers.
func (c Checks) Names(ctx context.Context) (sets.Set[string], error) {
	list := &kueue.AdmissionCheckList{}
	if err := c.Reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list admission checks: %w", err)
	}
	names := sets.New[string]()
	for i := range list.Items {
		if list.Items[i].Spec.ControllerName == c.ControllerName {
			names.Insert(list.Items[i].Name)
		}
	}
	return names, nil
}

// Governs reports whether the ClusterQueue behind the namespace's LocalQueue
// lists one of the AdmissionChecks this controller answers. A missing
// LocalQueue or ClusterQueue governs nothing. The check's onFlavors are not
// read: a check listed for any flavor counts.
func (c Checks) Governs(ctx context.Context, namespace, localQueue string) (bool, error) {
	if localQueue == "" {
		return false, nil
	}
	lq := &kueue.LocalQueue{}
	if err := c.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: localQueue}, lq); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get local queue %s/%s: %w", namespace, localQueue, err)
	}
	cq := &kueue.ClusterQueue{}
	if err := c.Reader.Get(ctx, client.ObjectKey{Name: string(lq.Spec.ClusterQueue)}, cq); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get cluster queue %s: %w", lq.Spec.ClusterQueue, err)
	}
	if cq.Spec.AdmissionChecksStrategy == nil || len(cq.Spec.AdmissionChecksStrategy.AdmissionChecks) == 0 {
		return false, nil
	}
	names, err := c.Names(ctx)
	if err != nil {
		return false, err
	}
	for _, rule := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks {
		if names.Has(string(rule.Name)) {
			return true, nil
		}
	}
	return false, nil
}
