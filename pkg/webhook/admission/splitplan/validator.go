// Package splitplan holds the control plane's InferenceService validator for
// placement mode Split.
package splitplan

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement"
)

// ValidatorPath is the path the control plane serves the Split plan
// validator on.
const ValidatorPath = "/validate-ome-io-v1beta1-inferenceservice-splitplan"

// Validator refuses, on the control plane, a ClusterAffinity service
// in placement mode Split that the placement planner would hold: it projects
// the service onto every registered WorkloadCluster, as the placer does, and
// reports each distinct planner error. Replicas left unassigned because no
// registration matches are admitted, since registering a cluster later
// clears them. The check reads the live registrations; a failed read admits
// the service with a warning, so an unreachable API never blocks a write. A
// validator without a Reader admits every service.
//
// Strict serves a manager that checks proposed manifests instead of live
// writes. It plans every service, even one whose spec did not change, and
// refuses unassigned replicas, a Split service with no registrations, and an
// edit to a service the planner already holds. A failed read still admits
// with a warning.
//
// Source, when set, checks every service before its plan, whatever its
// placement mode, and its refusal stands without a plan.
type Validator struct {
	Reader client.Reader
	Strict bool
	Source admission.Validator[*v1beta1.InferenceService]
}

var _ admission.Validator[*v1beta1.InferenceService] = &Validator{}

func (v *Validator) ValidateCreate(ctx context.Context, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	var warnings admission.Warnings
	if v.Source != nil {
		var err error
		if warnings, err = v.Source.ValidateCreate(ctx, isvc); err != nil {
			return warnings, err
		}
	}
	planWarnings, err := v.validate(ctx, nil, isvc)
	return append(warnings, planWarnings...), err
}

// ValidateUpdate admits a service already under deletion. Source, when set,
// checks every other update before the plan; without Strict, a service whose
// spec did not change skips only the plan check. Otherwise it ratchets: a
// stored service the planner already holds keeps accepting edits while it
// still cannot plan.
func (v *Validator) ValidateUpdate(ctx context.Context, oldIsvc, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	if !oldIsvc.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	var warnings admission.Warnings
	if v.Source != nil {
		var err error
		if warnings, err = v.Source.ValidateUpdate(ctx, oldIsvc, isvc); err != nil {
			return warnings, err
		}
	}
	if !v.Strict && equality.Semantic.DeepEqual(oldIsvc.Spec, isvc.Spec) {
		return warnings, nil
	}
	planWarnings, err := v.validate(ctx, oldIsvc, isvc)
	return append(warnings, planWarnings...), err
}

func (v *Validator) ValidateDelete(_ context.Context, _ *v1beta1.InferenceService) (admission.Warnings, error) {
	return nil, nil
}

func (v *Validator) validate(ctx context.Context, oldIsvc, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	if v.Reader == nil || !plannedBySplit(isvc) {
		return nil, nil
	}
	list := &v1beta1.WorkloadClusterList{}
	if err := v.Reader.List(ctx, list); err != nil {
		if apimeta.IsNoMatchError(err) {
			return nil, nil
		}
		return admission.Warnings{fmt.Sprintf("the Split plan was not checked: list WorkloadClusters: %v", err)}, nil
	}
	if len(list.Items) == 0 {
		if v.Strict {
			return nil, errors.New("no WorkloadCluster is registered to divide this Split service's replicas across")
		}
		return nil, nil
	}
	errs := splitPlanErrors(isvc, list.Items, v.Strict)
	if len(errs) == 0 {
		return validateTransition(oldIsvc, isvc, list.Items)
	}
	if !v.Strict && oldIsvc != nil && plannedBySplit(oldIsvc) && len(splitPlanErrors(oldIsvc, list.Items, false)) > 0 {
		return nil, nil
	}
	return nil, fmt.Errorf("the placement planner would hold this Split plan across the %d registered WorkloadClusters: %s", len(list.Items), strings.Join(errs, "; "))
}

// validateTransition rejects an update that would introduce a hold while
// preserving the ability to edit a service that is already held.
func validateTransition(stored, proposed *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster) (admission.Warnings, error) {
	if stored == nil || !plannedBySplit(stored) {
		return nil, nil
	}
	if err := placement.ValidateSplitTransition(stored, proposed, clusters); err != nil {
		if placement.ValidateSplitTransition(stored, stored, clusters) != nil {
			return nil, nil
		}
		return nil, fmt.Errorf("the placement planner cannot start this Split update from the current allocation: %w", err)
	}
	return nil, nil
}

// plannedBySplit reports whether the placement planner divides the service's
// replicas across clusters: explicit ClusterAffinity placement in mode Split.
func plannedBySplit(isvc *v1beta1.InferenceService) bool {
	p := isvc.Spec.Placement
	return p != nil && p.Policy == v1beta1.PlacementPolicyClusterAffinity && p.Mode == v1beta1.PlacementModeSplit
}

// splitPlanErrors projects the service onto every registered cluster and
// returns each distinct planner error once; most concern the whole plan and
// repeat for every cluster. Unassigned replicas count only when strict.
func splitPlanErrors(isvc *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, strict bool) []string {
	var errs []string
	for _, cluster := range clusters {
		_, err := placement.ProjectSplitReplicas(isvc, clusters, cluster.Name)
		var unassigned *placement.UnassignedReplicasError
		if err == nil || !strict && errors.As(err, &unassigned) {
			continue
		}
		if message := err.Error(); !slices.Contains(errs, message) {
			errs = append(errs, message)
		}
	}
	return errs
}
