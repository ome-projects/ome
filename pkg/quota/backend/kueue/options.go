// Package kueue renders an AcceleratorQuota tree into stock Kueue objects and
// applies them.
//
// Rendering is pure and lives in render.go; everything that touches a cluster
// lives in backend.go. The split is what lets the mapping — which is where the
// subtle Kueue rules live — be pinned by table tests with no apiserver.
package kueue

import (
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Options are the deploy-time decisions the renderer cannot make for itself.
// None has an in-code default: absent configuration disables materialization
// rather than inventing a value that would show up as a real quota.
type Options struct {
	// FieldManager owns the fields this controller applies. It is also the
	// value of the managed-by label, so the objects a given manager owns are
	// selectable, and two managers pointed at one cluster do not silently
	// fight over the same objects.
	FieldManager string

	// CoverResources are the non-accelerator resources every rendered
	// ClusterQueue must fund, with the amount to fund them at.
	//
	// This exists because Kueue refuses to admit a workload whose request
	// names a resource the ClusterQueue does not cover, and every serving pod
	// requests cpu and memory. A queue budgeted only for accelerators would
	// therefore admit nothing, with no object in an error state to say why.
	// The values are not a budget — they are a ceiling high enough not to be
	// one — which is why they are configured rather than authored on the CR.
	CoverResources map[corev1.ResourceName]resource.Quantity

	// EnrolledNamespaces are the namespaces this cluster serves budgeted
	// workloads from: every leaf gets a LocalQueue in each of them, and every
	// rendered ClusterQueue selects exactly this set.
	//
	// It is deploy config rather than a field on the CR because it describes the
	// cluster, not the budget. A leaf is a tenant, and a tenant is not confined
	// to a namespace — many tenants can share one — so the set of
	// places workloads run is a property of the install.
	EnrolledNamespaces []string

	// AdmissionChecks are the Kueue AdmissionChecks every rendered
	// ClusterQueue lists. Kueue admits a workload on the queue only once each
	// listed check answers Ready. Empty lists none, and the applied
	// ClusterQueue carries no admission check strategy.
	AdmissionChecks []AdmissionCheckRule
}

// AdmissionCheckRule is one AdmissionCheck a ClusterQueue lists. OnFlavors
// limits the check to workloads assigned one of those ResourceFlavors; empty
// runs it for every workload on the queue.
type AdmissionCheckRule struct {
	Name      string
	OnFlavors []string
}

// Enabled reports whether materialization is configured. Absent configuration
// disables it, so a cluster that has not opted in writes nothing.
//
// The namespace set counts: with none, every ClusterQueue would select nothing
// and hold LocalQueues nowhere, which is a queue that admits no workload and
// reports the reason in no object. Writing nothing is the honest form of that.
func (options Options) Enabled() bool {
	return options.FieldManager != "" && len(options.CoverResources) > 0 && len(options.EnrolledNamespaces) > 0
}

// Validate rejects configuration that would render objects Kueue cannot use.
// Called at startup so a misconfiguration is a failed launch rather than a
// tenant whose quota silently never admits.
func (options Options) Validate() error {
	if options.allSettingsEmpty() {
		return nil
	}
	if validationError := options.validateRequiredSettings(); validationError != nil {
		return validationError
	}
	if validationError := validateCoverResources(options.CoverResources); validationError != nil {
		return validationError
	}
	if validationError := validateEnrolledNamespaces(options.EnrolledNamespaces); validationError != nil {
		return validationError
	}
	return validateAdmissionChecks(options.AdmissionChecks)
}

// allSettingsEmpty reports whether the operator left queue creation disabled.
func (options Options) allSettingsEmpty() bool {
	return options.FieldManager == "" && len(options.CoverResources) == 0 && len(options.EnrolledNamespaces) == 0 && len(options.AdmissionChecks) == 0
}

// validateRequiredSettings reports the first missing setting in startup order.
// Queue creation requires a field manager, cover resources and enrolled namespaces.
func (options Options) validateRequiredSettings() error {
	required := []struct {
		present bool
		message string
	}{
		{options.FieldManager != "", "field manager is required when materialization is configured"},
		{len(options.CoverResources) > 0, "at least one cover resource is required when a field manager is set"},
		{len(options.EnrolledNamespaces) > 0, "at least one enrolled namespace is required when a field manager is set"},
	}
	for _, setting := range required {
		if !setting.present {
			return errors.New(setting.message)
		}
	}
	return nil
}

// validateCoverResources requires a name and a positive quantity for each resource.
func validateCoverResources(cover map[corev1.ResourceName]resource.Quantity) error {
	for name, quantity := range cover {
		if name == "" {
			return fmt.Errorf("cover resource name must not be empty")
		}
		if quantity.Sign() <= 0 {
			return fmt.Errorf("cover resource %q must be positive, got %s", name, quantity.String())
		}
	}
	return nil
}

// validateEnrolledNamespaces rejects names the apiserver would refuse and
// names listed more than once, reading the list front to back.
func validateEnrolledNamespaces(namespaces []string) error {
	seen := make(map[string]struct{}, len(namespaces))
	for _, namespace := range namespaces {
		if problems := validation.IsDNS1123Label(namespace); len(problems) > 0 {
			return fmt.Errorf("enrolled namespace %q is not a valid namespace name: %s", namespace, strings.Join(problems, "; "))
		}
		if _, alreadyListed := seen[namespace]; alreadyListed {
			return fmt.Errorf("enrolled namespace %q is listed more than once", namespace)
		}
		seen[namespace] = struct{}{}
	}
	return nil
}

// maxAdmissionChecks is Kueue's limit on the check states one Workload holds,
// part of its API: a ClusterQueue listing more checks than that would leave
// every workload on it unable to record them all.
const maxAdmissionChecks = 8

// validateAdmissionChecks rejects rules Kueue would refuse on the
// ClusterQueue, so the launch fails rather than every ClusterQueue write.
func validateAdmissionChecks(rules []AdmissionCheckRule) error {
	if len(rules) > maxAdmissionChecks {
		return fmt.Errorf("%d admission checks are listed; a Kueue Workload holds at most %d", len(rules), maxAdmissionChecks)
	}
	names := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		if problems := validation.IsDNS1123Subdomain(rule.Name); len(problems) > 0 {
			return fmt.Errorf("admission check %q is not a valid object name: %s", rule.Name, strings.Join(problems, "; "))
		}
		if _, alreadyListed := names[rule.Name]; alreadyListed {
			return fmt.Errorf("admission check %q is listed more than once", rule.Name)
		}
		names[rule.Name] = struct{}{}
		if validationError := validateAdmissionCheckFlavors(rule.Name, rule.OnFlavors); validationError != nil {
			return validationError
		}
	}
	return nil
}

// validateAdmissionCheckFlavors rejects flavor names Kueue would refuse and
// flavors listed more than once on one check, front to back.
func validateAdmissionCheckFlavors(checkName string, flavors []string) error {
	seen := make(map[string]struct{}, len(flavors))
	for _, flavor := range flavors {
		if problems := validation.IsDNS1123Subdomain(flavor); len(problems) > 0 {
			return fmt.Errorf("admission check %q: flavor %q is not a valid ResourceFlavor name: %s", checkName, flavor, strings.Join(problems, "; "))
		}
		if _, alreadyListed := seen[flavor]; alreadyListed {
			return fmt.Errorf("admission check %q: flavor %q is listed more than once", checkName, flavor)
		}
		seen[flavor] = struct{}{}
	}
	return nil
}
