package irprojector

import (
	"slices"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/validation"
)

// RoleReplicaRef returns the standalone InferenceReplica spec.replicaRefs
// names for a role, or "" when the service renders the role itself or does
// not serve it.
func RoleReplicaRef(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) string {
	return validation.ReferencedReplica(&isvc.Spec, c)
}

// RolloutReplicaCount gives referenced roles the same instance count as their replica controller.
// A placement policy can explicitly allow the role to scale to zero.
func RolloutReplicaCount(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) *int32 {
	count := ir.Spec.Replicas
	if RoleReplicaRef(isvc, c) != "" && (count == nil || *count == 0 && !protocol.HasZeroReplicaFloor(ir.Spec.PlacementExecution, c)) {
		return ptr.To(constants.InferenceReplicaCountWhenUnset)
	}
	return count
}

// ReferencesReplicas reports whether the service fronts replicas it
// references instead of projecting its own; such a service renders nothing.
func ReferencesReplicas(isvc *v1beta1.InferenceService) bool {
	return RoleReplicaRef(isvc, v1beta1.EngineComponent) != ""
}

// ReferencedRoles returns the roles the service serves through referenced
// replicas, engine first.
func ReferencedRoles(isvc *v1beta1.InferenceService) []v1beta1.ComponentType {
	var roles []v1beta1.ComponentType
	for _, c := range v1beta1.RoleTypes() {
		if RoleReplicaRef(isvc, c) != "" {
			roles = append(roles, c)
		}
	}
	return roles
}

// ReferencedReplicaNames returns the names of the standalone replicas the
// service references, engine first, each name once.
func ReferencedReplicaNames(isvc *v1beta1.InferenceService) []string {
	var names []string
	for _, c := range v1beta1.RoleTypes() {
		if name := RoleReplicaRef(isvc, c); name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// RoleDeclared reports whether the service serves a role, through its own
// spec block or through a referenced replica. The ingress and external
// Service reconcilers route to the declared roles.
func RoleDeclared(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) bool {
	if RoleReplicaRef(isvc, c) != "" {
		return true
	}
	return v1beta1.SpecOf(&isvc.Spec, c) != nil
}

// RoleReplicaName returns the name of the InferenceReplica behind a role:
// the referenced replica when the service names one, else the replica the
// service projects.
func RoleReplicaName(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) string {
	if name := RoleReplicaRef(isvc, c); name != "" {
		return name
	}
	return InferenceReplicaName(isvc.Name, c)
}

// RoleReplicaKey returns the object key of the InferenceReplica behind a
// role. A replica always lives in its service's namespace.
func RoleReplicaKey(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) types.NamespacedName {
	return types.NamespacedName{Namespace: isvc.Namespace, Name: RoleReplicaName(isvc, c)}
}

// RoleReplicaPrefix returns the ome.io/inferenceservice label value of a
// role's pods, which is its replica's name prefix: the referenced replica's
// own name, else the service's. The role's per-revision Services and
// ControllerRevisions derive their names from it, so every per-revision
// object the service names or selects for a role is keyed on it.
func RoleReplicaPrefix(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) string {
	if name := RoleReplicaRef(isvc, c); name != "" {
		return name
	}
	return isvc.Name
}
