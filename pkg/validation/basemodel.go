package validation

import (
	"fmt"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/storage"
)

// ValidatePVCStorage enforces the PVC URI shape rules:
//
//   - namespaced BaseModel: pvc:// URIs must NOT carry a namespace prefix
//   - ClusterBaseModel: pvc:// URIs MUST carry a namespace prefix
//   - the URI itself must parse
//   - PVC + distribution=Sharded is rejected
//
// Non-PVC URIs are accepted unchanged.
func ValidatePVCStorage(spec *v1beta1.BaseModelSpec, isClusterScoped bool) error {
	address, present := storageAddress(spec)
	if !present || !isClaimAddress(address) {
		return nil
	}
	if distributionError := refuseShardedClaim(spec.Distribution); distributionError != nil {
		return distributionError
	}
	components, parseError := storage.ParsePVCStorageURI(address)
	if parseError != nil {
		return fmt.Errorf("invalid PVC storage URI %q: %w", address, parseError)
	}
	return checkClaimNamespace(address, components.Namespace, isClusterScoped)
}

// storageAddress distinguishes an omitted address from an explicitly empty one.
func storageAddress(model *v1beta1.BaseModelSpec) (string, bool) {
	if model == nil || model.Storage == nil || model.Storage.StorageUri == nil {
		return "", false
	}
	return *model.Storage.StorageUri, true
}

// isClaimAddress checks the scheme even when the rest of the address is malformed.
func isClaimAddress(address string) bool {
	storageType, lookupError := storage.GetStorageType(address)
	return lookupError == nil && storageType == storage.StorageTypePVC
}

// refuseShardedClaim gives the distribution error priority over an invalid address.
func refuseShardedClaim(distribution *v1beta1.Distribution) error {
	if distribution != nil && *distribution == v1beta1.DistributionSharded {
		return fmt.Errorf("PVC storage URIs are not compatible with distribution=Sharded; use distribution=PerNode (or omit) for pvc:// models")
	}
	return nil
}

// checkClaimNamespace requires cluster models to name a namespace in the address.
// Namespaced models supply their namespace through the model's metadata.
func checkClaimNamespace(address, namespace string, isClusterScoped bool) error {
	if isClusterScoped && namespace == "" {
		return fmt.Errorf("ClusterBaseModel PVC URI must specify a namespace (format: pvc://{namespace}:{pvc-name}/{sub-path}), got %q", address)
	}
	if !isClusterScoped && namespace != "" {
		return fmt.Errorf("namespaced BaseModel PVC URI must not specify a namespace; the BaseModel's own namespace is used, got %q", address)
	}
	return nil
}
