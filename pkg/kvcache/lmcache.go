// Package kvcache defines the node-local connection shared by the pool controller and vLLM.
package kvcache

import (
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const (
	// Consumer and server Pods have distinct labels so that the Service only routes
	// to servers and the pool finalizer only waits for consumers.
	PoolUIDLabel       = "ome.io/kvcachepool-uid"
	ServerPoolUIDLabel = "ome.io/kvcachepool-server-uid"
	PoolNameAnnotation = "ome.io/kvcachepool-name"
	ConnectionKey      = "kv-transfer-config.json"
	ConnectorClass     = "LMCacheMPConnector"
	TransferPort       = 5555
)

func ServerName(uid types.UID) string { return "ome-kv-" + string(uid) }

// SupportsLMCacheNodeLocal reports whether the runtime declares the engine connector used by a node-local pool.
func SupportsLMCacheNodeLocal(runtime *v1beta1.ServingRuntimeSpec) bool {
	return runtime != nil && slices.ContainsFunc(runtime.KVCacheConnectors, func(c v1beta1.KVCacheConnectorSpec) bool {
		return c.Provider == v1beta1.KVCacheProviderLMCache &&
			slices.Contains(c.DeploymentModes, v1beta1.KVCachePoolNodeLocal) &&
			c.Components.Engine.ConnectorConfig.ConnectorClass == ConnectorClass
	})
}

// ConnectionJSON uses a namespace-qualified Service name so it also works in
// clusters with a custom DNS suffix.
func ConnectionJSON(uid types.UID, namespace string) string {
	return fmt.Sprintf(`{"kv_connector":%q,"kv_role":"kv_both","kv_connector_extra_config":{"lmcache.mp.host":%q,"lmcache.mp.port":"%d"}}`,
		ConnectorClass, "tcp://"+ServerName(uid)+"."+namespace, TransferPort)
}

// BelongsToPool checks the ownership markers shared by all pool-managed resources.
func BelongsToPool(obj metav1.Object, pool *v1beta1.KVCachePool) bool {
	return obj.GetNamespace() == pool.Namespace && obj.GetLabels()[ServerPoolUIDLabel] == string(pool.UID) &&
		obj.GetAnnotations()[PoolNameAnnotation] == pool.Name && len(obj.GetOwnerReferences()) == 0
}

func Connection(cm *corev1.ConfigMap, pool *v1beta1.KVCachePool) (string, error) {
	if cm.Name != ServerName(pool.UID)+"-connection" || !BelongsToPool(cm, pool) {
		return "", fmt.Errorf("ConfigMap %q does not belong to this KVCachePool", cm.Name)
	}
	raw := cm.Data[ConnectionKey]
	if raw != ConnectionJSON(pool.UID, pool.Namespace) {
		return "", fmt.Errorf("ConfigMap %q does not describe the pool's node-local LMCache endpoint", cm.Name)
	}
	return raw, nil
}
