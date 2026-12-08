package util

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	pkgtest "sigs.k8s.io/ome/pkg/utils/testing"
	podwebhook "sigs.k8s.io/ome/pkg/webhook/admission/pod"
	"sigs.k8s.io/ome/pkg/webhook/admission/runtimepreset"
)

// WebhookTableKeys lists the blocks the tests copy from the installed
// ConfigMap so the webhooks and controller use the shipped settings.
var WebhookTableKeys = []string{
	podwebhook.MetricsAggregatorConfigMapKeyName,
	podwebhook.RDMAConfigKeyName,
	podwebhook.RuntimeProfilesConfigKeyName,
	runtimepreset.PresetsConfigKeyName,
	controllerconfig.ModelPathsConfigName,
}

// The seeded omenativeStatus block: the per-Instance representation the
// seeded manager targets and the ColumnarV2 row bound it decodes under.
// Both match the chart default.
const (
	SeededInstanceStatusEncoding        = irstatus.EncodingColumnarV2
	SeededMaxDecodedInstances    uint64 = 20000
)

// OMENativeStatusConfigJSON returns the omenativeStatus block that every
// seeded inferenceservice-config carries. Suites that build the ConfigMap
// themselves include it under controllerconfig.OMENativeStatusConfigName.
func OMENativeStatusConfigJSON() string {
	return fmt.Sprintf(`{"instanceStatusEncoding":%q,"maxDecodedInstances":%d}`,
		SeededInstanceStatusEncoding, SeededMaxDecodedInstances)
}

// InferenceReplicaConfigJSON is the inferenceReplica block the fixtures seed.
// The in-process manager authenticates as the envtest admin (group
// system:masters) or, on a kubeadm cluster, the cluster admin (group
// kubeadm:cluster-admins), so both groups name the controller identity.
func InferenceReplicaConfigJSON() string {
	return `{"controllerIdentity":{"groups":["system:masters","kubeadm:cluster-admins"]}}`
}

// EventRecorderConfigJSON is the eventRecorder block the fixtures seed: the
// per-object event budget the chart ships, so a manager built from the seed
// records events under the budget a deployed one has.
// client-go's own default keeps 25 events per object and event type and
// refills one every five minutes, which a churning Component spends before
// the warnings a spec waits for are raised.
func EventRecorderConfigJSON() string {
	return `{"burstSize":400,"refillInterval":"5s"}`
}

// SeedDefaultConfigMaps creates the ConfigMap the controllers read at
// reconcile time:
//
//   - inferenceservice-config — keys: ingress, deploy, lifecycle, omeAgent,
//     rollout, omenativeStatus, inferenceReplica, eventRecorder. The ISVC
//     reconciler reads ingress + deploy + rollout; the BaseModel PVC path
//     reads omeAgent; the InferenceReplica reconciler reads lifecycle and
//     omenativeStatus; the InferenceReplica admission webhook reads
//     inferenceReplica; the manager binary requires omenativeStatus at
//     startup (ColumnarV2 with the chart's bound here, matching the chart
//     default) and builds its event broadcasters from eventRecorder.
//
// Values are minimal-viable defaults that satisfy each helper's
// validation:
//   - ingress carries the gateway keys an installed ConfigMap carries,
//     with DisableIngressCreation=true to keep the controller from
//     materializing routes
//   - deploy.defaultDeploymentMode = RawDeployment (the safe default;
//     NewDeployConfig errors on empty), plus the deploy.replicas and
//     deploy.updateStrategy defaults the chart ships. The reconciler fills
//     them on the merged component spec when neither the InferenceService
//     nor its runtime sets a value; without the updateStrategy block an
//     OMENative component runs with no per-Component rollout budget, since
//     the binary carries none. deploy.terminationGracePeriodSeconds is
//     deliberately absent: suites that run a real kubelet share this seed,
//     and the kubelet would hold every pod deletion for the full grace period
//   - lifecycle scaleUpPodBatchSize and scaleDownPodBatchSize bound OMENative
//     create and delete work in Pod-equivalent units while keeping each
//     Instance or gang atomic
//   - omeAgent gets a minimal image so the helpers don't panic on nil
//     dereferences when a test doesn't override
//   - rollout mirrors the chart defaults (pinned-plan size cap and the
//     canary capacity-gate defaultReadyTimeout). The escalation timeout is
//     config-driven with no in-code fallback, so without this key a canary
//     step waiting on capacity would never escalate to Failed; supplying
//     the chart's value keeps suite behavior chart-equivalent
//   - inferenceReplica names the controller identity by the admin groups
//     the in-process manager authenticates with (InferenceReplicaConfigJSON)
//   - eventRecorder carries the chart's per-object event budget
//     (EventRecorderConfigJSON); a manager setup that reads it builds the
//     controllers' recorders the way the manager binary does
//   - the webhook tables (WebhookTableKeys) are the shipped ones, read from
//     config/configmap/inferenceservice.yaml, so the pod and preset
//     webhooks under test inject what an install injects; the rdma block,
//     which an install ships empty, is the fixture table a cluster's
//     overlay would carry
//
// Idempotent: subsequent calls with the same desired state are no-ops.
// If a ConfigMap already exists with different data, this function
// does NOT overwrite — the assumption is that a per-test override was
// applied deliberately.
func SeedDefaultConfigMaps(ctx context.Context, c client.Client) error {
	if err := ensureNamespace(ctx, c, constants.OMENamespace); err != nil {
		return fmt.Errorf("ensure %s namespace: %w", constants.OMENamespace, err)
	}

	data := map[string]string{
		"ingress": `{
  "ingressGateway": "istio-system/ingress-gateway",
  "ingressService": "istio-ingressgateway.istio-system.svc.cluster.local",
  "ingressDomain": "svc.cluster.local",
  "clusterDomain": "cluster.local",
  "domainTemplate": "{{ .Name }}.{{ .Namespace }}.{{ .IngressDomain }}",
  "urlScheme": "http",
  "disableIngressCreation": true
}`,
		"deploy": `{
  "defaultDeploymentMode": "RawDeployment",
  "replicas": {
    "defaultMinReplicas": 1,
    "defaultMaxReplicas": {
      "engine": 3,
      "decoder": 3,
      "encoder": 3,
      "router": 2
    },
    "defaultWorkerSize": 1
  },
  "defaultCPUUtilizationPercent": 80,
  "defaultContainerPort": 8080,
  "defaultReadinessProbe": {"timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3},
  "updateStrategy": {
    "router":  {"type": "SurgeThenDrain", "maxSurge": "25%", "maxUnavailable": "25%"},
    "engine":  {"type": "SurgeThenDrain", "maxSurge": "25%", "maxUnavailable": "25%"},
    "decoder": {"type": "SurgeThenDrain", "maxSurge": "25%", "maxUnavailable": "25%"},
    "encoder": {"type": "SurgeThenDrain", "maxSurge": "25%", "maxUnavailable": "25%"}
  }
}`,
		"lifecycle": `{
  "scaleUpPodBatchSize": 100,
  "scaleDownPodBatchSize": 100,
  "revisionHistoryLimit": 10,
  "retryBlockHistoryLimit": 3,
  "instanceReadyTimeout": "30m",
  "audit": {"maxInFlightMigrations": 3, "maxMigrationsPerWindow": 10, "window": "1h"},
  "requeue": {"operation": "5s", "gate": "3s"},
  "gangScheduleTimeout": {"min": "60s", "max": "600s"}
}`,
		"omeAgent": `{
  "image": "ghcr.io/test/ome-agent:test",
  "serviceAccount": "ome-model-metadata",
  "memoryRequest": "256Mi",
  "memoryLimit": "512Mi",
  "cpuRequest": "100m",
  "cpuLimit": "500m",
  "backoffLimit": 2,
  "ttlSecondsAfterFinished": 3600
}`,
		"rollout": `{
  "maxPinnedPlanBytes": 16384,
  "defaultReadyTimeout": "15m",
  "canaryRequeue": "10s",
  "canaryParkedRequeue": "5m"
}`,
		controllerconfig.OMENativeStatusConfigName:  OMENativeStatusConfigJSON(),
		controllerconfig.InferenceReplicaConfigName: InferenceReplicaConfigJSON(),
		controllerconfig.EventRecorderConfigName:    EventRecorderConfigJSON(),
	}
	shipped, err := pkgtest.ShippedInferenceServiceConfigMap()
	if err != nil {
		return fmt.Errorf("seed inferenceservice-config: %w", err)
	}
	for _, key := range WebhookTableKeys {
		data[key] = shipped.Data[key]
	}
	// The annotation prefixes of other systems an install treats as
	// pod-level, as the shipped ConfigMap lists them.
	data[controllerconfig.PodOnlyAnnotationPrefixesConfigName] = shipped.Data[controllerconfig.PodOnlyAnnotationPrefixesConfigName]
	data[controllerconfig.ServingRuntimeConfigName] = shipped.Data[controllerconfig.ServingRuntimeConfigName]
	data[controllerconfig.PodMonitorConfigName] = shipped.Data[controllerconfig.PodMonitorConfigName]
	data[podwebhook.RDMAConfigKeyName] = pkgtest.RDMAProfileFixtureJSON
	if err := createConfigMapIfAbsent(ctx, c, constants.InferenceServiceConfigMapName, data); err != nil {
		return fmt.Errorf("seed inferenceservice-config: %w", err)
	}

	return nil
}

func ensureNamespace(ctx context.Context, c client.Client, name string) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	err := c.Create(ctx, ns)
	if err == nil || apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func createConfigMapIfAbsent(ctx context.Context, c client.Client, name string, data map[string]string) error {
	existing := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Namespace: constants.OMENamespace, Name: name}, existing)
	if err == nil {
		// Already there — assume a deliberate per-test override; do
		// not clobber. Tests that need a different shape should
		// Delete + Create themselves before SeedDefaultConfigMaps.
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: constants.OMENamespace},
		Data:       data,
	}
	if err := c.Create(ctx, cm); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}
