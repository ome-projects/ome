# ome-resources

![Version: 0.1.0](https://img.shields.io/badge/Version-0.1.0-informational?style=flat-square) ![Type: application](https://img.shields.io/badge/Type-application-informational?style=flat-square) ![AppVersion: 1.16.0](https://img.shields.io/badge/AppVersion-1.16.0-informational?style=flat-square)

OME Resources and Controller

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| global.imagePullSecrets | list | `[]` |  |
| global.hub | string | `"ghcr.io/moirai-internal"` |  |
| modelAgent.health.port | int | `8080` |  |
| modelAgent.hostPath | string | `"/mnt/data/models"` |  |
| modelAgent.image.pullPolicy | string | `"Always"` |  |
| modelAgent.image.repository | string | `"model-agent"` |  |
| modelAgent.image.tag | string | `"v0.1.2"` |  |
| modelAgent.nodeSelector | object | `{}` |  |
| modelAgent.extraVolumeMounts | list | `[]` |  |
| modelAgent.extraVolumes | list | `[]` |  |
| modelAgent.priorityClassName | string | `"system-node-critical"` |  |
| modelAgent.resources.limits.cpu | string | `"10"` |  |
| modelAgent.resources.limits.memory | string | `"100Gi"` |  |
| modelAgent.resources.requests.cpu | string | `"10"` |  |
| modelAgent.resources.requests.memory | string | `"100Gi"` |  |
| modelAgent.serviceAccountName | string | `"ome-model-agent"` |  |
| modelAgent.tolerations | list | `[{"key":"nvidia.com/gpu","operator":"Exists","effect":"NoSchedule"}]` |  |
| ome.controller.affinity | object | `{}` |  |
| ome.controller.defaultCPUUtilizationPercent | int | `80` | CPU utilization target when an HPA has no explicit metric. |
| ome.controller.defaultContainerPort | int | `8080` | Service port for a component whose container declares none. Routes wait for the Service to declare its port. |
| ome.controller.defaultReadinessProbe | object | `{"failureThreshold":3,"periodSeconds":10,"successThreshold":1,"timeoutSeconds":1}` | TCP readiness probe for a RawDeployment container that omits one. |
| ome.controller.deploymentMode | string | `"RawDeployment"` |  |
| ome.controller.healthProbePort | int | `8081` | The manager's health and readiness probes both use this port. |
| ome.controller.image | string | `"ome-manager"` |  |
| ome.controller.inferenceReplicaController.enabled | bool | `true` | Enable the controller that creates pods for InferenceReplicas. Managers serving replicas require an explicit true or false. |
| ome.controller.ingressGateway.additionalIngressDomains | string | `nil` |  |
| ome.controller.ingressGateway.clusterDomain | string | `"cluster.local"` |  |
| ome.controller.ingressGateway.disableIngressCreation | bool | `true` |  |
| ome.controller.ingressGateway.domain | string | `"svc.cluster.local"` |  |
| ome.controller.ingressGateway.domainTemplate | string | `"{{ .Name }}.{{ .Namespace }}.{{ .IngressDomain }}"` |  |
| ome.controller.ingressGateway.enableGatewayAPI | bool | `false` |  |
| ome.controller.ingressGateway.ingressGateway.className | string | `"istio"` |  |
| ome.controller.ingressGateway.ingressGateway.gateway | string | `"istio-system/ingress-gateway"` |  |
| ome.controller.ingressGateway.ingressGateway.gatewayService | string | `"istio-ingressgateway.istio-system.svc.cluster.local"` |  |
| ome.controller.ingressGateway.omeIngressGateway | string | `""` |  |
| ome.controller.ingressGateway.pathTemplate | string | `""` |  |
| ome.controller.ingressGateway.routeProviderCapabilities | object | `{}` |  |
| ome.controller.ingressGateway.urlScheme | string | `"http"` |  |
| ome.controller.leaderElection.releaseOnCancel | bool | `true` | Give up the leader lease at the end of a graceful stop, so a standby takes over at its next poll instead of waiting for the lease to expire. The manager needs leaseDuration, in whole seconds, above max(renewDeadline / 2, 1s) + retryPeriod + 2 x renewDeadline; the chart's 120s, 40s and 8s pass. A timing that fails the rule makes each new manager pod exit at start, as does an image older than the flag; move the chart and the image together. |
| ome.controller.managerPodDisruptionBudget.enabled | bool | `false` | Add a PodDisruptionBudget for the controller manager pods. `ome.controller.podDisruptionBudget` is a different setting: it covers the workloads the controller creates. |
| ome.controller.modelPaths | object | `{"fineTunedWeightDownloadPath":"/mnt/finetuned/download","fineTunedWeightMountPathPrefix":"/opt/ml","modelMountPath":"/opt/ml/model","overlayMountPathPrefix":"/opt/ml/model-overlays","servedModelNamePrefix":"/data","tfewWeightMountPath":"/opt/ml/tfew","tfewWeightPath":"/opt/ml/tfew/fastertransformer/1"}` | Directories the serving containers use for models, fine-tuned weights and overlays. |
| ome.controller.managerPodDisruptionBudget.maxUnavailable | int | `1` | How many manager pods a node drain may take down at a time. Must be at least 1, because 0 blocks the drain of any node running a manager pod. |
| ome.controller.managerPodDisruptionBudget.unhealthyPodEvictionPolicy | string | `"AlwaysAllow"` | Eviction policy for manager pods that are not Ready. `AlwaysAllow` lets a drain evict them; empty leaves the Kubernetes default (`IfHealthyBudget`), which can hold a drain behind a pod that serves nothing. |
| ome.controller.managerTerminationGracePeriodSeconds | int | `40` | Termination grace period of the controller manager pod. The manager releases the leader lease only after its stop, which controller-runtime bounds at 30s, so keep this above 30. `ome.controller.terminationGracePeriodSeconds` is a different setting: it is the default for the serving pods the controller creates. |
| ome.controller.metricsPort | int | `8080` | The manager's metrics listener, scrape annotation, container port and Service target use this port. |
| ome.controller.nodeSelector | object | `{}` |  |
| ome.controller.podOnlyAnnotationPrefixes | list | `["k8s.grafana.com/","loki.grafana.com/","prometheus.io/","networking.gke.io/"]` | OME copies matching service annotations onto pod templates and omits them from new Services. Each entry matches the start of a key. An empty list selects no external prefixes. Editing the list can roll Deployment or LeaderWorkerSet pods. |
| ome.controller.pprofBindAddress | string | `""` | Address the manager serves net/http/pprof on. Empty disables it. Bind to loopback, for example `127.0.0.1:6060`, so profiles are reachable only through `kubectl port-forward`. |
| ome.controller.replicaCount | int | `3` |  |
| ome.controller.replicas.defaultWorkerSize | int | `1` | Worker count when a component and its runtime both omit the size of a leader-and-worker group. |
| ome.controller.resources.limits.cpu | int | `2` |  |
| ome.controller.resources.limits.memory | string | `"4Gi"` |  |
| ome.controller.resources.requests.cpu | int | `2` |  |
| ome.controller.resources.requests.memory | string | `"4Gi"` |  |
| ome.controller.runtimeRevision.gracePeriod | string | `"24h"` | Time to wait after finding an unused revision beyond the retention limit. Omit it or set it to zero to keep every revision. |
| ome.controller.runtimeRevision.resync | string | `"5m"` | Longest gap between two garbage collection passes. Unset, the collector runs only on revision and service events. |
| ome.controller.runtimeRevision.retention | int | `10` | Number of recent revisions to keep per ServingRuntime. OME also keeps revisions in use. Omit this value or set it to zero to keep every revision. |
| ome.controller.servingRuntime.inheritMaxDepth | int | `5` | Maximum number of runtimes in an inheritance chain, including the child. Zero allows any length. |
| ome.controller.tag | string | `"v0.1.2"` |  |
| ome.controller.tolerations | list | `[]` |  |
| ome.controller.topologySpreadConstraints | list | `[]` |  |
| ome.controller.webhookPort | int | `9443` | Port of the admission webhook server behind ome-webhook-server-service. The binary has no default and stops at start without it. |
| ome.kedaConfig.customPromQuery | string | `""` |  |
| ome.kedaConfig.enableKeda | bool | `true` |  |
| ome.kedaConfig.promServerAddress | string | `"http://prometheus-operated.monitoring.svc.cluster.local:9090"` |  |
| ome.kedaConfig.scalingOperator | string | `"GreaterThanOrEqual"` |  |
| ome.kedaConfig.scalingThreshold | string | `"10"` |  |
| ome.metricsaggregator.aggregatePort | int | `9088` | Port queue-proxy serves the aggregated metrics on. |
| ome.metricsaggregator.containerPort | int | `8080` | Metrics port of the serving container when the pod's prometheus.ome.io/port annotation names none. |
| ome.metricsaggregator.enableMetricAggregation | string | `"false"` |  |
| ome.metricsaggregator.enablePrometheusScraping | string | `"false"` |  |
| ome.metricsaggregator.path | string | `"/metrics"` | Metrics path of the serving container and of the pod scrape annotation. |
| ome.metricsaggregator.podPrometheusPort | int | `9091` | Pod scrape port when aggregation is off. |
| ome.multiclusterAccess.enabled | bool | `false` | Install the remote placement ClusterRole. |
| ome.multiclusterAccess.subjects | list | `[]` | Bind existing identities; empty leaves bindings to the platform. |
| ome.multicluster.config.placement.memberReadRetry.initialBackoff | string | `""` | Wait before the first re-read of a member after a transient failure; doubles per re-read. Required when `maxAttempts` exceeds 1. |
| ome.multicluster.config.placement.memberReadRetry.maxAttempts | int | `0` | Reads of one member per reconcile, the first included. 0 or 1 reads once. |
| ome.multicluster.config.placement.memberReadRetry.maxBackoff | string | `""` | Cap on the wait between re-reads. Required when `maxAttempts` exceeds 1. |
| ome.multicluster.config.placement.observationGrace | string | `""` | How long a home whose reads fail keeps the ready count, and so the traffic share, from its last successful read. Empty withdraws it at the first failed read. |
| ome.multicluster.config.routing.publisher.name | string | `""` | TrafficMap publisher name; empty or `gatewayapi` uses the built-in Gateway API publisher. |
| ome.multicluster.config.routing.publisher.options | object | `{}` | Options interpreted by the selected publisher. |
| ome.multicluster.config.routing.publisher.resyncInterval | string | `"1m"` | Periodic TrafficMap publication reconciliation backstop. |
| ome.omeAgent.authType | string | `"InstancePrincipal"` |  |
| ome.omeAgent.compartmentId | string | `"ocid1.compartment.oc1..dummy-compartment"` |  |
| ome.omeAgent.fineTunedAdapter.cpuLimit | int | `15` |  |
| ome.omeAgent.fineTunedAdapter.cpuRequest | int | `15` |  |
| ome.omeAgent.fineTunedAdapter.memoryLimit | string | `"320Gi"` |  |
| ome.omeAgent.fineTunedAdapter.memoryRequest | string | `"300Gi"` |  |
| ome.omeAgent.image | string | `"ome-agent"` |  |
| ome.omeAgent.modelInit.cpuLimit | int | `15` |  |
| ome.omeAgent.modelInit.cpuRequest | int | `15` |  |
| ome.omeAgent.modelInit.memoryLimit | string | `"180Gi"` |  |
| ome.omeAgent.modelInit.memoryRequest | string | `"150Gi"` |  |
| ome.omeAgent.region | string | `"ap-osaka-1"` |  |
| ome.omeAgent.tag | string | `"v0.1.2"` |  |
| ome.omeAgent.vaultId | string | `"ocid1.vault.oc1.ap-osaka-1.dummy.dummy-vault"` |  |
| ome.rdma.defaultProfile | string | `""` | RDMA profile applied to a pod that sets ome.io/rdma-auto-inject without ome.io/rdma-profile. Empty until the cluster's values file names one. |
| ome.rdma.profiles | object | `{}` | RDMA profile table: env, volumes, mounts, security context and Multus networks per profile name. The chart ships none; the per-cluster values file carries the fabric table. |
| ome.runtimePresets | object | `sglang-pd` | ServingRuntime spec per ome.io/engine value, filled in by the preset webhook under the runtime's own fields. |
| ome.runtimeProfiles.defaultPort | int | `30000` | Port the probe and observability profiles use when the pod names none. |
| ome.runtimeProfiles.probes | object | readiness, liveness, startup | Timings of the three probes a probe profile injects. |
| ome.version | string | `"v0.1.2"` |  |
| prometheus.enabled | bool | `true` | Bundle a single-replica Prometheus for KEDA autoscaling input. See [Bundled Prometheus](#bundled-prometheus). |
| prometheus.configReload.enabled | bool | `true` | Reload `prometheus.yml` in place when the ConfigMap changes instead of replacing the pod. Requires Prometheus v3.0 or later. See [Configuration changes](#configuration-changes). |
| prometheus.configReload.interval | string | `"30s"` | How often Prometheus checks `prometheus.yml` for a change; empty uses the Prometheus default. |
| prometheus.externalLabels | object | `{"cluster":"ome"}` | Labels identifying this Prometheus to remote-write, federation, and alerting consumers. |
| prometheus.goMemLimit | string | `""` | Optional Go soft memory limit, for example `9GiB`; leave headroom below the container limit for mmap and other non-heap memory. |
| prometheus.listenPort | int | `9090` | Internal Prometheus HTTP listen port. |
| prometheus.extraScrapeConfigs | list | `[]` | Additional raw `scrape_configs` entries appended to the generated ones, for signals outside the InferenceService pod set. Scope each job by namespace. |
| prometheus.metricRelabelConfigs | list | `[]` | Prometheus `metric_relabel_configs` for the InferenceService scrape job. |
| prometheus.persistence.accessModes | list | `["ReadWriteOnce"]` | Access modes for a chart-managed Prometheus PVC. |
| prometheus.persistence.annotations | object | `{}` | Annotations for a chart-managed Prometheus PVC. |
| prometheus.persistence.enabled | bool | `false` | Use a PVC instead of `emptyDir` for the TSDB. |
| prometheus.persistence.existingClaim | string | `""` | Existing PVC to mount when persistence is enabled; empty creates `ome-prometheus`. |
| prometheus.persistence.size | string | `"16Gi"` | Requested size for a chart-managed Prometheus PVC. |
| prometheus.persistence.storageClassName | string | `""` | StorageClass for a chart-managed PVC; empty uses the cluster default. |
| prometheus.query.maxConcurrency | int | `0` | Maximum concurrent PromQL queries; zero uses the Prometheus default. |
| prometheus.query.maxSamples | int | `0` | Maximum samples a single query may load; zero uses the Prometheus default. |
| prometheus.query.timeout | string | `""` | PromQL query timeout; empty uses the Prometheus default. |
| prometheus.requireScrapeAnnotation | bool | `false` | Require an explicit scrape opt-in through `prometheus.io/scrape` or `ome.io/enable-prometheus-scraping`. |
| prometheus.retention | string | `"30m"` | Persisted-block retention window. It does not bound the mutable head/WAL. |
| prometheus.retentionSize | string | `"6GB"` | TSDB size-retention guard. Keep below 80-85% of the selected volume capacity; empty disables it. |
| prometheus.scrapeInterval | string | `"15s"` |  |
| prometheus.scrapeLimits.bodySizeLimit | string | `""` | Maximum uncompressed response body accepted per InferenceService scrape; empty disables it. |
| prometheus.scrapeLimits.keepDroppedTargets | int | `0` | Maximum dropped InferenceService targets retained in memory; zero uses the Prometheus default. |
| prometheus.scrapeLimits.labelLimit | int | `0` | Maximum labels accepted per scraped sample; zero disables it. |
| prometheus.scrapeLimits.labelNameLengthLimit | int | `0` | Maximum scraped label-name length; zero disables it. |
| prometheus.scrapeLimits.labelValueLengthLimit | int | `0` | Maximum scraped label-value length; zero disables it. |
| prometheus.scrapeLimits.sampleLimit | int | `0` | Maximum samples accepted from one InferenceService target per scrape; zero disables it. |
| prometheus.scrapeLimits.targetLimit | int | `0` | Maximum active targets allowed in the InferenceService scrape pool; zero disables it. |
| prometheus.scrapeNamespaces | list | `[]` | Namespaces in which to discover InferenceService pods; empty discovers them cluster-wide. |
| prometheus.scrapeTimeout | string | `"10s"` | Per-target scrape timeout. |
| prometheus.selfScrape.enabled | bool | `true` | Scrape Prometheus process and TSDB metrics for capacity planning. |
| prometheus.image.repository | string | `"prom/prometheus"` |  |
| prometheus.image.tag | string | `"v3.0.1"` |  |
| prometheus.resources.limits.cpu | string | `"500m"` |  |
| prometheus.resources.limits.memory | string | `"3Gi"` | Sized for a moderate fleet (~500 ISVC pods); larger fleets should scope `scrapeNamespaces` and/or trim scraped metrics. |
| prometheus.resources.requests.cpu | string | `"100m"` |  |
| prometheus.resources.requests.memory | string | `"512Mi"` |  |
| prometheus.service.port | int | `9090` |  |
| prometheus.service.type | string | `"ClusterIP"` |  |
| prometheus.storage.sizeLimit | string | `"8Gi"` | emptyDir size cap. Covers active head, WAL, and compaction overlap for a moderate high-cardinality inference fleet. |

## Bundled Prometheus

The chart enables a single-replica Prometheus alongside the controller by
default. It exists for one purpose: to be the metrics source that KEDA
`prometheus` triggers point at when an InferenceService's KEDA-class
autoscaler asks for one.

Keep it enabled when your cluster does not already run a Prometheus that
scrapes OME pods. Operators with an existing cluster Prometheus should disable
the bundled instance and configure their KEDA triggers' `serverAddress` to
point at the existing instance.

```sh
helm upgrade ome-resources ./charts/ome-resources \
  --set prometheus.enabled=false
```

KEDA triggers then address it via the cluster-local Service DNS:

```yaml
trigger:
  type: prometheus
  metadata:
    serverAddress: http://ome-prometheus.<release-namespace>.svc:9090
    query: <your-promql>
```

**What it is NOT**: this bundled Prometheus is not a long-term
observability install. Defaults reflect that explicitly:

- Single replica, no HA.
- Non-durable `emptyDir` storage by default; replacement pods start with an
  empty TSDB. Set `prometheus.persistence.enabled=true` and optionally provide
  `prometheus.persistence.existingClaim` when history must survive replacement.
- 8 GiB default `emptyDir` cap (`prometheus.storage.sizeLimit`) to accommodate
  active head, WAL, and compaction overlap; override it for the fleet's actual
  series count and ingestion rate.
- 30 minute time retention (`prometheus.retention`) for persisted blocks,
  sized to KEDA query windows rather than dashboards or alerts. Prometheus's
  mutable head and WAL can span its two-hour production block duration, so
  time retention alone is not a disk bound.
- 6 GB size retention (`prometheus.retentionSize`) below the 8 GiB
  `emptyDir` cap. Prometheus counts the head/WAL toward this policy but cannot
  delete them; large fleets must also increase `prometheus.storage.sizeLimit`
  or reduce scrape cardinality/rate.
- No Alertmanager, no recording rules, no `remote_write`.
- Discovers OME-owned pods through the `ome.io/inferenceservice` label. Set
  `prometheus.requireScrapeAnnotation=true` on large or shared clusters to
  require `prometheus.io/scrape: "true"` or
  `ome.io/enable-prometheus-scraping: "true"`. An explicit
  `prometheus.io/scrape: "false"` takes precedence.
- Exposes optional limits for each InferenceService scrape, the target pool,
  and PromQL query execution.

Large clusters should enable the guards explicitly:

```yaml
prometheus:
  requireScrapeAnnotation: true
  scrapeLimits:
    sampleLimit: 10000
    targetLimit: 5000
    labelLimit: 100
    labelNameLengthLimit: 128
    labelValueLengthLimit: 2048
    bodySizeLimit: 50MB
    keepDroppedTargets: 100
  query:
    maxConcurrency: 8
    maxSamples: 10000000
    timeout: 30s
```

Prometheus fails the scrape pool when `targetLimit` is exceeded, so choose it
above the observed post-relabel target count and alert before that threshold.

Use `prometheus.metricRelabelConfigs` to retain only metrics referenced by
autoscaling and canary PromQL. For example:

```yaml
prometheus:
  metricRelabelConfigs:
    - source_labels: [__name__]
      regex: "http_requests_total|request_queue_size"
      action: keep
```

Size memory from active series rather than retention:

```text
projected series = expected targets × measured series per target
memory limit     = 1.3 × (1 GiB + projected series × 4 KiB) + query headroom
```

After deployment, replace the planning estimate with observed peaks from
`prometheus_tsdb_head_series` and container working-set memory. Size the
request above the normal P95 and the limit above both the P99 and WAL-replay
peak. Time retention below Prometheus's roughly two-hour mutable head window
primarily changes persisted-block disk, not steady-state head memory.

Estimate retained block storage as `samples/sec × retention seconds × 1.5–2
bytes/sample`, then add the measured head and WAL footprint plus 30–50%
compaction headroom. Keep `retentionSize` below 80–85% of the volume size.

Enabling persistence replaces `emptyDir` with a fresh claim; it does not migrate
existing data. A chart-managed claim follows the Helm release lifecycle. Use an
existing claim when storage must remain independently managed, and fix memory
and cardinality limits before preserving a WAL that cannot be replayed.

For long-term observability, deploy a separate full Prometheus stack
(kube-prometheus-stack, etc.) and leave `prometheus.enabled=false`.

### Configuration changes

With `prometheus.configReload.enabled=true`, the default, a change to the
generated `prometheus.yml` leaves the pod template untouched. That covers
scrape jobs, relabeling, scrape limits and external labels. The kubelet writes
the new ConfigMap content into the running pod, usually within a minute.
Prometheus applies it at its next check, every
`prometheus.configReload.interval`. The pod keeps running and keeps its TSDB,
so autoscaling and canary queries keep their history.

A change to any other pod field still replaces the pod: the image, flags,
resources, storage, probes or scheduling.

Prometheus applies a new file only if it is valid. An invalid file leaves the
previous configuration running, and Prometheus retries it at every check. The
Deployment stays healthy in this state, so watch
`prometheus_config_last_reload_successful`, which drops to 0, or the
`Error reloading config` log line.

Set `prometheus.configReload.enabled=false` to replace the pod on every
configuration change instead. Prometheus images older than v3.0 need this,
because they lack the `auto-reload-config` feature. Switching the setting
changes the pod template, so it replaces the pod once.

## Multicluster Access

`ome.multiclusterAccess.enabled=true` installs the `ome-multicluster-access`
ClusterRole. It grants derived `InferenceService` CRUD and the reads used for
admission and endpoint discovery. Authentication belongs to the platform and
is selected by each `WorkloadCluster` kubeconfig; this chart creates no remote
ServiceAccount or token Secret. The controller's own local ServiceAccount is
independent and remains required.

An empty `subjects` list installs only the role, allowing a separate GitOps
application to own the platform binding. To let this chart own the binding:

```yaml
ome:
  multiclusterAccess:
    enabled: true
    subjects:
      - kind: Group
        name: placement-controllers
```

Subjects may be existing Users, Groups, or ServiceAccounts. ServiceAccount
subjects require an explicit namespace and do not cause account creation.

### Upgrading token-based installs

Earlier chart versions enabled remote access by default and created
`ome-multicluster-access`, its ServiceAccount binding, and
`ome-multicluster-access-token`. Before upgrading, explicitly enable the role
where it is needed and move credential ownership to the platform. This includes
any InferenceDeploymentOperator client still using that token: establish and
verify its replacement identity or arrange ownership transfer of the existing
account and token before Helm removes them. `subjects: []` also removes the
chart-owned binding; preserve access through an external binding or explicitly
list the existing identity. With Argo CD, verify the effective pruning policy
and resource ownership before removing obsolete objects.

The role name and permissions stay stable, so independently managed
workload-identity bindings continue to reference the same role. For a full
review of the related settings, see [the multicluster option audit](multicluster-options.md).

## Multi-cluster routing

TrafficMap routing runs only on a multi-cluster control plane. Enable all three
required values together:

```yaml
ome:
  multicluster:
    enabled: true
    role: control-plane
    config:
      routing:
        enabled: true
```

The chart refuses to render when routing is enabled without both topology
prerequisites. The manager reads the multi-cluster ConfigMap block once at
startup. Helm rolls the controller when that block changes; direct ConfigMap
edits require a manager restart.

## TrafficMap publishing

The chart configures a one-minute publisher resync interval even when the
built-in Gateway API publisher is selected by an empty name or `gatewayapi`.
The manager has no fallback cadence: installations that enable TrafficMap
routing outside this chart must set `routing.publisher.resyncInterval`
explicitly. Cleanup while disabled is event-driven and does not require a
resync interval.

Earlier chart releases represented an unset publisher as `publisher: []`.
During an upgrade, the chart accepts that legacy value (and `publisher: null`)
and normalizes it to the built-in Gateway API publisher with the chart's
one-minute resync interval. New values files should use the mapping form shown
in `values.yaml` so the selected publisher and cadence remain explicit.

Upgrading from the legacy InferenceService-owned Gateway publisher requires a
drain by the old binary:

1. Set `routing.enabled=false` and clear `endpoint.globalGateway`. Routing alone
   does not stop legacy endpoint publication. Keep `endpoint.routeNamespace`
   unchanged so the old publisher can locate its resources. If configured,
   also turn off gateway-backend feature flags that require a global Gateway;
   cleanup discovers their existing resources by source labels.
2. Wait until every InferenceService has released the
   `ome.io/placement-endpoint` finalizer and all legacy HTTPRoutes, Services,
   EndpointSlices, and BackendTLSPolicies have been removed.
3. Upgrade the manager, restore `endpoint.globalGateway`, and enable routing.

To switch TrafficMap publishers, keep the old `publisher.name`, disable
routing, and wait until its external state is gone and TrafficMaps have
released the `ome.io/trafficmap-publisher` finalizer. Then select the new
publisher and re-enable routing. Changing the publisher name before the drain
can leave state that the replacement publisher cannot safely identify or
remove.

## Default Runtime

The chart always installs `ClusterServingRuntime/default-runtime`.
InferenceDeploymentOperator-generated `InferenceService` resources reference
this runtime and supply only per-deployment overrides such as image, checkpoint,
resources, env, args, and replica envelopes.
