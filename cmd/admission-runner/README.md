# Admission runner

Validate proposed Kubernetes resources against the released OME admission
webhooks in an isolated API server. For example, a service with five minimum
replicas and two maximum replicas is rejected before an operator deploys it.

A runner image bundles the manager, this runner, and the Kubernetes
control-plane binaries (kube-apiserver and etcd) of the version the tests
use. Both binaries come from the same source revision. The manager runs with `--webhook-only`: it registers admission
handlers and their configuration, without registering controllers or loading
controller publication clients. Ordinary manager startup remains unchanged.

Clients supply the proposed and baseline resource catalogs, chart defaults,
CRDs, webhook configuration and operator ConfigMap. They also choose the
manager role, namespace, image digest, loopback address and time limits.
GitOps repository policy and deciding which destinations changed belong to
the caller.

## Input directory

The versioned input layout contains:

- `plan.json`: destination identifier, `omeRevision`, `managerNamespace`,
  `managerRole` (empty or `control-plane`). Quota checks also require
  `quotaValidation.maxTreeDepth`, matching the selected quota manager.
  Zero disables the depth bound; an absent value is a setup error.
- `baseline.yaml`, `proposed.yaml`: InferenceService, ServingRuntime,
  ClusterServingRuntime, BaseModel, ClusterBaseModel, RolloutPolicy and
  AutoscalerPolicy, WorkloadCluster and AcceleratorQuota.
- `catalog.yaml`: model, runtime, policy and quota dependencies provided by
  the selected charts and caller.
- `configmap.yaml`: the selected `inferenceservice-config` ConfigMap.
- `config/crd/full/*.yaml`: installed OME schemas.
- `config/webhook/manifests.yaml`: selected validating and mutating webhook configurations.

[manifest_validation.go](manifest_validation.go) loads retained baseline resources
and chart defaults into the private API with runtime preset mutation enabled,
before validating webhooks start. Registrations and parent quotas precede their
consumers; policies precede models and runtimes, and parent runtimes precede
services. Validated dependencies
are stored only in the private API. CREATE/UPDATE dry runs must leave stored
service objects unchanged. A read-only manager identity and checks for workload
objects guard the isolated environment.

Each proposed WorkloadCluster receives its own strict schema CREATE/UPDATE
probe and report row. Accepted registrations are stored privately before
control-plane service probes, so the Split planner reads the proposed inventory.
Invalid registration fields appear as resource denials instead of failing catalog
setup. Registration probes expect no semantic webhook.

Quota probes require the selected quota-manager validating webhook configuration
and the AcceleratorQuota CRD. The runner serves the quota manager's existing
validator at its own local admission path with the same read-only identity.
That path does not reach the ordinary OME manager. The validator reads the supplied
quota tree, including unchanged dependencies, and rejects newly introduced parent,
cycle and budget violations. The reserved root name is the AcceleratorQuota API
identity; the caller supplies the selected manager's depth bound. No quota
controllers or workload controllers run.

The validator judges one quota at a time against the stored tree. When a change
moves budget from one quota to a sibling, the growing quota is refused until the
shrinking one is stored. So the runner probes refused quotas again, round by
round, and stores each one a round admits. It stops when a round admits none, and
reports the last answer for each quota still refused. A change that only
reaches a valid tree by overrunning a parent stays refused in every round.

The ServingRuntime and ClusterServingRuntime preset mutators fill missing engine,
decoder and router settings when a runtime sets `ome.io/engine`. Explicit runtime
settings take precedence. Mutation runs before validation on each dry run, and
accepted runtime changes are stored with the populated fields for later lookups.
The presets are the `runtimePresets` key of the input ConfigMap; an engine name
that key does not hold is rejected. The Pod mutator is excluded because this runner
does not submit Pods.

Control-plane role preserves its disabled InferenceService webhook. Those
services receive strict CRD validation and, when the webhook manifests carry
it, the Split plan validator at
`/validate-ome-io-v1beta1-inferenceservice-splitplan`. That validator refuses
a ClusterAffinity Split service the placement planner would hold across the
stored WorkloadClusters. The runner starts the manager with
`--strict-split-plans`, so the validator also refuses replicas that no stored
WorkloadCluster matches and a Split service with no stored WorkloadClusters.
It plans a service again even when its spec equals the baseline, and it does
not admit an edit because the baseline already could not plan. A live control
plane admits those cases. The runner also passes
`--validate-control-plane-sources`, so before planning, the same validator
applies the InferenceService rules that read only the service, whatever its
placement mode. For example, an engine with five minimum and two maximum
replicas is refused on the control plane, not only on each workload cluster.
The model and runtime lookups, live replica checks, and cluster-local ingress,
gateway-translator, and per-cluster ratio drain checks stay on workload
clusters. Other admission handlers retain their
normal configuration. The input ConfigMap is not rewritten for controller
routing, because webhook-only startup does not initialize those controllers.

## Output

`report.json` records the selected revision/image, startup and request timings,
per-resource allow/reject decisions, webhook calls, dry-run state and object
immutability. Invalid proposed resources exit nonzero. Setup failures write
logs. The caller decides whether failures block deployment or remain advisory.
Clients can pass `--require-kinds WorkloadCluster,AcceleratorQuota` to reject a
binary that cannot probe those kinds. Policy probes require their webhook trace;
a chart without that policy webhook does not establish semantic coverage.
Quota requests require their canonical quota webhook trace. Missing additional
schemas, quota configuration or a selected quota webhook fail setup explicitly.

File names in this input/output layout and webhook paths are protocol
identifiers. Addresses, limits, identity names and executable paths are caller
configuration. The image entrypoint supplies its packaged binary paths and
neutral process settings; the caller supplies deployment-specific values.

```sh
go build ./cmd/admission-runner
```
