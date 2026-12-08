# OEP-0032: RL generation fleets

> **Status: provisional.** Nothing here is built. OME references name a file
> and a symbol in this repository. Outside projects are cited at the commits
> listed under [Sources](#sources), and those citations will drift.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Terminology](#terminology)
  - [The story](#the-story)
  - [What goes wrong today](#what-goes-wrong-today)
  - [Who owns what](#who-owns-what)
  - [Sources](#sources)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Part 1: RL generation runtime profile](#part-1-rl-generation-runtime-profile)
  - [Part 2: Engine fleet contract](#part-2-engine-fleet-contract)
  - [Part 3: Served-version observation](#part-3-served-version-observation)
  - [Later parts](#later-parts)
  - [Related work](#related-work)
  - [Anticipated objections](#anticipated-objections)
- [Design Details](#design-details)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** OME becomes the fleet layer under an RL framework, not an RL
framework. The framework keeps the trainer, the algorithm, the weight-version
numbers and the transport of weights into engines. OME keeps the engine fleets
(quota, placement, repair, scaling) and learns one new fact: which weight
version each engine serves.

Today OME assumes an engine's weights are fixed for the life of its pod, and an
RL run changes them every training step. The worst result goes unnoticed. Say
a run with eight engines loses a node at step 40. OME rebuilds that engine,
which loads its step-0 weights and rejoins the component's Service. Every
client that reaches it there gets step-0 samples until something refits it,
and nothing in OME shows it. OME's probes can also fail an engine whose weight
update sends nothing for about two minutes, such as a reload from disk. And
OME moves engines in the middle of a run.

This OEP proposes three parts, which together are the alpha:

1. **RL generation runtime profile** (chart values, no Go): probes that survive
   a weight update, settings that stop the disruptions OME can avoid, an admin
   key on the engines' control routes, and a router preset.
2. **Engine fleet contract** (docs and a contract test): the pod facts an
   outside controller may rely on.
3. **Served-version observation** (API and controller): OME polls an endpoint
   the runtime declares and records each engine's version in pod annotations,
   status, metrics and Events. The step-40 repair then shows as one stale
   engine.

Two follow-ups are named with their dependencies. OEP-0032.1 would hold a new
or replaced engine out of OME-managed routing (its Service, router and gateway
routes) until it serves the target version, once a framework can refit a held
engine. None that this OEP examined can today. OEP-0032.2 would give notice
before OME drains an engine. This applies to engine and decoder components run by
OMENative, OME's own workload engine, which Part 1 selects. OME's other two
deployment modes, RawDeployment and MultiNode, are unaffected.

## Motivation

### Terminology

Two meanings of "rollout" collide here, so this OEP never uses the bare word.

- **RL rollout (generation):** in RL, producing samples from the current
  policy. Written "generation" below.
- **Deployment rollout:** in OME, replacing a component's pods with a new
  revision (OEP-0015, OEP-0017). Written "deployment rollout" below.
- **RL framework:** e.g. miles, slime, verl or a custom loop.
- **Component:** an InferenceService's engine, decoder, encoder or router.
  Each becomes its own set of pods. Under prefill/decode (PD) serving, the
  engine component runs prefill and the decoder runs decode.
- **Deployment mode:** how OME runs a component's pods. RawDeployment uses a
  Deployment, and MultiNode a LeaderWorkerSet. **OMENative** is OME's own
  workload engine. It runs a component's pods as **Instances** of one
  **InferenceReplica** (IR). An Instance is one pod, or a leader pod plus
  worker pods (`Runners` in `inferencereplica_types.go`). An InferenceService
  projects one IR per component. A user may also create a *standalone* IR
  (OEP-0026).
- **Engine:** a model server (SGLang, vLLM) that generates for the framework.
  In OME it is one Instance of an engine or decoder component.
- **smg:** the open-source model gateway the `ome-serving` chart runs as its
  router, today in an old release under its earlier `sglang_router` name.
- **Attached engines:** miles' name for engines it does not launch but reaches
  at given addresses and still refits. A **cell** is miles' unit for one
  engine.
- **Companion service:** a fixed-weight model the run calls, such as a reward
  or reference model.
- **Weight version:** the label a framework gives one set of policy weights.
  miles sends an integer counter as a string (miles
  `backends/training_utils/weight_update/session.py:89-95`). SGLang reports it
  as `weight_version` at `GET /model_info`, and reports `"default"` until
  something sets it (sglang `entrypoints/http_server.py:821-834`,
  `arg_groups/fields/serving.py:172-175`).
- **Refit:** replacing an engine's weights without restarting its process:
  pause generation, move the weights in, set the version, resume.
- **Target version:** the version the framework wants every engine to serve
  now. **`maxLag`:** how many version numbers an Instance may trail it and
  still count as current (Part 3).
- **Current, stale, unknown:** an Instance is *current* when its version is
  within `maxLag` of the target, *stale* when it reports another version, and
  *unknown* when OME has no usable reading since the engine last started
  ([Target and comparison](#target-and-comparison)).
- **Off-policy sample:** a sample produced by weights older than the framework
  allows. The trainer cannot tell it from a good sample unless the engine
  reports its version.
- **Serving gate:** the `ome.io/serving` pod condition OMENative lists as a
  readiness gate. Several writers can hold it False at once, and it is True
  only when none does (the package comment and `ConditionType` in
  `workload/podreadiness/readiness.go`). Kubelet folds it into PodReady, so
  PodReady means ContainersReady (every container passes its readiness probe)
  and the gate True.
- **OME-managed routing:** the component's stable Service
  `<service>-<component>`, OME's router component, and any gateway route OME
  renders. Each admits only pods whose PodReady is True. Part 2's headless
  Service is not part of it: it publishes every pod.

### The story

A team runs a fully async RL job: the trainer learns from one batch while the
engines generate the next with slightly older weights. The trainer sits on its
own GPUs. Eight generation engines run as one InferenceService engine
component with eight Instances. Every training step the trainer:

1. pauses generation on all eight engines;
2. pushes new weights into them;
3. sets the new version;
4. resumes generation.

This matches the case study in the Miles v0.1 technical report: a
744B-parameter mixture-of-experts (MoE) model on 64 GB300 GPUs, 32 for training
and 32 for eight generation engines, with a median step of 263 s (arXiv
2609.08368, §9). In the same report, a weight update over NCCL broadcast
averaged 58.3 s for a 744B model (16 H100 nodes per side) and 53.3 s for a 1T
model (32 nodes per side). miles' RDMA peer-to-peer transport cut those to
8.5 s and 7.2 s (§4.2, Table 8). A reload from a disk checkpoint can pause
longer. One public measurement, on B300 GPUs with a patched build of SGLang
v0.5.20, paused engines for 88 to 177 s on four large-model configurations,
and 14 s on a smaller model (single runs, [Sources](#sources)).

OME runs the eight engines, and the trainer runs outside OME. OME assumes each
engine loads the BaseModel once, at start (`--model-path $(MODEL_PATH)`,
`charts/ome-serving/templates/clusterservingruntime.yaml`). Changing the
weights means a new pod template, i.e. a deployment rollout: the revision hash
covers the pod template (`Hash` and `HashWithWorker` in
`workload/revision/revision.go`).

### What goes wrong today

Five failures follow from today's code.

**1. Probes can fail a paused engine.**

- OME's default runtime probes `/health`: readiness every 30 s (10 s
  timeout, five failures) and liveness every 60 s (five failures)
  (`charts/ome-resources/templates/ome-controller/default-runtime.yaml`).
  The `ome-serving` presets probe `/health_generate` for readiness (60 s,
  three failures; PD presets use `/health`) and `/health` for liveness (60 s,
  five) (`charts/ome-serving/templates/clusterservingruntime.yaml`).
  OME's `sglang-pd` runtime preset and `sglang-http` probe profile also probe
  `/health` (`runtimePresets` in `charts/ome-resources/values.yaml`,
  `ProbeProfiles` in `pkg/webhook/admission/pod/runtime_profile_injector.go`).
- In SGLang, `/health` and `/health_generate` share one handler. Unless
  `SGLANG_ENABLE_HEALTH_ENDPOINT_GENERATION=false`, both send a one-token
  request and return 503 when no message reaches the tokenizer within
  `SGLANG_HEALTH_CHECK_TIMEOUT`, 20 s by default (sglang
  `entrypoints/http_server.py:225,730-808`, `environ.py:350`). The request
  waits behind a pause (`managers/tokenizer_manager.py:1003`).
- Any message counts, including a control call's result
  (`tokenizer_manager.py:2681`). An NCCL refit returns a result per weight
  bucket, so it usually keeps `/health` green. A disk reload returns nothing
  until it finishes (both *inferred*).
- So in a pause that returns nothing, a probe fails within one period, and
  each failure ends within 20 s. Five failures 30 s apart (default runtime) or
  three 60 s apart (`ome-serving`) make the engine NotReady after about 2.2 to
  3.3 minutes, which the longest measured disk reloads reach. Five liveness
  failures 60 s apart, about 4.3 to 5.3 minutes, make the kubelet restart the
  engine, which loads the base weights again. For a multi-pod engine, OME's
  default restart policy then rebuilds the whole Instance (`RestartPolicy` in
  `lifecycle_types.go`, `runnerRestartTrigger` in `workload/ops/restart.go`).
- A NotReady pod leaves the router: smg's Kubernetes discovery publishes only
  pods that are Ready and Running (smg
  `model_gateway/src/service_discovery/kubernetes.rs:12-13`). A framework that
  drives refits through smg then cannot reach the engine to send
  `continue_generation`.

**2. A repaired engine serves its starting weights.** A node fails and OME
recreates the Instance. The new engine loads the BaseModel checkpoint, passes
readiness and joins OME-managed routing. Clients that reach engines that way
now get samples from the step-0 policy mixed into a later step's batch. That
is off-policy data with no signal. No OME status, metric or Event shows it,
and smg's routing policies read no version (no `weight_version` under smg
`model_gateway/src/policies/`). miles' own router is safe here, because miles
registers a new engine only after a refit (miles
`ray/rollout/server_cell.py:224-236`). Other clients have no such check.

**3. OME disrupts engines in the middle of a run.**

- `spec.runtime.autoSync` defaults to true (`AutoSync` in
  `inference_service.go`), so an edit to a shared ServingRuntime starts a
  deployment rollout of every service on it (OEP-0014).
- Alfred (OEP-0008) asks OMENative to move Instances, e.g. to defragment GPUs
  or to leave an unhealthy node, through `ome.io/migration-request-v1-<uuid>`
  annotations (`MigrationRequestAnnotationPrefix` in
  `pkg/constants/constants.go`). OMENative honors them by default
  (`MigrationPolicy` in `lifecycle_types.go`).
- Scale-down and lost-slice rebuilds (OEP-0030) delete engines as well.

None of them tells the framework first. miles survives an engine lost during a
weight update only with its peer-to-peer transport (miles
`utils/arguments.py:1064-1071`). Between updates it rebuilds its transfer
group from the engines it sees
(`backends/training_utils/weight_update/updater.py:111-124`).

**4. OME cannot see versions.** No OME code calls an engine control or version
route. `git grep` for `update_weights`, `pause_generation`,
`continue_generation`, `weight_version`, `release_memory`, `load_lora_adapter`
and `flush_cache` over `pkg`, `cmd`, `internal`, `scheduler`, `charts` and
`config` finds nothing. Status, metrics and the choice of which Instances
scale-down removes (`fillCountByRank` and `scaleDownRank` in
`workload/plan.go`) all ignore versions.

**5. Control routes are open by default.** SGLang's weight-update, pause and
memory routes are `ADMIN_OPTIONAL` (`entrypoints/http_server.py:1300-1700,1849-1871`):
open to anyone who reaches the port unless `--api-key` or `--admin-api-key` is
set (sglang `utils/auth.py:20-25,133-143`). vLLM registers its RL routes only
under `VLLM_SERVER_DEV_MODE`, and the same switch registers `/collective_rpc`
(vllm `entrypoints/launchers/api_server/routers.py:46-53`,
`entrypoints/serve/__init__.py:43-55`). vLLM's `--api-key` does not cover them
(Part 1). No OME controller and no core chart renders a NetworkPolicy
(`git grep -i networkpolic` over `pkg`, `cmd`, `internal`, `scheduler`,
`config` and the core charts finds only a test comment).

### Who owns what

This OEP records one decision: OME is the fleet layer under the framework.

| Owner | Owns | In OME today? |
|---|---|---|
| RL framework | trainer, algorithm, data buffer, reward and grader logic, weight-version numbers, weight transport (NCCL broadcast, P2P RDMA, CUDA IPC, disk or object-store deltas) | no, and not proposed |
| OME | engine fleets: generation engines plus fixed-weight companions (reward, grader, teacher, reference and eval models); quota, placement, repair, scaling | fleets yes; this OEP adds the served-version state, OEP-0032.1 the hold |
| Router | per-request routing by version or session | smg has an RL control plane from v1.11.0; its routing policies read no version |

miles' attached-engine topology draws this line: miles launches nothing, still
drives each engine's weight updates, and leaves the engines' lifecycle to
their deployment (miles `docs/advanced/disaggregated-rollout.md:42-55`). miles
also describes a future "external rollout service" ("rollout" there means
generation) that owns placement, scaling, health and routing by version. But
that service also materializes and activates published versions, i.e. moves
weights (`:197-207`), which this OEP leaves with the framework. So this OEP
serves attached engines. Who would materialize versions in the other topology
is Open Question 9.

### Sources

Claims marked *inferred* follow from code but were not run. Claims marked
*unverified* were not checked.

- OME: a reference names a file and, where one fits, the symbol in it. Paths
  that do not start with `pkg/`, `cmd/`, `charts/` or `config/` are under
  `pkg/controller/v1beta1/`, except API types (`*_types.go`,
  `inference_service.go`) under `pkg/apis/ome/v1beta1/`. In every project, a
  bare file name or a shorter path repeats the nearest earlier path that ends
  the same way.
- sglang: sgl-project/sglang@1be97a0a63, paths under `python/sglang/srt/`
  unless a `docs/` path is given.
- vllm: vllm-project/vllm@34b495a4d9, paths under `vllm/`.
- smg: smg-project/smg@22aa20418; release tags v1.10.1 and v1.11.0.
- tpu-inference: vllm-project/tpu-inference@b518d6c01.
- miles: github.com/radixark/miles@6463866, paths under `miles/` unless a
  `docs/` or `charts/` path is given.
- Miles v0.1 technical report: arXiv 2609.08368.
- Disk reload pauses: Stitch, the open-source generation service that miles'
  `docs/advanced/disaggregated-rollout.md:213-216` links. README at 3e9708b,
  "Measured delta updates" table, engine-pause column of the five
  disk-checkpoint rows. Stitch runs SGLang with its own patches
  (`cookbook/common/SGLANG_FORK.md`).
- Kubernetes: kubernetes.io/docs/concepts/workloads/pods/disruptions/,
  kubernetes.io/docs/concepts/scheduling-eviction/node-pressure-eviction/, the
  `kubectl drain` reference (`--disable-eviction`),
  kubernetes/kubernetes@v1.35.8 `pkg/controller/disruption/disruption.go:71-76`,
  and the EvictionRequest API reference (`lifecycle.k8s.io/v1alpha1`, 1.37).
- k8snetworkplumbingwg/multi-networkpolicy, README.

### Goals

1. **Refits pass the probes.** With the profile's probes, and without its
   optional deep liveness probe, a refit pause of any length fails no
   readiness or liveness probe. Test: a pause that returns nothing for twice
   the liveness window (period times failureThreshold) causes no NotReady and
   no restart. The only probe time bound is the startup budget at boot, which
   the operator sets.
2. **The profile stops the disruptions it can.** A shared runtime edit does
   not roll the engines, OME refuses migration requests, and the multi-cluster
   hub keeps the engines in one cluster. An Eviction-API drain respects the
   budget, when the model sets one. Each item has a test. Part 1's table lists
   what still disrupts.
3. **OME reports versions.** Per component: the target, how many Instances are
   current, stale and unknown, and the lowest and highest version, in status,
   metrics and pod annotations.
4. **A contract.** An RL framework can find and follow OME's engine pods
   through a documented, versioned contract, guarded by a contract test.
5. **No engine-specific logic in Go.** Ports, paths and fields come from the
   ServingRuntime. Intervals, timeouts and bounds come from
   `inferenceservice-config`, with no defaults in code.

### Non-Goals

- Running trainers, algorithms, buffers, reward logic or sandboxes.
- Moving weights. OME calls no weight-update or pause route in this OEP.
- Per-request version or session routing. That is the router's job.
- Holding new engines out of routing until they serve the target. It needs a
  consumer that can refit a held engine ([OEP-0032.1](#later-parts)).
- A whole-run resource (RLRun) or a weights CRD (WeightStream); see
  [Alternatives](#alternatives).
- Colocated GPU time-sharing between trainer and engines. It bypasses
  accelerator accounting: miles' chart gives colocated engine pods `hostIPC`,
  a zero GPU request and `NVIDIA_VISIBLE_DEVICES=all` (miles
  `charts/miles-run/templates/_pool.tpl:45-46,60-62,81-88`).
- One BaseModel or one deployment rollout per weight version.
- In-place weight updates on TPU engines, until Open Question 2 is answered.
  tpu-inference has no sleep and no disk reload (tpu-inference
  `tpu_inference/worker/tpu_worker.py:877-888`). It does implement vLLM's
  weight-update session, the start, update and finish calls. But its
  `update_weights` is a no-op, because the weights arrive out of band through
  an optional transport package (`tpu_worker.py:735-784`, `tpu_inference/rl/`).
  Whether an outside framework can drive that session is *unverified*.
  An SGLang TPU backend carries SGLang's weight-update routes, with no
  on-device test found, only a CPU test of the TPU MoE reload layout.

## Proposal

### Part 1: RL generation runtime profile

**Tl;dr:** one opt-in block of chart values renders an engine and a service
shaped for a run. No Go.

**Where.** In `charts/ome-serving`, the core chart that renders one
ClusterServingRuntime and one InferenceService per model. A model opts in with
an `rlGeneration` block. Without it, the chart renders what it renders today.

```yaml
models:
  example-model:
    enabled: true
    runtime:
      image: "<SGLang v0.5.8 or later>"   # required with rlGeneration
    rlGeneration:
      enabled: true
      startupProbe: {periodSeconds: 10, failureThreshold: 90}   # required: the cold-start budget
      readinessProbe: {periodSeconds: 10, failureThreshold: 3}
      livenessProbe: {periodSeconds: 30, failureThreshold: 5}
      terminationGracePeriodSeconds: 120
      adminKeySecretRef: {name: rl-engine-keys, key: admin}
      disruptionBudget: {maxUnavailable: 1}                      # optional, no default
      router: {image: "<smg v1.11.0 or later>", apiKeySecretRef: {name: rl-engine-keys, key: admin}}
```

*Choice: a block per model*, because two models in one release may run
different jobs. The numbers are an example, not chart defaults. *Choice: chart
values, not OME's runtime presets*, which a webhook applies to runtimes
annotated `ome.io/engine` (`pkg/webhook/admission/runtimepreset/mutator.go`),
*or its probe profiles*, which fill empty probe slots (`injectProbes` in
`pkg/webhook/admission/pod/runtime_profile_injector.go`). Both stop at the
runtime, and the profile also sets InferenceService fields. A later
`sglang-rl` preset could carry the probe part to other runtimes (Open Question
8). The injector fills only empty slots, so the profile's probes win.

**What the profile requires.**

- *OMENative*, which it sets in `spec.deploymentMode`. The template sets no
  mode today (`charts/ome-serving/templates/inferenceservice.yaml`), so its
  single-pod engines resolve to RawDeployment (`RoleDeploymentMode` in
  `inferenceservice/utils/deployment.go`), the only default a cluster accepts
  (`ParseDeployConfig` in `controllerconfig/configmap.go`). Parts 2 and 3 and
  the migration setting apply only under OMENative. Keep the mode for the run:
  changing a component's backend replaces its replica, i.e. every engine (the
  `validateDeploymentModeChangeUnderOpenRun` comment in
  `pkg/webhook/admission/isvc/deployment_mode_change.go`).
- *An explicit image, SGLang v0.5.8 or later.* `--admin-api-key` first shipped
  in v0.5.8 (sglang cd33694585), and the chart's default image is v0.5.5.post3
  (`image` in `charts/ome-serving/values.yaml`).
- *SGLang's default Python HTTP frontend* (`SGLANG_RUST_SERVER` unset,
  `environ.py:2390`). The Rust frontend serves generation routes only
  (`rust_server/server.py:442-448`). Every SGLang claim here was checked
  against the Python frontend.

**Probes.**

- *Startup* uses `/health_generate`, the deep check that the engine
  generates, as the non-PD presets do today (`clusterservingruntime.yaml`).
  Its budget comes from required values: a budget right for an 8B model is
  wrong for a 1T model.
- *Readiness* and *liveness* both use `/health`, with
  `SGLANG_ENABLE_HEALTH_ENDPOINT_GENERATION=false`. `/health` then answers 200
  once startup has finished, whatever the engine is doing (sglang
  `entrypoints/http_server.py:754-758`).
- *Not* `/ready`, which returns 503 while paused
  (`tokenizer_manager.py:780-782`). The framework pauses every engine at once,
  so smg would drop them all and could not send `continue_generation`.
- *Optional deep liveness* on `/health_generate`, with a window (period times
  failureThreshold) above the longest pause. OME then still repairs a hung
  engine, but a longer pause restarts it on base weights.

The deep check moves to the framework, which knows when a pause is
intentional: miles calls `/health_generate` itself and stops its checks around
weight updates (miles `backends/sglang_utils/sglang_api_client.py:157-170`,
`ray/rollout/inference_controller.py:226`). The cost is under
[Drawbacks](#drawbacks).

**Disruption settings.** The profile sets these on the InferenceService:

| Setting | Stops | Does **not** stop |
|---|---|---|
| `spec.runtime: {name: srt-<model>, autoSync: false}` (OEP-0014) | a shared runtime edit rolling the service (`AutoSync` in `inference_service.go`) | an explicit `ome.io/runtime-sync` or `spec.runtime.revision` change, an edit to the service, or a new value the reconciler fills from `inferenceservice-config` on every render (`terminationGracePeriod` in `pkg/specdefaults/specdefaults.go`), e.g. after a controller upgrade. So the profile sets `terminationGracePeriodSeconds` itself |
| `lifecycle.migrationPolicy.mode: Never` on engine and decoder | migration requests, each refused with a Warning Event `MigrationRequestRejected` and a Failed `status.migrations` entry (`recordRefused` in `inferencereplica/migration_accept.go`), and relocation after a timed-out attempt (`MigrationPolicy` in `lifecycle_types.go`) | node failure, lost-slice rebuilds, scale-down. Cost: it also blocks moves away from a failing node |
| `minAvailable` or `maxUnavailable`, i.e. a PodDisruptionBudget (`ResolveBudget` in `inferenceservice/reconcilers/pdb/policy.go`) | evictions through the Eviction API, e.g. `kubectl drain` | OME's own deletes: scale-down, restarts and deployment rollouts delete pods, and nothing in `pkg` or `cmd` calls the Eviction API. Drains that delete instead of evicting (`kubectl drain --disable-eviction`, or tooling that force-deletes after a timeout). Node failure, and kubelet evictions under node pressure, which ignore budgets |
| `placement: {policy: ClusterAffinity, mode: Single}` (`PlacementModeSingle` in `placement_types.go`), when the multi-cluster hub (OEP-0018) places the service | the hub splitting engines across clusters, where NCCL and RDMA cannot reach them | a deliberate move of the whole service: a full copy starts on another cluster, then the original drains (OEP-0018.4, "Placement lifetime"). Anything inside the one cluster |

The budget counts pods: OME turns it into an absolute `minAvailable` over
replicas times pods per Instance (`DesiredPodCount` and
`NormalizeOMENativeBudget` in `pdb/policy.go`), and any pod that is not Ready
uses it up. `maxUnavailable: 1` lets a drain take one pod, which costs one
engine, and `0` blocks drains until the run ends. A component that sets
neither field gets the cluster's `podDisruptionBudget` fallback, if one is
configured (`ResolveBudget` in `policy.go`). OEP-0032.2 covers what remains.

**Admin key.** The engine's `--admin-api-key` comes from a Secret. SGLang then
accepts only that key on control routes, serves health, readiness and metrics
without one, and leaves ordinary routes open while `--api-key` is unset
(sglang `utils/auth.py:101-106,133-151`). smg's `/v1/rl` plane sends each
worker's `api_key`, which Kubernetes-discovered workers inherit from the
gateway's `--api-key` (smg `crates/rl/README.md:56`,
`model_gateway/src/service_discovery/reconciler.rs:323`). So the admin key
must equal smg's `--api-key`: smg's other option, a per-worker `PATCH`, does
not fit pods that come and go. Clients then use smg tenant keys, which work on
serving routes only (`model_gateway/src/server.rs:2550-2557`). Attached-mode
miles sends one bearer key per engine on every call, from the cell's
`sglang_api_key` metadata (miles `backends/sglang_utils/sglang_api_client.py:29-33`,
`ray/rollout/external_engine_provider.py:137`). Set it to the admin key.

**Router preset**, for frameworks that refit through OME's router: smg v1.11.0
or later, with `--enable-rl` and smg's recommended flags
`--disable-health-check --disable-circuit-breaker --request-timeout-secs 14400`
(smg `crates/rl/README.md:55`). The RL plane first shipped in v1.11.0 (2026-09-24,
commit 9c87ef5d4). The chart's default router image is `v0.2.4.post1-dev`
(`routerImage` in `charts/ome-serving/values.yaml`), and its command runs
`sglang_router.launch_router` (`clusterservingruntime.yaml`), a module smg
renamed in January 2026 (smg b97821775). That default is stale with or
without RL, so a separate chart change should fix it, and the preset then
adds only the RL flags. miles runs its own router in attached mode (miles
`ray/rollout/router_manager.py:33-37`), so there OME's router is not in the
generation path.

**NetworkPolicy example** (docs only; Open Question 7). Ingress to the engine
pods comes from four sources. The trainer's pods need all ports: miles' NCCL
broadcast binds a random port, and NCCL opens further connections between
ranks (miles `backends/training_utils/weight_update/protocols/broadcast.py:104-128`).
The router pods need the serving port. The OME manager pods need the version
port, or Part 3 reads nothing. The service's own pods need their ports: a
multi-pod engine's pods reach each other through the headless Service
(`buildOMENativeEnv` in `workload/ops/render.go`), and PD prefill engines
reach the decoders. Egress goes to the same peers, DNS and model storage.
NetworkPolicy does not cover host-network pods, and the PD presets set
`hostNetwork: true` (`clusterservingruntime.yaml`), so there the admin key is
the only guard. Nor does it cover secondary networks attached through
NetworkAttachmentDefinitions (multi-networkpolicy README), and RDMA bypasses
kernel packet filters (*inferred*).

**vLLM caveat.** vLLM's RL routes need `VLLM_SERVER_DEV_MODE=1`, which also
opens `/collective_rpc`, and vLLM warns that dev endpoints are not for
production (`entrypoints/serve/__init__.py:43-47`). Its `--api-key` guards
only paths under `/v1`, `/v2`, `/inference` and `/cohere`
(`entrypoints/serve/middleware/authenticate.py:11`), so the RL routes stay open
even with a key. Network isolation is therefore required for vLLM engines,
not just advised. vLLM's `/health` returns 200 unless the engine has failed
(`entrypoints/serve/instrumentator/health.py:22-33`), so its probes need no
change.

### Part 2: Engine fleet contract

**Tl;dr:** promote seven of today's pod facts to a documented, versioned
contract, and lock them with a test.

Today an outside controller must read OME's source to find engine pods, and
nothing stops a refactor from renaming a label it depends on. The contract,
version 1:

1. **Selection.** Engine pods carry `ome.io/inferenceservice=<name prefix>`
   and `component=engine` or `component=decoder`
   (`InferenceServicePodLabelKey` and `OMEComponentLabel` in
   `pkg/constants/constants.go`), plus `ome.io/managed-by=OMENative`
   (`LabelManagedBy` and `ManagedByOMENative` in `workload/query/labels.go`).
   The name prefix is the service's name, or a standalone IR's own name
   (`NamePrefix` in `inferencereplica_types.go`).
2. **Grouping.** `ome.io/instance-index` names the Instance, i.e. one engine.
   `ome.io/runner` is `default` for a single-pod engine, or `leader` and
   `worker` for a multi-pod one (`LabelInstanceIdx` and `LabelRunner` in
   `labels.go`; `RunnerDefault`, `RunnerLeader` and `RunnerWorker` in
   `workload/types/plan.go`).
3. **Addresses.** The headless Service `<name prefix>-<component>-headless`
   publishes every pod, Ready or not (`PublishNotReadyAddresses: true` in
   `buildHeadlessService`, `workload/service/service.go`; the name comes from
   `HeadlessServiceName` in `workload/query/names.go`). A name over 63
   characters becomes a hash form (`boundedServiceName` in `names.go`), so a
   client reads it from the pod's `spec.subdomain` (`RenderWithRevision` in
   `workload/ops/render.go`) or selects by labels. The Service declares no
   ports: a client dials the port the runtime names.
4. **Rank.** A multi-pod engine's pods get `OME_INSTANCE_POD_RANK` and
   `OME_INSTANCE_POD_COUNT`, and the leader, labeled `ome.io/runner=leader`,
   is rank 0 (`buildOMENativeEnv` in `render.go`). The engine's HTTP API is on
   the leader: SGLang starts no tokenizer on nonzero node ranks (sglang
   `entrypoints/engine.py:1304-1305`).
5. **Identity.** An engine's identity is the pair (pod UID, engine container
   `restartCount`). A change in either means the engine loaded its base
   weights again. `ome.io/instance-incarnation` is not enough: only a recreate
   changes it, i.e. OME's Restart repair or a RecreatePod update, which both
   replace every pod of the Instance (the `DetectRestartTrigger` comment in
   `workload/ops/restart.go`, `openAttempt` in
   `workload/ops/update_recreate.go`). The kubelet restarts a container in
   place without it.
6. **Up.** An engine is up when every pod of its Instance has
   ContainersReady=True. Not PodReady: PodReady also carries the serving gate,
   which OME holds False during drains, and which OEP-0032.1 would hold False
   on purpose.
7. **Replica name.** An InferenceService's replica for a component is named
   `<service>-<component>` (`InferenceReplicaName` in
   `inferenceservice/reconcilers/irprojector/projector.go`). Part 3's target
   annotation goes there.

Not in the contract: pod names (a surge update alternates a single-pod
Instance between two names), revision hashes, the IR's per-Instance status
entries, and every environment variable not listed above. Changing a contract
fact needs a new contract version, published in OME's docs and release notes.
A contract test fails on any change.

**The consumer** is miles' attached-engine mode with a custom worker provider
(`BaseWorkerProvider`, miles `utils/workers/worker_provider/base.py:13-45`).
The flag `--custom-inference-engine-provider-path` names the provider's
factory (`utils/args/configs/rollout.py:241-250`). The provider maps one
Instance to one cell, marks the cell up or down from rule 6, and hashes rule 5
into `workers_hash`. It should report a cell only once it is up: miles waits up to
3600 s for every known cell before each weight update
(`ray/rollout/inference_controller.py:44,301-318`), so an early report stalls
training through the engine's cold start. miles' built-in Kubernetes
provider cannot be reused as is. It skips pods without its worker-metadata
annotation and marks a cell up from PodReady
(`utils/workers/worker_provider/kubernetes/core/pod_view.py:50-52,99-100`,
`core/cell_view.py:45-52`), though its hash already matches rule 5
(`pod_view.py:76-78`). The static `--rollout-external-engine-addrs` path marks
every engine up and keys it by URL
(`ray/rollout/external_engine_provider.py:126-140`), so it follows neither
replacements nor restarts. The provider lives in the framework or a contrib
repository, not in OME.

### Part 3: Served-version observation

**Tl;dr:** the runtime declares where an engine reports its version, a
component opts in, the framework writes a target on the replica, and OME polls
each engine and records what it serves.

**The runtime declares the endpoint.** A new optional block on ServingRuntime
and ClusterServingRuntime:

```yaml
spec:
  weightVersionEndpoint:
    port: http1            # a container port name on the runner
    path: /model_info
    field: weight_version  # a top-level JSON key
```

SGLang serves `weight_version` at `GET /model_info`
(`entrypoints/http_server.py:821-834`), guarded only by `--api-key`, never by
the admin key (`utils/auth.py:145-151`). vLLM serves it at `GET /weight_info`,
in dev mode only, with no key (vllm `entrypoints/rl/online/api_router.py:226-229`).
So alpha reads no Secret, and an SGLang engine started with `--api-key` cannot
be tracked yet (Open Question 6). The engine-specific fact lives in the
runtime, as OEP-0029 (provisional, not built) proposes for metric expressions.
*Choice: one block per runtime, not one each for its engine and decoder
parts*, because both report the same way.

**A component opts in.** A new block on `spec.engine` and `spec.decoder`:

```yaml
spec:
  engine:
    weightVersion:
      tracking: true
      maxLag: 1
```

*Choice: two fields, no defaults.* `maxLag` is required with `tracking`,
because the staleness bound is a decision about the run. It counts version
numbers, which the framework chooses: miles' Megatron backend adds one to the
version after every optimizer step, so one refit can move it by several (miles
`backends/megatron_utils/model.py:680-683`). The block is outside the pod
template, so editing it starts no deployment rollout. The name avoids
`weights`, which means traffic and placement shares in OME's API (`Weights` in
`cluster_affinity_types.go`).

**The endpoint reaches the replica.** The poller runs in the InferenceReplica
controller, which often has no runtime in view: a projected IR stores only
rendered runners (`projectWorkload` in
`inferenceservice/reconcilers/irprojector/projector.go`), and a standalone IR
with inline runners has none (the `InferenceReplicaSpec` comment in
`inferencereplica_types.go`). So at render time the InferenceService
controller copies the effective runtime's block, from the fixed revision when
`autoSync` is false, into the IR's `spec.weightVersion.endpoint`, as it copies
the resolved autoscaler (`projectAutoscaler` in `projector.go`). A standalone
IR with inline runners sets the block itself, and one with `runtimeRef` takes
it from the live runtime.

**The target.** The framework owns the numbers, so it writes
`ome.io/weight-version-target` on each tracked component's replica (Part 2,
rule 7) or standalone IR, on the member cluster under multi-cluster placement.
Without it OME derives a target for status only
([Target and comparison](#target-and-comparison)).

- *Choice: an annotation*, because the target moves every step and an
  annotation changes no `metadata.generation`.
- *Choice: on the replica.* The IR controller compares, and its own watch
  fires on any IR change (`SetupWithManager` in `inferencereplica/manager.go`).
  The projector keeps annotations it does not own (`projectOwnership` in
  `projector.go`), and the IR webhook lets anyone RBAC admits change a
  projected replica's metadata (the package comment in
  `pkg/webhook/admission/inferencereplica/validator.go`).
- *Not on the InferenceService.* There it would cost a service reconcile and a
  projector copy per step. It would also ride into the IR's runner templates,
  which admit every `ome.io/` key (`AnnotationReachesPods` in
  `pkg/render/runners.go`). That mints no revision, because the hash leaves
  out service annotations no component declares (`objectScopedAnnotationKeys`
  in `projector.go`, `revisionTemplate` in `inferencereplica/reconciler.go`).
  But each change would rewrite the templates and put stale copies on new
  pods. So the webhooks reject the key on a service, and in a component's
  declared annotations, where it would feed the hash and roll the fleet every
  refit. The render also keeps it off the pods of a standalone IR rendered
  from refs.
- *Cost:* the framework needs `patch` on `inferencereplicas`, and writes two
  objects per step under PD.

**The poller** reads each tracked engine's leader pod, or its only pod, once
ContainersReady is True. It runs in every manager that runs the
InferenceReplica controller, and only the elected leader submits readings. It
reuses the routing observers' bounded worker pool (`ObserverExecutor` in
`placement/routing/observer.go`), which is not leader-elected itself
(`NeedLeaderElection`), as a separate instance, so neither starves the other.
Like theirs, its worker count and queue bound come from one config value
(`buildRoutingObservers` in `cmd/manager/multicluster.go`). It also reuses
their redirect-refusing HTTP client (`NewObserverClient` in
`placement/routing/prober.go`). Interval, timeout, concurrency and response
bound come from a new `weightTracking` block in `inferenceservice-config`. One
reading takes four steps, so it never lands on the wrong engine:

1. Before the GET, note the pod's UID and the engine container's
   `restartCount` and start time from the cache (`trimCachedContainerStatus`
   in `workload/query/podcache.go`). The engine container declares the
   endpoint's port.
2. After the GET, drop the reading if any of the three moved.
3. Write with a patch that tests `metadata.uid`, because Restart and
   RecreatePod reuse pod names. The serving gate guards the same case
   (`freshGate` in `workload/podreadiness/readiness.go`).
4. A pod with no annotations has no baseline: record its first reading.

The poller writes these pod annotations, and only when a value changes:

- `ome.io/served-weight-version`: the value read;
- `ome.io/served-weight-version-at`: when the poller first read this value;
- `ome.io/served-weight-version-restarts`: the engine container's
  `restartCount` at that reading. A count that differs from the live one means
  the reading predates a restart, so the Instance counts as unknown;
- `ome.io/served-weight-version-error`: the reason reads fail, written once
  they have failed for `readFailureGrace` and removed by the next good read.
  One failed read changes nothing.

*Choice: pod annotations.* They survive a manager restart, `kubectl` shows one
engine's version, and the IR reconcile already lists the pods. Rejected: the
IR's per-Instance status entries, whose ColumnarV2 encoding outside readers
cannot decode (`pkg/controller/v1beta1/irstatus`), and a pod condition, which
carries a boolean.

**Reconciling the replica on a new reading.** The IR's pod watch passes on an
update only when it changes a field the reconcile reads, so kubelet status
heartbeats cannot flood the queue (`managedByOMENativePredicate` in
`inferencereplica/watches.go`). Annotations are not among those fields. The
filter, `podReconcileRelevantChanged`, must also compare the four
`served-weight-version` keys, which change only on a refit, a restart or a
read failure. Otherwise status waits for an unrelated pod event or the cache
resync, about 10 hours by default: the manager sets no `SyncPeriod` (`Options`
in `managercache/options.go`).

**Status.** The IR reconcile turns the annotations into a status block per
component ([API](#api)), and the InferenceService copies it as it copies the
replica's counts (`IRStatusToComponentStatus` in
`inferenceservice/reconcilers/irprojector/status.go`). The per-Instance entry
format does not change. The poller and the status keep running while the
replica is paused (`spec.paused`), whatever its `spec.pauseMode` (`Paused` and
`PauseMode` in `inferencereplica_types.go`), because they only report.

**Scale-down keeps current Instances first, within a priority group.** A
scale-down sorts Instances into priority groups and keeps the lowest group
first, then the lowest index (`fillCountByRank` and `scaleDownRank` in
`workload/plan.go`). With tracking on, inside a group OME keeps current
Instances before stale ones and stale before unknown. The groups still decide
first. Both halves of a SurgeThenDrain pair, a replacement started beside the
Instance it replaces, are always kept (`keepPairsInFlight` in `plan.go`), and
a rebuild in progress outranks a serving Instance on another revision. So a
stale rebuild can outlive a current engine. The same order picks the batch a
scale-down deletes, after cordoned Instances (`orderCordonedFirst` in
`workload/ops/delete_batch.go`). The planner gets the weight state as an
observed set, like cordoned Instances (`BuildPlan` in `plan.go`). With
tracking off every Instance counts as current, so the scale-down order does
not change.

**Load.** Each refit causes one annotation write per engine. Each write queues
a reconcile of the owning IR, and the work queue merges the requests for one
IR that arrive before its reconcile starts. For example, 1,000 engines with
the story's 263 s step make about 3.8 writes per second (engines divided by
step seconds), and polling them every 10 s is 100 GETs per second. SGLang
answers `/model_info` without the scheduler
(`entrypoints/http_server.py:821-850`). vLLM's `/weight_info` is an
engine-core call that needs agreement across data-parallel ranks (vllm
`v1/engine/core_client.py:1461-1462`), so a reading can time out during a
refit (*inferred*). The read-failure grace absorbs that.

**Interplay.** Under PD, each side reports its own block. Whether a pair must
serve one exact version is Open Question 4. Under multi-cluster placement,
each member polls its own pods, because the hub runs no InferenceReplica
controller (`setupInferenceReplicaController` in `cmd/manager/main.go`).
Whether the hub aggregates the members' status is TBD.

### Later parts

Each gets a follow-up OEP.

**OEP-0032.1: Weights-pending hold.**

- *Problem:* failure 2. Part 3 shows a repaired engine on its starting
  weights, but nothing keeps it out of OME-managed routing.
- *Direction:* a component opts in with `holdNewInstances`. Every Instance OME
  creates or rebuilds starts behind one more writer on the serving gate. The
  writer lets go once Part 3 reads a version within `maxLag` of an explicit
  target (rule 1 of [Target and comparison](#target-and-comparison)). Once current,
  an Instance is never held again for lag. The framework moves the target
  first and refits engines one by one, so holding every engine that falls
  behind would unroute the whole fleet each step. Call that anti-pattern the
  *refit stampede*.
- *Depends on* a consumer that can refit a held engine and whose clients use
  OME-managed routing. Neither consumer this OEP examined qualifies. miles
  gates new engines in its own router, so it gains nothing. smg refits only the Ready
  pods in its registry, so a held engine would never be refit (Open Question
  1). Nor would miles' built-in Kubernetes provider see one (Part 2).
  The first consumer is smg control-only workers, or a framework that refits
  by pod address while its clients use the stable Service or OME's router.
- *Must settle:*
  - Every fresh pod starts with the serving gate held by a lifecycle writer,
    which lets go once every pod of the Instance has ContainersReady (the
    package comment in `readiness.go`). Six code paths release that hold:
    create, repair, recreate update, single-pod surge, gang surge and
    migration surge (in `workload/ops/`: `putPodBackIntoService` in
    `create.go`, `markRebuiltSetServing` in `restart.go`, `markPodsServing` in
    `update_recreate.go`, `waitForReplacement` in `update_surge.go`,
    `markReplacementServing` in `update_gang.go`, `waitForSurge` in
    `migrate.go`). One helper must serve them, the create rollback
    (`rollbackReadyServing` in `create.go`) and the in-place update. That
    update also rolls metadata-only changes without a restart
    (`inPlaceEligible` in `workload/ops/update.go`), and keeps pods routed
    when `markNotReadyDuringLifecycle` is false (`takePodsOutOfRotation` in
    `workload/ops/update_inplace.go`).
  - Clocks: InstanceReadyTimeout bounds a new Instance's wait to become Ready
    (`InstanceReadyTimeout` in `lifecycle_types.go`). Only seven of the nine
    hold tokens, the wait reasons an operation records, stop it
    (`externalHoldTokens` in `workload/types/scheduling.go`). The other two
    keep it running, so the new token needs a precedence against them. A Ready
    Instance also has no operation to carry it (`anyAttemptOwner` in
    `workload/holds/table.go`). The canary capacity timeout
    (`stopOnCapacityTimeout` in
    `inferenceservice/reconcilers/omenative/canary/reconciler.go`) and the
    migration deadline (`ExpireMigrations` in
    `workload/ops/migrate_expire.go`) also time new Instances.
  - A held PD side stalls its pair (`SetupWithManager` in
    `inferencereplica/manager.go`), held pods use up the PodDisruptionBudget,
    and a downgrade strands held pods unless the earlier release already knows
    the new writer (the `Writer` constants in `readiness.go` list the
    writers). The `spec.pauseMode` value that also stops repairs needs a rule.
  - Multi-pod Instances rebuild on a pod restart by default (`RestartPolicy`
    in `lifecycle_types.go`), so a restart that keeps the pod matters only for
    single-pod engines. For those, weigh alternative (g) against setting
    `restartPolicy: RecreateInstanceOnPodRestart`.

**OEP-0032.2: Disruption handshake for OME-initiated drains.**

- *Problem:* OME deletes engines in the middle of a trajectory without notice:
  scale-down, migration, deployment rollouts and lost-slice rebuilds.
- *Direction:* OME gives notice of the coming drain with a pod condition or
  annotation it owns, waits for the framework's acknowledgement or a deadline
  from config, then runs today's drain and deletes the pod. The engine's
  preStop hook stays the last step inside the pod, after the delete. Only
  OME's own drains wait. Kueue and other evictions do not.
- *Not Kubernetes' `DisruptionTarget`.* The disruption controller sets it False
  after 2 minutes on a pod that is not being deleted (k8s
  `disruption.go:71-76`), and Job pod-failure policies match on it. Prior art
  to weigh: the alpha EvictionRequest API of Kubernetes 1.37, whose responders
  carry out a graceful eviction.
- *Depends on:* TBD. *Unlocks:* Part 1 can allow migration again.

### Related work

None of these is about RL alone, so each belongs under its own parent.

- **Reclaimable borrowed capacity** (parent: OEP-0024, OEP-0030.1 Parts 3–5).
  OME's Kueue render sets preemption only where an AcceleratorQuota leaf asks
  for it (`renderPreemption` in `pkg/quota/backend/kueue/preemption.go`), and
  ome-scheduler turns its built-in preemption off (`disablePreemption` in
  `charts/ome-scheduler/values.yaml`).
- **Scale-to-zero for OMENative** (parent: OEP-0007). `replicas: 0` still runs
  one Instance (`Replicas` in `inferencereplica_types.go`).
- **Dynamic LoRA adapters** (parent: TBD). Only `fineTunedWeights[0]` is
  read, at pod start (`addFineTunedAnnotations` in `pkg/render/metadata.go`).
- **Peer seeding** (parent: TBD), GPU to GPU from a peer with the same
  parallel layout (sglang `docs/docs/advanced_features/rfork.mdx`,
  `model_loader/remote_instance_weight_loader_utils.py:28-31`). It moves
  weights, so it reopens the ownership decision, and a seeded engine reports
  `"default"` unless the flow sets its version (*inferred*).
- **Companion services** (parent: TBD) already run as ordinary
  InferenceServices with AcceleratorQuota, KEDA (`AutoscalerClass` in
  `autoscaler_types.go`) and `ttlSecondsAfterCreation`
  (`inference_service.go`). A docs recipe.

### Anticipated objections

Q. *"A repaired engine serving step-0 weights is the worst failure here. Why
not ship the hold now?"*
A. Because no consumer this OEP examined can use it yet, and a hold nobody releases
strands capacity instead of protecting anyone. miles already gates new engines
in its own router, and smg cannot refit a pod it does not list. Part 3 makes
the failure visible now. OEP-0032.1 adds the hold once a consumer exists.

Q. *"Why poll? The framework knows every version it sets."*
A. The framework knows what it sent, not what an engine serves after a crash
or a repair. A reading from the engine is the only source that survives OME's
own replacements. A push model is Open Question 5.

## Design Details

### API

| Field | Where | Rules |
|---|---|---|
| `spec.weightVersionEndpoint.port` | ServingRuntime, ClusterServingRuntime | required in the block; a container port name |
| `spec.weightVersionEndpoint.path` | same | required; an absolute path with no query |
| `spec.weightVersionEndpoint.field` | same | required; a top-level JSON key |
| `spec.engine.weightVersion`, `spec.decoder.weightVersion` | InferenceService | `tracking` bool; `maxLag` integer ≥ 0, required when `tracking` |
| `spec.weightVersion` | InferenceReplica | `tracking`, `maxLag`, and `endpoint` with the runtime block's fields. A user field under OEP-0026's split: the InferenceService controller writes it on a projected replica, the creator on a standalone one |
| `ome.io/weight-version-target` | InferenceReplica annotation | a string of at most `maxVersionLength`; never on pods |

Runtime inheritance merges the endpoint block like any other spec field, child
over parent (`Merge` in `pkg/runtimeinheritance/merge.go`).

Status, as `status.weightVersion` on the IR and in the InferenceService's
per-component status:

```yaml
weightVersion:
  target: "42"
  targetSource: Annotation        # Annotation | HighestObserved | None
  maxLag: 1
  instances: {current: 7, stale: 1, unknown: 0}
  lowestVersion: "41"
  highestVersion: "42"
  lastChangeTime: "2026-11-09T12:00:00Z"
  conditions:
  - {type: WeightsTracked, status: "True", reason: Observing}
  - {type: WeightsCurrent, status: "False", reason: Converging}
```

`WeightsTracked` says whether OME can read versions (`Observing`,
`NoEndpoint`, `NotConfigured`, `ReadFailures`). `WeightsCurrent` says whether
every Instance is current (`Converged`, `Converging`, `NotConverged`,
`NoTarget`). *Choice: conditions inside the block*, so the InferenceService's
top-level condition set does not change.

### Admission

The InferenceService webhook rejects:

- `weightVersion` on the router, which serves no weights, and on the encoder,
  which no runtime in the tree runs yet (OEP-0028, its Open Question 1);
- `tracking: true` without `maxLag`, and a negative `maxLag`;
- `weightVersion` on a component that does not resolve to OMENative, because
  the poller lives in the InferenceReplica controller;
- `ome.io/weight-version-target` on the service or in a component's declared
  annotations ([Part 3](#part-3-served-version-observation)).

The InferenceReplica webhook applies the same rules to a standalone IR, and
requires `endpoint` on one with inline runners. These rules read no other
object: tracking on a runtime without the endpoint block is admitted, and the
render reports `WeightsTracked=False`, reason `NoEndpoint`. The service webhook
already skips its runtime check when `autoSync` is false
(`validateRuntimeOnlyAvailability` in
`pkg/webhook/admission/isvc/inference_service_validation.go`), and OEP-0029
proposes the same render-time rule (its section
"`AutoscalerPolicy.spec.signal`").

### Configuration

A new `weightTracking` block in `inferenceservice-config`. `charts/ome-resources`
renders it only when its value is set, as it does `podDisruptionBudget`
(`charts/ome-resources/templates/ome-controller/configmap.yaml`).

| Key | Meaning |
|---|---|
| `interval` | time between two readings of one engine |
| `timeout` | deadline of one reading |
| `maxConcurrentRequests` | workers in the poller's pool, and its queue bound |
| `maxResponseBytes` | body bytes read per reading |
| `maxVersionLength` | longest accepted version string |
| `readFailureGrace` | how long reads of one pod fail before it is marked unreadable |
| `convergenceTimeout` | time after a target change before `WeightsCurrent` turns `NotConverged` |

Every key is required when the block is present, and the manager refuses to
start on a bad value, as it does for the routing observer
(`ObserverConfig.Validate` in `placement/routing/config.go`). Without the block
no poller runs, and tracked components report `WeightsTracked=False`, reason
`NotConfigured`.

### Target and comparison

1. If the replica carries `ome.io/weight-version-target`, its value is the
   target.
2. Otherwise, if any usable reading parses as a base-10 integer, the target is
   the highest integer read, recomputed on every reconcile and never stored.
   So a new run that restarts its numbering, or one engine set high by hand,
   moves it only while those readings exist. It drives status and the
   scale-down order only. OEP-0032.1's hold would require rule 1.
3. Otherwise there is no target. Status reports the readings, and
   `WeightsCurrent` is Unknown with reason `NoTarget`.

A reading is **usable** when it was taken since the engine's latest restart
and the pod carries no error annotation. An Instance with no usable reading is
**unknown**. Otherwise it is **current** when target and reading both parse as
integers and `reading ≥ target − maxLag`, or when either does not parse and
the strings are equal. It is **stale** when it is neither, e.g. the
`"default"` that SGLang and vLLM report before any refit (vllm
`v1/engine/core.py:161`) against an integer target. A JSON number in the field
is read as its decimal string. A framework can start engines with SGLang's
`--weight-version` flag, so a fresh engine does not report `"default"`.

### RBAC

No new rule for OME: the manager's ClusterRole already patches pods in every
namespace (`config/rbac/role.yaml`), and alpha reads no Secret. The
framework's service account needs `patch` on `inferencereplicas`.

### Metrics and Events

| Metric | Type | Labels |
|---|---|---|
| `ome_omenative_weight_instances` | gauge | namespace, isvc, component, state (current, stale, unknown) |
| `ome_omenative_weight_lag_versions` | gauge | namespace, isvc, component; target minus the lowest integer reading |
| `ome_omenative_weight_convergence_seconds` | histogram | component; target change to every Instance current |
| `ome_omenative_weight_poll_total` | counter | result (ok, unreachable, http_error, unauthorized, unparsable, timeout) |
| `ome_omenative_weight_poll_duration_seconds` | histogram | none |

The states do not overlap, and no label carries a version, so cardinality does
not grow with a run. Events go to the InferenceService, or to a standalone IR,
as other IR Events do: `WeightsConverged`, `WeightsNotConverged`, and
`WeightVersionUnreadable` when the poller writes the error annotation. Each
fires on a transition, so none needs a rate limit.

### Rollout engine tests

Part 3 adds no Instance state: it changes which Instance a
scale-down removes, not any Instance's state. The rollout engine's tests
gain cases for the tie-break: current against stale in one group,
unknown, and a stale rebuild against a current engine. With tracking off,
every existing test of the engine passes unchanged.

### Disable and downgrade

- Without the `weightTracking` block at manager start, no poller runs. The
  annotations stay on the pods until the pods go, and nothing reads them.
- `tracking: false` stops reads for that component and drops its status block.
- Rolling the manager back to a release without this OEP strands nothing,
  because nothing waits on a reading. The old manager ignores the annotations,
  its status writes prune the unknown block, and the scale-down order reverts.
  OEP-0032.1's hold would change that.

### Failure modes

| Failure | What happens | Mitigation |
|---|---|---|
| Poller stalled | readings stop changing | Status keeps the last readings. New and restarted engines count as unknown, since no reading matches their identity. Poll metrics show the stall. |
| Endpoint 404s, or the port name is missing | reads fail | After `readFailureGrace` the poller writes the error annotation, and an Event names the pod. The Instance counts as unknown. |
| Version unparsable or too long | reading rejected | As above, with the reason in the Event. |
| No target annotation | rule 2 derives a status target, or rule 3 leaves none | Frameworks with non-integer versions write the annotation. |
| Framework stops mid-run | engines keep their last version | `WeightsCurrent` turns `NotConverged` after `convergenceTimeout`. OME takes no action. |
| A NetworkPolicy blocks the manager | reads time out | The Part 1 example admits the manager. A stricter policy shows as unreadable pods. |

## Test Plan

- **Unit.** Version parsing and the length bound, comparison and lag, target
  rules 1–3, aggregation, the admission matrix, the scale-down tie-break, the
  pod watch filter, and the poller's identity steps (a restart during a read,
  a same-name replacement). Existing scale-down tests pass unchanged with
  tracking off.
- **Contract test (Part 2).** A Go test that fails when a contract label, the
  headless Service shape, the rank variables or the replica name rule changes.
- **Helm goldens.** Only `helm lint` and a pre-commit render of the defaults
  cover `ome-serving` today. Unlike the other four core charts, it has no
  `tests/render_test.sh` (the `helm-lint` target in `Makefile`). New goldens
  from `helm template` show `rlGeneration` rendering the OMENative mode,
  `autoSync: false`, `migrationPolicy.mode: Never`, the probes, the admin key
  and `terminationGracePeriodSeconds`, plus the placement and the budget when
  set. They also show it refusing to render without a startup budget or an
  explicit image.
- **envtest.** The poller against an HTTP server standing in for engine pods,
  with pod IPs on loopback: writes only on change, the restart-count rule, and
  an unreadable pod after the grace. A target annotation queues an IR
  reconcile and leaves the revision unchanged. A new reading queues an IR
  reconcile with no other pod change.
- **Rollout engine tests**: the tie-break cases above.
- **KIND.** The fake serving image the KIND tests run serves only `/healthz`
  today. It gains `/model_info` with a settable version and a pause switch,
  during which `/health` answers 200, as SGLang's does with generation off,
  and `/health_generate` hangs. One spec pauses for twice the liveness window
  and sees no NotReady and no restart. Another deletes a pod mid-run and sees
  the replacement go from unknown to stale to current. One run applies the
  Part 1 NetworkPolicy example on an enforcing CNI, or the example is marked
  untested.
- **GPU smoke test.** SGLang with a small model and a scripted refit loop
  (pause, `update_weights_from_disk`, `update_weight_version`, continue), or
  miles' quick start (`docs/getting-started/quick-start.md`) pointed at OME
  engines through `--rollout-external-engine-addrs`
  (`docs/advanced/disaggregated-rollout.md:81-96`). Where it runs is TBD.

## Graduation Criteria

- **Alpha:** Parts 1–3, with the contract test, the Helm goldens and the KIND
  specs green.
- **Beta:** one named framework integration completes a run of several hours
  with at least one engine replaced in the middle. During refits no probe
  fails and OME starts no disruption. OME's per-pod readings match the
  framework's per-sample served versions. Polling cost is measured (Open
  Question 5). One release passes without a field rename. OEP-0032.1 and
  OEP-0032.2 are designed.
- **Stable:** TBD.

## Drawbacks

- **Polling load:** one GET per engine per interval, and one write and one
  queued IR reconcile per engine per refit.
- **New API for a niche:** a runtime block, a component block, a replica
  annotation and a status block. Part 3 does nothing until a component opts
  in.
- **No routing guarantee yet.** Part 3 shows a stale engine but does not keep
  it out of OME-managed routing. That waits for OEP-0032.1.
- **A hung engine can stay in rotation.** The cheap liveness probe misses a
  hung scheduler. SGLang's watchdog crashes the server when a forward batch
  stalls for `--watchdog-timeout`, 300 s by default (sglang
  `arg_groups/fields/device.py:66-69`), and the container restarts on base
  weights. A hang outside a forward batch stays, and smg's RL flags turn off
  smg's health checks. Only the framework's deep check, or Part 1's optional
  deep liveness, removes it.

## Alternatives

a. **Do nothing.** Frameworks run their own charts, e.g. miles' Helm chart
   with one LeaderWorkerSet per pool and no gang scheduling, Kueue or RDMA
   (`charts/miles-run/templates/_pool.tpl:17`). *Tradeoff:* engines get no
   quota, gangs, RDMA or repair from OME.
b. **One BaseModel and one deployment rollout per weight version.**
   *Tradeoff:* a restart per step, i.e. minutes of cold start on GPUs, and
   longer on accelerators that compile at start (*unverified*). OME's in-place
   update patches container images only, and any other pod-spec change
   recreates the pods (the `Update` comment and `inPlaceEligible` in
   `workload/ops/update.go`).
c. **A WeightStream CRD and an OME refit agent** that pulls published versions
   and applies them. *Tradeoff:* no publication format is shared across
   frameworks, and it duplicates the framework's transport. Defer.
d. **An RLRun composite CRD** for the trainer, the pools and the companions.
   *Tradeoff:* large scope, and it drifts toward a trainer API. Defer.
e. **Router only:** put versions in smg and change nothing in OME.
   *Tradeoff:* a repair still serves step-0 weights to Service clients, and
   OME's status and scale-down stay blind. Complementary, not sufficient.
f. **The framework creates standalone InferenceReplicas** (OEP-0026) instead of
   LeaderWorkerSets. *Tradeoff:* it adopts OME's API, and gains OME's quota,
   gangs, RDMA and slices. It loses `autoSync`'s protection: the IR webhook
   rejects a `runtimeRef` that sets `autoSync: false` or a revision, and the
   live runtime always renders (`RuntimeRef` in `inferencereplica_types.go`).
   Complementary and encouraged. It uses Part 2's contract.
g. **The engine reports not ready until its first refit:** a readiness check
   that fails while `/model_info` reports the boot version (`"default"`). It
   stays green through pauses and turns red at once on a restart in place.
   *Tradeoff:* it needs an exec probe or a new SGLang endpoint,
   InstanceReadyTimeout must cover the wait for the first refit, Part 2's "up"
   must move to the container's started flag, and smg still cannot reach a
   NotReady pod. A candidate for OEP-0032.1.

**I recommend Parts 1–3 plus encouraging (f).** Together they answer failures
1 and 4, and narrow 2, 3 and 5, without OME moving weights or learning a
framework. Failure 2 needs a hold, and a hold needs a consumer: OEP-0032.1
chooses between (g) and a serving-gate hold once one exists. Revisit (c) and
(d) after alpha.

## Open Questions

1. **Router control-only workers.** Should smg track NotReady pods as
   control-only workers, off the data path, so it can refit a held engine?
   This gates OEP-0032.1. Owner: smg maintainers, through an smg issue.
2. **TPU.** Can an outside framework refit tpu-inference through vLLM's
   weight-update session, and does that recompile? Does an SGLang TPU backend's
   `update_weights_from_disk`, after `/pull_weights` brings the local
   checkpoint up to date, recompile on TPU, and how long does it pause? A
   spike on one TPU slice would answer it. Owner: TBD.
3. **Version semantics.** Opaque strings or integers, and should OME derive a
   status target at all? Leaning: keep rule 2, for status only. Owner: the
   author.
4. **PD versions.** Must a PD pair serve one version? OME can only report each
   side. Matching per request is the router's job. Owner: TBD.
5. **Polling or push.** Is polling affordable at a thousand engines, or should
   the engine report through a pod condition or annotation? Owner: the Part 3
   implementer, who measures before alpha exit.
6. **Engine keys.** Should the version endpoint support a key, e.g. a Secret
   named on the component block? The poller would read it live behind a cache,
   as canary analysis does to avoid a cluster-wide Secret informer
   (`resolveBearerToken` in
   `inferenceservice/reconcilers/omenative/canary/analysis_sampler.go`).
   Owner: TBD.
7. **NetworkPolicy.** Should OME render one, or keep the documented example?
   Owner: TBD.
8. **One setting.** Should Part 1's settings become one lifecycle setting on
   the service, or an `sglang-rl` runtime preset? Owner: TBD.
9. **Materializing versions.** If OME served the topology miles calls an
   "external rollout service", who would materialize published versions:
   alternative (c), or a service outside OME? Owner: TBD.

This applies to OMENative engine and decoder components whose engines report a
version over HTTP: SGLang v0.5.8 or later on its Python frontend, and vLLM in
dev mode. Implementation starts with Parts 1 and 2, which change no controller
behavior. Part 2 adds one Go test.
