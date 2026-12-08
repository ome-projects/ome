# OEP-0035: Generic ServingRuntimes + ISVC-driven tuning

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Part A: Authoring convention — runtimes are engine-level, tuning is ISVC-level](#part-a-authoring-convention--runtimes-are-engine-level-tuning-is-isvc-level)
  - [Part B: Inheritance — validation webhook + runtime controller](#part-b-inheritance--validation-webhook--runtime-controller)
  - [Part C: Engine preset — small mutating webhook for configured engines](#part-c-engine-preset--small-mutating-webhook-for-configured-engines)
  - [User Stories](#user-stories)
  - [Notes/Constraints/Caveats](#notes--constraints--caveats)
  - [Risks and Mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Env var substitution semantics](#env-var-substitution-semantics)
  - [Inheritance annotations + merge contract](#inheritance-annotations--merge-contract)
  - [Scope rules](#scope-rules)
  - [Webhook validation](#webhook-validation-no-mutation)
  - [Adoption path](#adoption-path)
  - [Test Plan](#test-plan)
- [Implementation](#implementation)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

This OEP addresses ServingRuntime YAML bloat (100-500 lines per
runtime, with the same boilerplate repeated in every runtime of a
fleet) through three complementary changes:

1. **Authoring convention (no code change)**: write *engine-level*
   runtimes — one per (engine, deployment mode) combination — whose
   commands use `$(VAR)` placeholders for model-specific tuning. ISVCs
   supply the env vars. Kubernetes substitutes `$(VAR)` in
   `command`/`args` at pod-create time; nothing new for OME to
   implement.
2. **Inheritance via validating webhook + shared resolver + runtime
   controller**: two annotations on ServingRuntime
   (`ome.io/runtime-profile` + `ome.io/inherit-from`), a small webhook
   (validation only), a resolver that merges a runtime's inheritance
   chain wherever the runtime is read, and a runtime controller that
   reports each chain's health in `Status.InheritanceChain` and an
   `InheritanceReady` condition. Lets the remaining infra boilerplate
   (multus, NCCL envs, GPU/RDMA resources, dshm volume) live in a
   single cluster-wide *profile* runtime that the small set of engine
   runtimes inherit. Multi-level chains supported.
3. **Engine preset mutating webhook**: one annotation
   (`ome.io/engine: <name>`) makes the webhook fill in image + command
   + ports + env defaults from the preset of that name. Presets are
   configuration: the `runtimePresets` block of the
   `inferenceservice-config` ConfigMap holds one `ServingRuntimeSpec`
   per engine name, and the chart ships `sglang-pd` (vLLM / TGI are
   entries an operator can add). Researchers write ~10 lines of YAML
   and get a working runtime. Deliberately mutating — the "referenced
   thing" is the installation's own configuration, so the staleness
   window that ruled out mutation in Part B doesn't apply.

Together, an example fleet goes from ten model-specific runtimes (each 400-500
lines) to ~3 engine runtimes (each ~150 lines after inheritance) +
1-N infra profiles. Per-model ISVCs grow by ~15 lines of tuning env
vars in exchange. Researchers using the engine preset write ~10
lines of runtime + ~10 lines of ISVC tuning.

Net change in YAML for that example 10-model fleet:
**~5500 → ~1500 lines**, with the per-model surface concentrated in
ISVCs where it belongs (model teams own ISVCs; platform owns runtimes
and profiles).

## Motivation

The ServingRuntime CRD exists so that many InferenceServices can share
one engine configuration. In practice, every new model variant gets its
own ServingRuntime (`srt-deepseek-v3`, `srt-mistral-7b-instruct`,
`srt-kimi-k2-pd`, `srt-deepseek-rdma-pd`, …) because **model-specific
tuning is hardcoded directly into `runner.command`**:

```yaml
command:
  - python3
  - -m
  - sglang.launch_server
  - --model-path=$(MODEL_PATH)      # already parameterized — proof the pattern works
  - --tp-size=8                     # model-specific
  - --quantization=fp8              # model-specific
  - --context-length=131072         # model-specific
  - --mem-fraction-static=0.849     # model-specific
  - --chunked-prefill-size=524288   # model-specific
  - --moe-a2a-backend=deepep        # model-specific
  ...
```

A new model variant ⇒ new ServingRuntime. The CRD's purpose (one
runtime, many ISVCs) is defeated.

A second source of bloat is **infrastructure boilerplate** that
repeats across every runtime regardless of model:

- one multus network annotation per RDMA interface
- `arm64` node selector + `nvidia.com/gpu` toleration
- a memory-backed `dshm` volume + `tmp-storage` volumes + matching mounts
- ~15 `NCCL_*` / `CUDA_*` env vars
- `nvidia.com/gpu: 4` + `rdma/ib: 4` resources, `IPC_LOCK` capability
- Prometheus scrape annotations, probe shapes

For a typical PD runtime, infra is ~75% of the YAML.

### Goals

- ServingRuntime authoring becomes engine-level: one runtime per
  (engine, deployment mode) — e.g. `srt-sglang-rt`, `srt-sglang-pd`,
  `srt-vllm-rt` — not one per model.
- Per-model tuning lives on the ISVC via env vars that the runtime
  command consumes via `$(VAR)` substitution.
- Infra-level fields (multus, node selector, tolerations, NCCL envs,
  GPU/RDMA resources, dshm volumes) live in a single infra profile
  per cluster shape; engine runtimes inherit via annotation.
- No new CRD. The annotations, a validating webhook, a small mutating
  webhook and two status fields are the entire API addition.
- Controller stays declarative — sees fully-merged runtimes,
  unchanged behaviour.
- Operator decoupled from engine: profiles describe **cluster
  infrastructure**, engine runtimes describe **engine wrappers**;
  neither knows about specific models.

### Non-Goals

- **No new CRD.** The "profile" concept is just a ServingRuntime with
  `ome.io/runtime-profile: "true"` + `disabled: true`. Scope (cluster
  vs namespace) reuses ServingRuntime's existing scoping.
- **No engine-specific field validation** in OME. The webhook merges
  generic Pod/Container fragments; it does not know what
  `--tp-size` means.
- **No deep merge of `command` / `args` lists.** Inherited commands
  are taken verbatim; overriders replace the whole list. Per-flag
  patching is explicitly out of scope (see [Alternatives](#alternatives)
  for why).
- **No stored merged spec.** A runtime's stored form stays as its
  author wrote it. The merge happens when the runtime is read, so a
  profile edit reaches the runtimes that inherit from it without
  re-applying them.

## Proposal

### Part A: Authoring convention — runtimes are engine-level, tuning is ISVC-level

This part is **documentation + migration**, no code.

A ServingRuntime defines an engine wrapper. Its command uses `$(VAR)`
placeholders for every value that varies between models. ISVCs supply
those values via env vars on `spec.engine.runner.env` (or
`spec.decoder.runner.env`).

```yaml
# ONE runtime per engine + deployment mode
kind: ClusterServingRuntime
metadata:
  name: srt-sglang-pd
spec:
  supportedModelFormats:
    - {modelArchitecture: Llama4ForCausalLM, ...}
    - {modelArchitecture: MistralForCausalLM, ...}
    - {modelArchitecture: MixtralForCausalLM, ...}
    - {modelArchitecture: DeepSeekV3ForCausalLM, ...}
    # … all architectures sglang-PD supports
  engineConfig:
    runner:
      image: ghcr.io/.../sglang:stable
      command:
        - python3
        - -m
        - sglang.launch_server
        - --model-path=$(MODEL_PATH)
        - --tp-size=$(TP_SIZE)
        - --quantization=$(QUANTIZATION)
        - --context-length=$(CONTEXT_LENGTH)
        - --mem-fraction-static=$(MEM_FRACTION)
        - --chunked-prefill-size=$(CHUNKED_PREFILL_SIZE)
        - --moe-a2a-backend=$(MOE_A2A_BACKEND)
        - --disaggregation-mode=prefill
        - --disaggregation-bootstrap-port=8998
        - --disaggregation-transfer-backend=$(DISAGG_BACKEND)
```

```yaml
# Every model variant is a short ISVC
kind: InferenceService
metadata: {name: example-model, namespace: team-a}
spec:
  model: {name: example-model}
  runtime: {name: srt-sglang-pd}
  engine:
    runner:
      env:
        - {name: TP_SIZE,              value: "8"}
        - {name: QUANTIZATION,         value: fp8}
        - {name: CONTEXT_LENGTH,       value: "131072"}
        - {name: MEM_FRACTION,         value: "0.849"}
        - {name: CHUNKED_PREFILL_SIZE, value: "524288"}
        - {name: MOE_A2A_BACKEND,      value: deepep}
        - {name: DISAGG_BACKEND,       value: nixl}
```

Kubernetes substitutes `$(VAR)` in `command`/`args` at pod-create time
from the container's own env list. This is built-in container behaviour
(see [Env var substitution semantics](#env-var-substitution-semantics))
and requires **zero OME changes**.

The existing OME merge of ISVC.spec.engine.runner into the runtime's
runner already appends the ISVC's env entries onto the runner
container, which is exactly what `$(VAR)` substitution needs.

### Part B: Inheritance — validation webhook + runtime controller

The infra layer (75% of every runtime's YAML) is the same across all
engine runtimes that target the same cluster. Express it once as a
profile; engine runtimes inherit.

Inheritance is **multi-level** — a runtime can inherit from another
runtime that itself inherits from a profile, etc. Two pieces do the
work.

A shared **resolver** (`pkg/runtimeinheritance`) produces the merged
spec:

- It walks the `ome.io/inherit-from` chain to its root and merges it
  root first, each child over its merged ancestors.
- Every consumer that reads a runtime calls it and gets the merged
  spec in memory: `runtimeselector.GetRuntime`, or the helpers
  `ResolveClusterRuntime` / `ResolveNamespacedRuntime` directly.
- No merged spec is stored. It would be large, and every runtime would
  carry a copy.

A small **runtime controller** reports the health of each chain:

- **On any runtime change** (Create / Update / Delete), the controller
  re-resolves that runtime — walking `ome.io/inherit-from` chain to
  its root — and stores the names it walked on the runtime's own
  `Status.InheritanceChain`.
- **For each runtime whose chain transitively includes the changed
  one**, the controller re-resolves and updates their status too.
  Dependents are found by scanning runtimes' annotations (small N;
  realistic deployments have well under 100 runtimes).
- **A condition `InheritanceReady`** reflects whether the chain
  resolves cleanly. Its False reasons are `ParentNotFound` (a missing
  parent, or one outside the allowed scope), `InheritanceCycle`,
  `MaxDepthExceeded` and `ResolverError`.

The ISVC controller reads the merged spec through the resolver:

```
ISVC reconcile (every reconcile):
  spec = GetRuntime(B)             # walks B's chain, merges root first
  if the chain does not resolve → fail the reconcile + Warning event on ISVC
  MergeRuntimeSpecs(isvc, spec)    # existing
  generate pod spec
```

An N-deep chain costs N reads per resolve. They come from the
controller-runtime client's cache, so they are local.

A validating-only webhook on `ServingRuntime` / `ClusterServingRuntime`
provides fast CRUD-time feedback before any consumer reads the
runtime:

- `inherit-from` target exists
- Scope rules satisfied (cluster→cluster only; namespace→cluster or same-ns)
- Profile invariants (`runtime-profile: "true"` ⇒ `disabled: true`)
- Cycle detection (chain walk; webhook bails on first repeat)
- Depth limit (`servingRuntime.inheritMaxDepth` in the
  `inferenceservice-config` ConfigMap; the chart sets 5 — guard
  against pathological graphs)

The webhook **does not mutate the runtime**. `kubectl get csr -o yaml`
shows exactly what the operator wrote, alongside
`Status.InheritanceChain` for visibility into which runtimes the
resolver merges.

A "profile" is structurally a ServingRuntime carrying only infra
fields, marked with one annotation and disabled so it can't be
selected:

```yaml
kind: ClusterServingRuntime
metadata:
  name: profile-gpu-rdma
  annotations:
    ome.io/runtime-profile: "true"
spec:
  disabled: true
  engineConfig:
    nodeSelector: {kubernetes.io/arch: arm64}
    tolerations: [{key: nvidia.com/gpu, operator: Exists, effect: NoSchedule}]
    annotations:
      k8s.v1.cni.cncf.io/networks: '[…one entry per RDMA interface…]'
      prometheus.io/scrape: "true"
      prometheus.io/port: "30000"
    volumes:
      - {name: dshm, emptyDir: {medium: Memory, sizeLimit: 940Gi}}
      - {name: tmp-storage, emptyDir: {}}
    runner:
      env:
        - {name: NCCL_MNNVL_ENABLE,        value: "1"}
        - {name: NCCL_CUMEM_ENABLE,        value: "1"}
        - {name: NCCL_IB_ADDR_FAMILY,      value: AF_INET6}
        - {name: NCCL_SOCKET_IFNAME,       value: eth0}
        - {name: NCCL_SOCKET_FAMILY,       value: AF_INET6}
        - {name: CUDA_ENABLE_COREDUMP_ON_EXCEPTION, value: "1"}
        - {name: SGLANG_HOST_IP, valueFrom: {fieldRef: {fieldPath: status.podIP}}}
        # … etc
      resources:
        requests: {nvidia.com/gpu: "4", rdma/ib: "4"}
        limits:   {nvidia.com/gpu: "4", rdma/ib: "4"}
      volumeMounts:
        - {name: dshm, mountPath: /dev/shm}
        - {name: tmp-storage, mountPath: /tmp}
      securityContext:
        capabilities: {add: [IPC_LOCK, SYS_PTRACE]}
        privileged: true
```

An engine runtime inherits via annotation:

```yaml
kind: ClusterServingRuntime
metadata:
  name: srt-sglang-pd
  annotations:
    ome.io/inherit-from: profile-gpu-rdma
spec:
  supportedModelFormats: [...]
  engineConfig:
    runner:
      image: ghcr.io/.../sglang:stable
      command: [python3, -m, sglang.launch_server, --tp-size=$(TP_SIZE), ...]
      # NO env block, NO resources, NO volumeMounts, NO securityContext —
      # inherited from profile
  decoderConfig:
    runner:
      image: ghcr.io/.../sglang:stable
      command: [python3, -m, sglang.launch_server, …, --disaggregation-mode=decode]
```

At ISVC reconcile time, the controller:

1. Fetches the referenced runtime B through
   `runtimeselector.GetRuntime`.
2. **New:** if B carries `ome.io/inherit-from: <profile>`, the
   resolver fetches the profile and calls `runtimeinheritance.Merge`
   (sibling to the existing `MergeRuntimeSpecs`), which fills profile
   fields into B's unset positions, in memory.
3. Continues with `MergeRuntimeSpecs(isvc, mergedB)` — existing
   behaviour.
4. Generates the pod spec from the result.

The validating webhook (above) gives operators fast feedback on
referential mistakes (missing profile, scope violation) at CRUD time,
but does **not** rewrite the runtime. Stored state stays sparse, and
profile updates flow through to existing ISVCs on the next reconcile.

### Part C: Engine preset — small mutating webhook for configured engines

Parts A and B cover the operator-authored layers. Researchers want
even less — pick an engine by name, get a working runtime with no
YAML beyond `supportedModelFormats`. This part adds a small,
*deliberately opinionated* mutating webhook that recognizes
`ome.io/engine: <name>` and injects engine-specific defaults from
the preset of that name. The presets are configuration: the
`runtimePresets` block of the `inferenceservice-config` ConfigMap
holds one `ServingRuntimeSpec` per engine name. The binary carries no
preset of its own; the chart values supply them.

The annotation:

```yaml
kind: ServingRuntime
metadata:
  name: my-llama
  namespace: my-team
  annotations: {ome.io/engine: sglang-pd}
spec:
  supportedModelFormats: [{modelArchitecture: LlamaForCausalLM, ...}]
```

The webhook injects `engineConfig.runner.{image, command, env, ports}`
+ matching `decoderConfig` + `routerConfig` from the configured
`sglang-pd` preset. Researcher writes ~10 lines of YAML; the pod
spec that materializes is identical to what a hand-written 200-line
runtime would produce.

#### Why a mutating webhook here, after rejecting it for Part B

The staleness concern that drove Part B to read-time merge
**does not apply to engine presets**. The "referenced thing" for an
inheritance annotation is a `ClusterServingRuntime` that operators
edit independently — drift between admission and runtime is real. The
"referenced thing" for an engine preset is **the installation's own
configuration**, which changes only when the operator upgrades the
chart or edits its values. The drift window matches the upgrade
cadence, and operators expect re-reconciliation when they upgrade.

So mutation at CRUD is the right shape: stored expanded means
`kubectl get csr -o yaml` shows exactly what the pod will use, with
no controller indirection.

#### Code shape

Package `pkg/webhook/admission/runtimepreset/` with two files:

- **`presets.go`** — reads the `runtimePresets` block of the
  `inferenceservice-config` ConfigMap into a table from engine name
  to `*v1beta1.ServingRuntimeSpec`. A preset's Container.command uses
  `$(VAR)` placeholders for everything that varies per model
  (composes with Part A). An absent block is an empty table.

- **`mutator.go`** — the mutating handlers for `ServingRuntime` and
  `ClusterServingRuntime`. Reads the `ome.io/engine` annotation;
  rejects a value the table does not name, listing the names it does;
  otherwise applies the preset via the merge helper and returns the
  JSON patch.

The merge is `runtimeinheritance.Merge`, the fill-only-nil merger of
Part B's resolver. The preset fills unset positions on the runtime;
the runtime always wins on collision.

The table maps annotation value → preset spec:

```json
{
  "sglang-pd": {
    "engineConfig":  { "runner": { "image": "...", "command": ["..."] } },
    "decoderConfig": { "runner": { "...": "..." } },
    "routerConfig":  { "runner": { "...": "..." } }
  }
}
```

Adding vLLM or TGI is one more entry in the block. No webhook
changes, no merge changes, no code touched.

#### How Part C composes with A and B

The three parts are independent and stack cleanly. A researcher can
use any combination:

| Researcher writes | Part A (`$(VAR)`) | Part B (inherit-from) | Part C (engine) |
|---|---|---|---|
| Fully hand-written runtime | optional | no | no |
| Inherits from operator profile | optional | yes | no |
| Picks built-in engine | applied by preset | no | yes |
| Picks built-in engine **AND** inherits operator infra profile | applied by preset | yes | yes |

The last row is the "researcher happy + platform consistent" case:

```yaml
metadata:
  annotations:
    ome.io/engine: sglang-pd                       # configured engine preset (Part C)
    ome.io/inherit-from: profile-gpu-rdma     # operator infra profile (Part B)
```

Ordering: Part C's webhook runs at admission (mutates stored runtime
with engine defaults). Part B's resolver runs on demand at consumer
call sites, sees the now-engine-populated runtime, walks the
inherit-from chain, and fills remaining gaps from the operator infra
profile. The ISVC controller calls the resolver to get the merged
spec. Both merges are fill-only-nil, so order is commutative for any
field set by exactly one source.

#### What ships

- The chart ships one preset, `sglang-pd` (chart value
  `ome.runtimePresets`).
- The handlers live in `pkg/webhook/admission/runtimepreset/` and are
  registered in `cmd/manager/main.go`.
- Unit tests compare the shipped `sglang-pd` preset with a recorded
  copy, and apply it to a bare runtime to check the injected defaults.

vLLM, TGI, sglang-rt, etc. are entries an operator adds to the block
when needed.

#### Trade-off acknowledged

Part C puts engine-specific knowledge into the installation's
configuration. Whoever owns the chart values becomes the gatekeeper
for "what's a built-in engine." Operators who want full control author
their own profiles via Part B; the engine annotation is for the lane
that values short YAML over flexibility.

### User Stories

#### Story 1: New model variant

Operator wants to serve a new Llama variant. Today: clones an existing
~500-line runtime, edits 5 lines for the new model's tuning, sends a
PR. After: writes a 50-line ISVC. Zero new runtimes.

#### Story 2: Cluster hardware upgrade

A platform team rolls out a new node class (e.g. nodes with fewer RDMA
interfaces). Today: touches every model-specific runtime to update
resources + multus annotations. After: updates **one** profile
(`profile-gpu-rdma` → `profile-gpu-rdma-v2`). Engine
runtimes and ISVCs unchanged. ISVCs that reference an engine runtime
inheriting from the profile pick up the new infra on their next
reconcile, which the profile edit triggers. New pods spawned after
that point have the new infra; existing pods keep running until
they're naturally rolled.

#### Story 3: Engine version bump

Platform team upgrades the sglang image. Today: updates the image
field on 10 runtimes. After: updates 1 engine runtime
(`srt-sglang-pd`), 1 ISVC roll per model.

#### Story 4: Researcher spins up a new engine end-to-end (Part C)

Researcher wants to serve a Mistral model with sglang. Today: copies
an existing 500-line sglang runtime, edits 5 lines. After:

```yaml
kind: ServingRuntime
metadata: {name: my-mistral, namespace: my-team, annotations: {ome.io/engine: sglang-rt}}
spec:
  supportedModelFormats: [{modelArchitecture: MistralForCausalLM, ...}]
```

Plus a 15-line ISVC with model ref + tuning env vars. Total
researcher-authored YAML: ~25 lines. Image, command, ports, sglang
env defaults — all from the configured `sglang-rt` preset.

### Notes / Constraints / Caveats

- **`$(VAR)` substitution is per-container.** If the runtime's
  command references `$(TP_SIZE)`, that env var must exist on the
  same container's env list at pod-create time. The ISVC's
  `spec.engine.runner.env` entries get merged onto the runner
  container by OME's existing merge logic.
- **Substitution happens at pod-create time, not at ISVC reconcile.**
  Operators looking at the merged Deployment will see the raw
  `$(VAR)` strings in the spec; the actual substitution happens in
  kubelet when the container starts. `kubectl describe pod` shows the
  resolved env values.
- **`disabled: true` on profiles** prevents runtime selection from
  picking them. Webhook validates that any runtime with
  `runtime-profile: "true"` is also disabled.
- **Profile updates propagate automatically.** Merging at ISVC
  reconcile means a profile edit reaches affected ISVCs on their
  next reconcile. The ISVC controller watches runtimes and requeues
  every ISVC whose runtime's chain includes the edited one. No
  re-apply dance, no separate controller required for correctness.

### Risks and Mitigations

- **Engine that doesn't support `$(VAR)` in args.** Some engines
  parse args strictly. Mitigation: this is the standard Kubernetes
  substitution that already works on every runtime in the cluster
  (existing runtimes already use `$(MODEL_PATH)`); no new failure
  mode.
- **ISVC author forgets to set a required tuning env var.**
  `$(VAR)` substitution leaves the literal string `$(VAR)` if the
  var is unset, which the engine will reject. Mitigation: clear
  errors at engine startup; ISVC author corrects + redeploys. Future
  enhancement: a defaulting webhook can warn on missing vars (out of
  scope for this OEP).
- **Profile deleted while runtimes still inherit from it.** ISVC
  reconcile fails to fetch the profile. Mitigation: the ISVC
  reconcile fails with a Warning event that carries the resolver's
  error, and the runtime reports `InheritanceReady=False` with
  reason `ParentNotFound`; reconciler does *not* fall back to the
  un-inherited runtime spec (would be a silent regression). Operator
  either restores the profile or edits the runtime to drop the
  inherit-from annotation.
- **Inheritance cycles.** A → B → A. Mitigation: validating webhook
  walks the chain at CRUD time and rejects on first repeat.
  Defensive cycle check in the resolver as belt-and-braces (catches
  cycles introduced by out-of-order creates).
- **Deep chains slow down resolution.** Mitigation: the configured
  depth limit (the chart sets 5) caps every walk, in the webhook and
  in the resolver.
- **Operators confused by `kubectl get csr` showing profiles
  alongside real runtimes.** Mitigation: the `Disabled` printer
  column reads `true` for every profile; recommend label selector
  convention for filtering.
- **Per-reconcile merge cost.** Each reconcile fetches one extra
  object (the profile) and runs one structural merge. The profile
  is cached by the controller-runtime client, so the fetch is local.
  The merge is small (~one Pod/Container fragment). Negligible
  compared to the rest of reconcile.

## Design Details

### Env var substitution semantics

Kubernetes substitutes `$(VAR_NAME)` in `Container.command` and
`Container.args` from the container's `env` list at pod-creation
time. See the [Kubernetes documentation on dependent environment
variables](https://kubernetes.io/docs/tasks/inject-data-application/define-interdependent-environment-variables/).

OME's existing logic (`pkg/controller/v1beta1/inferenceservice/utils/reconciliation.go`,
`MergeRuntimeSpecs`) merges the ISVC's `spec.engine.runner.env` onto
the runtime's runner container env. The ISVC's env wins on duplicate
keys. After merge, both sets are present on the runner container.

This OEP adds **no substitution logic to OME**. The existing K8s
behaviour does the work.

### Inheritance annotations + merge contract

Two annotations on `ServingRuntime` / `ClusterServingRuntime`:

- `ome.io/runtime-profile: "true"` — marks this runtime as a profile.
  Profiles cannot be auto-selected by the runtime selector and must
  also set `spec.disabled: true` (webhook-enforced).
- `ome.io/inherit-from: <name>` — names the parent runtime to merge
  from. Resolved by the shared resolver wherever the runtime is read;
  the merge never overwrites explicitly-set fields on the inheriting
  runtime.

**Merge contract** (`runtimeinheritance.Merge`, a Kubernetes strategic
merge of the inheritor over the parent):

| Field type | Merge behaviour |
|---|---|
| Scalar (string, int, bool) | Inheritor wins if non-zero; otherwise take parent value |
| Map (annotations, labels, nodeSelector) | Per-key: inheritor wins on collision; union of keys |
| List with a merge key (env vars and volumes by `name`, volume mounts by `mountPath`, ports by `containerPort`) | Per-key: inheritor wins on collision; union of keys |
| Plain list (**command, args**, tolerations) | Inheritor's value replaces parent's entirely (no per-element merge) |
| Nested struct (runner, podSpec) | Recurse into the field-level merge above |

The resolver walks `engineConfig`, `decoderConfig`, `routerConfig`
independently. A parent carrying only `engineConfig` does not
contribute fields to a runtime that only declares `decoderConfig`.

#### Why command/args are wholesale-replace (and how to override one flag)

Container args have too many shapes for OME to merge intelligently
without coupling to engine conventions:

- `--port 8080` (space-separated)
- `--port=8080` (equals-separated)
- `--log-requests` (boolean toggle, no value)
- `--include foo --include bar` (repeated flag)
- `python -m mod --port 8080` (positional + flag)
- `cmd subcommand --opt value` (subcommand-style)

Per-flag merging would need a parser that knows which shape an engine
uses — exactly the engine-coupling this OEP avoids.

The override pattern is to **parameterize in the parent with
`$(VAR)`** and override the env var in the child:

```yaml
# Parent
runner:
  command: [python, -m, sgl, --port=$(PORT)]
  env: [{name: PORT, value: "8080"}]
```

```yaml
# Child — overrides ONE flag, no command duplication
runner:
  env: [{name: PORT, value: "9090"}]
  # command unset → inherited verbatim from parent
```

After merge: `command` from parent, `env` union with child winning on
`PORT`. K8s substitutes `$(PORT)=9090` at pod-create. The engine
never sees that OME was involved.

If the parent didn't parameterize what the child wants to change, the
child must copy the entire `command` list. Loses dedup for that
runtime; always works as an escape hatch.

### Scope rules

| Inheriting runtime | Allowed profile targets |
|---|---|
| `ClusterServingRuntime` | `ClusterServingRuntime` only (namespace-scoped data stays out of cluster scope) |
| `ServingRuntime` in namespace X | `ClusterServingRuntime` OR `ServingRuntime` in namespace X (same scope or strictly broader) |

The resolver looks a parent up only in these scopes: a
`ServingRuntime` in the inheritor's own namespace first, then a
`ClusterServingRuntime`. A parent anywhere else reads as missing, and
the webhook rejects the runtime with a parent-not-found error.

### Webhook validation (no mutation)

In `pkg/webhook/admission/servingruntime/` (existing validator,
extended). The webhook **does not mutate** the runtime — it only
rejects invalid combinations at CRUD time for fast operator feedback:

1. **Parent must exist + be in scope**: `inherit-from` target resolves
   to an existing runtime within the allowed scope (see
   [Scope rules](#scope-rules)).
2. **Profile must be disabled**: `runtime-profile: "true"` ⇒
   `spec.disabled: true` required. Prevents an under-specified
   profile from being auto-selected for serving.
3. **No cycles**: the webhook walks `inherit-from` to its root; on
   repeat, rejects.
4. **Depth limit**: chain length, counting the runtime itself, capped
   at `servingRuntime.inheritMaxDepth` in the
   `inferenceservice-config` ConfigMap (the chart sets 5) to bound
   resolver work and force sane composition patterns. Zero or absent
   allows any acyclic chain.

Multi-level inheritance IS supported — e.g. `srt-sglang-pd-example` ⇒
`profile-sglang-pd` ⇒ `profile-gpu-rdma` ⇒ `profile-base`
is a four-level chain that resolves cleanly. The webhook's job is
just to keep it bounded and acyclic.

### Runtime controller

Controller in `pkg/controller/v1beta1/servingruntime/`. One
reconciler handles both `ServingRuntime` and `ClusterServingRuntime`;
it branches on the namespace of the request.

**Reconcile logic** for a runtime X:

1. Walk X's inheritance chain via `ome.io/inherit-from` to its root,
   collecting `[X, X.parent, X.grandparent, ...]` (max depth from the
   same setting the webhook reads).
2. If a parent is missing (`ParentNotFound`), a cycle is detected
   (`InheritanceCycle`), the chain is too long (`MaxDepthExceeded`)
   or the resolver fails otherwise (`ResolverError`): set
   `Status.Conditions[InheritanceReady] = False` with that reason;
   keep the previous `Status.InheritanceChain`.
3. Merge root first (root → X) with the fill-only-nil contract:
   `eff = root.Spec; for each child in chain[1:]: merge child.Spec onto eff`.
   This is the walk every consumer runs; the controller discards
   `eff`.
4. Set `Status.InheritanceChain = [names...]` (root first) and
   `Status.Conditions[InheritanceReady] = True` (reason `Resolved`).

**Watch setup:**

- `For(ClusterServingRuntime{})` — direct watch on the cluster-scoped
  type.
- `Watches(ClusterServingRuntime{}, mapFunc)` — when a cluster-scoped
  runtime changes, enqueue all runtimes whose chain includes it, in
  both scopes. Mapper scans cached runtimes (through the informer the
  ISVC controller already uses) and returns reconcile requests for
  dependents.
- `Watches(ServingRuntime{}, mapFunc)` — when a namespaced runtime
  changes, enqueue it and its dependents, which are all in its own
  namespace.
- The watches pass a change of spec or of annotations and drop
  status-only writes, so the controller's own updates do not requeue
  it.

Dependent lookup is O(N) per parent change; N is the total runtime
count cluster-wide. Acceptable for realistic deployments (<100
runtimes). If N grows beyond that, add an in-memory `parent → set of
children` index.

**Cycle defence in the controller** (belt and braces with the webhook):
the chain walk tracks visited names; on repeat, returns a typed error
and sets `InheritanceReady=False` with `Reason=InheritanceCycle`.

### Status fields on ServingRuntime / ClusterServingRuntime

Two new fields on `ServingRuntimeStatus`:

```go
type ServingRuntimeStatus struct {
    // InheritanceChain lists the runtime names walked when resolving
    // the ome.io/inherit-from chain, in root-first order. Single-entry
    // list ([self]) when no inheritance. Operator-visible only:
    // consumers walk the chain in memory at use time and read no
    // pre-computed spec from status.
    // +optional
    // +listType=atomic
    InheritanceChain []string `json:"inheritanceChain,omitempty"`

    // Conditions: InheritanceReady (True / False) — informational.
    // +optional
    // +listType=map
    // +listMapKey=type
    Conditions []metav1.Condition `json:"conditions,omitempty"`
}
```

### Adoption path

Adopting this design is the largest part of the work, and it is
**operator-driven**, not code-driven. An operator takes the steps in
order and can stop after any of them.

**Step 0 (no change to the cluster)**: adopt the recommended pattern.
New runtimes are reviewed against the "engine-level, not model-level"
guideline; a runtime that hardcodes `--tp-size=N` in `command` gets
pushed back with a suggested ISVC env block.

**Step 1 (one profile, one runtime)**:
- Set `servingRuntime.inheritMaxDepth` (the chart sets 5).
- Migrate one cluster's worth of infra boilerplate into a profile
  (`profile-gpu-rdma`). Migrate one runtime
  (`srt-sglang-pd`) to inherit from it. Verify the resulting pod
  spec (after ISVC reconcile) is byte-identical to the pre-migration
  one. A runtime without inheritance resolves to its own spec, so
  the runtimes not yet migrated behave as before.

**Step 2 (gradual)**: refactor existing model-specific runtimes
into one engine runtime per (engine, mode). For each retired
runtime, the ISVCs that referenced it switch to the generic runtime
and add their tuning env vars. Coordinate with the teams that own
the models, one engine family at a time.

**Step 3 (cleanup)**: delete the old model-specific runtimes once
no ISVC references them.

**Engine presets (Part C, independent)**: keep or edit the
`sglang-pd` preset the chart ships. Researchers use
`ome.io/engine: sglang-pd` for new model serving. Add `sglang-rt`,
`vllm-*`, `tgi-*` etc. as entries of `runtimePresets` when they are
needed. This step is independent of steps 1-3.

### Test Plan

#### Unit Tests

- Resolver: each merge-behaviour row in the table above exercised
  with a 2-line fixture; bottom-up chain merge of a 4-deep chain
  produces the expected union.
- Scope rules: matrix of (inheritor scope, parent scope) →
  allowed/rejected.
- Cycle detection: webhook rejects A → B → A.
- Depth limit: webhook rejects 6-deep chain when the limit is 5.

#### Integration Tests

Envtest integration tests of the ServingRuntime webhook cover
(validation only):

- Namespace runtime trying to inherit from cross-namespace profile:
  rejected with clear message.
- Cluster runtime trying to inherit from namespace profile:
  rejected.
- Profile with `runtime-profile: "true"` but `disabled: false`:
  rejected.
- Chain exceeding max depth: rejected.

Envtest integration tests of the runtime controller cover:

- **Two-level chain resolves**: profile → runtime; runtime's
  `Status.InheritanceChain` lists both, root first;
  `InheritanceReady=True`.
- **Four-level chain resolves**: leaf runtime's
  `Status.InheritanceChain` lists all four levels, and the resolver
  returns them merged root first.
- **Parent update propagates**: edit the root profile; the next
  resolve of a dependent runtime returns the new value.
- **Parent deletion**: delete a mid-chain runtime; dependents'
  `InheritanceReady=False` with `Reason=ParentNotFound`;
  `Status.InheritanceChain` retained (not wiped) so the operator can
  see the last chain that resolved.
- **Cycle created out-of-order**: create A → B, then patch B → A;
  controller catches the cycle, sets `InheritanceReady=False` with
  `Reason=InheritanceCycle`.

Envtest integration tests of the InferenceService controller cover
(reads resolved state):

- ISVC referencing an inherited runtime: pod spec reflects the
  resolved spec (infra envs from root profile + engine command from
  runtime + tuning envs from ISVC).
- ISVC referencing a runtime whose chain does not resolve: the ISVC
  reconcile fails with a Warning event; Deployment unchanged from
  last good reconcile.
- `$(VAR)` substitution end-to-end: the resulting pod's container
  spec contains the raw `$(VAR)` string (substitution happens at
  kubelet, not OME).

Envtest integration tests of the engine preset webhook cover
(Part C):

- **Unknown engine value**: `ome.io/engine: not-a-thing` → admission
  rejects with the list of known presets in the error message.
- **Known engine, no other fields**: bare runtime with only
  `supportedModelFormats` + the annotation → stored runtime has the
  full preset's engineConfig (and decoderConfig + routerConfig for
  PD presets) merged in. Webhook DID mutate; stored form is expanded.
- **Researcher override wins**: runtime explicitly sets
  `engineConfig.runner.image = my-fork:dev` → preset's image is NOT
  applied for that field; preset still fills other unset positions.
- **Composition with Part B**: runtime carries both
  `ome.io/engine: sglang-pd` and `ome.io/inherit-from:
  profile-gpu-rdma` → the resolved spec has engine bits from
  preset + infra bits from inherited profile.

#### Manual smoke

Migrate an existing PD-disaggregated ClusterServingRuntime sample to
inherit from a profile; verify the
resulting Deployment pod spec is byte-identical to the
pre-migration one. Also create a fresh runtime
with `ome.io/engine: sglang-pd` and assert the resulting
`Deployment` pod spec equals the migrated runtime's.

## Implementation

All three parts are in place.

- **Part A** is an authoring convention. It needs no code.
- **Part B** is three pieces. The resolver is `pkg/runtimeinheritance`
  (`Resolve`, `Merge`, `ResolveClusterRuntime`,
  `ResolveNamespacedRuntime`); `runtimeselector.GetRuntime` returns
  its merged spec to every consumer. The validating webhook is in
  `pkg/webhook/admission/servingruntime/`. The runtime controller is
  in `pkg/controller/v1beta1/servingruntime/` and writes
  `Status.InheritanceChain` and the `InheritanceReady` condition. No
  merged spec is stored on the runtime (see
  [Alternatives](#alternatives)).
- **Part C** is the mutating webhook in
  `pkg/webhook/admission/runtimepreset/`. Its presets come from the
  `runtimePresets` block of the `inferenceservice-config` ConfigMap,
  and the chart ships `sglang-pd`.

Part C composes with Part B: Part C mutates the stored runtime spec
at admission, and Part B's resolver runs on the already-engine-populated
spec at consumer call sites.

## Drawbacks

- **`kubectl get csr` shows profiles alongside runnable runtimes.**
  Cosmetic. Mitigated by printer column + label-selector
  convention. Could be hidden via a discriminator field on the CRD
  if it becomes a real complaint.
- **Migration is human work.** Refactoring 10 runtimes into 3 +
  profile is mechanical but takes per-model coordination. Not
  technical risk, but project risk.
- **The merge contract is "conservative, fill-only-nil".** This is
  the safest semantics, but means an inheriting runtime can't
  *subtract* a field from the profile. Adding "explicit nil =
  unset" support is a follow-up if it comes up; deferred for now
  because it's a sharp edge in the API.
- **No deep merge of `command` / `args` lists.** An inheriting
  runtime that wants to add one flag to the profile's command must
  copy the whole command. See [Alternatives](#alternatives) for
  why we did not add per-flag patching.

## Alternatives

### Mutating webhook on runtime CRUD (merge-and-store)

Considered and rejected. The webhook would resolve the parent at
admission and persist the merged form to apiserver.

Rejected because of **staleness**: a parent update after the child
was created does not re-trigger the webhook, so existing children
keep their old merged form until operators re-apply each one. Fixing
that requires a separate controller bumping dependents when parents
change — i.e., a controller anyway, plus the webhook complexity.

### A merged spec stored on the runtime's status

Considered. The runtime controller would walk the chain once per
runtime change and store the merged spec in a status field
(`Status.EffectiveSpec`), and the ISVC reconciler would read it
instead of walking the chain.

It saves the walk on each read: a 4-deep chain means 4 fetches per
ISVC per reconcile, multiplied by every ISVC referencing a runtime in
that chain. Rejected because the merged spec is large and every
runtime would store a copy, while the fetches it saves are reads from
the client cache.

### A new `ClusterRuntimeProfile` CRD

Rejected. ServingRuntime already has both cluster and namespace
variants with worked-out scoping rules. A new CRD doubles the API
surface for no functional gain; reusing ServingRuntime with a marker
annotation costs zero new types.

### Per-flag patching of `command` / `args` (`argsMap`, `argsRemove`)

Tempting for the within-runtime PD case (engine + decoder differ
only by `--disaggregation-mode`). Rejected for v1 because:

- It introduces engine-coupling (the patch semantics assume
  `--flag=value` form, which isn't universal).
- Most of the same goal is achieved by **two profiles** —
  `profile-sglang-pd-prefill` carrying the engine command,
  `profile-sglang-pd-decode` carrying the decoder command — at the
  cost of one extra profile per engine.
- If real demand emerges (operators wanting to override one flag
  from a profile from their runtime), a follow-up can add it without
  breaking the v1 design. Easier to add later than to remove.

### Deeper merge semantics (smart list merging, JSONPath patches)

Rejected. Kubernetes' own strategic merge patch is the gold
standard, and even that has known sharp edges. The conservative
"fill-only-nil" contract is easy to explain, easy to debug, and
sufficient for the 80% case. Operators who need more can fall back
to fully-specified runtimes (no inheritance).

### Templating via Helm / kustomize at the GitOps layer

Works today; doesn't require any OME change. Rejected as the
*primary* recommendation because:

- It pushes the abstraction outside OME, so `kubectl apply -f
  some-runtime.yaml` to a non-templated apiserver doesn't get the
  same defaults.
- The merged YAML in git is the source of truth, so diff reviews
  are noisy (you see the expanded fragment).
- Doesn't compose with OME-native features (validation, status,
  controller).

Operators are still free to use Helm/kustomize on top of this OEP's
output if they want a higher-level interface.

### In-memory `parent → children` index in the runtime controller

The runtime controller does an O(N) scan of cached runtimes to find
dependents when a parent changes. For very large N (thousands of
runtimes) this scan becomes a hotspot.

An optimization: maintain an in-memory inverted index keyed by
parent name. Updated as runtimes are added/removed; lookups are
O(1).

Deferred. Realistic deployments have N < 100 and the scan is sub-ms.
Add only if a real cluster hits the limit.
