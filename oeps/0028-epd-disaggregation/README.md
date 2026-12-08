# OEP-0028: Encoder-prefill-decode (EPD) disaggregation

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
- [Terminology](#terminology)
- [Proposal](#proposal) — the (A) fixed role vs (B) stage list decision
- [Design Details](#design-details) — API, role table, data path, discovery and pairing, rollout, status, routes, admission, placement, IR, configuration, samples and KIND
- [Implementation Plan](#implementation-plan)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** Run a multimodal model's encoder in its own pods, as a fourth role
beside prefill, decode and router, so it gets its own hardware, replica count
and rollout.

Without a role of its own, the encoder (vision, audio) runs inside the prefill
pod. This OEP adds `spec.encoder` on the InferenceService and `encoderConfig` on
the ServingRuntime. OME gives encoder, prefill and router pods each other's
addresses in environment variables, as it does for prefill and decode. The
runtime still moves the embeddings, as it moves the KV cache. We add one fixed
role rather than a general list of stages, and we keep the list of roles in one
table in `pkg/apis`, so a later stage list changes that table and the few
hand-written enumerations a unit test still records, not the 217 places that
would otherwise spell out the role set.

**Status: implementable.** Alpha is built: the role table, `spec.encoder`,
`encoderConfig`, the `encoder` ComponentType, `EncoderReady` and the admission
rules below. Nothing on the beta list is built. Alpha is narrow on purpose:
single-cluster, single-pod encoders, every role OMENative, the PD gate
unchanged, and a pairing token that may only stay the same or be cleared while
an encoder is declared. The reason is the PD pair gate: it is a set of gates,
and running it once per edge is **not** safe for a chain of three roles
(counterexample in [Discovery and pairing](#discovery-and-pairing)). Public
runtimes ship EPD (vLLM since 2025-11-12, SGLang since 2025-12-14), though no
runtime in this tree is wired for it. Three questions stay open: whether the
encoder counts toward a member cluster's ready replicas on the hub, what keeps
an encoder near its prefill, and the model-ready node selector the encoder
inherits from the decoder's render.

## Motivation

**The failure mode.** A vision-language model on a PD topology carries the
vision encoder inside the prefill pod because there is nowhere else to put it.
Encoder and prefill then share one accelerator class, one replica count, one
image and one rollout, and three things break:

1. **Wrong hardware.** An encoder is small (hundreds of millions to a few
   billion parameters) and compute-bound; prefill for a large model is
   memory-bound and wants the biggest device. Co-located, the encoder gets a
   top-end accelerator it cannot fill.
2. **Wrong scaling.** Image-heavy traffic saturates the encoder while prefill
   idles; text-heavy traffic does the reverse. Per-role autoscaling
   (`spec.<role>.autoscaler`, OEP-0013) scales roles apart; an encoder that is
   not a role cannot be.
3. **Wrong rollout unit.** An encoder image fix re-rolls every prefill pod —
   minutes of warm-up per pod at 1M-token context.

PD solved the same three problems for decode by making it a role: per-role pod
sets (OEP-0007), per-revision Services and peer env (OEP-0007.1), groups over
roles (OEP-0017), the pair as the canary unit (OEP-0017.2), and the pairing
token with its gates (`coordination/gate_eval.go`, `pairing.go`,
`pairing_drain.go`, `batch_step.go`). The encoder needs one more edge in the
same mechanism.

### Goals

- An encoder pod set that scales, schedules and rolls independently of prefill
  and decode.
- Encoder, prefill and router pods discover each other per revision through
  PD's env contract; a router that lists pods by label finds encoder pods by
  `component=encoder`.
- No rollout step leaves the service without at least one serving prefill
  cohort that pairs with both a serving encoder and a serving decoder. This is
  the PD guarantee extended by one edge: some pair keeps serving, not every
  prefill. Alpha holds it through admission, beta through a chain-aware gate.
- Every site that must learn a fourth role reads one table; the hand-written
  enumerations that remain are recorded, and the record only shrinks.

### Non-Goals

- How embeddings move from encoder to prefill: the runtime owns this, as it
  owns KV transfer.
- Sharing one encoder pod set across InferenceServices (Open Question 3).
- A general N-stage pipeline API (option (B)); this OEP prepares for it only.
- RawDeployment or MultiNode encoders: everything here is OMENative.
- In alpha: multi-cluster placement of an EPD service and the referenced form
  (`spec.replicaRefs.encoder`), both beta items, and multi-pod encoders, which
  wait for a runtime that needs one (Open Question 6).

## Terminology

Each term is defined once; the consequence is part of the definition.

- **PD (prefill-decode disaggregation):** prefill and decode run as separate pod
  sets, `spec.engine` (prefill) and `spec.decoder`; each request's KV cache
  moves from a prefill pod to a decode pod.
- **InferenceService (ISVC) and InferenceReplica (IR):** the ISVC is the object
  a user writes. OME writes one IR per declared role, and the IR runs that
  role's pods.
- **OMENative:** the deployment mode in which OME's own workload engine runs a
  role's pods through its IR instead of a Deployment. Peer env, per-revision
  Services and the pair gate exist only in this mode, so a RawDeployment role
  gets none of them.
- **Role (Component):** a slot on an InferenceService that becomes one pod set
  with its own revisions and rollout: `engine` (prefill in a PD topology),
  `decoder`, `router` (`inference_service_status.go`). This OEP adds `encoder`.
  An undeclared role has no pods.
- **Piece:** the per-role config a ServingRuntime carries — `engineConfig`,
  `decoderConfig`, `routerConfig` (`servingruntime_types.go`); this OEP adds
  `encoderConfig`. An IR renders exactly one piece, chosen by its role (OEP-0026
  §5). A piece alone never creates a role: the InferenceService must declare it.
  A standalone IR declares its role through its `spec.component`
  (`inferencereplica/render.go`).
- **Edge:** an ordered pair of roles where one sends per-request state to the
  other over a runtime-owned protocol. PD has one edge, prefill→decode (KV); EPD
  adds encoder→prefill (embeddings). A request fails at the role it reaches
  first when that role has no compatible peer; the other role only idles. In PD,
  and in EPD where the router calls the encoder first, that first role is the
  sender. Where the prefill takes the request and calls the encoder (SGLang),
  a prefill with no compatible encoder fails the requests that carry media.
- **Chain:** the edges encoder→prefill→decode taken together. A request that
  needs the encoder completes only if one serving prefill cohort pairs with a
  serving encoder **and** a serving decoder. Every edge can keep a pairable
  pair while the chain has none.
- **Pairing role:** a role on an edge — `encoder`, `engine`, `decoder`. Pairing
  roles carry the pairing token; the router does not.
- **Peer env:** `OME_<PEER>_ENDPOINT` (the stable per-role Service), always set,
  and `OME_<PEER>_REVISION_ENDPOINT` (the paired revision's routing Service),
  set only when the peer has an IR whose roll target resolves
  (`inferencereplica/peer_revisions.go`). Both go on every container of a pod,
  for each other declared role, and only when the ISVC declares rollout groups
  (`coordination/discovery.go`). The IR render hook
  (`inferencereplica/render.go`) adds them last, after the revision hash is
  taken from the target ControllerRevision, so a pod's pairing is fixed for its
  life, and adding a role re-wires only pods rendered afterwards.
- **Pairing token:** `spec.rollout.pairingProtocol`, an opaque string compared
  for equality; empty pairs with anything (`rollout_types.go`). It rides the
  revision hash of every pairing role and is written on pods and per-revision
  routing Services as `ome.io/pairing-protocol`; OME never interprets it.
- **Cohort:** the serving pods of one role that carry the same pairing token.
  Two cohorts on an edge pair when their tokens are equal or either is empty.
- **Consumer-first order:** roll the receiver of an edge before its sender and
  drain the sender first (OEP-0027 Proposal 1, `paired`, not built). Only the
  "in first" half exists today: `lifecycle.prefillDecodeRoll.firstSide: decoder`
  makes each batch's engine starts wait until that batch's new decoders serve
  (`coordination/batch_step.go`). Nothing keeps old decoders until the engines
  have moved.
- **Referenced form:** `spec.replicaRefs.{engine,decoder,router}`, OEP-0026
  (`inference_service.go`): the service fronts standalone IRs it does not own.
  All roles are referenced or none. A referenced role takes its peer env and its
  pairing token from the service's `spec.rollout`, and the service writes only
  the replica's rollout-control fields.

## Proposal

### The decision: a fourth fixed role (A) or a list of stages (B)

**(A) Add `encoder` as a fourth fixed role.** API delta:

| Object | Field | Type / rule |
|---|---|---|
| InferenceService | `spec.encoder` | `*EncoderSpec` — the `DecoderSpec` fields without `Leader`, `Worker`, `TopologyKey` (single pod in alpha; [API](#api)) |
| ServingRuntime, ClusterServingRuntime | `spec.encoderConfig` | `*EncoderSpec` |
| `ComponentType` | new value `encoder` | closed set becomes four |
| InferenceReplica | `spec.component` accepts `encoder` | the webhook checks the value against the role table on create (`inferencereplica/validator.go`); the CRD field itself is a plain string |
| Scaling | `spec.scalingPolicy.proportional.anchor` enum and `ratios` keys accept `encoder` | `autoscaler_types.go`, `scalingpolicy.go` |
| Rollout | `MaxItems` 4 on `spec.rollout.groups`, `groups[].components`, `groups[].order` | `rollout_types.go` |
| Status | `status.components.encoder`, condition `EncoderReady` | map key + one constant |
| Operator config | `deploy.updateStrategy.encoder`, `deploy.replicas.defaultMaxReplicas.encoder` | chart values supply them; no in-code default |

A PD manifest is a valid EPD manifest with no encoder; nothing written today
changes meaning. Placement and routing types do not change in alpha: admission
refuses `spec.encoder` beside `spec.placement` or `spec.routing`
([Multi-cluster placement](#multi-cluster-placement)).

**(B) Generalize roles to an ordered list of stages.**

```yaml
spec:
  stages:
    - {name: vision,  role: encoder, runner: …}
    - {name: prefill, role: prefill, runner: …}
    - {name: decode,  role: decode,  runner: …}
  router: …
  rollout:
    pairs: [[vision, prefill], [prefill, decode]]   # declared edges
```

Runtime pieces become `pieces: {<role>: …}`; discovery, pairing and rollout
read the declared edges. Every ISVC and runtime in every GitOps repo changes
shape, or a conversion layer carries both shapes indefinitely.

### What each option touches

A **site** is one function, literal, declaration or switch that spells out the
role set, so a fourth role needs a decision there: a new case, field or entry,
or an explicit "not this role" (the ingress entrypoint preference and the
external Service are about 20 sites of the second kind). The census counts
non-test, non-generated code, plus charts and deployment tooling, as the tree
stood without the role table. At least one more placement site exists
(`placement/backend_preflight.go`), so read the total as about 220.

| Group | Sites | Alpha touches | (A) | (B) |
|---|---|---|---|---|
| Go types and constants (`pkg/apis`, `pkg/constants`) | 14 | 11 | one value or field each | replace fields with a list; keep the old fields behind conversion |
| Controller wiring: render, merge, modes, selectors, defaults, the ISVC controller, components, status, cleanup, watches, autoscaler lookups, projector, IR controller, converter, operator config | 72 | about 50 | one row or case each; one reconciler shared by decoder and encoder | the same 72, rewritten over a list |
| Coordination and rollout, with the replay driver | 20 | 13 | table-driven lists; the pair gate stays engine×decoder in alpha | edges read from `pairs` |
| Admission (`pkg/validation`, `pkg/webhook`) | 33 | about 30 | one row or case each; widened and new rules | rules rewritten over the list |
| Multi-cluster placement: API, validation, controller, hub↔member protocol | 53 | 0: admission refuses EPD with placement | beta | rewritten |
| Charts and deployment tooling | 25 | 6 | one name each | new manifest shape everywhere |
| **Total** | **217** | | | |

Under either option every group changes. Under (A) a touch is one table row or
case, plus typed plumbing for the new field; under (B) it is a rewrite plus a
compatibility path for three fields every user already has. The number that
matters is manifests in the world, and (B) changes all of them.

**Recommendation: (A) now, with one role table** ([The role table](#the-role-table)).
Then (B), if ever wanted, changes the table's source from a constant to
`spec.stages`; consumers that read the table stay as they are, but the typed
fields and their entry points still change.

### Why (B) alone is the wrong first step

1. **It prices a fourth role at the cost of an API migration.** Three fields
   and three pieces exist in every runtime catalog and ISVC. (B) breaks them or
   keeps them as aliases — the enumeration sites we set out to remove, kept
   forever.
2. **It generalizes over one data point.** We have one edge and are adding a
   second; we do not know whether a third is a chain, a fan-in (two encoders
   into one prefill) or a side call (a reranker). The wrong guess is another
   migration.
3. **It hides the real work.** The hard part is the second edge in discovery,
   the pair gate and the rollout order, not the field — and the pair gate
   turned out to need a chain rule no per-edge composition gives
   ([Discovery and pairing](#discovery-and-pairing)). (A) does that work on a
   role we can test in KIND; (B) on an abstraction.
4. **It does not remove the switches by itself.** Every consumer is rewritten
   under either option; spend that effort under the one that ships a feature.

The honest cost of (A): a fifth role is another round of the same additions. The
role table bounds that round to one row, the typed field with its typed render,
merge, default and mode entry points, any role-specific rule (pairing, pacing,
placement units), and the sites the enumeration test still records.

### User stories

1. **Different hardware per stage** — the encoder runs on a smaller accelerator
   class through its own `acceleratorOverride` and node selector. Every place
   that reads a per-role override learns the encoder through the table: the
   class selector (`acceleratorclassselector/selector.go`), runtime selection
   (`runtimeselector/matcher.go`), the AcceleratorClass watch
   (`inferenceservice/controller.go`) and the node-selector merge
   (`utils/merging.go`).
2. **Independent scaling** — image-heavy traffic scales the encoder to 12 while
   prefill stays at 4, through `spec.encoder.autoscaler` driven by an encoder
   signal. For a stable traffic mix, `spec.scalingPolicy.proportional` anchored
   on the engine keeps the encoder at a fixed multiple of the engine's count:
   ratio 3 gives 12 encoders for 4 prefill pods, whatever the mix.
3. **An encoder-only fix** — a new encoder image rolls as a single-role
   blueGreen group `[encoder]`; prefill and decode do not re-render. Three
   limits apply.
   - Beside a multi-role group such as `[engine, decoder]`, a separate
     `[encoder]` group needs `spec.rollout.groupOrdering: Concurrent`; the
     default Sequential ordering admits only a pure run of single-role groups
     (`pkg/validation/coordination.go`).
   - Prefill, decode and router pods keep the `OME_ENCODER_REVISION_ENDPOINT`
     they were rendered with. OME deletes the old encoder revision's Service
     once that revision has no pods (`coordination/reconciler.go`), so after the
     roll only `OME_ENCODER_ENDPOINT` still resolves
     ([Discovery and pairing](#discovery-and-pairing)).
   - The change must be wire-compatible. A wire-format change is a
     `pairingProtocol` change, which alpha refuses while an encoder is declared;
     beta admits a direct change under the chain-aware gate.
4. **Bring your own encoder (beta)** — `spec.replicaRefs.encoder: [vit-h100]`
   names a standalone IR with `component: encoder`. Like every referenced role,
   it takes its peer env and its pairing token from the service's
   `spec.rollout`, and the service writes only its rollout-control fields.

### Risks

- **A role without a wired runtime.** SGLang and vLLM ship EPD, but nothing in
  this tree runs it, and the two disagree on who calls the encoder. Mitigation:
  the alpha exit needs one runtime running E+P+D end to end with the peer env
  as its discovery input ([Data path](#data-path)).
- **A chain that breaks while every edge looks healthy.** Running today's gate
  once per edge admits a state where no prefill pairs on both sides
  ([Discovery and pairing](#discovery-and-pairing)). The gate turns on from what
  is serving, not from the edit: it runs whenever the target token is non-empty
  and some serving engine or decoder pod carries a different non-empty token
  (`coordination/pairing.go`), while admission compares only the old and the new
  spec. Mitigation, not a full fix: while an encoder is declared, or in the edit
  that removes it, alpha refuses every token change except clearing it, and an
  edit that adds an encoder must leave the token empty. Every encoder pod then
  pairs with every serving engine, so the encoder edge never needs the gate.
  Beta adds a chain rule proven by a model test.
- **One address per role is not enough for every runtime.** The peer env names
  ClusterIP Services. A runtime whose two calls per request must reach the same
  encoder pod fails behind one with more than one encoder pod (Open Question 7).
- **An encoder on other nodes needs the whole model there.** The encoder
  inherits the decoder's model-ready node selector, so user story 1 also moves a
  full-checkpoint download onto the encoder's accelerator class
  ([The role table](#the-role-table)). Mitigation, not a fix: the BaseModel's
  download targeting must cover that class. A separate encoder artifact is Open
  Question 10.
- **Render holds couple the roles.** While the service declares rollout groups,
  each role's replica pass stops before it creates or deletes any pod until
  every serving peer's IR has the same parent generation and records the roll
  target of its current templates (`inferencereplica/peer_revisions.go`,
  `inferencereplica/reconciler.go`). An encoder whose status stops updating
  holds new engine pods, scale-ups and repairs included. On a fresh service, an
  encoder IR that is never projected holds the other roles' first pods too
  ([Discovery and pairing](#discovery-and-pairing)).
- **An encoder error stops the whole service pass, as a decoder error does.** A
  missing encoder accelerator class or an encoder template that cannot render
  ends the pass (`controller.go` returns the first component error), so the PD
  roles stop following edits until the encoder is fixed.
- **Removing an encoder is abrupt.** The cleanup sweep deletes the encoder IR,
  its pods and its Services on the next pass (`inferenceservice/cleanup.go`),
  and any prefill or router pod that still calls it fails those calls. Stop
  calling the encoder first: roll the prefill and router to templates that do
  not use it, then remove `spec.encoder`. Removing it while a canary run over
  the prefill unit is in flight leaves the run waiting on a member that no
  longer exists, the same as removing the decoder mid-run today.
- **Downgrade deletes encoders.** A manager rolled back to a version without the
  encoder sweeps every encoder object it owns, because its cleanup map has no
  encoder entry. Stop calling the encoder, remove `spec.encoder`, then roll the
  manager back.
- **Three-way surge.** A blueGreen group over three roles surges all three at
  once.

## Design Details

### API

`EncoderSpec` is a distinct struct: the encoder's docs differ, and its field set
may move apart from the decoder's (Open Question 6).

| Field | Type | Validation | Note |
|---|---|---|---|
| `InferenceService.spec.encoder` | `*EncoderSpec` | requires `spec.engine`, rollout groups and OMENative for every role; refused with `spec.placement` or `spec.routing` ([Admission](#admission)) | inline form |
| `EncoderSpec.PodSpec`, `.ComponentExtensionSpec`, `.Runner` | as `DecoderSpec` | per-role lifecycle, autoscaler and replica rules run from the table | |
| `EncoderSpec.TopologySpread`, `.TopologySpreadKey`, `.AcceleratorOverride` | as `DecoderSpec` | as `DecoderSpec` | spreading a single-pod role needs `TopologySpreadKey` |
| `ServingRuntime.spec.encoderConfig` | `*EncoderSpec` | optional | merged by `MergeRuntimeRoleSpecs` (`utils/reconciliation.go`) |
| `ComponentType` | `encoder` | closed set of four | `inference_service_status.go` |
| `InferenceReplica.spec.component` | accepts `encoder` | immutable (unchanged); the webhook checks the value on create | the CRD field is a plain string |
| `spec.scalingPolicy.proportional.anchor`, `.ratios` | enum and keys + `encoder` | | `autoscaler_types.go`, `scalingpolicy.go` |
| `RolloutSpec.groups`, `RolloutGroup.components`, `.order` | `MaxItems=4` | | four single-role groups need four entries |
| `spec.rollout.pairingProtocol` | unchanged | projected onto every pairing role | `irprojector/projector.go` |
| Condition `EncoderReady` | `apis.ConditionType` | | beside `DecoderReady` (`inference_service_status.go`) |

**No `Leader`, `Worker` or `TopologyKey` in alpha.** No public example runs an
encoder across pods: vLLM's Mooncake encoder must be unsharded (TP=PP=DP=1),
vLLM's encoder examples run TP=1, and SGLang's encoder data parallelism
(`--mm-enable-dp-encoder`) stays inside one server process. The two fields would
cost about 122 KB of schema in each of three CRDs: without an encoder the ISVC
CRD is about 505 KB of compact JSON and the decoder subtree alone about 195 KB;
the single-pod encoder brings it to about 579 KB. Adding fields later breaks no
one; removing them after alpha is the breaking direction.

**Nothing keeps an encoder near its prefill.** `TopologyKey` never did: it only
anchors a multi-pod group's workers to their own leader
(`inference_service.go`). If a runtime's embedding transfer needs encoder and
prefill in one RDMA or NVLink domain, nothing here puts them there; the CPU
connector that Open Question 1 recommends for the alpha exit probably does not
need it. Alpha leaves the rule to the user: a `podAffinity` in `spec.encoder`
that selects the service's engine pods (`component=engine`,
`ome.io/inferenceservice=<name>`), with the fabric-domain node label as its
`topologyKey`, needs nothing new from OME. One trap: on the engine and the
decoder, an affinity like that drops the role's accelerator targeting. Any
`affinity` on their block makes the render skip the accelerator class's node
affinity (`UpdateRoleAffinity`, `pkg/render/accelerator.go`), so a block that
sets only `podAffinity` loses the class's node targeting whenever the class
finds its nodes through `discovery.affinity` rather than
`discovery.nodeSelector`. The encoder does not have the trap: the render merges
the class's node affinity into the encoder's pods unless `spec.encoder` sets a
`nodeAffinity` of its own (`UpdateEncoderAffinity`). Engine and decoder keep
their rule: changing it would alter the pod template of every engine or decoder
that sets `podAffinity` without `nodeAffinity`, and roll each of them once. A
rule that OME generates is Open Question 9.

Constants: `constants.Encoder` (`constants.go`),
`workloadtypes.ComponentEncoder` (`workload/types/types.go`) and its row in the
converter table (`v1beta1convert/convert.go`, whose test fails without it). The
pod label is `component=encoder`: the IR render hook reads it back to find the
pod's role (`inferencereplica/render.go`), and routers can select on it. Name
collision, stated: `BaseModel` metadata has `textEncoder` in the diffusion
pipeline description (`basemodel_types.go`); that describes a model,
`spec.encoder` a pod set.

Generated artifacts: `make manifests generate` regenerates the CRDs, the CRD
chart (whose content-hashed partials share the encoder's subtrees with the
decoder's), OpenAPI and the Go clients.

### The role table

The table keeps (A) from being 217 hand edits per role.

```go
// pkg/apis/ome/v1beta1/roles.go
// +kubebuilder:object:generate=false
// +k8s:openapi-gen=false
type Role struct {
    Type           ComponentType
    ReadyCondition apis.ConditionType
    Pairs          bool   // on an edge; carries the pairing token
    RunsModel      bool   // takes an accelerator class and the model format; runtime selection matches its mode
    PrimaryRank    int    // rollout primary preference (rollout.PrimaryOf): router 0, engine 1, decoder 2, encoder 3
    ServiceField   string // "spec.engine", as refusals name it
    RuntimeField   string // "engineConfig"
}
// engine, decoder, encoder, router: the order rules walk and refusals name
var Roles = []Role{ … }
```

`PrimaryRank` is not the ingress entrypoint order (router > decoder > engine in
Ingress mode), which stays role-specific code outside the table. The edge list
of the beta gate (`type Edge struct{ Sender, Receiver ComponentType }`) joins
the table when a consumer reads it. Both types carry the two generator comments
above, since `pkg/apis/ome/v1beta1` is generated package-wide.

Two accessors, `SpecOf(spec, ComponentType)` on an InferenceService spec and
`PieceOf(spec, ComponentType)` on a runtime spec, return a view: pointers to the
role's `PodSpec`, `ComponentExtensionSpec`, `Runner`, `Leader`, `Worker`,
topology fields, `AcceleratorOverride` and the router's `Config`, nil where the
role has no such field. Every role-generic consumer reads a role through them.
Some code still names the fields directly: the typed render, merge, default and
mode entry points; role-specific code (the router's capacity endpoint, per-role
route timeouts); and the placement code alpha leaves alone.

Two narrower tables read this one: `pkg/validation/roles.go` (`ComponentRoles`,
the `declaredRole` record behind `declaredRoles` and `runtimeRoles`) and
`irprojector/roles.go` (`RoleDeclared`). The literal copies of the role set that
remain in the controller packages are the ones the enumeration test records.

Consumers that read the table: the role→ready-condition mapping
(`status/top_level_condition.go`, `cleanup.go`, `replica_refs.go`, which
defaults to `EngineReady`, and `status/status_util.go`, all through
`ReadyConditionOf`); the cleanup map of declared roles; both watch parsers that
read a role out of a Service name (`inferenceservice/watches.go`,
`inferencereplica/watches.go`); `ServingPeers`; the coordination role list
(`coordination/reconciler.go`); the rollout primary preference; the canary unit
and release order; the autoscaler lookups (`reconcilers/autoscaler/resolve.go`,
`policy.go`); the selector and runtime-matching cases; the admission rules; the
replay driver's role vocabulary.

**Misses that raise no error are the real risk, not compile errors.** At eight
sites a role that is left out raises no error and fails no test, which is why
each of them reads the table:
- the cleanup map: a role missing from it has its objects deleted on every pass
  (`cleanup.go`);
- the mode resolution: a role it does not know resolves to RawDeployment
  (`RoleDeploymentMode`, `utils/deployment.go`);
- the runner-port map: the role's per-revision Service gets no port
  (`MergedRunnerPorts`, `utils/utils.go`);
- the list of served roles: the role's IR is never read, so its ready condition
  is never written (`ServedRoles`, `irprojector/status.go`);
- `TopLevelComponentReadyFromLifecycle` returns no condition for an unknown role;
- `roleReadyCondition` marks the engine not ready;
- both watch parsers drop the role's Service events;
- the coordination role list skips the role's per-revision Services.

The selector and runtime-matching cases ignore a role's override the same way. A
unit test catches the next one (`TestNoNewHandWrittenRoleEnumerations`): it
parses `pkg/`, `cmd/`, `internal/` and `scheduler/`, and fails, outside
`pkg/apis/ome/v1beta1/roles.go`, on a new `switch` whose cases name two or more
role constants (a conversion such as `string(EngineComponent)` counts), a new
type switch over two or more typed role blocks, or a new literal whose keys,
values or rows hold two or more role constants. It reads the role identifiers
from the code, so a new role is covered as soon as it is declared. It does not
see field reads or field keys (`spec.Engine`, `Engine: x`) or if-chains; review
covers those. The enumerations that remain are recorded in a list the test
reads. An entry may leave the list and should not join it: the test's update
flag only lowers the list, so a new entry takes a hand edit that review sees.

**Per-role reconciler.** The decoder and the encoder share one role-parametrized
reconciler (`reconcilePairedRole`, `components/paired_role.go`). Rendering lives
in `pkg/render`, where the encoder has its own typed entry point
(`pkg/render/encoder.go`) and renders like a single-pod decoder. The engine's
path is left alone.

**Rendering like a decoder also brings the decoder's model rules.** The decoder
render mounts the service's model volumes and fine-tuned weights
(`pkg/render/decoder.go`). For a model on per-node storage (not a PVC, not
`distribution: Sharded`) it also adds the model-ready node selector: a pod
schedules **only** onto a node where the model agent reports the whole
checkpoint Ready (`UpdatePodSpecNodeSelector`, `pkg/render/accelerator.go`,
through `AddNodeSelectorForModelReadyNode` in
`inferenceservice/utils/utils.go`). That collides with user story 1. Take a 400
GB language model whose vision encoder is 2 GB: an encoder moved to a smaller
accelerator class starts only after all 400 GB sit on its node, and it stays
Pending if the BaseModel's `nodeSelector` and `nodeAffinity`
(`basemodel_types.go`), which choose where the agent downloads, do not reach
that class. Alpha keeps the shared checkpoint and states the cost: moving the
encoder to other nodes means downloading the full model there too. Loading a
separate, smaller encoder artifact needs a per-role model source, because
`spec.model` names one model for the whole service and its overlays attach to
every serving pod (Open Question 10).

### Data path

Public runtimes run three shapes, all outside this tree:

1. **Router-orchestrated:** router → encoder → prefill → decode. vLLM's
   `disagg_epd_proxy.py` calls an encoder, reads the handle the encoder returns
   and forwards it on the prefill request. With its CPU connector over NIXL the
   encoder returns its own address, so prefill needs nothing about the encoder.
   The encoder must still publish a routable address of its own: vLLM binds
   the side channel to `VLLM_EC_SIDE_CHANNEL_HOST`, which defaults to
   `localhost`, so the encoder template sets it from `status.podIP` through the
   Downward API.
2. **Prefill-orchestrated:** router → prefill → decode; the prefill calls the
   encoder. SGLang's `--language-only` prefill takes `--encoder-urls`, or a
   bootstrap port encoders register with.
3. **Encoder-fronted:** the encode worker takes the request and forwards
   downstream (Dynamo).

The OEP supports shapes 1 and 2 by giving every side every peer's address; it
does not pick between them. Shape 3 is out of scope: it finds peers through its
own control plane, not through env. `ServingPeers` returns every declared role
except the caller's (`coordination/discovery.go`): encoder pods get
`OME_ENGINE_*`, `OME_DECODER_*` and `OME_ROUTER_*`; engine pods get
`OME_ENCODER_*`, `OME_DECODER_*` and `OME_ROUTER_*`; router pods get all three.

A router that selects pods by label can select `component=encoder` the way the
`ome-serving` chart's `sglang_router` selects `component=engine` and
`component=decoder` (`charts/ome-serving/templates/clusterservingruntime.yaml`);
llm-d's `label-selector-filter` can do so without code changes. `sglang_router`
itself cannot: it has no encoder selector, and in SGLang's EPD mode the prefill
calls the encoder, not the router. Only the router gets a pod-reader Role
(`reconcilers/rbac/rbac_reconciler.go`); prefill pods have only peer env and the
stable Service name.

**Per-pod addressing.** Both peer env forms name ClusterIP Services. That is
enough when any encoder can serve the next call (shape 1 with vLLM's CPU
connector). It is **not** enough when two calls must reach the same encoder pod:
SGLang's prefill sends `/encode` and a receive address as two requests, which
the encoder matches in its own memory, so behind a ClusterIP Service with two
encoder pods they can land apart. vLLM's Mooncake connector has the same need on
the consumer side. Two per-pod names already exist. Every OMENative pod has a
stable per-pod DNS name under the per-role headless Service
`<prefix>-<role>-headless`, which spans all revisions, ready or not, and is the
pods' `spec.subdomain` (`workload/ops/render.go`). And every role revision has a
per-revision headless Service that resolves to that revision's pod IPs, with no
per-pod hostnames and no pairing label (`coordination/services.go`). Exposing
either is Open Question 7. Alpha validates with a runtime that needs no per-pod
address.

### Discovery and pairing

**Discovery.** Peer revisions, per-revision Services and the render hold are
generic over `ComponentType` (`inferencereplica/peer_revisions.go`): an engine
pod minted for its roll target names the encoder's roll target in
`OME_ENCODER_REVISION_ENDPOINT`. Four lists read the table: `ServingPeers`, the
IR watch parser, the coordination role list, and the runner-port map that gives
per-revision Services their ports. There is no extra projector pass: every role
is projected in one InferenceService pass, and each added peer is one more
status every role's render waits on. A peer with no IR yet does not hold a PD
render (`inferencereplica/peer_revisions.go`), but roles are projected one after
another, so a fresh service's first pods could render before a later role's IR
exists and miss its revision endpoint for life. Beside an encoder every role is
an OMENative IR of the same pass, so a role's first pods wait until every
declared peer's IR exists (`awaitsPeerProjection`). A role that already runs
pods keeps rendering, so a peer that cannot be projected never stops its
repairs. Peer env, the render hold and the ahead-of-time peer Services exist
only when `spec.rollout.groups` is non-empty (`coordination/discovery.go`),
which is why admission requires groups beside an encoder.

Adding `spec.encoder` to a live PD service reaches only pods rendered
afterwards — engine, decoder and router pods alike — because peer env sits
outside the revision hash. The runtime's own mode switch (prefill reading
embeddings, router learning the encoder) changes those templates anyway; the
safe order is to add the encoder first, which comes up idle, then change the
engine and router templates. Removal is the reverse ([Risks](#risks)).

**Revision endpoints go stale on a one-sided roll.**
`OME_ENCODER_REVISION_ENDPOINT` names the encoder revision a pod was paired with
when it rendered. An encoder roll that does not re-render the reader drains that
revision, and the coordination sweep then deletes its Service
(`coordination/reconciler.go`). That covers an `[encoder]` group, an
encoder-only template change, and, for the router, every encoder roll, since the
router carries no token and never re-renders on one. A role reads
`OME_ENCODER_ENDPOINT` unless every encoder change re-renders it. The alpha
runtime reads it on the router only.

**Pairing token.** One token for the chain, set on every pairing role
(`projector.go` reads the table's `Pairs`). Encoder pods and their per-revision
routing Services carry `ome.io/pairing-protocol`; the per-revision headless
Service does not. Cost: an embedding-format change re-mints decode revisions too
(Open Question 4).

**The pair gate today.** Three pieces of code keep an engine and a decoder with
matching tokens serving while a token change rolls.
- The start gate (`coordination/pairing.go`, run by `EvaluateUpdateGate` in
  `gate_eval.go`) holds an Instance update that would leave no such pair. It
  adds a pairable minimum per side (desired minus maxUnavailable partnered
  Instances, when that is two or more, `pairableMinimumOf`), a first-mover rule,
  and four escapes: no pair to protect, one serving Instance on each side, the
  last hop, and a start that restores a pair.
- The drain gate (`EvaluatePairingDrain`, `pairing_drain.go`) holds the removal
  of an old pod for the same reason.
- The PD batch step (`batch_step.go`) paces a group that names both roles: no
  role opens its next batch until every role's current batch serves.

Engine×decoder is written into `pairingComponents`, the one-pair rule and the
start gate's role check (`pairing.go`), the drain gate's role check and serving
maps, `pairingPeer` and `groupPairsEngineAndDecoder` (`pairing_drain.go`), and
the batch step's literals and `firstSide` (`groups.go`). A model test drives the
gates over one PD group by bounded search
(`pd_pacing_gates_never_wait_on_each_other_test.go`): per configuration a
breadth-first walk capped at 30 states and depth 40 (80 and 80 in its full
mode), plus seeded random runs.

**Why one gate per edge is not enough.** Take 2 encoders, 2 prefill, 2 decoders,
token v1→v2, one blueGreen group over all three, surge updates at the default
25% budgets (so each side's pairable minimum is one and the minimum and
first-mover rules are off) and no `firstSide`; run today's rules on each edge
and deny if any edge denies:

1. Encoder 0 moves to v2: encoder→prefill keeps v1–v1. Admitted.
2. Prefill 0 moves to v2: encoder→prefill keeps v1–v1 and v2–v2;
   prefill→decode keeps v1–v1. Admitted.
3. Encoder 1 moves to v2: encoder→prefill keeps v2–v2. Admitted; its drain is
   admitted for the same reason.

Now encoders are {v2,v2}, prefill {v1,v2}, decoders {v1,v1}. Each edge has a
pairable pair, yet the v1 prefill has no encoder and the v2 prefill has no
decoder: **no request that needs the encoder completes.** With
`firstSide: decoder` configured, step 2 waits for a new decoder, but nothing
orders the encoder against the engine. A token per edge (Open Question 4)
shrinks how often this arises but does not remove it: two overlapping edits, one
per edge, reach the same state. The gate needs a chain rule — some serving
prefill cohort pairs on both sides — whatever the token shape.

**Alpha.** The gate stays engine×decoder and its behaviour does not change. Its
start and drain checks return early for any role but the engine and the decoder,
so the encoder never enters them, and it steps in its group like the router does.
While the old or the new spec declares an encoder, admission refuses every
`pairingProtocol` change except clearing it. Admission compares only the old and
the new spec, but the gate starts from what still serves, so a value set from
empty while an earlier value still serves would leave the encoder edge
unguarded. For the same reason, an edit that adds an encoder to a running
service must leave the token empty (clearing it in the same edit is fine): an
earlier change of the token may still be rolling, and admission cannot see it.
Under these rules an encoder pod carries either the token the service was
created with or none, and every engine beside it carries that token or none, so
every encoder pod pairs with every serving engine. The encoder edge never needs
the gate, and a chain completes whenever an engine and a decoder pair, which the
PD gate already keeps.

**Beta.** (1) E+P: the start and drain gates parametrized by edge — one edge,
the PD machinery reused, no chain risk. (2) E+P+D: the per-edge rules plus a
chain rule in both gates (deny a start or drain that leaves no serving prefill
cohort pairing on both sides, unless none did before), the batch waiver taken
as a set, and a chain order for `firstSide`. Step (2) merges only with a
three-role version of the model test run in full mode. Open Question 4 is
decided before step (2). OEP-0027 Proposal 1 (`paired`) is not built; a
three-role `paired` cohort waits for it.

### Rollout

**Groups may name `encoder`**: the closed set of group members, the canary
members, and `declaredComponents` and `omenativeDeploymentModeMap`
(`pkg/validation/coordination.go`) all read the table. A single-role blueGreen
group `[encoder]` rolls the encoder alone (user story 3). `MaxItems` is 4 on
`groups`, `components` and `order`, so
`[router], [decoder], [engine], [encoder]` fits.

**Order.** When there are two or more coordination groups and every one is a
single-role blueGreen group, they collapse to one Sequential group
(`coordination/groups.go`), which rolls each role fully in **and** out before
the next. That is right for a wire-compatible change — new receivers read the
old sender's format — and wrong for a format change, which is why
`ValidatePairingProtocolUpdate` (`coordination.go`) requires engine and decoder
in **one** rollout group for one, whatever its kind (rollingUpdate, blueGreen or
canary): the pairing gates hold that group's two sides for each other, which
separate groups never get. A non-empty `order` is refused on create, and on an
update that changes `spec.rollout` (`coordination.go`). Inside one group,
consumer-first is operator config: `lifecycle.prefillDecodeRoll.firstSide`
(`controllerconfig/configmap.go`), engine or decoder only. It stays
engine×decoder in alpha.

**Primary.** One function chooses the role a canary's step machine runs through:
`rollout.PrimaryOf` (`pkg/rollout/rollout.go`), ranked by `Roles[].PrimaryRank`:
router > engine > decoder > encoder, first member otherwise. The run layer and
the canary dispatcher both call it, so they agree on a group that has none of
router, engine and decoder. The encoder is last because it is never the external
entrypoint.

**Canary unit.** `rollout.CanaryUnit` maps every pairing role onto the engine's
unit (`pkg/rollout/canary_unit.go`). The admission rule in
`pkg/validation/canary.go` is "declares two or more pairing roles, names any,
must name all".

**Ratios.** `maintainRatio` carries only a tolerance (`rollout_types.go`); the
ratio snapshot it is checked against is keyed by `ComponentType`
(`coordination_types.go`), and the band check compares members two at a time
(`coordination/ratio.go`). With three members those checks can hold each other:
a three-member RatioBalanced group can stay in Surging indefinitely with
`ratioSkewRejected=true`, and the KIND test of that shape is still pending.
`maintainRatio` turns on RatioBalanced for blueGreen and rollingUpdate groups
alike (`coordination/groups.go`). So in alpha, admission refuses `maintainRatio`
on a group that names the encoder and two or more other roles; beta removes the
refusal once that test passes.

### Status

- `status.components.encoder` appears when the role is declared; the map is
  keyed by `ComponentType` (`inference_service_status.go`). Per-role counters
  (`Lifecycle`) and the `<Role>Ready` condition come from `AggregateIRStatus`
  over `ServedRoles` (`irprojector/status.go`). `Traffic[]` (with
  `pairingProtocol`) and `LatestReadyRevision` come from the coordination
  reconciler over its role list (`coordination/reconciler.go`).
- `EncoderReady` is derived by `TopLevelComponentReadyFromLifecycle` through the
  table.
- The aggregate `Ready` depends on `IngressReady`, `EngineReady` and the ready
  condition of every other declared role, so `EncoderReady` gates `Ready` on a
  workload cluster (`readyConditionSet`, `inference_service_status.go`). The
  decoder also gates ingress. When OME creates ingress
  (`disableIngressCreation: false`), in Gateway API mode the decoder's component
  HTTPRoute is built only once the decoder is ready or serving, else
  `IngressReady` is False (`ingress/strategies/gateway_api_strategy.go`), and in
  Ingress mode without a router the decoder is the entrypoint. With
  `disableIngressCreation: true`, the default
  (`config/configmap/inferenceservice.yaml`), `IngressReady` is set True
  unconditionally. The encoder has no route. On a multi-cluster source the hub
  derives `Ready` from its members instead
  ([Multi-cluster placement](#multi-cluster-placement)), and Open Question 5
  covers the encoder's part in that.

### Routes

The encoder gets no HTTPRoute, no Ingress host and no external Service, and it
is never an entrypoint. Routers reach it in-cluster in three ways: peer env, the
stable `<isvc>-encoder` Service, or listing pods labelled `component=encoder`.
An external route to an embedding endpoint would surprise every operator, and
the ingress builders' per-role default ports are already literals in Go
(`ingress/builders/httproute_builder.go`).

### Admission

| Shape | Allowed | Why |
|---|---|---|
| P, P+D, each ± router | yes | today's shapes, unchanged |
| E+P ± router | **yes** | a multimodal model without PD still wants the encoder apart; one edge |
| E+P+D ± router | **yes** | the full chain |
| E alone | no | an encoder produces embeddings for a prefill; with none it serves nothing — "encoder cannot be specified without engine", the mirror of `isvc.go` |
| E+D | no | falls out of the same rule |

Rules that widen or arrive while `spec.encoder` is set:

- **Rollout groups.** `spec.rollout.groups` must be non-empty. Peer env exists
  only then; without groups no pod would learn the encoder's address, and
  nothing would report it.
- **OMENative for every role, the router included.** Admission resolves each
  role's mode from the service's own block, in the controller's order: the
  role's `ome.io/deploymentMode` annotation, else `spec.deploymentMode`, else
  OMENative for a declared Leader/Worker gang, else RawDeployment
  (`utils/deployment.go`). The operator cannot change the fallback:
  `defaultDeploymentMode` may only be RawDeployment
  (`controllerconfig/configmap.go`). Without this rule an E+P+D service with no
  mode set renders three Deployments with no peer env, and a RawDeployment
  router never learns the encoder's address. A runtime piece can still set a
  role's mode, and admission does not see the merged block (the runtime may be
  edited or chosen later). So the controller checks again after the merge: while
  any role of a service with an encoder resolves to another mode, it changes
  nothing, sets `EncoderReady=False` with reason `EncoderRequiresOMENative`, and
  records a Warning event naming the role.
- **No placement, no routing.** `spec.encoder` is refused beside `spec.placement`
  or `spec.routing` ([Multi-cluster placement](#multi-cluster-placement)).
- **Pairing protocol.** While the old or the new spec declares an encoder,
  `ValidatePairingProtocolUpdate` refuses every change except clearing the
  value; the check runs before its early return for a spec without a decoder,
  so an E+P service is covered too. An edit that adds an encoder must leave the
  value empty, or clear it.
- **Canary unit** and **ratio groups**: as in [Rollout](#rollout).
- **Inherited rules run per role from the table:** lifecycle, autoscaler,
  replica bounds, scale-to-zero, policy references, the raw check for removed
  autoscaler fields (whose JSON envelope lists role keys,
  `pkg/validation/isvc.go`), the standalone-replica name collisions in both
  webhooks (`isvc/inference_service_validation.go`,
  `inferencereplica/ownership.go`) and the migration-request check
  (`isvc/inference_service_validation.go`).
- **InferenceReplica.** `spec.component` must name a role in the table, checked
  on create (component is immutable, so an existing object is never refused).

A runtime named on the ISVC need not carry `encoderConfig` — inline
`spec.encoder` is a complete template, as inline `spec.decoder` is today — but an
IR with `runtimeRef` must.

### Multi-cluster placement

Placement (OEP-0018) is typed per role throughout: `SplitCeilings` and
`ClusterAffinityWeights` carry engine, decoder and router fields
(`placement_types.go`, `cluster_affinity_types.go`); the per-role replica
minimums are independent counts, the decoder's following the engine's in the
ratio of their declared minimums (`ValidateReplicaFloors` in
`pkg/placement/protocol`, `splitComponentMinimums` in the placement controller);
the demand contract is an `engine;decoder` enum with `MaxItems=2`
(`placement_status_types.go`); a member's planned observation refuses any IR
whose role it does not know (`placement/planned_observation.go`); and under a
capacity plan a member stops the encoder's reconcile at the rendering
fingerprint, which accepts only engine and decoder pod sets
(`pkg/placement/capacity/rendering.go`). That is 53 sites and a hub↔member wire
protocol.

**Alpha refuses `spec.encoder` beside `spec.placement` or `spec.routing`.**
Without the refusal one encoder IR fails a member's whole observation, and the
capacity planner admits members that cannot run the encoder's accelerator pods.
`spec.routing` has no per-role code; it is refused only to keep alpha
single-cluster, as `spec.replicaRefs` refuses it
(`pkg/validation/replica_refs.go`).

**Beta:** the encoder becomes a ratio-scaled secondary of the engine, placed
with it (the embedding transfer is in-cluster), with its own replica minimum in
the ratio of declared minimums, as the decoder's follows the engine's today,
counted in capacity demand and carried in the hub↔member minimums. Those travel
in a versioned annotation envelope (`pkg/placement/protocol/policy.go`) whose
readers refuse unknown roles and unknown versions, so an encoder entry takes a
new envelope version, which the hub emits only after every member understands
it.

Beta must also decide whether the encoder counts toward a member's ready
replicas. The hub marks the source `Ready` once one admitted member reports
ready replicas and a ready ingress (`setSourcePlacementReady`,
`placement/controller.go`). A member counts ready replicas from its engines and
decoders only, with at least one ready router when it declares one
(`placementReadyReplicas`, `placement/controller.go`; `routerServing`,
`placement/observation.go`; the Split path, `placement/planned_observation.go`).
Take a member with 4 engines, 4 decoders and 6 encoders, and all 6 encoders
crashed. Left out of the count, the member still reports 4 ready replicas, and
the hub keeps the service `Ready` while every image request on that cluster
fails. Counted like the decoder, the member reports 0, although its text-only
requests still succeed. The rule follows Open Question 5, so that a workload
cluster and the hub answer alike.

### InferenceReplica public API

Under OEP-0026 an encoder is one more pod set. `spec.component: encoder` selects
`encoderConfig`. A replica renders from refs through `serviceShell`, which gives
the shell an empty role spec for the replica's component
(`inferencereplica/render.go`, through `v1beta1.DeclareRole`). For a standalone
replica, a runtime without the piece is refused at admission on create or when
`runtimeRef` changes, when the runtime is readable
(`inferencereplica/validator.go`), else `Ready=False` with `RuntimePieceMissing`
(`inferencereplica/render.go`). A projected encoder IR carries
`spec.pairingProtocol`. The referenced form, `spec.replicaRefs.encoder`, follows
the shipped rules (one entry, engine required, all roles referenced or none) and
is beta.

### Operator configuration

The `deploy` block carries `updateStrategy.encoder` and
`replicas.defaultMaxReplicas.encoder` (`controllerconfig/configmap.go`). The
chart supplies both beside the decoder's (`charts/ome-resources/values.yaml`).
The kustomize ConfigMap (`config/configmap/inferenceservice.yaml`) supplies
`defaultMaxReplicas.encoder`; it has no `updateStrategy` block for any role. The
binary has no default, and an unset key leaves the encoder's field unset,
exactly as an unset decoder key does today. `prefillDecodeRoll` keeps naming
engine or decoder only.

### Samples and KIND coverage

- **Samples.** `config/samples/` carries no runtime samples, so there is no
  `config/samples/epd/`. The `ome-serving` chart does not render what an EPD
  service needs today: it sets no deployment mode and no `spec.rollout`. An EPD
  mode in the chart (beta) renders OMENative roles and real
  `spec.rollout.groups`.
- **KIND.** The KIND tests run without admission webhooks, so every refusal is
  tested in envtest instead. Every EPD test names "EPD", so a focus on that word
  selects them. The checks that sample a rollout's invariants read every role
  from the table.
  - Alpha: one test in which E+P+D and E+P converge (every role names each other
    role's revision; per-revision Services for all three; pods carry
    `component=encoder`; `EncoderReady`), and one in which single-role groups
    `[decoder], [engine], [encoder]` roll one role at a time and an encoder-only
    change re-renders nothing else.
  - Beta: a test in which a protocol change keeps a pairable chain; one in which
    the three-role canary unit stages capacity on all three before traffic
    shifts; one of a rolling update, after the three-role ratio test passes; and
    a chain mode for the KIND checks that sample pairing during a rollout,
    which read the PD pair only today.

## Implementation Plan

Steps 1 and 2 are built. Step 3 is open.

1. **The role table, no behaviour change.** `roles.go`, the accessors, the
   enumeration test and its record; the narrower tables and the sites that must
   learn the encoder read the table; one function chooses the rollout primary.
   Admission answers, refusal texts and the engine's recorded behaviour stay
   byte-identical.
2. **The encoder role (alpha).** The API delta and generated artifacts; the
   encoder row; the shared decoder/encoder reconciler and the encoder render;
   the admission rules above; status, cleanup, discovery and token projection
   through the table; operator config keys and chart values; unit tests,
   envtests and the two alpha KIND tests.
3. **Beta**, in order: the E+P edge gate; the chain rule with its model test;
   Open Question 7; the referenced form; placement; the sample chart.

## Test Plan

- **Unit.** Role-table completeness (every `ComponentType` has one row; primary
  ranks are distinct; `SpecOf` and `PieceOf` reach the field each role declares;
  writing through the view writes the block); the enumeration test;
  `ServingPeers` for P, P+D, E+P, E+P+D, each with and without a router;
  `rollout.PrimaryOf`, including an encoder-only group; `CanaryUnit`;
  `MergeRuntimeRoleSpecs` with and without `encoderConfig`; `EncoderReady`; the
  converter row; a recorded render, `encoder-single.json`; the encoder render
  keeping the accelerator class's node affinity when `spec.encoder` sets only
  `podAffinity`, and carrying the model-ready node selector for a per-node
  model; every admission rule above; the controller's mode check after the
  runtime merge; the first-render wait for a peer IR, with PD unchanged.
- **Envtest, the webhooks against a real API server.** InferenceService: the
  shape table; rollout groups required; OMENative for every role; refusal beside
  routing; the pairing-protocol rules, including adding an encoder to a service
  with a token; a partial canary unit; four single-role groups.
  InferenceReplica: `component: encoder` admitted and an unknown component
  refused. ServingRuntime: `encoderConfig` autoscaler shape rules run from the
  table.
- **KIND.** The alpha tests above.
- **Recorded engine behaviour.** None of it changes: traces name
  declared roles only, and the PD gate's reason texts stay as they are. A change
  there means this OEP misjudged its scope.
- **Perf.** The reconcile-throughput test renders engines only today. An E+P+D
  case needs decoder and encoder inputs first, and it runs outside the gating
  configuration, which compares against a recorded requests-per-pass figure.

## Graduation Criteria

**Alpha:** `spec.encoder`, `encoderConfig`, `encoder` in `ComponentType` and
`EncoderReady` in place; the role table and the enumeration test in place, with
every site that must learn the encoder reading the table or the two accessors;
the admission rules above; the two alpha KIND tests pass; one runtime (Open
Question 1) runs E+P+D end to end on a real cluster with a real encoder, finding
its peers through peer env (plus, for vLLM's CPU connector, the encoder's own
pod IP from the Downward API). The code items are built. No runtime in this tree
carries `encoderConfig` yet.

**Beta:** the edge-parametrized gate for E+P and the chain rule for E+P+D, with
the three-role model test in full mode and the KIND test of a protocol change;
direct pairing-protocol changes admitted; Open Questions 4, 5 and 7 decided; the
referenced form; placement; chart `servingMode: epd` used by at least one
deployment.

**Stable:** TBD — after two runtimes.

## Drawbacks

- One more role, field and condition; every future role pays again for the typed
  field, its typed entry points, and whatever the enumeration test still
  records.
- One token for two edges couples the decode roll to encoder wire changes, and
  alpha refuses wire changes outright while an encoder is declared.
- The render hold couples every role to every peer's status.
- A role whose only runtimes live outside this tree invites manifests that set
  it and expect something to happen.

## Alternatives

1. **Encoder as a sidecar in the prefill pod.** No API change. Rejected: it is
   today's failure mode with a container boundary added — same accelerator class
   (a pod schedules on one node), same replica count, same rollout. Users want
   the encoder apart for different hardware, independent scaling and sharing
   across models; a sidecar gives none of them.
2. **(B), the stage list, now.** The right second step, the wrong first one.
3. **Encoder as a separate InferenceService.** An engine-only ISVC serving an
   embeddings API, its URL handed to prefill in `spec.engine.runner.env`. Works
   today and answers sharing across ISVCs, but loses per-revision pairing, the
   pair gate and the group rollout. Keep as the sharing bridge (Open Question
   3), not as the design.
4. **A generic `peers[]` field** per role letting the user draw the edges.
   Rejected for now: edges belong to the runtime's data path, and a user-drawn
   edge the runtime does not implement does nothing and says nothing.
5. **A per-edge pair gate in alpha.** Rejected: unsafe for a chain (the
   counterexample above), and a chain rule needs a model test of the kind the PD
   gate has.

## Open Questions

1. **Which runtime first?** Both SGLang (EPD since 2025-12-14, v0.5.22 on
   2026-10-19) and vLLM (EPD since 2025-11-12, v0.32.0 on 2026-10-18) ship it,
   and both own the embedding transport through their own flags
   (`--encoder-transfer-backend`, `--ec-transfer-config`), which matches this
   OEP's opaque-protocol stance. The question is which runtime and mode runs
   with OME's discovery inputs. I recommend vLLM's router-orchestrated mode with
   its CPU connector for the alpha exit: only the router reads peer env, and one
   address per role suffices. The encoder still publishes its own pod IP for the
   NIXL side channel (`VLLM_EC_SIDE_CHANNEL_HOST` from the Downward API,
   `ec_enable_nixl: true`, `VLLM_USE_V2_MODEL_RUNNER=1`), and the proxy is still
   an example, stable for one encoder, one prefill and one decode. Owner: TBD.
2. **Router or prefill calls the encoder?** Three shapes exist (router,
   prefill, encoder-fronted). Every-side-every-address covers the first two; the
   encoder-fronted shape brings its own discovery. The gap that matters is
   per-pod addressing (Open Question 7).
3. **Encoder sharing across InferenceServices.** OEP-0026's single-composer
   rule, enforced by the webhook, forbids two ISVCs naming one encoder IR;
   Alternative 3 is the bridge. Decide after the first runtime.
4. **One pairing token or one per edge?** One matches PD; per edge avoids
   re-rolling decode on an embedding-format change. Either way the chain rule is
   needed. Field shape if per edge (`pairingProtocols: {encoderPrefill,
   prefillDecode}` or a list keyed by edge): TBD, before beta step (2).
5. **Should pairing roles gate `Ready`?** On a workload cluster they do: `Ready`
   waits for `EncoderReady` and `DecoderReady` while the role is declared.
   Decide whether the encoder also counts toward a member's ready replicas on
   the hub, where the decoder already counts
   ([Multi-cluster placement](#multi-cluster-placement)), so that a workload
   cluster and the hub answer alike. It turns on one product fact: whether the
   service should keep answering text-only requests while every encoder is down.
6. **Multi-pod encoders.** Decided for alpha: single pod. Add `Leader`,
   `Worker` and `TopologyKey` when a runtime needs an encoder gang; the addition
   breaks no one.
7. **Per-pod addressing.** Expose the per-role headless Service, whose per-pod
   names span revisions, or the paired revision's headless Service, which
   resolves to that revision's pod IPs (ready or not, so the runtime
   health-checks), for example as `OME_<PEER>_REVISION_HEADLESS_ENDPOINT`; add a
   headless Service that publishes ready pods only; or leave per-pod discovery to
   runtime adapters. Decide with the first prefill-orchestrated runtime.
8. **Peer breadth.** Alpha gives every role every other role's endpoints, and
   every render waits on every peer, so encoder and decoder wait on each other
   though neither calls the other. Narrowing the per-revision pairing and the
   render hold to edge ends plus the router removes that wait. Decide with
   Open Question 7.
9. **Encoder-to-prefill locality.** Alpha leaves it to a user-written
   `podAffinity` ([API](#api)). Decide whether OME generates the rule, for
   example from a per-role key that names the fabric-domain node label, once a
   runtime's transfer backend needs encoder and prefill in one domain. Decide
   with Open Question 1.
10. **Separate encoder weights.** Alpha mounts the service's model on the
    encoder, model-ready node selector included ([The role table](#the-role-table)).
    Decide whether an encoder may load its own, smaller artifact. That needs a
    per-role model reference, since `spec.model` and its overlays are
    service-wide today.

See also: OEP-0007 (pod sets, peer DNS), OEP-0007.1 (per-revision Services,
peer env), OEP-0013 (autoscaling, proportional scaling), OEP-0017 (groups),
OEP-0017.2 (the pair as the canary unit), OEP-0018 (placement, refused beside
an encoder in alpha), OEP-0026 (roles and pieces on the public IR; the
referenced form), OEP-0027 Proposal 1 (the paired cohort a three-role
`paired` waits for). OMENative only; RawDeployment and MultiNode are
unaffected.
