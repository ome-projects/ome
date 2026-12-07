# OEP-0031: Break-glass: guard chosen annotations behind an RBAC permission reached through impersonation

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Terminology](#terminology)
  - [User story](#user-story)
  - [What must be true](#what-must-be-true)
- [Design details](#design-details)
  - [Operations are annotation keys, listed in config](#operations-are-annotation-keys-listed-in-config)
  - [The permission: verb break-glass on a named subresource](#the-permission-verb-break-glass-on-a-named-subresource)
  - [What the operator writes](#what-the-operator-writes)
  - [The webhook](#the-webhook)
  - [The event of each use](#the-event-of-each-use)
  - [Placed services](#placed-services)
  - [Hardcoded values, called out](#hardcoded-values-called-out)
  - [Failure modes and mitigations](#failure-modes-and-mitigations)
- [Test plan](#test-plan)
- [Graduation criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Anticipated objections](#anticipated-objections)
- [Open questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** the operator names, in config, the annotations that are last-resort operations, for example "force
this canary to 100%". Adding or changing such an annotation then needs a permission for **that** operation:
RBAC verb `break-glass` on the subresource named after it. The operator grants the permission to an identity
nobody logs in as, and lets the oncall reach it only through `kubectl --as`. Removing the annotation needs
only ordinary `patch`. OME keeps no list of people. The Kubernetes audit log names the real person behind
every use, and OME emits an event for each use it admits.

Break-glass is just RBAC (a role and a binding) plus one small, generic admission check. It adds no CRD and no
controller. It works with classic impersonation on Kubernetes 1.35.

## Motivation

The failure mode, first: **an operation meant for an incident is one `kubectl annotate` away for anyone who can
edit the object, and nothing records who used it or why.**

Two concrete cases in OME today:

1. `ome.io/rollout-promote-force` skips a canary's capacity gate. Anyone with `update` on the InferenceService can
   set it, and the `CanaryStepForced` event names no person.
2. `ome.io/allow-in-use-delete` lets a RolloutPolicy or an AutoscalerPolicy be deleted while services still use
   it. One shared deletion guard reads the same key for both kinds (`Guard.ValidateDelete` in
   `pkg/webhook/admission/policyguard/guard.go`). Anyone with `update` on the policy can set it.

OEP-0015.3 adds two more, the canary force modes, one of which takes a whole service down on purpose.

**Why RBAC alone cannot guard them.** RBAC decides by verb and resource. It cannot see which annotation a
`patch` writes. A user who may patch an InferenceService to change its labels may also write any annotation on
it. So the check has to read the request's content, which only admission can do. It then asks RBAC the
question RBAC *can* answer: may this user perform the named operation on this object?

### Goals

1. The operator decides which annotations are break-glass operations, in config, per resource kind.
2. Each operation is granted separately: holding one does not grant another.
3. Who holds an operation is decided entirely by the operator's RBAC. OME names nobody.
4. Every use OME admits emits an event with the identity OME saw and, where the operation asks for one, a
   reason. The audit log records the real person.
5. Stopping an operation, by removing its annotation, needs only ordinary `patch`. It needs no break-glass
   permission. It still passes OME's existing validators, like any other update (Failure modes, item 2).
6. No Kubernetes feature beyond 1.35 is needed.

### Non-Goals

1. **Defining any operation's behaviour.** Each operation's own OEP does that.
2. **Guarding spec fields.** Only annotations. A spec field that needs this belongs behind an annotation, or
   in RBAC on a subresource.
3. **Guarding resources outside `ome.io`.** OME's webhook registers only for its own kinds.
4. **Constrained impersonation** (Kubernetes KEP-5284). It lets RBAC say "may impersonate X only to do Y". It
   is beta and on by default only from 1.36. This design adopts it later with no OME change. One RBAC rule must
   come with it: with constrained impersonation on, kubectl's discovery calls (the requests that list the
   cluster's APIs) also run impersonated. Without the rule below, every `kubectl --as` fails with `Forbidden` on
   `GET /api`:

   ```yaml
   - nonResourceURLs: ["/api", "/api/*", "/apis", "/apis/*", "/openapi/*", "/version"]
     verbs: ["impersonate-on:user-info:get"]
   ```
5. **Time-limited grants.** RBAC has no expiry. An operator who wants one uses its own access tooling to add and
   remove the binding.

## Proposal

### Terminology

- **Break-glass operation**: an annotation key, or one value of a key, listed in config, whose addition or
  change needs a dedicated permission. Named after the glass on a fire-alarm box: anyone can see it, few should use it, every use
  shows.
- **Operation name**: a short name for the operation, used as the RBAC subresource, for example
  `rollout-force-blue-green`.
- **Break-glass identity**: an identity the operator chooses that holds operations. It is meant to be a plain
  user name with no account and no token, so impersonation is the only way to act as it.
- **Impersonation**: `kubectl --as=<user>`. The API server checks that the caller may impersonate that user,
  then runs the request as that user. Admission sees only the impersonated user; the audit log records both.

### User story

The oncall sees version 1 of `chat` failing and wants the blue-green force from OEP-0015.3. Their everyday
identity may patch the service, but cannot force it:

```sh
$ kubectl annotate isvc chat -n team-a ome.io/rollout-force-mode=BlueGreen \
    ome.io/rollout-force-run=chat-7f3c2a91 \
    ome.io/rollout-force-reason="incident 43: version 2 fixes the leak"
Error from server: admission webhook denied the request: ome.io/rollout-force-mode=BlueGreen is a break-glass
operation; it needs verb "break-glass" on inferenceservices/rollout-force-blue-green, which "example-user"
does not hold; retry through your break-glass identity (kubectl --as)
```

They retry through the break-glass identity:

```sh
kubectl --as=break-glass-user annotate isvc chat -n team-a \
  ome.io/rollout-force-mode=BlueGreen \
  ome.io/rollout-force-run=chat-7f3c2a91 \
  ome.io/rollout-force-reason="incident 43: version 2 fixes the leak"
```

OME admits it and emits a `BreakGlassUsed` event with the operation, the user `break-glass-user` and the reason.
The audit log shows `example-user` impersonating `break-glass-user`.

To check in advance whether they can do it:

```sh
kubectl auth can-i break-glass inferenceservices --subresource=rollout-force-blue-green -n team-a --as=break-glass-user
```

kubectl prints `Warning: verb 'break-glass' is not a known verb` before the answer. The warning is expected:
no built-in API serves the verb. Do not write `inferenceservices/rollout-force-blue-green`: kubectl reads the part
after the slash as an object name, and answers `no` even for an identity that holds the grant.

To stop the force, any responder with `patch` runs, without `--as`:

```sh
kubectl annotate isvc chat -n team-a ome.io/rollout-force-mode-
```

### What must be true

1. A request that sets a guarded annotation to an operation's value, by adding it or changing it, is admitted only
   if the request's user holds verb `break-glass` on that operation's subresource of that object. So is a request
   that adds or changes a key the operation guards with it, while the guarded annotation holds that value.
2. A request that only removes guarded annotations, or leaves them unchanged, needs nothing extra.
3. When the access check cannot run, the request is refused. An override never passes because its check failed.
4. With no operation configured, OME behaves exactly as it does today.
5. OME emits a `BreakGlassUsed` event only for a request its check admitted. A dry run emits none.

## Design details

### Operations are annotation keys, listed in config

In the `inferenceservice-config` ConfigMap, with the list in the chart and none in Go:

```yaml
breakGlass:
  operations:
  - name: rollout-force-blue-green
    resources: [inferenceservices]
    annotation: ome.io/rollout-force-mode
    value: BlueGreen
    guardsWith: [ome.io/rollout-force-run]
    reasonAnnotation: ome.io/rollout-force-reason
  - name: rollout-force-disruptive
    resources: [inferenceservices]
    annotation: ome.io/rollout-force-mode
    value: Disruptive
    guardsWith: [ome.io/rollout-force-run]
    reasonAnnotation: ome.io/rollout-force-reason
  - name: allow-in-use-delete
    resources: [rolloutpolicies, autoscalerpolicies]
    annotation: ome.io/allow-in-use-delete
```

| Field | Meaning | Rule |
|---|---|---|
| `name` | The operation's name and RBAC subresource | Lowercase DNS label; unique |
| `resources` | The `ome.io` resources the annotation sits on | One or more of OME's resource names, each listed once |
| `annotation` | The guarded key | A valid annotation key |
| `value` | Optional. The one value of the key this operation covers. Absent: every value | On one key of one resource, either one operation with no value, or every operation with a distinct value |
| `guardsWith` | Optional. Keys that change what the operation does. Adding or changing one, while the guarded key holds the operation's value, uses the operation | Valid annotation keys, none of them a guarded key |
| `reasonAnnotation` | Optional. A key that must hold a non-empty reason, at most 256 characters, whenever the operation is used | A valid annotation key |

**An operation is a key, or a key and one value.** Most operations are a plain key. A key whose values carry
different levels of power, like the two canary force modes, lists one operation per value, and each value is a
separate grant: the oncall can hold `BlueGreen` without holding `Disruptive`. The check stays simple: which value
does the request set the key to, and was the key or one of its `guardsWith` keys added or changed?

**A value no operation lists is refused** on a key whose operations name values, with `BreakGlassValueNotListed`.
A new value added to the API therefore stays closed until the operator lists it, rather than passing unguarded.

**One operation can cover several kinds.** `allow-in-use-delete` works the same on RolloutPolicy and
AutoscalerPolicy, so one operation lists both. The webhook checks the permission on the subresource of the kind
the request writes: `rolloutpolicies/allow-in-use-delete` for a RolloutPolicy, `autoscalerpolicies/allow-in-use-delete`
for an AutoscalerPolicy. The operator grants both, or `*/allow-in-use-delete`.

**`guardsWith` closes a side door.** A force names its run in `ome.io/rollout-force-run`. Without the rule, a user
without the permission could point a left-over force at a new run and start a new force. With it, that change
needs the same operation as the force itself.

The chart checks the list when it renders, through `values.schema.json` and a `fail` call in the template, so a
typo fails `helm install` or `helm upgrade` before it reaches a cluster. This check matters: every OME webhook
except the control plane's Split plan validator uses `failurePolicy: Fail`, so a manager that does not start
blocks every InferenceService write in the cluster. The manager runs the same checks at start and refuses to
start on an invalid entry, naming it. That refusal is reachable only by editing the ConfigMap outside the chart.
The chart renders the webhook's rules from the same values, so the two cannot drift.

### The permission: verb break-glass on a named subresource

For each operation a request uses, the webhook sends a SubjectAccessReview for the request's user:

```
verb: break-glass   group: ome.io   resource: <the request's resource>   subresource: <operation name>
namespace: <ns>     name: <object name>
user, uid, groups, extra: copied from the AdmissionRequest's userInfo
```

The review copies all four identity fields. With the user name alone, Kubernetes cannot match a grant bound to a
group, and the direct group grant described under *Why impersonation, not a direct grant to people* would never
pass.

Kubernetes RBAC matches verbs and subresources by name, so it accepts a verb and a subresource that no API
serves. The subresource is what makes grants per operation. Note how RBAC matches it:

- A rule on `inferenceservices` does **not** match `inferenceservices/rollout-force-blue-green`. A user with
  `verbs: ["*"]` on InferenceServices still cannot force.
- A rule on `inferenceservices/rollout-force-blue-green` grants only that operation.
- A rule on `*/rollout-force-blue-green` grants it on every resource kind.
- A rule on `resources: ["*"]` grants everything. A cluster admin therefore passes without `--as`. The audit log
  still records them, and the event names them.

### What the operator writes

Outside OME, in its own RBAC, once per cluster:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: break-glass-rollout-force}
rules:
- apiGroups: ["ome.io"]
  resources: ["inferenceservices"]
  verbs: ["get", "patch"]
- apiGroups: ["ome.io"]
  resources: ["inferenceservices/rollout-force-blue-green", "inferenceservices/rollout-force-disruptive"]
  verbs: ["break-glass"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: break-glass-rollout-force}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: break-glass-rollout-force}
subjects:
- {apiGroup: rbac.authorization.k8s.io, kind: User, name: break-glass-user}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: break-glass-impersonator}
rules:
- apiGroups: [""]
  resources: ["users"]
  resourceNames: ["break-glass-user"]
  verbs: ["impersonate"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: break-glass-impersonator}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: break-glass-impersonator}
subjects:
- {apiGroup: rbac.authorization.k8s.io, kind: Group, name: team-a-oncall}
```

An operator that wants disruptive granted more narrowly writes two identities and two roles. That is the reason
each mode is its own key.

**Why a plain user name, not a ServiceAccount.** Anyone who can create a ServiceAccount's tokens, or run a pod
in its namespace, can act as it. A user name with no account and no token can be reached only through
impersonation, which RBAC grants explicitly.

**Why impersonation, not a direct grant to people.** A person's everyday identity then cannot break glass by
accident: they must type `--as`. The audit log marks the request as impersonated, which makes every use easy to
find. An operator who prefers the direct grant binds the role to its group; OME does not care.

**Classic impersonation is broad, and that is a choice.** Whoever may impersonate `break-glass-user` can do
everything it can. The operator therefore keeps its role to `get`, `patch` and the operations. Constrained
impersonation, once a cluster runs 1.36, narrows that further, and it is pure RBAC.

### The webhook

One validating webhook, with failure policy `Fail` and `sideEffects: NoneOnDryRun`, registered on every cluster
for the resources the list names. Its `matchConditions` let only a request that **adds or changes** a guarded key
or a `guardsWith` key reach it: the CEL condition compares `object` with `oldObject` for each key in the list.
Every other request, including one that only removes guarded keys, skips this webhook.

The conditions must never fail to evaluate, because an evaluation error follows `failurePolicy: Fail` and refuses
the request, removals included. On create `oldObject` is null, and either object may have no annotations. The
chart therefore reads both maps through defaults:

```
has(object.metadata.annotations) ? object.metadata.annotations : {}
oldObject != null && has(oldObject.metadata.annotations) ? oldObject.metadata.annotations : {}
```

For each operation the request uses:

1. If the operation has a `reasonAnnotation`, require a non-empty reason of at most 256 characters.
2. Send the SubjectAccessReview. Denied: refuse, naming the key, the verb, the subresource, the user and
   `kubectl --as`. Error: refuse with `BreakGlassCheckFailed`.
3. Admitted, and the request is not a dry run: emit the event (next section).

Removal, or an unchanged key, needs no review. Create is treated as an add.

Skipping this webhook does not mean skipping OME. OME's existing validators for InferenceService, RolloutPolicy
and AutoscalerPolicy still see every update, removals included (Failure modes, item 2).

### The event of each use

The validating webhook emits a `BreakGlassUsed` event on the object with the operation, the user OME saw, the
reason, and the sentence `the Kubernetes audit log names the person behind an impersonated request`.

**The event means "admitted", not "saved".** After this webhook admits a request, a later webhook or policy can
still refuse it, and a write conflict can make the API server run admission again. The event can then report a
change that never landed, or report one change twice. The audit log is the record of what was saved. A dry run
(`--dry-run=server`) emits no event: the webhook declares `sideEffects: NoneOnDryRun` and skips the event when
the request's `dryRun` is set. Without that declaration the API server would refuse every dry run that reaches
the webhook.

**Why OME writes no record on the object.** A record annotation would add a mutating webhook and a guarded key
prefix, and still prove little:

- Under the recommended setup it would always say `break-glass-user`, the identity OME sees under `--as`.
- Every holder of the operation, which is the whole group that may impersonate `break-glass-user`, could write any
  name into it.
- Removing it would need only `patch`, so anyone could erase it.

The event and the audit log carry the same facts without these gaps.

### Placed services

On a hub, the webhook runs on the hub source as on any cluster. Each operation's own OEP decides whether its key
is copied to members (OEP-0015.3 copies the force keys). Whatever writes the member copy, normally the
placement controller, writes as its own identity on the member, so the operator grants that identity the
copied operations on each member. People need no binding on members.

The generic hub-to-member annotation merge never deletes a key (`mergeOwnedKeys` in
`pkg/controller/v1beta1/placement/controller.go`). An operation that is copied therefore needs its own removal
path, which its OEP defines.

### Hardcoded values, called out

OME defines the verb `break-glass`, the event reason `BreakGlassUsed` and the 256-character reason limit in Go.
The verb and the event reason are API contracts that operators write into RBAC and tooling, like the existing
`ome.io/rollout-*` keys. The reason limit is an annotation-size guard, not a behavioural choice. Every
operation, key, value and resource is config.

### Failure modes and mitigations

1. **The break-glass identity is over-granted.** Anyone who can impersonate it gets all its rights. Mitigation:
   keep its role to the operations it needs; adopt constrained impersonation on 1.36. Mitigation, not full fix.
2. **OME's webhook server is down.** The break-glass validator fails closed: no guarded key can be added or
   changed. Removal skips the break-glass validator, but not OME's existing validators. The chart registers them
   on the same server with `failurePolicy: Fail`: the InferenceService validator on create and update, and the
   RolloutPolicy and AutoscalerPolicy validators on create, update and delete. While the server is down they
   refuse every update, removal of a guarded key included, as they refuse any other edit today. So on member and single clusters a
   force cannot be stopped until the webhook server is back. Hubs do not install the InferenceService validator,
   so removal passes there. Break-glass adds no new way to block a removal. Mitigation: the webhook server's own
   availability, which every InferenceService edit already depends on.
3. **The config and the webhook rules drift.** Both render from the same chart values. A manager with an
   operation the webhook does not route logs it at start.
4. **An operation is removed from config while a key is set.** The key stays, now unguarded. That is the
   operator's choice and is logged at start.
5. **An operator has no audit logging, or drops `ome.io` writes from it.** OME's event holds the identity it
   saw, which under `--as` is the break-glass identity, not the person. Nothing reports the gap. Drawbacks, item 1,
   states the minimum audit policy.

## Test plan

1. **Unit**: config parsing (duplicates, bad names, bad keys, two operations on one key without distinct values
   refused); add, change, remove and unchanged for a guarded key; a change from one listed value to another needs
   the second operation; a value no operation lists is refused; adding or changing a `guardsWith` key needs the
   operation, and removing it does not; the reason rule; a review error refuses; the review carries the user, uid,
   groups and extra; the `matchConditions` evaluate without error on create and on objects with no annotations;
   an operation with two resources checks the subresource of the kind the request writes.
2. **envtest**: a user without the permission is refused; an impersonated user with it passes; a group-bound
   grant passes; a rule on `inferenceservices` with `verbs: ["*"]` does not pass; a rule on `*/<name>` passes;
   removal passes for a plain `patch` user; no configured operation means no change. Also:
   - `--dry-run=server` with the permission is admitted and emits no event;
   - client-side apply and server-side apply are each checked like a patch;
   - a create that already carries a guarded key needs the operation;
   - with OME's webhook server stopped, removing a guarded key is refused by OME's existing validators, and passes
     again once the server is back (Failure modes, item 2).
3. **Chart check**: no role the chart ships grants `break-glass` on any operation. The chart's editor role grants
   read-only verbs on `resources: ["*"]` in `ome.io`, so changing its verbs to `["*"]` would grant every
   operation; the check catches that. An invalid `breakGlass.operations` entry fails `helm template`.
4. **Multi-cluster KIND spec**: the placement controller's identity copies a guarded key to a member; a member
   without that grant refuses, and the hub reports it.

## Graduation criteria

- **Alpha**: the webhook and config, with the canary force keys of OEP-0015.3 as the first operations.
- **Beta**: `ome.io/allow-in-use-delete` guarded in at least one fleet, and a pre-production exercise that checks
  the audit trail end to end.
- **Stable**: two releases with no change to the verb, the subresource rule or the event reason.

## Drawbacks

1. OME cannot name the person; only the Kubernetes audit log can. The audit policy must therefore keep writes to
   `ome.io` objects at `Metadata` level or above, placed before any rule that drops custom-resource traffic. At
   that level each break-glass write records the real caller in `user` and `break-glass-user` in
   `impersonatedUser`. A cluster whose policy drops `ome.io` writes loses the person, and nothing reports an
   error. The minimum rule:

   ```yaml
   - level: Metadata
     verbs: ["create", "update", "patch"]
     resources:
     - group: ome.io
   ```
2. An operator must write RBAC on every cluster where a guarded key may be written, members included.
3. A subresource no API serves is unusual. `kubectl auth can-i` handles it with `--subresource` and warns that the
   verb is unknown; some RBAC review tools may list it as unknown too.

## Alternatives

1. **A list of users and groups in OME config.** Simple. Tradeoff: it goes stale, duplicates RBAC and names
   people in OME config. Rejected.
2. **One verb for all operations.** Simpler RBAC. Tradeoff: holding one operation grants every operation,
   including ones added later. Rejected in favour of a subresource per operation.
3. **One verb per operation** (`break-glass-rollout-force`). Also per operation. Tradeoff: a cluster admin's
   `verbs: ["*"]` rule on InferenceServices would pass it, which the subresource form prevents. Rejected.
4. **A new override object (CRD) whose `create` RBAC decides.** Its own audit record. Tradeoff: a CRD,
   controller and lifecycle for an annotation check. Rejected.
5. **Constrained impersonation now.** The tightest grant. Tradeoff: needs Kubernetes 1.36. Deferred.
6. **Operations on keys only, never on values.** A simpler check. Tradeoff: a design with levels of power has to
   spend one key per level, and then needs its own rule to refuse two levels set at once. Rejected: the canary
   force uses one mode key, and its two values are separate operations.
7. **A use record on the object** (`break-glass.ome.io/<name>` holding the user OME saw, written by a mutating
   webhook). Tradeoff: under `--as` it always names the break-glass identity, every holder could forge it unless a
   mutating webhook always overwrites it, and its removal would need its own guard. Rejected: the event and the
   audit log carry the same facts with no mutating webhook.
8. **A ValidatingAdmissionPolicy for the check.** A ValidatingAdmissionPolicy is a CEL rule that the API server
   runs itself, with no webhook server. Its CEL authorizer can make the same review:
   `authorizer.group('ome.io').resource('inferenceservices').subresource(op).namespace(ns).name(name).check('break-glass')`.
   A prototype of about 40 lines covered operations by value, `guardsWith`, unlisted-value refusal and the
   reason rule, and ran on Kubernetes 1.35.8. What it buys: no new webhook endpoint, certificate or
   SubjectAccessReview permission for the check; dry runs are safe by construction; the full user info passes
   automatically; and the chart renders it from the same values. What it does not cover: the `BreakGlassUsed`
   event, which still needs a webhook or the controller. MutatingAdmissionPolicy is beta and off by default in
   1.35, stable in 1.36, and cannot emit events either. Rejected for alpha, because the event still needs OME code
   in the admission path; worth revisiting if the event moves to the controller.

## Anticipated objections

**Q. Why not just RBAC? Why does OME need a webhook at all?**
A. RBAC cannot see which annotation a `patch` writes. The webhook reads the request and asks RBAC the one
question it can answer.

**Q. Why a fake subresource instead of a fake verb on the resource?**
A. So that a broad rule on the resource itself, including `verbs: ["*"]`, does not grant break-glass by
accident. Only an explicit rule naming the operation, or `resources: ["*"]`, does.

**Q. Why can anyone remove a guarded key?**
A. Removing a last-resort operation stops it. Any responder must be able to stop one quickly, without finding
someone who can break glass.

## Open questions

1. Whether `ome.io/rollout-promote-force` should become a guarded operation by default in the chart, or stay
   open for ordinary pacing.

**Status: provisional.** Nothing here is built. The alpha is the webhook and its config, with the OEP-0015.3
keys as its first operations.
