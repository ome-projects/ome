# OEP-0030.1: TPU slices with the provider's slice scheduler and Kueue

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Terminology](#terminology)
  - [What was verified](#what-was-verified)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Parts 1 and 2: merged](#parts-1-and-2-merged)
  - [Part 3: Provision after Kueue reserves quota](#part-3-provision-after-kueue-reserves-quota)
  - [Part 4: One Kueue Workload per Instance](#part-4-one-kueue-workload-per-instance)
  - [Part 5: A configured priority class name](#part-5-a-configured-priority-class-name)
  - [Part 6: Keep OME's slices out of preemption](#part-6-keep-omes-slices-out-of-preemption)
- [Design Details](#design-details)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
- [Open Questions](#open-questions)
<!-- /toc -->

## Summary

**Tl;dr:** OME creates a TPU slice before Kueue decides whether the Instance
may run. So an Instance waiting on quota holds a slice it cannot use, and every
chip in it. I propose that OME provision a queued Instance's slice as a Kueue
admission check, after Kueue has reserved the quota. That mechanism is built,
behind config; [Design Details](#design-details) describes it as built.

OEP-0030 made `ome-controller` provision the slice each Instance runs on. Those
slices meet two schedulers OEP-0030 did not design for: the provider's slice
scheduler, which moves and preempts slices, and Kueue, which gates pods on
quota. Checking both found six problems. Two are fixed (Parts 1 and 2); this
OEP proposes fixes for the other four.

This applies to OMENative workloads on provision-only TPU pools. Static pools,
and pods without a Kueue queue label, are unaffected.

## Motivation

### Terminology

- **Slice**: a GKE `Slice` object that binds a TPU topology to partitions of a
  provision-only node pool. Its hosts carry `cloud.google.com/gke-tpu-slice`
  set to its name, and a pod that selects that label is *confined* to the
  slice. OME derives the name from the Instance and slot, so a pod can name its
  slice before the slice exists.
- **Slice scheduler**: the provider's controller that assigns partitions to
  slices, preempts lower-priority slices (`cloud.google.com/slice-priority`),
  and reassigns failed ones. It binds only pods whose `schedulerName` is
  `slice-scheduler`; `ome-scheduler` binds OME's pods. OME reaches it only
  through the `Slice` object: OME creates a slice with no partitions, the
  slice scheduler assigns them, and OME reads the result.
- **Gated**: a pod with `kueue.x-k8s.io/queue-name` is created with a scheduling
  gate, which keeps it unschedulable. Kueue tracks it as a *Workload* and
  removes the gate, i.e. *admits* it, once it fits its ClusterQueue's quota.
- **Kueue preemption**: Kueue deleting an admitted Workload's pods to admit a
  higher-priority one. It is unrelated to slice preemption by the slice
  scheduler; the two read different priorities.

### What was verified

Each finding was checked against the code. The Kueue findings were also run
hermetically: envtest, a stub `Slice` CRD, the InferenceReplica controller with
slice provisioning, and Kueue v0.19.3 (controllers, scheduler and pod webhook)
in one manager. No kubelet ran, so "admitted" means Kueue removed the gate.
Findings 3 to 5 describe OME without Parts 3 and 4, which is how a cluster
still behaves until it sets their config. Finding 6 still holds.

1. *Fixed by Part 1.* The slice scheduler cleared an OME slice's partitions
   while OME's pods still ran on the old hosts. OME noticed only a deleted
   slice.
2. *Fixed by Part 2.* Every OME slice carried the same priority.
3. **A queued Instance holds a slice Kueue has not admitted.** With the queue's
   quota used, a second Instance's slice was created 3.5 s after the Instance,
   before any pod existed for Kueue to judge. OME then created the pod and
   Kueue gated it. The slice stayed ready, its chips idle, for as long as the
   pod waited (30 s and more in the run).
4. **Kueue preemption frees quota, not chips.** Kueue deleted the low-priority
   pod 0.5 s after the high-priority pod appeared. OME recreated it 1 s later
   and Kueue gated it. 45 s later the low Instance still held the same ready
   slice: a gated pod counts as holding its slice, so nothing releases it.
5. **A multi-pod Instance is admitted pod by pod.** OME sets no Kueue pod-group
   labels, so each pod is its own Workload. With quota for one of two pods,
   Kueue admitted the leader and gated the worker. The whole 8-chip slice stayed
   held for an Instance that cannot start on half its pods.
6. **A missing WorkloadPriorityClass gates a pod forever.** The
   dedicated-cluster path stamps `kueue-scheduling-high-priority`, a Go
   constant. On a cluster without that class Kueue creates no Workload, so the
   pod stays gated and, per finding 3, holds its slice.

### Goals

1. A queued Instance holds no slice until Kueue has reserved its quota (Part 3).
2. A Kueue preemption frees the victim's chips, not only its quota (Part 3).
3. Kueue admits a multi-pod Instance whole or not at all (Part 4).
4. No Kueue priority class name is a literal in the binary (Part 5).
5. An operator can keep the slice scheduler from preempting OME's slices
   (Part 6).

### Non-Goals

- Changing Kueue.
- Fleet-wide quota, which OEP-0024 covers.
- Static pools, which OME neither provisions nor releases.

## Proposal

### Parts 1 and 2: merged

- **Part 1.** A slice is *lost* when it has no partitions, or a bound pod's
  node no longer carries its label. OME then deletes the slice's bound pods and
  rebuilds the Instance once the slice is ready on its new hosts.
- **Part 2.** `tpuSliceProvisioning.slice.podAnnotations` lists annotation keys
  copied from the pod template onto each slice, e.g.
  `cloud.google.com/slice-priority`. A slice keeps the values it was created
  with.

### Part 3: Provision after Kueue reserves quota

**What must be true.**

1. A queued Instance, one whose pods carry a queue label, holds no slice until
   Kueue has reserved its quota (findings 3 and 5).
2. When Kueue evicts a queued Instance, OME releases its slice once no pod runs
   on it (finding 4).
3. A pod becomes schedulable only once its slice is ready and its hosts are
   visible. This is OEP-0030's guarantee, restated.
4. An Instance without a queue label provisions exactly as it does today.

**Options.**

a) **Provision the slice as a Kueue admission check.** An operator lists OME's
   `AdmissionCheck` on a ClusterQueue. OME creates a queued Instance's pods
   first, confined to the slot's slice by name. Kueue gates them, reserves the
   quota, and waits on the check. OME then provisions the slice and marks the
   check `Ready` once the slice is ready and its hosts visible, and Kueue
   removes the gate. On eviction Kueue resets the check and deletes the pods,
   and OME releases the slice. *Tradeoff:* OME depends on Kueue's `Workload`
   and `AdmissionCheck` APIs.
b) **A second scheduling gate that OME owns.** OME provisions after Kueue
   removes its gate, then removes its own. *Tradeoff:* Kueue counts the
   Instance admitted for the minutes the slice takes, and a slice that cannot
   be provisioned has no way to hand the quota back.
c) **Release a gated Instance's slice after a timeout.** *Tradeoff:* a
   mitigation, not a fix. The slice is still created before Kueue looks, held
   for the timeout, and churned for an Instance that waits longer than it.

**I recommend (a).** Admission checks exist for provisioning that must follow a
quota reservation; Kueue's `ProvisioningRequest` check does the same for node
autoscaling. With (a), Kueue owns retries and backoff (a check in `Retry`
returns the quota and requeues), the Workload shows what it waits on, and
eviction resets the check, which is the signal requirement 2 needs. (c) is worth
shipping only as a stopgap while (a) is built.

Q. *"Creating pods before their slice is ready breaks OEP-0030's rule."*
A. That rule stops a pod from waiting `Pending` on a slice that may never
activate, and from binding to a half-activated one. A gated pod cannot be
scheduled, and `Ready` requires the same readiness OEP-0030 checks. The
guarantee holds; it now attaches to when the pod becomes schedulable, not when
it is created.

Q. *"Why not size quota under provisionable capacity instead?"* A. That caps
how many Instances hold slices. It does not stop a queued Instance from holding
a slice it got before Kueue looked. It narrows the gap; it does not close it.

### Part 4: One Kueue Workload per Instance

Each pod of a multi-pod Instance carries `kueue.x-k8s.io/pod-group-name`, unique
to the Instance's current incarnation, and the
`kueue.x-k8s.io/pod-group-total-count` annotation. Kueue then admits all of an
Instance's pods or none, and with Part 3 one Workload maps to one slice.
Built, behind `lifecycle.kueuePodGroups`.

OME's own gang, the scheduler-plugins `PodGroup`, sees no pod until Kueue
ungates all of them, so I expect no deadlock between the two. That is OEP-0018's
open question, and the suite below must show it before Beta.

*Failure mode if skipped:* finding 5.

### Part 5: A configured priority class name

The dedicated-cluster path reads the WorkloadPriorityClass name from config,
with no in-code default; unset, it stamps no priority-class label. OEP-0024
already flags the constant as a hardcoded value.

*Failure mode if skipped:* finding 6.

### Part 6: Keep OME's slices out of preemption

The slice scheduler moves a healthy, bound slice only to preempt it for a slice
of strictly higher priority. When it does, it marks the victim for eviction and
assigns the victim's partitions to the preemptor in the same pass. It waits for
no pod first, not even its own; its drain only delays clearing the victim's own
partition list. So OME cannot close the window by reacting faster, and making
that drain wait for OME's pods would not close it either.

Instead, an operator keeps OME's slices out of preemption with Part 2. List
`cloud.google.com/slice-priority` in `slice.podAnnotations`, and give OME's
runtimes a priority no lower than any other workload's on the pool. The slice
scheduler never preempts a slice of equal or higher priority. Which workloads
get that priority is the operator's policy; Part 6 is a documented setting, not
code.

The other moves stay with OME's rebuild. A failed slice moves itself, and
partitions marked broken are not given to another slice. OME rebuilds the
Instance when the slice's partitions change (Part 1). Rebuilding as soon as the
slice is marked for eviction or reports a failed state is not built.

*Failure mode if skipped:* a higher-priority slice can be given partitions
whose chips OME's pods still hold. The window lasts until Part 1 deletes those
pods: one reconcile plus the pods' termination grace period.

## Design Details

**Tl;dr:** Part 3 (a) is built, behind config. A cluster that sets none of the
keys below behaves exactly as before. The departures from the proposal are
listed under [Departures from the proposal](#departures-from-the-proposal); the
largest is that OME never answers `Rejected`.

### Terminology

- **Check**: an entry in a Kueue Workload's `status.admissionChecks`, one per
  AdmissionCheck its ClusterQueue lists. Kueue removes a pod's gate only once
  every check on its Workload is `Ready`. A check is `Pending`, `Ready`,
  `Retry` (Kueue hands the quota back and queues the Workload again) or
  `Rejected` (Kueue deactivates the Workload until a person turns it back on).
- **Quota reservation**: Kueue's `QuotaReserved=True` condition on a Workload.
  Kueue reserves quota first, then waits for the checks; a Workload can hold
  quota for minutes before its pods start.
- **After-quota pod**: a pod OME created before its slice existed, marked with
  the annotation `ome.io/tpu-slice-after-quota: "true"`. OME provisions its
  slice only once Kueue reserves quota for it.
- **Queued Instance**: an Instance that takes the after-quota order. The
  definition is under [Which Instances](#which-instances).

### Configuration

Every value comes from config, with no default in the binary. Each one is
optional, and leaving one unset leaves its behaviour off.

| Key | Where | What it does |
|---|---|---|
| `tpuSliceProvisioning.admissionCheck.controllerName` | controller ConfigMap | OME answers every AdmissionCheck whose `spec.controllerName` equals it, and marks it `Active`. |
| `tpuSliceProvisioning.admissionCheck.provisionTimeout` | controller ConfigMap | A slice not ready this long after the quota reservation answers `Retry`. Unset never times out. |
| `tpuSliceProvisioning.admissionCheck.retryDelay` | controller ConfigMap | The `requeueAfterSeconds` on a `Retry`. Unset leaves the delay to Kueue's own backoff. |
| `ome.controller.kueueAdmissionCheckName` | `ome-resources` chart | Creates the AdmissionCheck, only where Kueue's `kueue.x-k8s.io/v1beta2` API is served. |
| `--cluster-queue-admission-check` / `quotaManager.materialize.admissionChecks` | quota manager | Lists the check, optionally `onFlavors`, on every ClusterQueue the quota manager writes. |

Listing the check on a ClusterQueue is the opt-in. Without it, no Workload
waits on OME and no Instance changes order.

### Which Instances

An Instance takes the after-quota order only when **all** of these hold,
checked each time the pass creates one of its pods:

1. Its pod template carries `kueue.x-k8s.io/queue-name`.
2. That LocalQueue's ClusterQueue lists an AdmissionCheck with OME's
   controller name. `onFlavors` is ignored here: one flavor may cover both
   provision-only and static pools, so it cannot separate them.
3. One Kueue Workload covers the whole Instance: the Instance is one pod, or
   `lifecycle.kueuePodGroups` is on (Part 4). Without a pod group Kueue admits
   pod by pod, and one slice would map to several Workloads (finding 5).
4. For a pod group, Kueue has not already admitted the group's Workload and
   still runs it. A group Kueue is evicting, has finished, or is deleting
   does not count as admitted.

Every other Instance keeps today's order: slice first, then pods. Rule 4 is
the subtle one. Under restart policy `None` a lost pod is recreated inside its
admitted group, and Kueue ungates it at once. A pod created before its slice
would then wait `Pending` on a slice that does not exist yet, which is exactly
what OEP-0030 forbids.

### How a queued Instance runs

Take a ClusterQueue with quota for one 4-chip slice and two single-pod
Instances.

1. **Pods first.** OME creates both pods at once. Each selects its slot's
   slice by name (`nodeSelector[nodeLabels.slice]`) and carries the
   after-quota annotation. Kueue gates both. No slice exists.
2. **Quota.** Kueue reserves quota for Instance 0 only. Instance 1's Workload
   holds none, so OME writes nothing to it and creates no slice for it.
3. **Provision.** The InferenceReplica pass sees Instance 0's reservation
   (the controller watches Workloads for changes to `QuotaReserved` and to the
   checks). It creates the slot's slice and answers `Pending`, with the
   slice's state as the message, e.g. `slice x is waiting for partition
   assignment`.
4. **Admit.** Once the slice is ready and every host it needs is visible, OME
   answers `Ready` with the slice's name. Kueue removes the gate and the pod
   schedules onto the slice.

Instance 1 holds a gated pod and no chips until quota frees up. That closes
findings 3 and 5.

**Release.** A slot whose pods wait for quota keeps no slice once Kueue has
*declined* the quota, i.e. a scheduling attempt left `QuotaReserved` false,
or Kueue is evicting the Workload. A Workload Kueue is evicting counts as
holding no quota, though `QuotaReserved` stays true until its pods stop. So
when Kueue evicts or preempts a Workload, the next pass releases the slot's
slice once no pod runs on it (finding 4).

Until Kueue has tried the Workload, the slot keeps the slice it has. That is
what lets a gang rebuilt as a new pod group, or a recreated pod, reuse its
ready slice when Kueue reserves the quota at once. The cost: a Workload Kueue
never tries, e.g. one queued behind a blocked head under `StrictFIFO`, keeps
its slice while it waits, as it did before Part 3.

If a Workload loses its reservation without an eviction, e.g. its LocalQueue
is stopped, OME also resets a `Ready` check back to `Pending`, so Kueue cannot
admit it later onto a released slice.

**Lost slices.** An after-quota pod that no node has taken never ran on its
slice, so Part 1 never counts the slice as lost under it. While such a pod is
ungated, the pass provisions its slice instead. Once the pod is bound, Part
1's rule "the slice was created after the pod" would be true for every
after-quota pod. So for these pods it compares the slice's creation with the
time the pod was scheduled.

**A slow slice.** With `provisionTimeout` set, a slice not ready that long
after the reservation answers `Retry`, with the slice's state in the message.
Kueue hands the quota back and queues the Workload again after `retryDelay`.
The pass releases the slice, and provisions a new one at the next
reservation. A slot whose slice another owner holds, or whose slice OME is
releasing, answers `Retry` too, since neither slice can become ready for this
reservation. A slice create the API server refuses answers `Pending` with the
failure, so the timeout applies to it as well.

OME leaves a `Retry` it wrote alone until Kueue acts on it. Kueue resets the
check to `Pending` when it evicts the Workload. Rewriting the `Retry` before
then would either hide it under a `Pending`, or leave a second one that Kueue
would apply to the next reservation.

### Who answers which Workload

Two writers share the check, split by one pod field.

- **The InferenceReplica pass** answers a Workload whose owner pod is an
  InferenceReplica's pod confined to a slice. It is the only code that knows
  whether the slice's hosts are visible and healthy, and the only writer of
  slices, which keeps the sweep of unused slices correct.
- **`NoSliceReconciler`** answers `Ready` for every other Workload that lists
  the check: a Job, plain pods, or an Instance on a static slice. Kueue scopes a
  check only by flavor, so without this answer those Workloads would wait for
  good while holding quota. It reads an owner pod live when the cache lacks it,
  since the manager caches only OME's pods.

Both write by server-side apply on the Workload's status, under the field
owner `ome-tpu-slice-admission`, and each write carries the Workload's UID and
resourceVersion. If Kueue changed the Workload since OME read it, the write
fails and OME decides again from the newer copy. OME writes only when the state
or message changes, and answers `Retry` only while the Workload holds quota
and Kueue is not evicting it, because Kueue ignores `Retry` without a
reservation.

Two metrics cover the path: `ome_tpu_slice_admission_answers_total{state}`
counts each state OME writes, and `ome_tpu_slice_admission_ready_seconds`
times a quota reservation to its `Ready`.

### Departures from the proposal

| The proposal said | As built | Why |
|---|---|---|
| `Rejected` when another owner holds the slot's name | `Retry` | `Rejected` deactivates the Workload (`spec.active=false`), and its pods stay gated until a person turns it back on. Demand OME cannot serve never reaches Kueue: the pass withholds those pods, as it does today. |
| `Retry` when a create fails | A failed create answers `Pending` with the failure; any `Pending` turns `Retry` after `provisionTimeout`, and a slice being released answers `Retry` | A create can fail for a moment. Kueue never times out a `Pending` check, so without a bound, chips stranded without quota would turn into quota stranded without chips. |
| An Instance is queued when its template carries a queue label | Also: its ClusterQueue lists the check, one Workload covers the Instance, and an admitted group is not joined pods-first | Part 3 is opt-in per ClusterQueue, and OME must know before it creates pods, or they wait on a check nobody listed. |
| The check controller sets the check from the slice | The InferenceReplica pass answers for slices; a separate controller marks the check `Active` and answers `Ready` for Workloads that need no OME slice | Readiness includes host visibility, which only the pass computes. Kueue gives non-OME Workloads on the queue no other way through. |
| The controller maps a Workload to its slot through the pods' labels | Through the Workload's owner pods, the slice they select, and the after-quota annotation | The annotation tells after-quota pods apart from today's, which the lost-slice, holding and sweep rules all need. |

### Failure modes

- **OME's manager is down.** A ClusterQueue that lists the check admits
  nothing new, Jobs included. Admitted work keeps running. Mitigation, not a
  fix: leader-election failover, and turning the check off by removing it from
  the ClusterQueues first.
- **The wrong turn-off order.** Deleting the AdmissionCheck while a
  ClusterQueue lists it makes that ClusterQueue inactive
  (`AdmissionCheckNotFound`). Removing OME's config first leaves the check
  unanswered. Remove the check from the ClusterQueues first, then OME's config.
- **Two misconfigured cases relax OEP-0030's guarantee.** A pod in a
  namespace Kueue does not manage is never gated, and removing the check from
  a ClusterQueue ungates its pods. Either way an after-quota pod waits
  `Pending` on a slice that is still provisioning. OME provisions it at once,
  and the slice is selected by name, so no other pod can take it.
  `lifecycle.unschedulableGracePeriod` counts this wait too, so a grace
  shorter than slice provisioning ends the Instance before its slice is ready.

### Known gaps

- Only the first of OME's checks on one Workload is answered. One check per
  ClusterQueue is the supported setup. TBD whether two are ever needed.
- A `Pending` answer of "N of M hosts visible" is re-checked on Slice and
  Workload events, not on node label changes. It catches up at the next one.
- The manager's Workload cache holds each Workload's pod templates. TBD:
  strip them before the check is listed on a large cluster.
- A gated pod's answer is computed from the replica's current pod template,
  not from the pod's own. After a template change, a pod of the older version
  gets the answer for the newer slice shape until the engine replaces it.
- A `retryDelay` that is not a whole number of seconds is rounded down, since
  Kueue reads the delay in seconds.
- Each `Retry` re-queues the Workload after the same `retryDelay`, with no
  cap. A slot name another owner holds therefore keeps cycling until a person
  frees the name. TBD whether a growing delay is worth it.

## Test Plan

- **Parts 3 to 5:** a hermetic real-Kueue envtest suite, the setup described
  under [What was verified](#what-was-verified), running findings 3 to 6 as
  scenarios, with the expectations flipped: no slice before quota, a released
  slice after a preemption, a gang admitted whole, and no stranded pod for a
  missing class. The Part 3 suite below covers the first and third; TBD for a
  preemption spec, which unit tests cover for now.
- **Part 3, as built:** an envtest suite runs Kueue v0.19.13's controllers,
  scheduler and pod webhook beside the InferenceReplica controller. Its ten
  specs cover: the check turning `Active`; a pod created first and admitted
  once its slice is ready; two Instances against quota for one, where the
  second gets no slice; admission once quota is raised; a namespace Kueue does
  not manage; a ClusterQueue without the check; a gang rebuilt on free quota,
  which keeps its ready slice; a replacement pod joining an admitted gang; a
  pod that needs no slice; and a slice that never becomes ready, which hands
  its quota back and is provisioned again. Each behaviour spec fails with the
  code it covers turned off.
- **Part 6:** Part 2's tests cover copying the priority onto slices. TBD:
  envtest cases for rebuilding an Instance on a slice marked for eviction or
  reporting a failed state, which come with that rebuild.
- **e2e on a test cluster** with quota below demand: no slice held by a gated
  Instance beyond the check's wait, and a preemption that frees the victim's
  partitions within one slice release (TBD: a number once measured).

## Graduation Criteria

- **Alpha:** Parts 1, 2 and 5 merged.
- **Beta:** Part 3 (a) available to a ClusterQueue that lists the check, Part 4
  behind config, and the hermetic suite passing with the flipped expectations.
- **Stable:** Part 3 the default for queued TPU workloads on provision-only
  pools, with a measured preemption-to-free time.

## Drawbacks

OME takes a dependency on Kueue's `Workload` and `AdmissionCheck` APIs, and one
Instance's admission is split across two controllers. Debugging an Instance that
does not start means reading its InferenceReplica status and its Workload's
check. The mitigations are that the check's message carries the slice's state,
and that `ome_tpu_slice_admission_ready_seconds` shows how long admissions
take.

## Alternatives

1. **Static slices for queued workloads.** Pre-carve the shapes a queue needs
   and leave quota as the only gate. Proven for uniform shapes, but it gives up
   on-demand shapes, which is why OEP-0030 exists.
2. **The slice scheduler as the check controller.** Fewer moving parts in OME,
   but the slice scheduler would have to understand Instances and slots, the
   coupling OEP-0030 rejected.
3. **Kueue's `ProvisioningRequest` check.** Built for node autoscaling. Nothing
   implements it for GKE slices, so OME would write that implementation anyway.

## Open Questions

1. *Answered.* How does a Kueue pod group treat a replaced pod under OME's
   restart policies? Under the default policy, an Instance that loses a pod is
   rebuilt as a new group with a new Workload, and OME deletes the old
   group's Workload. Under restart policy `None` the replacement joins the
   admitted group and Kueue ungates it at once, so OME provisions its slice
   first, as today (rule 4 under [Which Instances](#which-instances)).
2. Should slice priority (Part 2) follow the Workload's priority class, so an
   operator sets one priority instead of two? TBD.
3. If OME's slices must stay preemptible, the window closes only inside the
   provider: the slice scheduler would assign a victim's partitions after its
   pods are gone, or the provider's slice controller would refuse to activate
   partitions still listed on another slice. TBD: whether the controller
   already refuses. Owner: TBD.
