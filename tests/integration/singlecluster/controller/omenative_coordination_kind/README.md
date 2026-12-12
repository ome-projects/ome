# omenative_coordination_kind

KIND-backed integration suite for the OMENative cross-Component rollout
coordination layer. The suite requests one KIND cluster with a control-plane
node and two workers. Its specs share the cluster, the `fake-serving` image
and an in-process manager. They run against the kubelet, scheduler and containerd.

The suite covers contracts where real-kubelet timing matters: pod
lifecycle, drain races, EndpointSlice publication, real
ImagePullBackOff failures, and pod-UID rotation behavior under in-place
vs. recreate updates.

## What KIND covers

- Pod-lifecycle timing (drain races, recreate ordering, in-place
  patch convergence, post-recreate `serving=True` flip).
- Per-revision Service convergence as the Kubernetes EndpointSlice controller publishes endpoints.
- Sequential active-Component handoff (the soak window is observable).
- RatioBalanced gate at scale (in-flight projection + parallel drains).
- Failure escalation through real `ImagePullBackOff`.
- Pod-UID rotation (recreate vs in-place).
- Pure state-machine transitions (per-Component dispatch, group phase).
- Per-Instance counter and condition surface.

## Spec map

| Contract | Spec |
|---|---|
| BlueGreen converge | bluegreen_kind |
| RollingUpdate + RecreatePod | rolling_recreatepod_kind (B-1/2/3) |
| PD RecreatePod batch step (6 engines at 3 beside 2 decoders at 1, with and without surging routers in the group) | pd_recreate_batch_step_kind |
| PD SurgeThenDrain batch step (12 engines at 3 beside 8 decoders at 2 under the default budget, the decoder 45 s slower to start) | pd_surge_batch_step_kind |
| PD RecreatePod ratio rule with the decoder named first (12 engines beside 8 decoders at 10 percent, maintainRatio tolerance 10, the decoder 20 s slower to start; between batches the started picture stays within the tolerance, 0.8 decode Instances, of 3:2, and the engines of a batch follow its decoder) | pd_recreate_keep_ratio_kind |
| BlueGreen + RecreatePod | recreate_pod_kind |
| BlueGreen + RatioBalanced small | ratiobalanced_kind (C-1/4) |
| One member of a rollingUpdate group changed alone (maintainRatio, in-place, batch step, router in the group) | group_one_member_kind |
| BlueGreen + RatioBalanced load | loadtest_kind |
| RatioBalanced anchor snapshot + deliberate scale-down | ratio_anchor_scaledown_kind |
| RatioBalanced anchor for a late-joining group member | ratio_late_member_anchor_kind |
| RatioBalanced resize to 30:10 in the middle of a 15:15 roll (RecreatePod at 10 percent, and both sides patched in place) | ratio_resize_mid_roll_kind |
| Pause/resume Idle | pause_kind |
| Pause/resume mid-rollout | pause_midrollout_kind |
| InferenceReplica pause blocks pod recreation | inference_replica_pause_kind |
| Multi-pod topology PodGroup + worker affinity | topology_podgroup_kind |
| Single-replica safe default | single_replica_kind |
| Standalone InferenceReplica | standalone_replica_kind |
| Standalone InferenceReplica from refs | standalone_replica_refs_kind |
| InferenceService over a referenced replica | referenced_engine_kind |
| InferenceService over referenced router, engine and decoder replicas | referenced_roles_kind |
| InferenceService rollout over a referenced engine and router | referenced_rollout_kind |
| InferenceService sequential order over a referenced decoder and engine | referenced_rollout_kind |
| In-place opt-in | inplace_kind |
| Sequential | sequential_kind |
| Independent | independent_kind |
| PerComponent maxSurge | percomponent_surge_kind (E-1) |
| Sequential.Soak wall-clock | sequential_soak_kind |
| PD-disaggregated isolation | pd_isolation_kind + pd_kind |
| PD three-way (Engine+Decoder+Router) | pd_three_way_kind |
| PD concurrent ops | pd_concurrent_kind (PDA-1/2) |
| Annotation-driven migration | migrate_kind (11 specs) |
| Whole-gang migration + gang expiry teardown | migration_gang_kind |
| ObservedGeneration + per-Instance counters | status_surface_kind + status_kind |
| Event recorder firing | events_kind (7 specs) |
| Pod-state watch filters (label, cross-ISVC) | watches_kind |
| Scale up/down + pod lifecycle | lifecycle_kind |
| Bounded scale-down waves + victim order | bounded_scale_down_kind |
| Oversized-gang wave admission | scale_tr_oversized_gang_kind |
| Statusless-orphan refusal during scale-down | scale_tr_orphan_refusal_kind |
| Update deferred behind in-flight scale-down | scale_tr_update_race_kind |
| Rebound while a victim is drain-held | scale_tr_drain_rebound_kind |
| In-place update edge cases | update_kind |
| State-machine interleavings | interleave_kind (INT-5) + interleave_extra_kind (INT-1..4/6) |
| Runtime+model resolution (CBM/CSR stall, missing CSR) | runtime_resolution_kind (RT-4/5) |
| Partial failure recovery | partial_failure_kind (PF-1/2/3) |
| Bad-image failure → Failed | bad_image_kind |
| Parked repair heals when its cause disappears | failed_repair_heal_kind |
| ISVC delete cascade (pods/Services/CRs) | cleanup_lifecycle_kind (LIFE-DEL) |
| Per-pod headless DNS + EndpointSlice hostname | peer_discovery_kind (PEER-DNS) |
| Per-revision Service emission + drift correction | producer_services_kind (SVC-1/2) |
| Status.Components.Traffic[] steady + mid-bump | producer_traffic_kind (TRAFFIC-1/2) |
| No RolloutCoordinationReady stamped without coord block | regression_kind (REG-1+10) |

## Running locally

Run from the repository root. Give KIND a temporary kubeconfig in this shell before choosing a test command.

```sh
export KUBECONFIG="$(mktemp)"
make test-kind                                  # full suite
GINKGO_FOCUS='PD per-Component' make test-kind  # narrow to specific specs
GINKGO_FOCUS='RecreatePod' make test-kind       # narrow by It-string fragment
OME_TEST_SCHEDULER=ome-scheduler make test-kind      # same suite under the gang scheduler (installs charts/ome-scheduler into the cluster)
```

`make test-kind` requires `docker` running on the host and a `kind` binary on
PATH or at `bin/kind` (`make kind` installs the pinned version there). The
target adds `bin/` to the test process's PATH and sets `KIND_KEEP_CLUSTER=true`
by default so the cluster is reused across
runs — set `KIND_RECREATE=true` to force a fresh one (use after suspected
dirty state).

To delete this suite’s cluster, use `PATH="$PWD/bin:$PATH" kind delete cluster --name ome-coord-kind --kubeconfig "$KUBECONFIG"` in the same shell.

For a focused run with additional Go test flags, prepare the dependency CRDs with `make dep-crds` first.

```sh
KUBECONFIG="$(mktemp)" KIND_KEEP_CLUSTER=true \
  PATH="$(pwd)/bin:$PATH" \
  go test ./tests/integration/singlecluster/controller/omenative_coordination_kind/... \
  -v -timeout 30m -ginkgo.v -ginkgo.focus 'rollout converges'
```

CI runs the suite in file groups, each group in a KIND cluster of its own.

## Cross-suite dependencies

- Within one test process, matching source, Dockerfile and build arguments let the suite reuse a fake-serving image build.
- `tests/integration/dep-crds/prometheus-operator/` PodMonitor CRD is
  applied at suite startup (the OMENative reconciler hard-requires it).
- `tests/integration/dep-crds/scheduler-plugins/` PodGroup CRD is
  applied so multi-pod topology and gang object wiring run end to end.
- The suite runs under KIND's default scheduler unless `OME_TEST_SCHEDULER`
  names the gang scheduler. That run also needs Helm and kubectl. The fixture
  runtime selects the scheduler, and the specs check it with `kindfix.SchedulerName()`.
- The suite runs OME’s controllers with a fake model cache and the fake-serving HTTP server.

## Adding a new spec

1. Use `newCoordFixture` + `applyFixture` + `deferFixtureCleanup` from
   `helpers_test.go`. The fixture wires the standard CBM/CSR/ISVC
   shape, plus the node-label fix
   (`kindutil.LabelClusterBaseModelReady`) for OME pod-injection
   scheduling.
2. Use `kindLongTimeout` / `kindMediumTimeout` / `kindShortTimeout` /
   `kindPollInterval` from `timeouts_test.go` (5 minutes, 2 minutes,
   30 seconds and 100 milliseconds). These waits allow time for the
   kubelet to start pods while other specs use the cluster.
3. If the test images need to differ (in-place tests need distinct
   digests, not aliases), use `kindutil.ImageBuildSpec.BuildArgs`
   threaded through `suite_test.go` to give each tag a real content
   diff (see `inplace_kind_test.go` for the pattern).
4. Classify the new spec file into a group of the `coordination` suite in
   `tests/integration/kind-spec-groups.json`. CI rejects a spec file that no
   group owns, and a group entry that names no file.
