# Integration tests

The suites under `tests/integration/` run OME's controllers and webhooks against a Kubernetes API server. There are two kinds:

- **envtest suites** start a local kube-apiserver and etcd, with no kubelet. They are fast and hermetic, and `make integration-test` runs most of them.
- **KIND suites** run against a real kubelet, scheduler and container runtime, in a cluster that KIND starts in Docker. A directory whose name ends in `_kind` is a KIND suite.

## Layout

```
tests/integration/
├── dep-crds/             # CRDs of optional dependencies, vendored for the suites (dep-crds/README.md)
├── framework/            # scaffolding of the envtest suites
├── components/, util/    # helpers every suite shares
├── kindutil/             # scaffolding of the KIND suites, and the source of the fake-serving image
├── kindfix/              # what the KIND suites share on top: manager setup, model, runtime and ISVC fixtures, status readers
├── singlecluster/        # one directory per suite, most of them under webhook/, controller/ and agents/
└── multicluster/         # placement suites that run several API servers
```

Most suites use Ginkgo. Common helpers include `util.RunSuite` to run Ginkgo specs and `kindutil.RunKindSuite` to set up a KIND cluster. The scheduler rollout suite uses Go's testing package.

Both `framework.StartManager` (envtest) and `kindutil.StartManager` (KIND) build the manager's cache from `managercache.Options`, the shape `cmd/manager` runs with: only pods carrying the `ome.io/inferenceservice` label key, managedFields dropped from every object. A controller that reads what production never caches fails in the suites as it fails in production. A suite that needs Kueue to watch pods without the OME label can pass `framework.WithEveryPodCached()`.

`controller/smallcontrollers` is one suite for five small controllers (AcceleratorClass, the ServingRuntime inheritance reconcilers, runtime-revision GC with its webhook, the RolloutPolicy and AutoscalerPolicy status controllers) plus the canary analysis status schema check, one spec file per controller, so they share one control-plane start.

## envtest suites

`make integration-test` runs the webhook, CRD/RBAC defaulting, controller and agent metadata suites. The scheduler rollout suite is run on its own, below.

```sh
make integration-test
KUBEBUILDER_ASSETS="$(bin/setup-envtest use "$(cat .envtest-k8s-version)" -p path)" \
  go test ./tests/integration/singlecluster/webhook/inferenceservice/... -v   # focused
```

`KUBEBUILDER_ATTACH_CONTROL_PLANE_OUTPUT=true` forwards the envtest kube-apiserver/etcd stdout+stderr into test logs when debugging control-plane startup failures.

### Scheduler rollouts

A gang is a group of pods the scheduler places together. Each gang in this test needs nodes with the same topology label, called a domain. Five prefill gangs of two pods and two decode gangs of four fill 18 nodes in three domains. Both sides roll together and must free nodes before starting replacements. Each seed starts one envtest server for the InferenceService controller, InferenceReplica controller and scheduler. The suite grows the pool in stages so that the first prefill batch and decoder start in different domains. The scheduler chooses every node. The simulated kubelet marks bound pods ready and removes terminating pods one at a time.

```sh
export KUBEBUILDER_ASSETS="$(bin/setup-envtest use "$(cat .envtest-k8s-version)" -p path)"
go test ./tests/integration/singlecluster/controller/scheduler_rollout/... -run TestFullPoolRollout -v -timeout 30m
OME_SCHEDULER_ROLLOUT_SEEDS=16 go test ./tests/integration/singlecluster/controller/scheduler_rollout/... -run TestFullPoolRollout -v -timeout 3h
OME_SCHEDULER_ROLLOUT_SHARD=2/8 go test ./tests/integration/singlecluster/controller/scheduler_rollout/... -v -timeout 30m
```

`OME_SCHEDULER_ROLLOUT_SHARD` holds `<i>/<n>` and runs that share of the cases. With it unset, every case runs. A table of cases opts in by calling `skipOutsideShard(t, id)` first in each case's subtest. It creates its fixtures inside that subtest, after the helper returns. The helper hashes the test's name and the case id, so each case runs in exactly one shard. A test that calls no helper runs in every shard.

When `go test` runs `TestFullPoolRollout`, it builds one scheduler in a temporary directory for all seeds unless `OME_TEST_SCHEDULER_BINARY` supplies the binary. The test installs the PodGroup definition from the module version in the root `go.mod`. The scheduler receives its own kubeconfig for that seed's server.

With `OME_SCHEDULER_ROLLOUT_SEEDS` unset, seed zero tries to release two decoder nodes and then waits for prefill replacements to bind. If the wait reaches 12 seconds, the simulated kubelet resumes ordinary deletion. Two more seeds shuffle the deletion order and delays. A seed fixes the simulated kubelet's random choices. The controllers and scheduler can still run in a different order. A control with six spare nodes must finish with both sides ready on version 2. A positive value sets the number of shuffled seeds per full pool and adds the 54-node pool. The larger pool has 17 prefill gangs and five decode gangs. A 17-order sample averaged 27 seconds per seed on 18 nodes and 39 seconds on 54 nodes.

The longer run also restarts the scheduler or controllers, removes a node from the rebuilding decoder’s domain, scales prefill, and rolls decode alone. It tries a surge with four spare nodes and rolls two services together, including services with three gang widths between them.

The suite checks every binding and reads the pods at each service publication's API resource version. If one of four decoder pods disappears, the service can still report one serving gang. The replica counts the loss on its next pass. The next service pass must copy that count by the time it finishes, even if it makes no status write. The completion check also requires every pod’s `Ready` condition and OME’s serving gate.

A full pool listed in `openPools` must show a decoder waiting for four nodes while two domains each have two free nodes. An unexpected timeout or failed safety check fails the test. When every sampled order finishes and passes every safety check, the test prints those orders and asks for the pool's entry to be removed.

### Multi-cluster real-Kueue suite (`multicluster/`, gated by `OME_MC_REALKUEUE=1`)

The suite validates single-active multi-cluster placement against a *real* Kueue admission stack. The default `make integration-test` runs this suite's **sim** path (`admitDerivedOn`); with the env gate it stands up 1 control-plane + 2 member envtest apiservers in one process, each member running a full OME manager + Kueue (core controllers + scheduler + pod webhook), and drives fan-out → real quota-gated admission → race → loser-sweep for real (no kubelet — admission = Kueue scheduling-gate removal). Run it via:

```sh
make dep-crds
export KUBEBUILDER_ASSETS="$(bin/setup-envtest use "$(cat .envtest-k8s-version)" -p path)"
OME_MC_REALKUEUE=1 go test ./tests/integration/multicluster -v -timeout 20m                           # full suite, opt-in
OME_MC_REALKUEUE=1 go test ./tests/integration/multicluster -v -timeout 20m -ginkgo.focus='S1|S3'     # narrow to specific scenarios
```

The three API servers and three OME managers share one process. Kueue runs inside both member managers. Loser-sweep assertions check the placer's contract — derived **deleted or Terminating** — not full reaping, because the member's finalizer teardown (IR + Kueue-gated pods) is eventually-consistent and lags under load.

## KIND suites

Every KIND suite needs:

- a Docker daemon on the host: KIND brings the cluster up as Docker containers;
- a `kind` binary on `PATH` or at `bin/kind`: `make kind` installs the pinned version;
- a throwaway `KUBECONFIG`. The targets create the cluster in whatever file the caller exports, so export a temporary file first: `export KUBECONFIG="$(mktemp -t ome-kind-XXXXXX.kubeconfig)"`.

Run `make test-kind` for rollout coordination. The suite guides give their local commands and prerequisites.

- [Rollout coordination](singlecluster/controller/omenative_coordination_kind/README.md)
- [Scheduler failover and gang preemption](singlecluster/controller/scheduler_failover_kind/README.md)
- [Multi-cluster scale-out](multicluster/scaleout_kind/README.md)

A KIND suite that is not listed here keeps its guide in a `README.md` beside its specs.

`make test-kind-clean` deletes every KIND cluster visible to Docker. The coordination guide shows how to delete its cluster by name.
