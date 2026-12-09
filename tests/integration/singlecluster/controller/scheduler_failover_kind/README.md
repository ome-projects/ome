# Scheduler failover and gang preemption

The suite installs the scheduler chart with two replicas on separate worker nodes and a 60-second leader lease. It enables preemption for one gang at a time.

- `leader_failover_kind_test.go` finds the leader through its Lease and pauses the Docker container for its worker node. Once that node stops reporting Ready, the test creates a gang with one leader and one worker. It gives the standby two minutes to take the Lease and both gang pods five minutes to become Ready while the paused node is still NotReady. A sampler checks that no test pod binds to the paused node.
- `gang_preemption_kind_test.go` splits four workers into two domains of two nodes. Each node has eight simulated accelerators. Two low-priority gangs of one pod each fill domain A. A medium-priority gang of two fills domain B. A high-priority gang needs two nodes together and fits in neither domain.

The first test checks that the scheduler evicts both low-priority gangs and marks each pod as preempted. Their `preStop` hooks sleep for 10 and 40 seconds. A standalone pod must stay off the first free node. Once both pods exit, the high-priority gang must run in domain A, and both evictions must have events. The second test deletes the scheduler leader while the evicted pods take 150 seconds to shut down. Its successor must keep the reservation and avoid further evictions.

In both tests a sampler checks that the two medium-priority pods keep their original IDs and have no deletion timestamp. It checks that each test pod bound in domain A has a name from the evicted gangs or the high-priority gang.

The suite skips with a message unless `OME_TEST_SCHEDULER` names the gang scheduler. CI gives each file its own cluster and a 45-minute test timeout. Register a new file in the `scheduler` suite of `tests/integration/kind-spec-groups.json`.

The local target runs the suite in the four-worker `ome-scheduler-failover-kind` cluster with a 30-minute timeout. It needs Docker, KIND, Helm and kubectl. It sets `OME_TEST_SCHEDULER` and builds the image from `scheduler/` if Docker needs it.

```sh
KUBECONFIG="$(mktemp)" make test-kind-scheduler-failover
```
