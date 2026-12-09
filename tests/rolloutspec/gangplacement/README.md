# Which rolls can leave a gang waiting at the scheduling gate?

The example pool is the full pool of the scheduler's tests (`fullGangFleet`): three domains of 18 nodes, filled by 17 gangs of two pods and five gangs of four. The gangs of two stand for prefill and the gangs of four for decode. Each gang must bind its pods in one domain, a set of nodes with the same topology label value. Two pods of a decode gang leave domain A. Two prefill pairs return to B. In the whole-domain model, the first pair reserves all of B. Its first pod waits for its partner. The second pair takes the two free nodes in A. When the last two decode pods leave, A and B each have two free nodes. The four returning decode pods wait for room together. The other four decode gangs keep their bound pods. Serving also requires those pods to be ready and receiving traffic. [Model test](gate_test.go)

The scheduler reserves individual nodes in B. In `TestReturningGangsShareOneDomainAtTheGate`, the second pair binds while one member of the first pair waits. Both pairs finish in B, leaving four nodes together in A for the returning decode gang. All four decode pods bind there. [Scheduler test](../../../scheduler/pkg/plugins/gangpack/plugin_test.go)

## Ordinary batches and outside events in the model with the gate

The model tries every order of old pod departures, plans and member arrivals. A gang is stranded when it still waits and no remaining event can place it. The whole-domain model test above reaches one such ending. The full grid and the hypothetical policies below are model results. [Placement table](placement.tsv)

| Model policy | Ordinary batches that can strand a replacement, out of 1,686 | Outside-event configurations that can strand a replacement, out of 55 |
| --- | ---: | ---: |
| `best-fit` | 371 | 53 |
| `prefer` | 197 | 53 |
| `prefer+hold` | 0 | 43 |
| `old-only` | 0 | 50 |
| `all` | 0 | 40 |
| `prefer+nodes` | 0 | 53 |

Each ordinary batch runs on an unchanged pool. The grid covers 49,003 starting layouts per policy. Best fit (`best-fit`) can strand a replacement in 10,187 of them. All 580 feasible equal-width configurations finish. Preferring the old domain still leaves 197 configurations at risk when each forming gang reserves its domain.

In the five-batch example, best fit produces 6,039 reachable endings. Of those, 2,903 leave a replacement waiting. A shortest such order takes 20 events. With the old-domain preference, whole-domain reservations strand a replacement in 2,875 of 6,011 endings. With named-node reservations the model finds 1 ending and 0 endings with a replacement waiting. [Five-batch results](placement.tsv)

An outside-event batch rebuilds one gang of two and one of four. Five pools fit both. Two domains of four have zero or two spare nodes. Three domains of four have zero, two or four spare nodes.

- A lost node can strand a replacement in each pool under every policy. The scheduler's `TestLostNodeLeavesTooLittleRoomInEachDomain` shows how losing one node can leave both domains too small. [Scheduler test](../../../scheduler/pkg/plugins/gangpack/plugin_test.go)
- A newcomer can take room before a replacement reserves it. A restart also loses the in-memory record of the old domain. The scheduler tests `TestANewGangCanTakeTheNodesAnAbsentGangNeeds` and `TestSchedulerRestartCanSplitTheRoomForAReturningGang` show each event. [Scheduler tests](../../../scheduler/pkg/plugins/gangpack/plugin_test.go)
- With released nodes held for their old owners and a required domain recorded on the PodGroup, the model counts 40 open configurations under `all`. Each involves a node loss or a restart with a newcomer. Only the newcomer can wait in 7 more model configurations under `all`. It needs four nodes in any pool or two nodes in either full pool.

## Three widths in the gate model and the scheduler's sampled orders

The three-width pools run gangs of two, three and four together. The table includes 12 nodes divided evenly between two or three domains, and pools with 12 nodes **per domain**. Each batch contains one gang of each width, or a second gang of one width. Zero through four nodes can be spare. Of 80 configurations, 48 have a starting layout. For example, three domains of four cannot fill completely with all three widths because a gang of three leaves one node. The scheduler's `TestRebuiltGangRollShapes` also exercises three widths, using gangs of two, four and eight. Its fixtures and the exhaustive grid cover different pools.

| Gate model policy | Three-width configurations that can strand a replacement, out of 48 | Stranded orders with 3 pairs, out of 2,048 | Stranded orders with 4 pairs, out of 2,048 |
| --- | ---: | ---: | ---: |
| `best-fit` | 38 | 709 | 845 |
| `prefer` | 37 | 408 | 666 |
| `prefer+hold` | 0 | 0 | 0 |
| `old-only` | 0 | 0 | 0 |
| `all` | 0 | 0 | 0 |
| `prefer+nodes` | 0 | 0 | 0 |

With 12 nodes in total, 5 configurations fit in two domains of six and 3 fit in three domains of four. Among these 8 configurations, `best-fit` can strand a gang in 6, `prefer` in 5 and `prefer+nodes` in 0. The other 40 feasible configurations use 12 nodes per domain.

The last two columns use the same queues and seeds as the scheduler's `TestRebuiltGangsShareRoomAcrossRemovalAndGateOrders`. A four-pod gang leaves A. The pairs leave B, C, B and, for four pairs, C. Each turn draws one old pod to remove or one replacement pod to schedule. A gang's last removal queues all its replacements. Each successful turn puts refused pods back in the queue. Whole-domain reservations strand the four-pod gang in 1,074 of 4,096 orders. Named-node reservations complete all 4,096. The table's `gate-orders` rows also give the distinct endings across every order for these exact layouts. [Order driver](orders_test.go)

The recorded whole-domain scheduler releases the old assignment before choosing another domain. If no domain fits, the next pod tries best fit without a remembered domain. Keeping that memory after refusal gives 405 and 665 stranded orders in the model. Dropping it reproduces the recorded 408 and 666. `TestRebuiltGangsFitInTheirDomains` samples deletion orders and schedules each returning gang together. Its orders exercise a different timing. [Recorded orders](scheduler-orders.tsv) · [Scheduler test](../../../scheduler/pkg/plugins/gangpack/plugin_test.go)

## What each policy reserves at the gate

- `best-fit` remembers no old domain. A gang takes the tightest fitting domain and names break ties. Its first member reserves the entire domain until its last member enters. [Best fit](../../../scheduler/pkg/topology/domains.go) · [DomainAssignments.Choose and Place](../../../scheduler/pkg/placement/assignments.go)
- `prefer` models the whole-domain scheduler that produced the recorded `prefer` orders. A replacement starts with the domain of its PodGroup's last gang. It takes that domain if the whole gang fits and the domain is open. Otherwise it tries best fit among the open domains. `TestRebuiltGangReservesItsDomainAndBindsTogether` checks the reservation through each member. [GangPack.chooseDomain](../../../scheduler/pkg/plugins/gangpack/plugin.go) · [DomainAssignments.Choose](../../../scheduler/pkg/placement/assignments.go) · [Scheduler test](../../../scheduler/pkg/plugins/gangpack/plugin_test.go)
- `prefer+nodes` models the scheduler's reservations for individual nodes. A returning gang whose old domain has room can reserve disjoint places beside another gang. If it needs a promised node, the scheduler remembers the refused pod. When the owner finishes or gives up its reservation, the scheduler requeues that pod once. Another member can try sooner, and a scheduled pod leaving can also give it a turn. If bound or assumed pods leave too little room, it tries best fit among unreserved domains. A newcomer also uses best fit among unreserved domains. Each model node holds one interchangeable pod. Subtracting a gang's own places once and tracking their owner represents the named nodes. The scheduler uses physical node names and checks member-specific fit. Read `chooseForUnplacedGang`, `ReserveInDomain` and `PlaceWithNodes` in the scheduler. Its `TestReturningGangsShareOneDomainAtTheGate` and `TestReturningGangRetriesWhenItsReservationDrainsOrUnwinds` cover sharing and retry. [reservations.go](../../../scheduler/pkg/placement/reservations.go) · [plugin.go](../../../scheduler/pkg/plugins/gangpack/plugin.go) · [reserve.go](../../../scheduler/pkg/plugins/gangpack/reserve.go) · [Scheduler tests](../../../scheduler/pkg/plugins/gangpack/plugin_test.go)

The remaining three policies are model proposals. All use whole-domain reservations at the gate. `prefer+hold` also keeps each departing pod's node for its old gang until the replacement plans. A restart clears those holds and their domain history. `old-only` requires the domain recorded on the PodGroup, including after a restart. `all` combines that requirement and the old-node holds. [Model policies](model_test.go)

## Inputs and event boundaries in the gate model

The ordinary grid covers two and three named domains of 2, 3, 4, 5, 6 or 18 nodes each. It pairs widths 1:2, 1:4, 2:4, 2:8 and 4:8. Equal-width pairs use 1, 2, 4 and 8. Spare counts are the distinct values in zero, one and either width. Each batch names zero through four narrow gangs and zero through two wide gangs. The empty batch serves as a control.

Every starting placement must fit all sides. The search tries every distribution of spare nodes and batch gangs. It names gangs on the same side in order of their original domain. Non-rolling gangs fill the remaining nodes using the same widths. A row marked `infeasible` has no such starting placement.

Every old pod in an open batch is deleting. Each release frees one node. After a gang's last old pod leaves, its replacement can arrive. The first member's scheduling turn chooses a domain and claims room for the whole gang. Each additional member takes a separate turn. The last one releases the reservation and all members bind. Width one completes in its first turn. A completed batch carries its remaining room into the next batch. [Scheduler Reserve](../../../scheduler/pkg/plugins/gangpack/reserve.go) · [Permit](../../../scheduler/pkg/plugins/gangpack/permit.go)

Each outside-event row requires its listed events once. A lost node stays unavailable, including when an old pod occupying it later leaves. When a gang loses an unfilled place, its admitted members keep waiting. Another departure can make room for the rest. If their wait expires first, the surviving places return to the pool. The model treats this expiration as a separate event and gives it no duration. A restart returns every unbound gang to the queue and clears scheduler memory. Bound pods keep their places. The model assumes a completed batch is ready before the next batch opens. It omits repair of serving gangs, independent timeouts on healthy nodes, preemption, heterogeneous node requirements and later readiness changes. Width one represents a PodGroup of one.

## Batch sizes used with the gate

A batch lists the gangs that can start together. In the orders below, N3 means the third narrow gang and W1 means the first wide gang. The example pool starts narrow gangs in B seven times, A once and C nine times. The five wide gangs start in A four times and B once. It starts both sides together and creates no extra gangs. It can take four prefill gangs and one decode gang out of service. It keeps the shares started on the two sides within three percentage points when possible. These inputs give batches of 3:1, 4:1, 3:1, 4:1 and 3:1.

The controller's `readBatchMember` uses each side's unavailable budget for drains. With `keepRatio` enabled and a tolerance set, `readBatchStep` calls `pairedBatchPlan(engine.movable(), decoder.movable(), engine.step, decoder.step, *tolerance)`. Its `fitBatch` compares `c.skew <= limit`. Here the skew is 100 times the absolute difference between prefill starts times desired decode and decode starts times desired prefill. The limit is tolerance times both desired counts. Within the band, the largest batch wins, then the smallest gap. Outside the band, the smallest gap wins, then the largest batch. More decode starts break a remaining tie. [batch_step.go](../../../pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination/batch_step.go) · [batch_plan.go](../../../pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination/batch_plan.go)

## Checking every order with the gate

The individual-event search visits each state once in breadth-first order. It keeps the remaining members and reservation owner for each forming gang. A batch can finish only after all its replacements bind. Distinct placements of named gangs in earlier batches count as distinct endings. When those placements leave equal room, the following batch can share one search.

The ordinary search groups turns that give the same choices. For each next plan it releases the fewest old pods needed for that choice and finishes any previous gang in the chosen domain. Other domains can stay reserved. Opening another domain only adds a competitor for this turn and can wait until later. A first refusal can also change a gang's next choice, so the search keeps that turn. With named-node reservations on an unchanged pool, every returning gang has its own places until a gang moves. Each therefore fits in its old domain, and the only ending restores the starting layout.

The table counts distinct endings. Its order columns give a shortest path to any stranded gang and to a stranded replacement. `same` refers to the path beside it. Consecutive equal member turns are printed together and still count individually. The tests replay each printed path. They also compare the grouped search's complete sets of endings and shortest lengths with individual pod events on small pools. [Grouped search](batch_model_test.go) · [Independent comparison](placement_test.go)

The table holds 32,214 cells and takes about 30 seconds to regenerate. To check the recorded bytes or regenerate them, run the corresponding command.

```sh
go test ./tests/rolloutspec/gangplacement -count=1
go test ./tests/rolloutspec/gangplacement -run '^TestPlacementTable$' -count=1 -update-placement -v
```

## Reproducing the scheduler samples

The saved scheduler orders identify every seed that left the gang of four waiting. The model compares each ending and prints the removal and scheduling turns on a difference. [Scheduler orders](scheduler-orders.tsv)

To reproduce the saved orders, use two scratch checkouts of the scheduler: one that reserves a whole domain for `prefer`, and one that reserves individual nodes for `prefer+nodes`. Each checkout needs `TestRebuiltGangsShareRoomAcrossRemovalAndGateOrders` and its helpers in `scheduler/pkg/plugins/gangpack/`. Copy the recording helper into that directory. Save the recording test beside it as `plugin_scheduler_orders_test.go`. [Recording helper](testdata/record_scheduler_orders_test.go) · [Recording test](testdata/plugin_scheduler_orders_test.go.txt)

Run this command from `scheduler/`. Each output line starting with `WAIT` gives a pair count and a seed. The record lists those lines under each policy in that order.

```sh
go test ./pkg/plugins/gangpack -run '^TestRecordSchedulerOrders$' -count=1 -v
```
