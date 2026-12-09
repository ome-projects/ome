package isvcreplay_test

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

func TestGenNodeFaultsKeepTheOtherInstancesServing(t *testing.T) {
	scenarios := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		scenarios[tc.name] = tc.scenario
	}
	for name, affected := range map[string]int{
		"gen-node-faults-fifteen-at-rest-decoder-first":                          6,
		"gen-node-faults-fifteen-at-rest-decoder-loss-first-decoder-ready":       6,
		"gen-node-faults-fifteen-at-rest-decoder-loss-first-engine-ready":        6,
		"gen-node-faults-fifteen-at-rest-decoder-loss-first-ready-together":      6,
		"gen-node-faults-fifteen-at-rest-decoder-only":                           3,
		"gen-node-faults-fifteen-at-rest-engine-first":                           6,
		"gen-node-faults-fifteen-at-rest-engine-loss-first-decoder-ready":        6,
		"gen-node-faults-fifteen-at-rest-engine-loss-first-engine-ready":         6,
		"gen-node-faults-fifteen-at-rest-engine-loss-first-ready-together":       6,
		"gen-node-faults-fifteen-at-rest-together":                               6,
		"gen-node-faults-twenty-four-service-recreate-first-bound-pod-lost":      9,
		"gen-node-faults-twenty-four-service-recreate-first-loss-before-binding": 6,
		"gen-node-faults-twenty-four-service-recreate-first-loss-with-binding":   6,
		"gen-node-faults-twenty-four-service-surge-last-both-pods-lost":          8,
		"gen-node-faults-twenty-four-service-surge-last-old-pod-lost":            1,
		"gen-node-faults-twenty-four-service-surge-last-peers-lost":              8,
	} {
		t.Run(name, func(t *testing.T) {
			if scenarios[name] == nil {
				t.Fatal("missing walk", name)
			}
			genNodeFaultsReadCapacity(t, scenarios[name], affected)
		})
	}
}

func genNodeFaultsReadCapacity(t *testing.T, scenario *replay.Scenario, affected int) {
	t.Helper()
	taken := map[v1beta1.ComponentType]sets.Set[int32]{}
	limits := map[v1beta1.ComponentType]int{}
	for side, spec := range scenario.Initial.Service.Components {
		c := v1beta1.ComponentType(side)
		taken[c] = sets.New[int32]()
		down, err := intstr.GetScaledValueFromIntOrPercent(spec.UpdateStrategy.RollingUpdate.MaxUnavailable, int(spec.Replicas), true)
		if err != nil {
			t.Fatal(err)
		}
		limits[c] = int(spec.Replicas) - down
	}
	observe := func(view replay.TickView) {
		genNodeFaultsMarkLoss(scenario.Timeline[view.Tick-1], taken)
		for c, limit := range limits {
			lists, err := rolloutspec.DeriveServiceLists(context.Background(), view.Service, c, view.Pods[c])
			if err != nil {
				t.Fatal(err)
			}
			serving := sets.New[int32]()
			for _, pod := range view.Pods[c] {
				index, ok := query.InstanceIdxFromLabels(pod)
				if ok && servingPod(pod) && lists.ListedIn(pod.Name) != "" && !taken[c].Has(index) {
					serving.Insert(index)
				}
			}
			if want := limit - len(taken[c]); len(serving) < want {
				t.Errorf("tick %d: %d unaffected %s Instances serve, need %d", view.Tick, len(serving), c, want)
			}
		}
	}
	if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, indexes := range taken {
		total += len(indexes)
	}
	if total != affected {
		t.Errorf("lost pods on %d Instances, expected %d", total, affected)
	}
}

// A deleted node can hold serving pods of either version. Both leave the count on the loss tick.
func genNodeFaultsMarkLoss(tick replay.Tick, taken map[v1beta1.ComponentType]sets.Set[int32]) {
	loss := false
	for _, event := range tick.Events {
		if event.ID == "pod.stableGone" {
			loss = true
		}
	}
	if !loss {
		return
	}
	for _, event := range tick.Events {
		if event.ID == "pod.stableGone" || (event.ID == "member.capacityLost" && event.Variant == "newRevision") {
			taken[v1beta1.ComponentType(event.Args.Component)].Insert(*event.Args.Index)
		}
	}
}
