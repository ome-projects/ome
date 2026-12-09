// The gen-reference-shape family's rows of the table, written from the walks' facts.

package isvcreplay_test

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

// A rollout may take three of the 24 pods out of service.
var serviceBudgetScenariosGenReferenceShape = []serviceBudget{
	{"gen-reference-shape-twenty-four-engines-recreate-push", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {24, 21}}},
}

func init() {
	serviceBudgetScenarios = append(serviceBudgetScenarios, serviceBudgetScenariosGenReferenceShape...)
}

func TestReferenceShapeServicePublishesItsServingPods(t *testing.T) {
	const name = "gen-reference-shape-twenty-four-engines-recreate-push"
	observeWalk(t, name, func(view replay.TickView) {
		listed := enginesWithReadyEndpoints(view)
		serving, reachable := 0, 0
		for _, pod := range view.Pods[v1beta1.EngineComponent] {
			if !podreadiness.ReadyAndServing(pod) {
				continue
			}
			serving++
			if pod.Spec.NodeName != "" && pod.Status.PodIP != "" && listed.Has(pod.UID) {
				reachable++
			}
		}
		if reachable != serving {
			t.Errorf("tick %d: %d of %d serving engine pods have a node and a Ready endpoint at their address for their revision", view.Tick, reachable, serving)
		}
		if view.Tick == 1 {
			checkExchangedEngineAddresses(t, view)
		}
	})
}

// Traffic goes to the address in the endpoint, even when its pod reference names the right pod.
func enginesWithReadyEndpoints(view replay.TickView) sets.Set[types.UID] {
	addresses := make(map[types.UID]string)
	for _, pod := range view.Pods[v1beta1.EngineComponent] {
		addresses[pod.UID] = pod.Status.PodIP
	}
	filtered := slices.Clone(view.EndpointSlices)
	for i := range filtered {
		filtered[i].Endpoints = slices.DeleteFunc(slices.Clone(filtered[i].Endpoints), func(ep discoveryv1.Endpoint) bool {
			if ep.TargetRef == nil {
				return true
			}
			ip := addresses[ep.TargetRef.UID]
			return ip == "" || !slices.Contains(ep.Addresses, ip)
		})
	}
	return readyRoutingUIDs(view, view.Services, filtered)
}

func checkExchangedEngineAddresses(t *testing.T, view replay.TickView) {
	t.Helper()
	pods := slices.Clone(view.Pods[v1beta1.EngineComponent])
	if len(pods) < 2 || pods[0].Status.PodIP == pods[1].Status.PodIP {
		t.Fatal("the first two engines need different addresses")
	}
	one, two := pods[0].DeepCopy(), pods[1].DeepCopy()
	one.Status.PodIP, two.Status.PodIP = two.Status.PodIP, one.Status.PodIP
	one.Status.PodIPs, two.Status.PodIPs = two.Status.PodIPs, one.Status.PodIPs
	pods[0], pods[1] = one, two
	view.Pods = map[v1beta1.ComponentType][]*corev1.Pod{v1beta1.EngineComponent: pods}
	listed := enginesWithReadyEndpoints(view)
	if listed.Has(one.UID) || listed.Has(two.UID) || listed.Len() != len(pods)-2 {
		t.Errorf("%d engines have matching endpoints after two exchanged addresses, want only the other %d", listed.Len(), len(pods)-2)
	}
}
