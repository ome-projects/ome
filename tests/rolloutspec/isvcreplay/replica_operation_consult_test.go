package isvcreplay_test

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestReplicaReportsItsOwnBudgetBeforeAStart(t *testing.T) {
	sc := operationScenario(t, "sibling-failures")
	side := sc.Initial.Service.Components["engine"]
	side.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(0))
	side.UpdateStrategy.RollingUpdate.MaxUnavailable = ptr.To(intstr.FromInt(1))
	sc.Timeline = sc.Timeline[:3]
	sc.Timeline[2].Events = []replay.TimelineEvent{{ID: replay.RolloutConsult, Variant: "start", Args: replay.EventArgs{Component: "engine", Index: ptr.To(int32(0))}}}
	v := operationViews(t, sc)[2]
	ir := v.Replicas[v1beta1.EngineComponent]
	if h := ir.Status.RolloutHold; h == nil || h.Gate != v1beta1.RolloutHoldGateBudget || h.Target != ir.Status.UpdateRevision {
		t.Fatalf("with 8 healthy engines and a surge budget of 0 the first replacement must wait: %+v", h)
	}
}

func TestReplicaWaitsForTheReplacementEndpointBeforeConsultingPairing(t *testing.T) {
	sc := operationScenario(t, "pairing-hold")
	sc.Timeline = sc.Timeline[:9]
	for i, ev := range sc.Timeline[7].Events {
		if ev.ID == "member.readyOnTarget" {
			sc.Timeline[7].Events[i].Args.ListedAfter = "5m"
		}
	}
	v := operationViews(t, sc)[8]
	ir := v.Replicas[v1beta1.EngineComponent]
	if h := ir.Status.RolloutHold; h != nil && h.Gate == v1beta1.RolloutHoldGatePairing {
		t.Fatalf("the replacement has no endpoint for five minutes but the replica consulted pairing: %+v", h)
	}
}

func TestSourceDrainWaitsForThePublishedEndpoint(t *testing.T) {
	sc := operationScenario(t, "operation-starts")
	// The decoder starts serving on tick 8. Its endpoint becomes eligible on tick 9.
	for i, ev := range sc.Timeline[7].Events {
		if ev.ID == "member.readyOnTarget" && ev.Args.Component == "decoder" {
			sc.Timeline[7].Events[i].Args.ListedAfter = "5s"
		}
	}
	_, err := replay.Run(context.Background(), sc, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "waits for the published endpoint") {
		t.Fatalf("a source drain before endpoint publication returned %v", err)
	}
}

func TestStartConsultNamesAnInstanceTheStepCanUpdate(t *testing.T) {
	sc := operationScenario(t, "pairing-hold")
	sc.Timeline = sc.Timeline[:9]
	consult := &sc.Timeline[8].Events[1]
	consult.Variant = "start"
	consult.Args.Index = ptr.To(int32(0))
	_, err := replay.Run(context.Background(), sc, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "partition of 3 keeps engine Instance 0") {
		t.Fatalf("the step keeps engine 0 on the old version, but its start returned %v", err)
	}
}

func TestSourceDrainRespectsTheUnavailableBudget(t *testing.T) {
	sc := operationScenario(t, "sibling-failures")
	sc.Timeline = sc.Timeline[:3]
	sc.Initial.Config.UpdateRetry = nil
	event := func(id string, index int32) replay.TimelineEvent {
		return replay.TimelineEvent{ID: id, Args: replay.EventArgs{Component: "engine", Index: ptr.To(index)}}
	}
	sc.Timeline[2].Events = []replay.TimelineEvent{event("member.surgePodCreated", 0), event("member.surgePodCreated", 1)}
	for _, events := range [][]replay.TimelineEvent{
		{event("member.readyOnTarget", 0), event("member.readyOnTarget", 1)},
		{event("member.oldPodsGone", 1)},
		{event("member.capacityLost", 1)},
		{event(replay.SurgeSourceDraining, 0)},
	} {
		sc.Timeline = append(sc.Timeline, replay.Tick{Tick: len(sc.Timeline) + 1, Events: events})
	}
	_, err := replay.Run(context.Background(), sc, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "Budget") {
		t.Fatalf("one updated engine is down with zero unavailable allowed, but the source drain returned %v", err)
	}
}
