package isvcreplay_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestPublishedHoldWithoutRequestedConsult(t *testing.T) {
	tc := scenarioNamed(t, "published-hold-outlasts-240s-limit")
	sc := *tc.scenario
	sc.Timeline = slices.Clone(sc.Timeline)
	for i, tick := range sc.Timeline {
		sc.Timeline[i].Events = slices.DeleteFunc(slices.Clone(tick.Events), func(e replay.TimelineEvent) bool {
			return e.ID == replay.RolloutConsult
		})
	}
	var samples []holdObservation
	observe := func(v replay.TickView) {
		c := v1beta1.DecoderComponent
		samples = append(samples, holdObservation{tick: v.Tick, now: v.Now,
			held: map[v1beta1.ComponentType]bool{c: serviceReportsPairingHold(v, c)}})
	}
	if _, err := replay.Run(context.Background(), &sc, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	spans := publishedHoldSpans(samples)
	if len(spans) != 1 || spans[0].length(samples[len(samples)-1].now) != 275*time.Second {
		t.Fatalf("the service must report its full 275-second wait: %+v", spans)
	}
}

func TestPublishedHoldRefusedStarts(t *testing.T) {
	for _, item := range []struct {
		name  string
		tick  int
		event replay.TimelineEvent
	}{
		{"published-hold-outlasts-240s-limit", 10, replay.TimelineEvent{ID: "member.recreateStarted"}},
		{"published-hold-none-without-a-consult", 4, replay.TimelineEvent{ID: "member.surgePodCreated"}},
	} {
		t.Run(item.name, func(t *testing.T) {
			sc := *scenarioNamed(t, item.name).scenario
			sc.Timeline = slices.Clone(sc.Timeline[:item.tick])
			tick := &sc.Timeline[item.tick-1]
			item.event.Args.Component = string(v1beta1.DecoderComponent)
			item.event.Args.Index = ptr.To(int32(1))
			tick.Events = append(slices.Clone(tick.Events), item.event)
			if _, err := replay.Run(context.Background(), &sc, replay.Options{}); err == nil || !strings.Contains(err.Error(), "replica did not admit") {
				t.Fatalf("tick %d should refuse a second decoder start: %v", item.tick, err)
			}
		})
	}
}

func TestPublishedHoldWalksFollowReplicaWrites(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if tc.scenario.PairingHold == nil {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			var before replay.TickView
			observeWalk(t, tc.name, func(v replay.TickView) {
				for _, c := range pairingSides {
					ir := v.Replicas[c]
					if ir == nil {
						continue
					}
					old := before.Replicas[c]
					if old != nil && ptr.Deref(old.Spec.PairingProtocol, "") != ptr.Deref(ir.Spec.PairingProtocol, "") &&
						old.Status.UpdateRevision != ir.Status.UpdateRevision && ir.Status.ObservedGeneration < ir.Generation {
						t.Errorf("tick %d: %s reported the new revision before observing generation %d", v.Tick, c, ir.Generation)
					}
					checkPairingPodChanges(t, v.Tick, before.Pods[c], v.Pods[c])
				}
				before = v
			})
		})
	}
}

func checkPairingPodChanges(t *testing.T, tick int, before, after []*corev1.Pod) {
	t.Helper()
	present := map[string]bool{}
	for _, p := range after {
		present[string(p.UID)] = true
		if podreadiness.IsPodReady(p) && p.Spec.NodeName == "" {
			t.Errorf("tick %d: pod %s reports Ready before a node has it", tick, p.Name)
		}
	}
	for _, p := range before {
		if !present[string(p.UID)] && servingPod(p) && p.DeletionTimestamp == nil {
			t.Errorf("tick %d: pod %s left while its preceding publication still served traffic", tick, p.Name)
		}
	}
}
