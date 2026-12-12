package isvcreplay_test

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// endpointsLagScenario is the 12 prefill and 8 decode surge roll whose
// endpoints controller lists every new pod 45 s after it turns Ready.
const endpointsLagScenario = "prefill-decode-surge-twelve-eight-endpoints-listed-after-45s"

// endpointsLagTicks are the ticks the probe reads, as the scenario's
// timeline numbers them.
const (
	// decodeReadyTick is when new decode pod 0 turns Ready beside the 8 old
	// decode pods; the controller lists it nine ticks of 5 s later.
	decodeReadyTick  = 7
	decodeListedTick = 16
	// prefillReadyTick is when new prefill pods 0 and 1 turn Ready beside
	// the 12 old prefill pods; both are listed at prefillListedTick.
	prefillReadyTick  = 19
	prefillListedTick = 28
)

// TestPrefillDecodeSurgeEndpointsProbe replays the endpoints-lag scenario
// with the observer on and reads the split against the Ready endpoints:
// while a new pod is Ready but not yet listed its revision carries no
// weight and the TrafficEndpointsReady condition names the wait; the share
// moves on the tick the controller lists the pod, and I2 holds throughout.
func TestPrefillDecodeSurgeEndpointsProbe(t *testing.T) {
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == endpointsLagScenario {
			candidate := candidate
			tc = &candidate
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", endpointsLagScenario)
	}
	views := map[int]replay.TickView{}
	var trafficFindings []replay.Finding
	observe := func(view replay.TickView) {
		views[view.Tick] = view
		for _, finding := range replay.CheckInvariants(view) {
			if finding.Invariant == replay.InvariantTrafficBacked {
				trafficFindings = append(trafficFindings, finding)
			}
		}
	}
	if _, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(trafficFindings) > 0 {
		t.Fatalf("I2 must hold on every tick, got %+v", trafficFindings)
	}

	decoder, engine := v1beta1.DecoderComponent, v1beta1.EngineComponent
	for tick := decodeReadyTick; tick < decodeListedTick; tick++ {
		expectOneRevision(t, views[tick], decoder, 100)
		expectEndpointsWait(t, views[tick], "decoder revision", "1 pod Ready, 0 listed")
	}
	// 8 old decode pods beside the one listed replacement: 89/11.
	expectShares(t, views[decodeListedTick], decoder, 89, 11)
	expectEndpointsCondition(t, views[decodeListedTick], corev1.ConditionTrue)

	for tick := prefillReadyTick; tick < prefillListedTick; tick++ {
		expectOneRevision(t, views[tick], engine, 100)
		expectEndpointsWait(t, views[tick], "engine revision", "2 pods Ready, 0 listed")
	}
	// 12 old prefill pods beside the two listed replacements: 86/14.
	expectShares(t, views[prefillListedTick], engine, 86, 14)
	expectEndpointsCondition(t, views[prefillListedTick], corev1.ConditionTrue)
}

func expectOneRevision(t *testing.T, view replay.TickView, c v1beta1.ComponentType, percent int32) {
	t.Helper()
	traffic := view.Service.Status.Components[c].Traffic
	if len(traffic) != 1 || traffic[0].Percent != percent {
		t.Fatalf("tick %d: %s traffic = %+v, want one revision at %d%%", view.Tick, c, traffic, percent)
	}
}

func TestScriptedTrafficSamplesReadTheListedDecoderPods(t *testing.T) {
	listedPods := 0
	observeWalk(t, endpointsLagScenario, func(view replay.TickView) {
		if view.Tick != decodeListedTick {
			return
		}
		listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
		for _, pod := range view.Pods[v1beta1.DecoderComponent] {
			if pod.UID != "" && listed.Has(pod.UID) {
				listedPods++
			}
		}
	})
	if listedPods != 9 {
		t.Fatalf("tick %d lists %d decoder pods by UID, want 8 old pods and 1 new pod", decodeListedTick, listedPods)
	}
}

func expectShares(t *testing.T, view replay.TickView, c v1beta1.ComponentType, larger, smaller int32) {
	t.Helper()
	traffic := view.Service.Status.Components[c].Traffic
	if len(traffic) != 2 {
		t.Fatalf("tick %d: %s traffic = %+v, want two revisions", view.Tick, c, traffic)
	}
	got := []int32{traffic[0].Percent, traffic[1].Percent}
	if got[0] < got[1] {
		got[0], got[1] = got[1], got[0]
	}
	if got[0] != larger || got[1] != smaller {
		t.Fatalf("tick %d: %s shares = %v, want %d/%d", view.Tick, c, got, larger, smaller)
	}
}

func expectEndpointsWait(t *testing.T, view replay.TickView, revision, counts string) {
	t.Helper()
	cond := expectEndpointsCondition(t, view, corev1.ConditionFalse)
	if !strings.Contains(cond.Message, revision) || !strings.Contains(cond.Message, "waiting for endpoints: "+counts) {
		t.Fatalf("tick %d: condition message %q does not name the %s wait with %q", view.Tick, cond.Message, revision, counts)
	}
}

func expectEndpointsCondition(t *testing.T, view replay.TickView, status corev1.ConditionStatus) *apis.Condition {
	t.Helper()
	cond := view.Service.Status.GetCondition(apis.ConditionType(v1beta1.TrafficEndpointsReady))
	if cond == nil || cond.Status != status {
		t.Fatalf("tick %d: %s = %v, want %s", view.Tick, v1beta1.TrafficEndpointsReady, cond, status)
	}
	return cond
}
