package isvcreplay_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestBatchOrderKeepsRoutersWithInPlacePrefill(t *testing.T) {
	for _, tc := range []struct {
		name               string
		workers            int32
		keepRatio, batched bool
	}{
		{"leader and worker", 1, false, true},
		{"single pod with the ratio rule", 0, true, true},
		{"single pod without the ratio rule", 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkRouterWithInPlacePrefill(t, tc.workers, tc.keepRatio, tc.batched)
		})
	}
}

func checkRouterWithInPlacePrefill(t *testing.T, workers int32, keepRatio, batched bool) {
	t.Helper()
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	s := *scenarioNamed(t, walk).scenario
	s.Initial.Service.Components = maps.Clone(s.Initial.Service.Components)
	prefill := s.Initial.Service.Components["engine"]
	budget := intstr.FromInt32(3)
	prefill.UpdateStrategy = &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyInPlaceIfPossible, RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &budget}}
	prefill.Workers = workers
	s.Initial.Service.Components["engine"] = prefill
	s.Timeline = s.Timeline[:5]
	w := newBatchOrderWatch(&s)
	w.kase.rules.PrefillDecode.KeepRatio = keepRatio
	w.gate = nil
	router := v1beta1.RouterComponent
	_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(v replay.TickView) {
		if v.Tick == 4 {
			allow, gate, reason, asked := batchOrderAskTheGate(v, w.kase, router, 0)
			held := !allow && gate == v1beta1.RolloutHoldGateRatio && strings.Contains(reason, "batch")
			if !asked || held != batched {
				t.Fatalf("the router's next start reached the batch gate: got %t, want %t (%s)", held, batched, reason)
			}
		}
		if v.Tick == 5 {
			v = batchOrderStarted(v, router, func(i int32) bool { return i == 1 })
		}
		found := w.observe(v)
		if v.Tick == 5 && slices.ContainsFunc(found, func(f batchOrderFinding) bool { return f.class == "next-batch-early[router,decoder]" }) != batched {
			t.Errorf("router 2 starts before decoder 1 serves, batch wait is %t, got %v", batched, found)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
}
