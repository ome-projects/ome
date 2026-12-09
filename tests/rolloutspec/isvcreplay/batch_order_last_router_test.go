package isvcreplay_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// The second router keeps starting while both pairing sides finish their rollout.
func TestBatchOrderKeepsCountingTheLastRouter(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	s := *scenarioNamed(t, walk).scenario
	s.Initial.Service.Components = maps.Clone(s.Initial.Service.Components)
	router := s.Initial.Service.Components["router"]
	router.Replicas = 4
	s.Initial.Service.Components["router"] = router
	s.Timeline = slices.Clone(s.Timeline)
	for i, tick := range s.Timeline {
		if tick.Tick == 11 {
			s.Timeline[i].Events = slices.DeleteFunc(slices.Clone(tick.Events), func(ev replay.TimelineEvent) bool {
				return ev.Args.Component == "router"
			})
		}
	}
	w := newBatchOrderWatch(&s)
	seen := false
	_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(view replay.TickView) {
		switch view.Tick {
		case 15:
			allowed, gate, reason, asked := batchOrderAskTheGate(view, w.kase, v1beta1.RouterComponent, 0)
			if !asked || allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "router batch 2") {
				t.Fatalf("with the second router still starting, OME must hold the third: %s", reason)
			}
		case 16:
			seen = true
			view = batchOrderStarted(view, v1beta1.RouterComponent, func(index int32) bool { return index == 2 })
		}
		found := w.observe(view)
		if view.Tick == 16 && !slices.ContainsFunc(found, func(f batchOrderFinding) bool {
			return f.class == "next-batch-early[router,router]"
		}) {
			t.Errorf("tick 16 starts router 3 while only 1 of the preceding 2 serves, got %v", found)
		}
	}})
	if err != nil || !seen {
		t.Fatalf("the four-router walk must reach tick 16: %v", err)
	}
}

func TestBatchOrderRemembersWhichRouterTookThePush(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	w := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(view replay.TickView) replay.TickView {
		if view.Tick < 5 || view.Tick > 6 {
			return view
		}
		view.Service = view.Service.DeepCopy()
		g := &view.Service.Spec.Rollout.Groups[0]
		g.Components = slices.DeleteFunc(g.Components, func(c v1beta1.ComponentType) bool { return c == v1beta1.RouterComponent })
		return batchOrderStarted(view, v1beta1.RouterComponent, func(i int32) bool { return i == 1 })
	})
	for _, tick := range []int{5, 6} {
		if !slices.ContainsFunc(w.findings, func(f batchOrderFinding) bool {
			return f.tick == tick && f.class == "next-batch-early[router,decoder]"
		}) {
			t.Errorf("tick %d drops the router from the group while its second start still owes one decoder", tick)
		}
	}
}

func TestBatchOrderWaitsForTheRouterToReportItsTarget(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	router := v1beta1.RouterComponent
	var first replay.TickView
	w := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(view replay.TickView) replay.TickView {
		switch view.Tick {
		case 1:
			first = batchOrderCopyView(view)
		case 2:
			view.Replicas = maps.Clone(view.Replicas)
			view.Replicas[router] = first.Replicas[router]
		case 5:
			return batchOrderStarted(view, router, func(i int32) bool { return i == 1 })
		}
		return view
	})
	if !slices.ContainsFunc(w.findings, func(f batchOrderFinding) bool {
		return f.tick == 5 && f.class == "next-batch-early[router,decoder]"
	}) {
		t.Fatal("the router took the push one pass after the pair and started its second batch before decode served")
	}
}

func TestBatchOrderChecksPeersWhileRouterStatusIsLate(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	router := v1beta1.RouterComponent
	var stable replay.TickView
	w := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(v replay.TickView) replay.TickView {
		if v.Tick == 1 {
			stable = batchOrderCopyView(v)
		}
		v.Pods = maps.Clone(v.Pods)
		v.Pods[router] = stable.Pods[router]
		if v.Tick < 16 {
			v.Replicas = maps.Clone(v.Replicas)
			v.Replicas[router] = stable.Replicas[router]
			return v
		}
		return batchOrderStarted(v, router, batchOrderEveryInstance)
	})
	for tick, class := range map[int]string{10: "next-batch-early[decoder,router]", 16: "next-batch-early[router,router]"} {
		if !slices.ContainsFunc(w.findings, func(f batchOrderFinding) bool { return f.tick == tick && f.class == class }) {
			t.Errorf("pass %d must still require the first router to serve, want %s", tick, class)
		}
	}
}

func TestBatchOrderChecksThePairWhileTheRouterReturns(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	s := *scenarioNamed(t, walk).scenario
	secondBatch := s.Timeline[9].Events
	s.Timeline = slices.Clone(s.Timeline[:7])
	// Start decoder 2 on pass 6 as OME creates the router replica again.
	early := &s.Timeline[5]
	early.Events = append(slices.Clone(early.Events), replay.TimelineEvent{
		ID: "ir.missing", Args: replay.EventArgs{Component: "router"},
	})
	for _, event := range secondBatch {
		if event.Args.Component == "decoder" {
			early.Events = append(early.Events, event)
		}
	}

	w := newBatchOrderWatch(&s)
	w.gate = nil
	_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(view replay.TickView) {
		if view.Tick == 5 {
			allow, gate, reason, asked := batchOrderAskTheGate(view, w.kase, v1beta1.DecoderComponent, 0)
			if !asked || allow || gate != v1beta1.RolloutHoldGateRatio {
				t.Fatalf("OME must hold decoder 2 until the first batch serves: %s", reason)
			}
		}
		if view.Tick == 6 && view.Replicas[v1beta1.RouterComponent].Status.UpdateRevision != "" {
			t.Fatal("the new router replica already reports an update revision")
		}
		w.observe(view)
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range []int{6, 7} {
		if !slices.ContainsFunc(w.findings, func(f batchOrderFinding) bool {
			return f.tick == tick && f.class == "next-batch-early[decoder,engine]"
		}) {
			t.Errorf("pass %d missed the second decoder start with 0 of 3 required prefills serving", tick)
		}
	}
	if w.countedWord() != batchOrderCaseNotStated {
		t.Error("the walk cannot claim a full batch check while the router has no revision")
	}
}
