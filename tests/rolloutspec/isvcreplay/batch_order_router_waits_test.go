package isvcreplay_test

import (
	"maps"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestBatchOrderChecksBothDirectionsOfRouterWait(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	router := v1beta1.RouterComponent
	t.Run("router uses its own budget", checkRouterOwnBudget)
	t.Run("decoder waits for router", func(t *testing.T) {
		var starting []*corev1.Pod
		w := batchOrderReplay(t, walk, batchOrderWithoutTheGate, func(view replay.TickView) replay.TickView {
			if view.Tick == 4 {
				for _, pod := range view.Pods[router] {
					starting = append(starting, pod.DeepCopy())
				}
			}
			if view.Tick >= 5 && view.Tick <= 10 {
				view.Pods = maps.Clone(view.Pods)
				view.Pods[router] = starting
			}
			return view
		})
		if !slices.ContainsFunc(w.findings, func(f batchOrderFinding) bool {
			return f.tick == 10 && f.class == "next-batch-early[decoder,router]"
		}) {
			t.Fatal("tick 10 starts decoder 2 with all 3 prefills serving and router 1 still starting")
		}
	})
	t.Run("router asks for permission", func(t *testing.T) {
		w := batchOrderReplay(t, walk, func(w *batchOrderWatch) {
			w.gate = func(v replay.TickView, k batchOrderCase, c v1beta1.ComponentType, n int32) (bool, v1beta1.RolloutHoldGate, string, bool) {
				if v.Tick == 4 && c == router {
					return true, "", "", true
				}
				return batchOrderAskTheGate(v, k, c, n)
			}
		}, nil)
		if !slices.ContainsFunc(w.findings, func(f batchOrderFinding) bool {
			return f.tick == 4 && f.class == "gate-admits-an-early-batch[router,engine]"
		}) {
			t.Fatal("tick 4 admits router 2 before the first 3 prefills serve")
		}
	})
}

func checkRouterOwnBudget(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	router := v1beta1.RouterComponent
	s := *scenarioNamed(t, walk).scenario
	s.Initial.Service.Components = maps.Clone(s.Initial.Service.Components)
	component := s.Initial.Service.Components["router"]
	component.Replicas = 4
	s.Initial.Service.Components["router"] = component
	s.Timeline = s.Timeline[:5]
	w := newBatchOrderWatch(&s)
	w.gate = nil
	w.kase.sides = maps.Clone(w.kase.sides)
	side := w.kase.sides[router]
	side.budget = intstr.FromInt32(2)
	w.kase.sides[router] = side
	_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(view replay.TickView) {
		if view.Tick >= 4 {
			view = batchOrderStarted(view, router, func(i int32) bool { return i == 1 || (view.Tick == 5 && i == 2) })
		}
		found := w.observe(view)
		if view.Tick == 4 && len(found) > 0 {
			t.Errorf("the router can start 2 Instances in its first batch, got %v", found)
		}
		if view.Tick == 5 && !slices.ContainsFunc(found, func(f batchOrderFinding) bool { return f.class == "next-batch-early[router,decoder]" }) {
			t.Errorf("the third router must wait for the first decoder, got %v", found)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestBatchOrderSelectsOnlyRoutersInThePush(t *testing.T) {
	const walk = "six-two-recreate-three-and-one-and-two-routers-in-the-group-slow-decode"
	for _, keepRevision := range []bool{false, true} {
		name := "outside the group"
		if keepRevision {
			name = "stays on version one"
		}
		t.Run(name, func(t *testing.T) {
			s := *scenarioNamed(t, walk).scenario
			if keepRevision {
				s.Timeline = slices.Clone(s.Timeline)
				for i, tick := range s.Timeline {
					s.Timeline[i].Events = slices.DeleteFunc(slices.Clone(tick.Events), func(ev replay.TimelineEvent) bool {
						return ev.Args.Component == "router"
					})
				}
			} else {
				s.Initial.Service.Groups = slices.Clone(s.Initial.Service.Groups)
				s.Initial.Service.Groups[0].Components = slices.Clone(pairingSides)
			}
			w := newBatchOrderWatch(&s)
			_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(view replay.TickView) {
				w.observe(view)
				if n := len(w.placed[v1beta1.RouterComponent]); n != 0 {
					t.Fatalf("tick %d counts %d starts for a router that rolls outside this group", view.Tick, n)
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			if len(w.read) != 13 {
				t.Errorf("read %d passes of the prefill and decode rollout, want 13", len(w.read))
			}
		})
	}
}
