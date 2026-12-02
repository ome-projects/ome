package gangpack

import (
	"context"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/topology"
)

// A member can wait for a sibling that satisfies its required affinity.

// TestPreFilter_AffinityToUnplacedSibling_YieldsWithoutAssignment: a member whose required
// affinity can only be satisfied by a sibling that is neither bound nor assumed
// yields in PreFilter, without planning a domain: no assignment is written, no domain
// is recorded as failed, and the completion wake-up still fires exactly once.
// The yield does not depend on the wake-up record, and ends as soon as the
// sibling is placed.
func TestPreFilter_AffinityToUnplacedSibling_YieldsWithoutAssignment(t *testing.T) {
	ctx := context.Background()
	leader, worker := leaderMember("leader"), workerMember("worker")
	g, h, nodes := twoMemberGang(leader)
	gang := gangInfo{key: "team/pf", topologyKey: testKey}

	if _, st := g.PreFilter(ctx, newCycleState(), leader, nodes); st.Code() != framework.Unschedulable {
		t.Fatalf("lone leader PreFilter = %v, want Unschedulable (templates incomplete)", st)
	}

	g.podLister = fakeGangPodLister{pods: []*v1.Pod{leader, worker}}
	for attempt := range 2 {
		state := newCycleState()
		_, st := g.PreFilter(ctx, state, worker, nodes)
		if st.Code() != framework.Unschedulable || !strings.Contains(st.Message(), "waiting for gang sibling team/leader to be placed") {
			t.Fatalf("worker PreFilter attempt %d = %v, want Unschedulable waiting for the leader", attempt, st)
		}
		if readAssignment(state) != nil {
			t.Fatalf("attempt %d wrote a cycle assignment %+v while yielding", attempt, readAssignment(state))
		}
		if _, assigned := assignedDomain(g.assignments, "team/pf"); assigned {
			t.Fatalf("attempt %d assigned the gang while yielding", attempt)
		}
		if _, hadFailed := g.withoutFailedDomains(gang, topology.FreeByDomain{"a": 2}); hadFailed {
			t.Fatalf("attempt %d recorded a failed domain while yielding", attempt)
		}
		// One activation from the completion transition on the first attempt;
		// the yield itself never activates, so a second yield adds nothing.
		if h.activateCalls != 1 {
			t.Fatalf("activate calls after yield attempt %d = %d, want 1", attempt, h.activateCalls)
		}
	}
	if _, ok := h.activated["team/leader"]; !ok {
		t.Fatalf("activated = %v, want the held leader included", h.activated)
	}
	if _, ok := h.activated["team/worker"]; ok {
		t.Fatalf("activated = %v, want the in-flight worker left out", h.activated)
	}

	// The leader is assumed in domain a: the worker's term is now satisfiable
	// there, so it plans, adopts the leader's domain, and narrows to the free node.
	assumed := []framework.NodeInfo{nodeInfo(gpuNode("a1", "a", "4"), leader), nodeInfo(gpuNode("a2", "a", "4"))}
	state := newCycleState()
	result, st := g.PreFilter(ctx, state, worker, assumed)
	if !st.IsSuccess() {
		t.Fatalf("worker PreFilter with leader assumed = %v, want Success", st)
	}
	if assignment := readAssignment(state); assignment == nil || assignment.domain != "a" {
		t.Fatalf("assignment = %+v, want the leader's domain a", assignment)
	}
	if result == nil || !result.NodeNames.Has("a2") || result.NodeNames.Has("a1") {
		t.Fatalf("candidates = %v, want the node the leader does not occupy", result)
	}
	if h.activateCalls != 1 {
		t.Fatalf("activate calls after the worker proceeded = %d, want still 1", h.activateCalls)
	}
}

// TestPreFilter_AffinityTermNotOnUnplacedSibling_PlansDomain: only a required term that some unplaced sibling of the
// same gang satisfies causes a yield. A term the member satisfies itself may pass
// the framework's first-pod rule, and a term aimed at pods outside the gang is
// not this plugin's concern; both plan and take a domain as before.
func TestPreFilter_AffinityTermNotOnUnplacedSibling_PlansDomain(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		labels map[string]string
	}{
		{name: "self-matching term", labels: map[string]string{podGroupLabel: "pf"}},
		{name: "term outside the gang", labels: map[string]string{"app": "cache"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leader, worker := leaderMember("leader"), namedMember("worker")
			worker.Spec.Affinity = requiredAffinityTo(tc.labels)
			g, _, nodes := twoMemberGang(leader, worker)
			state := newCycleState()
			if _, st := g.PreFilter(ctx, state, worker, nodes); !st.IsSuccess() {
				t.Fatalf("worker PreFilter = %v, want Success (no sibling wait)", st)
			}
			if assignment := readAssignment(state); assignment == nil || assignment.domain != "a" {
				t.Fatalf("assignment = %+v, want domain a", assignment)
			}
		})
	}
}
