package isvcreplay_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

func TestRemovingTheRejectedPodsLeavesStoppedPodsUnready(t *testing.T) {
	tc := scenarioNamed(t, "prefill-decode-canary-rollback-while-the-stable-pods-are-lost")
	s := *tc.scenario
	s.Timeline = slices.Clone(s.Timeline)
	for i, step := range s.Timeline {
		if step.Tick == 9 {
			s.Timeline[i].Events = slices.DeleteFunc(slices.Clone(step.Events), func(e replay.TimelineEvent) bool { return e.ID == "member.readyOnTarget" })
		}
	}
	down := map[types.UID]bool{}
	seen := 0
	_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(v replay.TickView) {
		for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			for _, p := range v.Pods[c] {
				if v.Tick == 8 && !podreadiness.IsPodReady(p) {
					down[p.UID] = true
				}
				if v.Tick == 9 && down[p.UID] {
					seen++
					require.False(t, podreadiness.IsPodReady(p), "the pod's node has not reported again")
				}
			}
		}
	}})
	require.NoError(t, err)
	require.Len(t, down, 2)
	require.Equal(t, 2, seen)
}

func TestAnAnnotationUpdatePublishesTheBudgetThatHoldsIt(t *testing.T) {
	tc := scenarioNamed(t, "canary-first-step-waits-behind-the-budget-a-down-stable-instance-spends")
	s := *tc.scenario
	s.Initial.Replicas = map[string]replay.ReplicaState{
		"engine": {NodeName: "node-b", PodNodes: map[string][]string{"svc-a-engine-0-default-0": {"node-a"}}},
	}
	s.Timeline = slices.Clone(s.Timeline[:5])
	s.Timeline[1].Events = slices.Clone(s.Timeline[1].Events[:1])
	s.Timeline[1].Events[0].Args.KubeletStopped = true
	trace, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(v replay.TickView) {
		if v.Tick == 5 {
			hold := v.Replicas[v1beta1.EngineComponent].Status.RolloutHold
			require.NotNil(t, hold)
			require.Equal(t, v1beta1.RolloutHoldGateBudget, hold.Gate)
		}
	}})
	require.NoError(t, err)
	require.Regexp(t, `(?m)^tick=5 publish component=engine .* hold=Budget$`, trace)
}
