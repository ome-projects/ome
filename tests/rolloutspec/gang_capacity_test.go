package rolloutspec

import (
	"slices"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestWholeGangsCountReadyMembersAtEachIndex(t *testing.T) {
	var pods []*corev1.Pod
	for i, index := range []string{"0", "0", "1", "1"} {
		runner := workloadtypes.RunnerLeader
		if i%2 == 1 {
			runner = workloadtypes.RunnerWorker
		}
		pod := gangBudgetPod("pod-"+strconv.Itoa(i), index, "version", runner, "0")
		pods = append(pods, pod)
	}
	if got := CheckWholeGangs(1, pods, 2, 2, 1, true, query.RoutedRunner); len(got) != 0 {
		t.Fatalf("two complete gangs gave %v", got)
	}
	pods[1].Labels[query.LabelInstanceIdx] = "2"
	pods[3].Labels[query.LabelInstanceIdx] = "3"
	want := []string{"tick 2: 4 live gang indexes exceed the maximum of 2", "tick 2: 0 complete gangs serve, below the minimum of 1"}
	if got := CheckWholeGangs(2, pods, 2, 2, 1, false, query.RoutedRunner); !slices.Equal(got, want[:1]) {
		t.Errorf("before the gangs first serve, got %v, want %v", got, want[:1])
	}
	if got := CheckWholeGangs(2, pods, 2, 2, 1, true, query.RoutedRunner); !slices.Equal(got, want) {
		t.Errorf("the same four pods at four indexes gave %v, want %v", got, want)
	}
}

func TestWholeGangNeedsEveryWorkerOnTheLeadersRevision(t *testing.T) {
	for _, tc := range []struct {
		name, revision, ordinal string
		complete                bool
	}{
		{"complete gang", "v1", "1", true},
		{"one worker on a different revision", "v2", "1", false},
		{"two workers at the same ordinal", "v1", "0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pods := []*corev1.Pod{
				gangBudgetPod("leader", "0", "v1", workloadtypes.RunnerLeader, "0"),
				gangBudgetPod("worker-a", "0", "v1", workloadtypes.RunnerWorker, "0"),
				gangBudgetPod("worker-b", "0", tc.revision, workloadtypes.RunnerWorker, tc.ordinal),
			}
			var want []string
			if !tc.complete {
				want = []string{"tick 1: 0 complete gangs serve, below the minimum of 1"}
			}
			if got := CheckWholeGangs(1, pods, 3, 1, 1, true, query.RoutedRunner); !slices.Equal(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	}
}

func gangBudgetPod(name, index, revision, runner, ordinal string) *corev1.Pod {
	return listTestPod(name, revision, func(p *corev1.Pod) {
		p.Labels[query.LabelInstanceIdx] = index
		p.Labels[query.LabelRunner] = runner
		p.Labels[query.LabelPodOrdinal] = ordinal
		p.Status.Conditions[1].Type = query.ServingConditionType
	})
}
