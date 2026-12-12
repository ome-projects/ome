package replay_test

import (
	"cmp"
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestIdleGangMembersCarryTheirPodGroup(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if strings.HasPrefix(tc.name, "fault-node-loss-gangs-") {
			t.Run(tc.name, func(t *testing.T) {
				checkIdleGangMembers(t, tc.scenario)
			})
		}
	}
}

func checkIdleGangMembers(t *testing.T, walk *replay.Scenario) {
	t.Helper()
	opts := replay.DefaultOptions()
	for _, step := range walk.Timeline {
		for offset, event := range step.Events {
			if event.ID != "pod.refusalStatus" && event.ID != "pod.admissionRejected" {
				continue
			}
			_, pods, err := replay.PodsBeforeEvent(context.Background(), walk, step.Tick, offset, opts)
			require.NoError(t, err)
			require.Len(t, pods, int(walk.Initial.Spec.Replicas*(1+walk.Initial.Spec.Workers)))
			for _, pod := range pods {
				index, ok := query.InstanceIdxFromLabels(pod)
				require.True(t, ok)
				require.Equal(t, query.PodGroupName(opts.OwnerName, opts.Component, index), pod.Labels[query.LabelPodGroup], pod.Name)
			}
			return
		}
	}
	t.Fatal("the walk needs a refusal while both gangs serve")
}

func TestIdleGangPodsUseTheSelectedScheduler(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if strings.HasPrefix(tc.name, "fault-node-loss-gangs-") {
			t.Run(tc.name, func(t *testing.T) {
				checkIdleGangPodPlacement(t, tc.scenario)
			})
		}
	}
}

func checkIdleGangPodPlacement(t *testing.T, walk *replay.Scenario) {
	t.Helper()
	opts := replay.DefaultOptions()
	wantScheduler := cmp.Or(walk.Initial.Runtime.SchedulerName, corev1.DefaultSchedulerName)
	opts.Observer = func(view replay.TickView) {
		for index, pods := range view.Pods {
			group := query.PodGroupName(opts.OwnerName, opts.Component, index)
			for _, pod := range pods {
				require.Equal(t, group, pod.Labels[query.LabelPodGroup], "tick %d, pod %s", view.Tick, pod.Name)
				scheduler := cmp.Or(pod.Spec.SchedulerName, corev1.DefaultSchedulerName)
				require.Equal(t, wantScheduler, scheduler, "tick %d, pod %s", view.Tick, pod.Name)
			}
		}
	}
	_, err := replay.Run(context.Background(), walk, opts)
	require.NoError(t, err)
}
