package replay_test

import (
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// The scheduler binds a replacement before the kubelet on that node can report it Ready.
func TestBudgetCrashPodsReportReadyAfterBinding(t *testing.T) {
	loadScenarios(t)
	for _, reading := range retryTriesGenBudget {
		t.Run(reading.scenario, func(t *testing.T) {
			var before map[types.UID]string
			observeWalk(t, reading.scenario, func(view replay.TickView) {
				bound := map[types.UID]string{}
				for _, pods := range view.Pods {
					for _, pod := range pods {
						node := pod.Spec.NodeName
						if podreadiness.IsPodReady(pod) && (node == "" || before != nil && before[pod.UID] != node) {
							t.Errorf("tick %d: pod %s reports Ready before binding to its node", view.Tick, pod.Name)
						}
						bound[pod.UID] = node
					}
				}
				before = bound
			})
		})
	}
}
