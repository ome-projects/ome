package multicluster

import (
	"fmt"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// setComponentReadyOn marks the first ready instances of a single-Pod
// component as serving, as a kubelet would, and the remaining instances as not
// ready. The component's instances must already be materialized.
func setComponentReadyOn(member cluster, namespace, name string, component v1beta1.ComponentType, ready int32) {
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		setComponentReady(g, member, namespace, name, component, ready)
	}, eventuallyTimeout, eventuallyPoll).Should(gomega.Succeed())
}

// setComponentReady is one attempt of setComponentReadyOn. It reports failures
// through g, so a caller's own poll can retry it.
func setComponentReady(g gomega.Gomega, member cluster, namespace, name string, component v1beta1.ComponentType, ready int32) {
	ir := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Namespace: namespace, Name: name + "-" + string(component)}
	g.Expect(member.client.Get(member.ctx, key, ir)).To(gomega.Succeed())
	rows, err := util.DecodedInstanceStatuses(ir)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	var serving int32
	for i := range rows {
		condition := corev1.ConditionFalse
		rows[i].ServingPodCount = 0
		if int32(i) < ready {
			condition = corev1.ConditionTrue
			rows[i].ServingPodCount = rows[i].PodCount
			serving++
		}
		pod := &corev1.Pod{}
		g.Expect(member.client.Get(member.ctx, client.ObjectKey{Namespace: namespace, Name: fmt.Sprintf("%s-%d", ir.Name, rows[i].Index)}, pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: condition}, {Type: query.ServingConditionType, Status: condition}}
		g.Expect(member.client.Status().Update(member.ctx, pod)).To(gomega.Succeed())
	}
	ir.Status.Replicas = int32(len(rows))
	ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.AvailableReplicas = serving, serving, serving
	g.Expect(util.WriteDenseInstanceStatuses(member.ctx, member.client, ir, rows)).To(gomega.Succeed())
}

// acknowledgeComponentOn has the member apply a component minimum, as a member
// controller would, with the first ready instances serving.
func acknowledgeComponentOn(member cluster, namespace, name string, component v1beta1.ComponentType, minimum int, ready int32) {
	upsertPlannedComponentStatusOn(member, namespace, name, component, servingRows(minimum, ready))
	setComponentReadyOn(member, namespace, name, component, min(ready, int32(minimum)))
}

// acknowledgeComponent is one attempt of acknowledgeComponentOn. It reports
// failures through g, so a caller's own poll can retry it, for example after
// placement deletes the member's copy mid-attempt.
func acknowledgeComponent(g gomega.Gomega, member cluster, namespace, name string, component v1beta1.ComponentType, minimum int, ready int32) {
	upsertPlannedComponentStatus(g, member, namespace, name, component, servingRows(minimum, ready))
	setComponentReady(g, member, namespace, name, component, min(ready, int32(minimum)))
}

// servingRows builds count admitted instance rows whose first ready instances
// serve.
func servingRows(count int, ready int32) []v1beta1.OMENativeInstanceStatus {
	rows := admittedEngineInstances(count)
	for i := range rows {
		if int32(i) < ready {
			rows[i].ServingPodCount = 1
		}
	}
	return rows
}
