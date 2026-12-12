package scheduler_failover_kind

import (
	"os/exec"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/kindfix"
	"sigs.k8s.io/ome/tests/integration/util"
)

// controlPlaneRoleLabel marks the control-plane node of a kubeadm cluster; the
// scheduler's replicas must live on workers instead.
const controlPlaneRoleLabel = "node-role.kubernetes.io/control-plane"

// =========================================================================
// Scheduler pods and their Lease
// =========================================================================

// schedulerPods lists the scheduler's pods through its Deployment's selector,
// so the chart's labels are read rather than repeated here.
func schedulerPods(g gomega.Gomega) []corev1.Pod {
	dep := &appsv1.Deployment{}
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, scheduler.DeploymentKey(), dep)).To(gomega.Succeed(), "get the scheduler Deployment")
	selector, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	g.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	pods := &corev1.PodList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, pods,
		client.InNamespace(dep.Namespace), client.MatchingLabelsSelector{Selector: selector},
	)).To(gomega.Succeed())
	return pods.Items
}

// leaseHolder is the identity written on the scheduler's leader-election
// Lease; empty until a replica has won it.
func leaseHolder(g gomega.Gomega) string {
	lease := &coordinationv1.Lease{}
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, scheduler.LeaderLease(), lease)).To(gomega.Succeed(), "get the scheduler Lease")
	if lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}

// holderPod maps a Lease holder identity to the pod that wrote it. The
// scheduler signs the Lease with its hostname, which is the pod name, followed
// by an underscore and a per-process id.
func holderPod(holder string, pods []corev1.Pod) *corev1.Pod {
	for i := range pods {
		if strings.HasPrefix(holder, pods[i].Name+"_") {
			return &pods[i]
		}
	}
	return nil
}

// isControlPlaneNode reports whether the named node carries the control-plane
// role label.
func isControlPlaneNode(g gomega.Gomega, name string) bool {
	node := &corev1.Node{}
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, node)).To(gomega.Succeed())
	_, cp := node.Labels[controlPlaneRoleLabel]
	return cp
}

// =========================================================================
// KIND node pause helpers (docker-level kubelet freeze)
// =========================================================================

// pauseKindNode freezes the docker container behind a KIND node (named like
// the Node), so its kubelet and everything on it stop and the node turns
// NotReady; the DeferCleanup resumes it even when the spec body fails.
func pauseKindNode(node string) {
	out, err := exec.Command("docker", "pause", node).CombinedOutput()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "docker pause %s: %s", node, string(out))
	ginkgo.DeferCleanup(func() { resumeKindNode(node) })
}

// resumeKindNode unpauses the node's container (idempotent) and blocks until
// the node reports Ready=True with the unreachable taint cleared, so the
// cluster is healthy again before the suite tears down.
func resumeKindNode(node string) {
	out, err := exec.Command("docker", "inspect", "-f", "{{.State.Paused}}", node).CombinedOutput()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "docker inspect %s: %s", node, string(out))
	if strings.TrimSpace(string(out)) == "true" {
		unpauseOut, unpauseErr := exec.Command("docker", "unpause", node).CombinedOutput()
		gomega.Expect(unpauseErr).NotTo(gomega.HaveOccurred(), "docker unpause %s: %s", node, string(unpauseOut))
	}
	gomega.Eventually(func(g gomega.Gomega) {
		n := &corev1.Node{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: node}, n)).To(gomega.Succeed())
		g.Expect(nodeIsReady(n)).To(gomega.BeTrue(), "node %s must report Ready=True after unpause", node)
		for _, taint := range n.Spec.Taints {
			g.Expect(taint.Key).NotTo(gomega.Equal(corev1.TaintNodeUnreachable),
				"unreachable taint on %s must clear after unpause", node)
		}
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(gomega.Succeed())
}

func nodeIsReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// =========================================================================
// Gang fixture: a ClusterBaseModel, a ClusterServingRuntime naming the suite's
// scheduler, and an OMENative InferenceService whose engine is one leader pod
// plus gangWorkerSize worker pods.
// =========================================================================

// newGangFixture builds the three objects without creating them. The runtime
// names the scheduler the suite installed, and the controller stamps it on
// every pod of the gang.
func newGangFixture(namespace, name string) *kindfix.Fixture {
	cbm := kindfix.StandardClusterBaseModel(name+"-cbm", kindfix.StandardModelStorageURI)
	csr := kindfix.StandardClusterServingRuntime(name + "-csr")
	container := corev1.Container{Name: constants.MainContainerName, Image: "fake-serving:v1", Ports: kindfix.FakeServingPorts()}
	size := gangWorkerSize
	engine := &v1beta1.EngineSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		},
		PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{container}},
		Leader: &v1beta1.LeaderSpec{
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{container}},
		},
		Worker: &v1beta1.WorkerSpec{
			Size:    &size,
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{container}},
		},
	}
	isvc := v1beta1testing.MakeInferenceService(name, namespace).
		Model(cbm.Name).
		Runtime(csr.Name).
		DeploymentMode(constants.OMENative).
		Engine(engine).
		Obj()
	return &kindfix.Fixture{CBM: cbm, CSR: csr, ISVC: isvc}
}

// gangPods lists the pods the controller runs for one InferenceService that
// are not on their way out.
func gangPods(g gomega.Gomega, namespace, isvcName string) []corev1.Pod {
	pods := &corev1.PodList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, pods,
		client.InNamespace(namespace),
		client.MatchingLabels{
			util.LabelManagedByKey:                util.ManagedByOMENativeValue,
			constants.InferenceServicePodLabelKey: isvcName,
		},
	)).To(gomega.Succeed())
	var live []corev1.Pod
	for i := range pods.Items {
		if pods.Items[i].DeletionTimestamp == nil {
			live = append(live, pods.Items[i])
		}
	}
	return live
}

// engineInstances returns the controller's per-Instance verdict for the
// engine Component, read from its InferenceReplica.
func engineInstances(g gomega.Gomega, namespace, isvcName string) []v1beta1.OMENativeInstanceStatus {
	ir := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: namespace, Name: irprojector.InferenceReplicaName(isvcName, v1beta1.EngineComponent)}
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, key, ir)).To(gomega.Succeed())
	rows, err := util.DecodedInstanceStatuses(ir)
	g.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "decode instance statuses of InferenceReplica %s/%s", ir.Namespace, ir.Name)
	return rows
}
