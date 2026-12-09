package kindfix

import (
	"github.com/onsi/gomega"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/tests/integration/kindutil"
	"sigs.k8s.io/ome/tests/integration/util"
)

// The readers below go through the suite's direct apiserver client, not the
// manager's cache, so a spec sees a status the moment the controller wrote it.
// Each fails g on a read error, which inside an Eventually means one more try.

// FreshISVC re-reads the InferenceService (namespace, name).
func FreshISVC(g gomega.Gomega, namespace, name string) *v1beta1.InferenceService {
	s := kindutil.Suite()
	out := &v1beta1.InferenceService{}
	g.ExpectWithOffset(1, s.Client.Get(s.Ctx, client.ObjectKey{Namespace: namespace, Name: name}, out)).To(gomega.Succeed())
	return out
}

// FreshInferenceReplica re-reads the InferenceReplica projected for one
// Component of the InferenceService isvcName.
func FreshInferenceReplica(g gomega.Gomega, namespace, isvcName string, component v1beta1.ComponentType) *v1beta1.InferenceReplica {
	s := kindutil.Suite()
	out := &v1beta1.InferenceReplica{}
	name := irprojector.InferenceReplicaName(isvcName, component)
	g.ExpectWithOffset(1, s.Client.Get(s.Ctx, client.ObjectKey{Namespace: namespace, Name: name}, out)).To(gomega.Succeed())
	return out
}

// DecodedInstanceStatuses returns the per-Instance rows of ir, whichever
// representation the stored object carries. Fails g when the stored
// representation does not decode.
func DecodedInstanceStatuses(g gomega.Gomega, ir *v1beta1.InferenceReplica) []v1beta1.OMENativeInstanceStatus {
	rows, err := util.DecodedInstanceStatuses(ir)
	g.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "decode instance statuses of InferenceReplica %s/%s", ir.Namespace, ir.Name)
	return rows
}

// MigrationEntries reads status.migrations of one Component's
// InferenceReplica: the controller's own record of every migration request
// (the audit ConfigMap and the events are history, not the authority).
func MigrationEntries(g gomega.Gomega, namespace, isvcName string, component v1beta1.ComponentType) []v1beta1.MigrationStatus {
	return FreshInferenceReplica(g, namespace, isvcName, component).Status.Migrations
}

// ExpectIRStagedAt asserts a canary step held on one Component: the
// InferenceReplica carries the step's partition on spec.pacing.partition (the
// rollout-control field, not the user's lifecycle) and reports Ready=True with
// the Staged reason for it, not an open-ended RolloutInProgress.
func ExpectIRStagedAt(g gomega.Gomega, namespace, isvcName string, component v1beta1.ComponentType, partition int32) {
	ir := FreshInferenceReplica(g, namespace, isvcName, component)
	g.ExpectWithOffset(1, ir.Spec.Pacing).NotTo(gomega.BeNil(), "a held canary step must project spec.pacing.partition")
	g.ExpectWithOffset(1, ir.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(partition)))
	ready := apimeta.FindStatusCondition(ir.Status.Conditions, inferencereplica.InferenceReplicaConditionReady)
	g.ExpectWithOffset(1, ready).NotTo(gomega.BeNil(), "the InferenceReplica must carry a Ready condition")
	g.ExpectWithOffset(1, ready.Status).To(gomega.Equal(metav1.ConditionTrue),
		"a canary held at a step is Ready, not RolloutInProgress: %s", ready.Message)
	g.ExpectWithOffset(1, ready.Reason).To(gomega.Equal(inferencereplica.ReasonStaged))
}
