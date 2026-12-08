// Package inferencereplicakueue drives the InferenceReplica controller against
// a real Kueue with Kueue pod groups turned on: the replica's multi-pod
// Instances are admitted, preempted and released by Kueue's own controllers,
// scheduler and pod webhook, running in the same manager.
//
// Separate from the other replica suites because this one needs Kueue's
// admission stack, and with it a webhook server and Kueue's module-vendored pod
// webhook manifests.
//
// No kubelet and no kube-scheduler. Kueue admission is scheduling-gate
// removal, and Kueue preemption is a quota decision, so both happen whether or
// not a pod ever runs. A pod therefore never reaches a terminal phase here, and
// only the controller's own release step takes Kueue's finalizer off a deleted
// pod.
package inferencereplicakueue

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

const (
	flavorName = "default-flavor"
	// acceleratorResource is deliberately not a real vendor's name: nothing
	// here schedules onto a node.
	acceleratorResource = "example.com/accelerator"
	// The two Kueue priority classes the preemption spec uses.
	lowPriority  = "low-priority"
	highPriority = "high-priority"

	// Admission crosses two controllers and a webhook, so it is given more
	// room than a status write.
	timeout  = "90s"
	interval = "200ms"
)

func TestInferenceReplicaKueue(t *testing.T) {
	util.RunSuite(t, "InferenceReplica Kueue Pod Group Integration Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	// Kueue's pod webhook gates a queue-labeled pod on create. Without its
	// manifests installed, pods are never managed and every admission
	// assertion would time out with nothing to explain it.
	webhookDir, err := framework.KueueWebhookDir()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "resolve Kueue's webhook manifests")

	s, err := framework.NewSuite(&framework.Framework{
		OptionalCRDs:      []framework.OptionalCRDBundle{framework.Kueue},
		ExtraWebhookPaths: []string{webhookDir},
		// Kueue's LocalQueue reconciler read-modify-writes its status through
		// a cached client and conflicts with itself as its workers start. The
		// gate cannot be scoped to OME's controllers, so a suite that runs
		// Kueue's controllers turns it off.
		SkipWriteConflictCheck: true,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	ginkgo.By("seeding inferenceservice-config with Kueue pod groups on")
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: constants.OMENamespace},
	})).To(gomega.Succeed())
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      constants.InferenceServiceConfigMapName,
			Namespace: constants.OMENamespace,
		},
		Data: map[string]string{
			controllerconfig.LifecycleConfigName:       `{"scaleUpPodBatchSize":100,"scaleDownPodBatchSize":100,"requeue":{"operation":"5s","gate":"3s"},"kueuePodGroups":true}`,
			controllerconfig.OMENativeStatusConfigName: util.OMENativeStatusConfigJSON(),
		},
	})).To(gomega.Succeed())

	ginkgo.By("registering the InferenceReplica reconciler and Kueue")
	mgrSetup := func(ctx context.Context, mgr ctrl.Manager) error {
		// The workload pipeline lists pods through this cache field index
		// (mirrors the production manager wiring).
		if err := query.RegisterOMENativePodIndex(ctx, mgr.GetFieldIndexer()); err != nil {
			return err
		}
		if err := components.SetupInferenceReplica(ctx, mgr); err != nil {
			return err
		}
		return framework.StartKueue(ctx, mgr)
	}
	// Kueue's pod reconciler runs in this manager and reads every pod of a
	// group, so the pod cache must hold every pod.
	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, mgrSetup, framework.WithEveryPodCached())).To(gomega.Succeed())

	// A flavor with no node labels is a catch-all: no node is needed, since
	// admission never looks at one.
	gomega.Expect(k8sClient.Create(suiteCtx, utiltesting.MakeResourceFlavor(flavorName).Obj())).To(gomega.Succeed())
	for name, value := range map[string]int32{lowPriority: 100, highPriority: 1000} {
		gomega.Expect(k8sClient.Create(suiteCtx, utiltesting.MakeWorkloadPriorityClass(name).PriorityValue(value).Obj())).To(gomega.Succeed())
	}
})

var _ = ginkgo.AfterSuite(func() {
	if suiteCancel != nil {
		suiteCancel()
	}
	if suiteFwk != nil {
		_ = suiteFwk.StopManager(context.Background())
		_ = suiteFwk.Teardown()
	}
})

// isActive reports whether a ClusterQueue says it can admit.
func isActive(cq *kueue.ClusterQueue) bool {
	for _, c := range cq.Status.Conditions {
		if c.Type == kueue.ClusterQueueActive && c.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}
