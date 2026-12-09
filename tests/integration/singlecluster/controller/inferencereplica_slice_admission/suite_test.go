// Package inferencereplicasliceadmission drives the InferenceReplica
// controller's TPU slice admission check against a real Kueue: Kueue's own
// controllers, scheduler and pod webhook gate and admit the pods, a stub of
// the provider's Slice CRD stands in for the slices, and the specs act as the
// provider, reporting a slice's state and exposing its hosts.
//
// No kubelet and no kube-scheduler: Kueue admission is the removal of a pod's
// scheduling gate, so it happens whether or not a pod ever runs.
package inferencereplicasliceadmission

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceadmission"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

const (
	// checkController is the controller name OME answers admission checks
	// for; checkName is the suite's AdmissionCheck with that name.
	checkController = "ome.io/tpu-slice"
	checkName       = "tpu-slices"
	// provisionTimeout is how long after a quota reservation OME waits for
	// a slice to be ready before it hands the quota back.
	provisionTimeout = 30 * time.Second
	flavorName       = "default-flavor"
	stateActive      = "ACTIVE"
	accelerator      = "tpu7x"
	// seededRequeue is the requeue block of the seeded lifecycle settings.
	seededRequeue = `"requeue": {"operation": "5s", "gate": "3s"}`
	// Admission crosses OME, two Kueue controllers and a webhook.
	timeout  = "90s"
	interval = "200ms"
)

// sliceConfig is the tpuSliceProvisioning block the suite writes into
// inferenceservice-config: one on-demand accelerator and OME's admission
// check.
var sliceConfig = controllerconfig.TPUSliceProvisioningConfig{
	ChipResource: "example.com/tpu",
	NodeLabels: controllerconfig.TPUSliceNodeLabels{
		Accelerator: "example.com/tpu-accelerator",
		Topology:    "example.com/tpu-topology",
		Slice:       "example.com/tpu-slice",
	},
	ProvisionOnly: controllerconfig.TPUSliceLabel{Key: "example.com/tpu-provisioning", Value: "on-demand"},
	Accelerators: map[string]controllerconfig.TPUSliceAccelerator{
		accelerator: {SliceType: "tpu7x", ChipsPerHost: 4, Topologies: []string{"2x2x1", "2x2x2"}},
	},
	Slice: controllerconfig.TPUSliceObject{
		OwnerKindLabel: "example.com/slice-owner-kind",
		OwnerNameLabel: "example.com/slice-owner-name",
		Annotations:    map[string]string{},
		ReadyStates:    []string{stateActive},
	},
	// Long enough for every other spec to ready its slice; the retry spec
	// waits it out.
	AdmissionCheck: &controllerconfig.TPUSliceAdmissionCheck{ControllerName: checkController, ProvisionTimeout: provisionTimeout.String(), RetryDelay: "5s"},
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client
)

func TestInferenceReplicaSliceAdmission(t *testing.T) {
	util.RunSuite(t, "InferenceReplica TPU Slice Admission Check Integration Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	webhookDir, err := framework.KueueWebhookDir()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "resolve Kueue's webhook manifests")
	s, err := framework.NewSuite(&framework.Framework{
		OptionalCRDs:      []framework.OptionalCRDBundle{framework.Kueue, framework.GKESlice},
		ExtraWebhookPaths: []string{webhookDir},
		// Kueue's LocalQueue reconciler conflicts with itself as its workers
		// start; the gate cannot be scoped to OME's controllers.
		SkipWriteConflictCheck: true,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	ginkgo.By("creating a node of the on-demand pool")
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "on-demand-node", Labels: map[string]string{
		sliceConfig.NodeLabels.Accelerator: accelerator,
		sliceConfig.ProvisionOnly.Key:      sliceConfig.ProvisionOnly.Value,
	}}})).To(gomega.Succeed())

	// The configuration is read once, when the reconciler is set up.
	ginkgo.By("seeding inferenceservice-config with the tpuSliceProvisioning block")
	gomega.Expect(util.SeedDefaultConfigMaps(suiteCtx, k8sClient)).To(gomega.Succeed())
	block, err := json.Marshal(sliceConfig)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	configMap := &corev1.ConfigMap{}
	gomega.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
		Namespace: constants.OMENamespace,
		Name:      constants.InferenceServiceConfigMapName,
	}, configMap)).To(gomega.Succeed())
	configMap.Data[controllerconfig.TPUSliceProvisioningConfigName] = string(block)
	// The engine's passes come back every few seconds while an operation is
	// open, which would answer a check whatever woke the pass. Long
	// intervals leave only the events the controller watches to wake it.
	// Kueue admits a gang whole only in a pod group.
	gomega.Expect(configMap.Data[controllerconfig.LifecycleConfigName]).To(gomega.ContainSubstring(seededRequeue))
	configMap.Data[controllerconfig.LifecycleConfigName] = strings.Replace(
		configMap.Data[controllerconfig.LifecycleConfigName], seededRequeue, `"requeue": {"operation": "10m", "gate": "10m"}, "kueuePodGroups": true`, 1)
	gomega.Expect(k8sClient.Update(suiteCtx, configMap)).To(gomega.Succeed())

	ginkgo.By("registering the InferenceReplica reconciler, OME's admission check controllers and Kueue")
	mgrSetup := func(ctx context.Context, mgr ctrl.Manager) error {
		if err := query.RegisterOMENativePodIndex(ctx, mgr.GetFieldIndexer()); err != nil {
			return err
		}
		if err := components.SetupInferenceReplica(ctx, mgr); err != nil {
			return err
		}
		if err := (&sliceadmission.AdmissionCheckReconciler{Client: mgr.GetClient(), ControllerName: checkController}).SetupWithManager(mgr); err != nil {
			return err
		}
		if err := (&sliceadmission.NoSliceReconciler{
			Client:     mgr.GetClient(),
			APIReader:  mgr.GetAPIReader(),
			Checks:     sliceadmission.Checks{ControllerName: checkController, Reader: mgr.GetCache()},
			SliceLabel: sliceConfig.NodeLabels.Slice,
			Clock:      clock.RealClock{},
		}).SetupWithManager(mgr); err != nil {
			return err
		}
		return framework.StartKueue(ctx, mgr)
	}
	// Kueue's pod reconciler reads every pod of a workload.
	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, mgrSetup, framework.WithEveryPodCached())).To(gomega.Succeed())

	ginkgo.By("creating OME's admission check and a catch-all flavor")
	gomega.Expect(k8sClient.Create(suiteCtx, &kueue.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: checkName},
		Spec:       kueue.AdmissionCheckSpec{ControllerName: checkController},
	})).To(gomega.Succeed())
	gomega.Expect(k8sClient.Create(suiteCtx, utiltesting.MakeResourceFlavor(flavorName).Obj())).To(gomega.Succeed())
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

// applyQueue creates the namespace ns and a queue in it, funding chips chips
// through a ClusterQueue that lists OME's admission check, and waits until
// Kueue reports the ClusterQueue active.
func applyQueue(ns string, chips int64) *kueue.ClusterQueue {
	return applyQueueListing(ns, chips, checkName)
}

// applyQueueListing is applyQueue with a ClusterQueue that lists checks.
func applyQueueListing(ns string, chips int64, checks ...kueue.AdmissionCheckReference) *kueue.ClusterQueue {
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(gomega.Succeed())
	wrapper := utiltesting.MakeClusterQueue(ns + "-cq").
		ResourceGroup(*utiltesting.MakeFlavorQuotas(flavorName).
			Resource(corev1.ResourceName(sliceConfig.ChipResource), resource.NewQuantity(chips, resource.DecimalSI).String()).Obj())
	if len(checks) > 0 {
		wrapper = wrapper.AdmissionChecks(checks...)
	}
	cq := wrapper.Obj()
	gomega.Expect(k8sClient.Create(suiteCtx, cq)).To(gomega.Succeed())
	gomega.Expect(k8sClient.Create(suiteCtx, utiltesting.MakeLocalQueue(queueName, ns).ClusterQueue(cq.Name).Obj())).To(gomega.Succeed())
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(cq), cq)).To(gomega.Succeed())
		g.Expect(conditionStatus(cq.Status.Conditions, kueue.ClusterQueueActive)).To(gomega.Equal(metav1.ConditionTrue),
			"ClusterQueue %s must be active once OME marks its check Active", cq.Name)
	}, timeout, interval).Should(gomega.Succeed())
	return cq
}

// conditionStatus returns the status of the condition of type t, empty when absent.
func conditionStatus(conditions []metav1.Condition, t string) metav1.ConditionStatus {
	for _, c := range conditions {
		if c.Type == t {
			return c.Status
		}
	}
	return ""
}
