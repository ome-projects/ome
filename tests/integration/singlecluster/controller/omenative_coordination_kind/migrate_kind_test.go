package omenative_coordination_kind

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

const (
	migrationAnnoPrefix = "ome.io/migration-request-v1-"
	migrationSchemaV1   = "v1"
	auditCMSuffix       = "-ome-migration-audit"
	auditLedgerDataKey  = "history.json"
)

// auditEntryShape matches the per-row schema persisted in the audit
// ConfigMap. Declared locally for test independence from internal types.
type auditEntryShape struct {
	RequestUUID    string `json:"requestUUID"`
	Component      string `json:"component"`
	SourceInstance int32  `json:"sourceInstance"`
	SurgeInstance  int32  `json:"surgeInstance,omitempty"`
	Phase          string `json:"phase"`
	Reason         string `json:"reason,omitempty"`
	FromNode       string `json:"fromNode,omitempty"`
	StartedAt      string `json:"startedAt"`
	CompletedAt    string `json:"completedAt,omitempty"`
	Outcome        string `json:"outcome,omitempty"`
}

type auditLedgerShape struct {
	Entries []auditEntryShape `json:"entries"`
}

// loadLedger reads the audit ConfigMap. Returns an empty ledger if the
// CM doesn't exist yet (first reconcile after annotation).
func loadLedger(g Gomega, ns, isvcName string) auditLedgerShape {
	cm := &corev1.ConfigMap{}
	err := k8sClient.Get(suiteCtx, client.ObjectKey{
		Namespace: ns, Name: isvcName + auditCMSuffix,
	}, cm)
	if client.IgnoreNotFound(err) != nil {
		g.Expect(err).NotTo(HaveOccurred())
	}
	if err != nil {
		return auditLedgerShape{}
	}
	raw, ok := cm.Data[auditLedgerDataKey]
	if !ok || raw == "" {
		return auditLedgerShape{}
	}
	var l auditLedgerShape
	g.Expect(json.Unmarshal([]byte(raw), &l)).To(Succeed())
	return l
}

func writeMigrationRequest(g Gomega, isvcKey client.ObjectKey, reqUUID, fromNode string, instance int32) {
	writeMigrationRequestWithComponent(g, isvcKey, reqUUID, fromNode, instance, "engine")
}

func writeMigrationRequestWithComponent(g Gomega, isvcKey client.ObjectKey, reqUUID, fromNode string, instance int32, component string) {
	payload, err := json.Marshal(map[string]any{
		"schemaVersion": migrationSchemaV1,
		"component":     component,
		"instance":      instance,
		"from_node":     fromNode,
		"reason":        "integration-test",
	})
	g.ExpectWithOffset(1, err).NotTo(HaveOccurred())

	Eventually(func(gg Gomega) {
		fresh := &v1beta1.InferenceService{}
		gg.Expect(k8sClient.Get(suiteCtx, isvcKey, fresh)).To(Succeed())
		if fresh.Annotations == nil {
			fresh.Annotations = map[string]string{}
		}
		fresh.Annotations[migrationAnnoPrefix+reqUUID] = string(payload)
		gg.Expect(k8sClient.Update(suiteCtx, fresh)).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// OMENative Migration specs on a KIND cluster. The
// migration state machine orchestrates from an ISVC annotation
// (a transient mailbox: consumed into an IR status.migrations entry at
// accept) through surge allocation, source drain, and surge promotion.
// The status entry is the authoritative record — born Accepted, it
// walks Accepted -> SurgePending -> SurgeReady -> Draining ->
// Completed | Failed and persists as visible history after the
// terminal phase; the audit ConfigMap mirrors it for history only.
//
// The suite cluster runs 1 control-plane + 2 workers, so the
// off-source surge pod CAN schedule onto another worker — that is why
// these migration specs pass at all (a single-node cluster left the
// surge pod Pending forever). They pin the state-machine contracts
// (status-entry lifecycle, surge index allocation, annotation
// lifecycle, event emission, MigrationMode, schema validation) plus
// the node move itself; the deadline-expiry spec inverts the topology
// by cordoning every off-source worker to prove a blocked surge
// cannot wedge the source.
var _ = ginkgo.Describe("OMENative Migration (KIND)", ginkgo.Ordered, func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "omenative-mig-")
		Expect(err).NotTo(HaveOccurred())
	})

	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	// Happy-path migration: annotation triggers a full migration, surge
	// takes over (gets a new sparse index), audit ledger records
	// Completed, annotation is cleared, MigrationCompleted event fires.
	ginkgo.It("annotation triggers migration: surge takes over (new index), source disappears", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("mig-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for the source pod to be Ready and scheduled")
		var sourceNode string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "mig-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "mig-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].RunningRevision).NotTo(BeEmpty())

			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "mig-isvc-engine-0-default-0",
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty(),
				"source pod must be scheduled before requesting migration")
			sourceNode = pod.Spec.NodeName
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By(fmt.Sprintf("writing migration request with from_node=%s", sourceNode))
		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("expecting the request to be consumed into a status.migrations entry")
		// Consume-on-accept: the entry is born on the IR and the mailbox
		// annotation is deleted in the same accept pass. Phase is not
		// asserted here — the migration may already have advanced past
		// Accepted by the time this observes it.
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, "mig-isvc", v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "accept must create the status.migrations entry")
			g.Expect(entry.Trigger).To(Equal(v1beta1.MigrationTriggerManual))
			g.Expect(entry.SourceInstance).To(Equal(int32(0)))
			g.Expect(entry.FromNode).To(Equal(sourceNode))
			fresh := freshISVC(g, ns.Name, "mig-isvc")
			_, present := fresh.Annotations[migrationAnnoPrefix+reqUUID]
			g.Expect(present).To(BeFalse(),
				"the mailbox annotation must be consumed at accept")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the source InstanceStatus to disappear and surge to take over")
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "mig-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "mig-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1),
				"after migration, exactly one InstanceStatus survives (the surge)")
			s := insts[0]
			g.Expect(s.Index).NotTo(Equal(int32(0)),
				"surge index must be != source (0); got %d", s.Index)
			g.Expect(s.Phase).To(Equal(v1beta1.OMENativeInstanceReady),
				"surge must promote to Ready after source drain")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the surge pod to land on a DIFFERENT node than the source")
		// This is the actual point of migration: move the Instance off
		// its source node. The controller stamps NodeAffinity excluding
		// sourceNode, so on the 2-node suite cluster the surge must
		// schedule onto the other node. (On a single-node cluster the surge
		// would stay Pending forever, so the node move is only assertable
		// with a second worker.)
		var surgeIdx int32
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "mig-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "mig-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			surgeIdx = insts[0].Index
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name,
				Name:      fmt.Sprintf("mig-isvc-engine-%d-default-0", surgeIdx),
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty(), "surge pod must be scheduled")
			g.Expect(pod.Spec.NodeName).NotTo(Equal(sourceNode),
				"migration must move the Instance OFF source node %s; surge landed on %s",
				sourceNode, pod.Spec.NodeName)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the audit ledger to record a Completed entry for this UUID")
		Eventually(func(g Gomega) {
			ledger := loadLedger(g, ns.Name, "mig-isvc")
			matched := false
			for _, e := range ledger.Entries {
				if e.RequestUUID == reqUUID && e.Phase == "Completed" {
					matched = true
					g.Expect(e.FromNode).To(Equal(sourceNode))
					break
				}
			}
			g.Expect(matched).To(BeTrue(),
				"expected a Completed audit row for uuid=%s; got %+v", reqUUID, ledger.Entries)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the status entry to reach Completed with the promoted surge index")
		// The terminal entry persists as visible history after
		// completion (trimmed only once it ages out of the capacity rate
		// window — trim timing is not asserted here).
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, "mig-isvc", v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "the Completed entry must persist as history")
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted))
			g.Expect(entry.CompletedAt).NotTo(BeNil(), "Completed entry must carry CompletedAt")
			g.Expect(entry.SurgeInstance).NotTo(BeNil(), "Completed entry must record the surge index")
			g.Expect(*entry.SurgeInstance).To(Equal(surgeIdx),
				"entry.SurgeInstance must match the promoted instance index")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the migration-request annotation to be cleared on completion")
		Eventually(func(g Gomega) {
			fresh := freshISVC(g, ns.Name, "mig-isvc")
			_, present := fresh.Annotations[migrationAnnoPrefix+reqUUID]
			g.Expect(present).To(BeFalse(),
				"annotation must be cleared after Completed so re-delivery dedups")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting both MigrationRequestAccepted + MigrationCompleted events")
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			gotAccept, gotComplete := false, false
			for _, e := range events.Items {
				if e.InvolvedObject.Name != "mig-isvc" {
					continue
				}
				switch e.Reason {
				case "MigrationRequestAccepted":
					gotAccept = true
				case "MigrationCompleted":
					gotComplete = true
				}
			}
			g.Expect(gotAccept).To(BeTrue(), "expected MigrationRequestAccepted event")
			g.Expect(gotComplete).To(BeTrue(), "expected MigrationCompleted event")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// A request names a node the Instance has already left: a roll, a
	// repair or a node loss rebuilt the Instance elsewhere between the
	// request and its dispatch. What the request asked for has happened,
	// so the move closes Completed as it stands: the record and the
	// history row keep the requested node and name the node the Instance
	// runs on, one Normal MigrationCompleted event says so, no surge
	// index is allocated, no replacement is built, and the Instance's
	// row and pod are left as they are.
	ginkgo.It("a from_node the Instance has left closes the request Completed with nothing to move", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("mismatch-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for the source pod Ready")
		var sourceNode string
		var sourceUID types.UID
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "mismatch-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "mismatch-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "mismatch-isvc-engine-0-default-0",
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			sourceNode = pod.Spec.NodeName
			sourceUID = pod.UID
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("sending a migration request naming a node the Instance is not on")
		staleNode := "not-" + sourceNode
		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, staleNode, 0)

		ginkgo.By("expecting the record to close Completed naming both nodes, with nothing allocated")
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, "mismatch-isvc", v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "accept must create the status.migrations entry")
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted),
				"a move the cluster already made is complete; got phase=%s message=%q", entry.Phase, entry.Message)
			g.Expect(entry.CompletedAt).NotTo(BeNil())
			g.Expect(entry.SurgeInstance).To(BeNil(), "no surge index is allocated for a move already made")
			g.Expect(entry.AllocatedAt).To(BeNil(), "nothing starts executing for a move already made")
			g.Expect(entry.FromNode).To(Equal(staleNode), "the record keeps the node the request named")
			g.Expect(entry.Message).To(ContainSubstring(staleNode), "the outcome names the node the request asked for")
			g.Expect(entry.Message).To(ContainSubstring(sourceNode), "the outcome names the node the Instance runs on")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the Instance and its pod left as they are: no replacement, no operation")
		Consistently(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, "mismatch-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1), "no row is allocated for a move already made")
			g.Expect(insts[0].Index).To(Equal(int32(0)))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].Operation).To(BeNil(), "the move never claims the source row")
			pods := livePodsOfComponent(g, ns.Name, "mismatch-isvc", v1beta1.EngineComponent)
			g.Expect(pods).To(HaveLen(1), "no replacement pod is built for a move already made")
			g.Expect(pods[0].UID).To(Equal(sourceUID), "the Instance keeps the pod it ran on")
			g.Expect(pods[0].Spec.NodeName).To(Equal(sourceNode))
		}, "3s", kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the history row to close Completed naming both nodes")
		Eventually(func(g Gomega) {
			ledger := loadLedger(g, ns.Name, "mismatch-isvc")
			matched := false
			for _, e := range ledger.Entries {
				if e.RequestUUID != reqUUID {
					continue
				}
				matched = true
				g.Expect(e.Phase).To(Equal("Completed"), "the history row closes with the record; got %+v", e)
				g.Expect(e.FromNode).To(Equal(staleNode), "the history row keeps the node the request named")
				g.Expect(e.Outcome).To(ContainSubstring(staleNode), "the outcome names the node the request asked for")
				g.Expect(e.Outcome).To(ContainSubstring(sourceNode), "the outcome names the node the Instance runs on")
				g.Expect(e.CompletedAt).NotTo(BeEmpty())
				break
			}
			g.Expect(matched).To(BeTrue(),
				"expected an audit row for uuid=%s; got %+v", reqUUID, ledger.Entries)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the request's annotation to be consumed")
		Eventually(func(g Gomega) {
			fresh := freshISVC(g, ns.Name, "mismatch-isvc")
			_, present := fresh.Annotations[migrationAnnoPrefix+reqUUID]
			g.Expect(present).To(BeFalse(), "annotation must be cleared once the request is consumed")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting one Normal MigrationCompleted event naming both nodes, and no node correction")
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			completed := 0
			for _, e := range events.Items {
				if e.InvolvedObject.Name != "mismatch-isvc" || !strings.Contains(e.Message, reqUUID) {
					continue
				}
				g.Expect(e.Reason).NotTo(Equal("MigrationFromNodeMismatch"),
					"no node is corrected on a move already made; got %q", e.Message)
				if e.Reason != "MigrationCompleted" {
					continue
				}
				completed++
				g.Expect(e.Type).To(Equal(corev1.EventTypeNormal), "a move already made is not a warning")
				g.Expect(e.Message).To(ContainSubstring(staleNode), "the event names the node the request asked for")
				g.Expect(e.Message).To(ContainSubstring(sourceNode), "the event names the node the Instance runs on")
			}
			g.Expect(completed).To(Equal(1), "one MigrationCompleted event answers the request")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// NodeAffinity conflict: source PodSpec hard-pins
	// kubernetes.io/hostname to the SAME node the request asks to move
	// off. Overlay's NotIn[FromNode] would render the surge permanently
	// unschedulable. Migrate must reject up-front WITHOUT stamping
	// source Phase=Migrating.
	ginkgo.It("NodeAffinity conflict is rejected without wedging source in Phase=Migrating", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("affinity-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for the source pod Ready and discovering its node")
		var sourceNode string
		var sourceRevision string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "affinity-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "affinity-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].RunningRevision).NotTo(BeEmpty())
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "affinity-isvc-engine-0-default-0",
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			sourceNode = pod.Spec.NodeName
			sourceRevision = insts[0].RunningRevision
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("editing the ISVC to add an Affinity pinning to the discovered node")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, "affinity-isvc")
			cur.Spec.Engine.PodSpec.Affinity = &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key:      "kubernetes.io/hostname",
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{sourceNode},
							}},
						}},
					},
				},
			}
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Wait for the affinity edit to produce a new Ready running revision.
		// Merely waiting for Ready can observe the old revision before reconciliation.
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "affinity-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "affinity-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(insts[0].RunningRevision).NotTo(Equal(sourceRevision))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("sending a migration request whose FromNode matches the pinned host")
		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("expecting a Failed audit row referencing the hostname pin")
		Eventually(func(g Gomega) {
			ledger := loadLedger(g, ns.Name, "affinity-isvc")
			matched := false
			for _, e := range ledger.Entries {
				if e.RequestUUID == reqUUID && e.Phase == "Failed" {
					matched = true
					g.Expect(e.Outcome).To(ContainSubstring("hostname"),
						"Failed Outcome should mention the hostname pin")
					break
				}
			}
			g.Expect(matched).To(BeTrue(),
				"expected a Failed audit row for uuid=%s; got %+v", reqUUID, ledger.Entries)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the status entry to be terminal Failed naming the hostname pin")
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, "affinity-isvc", v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "the accepted entry must persist as a Failed record")
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseFailed))
			g.Expect(entry.CompletedAt).NotTo(BeNil())
			g.Expect(entry.Message).To(ContainSubstring("hostname"),
				"the terminal message must name the hostname pin")
			g.Expect(entry.SurgeInstance).To(BeNil(),
				"an affinity-conflict rejection must never allocate a surge index")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("asserting source stays Phase=Ready with no in-flight Operation")
		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, "affinity-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "affinity-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1),
				"rejection must not stamp a surge InstanceStatus")
			src := insts[0]
			g.Expect(src.Index).To(Equal(int32(0)))
			g.Expect(src.Phase).To(Equal(v1beta1.OMENativeInstanceReady),
				"source must remain Phase=Ready (got %q)", src.Phase)
			g.Expect(src.Operation).To(BeNil(),
				"source must have no in-flight Operation (got %+v)", src.Operation)
		}, "3s", kindPollInterval).Should(Succeed())

		ginkgo.By("expecting a MigrationNodeAffinityConflict warning event")
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			matched := false
			for _, e := range events.Items {
				if e.Reason == "MigrationNodeAffinityConflict" && e.InvolvedObject.Name == "affinity-isvc" {
					matched = true
					break
				}
			}
			g.Expect(matched).To(BeTrue(),
				"expected MigrationNodeAffinityConflict warning event")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// Re-delivery of the same UUID after Completed must dedup via the
	// audit ledger. The requester might retry if its first observation
	// of the annotation-clear didn't land; the controller must NOT
	// re-run the migration.
	ginkgo.It("re-delivery of a Completed UUID dedups via the ledger (no second migration)", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("dedup-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		var sourceNode string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "dedup-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "dedup-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "dedup-isvc-engine-0-default-0",
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			sourceNode = pod.Spec.NodeName
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("waiting for the first migration to complete")
		var surgeIdx int32
		Eventually(func(g Gomega) {
			_ = freshISVC(g, ns.Name, "dedup-isvc")
			insts := instanceStatuses(g, ns.Name, "dedup-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			surgeIdx = insts[0].Index
			g.Expect(surgeIdx).NotTo(Equal(int32(0)))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("re-delivering the SAME UUID via annotation")
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("expecting the re-delivered annotation to be consumed against the existing entry")
		// Dedup is keyed on the persisted status entry: a re-delivered
		// known UUID only deletes the annotation.
		Eventually(func(g Gomega) {
			fresh := freshISVC(g, ns.Name, "dedup-isvc")
			_, present := fresh.Annotations[migrationAnnoPrefix+reqUUID]
			g.Expect(present).To(BeFalse(),
				"re-delivered annotation must be consumed without re-running the migration")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("asserting no second surge appears (dedup via the terminal status entry)")
		Consistently(func(g Gomega) {
			c := freshISVC(g, ns.Name, "dedup-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "dedup-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1),
				"re-delivered Completed UUID must NOT trigger a second migration; got %d InstanceStatuses",
				len(insts))
			g.Expect(insts[0].Index).To(Equal(surgeIdx),
				"surviving instance index must match the first migration's surge index")

			// Exactly one entry for the UUID, still terminal Completed.
			entries := migrationEntries(g, ns.Name, "dedup-isvc", v1beta1.EngineComponent)
			count := 0
			for i := range entries {
				if entries[i].RequestUUID == reqUUID {
					count++
					g.Expect(entries[i].Phase).To(Equal(v1beta1.MigrationPhaseCompleted),
						"the entry must stay terminal on re-delivery")
				}
			}
			g.Expect(count).To(Equal(1),
				"re-delivery must not duplicate the status entry; got %d for uuid=%s", count, reqUUID)
		}, "3s", kindPollInterval).Should(Succeed())
	})

	// Two distinct migrations on the same ISVC, in sequence. Audit
	// ledger keeps both UUIDs straight; the second can pick a fresh
	// surge index after the first lands.
	ginkgo.It("two sequential migrations on the same ISVC each complete", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("seq-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		runMigration := func(label string) (firstIdx, completedAt int32) {
			ginkgo.By(fmt.Sprintf("[%s] waiting for the current instance Ready", label))
			var srcIdx int32
			var node string
			Eventually(func(g Gomega) {
				c := freshISVC(g, ns.Name, "seq-isvc")
				cs := c.Status.Components[v1beta1.EngineComponent]
				g.Expect(cs.Lifecycle).NotTo(BeNil())
				insts := instanceStatuses(g, ns.Name, "seq-isvc", v1beta1.EngineComponent)
				g.Expect(insts).To(HaveLen(1))
				g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
				srcIdx = insts[0].Index
				pod := &corev1.Pod{}
				g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
					Namespace: ns.Name, Name: fmt.Sprintf("seq-isvc-engine-%d-default-0", srcIdx),
				}, pod)).To(Succeed())
				g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
				node = pod.Spec.NodeName
			}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

			reqUUID := uuid.NewString()
			ginkgo.By(fmt.Sprintf("[%s] writing migration request uuid=%s instance=%d", label, reqUUID, srcIdx))
			writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, node, srcIdx)

			ginkgo.By(fmt.Sprintf("[%s] waiting for migration to complete", label))
			var newIdx int32
			Eventually(func(g Gomega) {
				c := freshISVC(g, ns.Name, "seq-isvc")
				cs := c.Status.Components[v1beta1.EngineComponent]
				g.Expect(cs.Lifecycle).NotTo(BeNil())
				insts := instanceStatuses(g, ns.Name, "seq-isvc", v1beta1.EngineComponent)
				g.Expect(insts).To(HaveLen(1))
				g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
				g.Expect(insts[0].Index).NotTo(Equal(srcIdx))
				newIdx = insts[0].Index

				ledger := loadLedger(g, ns.Name, "seq-isvc")
				found := false
				for _, e := range ledger.Entries {
					if e.RequestUUID == reqUUID && e.Phase == "Completed" {
						found = true
						break
					}
				}
				g.Expect(found).To(BeTrue(),
					"[%s] expected Completed audit row for uuid=%s", label, reqUUID)

				entry := findMigrationEntry(migrationEntries(g, ns.Name, "seq-isvc", v1beta1.EngineComponent), reqUUID)
				g.Expect(entry).NotTo(BeNil(),
					"[%s] the Completed status entry must persist", label)
				g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted))
				g.Expect(entry.SurgeInstance).NotTo(BeNil())
				g.Expect(*entry.SurgeInstance).To(Equal(newIdx),
					"[%s] entry.SurgeInstance must match the promoted index", label)
			}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
			return srcIdx, newIdx
		}

		first, second := runMigration("M1")
		Expect(first).NotTo(Equal(second), "first migration must move the instance to a different index")

		third, fourth := runMigration("M2")
		Expect(third).To(Equal(second), "second migration starts where the first ended")
		Expect(fourth).NotTo(Equal(third), "second migration must move the instance again")
	})

	// Audit ConfigMap exists with the deterministic name and carries a
	// fully-populated Completed entry. Pins the upsertEntry contract
	// (last-writer-wins per UUID, full field schema).
	ginkgo.It("audit ConfigMap exists with a Completed entry after migration", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("audit-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		var sourceNode string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "audit-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "audit-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "audit-isvc-engine-0-default-0",
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			sourceNode = pod.Spec.NodeName
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("waiting for the audit ConfigMap to carry the Completed entry with full fields")
		Eventually(func(g Gomega) {
			cm := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "audit-isvc" + auditCMSuffix,
			}, cm)).To(Succeed())
			raw, ok := cm.Data[auditLedgerDataKey]
			g.Expect(ok).To(BeTrue(), "audit ConfigMap missing %q key", auditLedgerDataKey)
			g.Expect(raw).NotTo(BeEmpty())

			var l auditLedgerShape
			g.Expect(json.Unmarshal([]byte(raw), &l)).To(Succeed())
			matched := false
			for _, e := range l.Entries {
				if e.RequestUUID != reqUUID || e.Phase != "Completed" {
					continue
				}
				matched = true
				g.Expect(e.SourceInstance).To(Equal(int32(0)),
					"Completed entry should preserve the original SourceInstance index")
				g.Expect(e.SurgeInstance).NotTo(Equal(int32(0)),
					"Completed entry should record the surge index (sparse, != 0)")
				g.Expect(e.FromNode).To(Equal(sourceNode),
					"Completed entry should carry FromNode for replay")
				g.Expect(e.CompletedAt).NotTo(BeEmpty(),
					"Completed entry must have a CompletedAt timestamp")
				break
			}
			g.Expect(matched).To(BeTrue(),
				"audit ledger must record a Completed entry for uuid=%s", reqUUID)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// MigrationMode=Never rejects at ACCEPT: the adapter still consumes
	// a valid annotation (the mailbox is empty at rest under every
	// mode), but the entry is born TERMINAL Failed naming the policy —
	// an immediate, honest answer instead of parking Accepted until the
	// Deadline expires it with a misleading surge message. No surge
	// index is allocated, no surge pod appears, and the source stays
	// put.
	ginkgo.It("MigrationMode=Never rejects the request at accept", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("nomig-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		// Apply MigrationMode=Never on the engine component.
		neverMode := v1beta1.MigrationPolicyModeNever
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			MigrationPolicy: &v1beta1.MigrationPolicy{Mode: neverMode},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for the source pod Ready")
		var sourceNode string
		Eventually(func(g Gomega) {
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: "nomig-isvc-engine-0-default-0",
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			sourceNode = pod.Spec.NodeName
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("writing a valid migration request")
		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("expecting the request to be consumed into a born-terminal Failed entry")
		// Also wait for the source Instance to settle Ready so the
		// Consistently below can pin "no Operation" without racing the
		// initial Create.
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, "nomig-isvc", v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "the mailbox is consumed under every mode")
			g.Expect(entry.Trigger).To(Equal(v1beta1.MigrationTriggerManual))
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseFailed),
				"Never must reject at accept — a born-terminal answer, not a parked Accepted entry")
			g.Expect(entry.Message).To(ContainSubstring("MigrationPolicy Mode=Never"),
				"the terminal answer must name the policy that rejected the request")
			g.Expect(entry.CompletedAt).NotTo(BeNil())
			fresh := freshISVC(g, ns.Name, "nomig-isvc")
			_, present := fresh.Annotations[migrationAnnoPrefix+reqUUID]
			g.Expect(present).To(BeFalse(),
				"annotation must be consumed at accept even under Never")
			insts := instanceStatuses(g, ns.Name, "nomig-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("asserting the rejection is stable: no surge, no source op, entry stays terminal")
		Consistently(func(g Gomega) {
			fresh := freshISVC(g, ns.Name, "nomig-isvc")
			cs := fresh.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "nomig-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1),
				"Never policy must NOT create a surge")
			g.Expect(insts[0].Index).To(Equal(int32(0)),
				"only the source index should remain")
			g.Expect(insts[0].Operation).To(BeNil(),
				"Never policy must NOT stamp a Migrate operation on the source")

			entry := findMigrationEntry(migrationEntries(g, ns.Name, "nomig-isvc", v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil())
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseFailed),
				"the born-terminal rejection must stay terminal")
			g.Expect(entry.SurgeInstance).To(BeNil(),
				"Never policy must NOT allocate a surge index")
		}, "3s", kindPollInterval).Should(Succeed())

		ginkgo.By("asserting the audit ledger carries the terminal Failed row")
		Eventually(func(g Gomega) {
			ledger := loadLedger(g, ns.Name, "nomig-isvc")
			found := false
			for _, e := range ledger.Entries {
				if e.RequestUUID == reqUUID && e.Phase == "Failed" {
					found = true
					g.Expect(e.Outcome).To(ContainSubstring("MigrationPolicy Mode=Never"))
					break
				}
			}
			g.Expect(found).To(BeTrue(),
				"audit ledger must record a Failed row for uuid=%s", reqUUID)
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// Unsupported schemaVersion on the migration request is rejected
	// without entering the state machine. UnsupportedSchemaVersion
	// event fires; annotation cleared; Failed audit row blocks
	// re-attempts.
	//
	// The KIND manager runs WITHOUT a webhook server (see
	// kindutil.StartManager), so this invalid annotation is never
	// rejected at admission — it reaches the adapter's defense-in-depth
	// validation, which is the path under test here: annotation
	// consumed, Warning event, NO status.migrations entry. (A cluster
	// with the ISVC validating webhook installed rejects the same
	// request at kubectl-time instead.)
	ginkgo.It("unsupported schemaVersion is rejected with UnsupportedSchemaVersion event", func() {
		fix := newCoordFixture(ns.Name, WithISVCName("schemaver-isvc"),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, "schemaver-isvc")
			cs := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(cs.Lifecycle).NotTo(BeNil())
			insts := instanceStatuses(g, ns.Name, "schemaver-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("writing a migration request with schemaVersion=v99 (unsupported)")
		reqUUID := uuid.NewString()
		payload, err := json.Marshal(map[string]any{
			"schemaVersion": "v99",
			"component":     "engine",
			"instance":      0,
			"from_node":     "sim-node-a",
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			fresh := freshISVC(g, ns.Name, "schemaver-isvc")
			if fresh.Annotations == nil {
				fresh.Annotations = map[string]string{}
			}
			fresh.Annotations[migrationAnnoPrefix+reqUUID] = string(payload)
			g.Expect(k8sClient.Update(suiteCtx, fresh)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting UnsupportedSchemaVersion event + Failed audit row + no surge")
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			matched := false
			for _, e := range events.Items {
				if e.Reason == "UnsupportedSchemaVersion" && e.InvolvedObject.Name == "schemaver-isvc" {
					matched = true
					break
				}
			}
			g.Expect(matched).To(BeTrue(),
				"expected UnsupportedSchemaVersion event; got %d events", len(events.Items))

			ledger := loadLedger(g, ns.Name, "schemaver-isvc")
			ledgerHit := false
			for _, e := range ledger.Entries {
				if e.RequestUUID == reqUUID && e.Phase == "Failed" {
					ledgerHit = true
					break
				}
			}
			g.Expect(ledgerHit).To(BeTrue(),
				"expected Failed audit row for the unsupported schema request")

			fresh := freshISVC(g, ns.Name, "schemaver-isvc")
			_, present := fresh.Annotations[migrationAnnoPrefix+reqUUID]
			g.Expect(present).To(BeFalse(),
				"the invalid annotation must be consumed at rejection")
			g.Expect(findMigrationEntry(migrationEntries(g, ns.Name, "schemaver-isvc", v1beta1.EngineComponent), reqUUID)).To(BeNil(),
				"an adapter-rejected request must NOT create a status.migrations entry")
			insts := instanceStatuses(g, ns.Name, "schemaver-isvc", v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1),
				"unsupported schema must NOT create a surge")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// Deadline expiry — a migration whose surge can never schedule
	// (every off-source worker cordoned) must not wedge anything:
	//
	//   - the source keeps serving throughout on the SAME pod (never
	//     restarted, Ready the whole time);
	//   - at the entry's Deadline (accept + the Component's effective
	//     InstanceReadyTimeout) the entry fails terminally with a
	//     message naming the blocker, the Pending surge is torn down,
	//     and the source is restored Phase=Ready from observation;
	//   - the capacity slot frees structurally, so a second request
	//     filed after uncordoning is accepted and completes.
	ginkgo.It("deadline expiry fails the entry, source keeps serving, and a later request completes", func() {
		const isvcName = "expire-isvc"
		const podName = isvcName + "-engine-0-default-0"
		// The entry's accept->Deadline window: the Component's effective
		// InstanceReadyTimeout. Short enough to fit the suite budget,
		// long enough to observe the pre-deadline holding pattern.
		const migrationTimeout = 45 * time.Second

		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithoutDecoder(),
			WithEngineImage("fake-serving:v1"))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			InstanceReadyTimeout: &metav1.Duration{Duration: migrationTimeout},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for the source pod Ready and discovering its node + UID")
		var sourceNode string
		var sourceUID types.UID
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: podName,
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			sourceNode = pod.Spec.NodeName
			sourceUID = pod.UID
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("cordoning every other worker so the surge cannot schedule")
		// The surge carries a NotIn[sourceNode] anti-affinity, so with
		// every other worker cordoned it has nowhere to land.
		// cordonNode registers an uncordon cleanup for each node.
		var cordoned []string
		for _, w := range schedulableWorkerNodes(Default) {
			if w != sourceNode {
				cordonNode(w)
				cordoned = append(cordoned, w)
			}
		}
		Expect(cordoned).NotTo(BeEmpty(),
			"the suite cluster must have at least one off-source worker to cordon")

		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, 0)

		ginkgo.By("expecting the entry to reach SurgePending with an unschedulable surge pod")
		var surgeIdx int32
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "accept must create the status.migrations entry")
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseSurgePending))
			g.Expect(entry.SurgeInstance).NotTo(BeNil())
			surgeIdx = *entry.SurgeInstance
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name,
				Name:      fmt.Sprintf("%s-engine-%d-default-0", isvcName, surgeIdx),
			}, pod)).To(Succeed())
			g.Expect(pod.Status.Phase).To(Equal(corev1.PodPending))
			g.Expect(pod.Spec.NodeName).To(BeEmpty(),
				"surge must be unschedulable: NotIn[%s] plus all other workers cordoned", sourceNode)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("asserting the source keeps serving while the surge waits")
		// Window strictly inside accept->Deadline: the source must stay
		// the SAME pod, Ready the whole time — a blocked migration must
		// never degrade the workload it was asked to move.
		Consistently(func(g Gomega) {
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: podName,
			}, pod)).To(Succeed())
			g.Expect(pod.UID).To(Equal(sourceUID),
				"source pod must never be restarted while its migration is blocked")
			g.Expect(podIsReady(pod)).To(BeTrue(),
				"source pod must stay Ready while its migration is blocked")
		}, migrationTimeout/3, kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the entry to fail terminally at its Deadline")
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil())
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseFailed))
			g.Expect(entry.CompletedAt).NotTo(BeNil())
			g.Expect(entry.Message).To(ContainSubstring("SurgePending"),
				"the terminal message must name the blocked phase; got %q", entry.Message)
		}).WithTimeout(migrationTimeout + kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting a MigrationExpired warning event")
		Eventually(func(g Gomega) {
			eventHasReasonInvolving(g, ns.Name, "MigrationExpired", "InferenceService", isvcName)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the surge torn down and the source restored Ready on the SAME pod")
		Eventually(func(g Gomega) {
			surgePod := &corev1.Pod{}
			err := k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name,
				Name:      fmt.Sprintf("%s-engine-%d-default-0", isvcName, surgeIdx),
			}, surgePod)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
				"expired surge pod must be deleted (err=%v)", err)

			insts := instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1),
				"only the source InstanceStatus survives the expiry")
			g.Expect(insts[0].Index).To(Equal(int32(0)))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady),
				"source must be restored Ready from observation")
			g.Expect(insts[0].Operation).To(BeNil(),
				"the Migrate pin must be cleared from the source")

			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name, Name: podName,
			}, pod)).To(Succeed())
			g.Expect(pod.UID).To(Equal(sourceUID),
				"expiry must restore the source without recreating its pod")
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("uncordoning and filing a second request that must complete")
		for _, w := range cordoned {
			setNodeUnschedulable(w, false)
		}
		req2 := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), req2, sourceNode, 0)

		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), req2)
			g.Expect(entry).NotTo(BeNil(), "the second request must be accepted (slot freed by the expiry)")
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted),
				"the second migration must complete; got phase=%s message=%q", entry.Phase, entry.Message)
			g.Expect(entry.SurgeInstance).NotTo(BeNil())

			insts := instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(1))
			g.Expect(insts[0].Index).To(Equal(*entry.SurgeInstance))
			g.Expect(insts[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))

			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{
				Namespace: ns.Name,
				Name:      fmt.Sprintf("%s-engine-%d-default-0", isvcName, insts[0].Index),
			}, pod)).To(Succeed())
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			g.Expect(pod.Spec.NodeName).NotTo(Equal(sourceNode),
				"the second migration must move the instance OFF %s", sourceNode)
			g.Expect(pod.UID).NotTo(Equal(sourceUID))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// A migration filed while a roll is rotating the Component builds its
	// replacement on the roll's target when the roll could take the source:
	// the source runs another revision, the Component is not paused, the
	// target is not Held and no partition holds the Instance. The moved
	// Instance is then built once. The replacement is rendered from the new
	// revision's stored template and labelled with its hash, image and
	// pod-template annotations agree with the ControllerRevision the label
	// names, so the per-revision Service of the new revision routes to a pod
	// that runs it, and the roll finds the moved Instance done and never
	// rebuilds it. The Component ends with every Instance serving the new
	// revision.
	//
	// Three Instances under SurgeThenDrain with maxSurge=1 /
	// maxUnavailable=0 roll in index order, so Instance 2 is still on the
	// first revision while the roll works on the others; the startup delay
	// keeps each rotation long enough for the migration to be admitted at
	// a surge boundary before the roll reaches it.
	ginkgo.It("a migration filed mid-roll builds its replacement once, on the new revision, and the roll finishes with it", func() {
		const (
			isvcName          = "midroll-isvc"
			replicas          = 3
			sourceIndex       = int32(2)
			releaseAnnotation = "example.com/release"
		)
		maxSurge := intstr.FromInt(1)
		maxUnavail := intstr.FromInt(0)
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithoutDecoder(),
			WithEngineReplicas(replicas),
			WithEngineStartupDelay(20),
			WithEngineImage("fake-serving:v1"))
		fix.ISVC.Spec.Engine.MaxReplicas = replicas
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{
					MaxSurge:       &maxSurge,
					MaxUnavailable: &maxUnavail,
				},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for three Instances serving on the first revision")
		var v1Hash, v1Target, sourceNode string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, isvcName)
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(replicas)))
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the push")
			v1Hash = query.RevisionHashFromControllerRevisionName(engCS.Lifecycle.CurrentRevision)
			v1Target = engineTargetRevision(g, ns.Name, isvcName)
			pod := singleEnginePodOfInstance(g, ns.Name, isvcName, fmt.Sprintf("%d", sourceIndex))
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty(), "the source pod must be scheduled before requesting migration")
			sourceNode = pod.Spec.NodeName
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("pushing a new revision: a new image and a pod-template annotation the first revision never carried")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			if cur.Spec.Engine.ComponentExtensionSpec.Annotations == nil {
				cur.Spec.Engine.ComponentExtensionSpec.Annotations = map[string]string{}
			}
			cur.Spec.Engine.ComponentExtensionSpec.Annotations[releaseAnnotation] = "v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		awaitEngineTargetMoved(ns.Name, isvcName, v1Target)
		v2Target := engineTargetRevision(Default, ns.Name, isvcName)
		v2Hash := query.RevisionHashFromControllerRevisionName(v2Target)

		ginkgo.By(fmt.Sprintf("filing a migration for Instance %d while the roll is rotating", sourceIndex))
		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, sourceNode, sourceIndex)

		ginkgo.By("expecting the replacement to carry the new revision's hash and run its template")
		var surgeIndex int32
		var surgePodName string
		var surgePodUID types.UID
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "accept must create the status.migrations entry")
			g.Expect(entry.SurgeInstance).NotTo(BeNil(), "the migration must allocate its surge index")
			surgeIndex = *entry.SurgeInstance
			pod := singleEnginePodOfInstance(g, ns.Name, isvcName, fmt.Sprintf("%d", surgeIndex))
			surgePodName, surgePodUID = pod.Name, pod.UID
			g.Expect(pod.Labels[query.LabelRevisionHash]).To(Equal(v2Hash),
				"the replacement of an Instance the roll could take must carry the new revision's hash")
			requirePodRendersItsRevision(g, ns.Name, isvcName, pod)
			g.Expect(pod.Annotations).To(HaveKeyWithValue(releaseAnnotation, "v2"),
				"the replacement must carry the annotation the new revision added")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the new revision's Service to route to the replacement once it serves")
		v2Service := query.PerRevisionServiceName(isvcName, workloadtypes.ComponentEngine, v2Hash)
		Eventually(func(g Gomega) {
			g.Expect(readyEndpointPodNames(g, ns.Name, v2Service)).To(ContainElement(surgePodName),
				"the per-revision Service of the new revision must publish the replacement as a Ready endpoint")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the migration to complete with the moved Instance Ready on the new revision")
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil())
			g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted),
				"the migration must complete; got phase=%s message=%q", entry.Phase, entry.Message)
			var moved *v1beta1.OMENativeInstanceStatus
			for _, s := range instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent) {
				if s.Index == surgeIndex {
					moved = &s
					break
				}
			}
			g.Expect(moved).NotTo(BeNil(), "the moved Instance must keep its surge index %d", surgeIndex)
			g.Expect(moved.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the moved Instance must be Ready: %+v", *moved)
			g.Expect(moved.Operation).To(BeNil(), "the completed move leaves no operation on the row: %+v", *moved)
			g.Expect(query.RevisionHashFromControllerRevisionName(moved.RunningRevision)).To(Equal(v2Hash),
				"the moved Instance must run the new revision; got %s", moved.RunningRevision)
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
			completed := 0
			for _, e := range events.Items {
				if e.InvolvedObject.Name != isvcName || e.Reason != "MigrationCompleted" || !strings.Contains(e.Message, reqUUID) {
					continue
				}
				completed++
				g.Expect(e.Message).To(ContainSubstring(v2Target), "the completion names the revision the replacement runs; got %q", e.Message)
			}
			g.Expect(completed).To(Equal(1), "one MigrationCompleted event answers the request")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting the roll to finish with every Instance on the new revision and the moved one built once")
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(replicas))
			indices := make([]int32, 0, len(insts))
			for _, s := range insts {
				indices = append(indices, s.Index)
				g.Expect(s.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "instance %d: %+v", s.Index, s)
				g.Expect(s.Operation).To(BeNil(), "instance %d must carry no open operation: %+v", s.Index, s)
				g.Expect(query.RevisionHashFromControllerRevisionName(s.RunningRevision)).To(Equal(v2Hash),
					"instance %d must run the new revision; got %s", s.Index, s.RunningRevision)
			}
			g.Expect(indices).To(ContainElement(surgeIndex), "the moved Instance keeps its surge index")
			g.Expect(indices).NotTo(ContainElement(sourceIndex), "the source index is released by the migration")

			replacement := singleEnginePodOfInstance(g, ns.Name, isvcName, fmt.Sprintf("%d", surgeIndex))
			g.Expect(replacement.UID).To(Equal(surgePodUID),
				"the moved Instance is built once: the roll must not rebuild the replacement it finds on its target; got pod %s", replacement.Name)

			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, isvcName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(servingEnginePodsOffRevision(snap, v1Hash)).To(Equal(replicas),
				"all three Instances must be serving on the new revision")
			g.Expect(snap.OnRevision(v1beta1.EngineComponent, v1Hash)).To(Equal(0),
				"no pod may still carry the first revision")
			for _, pod := range snap.ByComponent[v1beta1.EngineComponent] {
				requirePodRendersItsRevision(g, ns.Name, isvcName, pod)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	// The move is filed for the very Instance the roll is replacing. The
	// roll rebuilds that Instance first, on whichever node the scheduler
	// picks, and only then is the source steady enough for the move to
	// start. A move is complete once the Instance has left the node the
	// request names: a rebuild on another node answers the request with
	// nothing to move and no surge, while a rebuild on the requested node
	// leaves the move to make, off that node. Either way both operations
	// finish and every Instance ends on the new revision.
	ginkgo.It("a migration filed for the Instance a roll is replacing moves it only if the roll rebuilt it on the requested node", func() {
		const (
			isvcName    = "midroll-replaced-isvc"
			replicas    = 3
			sourceIndex = int32(0)
		)
		maxSurge := intstr.FromInt(1)
		maxUnavail := intstr.FromInt(0)
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithoutDecoder(),
			WithEngineReplicas(replicas),
			WithEngineStartupDelay(20),
			WithEngineImage("fake-serving:v1"))
		fix.ISVC.Spec.Engine.MaxReplicas = replicas
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type: v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{
					MaxSurge:       &maxSurge,
					MaxUnavailable: &maxUnavail,
				},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		ginkgo.By("waiting for three Instances serving on the first revision")
		var v1Hash, v1Target, requestedNode string
		Eventually(func(g Gomega) {
			c := freshISVC(g, ns.Name, isvcName)
			engCS := c.Status.Components[v1beta1.EngineComponent]
			g.Expect(engCS.Lifecycle).NotTo(BeNil())
			g.Expect(engCS.Lifecycle.ServingReplicas).To(Equal(int32(replicas)))
			g.Expect(engCS.Lifecycle.CurrentRevision).NotTo(BeEmpty(),
				"engine CurrentRevision must be promoted before the push")
			v1Hash = query.RevisionHashFromControllerRevisionName(engCS.Lifecycle.CurrentRevision)
			v1Target = engineTargetRevision(g, ns.Name, isvcName)
			pod := singleEnginePodOfInstance(g, ns.Name, isvcName, fmt.Sprintf("%d", sourceIndex))
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty(), "the source pod must be scheduled before requesting migration")
			requestedNode = pod.Spec.NodeName
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("pushing a new revision")
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
		awaitEngineTargetMoved(ns.Name, isvcName, v1Target)

		ginkgo.By(fmt.Sprintf("waiting for the roll to start replacing Instance %d", sourceIndex))
		Eventually(func(g Gomega) {
			for _, s := range instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent) {
				if s.Index == sourceIndex {
					g.Expect(s.Phase).To(Equal(v1beta1.OMENativeInstanceUpdating),
						"instance %d must be mid-update when the move is filed; got %+v", sourceIndex, s)
					return
				}
			}
			g.Expect(false).To(BeTrue(), "instance %d must exist", sourceIndex)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By(fmt.Sprintf("filing a migration for Instance %d off %s while the roll is replacing it", sourceIndex, requestedNode))
		reqUUID := uuid.NewString()
		writeMigrationRequest(Default, client.ObjectKeyFromObject(fix.ISVC), reqUUID, requestedNode, sourceIndex)

		ginkgo.By("expecting the move to answer the request only once the roll has rebuilt the Instance")
		var moved bool
		var surgeIndex int32
		Eventually(func(g Gomega) {
			entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
			g.Expect(entry).NotTo(BeNil(), "accept must create the status.migrations entry")
			g.Expect(entry.FromNode).To(Equal(requestedNode), "the record keeps the node the request named")
			for _, pod := range liveEnginePodsOfInstance(g, ns.Name, isvcName, sourceIndex) {
				g.Expect(pod.Labels[query.LabelRevisionHash]).NotTo(Equal(v1Hash),
					"the roll must rebuild the Instance before the move answers the request")
			}
			g.Expect(entry.SurgeInstance != nil || entry.Phase == v1beta1.MigrationPhaseCompleted).To(BeTrue(),
				"the move must allocate its surge or close the request; got %+v", *entry)
			moved = entry.SurgeInstance != nil
			if moved {
				surgeIndex = *entry.SurgeInstance
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		var rebuiltNode string
		if moved {
			fmt.Fprintf(ginkgo.GinkgoWriter, "the roll rebuilt Instance %d on the requested node %s: the move leaves it as surge index %d\n",
				sourceIndex, requestedNode, surgeIndex)
			ginkgo.By("expecting the move to complete with the replacement off the requested node")
			Eventually(func(g Gomega) {
				entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
				g.Expect(entry).NotTo(BeNil())
				g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted),
					"the migration must complete; got phase=%s message=%q", entry.Phase, entry.Message)
				pod := singleEnginePodOfInstance(g, ns.Name, isvcName, fmt.Sprintf("%d", surgeIndex))
				g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
				g.Expect(pod.Spec.NodeName).NotTo(Equal(requestedNode), "the replacement must come up off the node it left")
			}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		} else {
			ginkgo.By("expecting the request answered with nothing to move: the rebuilt Instance is off the requested node")
			Eventually(func(g Gomega) {
				pod := singleEnginePodOfInstance(g, ns.Name, isvcName, fmt.Sprintf("%d", sourceIndex))
				g.Expect(pod.Labels[query.LabelRevisionHash]).NotTo(Equal(v1Hash), "the roll rebuilt the Instance")
				g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
				g.Expect(pod.Spec.NodeName).NotTo(Equal(requestedNode),
					"a request answered without a move names a node the Instance has left")
				rebuiltNode = pod.Spec.NodeName
				entry := findMigrationEntry(migrationEntries(g, ns.Name, isvcName, v1beta1.EngineComponent), reqUUID)
				g.Expect(entry).NotTo(BeNil())
				g.Expect(entry.Phase).To(Equal(v1beta1.MigrationPhaseCompleted))
				g.Expect(entry.SurgeInstance).To(BeNil(), "no surge index is allocated for a move already made")
				g.Expect(entry.Message).To(ContainSubstring(requestedNode), "the outcome names the node the request asked for")
				g.Expect(entry.Message).To(ContainSubstring(rebuiltNode), "the outcome names the node the Instance runs on")
			}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
			fmt.Fprintf(ginkgo.GinkgoWriter, "the roll rebuilt Instance %d on %s, off the requested node %s: the request is complete with nothing to move\n",
				sourceIndex, rebuiltNode, requestedNode)

			ginkgo.By("expecting one Normal MigrationCompleted event naming both nodes, and no node correction")
			Eventually(func(g Gomega) {
				events := &corev1.EventList{}
				g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns.Name))).To(Succeed())
				completed := 0
				for _, e := range events.Items {
					if e.InvolvedObject.Name != isvcName || !strings.Contains(e.Message, reqUUID) {
						continue
					}
					g.Expect(e.Reason).NotTo(Equal("MigrationFromNodeMismatch"),
						"no node is corrected on a move already made; got %q", e.Message)
					if e.Reason != "MigrationCompleted" {
						continue
					}
					completed++
					g.Expect(e.Type).To(Equal(corev1.EventTypeNormal), "a move already made is not a warning")
					g.Expect(e.Message).To(ContainSubstring(requestedNode))
					g.Expect(e.Message).To(ContainSubstring(rebuiltNode))
				}
				g.Expect(completed).To(Equal(1), "one MigrationCompleted event answers the request")
			}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		}

		ginkgo.By("expecting the roll to finish with every Instance, the moved one included, serving the new revision")
		Eventually(func(g Gomega) {
			insts := instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(insts).To(HaveLen(replicas))
			indices := make([]int32, 0, len(insts))
			for _, s := range insts {
				indices = append(indices, s.Index)
				g.Expect(s.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "instance %d: %+v", s.Index, s)
				g.Expect(s.Operation).To(BeNil(), "instance %d must carry no open operation: %+v", s.Index, s)
				g.Expect(query.RevisionHashFromControllerRevisionName(s.RunningRevision)).NotTo(Equal(v1Hash),
					"instance %d must run the new revision; got %s", s.Index, s.RunningRevision)
			}
			if moved {
				g.Expect(indices).To(ContainElement(surgeIndex), "the moved Instance keeps its surge index")
				g.Expect(indices).NotTo(ContainElement(sourceIndex), "the source index is released by the migration")
			} else {
				g.Expect(indices).To(ContainElement(sourceIndex), "an Instance the move left alone keeps its index")
			}

			snap, err := util.SnapshotPods(suiteCtx, k8sClient, ns.Name, isvcName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(servingEnginePodsOffRevision(snap, v1Hash)).To(Equal(replicas),
				"all three Instances must be serving on the new revision")
			g.Expect(snap.OnRevision(v1beta1.EngineComponent, v1Hash)).To(Equal(0),
				"no pod may still carry the first revision")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		ginkgo.By("expecting one ledger row for the request, Completed, keeping the node the request named")
		Eventually(func(g Gomega) {
			ledger := loadLedger(g, ns.Name, isvcName)
			rows := 0
			for _, e := range ledger.Entries {
				if e.RequestUUID != reqUUID {
					continue
				}
				rows++
				g.Expect(e.Phase).To(Equal("Completed"))
				g.Expect(e.FromNode).To(Equal(requestedNode), "the history row keeps the node the request named")
				if !moved {
					g.Expect(e.Outcome).To(ContainSubstring(rebuiltNode), "the outcome names the node the Instance runs on")
				}
			}
			g.Expect(rows).To(Equal(1), "the move is recorded once; got %+v", ledger.Entries)
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

// requirePodRendersItsRevision asserts pod runs the template of the
// ControllerRevision its revision-hash label names: the recorded image in
// its runner container and every pod-template label and annotation the
// revision records. Per-revision routing selects on the label, so a pod
// whose label and template name different revisions is routed as one
// revision while running another.
func requirePodRendersItsRevision(g Gomega, namespace, isvcName string, pod *corev1.Pod) {
	hash := pod.Labels[query.LabelRevisionHash]
	g.ExpectWithOffset(1, hash).NotTo(BeEmpty(), "pod %s carries no revision-hash label", pod.Name)
	rev := &appsv1.ControllerRevision{}
	name := revision.Name(revision.Key{Name: isvcName + "-" + string(v1beta1.EngineComponent)}, hash)
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: namespace, Name: name}, rev)).To(Succeed(),
		"pod %s names revision %s, which must exist", pod.Name, name)
	payload, err := revision.PayloadFromControllerRevision(rev)
	g.ExpectWithOffset(1, err).NotTo(HaveOccurred())
	g.ExpectWithOffset(1, payload).NotTo(BeNil(), "revision %s records no template", name)
	g.ExpectWithOffset(1, payload.PodSpec).NotTo(BeNil(), "revision %s records no pod template", name)
	for _, recorded := range payload.PodSpec.Containers {
		for _, running := range pod.Spec.Containers {
			if running.Name != recorded.Name {
				continue
			}
			g.ExpectWithOffset(1, running.Image).To(Equal(recorded.Image),
				"pod %s labelled %s runs container %s with another revision's image", pod.Name, name, running.Name)
		}
	}
	if payload.PodMeta == nil {
		return
	}
	for key, value := range payload.PodMeta.Labels {
		g.ExpectWithOffset(1, pod.Labels).To(HaveKeyWithValue(key, value),
			"pod %s is missing label %s=%s that revision %s records", pod.Name, key, value, name)
	}
	for key, value := range payload.PodMeta.Annotations {
		g.ExpectWithOffset(1, pod.Annotations).To(HaveKeyWithValue(key, value),
			"pod %s is missing annotation %s=%s that revision %s records", pod.Name, key, value, name)
	}
}

// readyEndpointPodNames lists the pods a Service publishes as Ready
// endpoints across its EndpointSlices.
func readyEndpointPodNames(g Gomega, namespace, serviceName string) []string {
	slices := &discoveryv1.EndpointSliceList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, slices,
		client.InNamespace(namespace),
		client.MatchingLabels{discoveryv1.LabelServiceName: serviceName},
	)).To(Succeed())
	var names []string
	for i := range slices.Items {
		for _, endpoint := range slices.Items[i].Endpoints {
			if endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready || endpoint.TargetRef == nil {
				continue
			}
			names = append(names, endpoint.TargetRef.Name)
		}
	}
	return names
}
