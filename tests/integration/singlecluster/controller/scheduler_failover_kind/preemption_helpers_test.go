package scheduler_failover_kind

import (
	"fmt"
	"sort"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/tests/integration/kindfix"
	"sigs.k8s.io/ome/tests/integration/kindutil"
	"sigs.k8s.io/ome/tests/integration/util"
)

// The preemption story splits the first four workers into two domains of two
// nodes. Every node advertises gpusPerNode accelerators and every pod asks for
// all of them, so one pod fills one node.
const (
	domainA        = "preemption-a"
	domainB        = "preemption-b"
	nodesPerDomain = 2
	gpusPerNode    = 8
)

// gpuResource is the extended resource the workers advertise for the story.
const gpuResource corev1.ResourceName = "example.com/gpu"

// The three priority tiers; the scheduler compares them and nothing else.
const (
	lowPriority    int32 = 100
	mediumPriority int32 = 500
	highPriority   int32 = 1000
)

// An evicted low-priority pod keeps running this long after its deletion: a
// preStop sleep the kubelet runs before it stops the container. The first gang
// leaves well before the second, so for the time between them one node of the
// domain has room yet stays reserved for the high gang. The leader-change
// shutdown outlasts the chart's 60 s leader lease, so a new leader takes over
// while the pods still shut down.
const (
	firstLowShutdownSeconds     int64 = 10
	secondLowShutdownSeconds    int64 = 40
	leaderChangeShutdownSeconds int64 = 150
)

// mediumShutdownSeconds keeps a wrongly evicted medium pod around long enough
// for the sampler to name the eviction; a correct run never evicts one.
const mediumShutdownSeconds int64 = 30

// gangTimeout is the PodGroup's schedule timeout: how long a member may wait
// at the gang's gate. It outlasts every shutdown above.
const gangTimeout = 5 * time.Minute

// priorityClasses names the story's three PriorityClasses.
type priorityClasses struct{ low, medium, high string }

// preemptionStory is the cluster state after the scheduler has evicted the
// low-priority gangs for the high gang.
type preemptionStory struct {
	ns      string
	classes priorityClasses
	// domainOf maps each worker of the story to its domain.
	domainOf map[string]string
	// low holds the evicted pods as they ran.
	low []corev1.Pod
	// mediumUIDs holds the medium gang's pods, which must keep running.
	mediumUIDs map[string]types.UID
	// high names the high gang's pods.
	high []string
}

// startPreemptionStory runs the low and medium gangs, creates the high gang,
// and returns once the scheduler has marked every low-priority pod for
// eviction. The two low-priority pods sleep firstShutdown and secondShutdown
// seconds in preStop.
func startPreemptionStory(ns string, firstShutdown, secondShutdown int64) *preemptionStory {
	s := &preemptionStory{ns: ns, domainOf: splitWorkersIntoDomains(), classes: createPriorityClasses(ns)}

	ginkgo.By("running two low-priority gangs in domain " + domainA + " and a medium-priority gang in domain " + domainB)
	lowNames := append(createGang(ns, "low-one", 1, s.classes.low, domainA, firstShutdown),
		createGang(ns, "low-two", 1, s.classes.low, domainA, secondShutdown)...)
	mediumNames := createGang(ns, "medium", 2, s.classes.medium, domainB, mediumShutdownSeconds)
	s.low = waitForRunningIn(ns, lowNames, domainA, s.domainOf)
	s.mediumUIDs = map[string]types.UID{}
	for _, pod := range waitForRunningIn(ns, mediumNames, domainB, s.domainOf) {
		s.mediumUIDs[pod.Name] = pod.UID
	}

	ginkgo.By("creating a high-priority gang of two that fits in neither domain")
	s.high = createGang(ns, "high", 2, s.classes.high, "", 0)

	ginkgo.By("expecting both low-priority gangs evicted whole, every pod marked as preempted by the scheduler")
	gomega.Eventually(func(g gomega.Gomega) {
		for _, ran := range s.low {
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(&ran), pod)).To(gomega.Succeed())
			g.Expect(pod.UID).To(gomega.Equal(ran.UID))
			g.Expect(pod.DeletionTimestamp).NotTo(gomega.BeNil(), "pod %s must be deleted", pod.Name)
			g.Expect(preemptionCondition(pod)).To(gomega.ContainSubstring("to free domain "+domainA),
				"pod %s must carry the scheduler's DisruptionTarget condition", pod.Name)
		}
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(gomega.Succeed())
	return s
}

// watch samples the invariants of a held domain until stopped: no pod but an
// evicted one or a high-gang pod runs in domain A, no high-gang pod lands in
// domain B, and every medium pod keeps running under its original UID.
func (s *preemptionStory) watch() func() int {
	allowedInA := map[string]bool{}
	for _, pod := range s.low {
		allowedInA[pod.Name] = true
	}
	high := map[string]bool{}
	for _, name := range s.high {
		allowedInA[name], high[name] = true, true
	}
	return util.StartSampler(suiteCtx, kindPollInterval, func(g gomega.Gomega) {
		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(suiteCtx, pods, client.InNamespace(s.ns))).To(gomega.Succeed())
		medium := 0
		for i := range pods.Items {
			pod := &pods.Items[i]
			if uid, ok := s.mediumUIDs[pod.Name]; ok {
				g.Expect(pod.UID).To(gomega.Equal(uid), "medium pod %s must never be replaced", pod.Name)
				g.Expect(pod.DeletionTimestamp).To(gomega.BeNil(), "medium pod %s must never be evicted", pod.Name)
				medium++
			}
			switch s.domainOf[pod.Spec.NodeName] {
			case domainA:
				g.Expect(allowedInA[pod.Name]).To(gomega.BeTrue(),
					"pod %s took a node of domain %s, which is held for the high gang", pod.Name, domainA)
			case domainB:
				g.Expect(high[pod.Name]).To(gomega.BeFalse(), "high-gang pod %s landed in domain %s", pod.Name, domainB)
			}
		}
		g.Expect(medium).To(gomega.Equal(len(s.mediumUIDs)), "every medium pod must keep running")
	})
}

// lowStillShuttingDown reports whether any evicted pod still exists.
func (s *preemptionStory) lowStillShuttingDown(g gomega.Gomega) bool {
	for _, ran := range s.low {
		pod := &corev1.Pod{}
		err := k8sClient.Get(suiteCtx, client.ObjectKeyFromObject(&ran), pod)
		if err == nil && pod.UID == ran.UID {
			return true
		}
		g.ExpectWithOffset(1, apierrors.IsNotFound(err) || err == nil).To(gomega.BeTrue(), "get pod %s: %v", ran.Name, err)
	}
	return false
}

// waitForHighGangInDomainA waits for every evicted pod to be gone and the high
// gang to run whole in domain A.
func (s *preemptionStory) waitForHighGangInDomainA() {
	gomega.Eventually(s.lowStillShuttingDown).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).
		Should(gomega.BeFalse(), "the evicted pods must finish shutting down")
	waitForRunningIn(s.ns, s.high, domainA, s.domainOf)
}

// splitWorkersIntoDomains labels the first workers, by name, into domains A
// and B and gives each the story's accelerators. The cleanup puts every node
// back into the install's single domain without accelerators.
func splitWorkersIntoDomains() map[string]string {
	nodes := &corev1.NodeList{}
	gomega.Expect(k8sClient.List(suiteCtx, nodes)).To(gomega.Succeed())
	var workers []string
	for i := range nodes.Items {
		if _, cp := nodes.Items[i].Labels[controlPlaneRoleLabel]; !cp {
			workers = append(workers, nodes.Items[i].Name)
		}
	}
	sort.Strings(workers)
	gomega.Expect(len(workers)).To(gomega.BeNumerically(">=", 2*nodesPerDomain), "the story needs two domains of %d workers", nodesPerDomain)
	domainOf := map[string]string{}
	ginkgo.DeferCleanup(func() {
		for name := range domainOf {
			patchNode(name, false, fmt.Sprintf(`{"metadata":{"labels":{%q:%q}}}`, scheduler.DomainLabel(), scheduler.DefaultDomain()))
			patchNode(name, true, fmt.Sprintf(`{"status":{"capacity":{%q:null},"allocatable":{%q:null}}}`, gpuResource, gpuResource))
		}
	})
	for i, name := range workers[:2*nodesPerDomain] {
		domain := domainA
		if i >= nodesPerDomain {
			domain = domainB
		}
		domainOf[name] = domain
		patchNode(name, false, fmt.Sprintf(`{"metadata":{"labels":{%q:%q}}}`, scheduler.DomainLabel(), domain))
		gomega.Expect(kindutil.SetNodeExtendedResource(suiteCtx, k8sClient, name, gpuResource, gpusPerNode)).To(gomega.Succeed())
	}
	return domainOf
}

// patchNode sends a JSON merge patch to a node, or to its status.
func patchNode(name string, status bool, patch string) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	raw := client.RawPatch(types.MergePatchType, []byte(patch))
	if status {
		gomega.ExpectWithOffset(1, k8sClient.Status().Patch(suiteCtx, node, raw)).To(gomega.Succeed(), "patch status of node %s", name)
		return
	}
	gomega.ExpectWithOffset(1, k8sClient.Patch(suiteCtx, node, raw)).To(gomega.Succeed(), "patch node %s", name)
}

// createPriorityClasses creates the three tiers under names prefixed with the
// spec's namespace and deletes them after the spec.
func createPriorityClasses(prefix string) priorityClasses {
	classes := priorityClasses{low: prefix + "-low", medium: prefix + "-medium", high: prefix + "-high"}
	for name, value := range map[string]int32{classes.low: lowPriority, classes.medium: mediumPriority, classes.high: highPriority} {
		pc := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Value: value}
		gomega.Expect(k8sClient.Create(suiteCtx, pc)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(suiteCtx, pc))).To(gomega.Succeed())
		})
	}
	return classes
}

// createGang creates a PodGroup of size members and its pods, named
// <name>-<n>, and returns the pod names. A non-empty domain keeps the pods
// there through a node selector.
func createGang(ns, name string, size int, class, domain string, shutdown int64) []string {
	timeout := int32(gangTimeout.Seconds())
	pg := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: int32(size), ScheduleTimeoutSeconds: &timeout},
	}
	gomega.Expect(k8sClient.Create(suiteCtx, pg)).To(gomega.Succeed())
	names := make([]string, 0, size)
	for n := 0; n < size; n++ {
		pod := preemptionPod(ns, fmt.Sprintf("%s-%d", name, n), class, domain, shutdown)
		pod.Labels[schedulingv1alpha1.PodGroupLabel] = name
		gomega.Expect(k8sClient.Create(suiteCtx, pod)).To(gomega.Succeed())
		names = append(names, pod.Name)
	}
	return names
}

// preemptionPod is a pod of the story's scheduler that fills one node's
// accelerators. A positive shutdown adds a preStop sleep of that many seconds
// and a grace period that covers it.
func preemptionPod(ns, name, class, domain string, shutdown int64) *corev1.Pod {
	gpus := *resource.NewQuantity(gpusPerNode, resource.DecimalSI)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{}},
		Spec: corev1.PodSpec{
			SchedulerName:     kindfix.SchedulerName(),
			PriorityClassName: class,
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "fake-serving:v1",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("10m"),
						corev1.ResourceMemory: resource.MustParse("32Mi"),
						gpuResource:           gpus,
					},
					// Extended resources require limits equal to requests.
					Limits: corev1.ResourceList{gpuResource: gpus},
				},
			}},
		},
	}
	if domain != "" {
		pod.Spec.NodeSelector = map[string]string{scheduler.DomainLabel(): domain}
	}
	if shutdown > 0 {
		grace := shutdown + 30
		pod.Spec.TerminationGracePeriodSeconds = &grace
		pod.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: shutdown}},
		}
	}
	return pod
}

// waitForRunningIn waits for every named pod to run on a node of domain and
// returns the pods.
func waitForRunningIn(ns string, names []string, domain string, domainOf map[string]string) []corev1.Pod {
	var pods []corev1.Pod
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		pods = pods[:0]
		for _, name := range names {
			pod := &corev1.Pod{}
			g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns, Name: name}, pod)).To(gomega.Succeed())
			g.Expect(pod.Status.Phase).To(gomega.Equal(corev1.PodRunning), "pod %s must run", name)
			g.Expect(domainOf[pod.Spec.NodeName]).To(gomega.Equal(domain), "pod %s runs on node %s", name, pod.Spec.NodeName)
			pods = append(pods, *pod)
		}
	}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(gomega.Succeed())
	return pods
}

// preemptionCondition is the message of the pod's DisruptionTarget condition
// when the scheduler set it for preemption, or empty.
func preemptionCondition(pod *corev1.Pod) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Reason == corev1.PodReasonPreemptionByScheduler {
			return c.Message
		}
	}
	return ""
}

// scheduledMessage is the message of the pod's PodScheduled condition.
func scheduledMessage(g gomega.Gomega, ns, name string) string {
	pod := &corev1.Pod{}
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns, Name: name}, pod)).To(gomega.Succeed())
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			return c.Message
		}
	}
	return ""
}

// nodeOf is the node the pod is bound to, or empty.
func nodeOf(g gomega.Gomega, ns, name string) string {
	pod := &corev1.Pod{}
	g.ExpectWithOffset(1, k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns, Name: name}, pod)).To(gomega.Succeed())
	return pod.Spec.NodeName
}

// expectEvent waits for an event of reason on one of the named pods whose
// message contains text.
func expectEvent(ns string, pods []string, reason, text string) {
	names := map[string]bool{}
	for _, name := range pods {
		names[name] = true
	}
	gomega.EventuallyWithOffset(1, func(g gomega.Gomega) {
		events := &corev1.EventList{}
		g.Expect(k8sClient.List(suiteCtx, events, client.InNamespace(ns))).To(gomega.Succeed())
		var messages []string
		for i := range events.Items {
			if e := &events.Items[i]; names[e.InvolvedObject.Name] && e.Reason == reason {
				messages = append(messages, e.Message)
			}
		}
		g.Expect(messages).To(gomega.ContainElement(gomega.ContainSubstring(text)), "%s events on %v", reason, pods)
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(gomega.Succeed())
}
