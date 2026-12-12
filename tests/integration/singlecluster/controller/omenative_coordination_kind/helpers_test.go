package omenative_coordination_kind

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
	"sigs.k8s.io/ome/tests/integration/kindfix"
	"sigs.k8s.io/ome/tests/integration/kindutil"
	"sigs.k8s.io/ome/tests/integration/util"
)

// =========================================================================
// Shared fixture and reader helpers
// =========================================================================

// The specs call the shared KIND helpers by these short names. Each name is
// the shared function itself, not a wrapper around it, so a failed assertion
// still points at the spec's own line.
var (
	applyFixture            = kindfix.ApplyFixture
	deferFixtureCleanup     = kindfix.DeferFixtureCleanup
	fakeServingPorts        = kindfix.FakeServingPorts
	freshISVC               = kindfix.FreshISVC
	freshInferenceReplica   = kindfix.FreshInferenceReplica
	expectIRStagedAt        = kindfix.ExpectIRStagedAt
	decodedInstanceStatuses = kindfix.DecodedInstanceStatuses
	migrationEntries        = kindfix.MigrationEntries
	podIsReady              = kindutil.PodIsReady
)

// =========================================================================
// Per-revision Service assertions
// =========================================================================

// listPerRevisionServices returns every Service in namespace tagged
// with the per-revision selector key `ome.io/revision-hash`.
func listPerRevisionServices(g gomega.Gomega, namespace string) []corev1.Service {
	svcs := &corev1.ServiceList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, svcs,
		client.InNamespace(namespace),
	)).To(gomega.Succeed())
	out := make([]corev1.Service, 0, len(svcs.Items))
	for _, s := range svcs.Items {
		if _, ok := s.Spec.Selector[query.LabelRevisionHash]; ok {
			out = append(out, s)
		}
	}
	return out
}

// =========================================================================
// EndpointSlice assertions
// =========================================================================

// readyEndpointCount returns how many Ready endpoints the EndpointSlices of
// one Service publish. kube-controller-manager builds the slices from the
// Service selector and the matching pods' readiness, so the count is the
// pods the Service routes to.
func readyEndpointCount(g gomega.Gomega, namespace, serviceName string) int {
	slices := &discoveryv1.EndpointSliceList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, slices,
		client.InNamespace(namespace),
		client.MatchingLabels{discoveryv1.LabelServiceName: serviceName},
	)).To(gomega.Succeed())
	ready := 0
	for i := range slices.Items {
		for _, endpoint := range slices.Items[i].Endpoints {
			if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
				ready++
			}
		}
	}
	return ready
}

// routedEndpointHoldManager is the managed-by label of the EndpointSlices
// the specs publish themselves; the in-tree endpoints controller leaves a
// slice of another manager alone.
const routedEndpointHoldManager = "kind-spec.example.com"

// routedEndpointHold builds an EndpointSlice of pod's per-revision routed
// Service, named name, that names pod as a Ready endpoint. The drain gate
// reads every slice of that Service and waits while any endpoint names the
// pod Ready; the slice the endpoints controller owns stops naming it as
// soon as the serving gate flips, so this one alone keeps the pod routed,
// and the step that waits on its drain open, until the spec deletes it.
// The Service is read off the pod's own labels.
func routedEndpointHold(g gomega.Gomega, name string, pod *corev1.Pod) *discoveryv1.EndpointSlice {
	owner := pod.Labels[constants.InferenceServicePodLabelKey]
	component := workloadtypes.ComponentType(pod.Labels[constants.OMEComponentLabel])
	service := query.RoutedServiceForPod(owner, component, pod)
	g.ExpectWithOffset(1, service).NotTo(gomega.BeEmpty(), "pod %s names no routed Service", pod.Name)
	g.ExpectWithOffset(1, pod.Status.PodIP).NotTo(gomega.BeEmpty(), "pod %s has no IP yet", pod.Name)
	ready := true
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: pod.Namespace,
			Labels: map[string]string{
				discoveryv1.LabelServiceName: service,
				discoveryv1.LabelManagedBy:   routedEndpointHoldManager,
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{pod.Status.PodIP},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef: &corev1.ObjectReference{
				Kind:      "Pod",
				Namespace: pod.Namespace,
				Name:      pod.Name,
				UID:       pod.UID,
			},
		}},
	}
}

// =========================================================================
// Coordination status assertions
// =========================================================================

// instanceStatuses returns the authoritative per-instance statuses for one
// ISVC Component from its InferenceReplica.
// Fails g (retryable inside Eventually) when the IR isn't present yet.
func instanceStatuses(g gomega.Gomega, namespace, isvcName string, component v1beta1.ComponentType) []v1beta1.OMENativeInstanceStatus {
	return kindfix.DecodedInstanceStatuses(g, kindfix.FreshInferenceReplica(g, namespace, isvcName, component))
}

// expectNoAttemptInFlight asserts a row of a Component whose roll a held
// revision stopped carries no attempt in flight: no operation, or the
// attempt the ladder disposed parked on the hold - an Update on the parked
// step at the held revision, its deadline parked and its wait naming the
// hold. A parked attempt is the roll's record of the attempt it stood
// behind, not an attempt the roll drives.
func expectNoAttemptInFlight(g gomega.Gomega, row v1beta1.OMENativeInstanceStatus, heldRevision string) {
	op := row.Operation
	if op == nil {
		return
	}
	g.ExpectWithOffset(1, op.Type).To(gomega.Equal(v1beta1.InstanceOperationUpdate),
		"instance %d: a held revision leaves at most its disposed attempt on the row, got %+v", row.Index, op)
	g.ExpectWithOffset(1, op.Step).To(gomega.Equal(workloadtypes.UpdateStepParked),
		"instance %d: an attempt is in flight at a held revision: %+v", row.Index, op)
	g.ExpectWithOffset(1, op.TargetRevision).To(gomega.Equal(heldRevision),
		"instance %d: the parked attempt must be the held revision's", row.Index)
	g.ExpectWithOffset(1, op.Deadline.IsZero()).To(gomega.BeTrue(),
		"instance %d: a parked attempt runs no clock, got deadline %s", row.Index, op.Deadline)
	g.ExpectWithOffset(1, op.Waiting).To(gomega.Equal(string(v1beta1.RolloutHoldGateHeld)),
		"instance %d: a parked attempt names the hold it stands behind", row.Index)
}

// findMigrationEntry returns the entry with requestUUID, or nil.
func findMigrationEntry(entries []v1beta1.MigrationStatus, requestUUID string) *v1beta1.MigrationStatus {
	for i := range entries {
		if entries[i].RequestUUID == requestUUID {
			return &entries[i]
		}
	}
	return nil
}

// expectBoundBySuiteScheduler asserts pod names the suite's scheduler and is
// bound. Under the gang scheduler the pod selects it by name (kube-scheduler
// skips pods naming another profile, so a bound pod went through the gang
// scheduler); with none installed the pod keeps the cluster default, which the
// API server back-fills as default-scheduler.
func expectBoundBySuiteScheduler(g gomega.Gomega, pod *corev1.Pod) {
	if name := kindfix.SchedulerName(); name != "" {
		g.Expect(pod.Spec.SchedulerName).To(gomega.Equal(name),
			"pod %s must select the suite's gang scheduler", pod.Name)
	} else {
		g.Expect(pod.Spec.SchedulerName).To(gomega.Or(gomega.BeEmpty(), gomega.Equal(corev1.DefaultSchedulerName)),
			"installing the PodGroup API must not opt pod %s into a missing custom scheduler", pod.Name)
	}
	g.Expect(pod.Spec.NodeName).NotTo(gomega.BeEmpty(), "pod %s must be bound", pod.Name)
}

// trafficForComponent returns the per-Component Traffic[] from the
// ISVC's component status, or nil when the entry is missing.
func trafficForComponent(isvc *v1beta1.InferenceService, component v1beta1.ComponentType) []v1beta1.ComponentTrafficTarget {
	if isvc.Status.Components == nil {
		return nil
	}
	cs, ok := isvc.Status.Components[component]
	if !ok {
		return nil
	}
	return cs.Traffic
}

// =========================================================================
// RetryBlock helpers
// =========================================================================

// Fast same-target update retry policy for KIND specs. The production
// chart ships minutes-scale windows; specs need seconds-scale ones so an
// exhaust-into-Held cycle fits the suite budget. The numeric consts
// mirror fastUpdateRetryLifecycleJSON — specs assert against them.
const (
	fastRetryMaxAttempts  = int32(2)
	fastRetryInitialDelay = 5 * time.Second
)

const fastUpdateRetryLifecycleJSON = `{"updateRetry":{"maxAttempts":2,"initialDelay":"5s","maxDelay":"20s","multiplier":2.0}}`

// The scoped stuck-pod grace drives RetryBlock's bad-image attempts through
// the failure path without shortening InstanceReadyTimeout for unrelated specs.
const fastUpdateRetryWithStuckPodGraceLifecycleJSON = `{"updateRetry":{"maxAttempts":2,"initialDelay":"5s","maxDelay":"20s","multiplier":2.0},"stuckPodGracePeriod":"60s"}`

// Fast deadline-disposition tuning: the fast updateRetry policy above
// plus a short stuck-pod grace (terminal kubelet waiting states escalate
// in seconds, not the production minutes) and a small relocation budget
// (lifecycle.autoMigrate.maxAttempts=2) so the disposition's relocation
// branch is enabled. The migration capacity caps come along so a
// relocation the disposition starts is admitted.
const fastDispositionLifecycleJSON = `{"updateRetry":{"maxAttempts":2,"initialDelay":"5s","maxDelay":"20s","multiplier":2.0},"stuckPodGracePeriod":"10s","autoMigrate":{"maxAttempts":2},"audit":{"maxInFlightMigrations":3,"maxMigrationsPerWindow":10,"window":"1h"}}`

// configureLifecycleConfig merges value over the suite-level
// inferenceservice-config ConfigMap's lifecycle key and registers a
// DeferCleanup that restores the prior state (removing the key when it
// was absent, which is the fail-safe default every other spec runs
// under: Held on first same-target failure, no fast escalation, no
// relocation budget). Merging — rather than replacing — keeps a spec
// that tunes one window running on the same requeue cadence and
// capacity caps as the rest of the suite; a spec that means to change a
// baseline key simply states it. The
// KIND manager wires the IR reconciler with ConfigCacheTTL=0 (never
// caches — see kindfix.StandardOMESetup), so the edit applies on the very
// next reconcile. The suite runs specs serially, so a per-spec ConfigMap
// patch cannot bleed into a concurrently running spec.
func configureLifecycleConfig(value string) {
	key := client.ObjectKey{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName}
	cm := &corev1.ConfigMap{}
	gomega.Expect(k8sClient.Get(suiteCtx, key, cm)).To(gomega.Succeed(), "read inferenceservice-config")
	prev, hadPrev := cm.Data[controllerconfig.LifecycleConfigName]

	setLifecycleKey := func(value string, remove bool) {
		gomega.Eventually(func(g gomega.Gomega) {
			fresh := &corev1.ConfigMap{}
			g.Expect(k8sClient.Get(suiteCtx, key, fresh)).To(gomega.Succeed())
			if fresh.Data == nil {
				fresh.Data = map[string]string{}
			}
			if remove {
				delete(fresh.Data, controllerconfig.LifecycleConfigName)
			} else {
				fresh.Data[controllerconfig.LifecycleConfigName] = value
			}
			g.Expect(k8sClient.Update(suiteCtx, fresh)).To(gomega.Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(gomega.Succeed(),
			"patch inferenceservice-config lifecycle key")
	}

	setLifecycleKey(mergeLifecycleJSON(prev, value), false)
	ginkgo.DeferCleanup(func() {
		setLifecycleKey(prev, !hadPrev)
	})
}

// mergeLifecycleJSON overlays the spec's lifecycle keys on the suite
// baseline, top level only — a block a spec states replaces the
// baseline's block of the same name wholesale.
func mergeLifecycleJSON(base, overlay string) string {
	merged := map[string]json.RawMessage{}
	if base != "" {
		gomega.Expect(json.Unmarshal([]byte(base), &merged)).To(gomega.Succeed(), "parse baseline lifecycle config")
	}
	spec := map[string]json.RawMessage{}
	gomega.Expect(json.Unmarshal([]byte(overlay), &spec)).To(gomega.Succeed(), "parse spec lifecycle config")
	for k, v := range spec {
		merged[k] = v
	}
	out, err := json.Marshal(merged)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "render merged lifecycle config")
	return string(out)
}

// configureFastUpdateRetry seeds the seconds-scale updateRetry policy.
func configureFastUpdateRetry() {
	configureLifecycleConfig(fastUpdateRetryLifecycleJSON)
}

// configureFastUpdateRetryWithStuckPodGrace seeds the seconds-scale updateRetry
// policy and a scoped stuck-pod grace for RetryBlock's bad-image failure path.
func configureFastUpdateRetryWithStuckPodGrace() {
	configureLifecycleConfig(fastUpdateRetryWithStuckPodGraceLifecycleJSON)
}

// configureFastDisposition seeds the seconds-scale updateRetry policy
// plus the short stuck-pod grace and the relocation budget the deadline
// disposition consumes.
func configureFastDisposition() {
	configureLifecycleConfig(fastDispositionLifecycleJSON)
}

// retryBlocks reads the per-target-revision RetryBlocks for one ISVC
// Component from its InferenceReplica (the sole status authority).
// Fails g (retryable inside Eventually) when the IR isn't present yet.
func retryBlocks(g gomega.Gomega, namespace, isvcName string, component v1beta1.ComponentType) []v1beta1.RetryBlock {
	return freshInferenceReplica(g, namespace, isvcName, component).Status.RetryBlocks
}

// findRetryBlock returns the block scoped to targetRevision, or nil.
func findRetryBlock(blocks []v1beta1.RetryBlock, targetRevision string) *v1beta1.RetryBlock {
	for i := range blocks {
		if blocks[i].TargetRevision == targetRevision {
			return &blocks[i]
		}
	}
	return nil
}

// =========================================================================
// Node scheduling helpers (deadline-disposition relocation specs)
// =========================================================================

// schedulableWorkerNodes returns the sorted names of every worker node
// (the control-plane node carries the default NoSchedule taint and is
// excluded by its role label). The suite cluster runs 2 workers, which
// relocation specs rely on: one to fail on, one to relocate to.
func schedulableWorkerNodes(g gomega.Gomega) []string {
	nodes := &corev1.NodeList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, nodes)).To(gomega.Succeed())
	var out []string
	for i := range nodes.Items {
		if _, cp := nodes.Items[i].Labels["node-role.kubernetes.io/control-plane"]; cp {
			continue
		}
		out = append(out, nodes.Items[i].Name)
	}
	sort.Strings(out)
	return out
}

// setNodeUnschedulable flips node.Spec.Unschedulable (kubectl cordon /
// uncordon). Cordoning only affects future scheduling; running pods
// stay put — relocation specs use it to force initial placement onto a
// chosen node, then uncordon so the rebuild has somewhere else to land.
func setNodeUnschedulable(name string, unschedulable bool) {
	gomega.Eventually(func(g gomega.Gomega) {
		node := &corev1.Node{}
		g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: name}, node)).To(gomega.Succeed())
		if node.Spec.Unschedulable == unschedulable {
			return
		}
		node.Spec.Unschedulable = unschedulable
		g.Expect(k8sClient.Update(suiteCtx, node)).To(gomega.Succeed())
	}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(gomega.Succeed(),
		"set node %s unschedulable=%v", name, unschedulable)
}

// cordonNode cordons name and registers an uncordon cleanup so a
// failing spec can never leave the shared cluster unschedulable.
func cordonNode(name string) {
	setNodeUnschedulable(name, true)
	ginkgo.DeferCleanup(func() { setNodeUnschedulable(name, false) })
}

// podExcludesHostname reports whether every required NodeAffinity term
// on pod carries a kubernetes.io/hostname NotIn[node] requirement — the
// relocation-directive overlay the renderer materializes from the
// AutoRecover ledger entries.
func podExcludesHostname(pod *corev1.Pod, node string) bool {
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil ||
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		return false
	}
	for _, term := range terms {
		matched := false
		for _, expr := range term.MatchExpressions {
			if expr.Key != "kubernetes.io/hostname" || expr.Operator != corev1.NodeSelectorOpNotIn {
				continue
			}
			for _, v := range expr.Values {
				if v == node {
					matched = true
					break
				}
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// withNodeScopedFailure fixtures c to fail readiness only on failNode
// (optionally only in pod failPod): fake-serving's FAIL_ON_NODE mode
// plus the NODE_NAME / POD_NAME fieldRefs it reads, plus the readiness
// probe that surfaces the 503 as ContainersReady=false. The pod then
// parks Running-but-unready on the failing node — no kubelet waiting
// reason, so the deadline disposition classifies it relocatable — and
// the identical revision converges Ready anywhere else.
func withNodeScopedFailure(c *corev1.Container, failNode, failPod string) {
	c.Env = append(c.Env,
		corev1.EnvVar{Name: "NODE_NAME", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"}}},
		corev1.EnvVar{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		corev1.EnvVar{Name: "FAIL_ON_NODE", Value: failNode},
	)
	if failPod != "" {
		c.Env = append(c.Env, corev1.EnvVar{Name: "FAIL_ON_POD", Value: failPod})
	}
	c.ReadinessProbe = fakeServingReadinessProbe()
}

// fakeServingReadinessProbe polls fake-serving's /healthz once a second. The
// fixture runtime carries no probe and these suites run no pod webhook, so
// without one the kubelet reports a pod Ready the moment its process starts;
// the probe is what makes a startup delay or a served 503 visible as NotReady.
func fakeServingReadinessProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path: "/healthz", Port: intstr.FromInt(8080),
		}},
		PeriodSeconds:    1,
		FailureThreshold: 2,
	}
}

// autoRecoverEntries filters the audit ledger to the AutoRecover
// relocation directives for one component.
func autoRecoverEntries(ledger auditLedgerShape, component string) []auditEntryShape {
	var out []auditEntryShape
	for _, e := range ledger.Entries {
		if e.Reason == "AutoRecover" && e.Component == component {
			out = append(out, e)
		}
	}
	return out
}

// =========================================================================
// Pod + ControllerRevision assertions
// =========================================================================

// listOMENativePods returns every OMENative-owned pod in namespace.
// Selector keys mirror what the production code uses (managed-by +
// inferenceservice).
// configuredClusterDomain is ingress.clusterDomain as the operator ConfigMap
// names it: the suffix of every peer address a rendered pod is given. The
// specs read it from there rather than assuming one.
func configuredClusterDomain(g gomega.Gomega) string {
	cm := &corev1.ConfigMap{}
	g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName}, cm)).To(gomega.Succeed())
	cfg := &controllerconfig.IngressConfig{}
	g.Expect(json.Unmarshal([]byte(cm.Data[controllerconfig.IngressConfigKeyName]), cfg)).To(gomega.Succeed())
	return cfg.ClusterDomain
}

func listOMENativePods(g gomega.Gomega, namespace, isvcName string) []corev1.Pod {
	pods := &corev1.PodList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, pods,
		client.InNamespace(namespace),
		client.MatchingLabels{
			util.LabelManagedByKey:                util.ManagedByOMENativeValue,
			constants.InferenceServicePodLabelKey: isvcName,
		},
	)).To(gomega.Succeed())
	return pods.Items
}

// listOMENativeCRs returns every ControllerRevision in namespace tagged
// with the OMENative managed-by label. Used by tests that assert on
// revision history alongside per-revision Service materialization.
func listOMENativeCRs(g gomega.Gomega, namespace string) []appsv1.ControllerRevision {
	crs := &appsv1.ControllerRevisionList{}
	g.ExpectWithOffset(1, k8sClient.List(suiteCtx, crs,
		client.InNamespace(namespace),
		client.MatchingLabels{util.LabelManagedByKey: util.ManagedByOMENativeValue},
	)).To(gomega.Succeed())
	return crs.Items
}

// =========================================================================
// Debug formatters
// =========================================================================

// describeTraffic renders a Traffic[] slice in compact form for
// assertion-failure messages.
func describeTraffic(t []v1beta1.ComponentTrafficTarget) string {
	if len(t) == 0 {
		return "(none)"
	}
	out := ""
	for _, e := range t {
		latest := ""
		if e.LatestRevision {
			latest = " (latest)"
		}
		out += fmt.Sprintf("\n  %s = %d%%%s", e.RevisionName, e.Percent, latest)
	}
	return out
}

// =========================================================================
// Fixture builders
// =========================================================================
// translateCoordGroupToV2 maps a single v1 RolloutCoordinationGroup (the
// operator-facing shape the specs in this suite still author for readability)
// into the v2 RolloutGroup list the controller now consumes. The v1
// types still exist as spec/status helpers, so the test literals keep
// compiling; this is the one central seam that retargets them to
// spec.rollout.groups[].
//
// The mapping is per-Policy and is intentionally lossy:
//   - BlueGreen     -> one v2 group with BlueGreen progression (Order, Soak carried).
//   - RollingUpdate -> one v2 group with RollingUpdate progression; pacing MaxSurge/
//     MaxUnavailable carry into GroupRollingUpdate, and RatioBalanced pacing becomes
//     a MaintainRatio guard (Tolerance from RatioTolerancePercent, default 5).
//   - Sequential    -> one single-Component v2 group per component in Order, each a
//     BlueGreen progression. The controller collapses that fan-out back to Sequential
//     semantics (group N completes before group N+1 begins).
//   - Independent   -> NO v2 group. A Component in no group rolls independently, which
//     is the v2 spelling of the old Independent policy.
func translateCoordGroupToV2(g v1beta1.RolloutCoordinationGroup) []v1beta1.RolloutGroup {
	switch g.Policy {
	case v1beta1.CoordinationPolicyBlueGreen:
		return []v1beta1.RolloutGroup{{
			Components: g.Components,
			BlueGreen:  &v1beta1.GroupBlueGreen{},
			Order:      g.Order,
			Soak:       g.Soak,
		}}

	case v1beta1.CoordinationPolicyRollingUpdate:
		ru := &v1beta1.GroupRollingUpdate{}
		var maintain *v1beta1.MaintainRatio
		if g.Pacing != nil {
			ru.MaxSurge = g.Pacing.MaxSurge
			ru.MaxUnavailable = g.Pacing.MaxUnavailable
			if g.Pacing.Type == v1beta1.CoordinationPacingRatioBalanced {
				tol := int32(5)
				if g.Pacing.RatioTolerancePercent != nil {
					tol = *g.Pacing.RatioTolerancePercent
				}
				maintain = &v1beta1.MaintainRatio{Tolerance: &tol}
			}
		}
		return []v1beta1.RolloutGroup{{
			Components:    g.Components,
			RollingUpdate: ru,
			Order:         g.Order,
			Soak:          g.Soak,
			MaintainRatio: maintain,
		}}

	case v1beta1.CoordinationPolicySequential:
		// Fan out into one single-Component group per component, in Order.
		// The controller collapses this back to Sequential semantics. Use
		// Order when present (Sequential requires it); fall back to
		// Components so a literal that omits Order still produces
		// deterministic groups.
		order := g.Order
		if len(order) == 0 {
			order = g.Components
		}
		out := make([]v1beta1.RolloutGroup, 0, len(order))
		for _, c := range order {
			out = append(out, v1beta1.RolloutGroup{
				Components: []v1beta1.ComponentType{c},
				BlueGreen:  &v1beta1.GroupBlueGreen{},
				Soak:       g.Soak,
			})
		}
		return out

	case v1beta1.CoordinationPolicyIndependent:
		// Independent has no v2 equivalent: a Component in no group rolls
		// independently. Emit nothing.
		return nil

	default:
		return nil
	}
}

// fixtureOptions is the functional-options shape for newCoordFixture.
// Defaults are tuned to "minimum viable OMENative ISVC the controller
// can reconcile to Ready" — single-replica engine + decoder, no router,
// no rolloutCoordination block. Specs opt into coordination groups,
// pacing, PD 3-way, etc. via the With* options.
type fixtureOptions struct {
	cbmName  string
	csrName  string
	isvcName string

	// Engine knobs.
	engineImage       string
	engineMinReplicas int
	startupDelaySec   int
	// readinessProbe attaches fake-serving's readiness probe to every
	// container the fixture renders (WithReadinessProbe).
	readinessProbe bool
	// engineStartupDelaySec delays only the engine's containers, so a spec
	// can make one side of a prefill/decode pair the slower one.
	engineStartupDelaySec int
	engineAnnots          map[string]string
	engineTopologyKey     string

	engineTopologySpread v1beta1.TopologySpreadPolicy
	// engineWorkerSize > 0 promotes the engine to a multi-pod gang
	// Instance: a Leader + N workers per Instance (total = N+1 pods).
	// Zero leaves the engine as single-pod (default).
	engineWorkerSize     int
	engineUpdateStrategy v1beta1.UpdateStrategyType

	// Decoder knobs (always present by default; opt out with WithoutDecoder).
	withoutDecoder        bool
	decoderImage          string
	decoderMinReplicas    int
	decoderRawMode        bool
	decoderWorkerSize     int
	decoderUpdateStrategy v1beta1.UpdateStrategyType
	// decoderStartupDelaySec delays only the decoder's containers, the
	// mirror of engineStartupDelaySec.
	decoderStartupDelaySec int

	// Encoder knobs (absent by default; opt in with WithEncoder).
	withEncoder        bool
	encoderMinReplicas int

	// Router knobs.
	withRouter           bool
	routerImage          string
	routerMinReplicas    int
	routerRawMode        bool
	routerUpdateStrategy v1beta1.UpdateStrategyType

	// Coordination knobs.
	coordGroups     []v1beta1.RolloutCoordinationGroup
	pairingProtocol string
	pausedGlobal    bool
	extraISVCAnns   map[string]string
}

// FixtureOption mutates fixtureOptions before the fixture is built.
type FixtureOption func(*fixtureOptions)

// --- Naming overrides -----------------------------------------------------

func WithCBMName(n string) FixtureOption  { return func(o *fixtureOptions) { o.cbmName = n } }
func WithCSRName(n string) FixtureOption  { return func(o *fixtureOptions) { o.csrName = n } }
func WithISVCName(n string) FixtureOption { return func(o *fixtureOptions) { o.isvcName = n } }

// --- Engine knobs ---------------------------------------------------------

// WithEngineImage overrides the engine container image. Defaults to a
// throwaway test image; tests asserting on image updates can set this
// to track a deliberate version.
func WithEngineImage(img string) FixtureOption {
	return func(o *fixtureOptions) { o.engineImage = img }
}

// WithStartupDelay makes every container in the fixture sleep n seconds before
// binding (fake-serving's STARTUP_DELAY_SEC) and attaches fake-serving's
// readiness probe, so each pod stays NotReady for the whole delay; without the
// probe the kubelet marks a probe-less pod Ready the moment it starts.
//
// For specs that assert on a TRANSIENT state — a two-entry Traffic[] window
// mid-bump, one Component rolled while the next is still on the old revision, a
// surge index that exists only until the source drains. fake-serving binds in
// milliseconds, so those windows can open and close inside a single sampler
// tick and the spec fails having never observed the state, even though the
// rollout behaved. Stretching the Ready transition widens the window past the
// poll interval.
//
// Costs wall-clock proportional to the delay on every pod the spec starts, so
// it is opt-in per spec rather than a fixture default.
func WithStartupDelay(n int) FixtureOption {
	return func(o *fixtureOptions) { o.startupDelaySec = n }
}

// WithReadinessProbe attaches fake-serving's readiness probe to every
// container the fixture renders, with no startup delay. The fixture
// runtime carries no probe, so the kubelet reports a probe-less pod Ready
// the moment its process starts: a container that exits at start is
// Ready for an instant, and the engine reads that instant as the
// attempt's success (a recreate promotes the Instance, a surge drains
// its source) before the crash shows. A spec that pushes a revision
// which crashes at start carries the probe, so its pod is never Ready
// and the crash is the attempt's own failure, the shape the spec claims.
func WithReadinessProbe() FixtureOption {
	return func(o *fixtureOptions) { o.readinessProbe = true }
}

// WithEngineStartupDelay is WithStartupDelay for the engine alone: the
// decoder and router bind at once, so the engine's replacement is reliably
// the last one Ready in a pairing transition. The engine's containers also
// get a readiness probe, which is what turns the delay into a NotReady window.
func WithEngineStartupDelay(n int) FixtureOption {
	return func(o *fixtureOptions) { o.engineStartupDelaySec = n }
}

// WithDecoderStartupDelay is WithStartupDelay for the decoder alone: the
// engine binds at once, so the decoder's replacement is reliably the last
// one Ready in a pairing transition. The decoder's containers also get a
// readiness probe, which is what turns the delay into a NotReady window.
func WithDecoderStartupDelay(n int) FixtureOption {
	return func(o *fixtureOptions) { o.decoderStartupDelaySec = n }
}

// WithEngineReplicas sets engine.MinReplicas. Defaults to 1.
func WithEngineReplicas(n int) FixtureOption {
	return func(o *fixtureOptions) { o.engineMinReplicas = n }
}

// WithEngineWorkerSize promotes the engine to multi-pod by declaring
// a Leader + Worker pair with Worker.Size=n. Each Instance materializes
// n+1 pods (1 leader at ordinal=0, n workers at ordinals 1..n). Used
// by tests that exercise multi-pod behaviour like rank-0 Service
// selector tightening.
func WithEngineWorkerSize(n int) FixtureOption {
	return func(o *fixtureOptions) { o.engineWorkerSize = n }
}

// WithEngineTopologyKey configures the topology domain used by multi-pod
// worker affinity and the corresponding PodGroup annotation.
func WithEngineTopologyKey(key string) FixtureOption {
	return func(o *fixtureOptions) { o.engineTopologyKey = key }
}

// WithEngineTopologySpread configures the gang spreading policy advertised
// on each engine Instance's PodGroup.
func WithEngineTopologySpread(p v1beta1.TopologySpreadPolicy) FixtureOption {
	return func(o *fixtureOptions) { o.engineTopologySpread = p }
}

// WithEngineUpdateStrategy sets Spec.Engine.Lifecycle.UpdateStrategy.Type.
// Use this to opt the engine into RecreatePod, InPlaceIfPossible, or
// InPlaceOnly — the default SurgeThenDrain leaves Lifecycle unset.
func WithEngineUpdateStrategy(t v1beta1.UpdateStrategyType) FixtureOption {
	return func(o *fixtureOptions) { o.engineUpdateStrategy = t }
}

// --- Decoder knobs --------------------------------------------------------

// WithoutDecoder drops the decoder Component. Useful for single-Component
// coordination groups (degenerate but allowed).
func WithoutDecoder() FixtureOption {
	return func(o *fixtureOptions) { o.withoutDecoder = true }
}

// WithDecoderImage overrides the decoder container image.
func WithDecoderImage(img string) FixtureOption {
	return func(o *fixtureOptions) { o.decoderImage = img }
}

// WithDecoderReplicas sets decoder.MinReplicas.
func WithDecoderReplicas(n int) FixtureOption {
	return func(o *fixtureOptions) { o.decoderMinReplicas = n }
}

// WithDecoderRawMode flips the decoder to RawDeployment mode. Used by
// mixed-mode coordination scenarios that need a non-OMENative peer.
func WithDecoderRawMode() FixtureOption {
	return func(o *fixtureOptions) { o.decoderRawMode = true }
}

// WithDecoderUpdateStrategy sets Spec.Decoder.Lifecycle.UpdateStrategy.Type.
func WithDecoderUpdateStrategy(t v1beta1.UpdateStrategyType) FixtureOption {
	return func(o *fixtureOptions) { o.decoderUpdateStrategy = t }
}

// --- Encoder knobs --------------------------------------------------------

// WithEncoder adds an encoder Component (OMENative, one pod per replica), the
// pod set that makes embeddings for the engine in an encoder-prefill-decode
// service.
func WithEncoder() FixtureOption {
	return func(o *fixtureOptions) { o.withEncoder = true }
}

// WithEncoderReplicas sets encoder.MinReplicas. Implies WithEncoder.
func WithEncoderReplicas(n int) FixtureOption {
	return func(o *fixtureOptions) {
		o.withEncoder = true
		o.encoderMinReplicas = n
	}
}

// --- Router knobs ---------------------------------------------------------

// WithRouter adds a router Component. Defaults to OMENative; combine
// with WithRouterRawMode for mixed mode.
func WithRouter() FixtureOption {
	return func(o *fixtureOptions) { o.withRouter = true }
}

// WithRouterReplicas sets router.MinReplicas.
func WithRouterReplicas(n int) FixtureOption {
	return func(o *fixtureOptions) {
		o.withRouter = true
		o.routerMinReplicas = n
	}
}

// WithRouterUpdateStrategy sets Spec.Router.Lifecycle.UpdateStrategy.Type.
// Implies WithRouter.
func WithRouterUpdateStrategy(t v1beta1.UpdateStrategyType) FixtureOption {
	return func(o *fixtureOptions) {
		o.withRouter = true
		o.routerUpdateStrategy = t
	}
}

// --- Coordination knobs ---------------------------------------------------

// WithCoordinationGroup appends one RolloutCoordinationGroup to
// spec.rolloutCoordination.groups[]. Combine multiple calls for tests
// covering 2+ groups in a single ISVC.
func WithCoordinationGroup(g v1beta1.RolloutCoordinationGroup) FixtureOption {
	return func(o *fixtureOptions) { o.coordGroups = append(o.coordGroups, g) }
}

// WithBlueGreenGroup is sugar for WithCoordinationGroup with a fully-formed
// BlueGreen group over the given Components. Pacing defaults apply.
func WithBlueGreenGroup(components ...v1beta1.ComponentType) FixtureOption {
	return WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
		Components: components,
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
	})
}

// WithRollingUpdateGroup is sugar for a RollingUpdate group.
func WithRollingUpdateGroup(components ...v1beta1.ComponentType) FixtureOption {
	return WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
		Components: components,
		Policy:     v1beta1.CoordinationPolicyRollingUpdate,
	})
}

// WithSequentialGroup is sugar for a Sequential group with order
// matching the listed components.
func WithSequentialGroup(order ...v1beta1.ComponentType) FixtureOption {
	return WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
		Components: order,
		Policy:     v1beta1.CoordinationPolicySequential,
		Order:      order,
	})
}

// WithPairingProtocol sets spec.rollout.pairingProtocol — the P/D
// wire-compatibility token that rides every engine/decoder revision. The
// Spec.Rollout block is materialized even when no coordination groups
// translate to v2 (the protocol alone is a valid rollout block).
func WithPairingProtocol(p string) FixtureOption {
	return func(o *fixtureOptions) { o.pairingProtocol = p }
}

// WithISVCAnnotation adds a key/value to the ISVC's top-level
// Annotations map. Used to test ome.io/* annotation handling at the
// ISVC level (vs. per-Component annotations like deploymentMode).
func WithISVCAnnotation(k, v string) FixtureOption {
	return func(o *fixtureOptions) {
		if o.extraISVCAnns == nil {
			o.extraISVCAnns = map[string]string{}
		}
		o.extraISVCAnns[k] = v
	}
}

// --- Fixture builder ------------------------------------------------------

// coordFixture is the shared KIND fixture (model, runtime, InferenceService)
// under the name the specs use.
type coordFixture = kindfix.Fixture

// newCoordFixture builds the three objects required to drive a
// coordination-aware OMENative ISVC through the reconcile loop. Does
// NOT apply them to the apiserver — caller chains Create + DeferCleanup
// so each spec can decide the apply order and any pre-create mutations.
//
// Defaults produce a 2-Component spec (engine + decoder, both
// OMENative) the suite's stock CBM-inspection fake accepts.
func newCoordFixture(namespace string, opts ...FixtureOption) *coordFixture {
	o := &fixtureOptions{
		isvcName:           "fixture-isvc",
		engineImage:        "fake-serving:v1",
		engineMinReplicas:  1,
		decoderMinReplicas: 1,
		encoderMinReplicas: 1,
		routerMinReplicas:  1,
	}
	for _, opt := range opts {
		opt(o)
	}
	// Default CBM/CSR names derive from the ISVC name so each test
	// gets unique cluster-scoped resources by default. A default shared
	// across Ordered tests would race DeferCleanup: the next test could
	// see the previous test's mid-delete CBM and reconcile would surface
	// "ClusterBaseModel not found". Tests that want explicit names use
	// WithCBMName / WithCSRName.
	if o.cbmName == "" {
		o.cbmName = o.isvcName + "-cbm"
	}
	if o.csrName == "" {
		o.csrName = o.isvcName + "-csr"
	}
	if o.decoderImage == "" {
		o.decoderImage = o.engineImage
	}
	if o.routerImage == "" {
		o.routerImage = o.engineImage
	}

	cbm := kindfix.StandardClusterBaseModel(o.cbmName, kindfix.StandardModelStorageURI)
	csr := kindfix.StandardClusterServingRuntime(o.csrName)

	// Engine. Minimum-viable spec with deploymentMode annotation only — no
	// lifecycle block and no explicit MinReplicas. These controller-only KIND
	// suites do not run admission webhooks; unset lifecycle policies are
	// resolved by the workload planner. Tests that need a non-default
	// strategy or policy can set it via an option or by editing the returned
	// ISVC before Create.
	engineAnnots := map[string]string{
		constants.DeploymentMode: string(constants.OMENative),
	}
	for k, v := range o.engineAnnots {
		engineAnnots[k] = v
	}
	engine := &v1beta1.EngineSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: engineAnnots,
		},
		PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
			Name:  "ome-container",
			Image: o.engineImage,
			Ports: fakeServingPorts(),
		}}},
	}
	if o.engineTopologyKey != "" {
		topologyKey := o.engineTopologyKey
		engine.TopologyKey = &topologyKey
	}
	if o.engineTopologySpread != "" {
		spread := o.engineTopologySpread
		engine.TopologySpread = &spread
	}
	if o.engineMinReplicas != 1 {
		mr := o.engineMinReplicas
		engine.ComponentExtensionSpec.MinReplicas = &mr
	}
	if o.engineWorkerSize > 0 {
		// Multi-pod gang. The fixture wires Leader + N workers per Instance;
		// the OMENative reconciler stamps `ome.io/pod-ordinal` on every pod
		// (leader=0, workers=1..Size).
		size := o.engineWorkerSize
		engine.Leader = &v1beta1.LeaderSpec{
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
				Name:  "ome-container",
				Image: o.engineImage,
				Ports: fakeServingPorts(),
			}}},
		}
		engine.Worker = &v1beta1.WorkerSpec{
			Size: &size,
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
				Name:  "ome-container",
				Image: o.engineImage,
				Ports: fakeServingPorts(),
			}}},
		}
	}
	if o.engineUpdateStrategy != "" {
		engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{Type: o.engineUpdateStrategy},
		}
	}

	wrapper := v1beta1testing.MakeInferenceService(o.isvcName, namespace).
		Model(o.cbmName).
		Runtime(o.csrName).
		DeploymentMode(constants.OMENative).
		Engine(engine)

	// ISVC-level annotations: pause + caller-supplied extras.
	if o.pausedGlobal {
		wrapper = wrapper.Annotation("ome.io/rollout-paused", "true")
	}
	for k, v := range o.extraISVCAnns {
		wrapper = wrapper.Annotation(k, v)
	}

	if !o.withoutDecoder {
		mode := string(constants.OMENative)
		if o.decoderRawMode {
			mode = string(constants.RawDeployment)
		}
		decoderExt := v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: mode},
		}
		if o.decoderMinReplicas != 1 {
			dmr := o.decoderMinReplicas
			decoderExt.MinReplicas = &dmr
		}
		decoder := &v1beta1.DecoderSpec{
			ComponentExtensionSpec: decoderExt,
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
				Name:  "ome-container",
				Image: o.decoderImage,
				Ports: fakeServingPorts(),
			}}},
		}
		if o.decoderWorkerSize > 0 {
			size := o.decoderWorkerSize
			decoder.Leader = &v1beta1.LeaderSpec{
				PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
					Name:  "ome-container",
					Image: o.decoderImage,
					Ports: fakeServingPorts(),
				}}},
			}
			decoder.Worker = &v1beta1.WorkerSpec{
				Size: &size,
				PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
					Name:  "ome-container",
					Image: o.decoderImage,
					Ports: fakeServingPorts(),
				}}},
			}
		}
		if o.decoderUpdateStrategy != "" {
			decoder.Lifecycle = &v1beta1.LifecycleSpec{
				UpdateStrategy: &v1beta1.UpdateStrategy{Type: o.decoderUpdateStrategy},
			}
		}
		wrapper = wrapper.Decoder(decoder)
	}

	if o.withEncoder {
		encoderExt := v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		}
		if o.encoderMinReplicas != 1 {
			emr := o.encoderMinReplicas
			encoderExt.MinReplicas = &emr
		}
		wrapper = wrapper.Encoder(&v1beta1.EncoderSpec{
			ComponentExtensionSpec: encoderExt,
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
				Name:  "ome-container",
				Image: o.engineImage,
				Ports: fakeServingPorts(),
			}}},
		})
	}

	if o.withRouter {
		mode := string(constants.OMENative)
		if o.routerRawMode {
			mode = string(constants.RawDeployment)
		}
		routerExt := v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: mode},
		}
		if o.routerMinReplicas != 1 {
			rmr := o.routerMinReplicas
			routerExt.MinReplicas = &rmr
		}
		router := &v1beta1.RouterSpec{
			ComponentExtensionSpec: routerExt,
			PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{
				Name:  "ome-container",
				Image: o.routerImage,
				Ports: fakeServingPorts(),
			}}},
		}
		if o.routerUpdateStrategy != "" {
			router.Lifecycle = &v1beta1.LifecycleSpec{
				UpdateStrategy: &v1beta1.UpdateStrategy{Type: o.routerUpdateStrategy},
			}
		}
		wrapper = wrapper.Router(router)
	}

	isvc := wrapper.Obj()
	if o.startupDelaySec > 0 {
		applyStartupDelay(isvc, o.startupDelaySec)
	}
	if o.engineStartupDelaySec > 0 {
		applyEngineStartupDelay(isvc, o.engineStartupDelaySec)
	}
	if o.readinessProbe {
		applyReadinessProbe(isvc)
	}
	if o.decoderStartupDelaySec > 0 {
		applyDecoderStartupDelay(isvc, o.decoderStartupDelaySec)
	}
	if len(o.coordGroups) > 0 {
		// Translate the operator-facing v1 coordination groups the specs
		// author into v2 spec.rollout.groups[]. Independent groups
		// translate to nothing (a Component in no group rolls independently),
		// so the resulting v2 list may be shorter than coordGroups — or empty,
		// in which case Spec.Rollout stays nil (no rollout block at all).
		var v2Groups []v1beta1.RolloutGroup
		for _, g := range o.coordGroups {
			v2Groups = append(v2Groups, translateCoordGroupToV2(g)...)
		}
		if len(v2Groups) > 0 {
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: v2Groups}
		}
	}
	if o.pairingProtocol != "" {
		if isvc.Spec.Rollout == nil {
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
		}
		protocol := o.pairingProtocol
		isvc.Spec.Rollout.PairingProtocol = &protocol
	}

	return &coordFixture{CBM: cbm, CSR: csr, ISVC: isvc}
}

// applyStartupDelay stamps STARTUP_DELAY_SEC and a readiness probe on every
// container the fixture renders — each Component and, for multi-pod shapes,
// both the leader and the worker pod specs, so a gang's members come up on
// the same clock. fake-serving sleeps before it binds, so the probe fails
// until the delay has elapsed and the pod stays NotReady for the whole window.
func applyStartupDelay(isvc *v1beta1.InferenceService, sec int) {
	val := strconv.Itoa(sec)
	eachFixturePodSpec(isvc, func(ps *v1beta1.PodSpec) {
		for i := range ps.Containers {
			ps.Containers[i].Env = append(ps.Containers[i].Env,
				corev1.EnvVar{Name: "STARTUP_DELAY_SEC", Value: val})
			ps.Containers[i].ReadinessProbe = fakeServingReadinessProbe()
		}
	})
}

// applyReadinessProbe attaches fake-serving's readiness probe to every
// container the fixture renders (WithReadinessProbe).
func applyReadinessProbe(isvc *v1beta1.InferenceService) {
	eachFixturePodSpec(isvc, func(ps *v1beta1.PodSpec) {
		for i := range ps.Containers {
			ps.Containers[i].ReadinessProbe = fakeServingReadinessProbe()
		}
	})
}

// eachFixturePodSpec calls fn on every pod spec the fixture renders: each
// Component and, for multi-pod shapes, the leader and the worker pod specs.
func eachFixturePodSpec(isvc *v1beta1.InferenceService, fn func(*v1beta1.PodSpec)) {
	if e := isvc.Spec.Engine; e != nil {
		fn(&e.PodSpec)
		if e.Leader != nil {
			fn(&e.Leader.PodSpec)
		}
		if e.Worker != nil {
			fn(&e.Worker.PodSpec)
		}
	}
	if d := isvc.Spec.Decoder; d != nil {
		fn(&d.PodSpec)
		if d.Leader != nil {
			fn(&d.Leader.PodSpec)
		}
		if d.Worker != nil {
			fn(&d.Worker.PodSpec)
		}
	}
	if e := isvc.Spec.Encoder; e != nil {
		fn(&e.PodSpec)
	}
	if r := isvc.Spec.Router; r != nil {
		fn(&r.PodSpec)
	}
}

// applyEngineStartupDelay stamps STARTUP_DELAY_SEC and a readiness probe on
// the engine's containers only (single-pod, leader and worker shapes alike).
// fake-serving sleeps before it binds, so the probe fails until the delay has
// elapsed and the pod stays NotReady for the whole window.
func applyEngineStartupDelay(isvc *v1beta1.InferenceService, sec int) {
	e := isvc.Spec.Engine
	if e == nil {
		return
	}
	val := strconv.Itoa(sec)
	stamp := func(ps *v1beta1.PodSpec) {
		if ps == nil {
			return
		}
		for i := range ps.Containers {
			ps.Containers[i].Env = append(ps.Containers[i].Env,
				corev1.EnvVar{Name: "STARTUP_DELAY_SEC", Value: val})
			ps.Containers[i].ReadinessProbe = fakeServingReadinessProbe()
		}
	}
	stamp(&e.PodSpec)
	if e.Leader != nil {
		stamp(&e.Leader.PodSpec)
	}
	if e.Worker != nil {
		stamp(&e.Worker.PodSpec)
	}
}

// applyDecoderStartupDelay stamps STARTUP_DELAY_SEC and a readiness probe on
// the decoder's containers only (single-pod, leader and worker shapes alike).
func applyDecoderStartupDelay(isvc *v1beta1.InferenceService, sec int) {
	d := isvc.Spec.Decoder
	if d == nil {
		return
	}
	val := strconv.Itoa(sec)
	stamp := func(ps *v1beta1.PodSpec) {
		if ps == nil {
			return
		}
		for i := range ps.Containers {
			ps.Containers[i].Env = append(ps.Containers[i].Env,
				corev1.EnvVar{Name: "STARTUP_DELAY_SEC", Value: val})
			ps.Containers[i].ReadinessProbe = fakeServingReadinessProbe()
		}
	}
	stamp(&d.PodSpec)
	if d.Leader != nil {
		stamp(&d.Leader.PodSpec)
	}
	if d.Worker != nil {
		stamp(&d.Worker.PodSpec)
	}
}
