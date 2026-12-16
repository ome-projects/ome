package snapshot

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/storage"
)

const (
	// OMENative's observed Pod identity labels are a wire boundary, not a
	// dependency on the controller's query or readiness implementation.
	labelManagedBy           = "ome.io/managed-by"
	managedByOMENative       = "OMENative"
	labelInstanceIncarnation = "ome.io/instance-incarnation"
	labelRunner              = "ome.io/runner"
	labelPodOrdinal          = "ome.io/pod-ordinal"

	// caScaleDownDisabledAnnotation is the operator-set cluster-autoscaler
	// annotation excluding a node from scale-down.
	caScaleDownDisabledAnnotation = "cluster-autoscaler.kubernetes.io/scale-down-disabled"
	// caToBeDeletedTaint is the taint the cluster-autoscaler places on a
	// node it is actively deleting.
	caToBeDeletedTaint = "ToBeDeletedByClusterAutoscaler"

	// DefragmentationFenceAnnotation marks a node that the TPU
	// defragmentation policy cordoned. Its value names the drain; Alfred
	// removes the cordon only from nodes that carry it.
	DefragmentationFenceAnnotation = "alfred.ome.io/cordoned-for-defragmentation"
	// HoldCordonAnnotation asks Alfred to leave a fenced node cordoned when
	// its drain ends.
	HoldCordonAnnotation = "alfred.ome.io/hold-cordon"

	// defaultWorkloadPriority is the alfred.ome.io/priority value assumed
	// when the annotation is absent or unparsable.
	defaultWorkloadPriority = 0.5
)

// DefaultTriggerConditions is the node-condition set that marks a node
// Unhealthy when no configuration overrides it.
var DefaultTriggerConditions = []string{"GpuUnhealthy"}

// Options configures a snapshot build. The zero value is usable: default
// trigger conditions, no preemptible labels, workloads movable by default.
type Options struct {
	// TriggerConditions are the node condition types that mark a node
	// Unhealthy (policies.nodeHealth.triggerConditions).
	TriggerConditions []string
	// NodeSuspicionWindow quarantines recently cleared failure conditions.
	// Zero uses DefaultNodeSuspicionWindow.
	NodeSuspicionWindow time.Duration
	// MaintenanceTriggers observe planned work separately from failure health.
	MaintenanceTriggers []config.MaintenanceTrigger
	// PreemptibleLabels are node-label keys whose presence (with any
	// value but "false") marks a node spot/preemptible.
	PreemptibleLabels []string
	// DefaultMovable is the cluster-wide movable default a workload
	// inherits when it carries no alfred.ome.io/movable annotation.
	DefaultMovable *bool
	// OMENativeExecutor is the structured executor capability observation.
	OMENativeExecutor OMENativeExecutorState
	// KueueReader lists Kueue's queues when a TPU pod names one. It must be
	// lossless (manager.GetAPIReader()), never Alfred's cache. Nil leaves
	// every queue unresolved.
	KueueReader client.Reader
	// GPUQuota also records the Kueue queue of GPU pods, so that Kueue's
	// queues are read when a GPU pod names one.
	GPUQuota bool
	// Now overrides the clock (tests); nil means time.Now.
	Now func() time.Time
}

func (o *Options) triggerConditions() []string {
	if len(o.TriggerConditions) == 0 {
		return DefaultTriggerConditions
	}
	return o.TriggerConditions
}

func (o *Options) defaultMovable() bool {
	if o.DefaultMovable == nil {
		return true
	}
	return *o.DefaultMovable
}

// WorkloadMovable is the effective mobility of a workload whose
// InferenceService carries annotations, by the rule the snapshot applies.
func (o *Options) WorkloadMovable(annotations map[string]string) bool {
	return movable(annotations, o.defaultMovable())
}

// movable is the workload's movable annotation when it parses, otherwise.
func movable(annotations map[string]string, otherwise bool) bool {
	if parsed, err := strconv.ParseBool(annotations[constants.AlfredMovableAnnotationKey]); err == nil {
		return parsed
	}
	return otherwise
}

func (o *Options) nodeSuspicionWindow() time.Duration {
	if o.NodeSuspicionWindow <= 0 {
		return DefaultNodeSuspicionWindow
	}
	return o.NodeSuspicionWindow
}

func (o *Options) now() time.Time {
	if o.Now == nil {
		return time.Now()
	}
	return o.Now()
}

// Build assembles a ClusterSnapshot from the cluster through a read-only
// client. It never writes, and it degrades per-object rather than failing
// wholesale wherever one broken object should not blind the caretaker (model
// resolution); only the core lists (nodes, pods, InferenceServices) are
// load-bearing enough to fail the build.
func Build(ctx context.Context, r client.Reader, opts Options) (*ClusterSnapshot, error) {
	s := &ClusterSnapshot{
		Timestamp:         opts.now(),
		Nodes:             map[string]*Node{},
		Workloads:         map[types.NamespacedName]*Workload{},
		Models:            map[ModelKey]*ModelAvailability{},
		OMENativeExecutor: opts.OMENativeExecutor,
	}
	// Every node uses the same instant, including quarantine expiry boundaries.
	opts.Now = func() time.Time { return s.Timestamp }

	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		s.Nodes[node.Name] = buildNode(node, &opts)
	}

	var podList corev1.PodList
	if err := r.List(ctx, &podList); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	// podEvidence retains nonterminal Pod identity until ISVCs and IRs are
	// indexed, so controller ownership can route malformed label evidence.
	var podEvidence []PodInfo
	for i := range podList.Items {
		pod := &podList.Items[i]
		ingestPod(s, pod, &podEvidence, &opts)
	}
	for _, n := range s.Nodes {
		n.FreeGPUs = n.TotalGPUs - n.AllocatedGPUs
		if n.FreeGPUs < 0 {
			// Overcommit cannot happen for extended resources; clamp
			// defensively so scoring never sees negative free capacity.
			n.FreeGPUs = 0
		}
	}
	sort.Slice(s.PendingPods, func(i, j int) bool {
		if s.PendingPods[i].Namespace != s.PendingPods[j].Namespace {
			return s.PendingPods[i].Namespace < s.PendingPods[j].Namespace
		}
		return s.PendingPods[i].Name < s.PendingPods[j].Name
	})

	var isvcList v1beta1.InferenceServiceList
	if err := r.List(ctx, &isvcList); err != nil {
		return nil, fmt.Errorf("list inferenceservices: %w", err)
	}
	var irList v1beta1.InferenceReplicaList
	irListErr := r.List(ctx, &irList)
	irIndex := indexInferenceReplicas(irList.Items)
	routedPods, ownerResolvedTargets := routeWorkloadPods(podEvidence, isvcList.Items, irIndex)
	projectOwnerResolvedNodeOccupancy(s.Nodes, ownerResolvedTargets)
	for i := range isvcList.Items {
		isvc := &isvcList.Items[i]
		key := types.NamespacedName{Namespace: isvc.Namespace, Name: isvc.Name}
		s.Workloads[key] = buildWorkload(isvc, routedPods[key], irIndex, irListErr, &opts)
	}

	resolveModels(ctx, r, s)
	attributePendingPools(s)
	s.WaitingGangs = waitingGangs(s)
	s.Kueue = observeKueue(ctx, opts.KueueReader, podEvidence, s.Workloads, gpuResources(s.Nodes))
	s.GPUQueuesRead = opts.GPUQuota
	return s, nil
}

func buildNode(node *corev1.Node, opts *Options) *Node {
	resource, total := NodeGPUAllocatable(node)
	n := &Node{
		Name:              node.Name,
		UID:               node.UID,
		Labels:            node.Labels,
		GPUPool:           GPUPoolForNode(node, resource),
		GPUResource:       resource,
		TotalGPUs:         total,
		Cordoned:          node.Spec.Unschedulable,
		ScaleDownDisabled: node.Annotations[caScaleDownDisabledAnnotation] == "true",

		DefragmentationFence: node.Annotations[DefragmentationFenceAnnotation],
		HoldCordon:           node.Annotations[HoldCordonAnnotation] == "true",
	}
	for _, taint := range node.Spec.Taints {
		if taint.Key == caToBeDeletedTaint {
			n.ScaleDownMarked = true
			break
		}
	}
	for _, taint := range node.Spec.Taints {
		if taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute {
			n.HardTaints = append(n.HardTaints, corev1.Taint{Key: taint.Key, Value: taint.Value, Effect: taint.Effect})
		}
	}
	n.NotReady = true
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue {
			n.NotReady = false
		}
	}
	for _, key := range opts.PreemptibleLabels {
		if value, ok := node.Labels[key]; ok && value != "false" {
			n.Preemptible = true
			break
		}
	}
	n.Health = observeNodeHealth(node.Status.Conditions, opts.triggerConditions(), opts.now(), opts.nodeSuspicionWindow())
	n.Maintenance = ObserveNodeMaintenance(node, opts.MaintenanceTriggers, opts.now())
	return n
}

// ingestPod routes one pod into node occupancy, workload grouping, and
// pending pressure as applicable.
func ingestPod(s *ClusterSnapshot, pod *corev1.Pod, podEvidence *[]PodInfo, opts *Options) {
	gpus := PodGPURequest(pod)
	isvcName := pod.Labels[constants.InferenceServicePodLabelKey]
	component := v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel])

	info := PodInfo{
		Namespace:   pod.Namespace,
		Name:        pod.Name,
		UID:         pod.UID,
		Node:        pod.Spec.NodeName,
		GPUs:        gpus,
		TPUs:        PodTPURequest(pod),
		Ready:       podIsReady(pod),
		Terminating: pod.DeletionTimestamp != nil,
		Component:   component,
		ManagedBy:   pod.Labels[labelManagedBy],
	}
	parseOMENativePodIdentity(&info, pod)
	if pod.Spec.Priority != nil {
		info.Priority = *pod.Spec.Priority
	}
	if info.HoldsAccelerators() && len(pod.Spec.NodeSelector) > 0 {
		info.NodeSelector = make(map[string]string, len(pod.Spec.NodeSelector))
		for k, v := range pod.Spec.NodeSelector {
			info.NodeSelector[k] = v
		}
	}
	if info.TPUs > 0 {
		info.TPUSliceProvisioned = pod.Annotations[constants.TPUSliceProvisioningAnnotationKey] == "true"
		if a := pod.Spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			info.RequiredNodeAffinity = a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.DeepCopy()
		}
	}
	if info.TPUs > 0 || (opts.GPUQuota && gpus > 0) {
		info.KueueQueue = pod.Labels[constants.KueueQueueLabelKey]
	}
	if info.HoldsAccelerators() {
		info.Tolerations = pod.Spec.Tolerations
		info.NeverPreempts = neverPreempts(pod)
	}
	if pod.Status.StartTime != nil {
		t := pod.Status.StartTime.Time
		info.StartTime = &t
	}
	if isvcName != "" {
		info.ISVC = types.NamespacedName{Namespace: pod.Namespace, Name: isvcName}
	}

	// Node occupancy: accelerator-holding pods only. GPU capacity counts only
	// GPU requests.
	if info.HoldsAccelerators() && podOccupiesNode(pod) {
		if node, ok := s.Nodes[pod.Spec.NodeName]; ok {
			node.AllocatedGPUs += gpus
			if info.Terminating {
				node.TerminatingGPUs += gpus
			}
			if isvcName != "" || info.ControllerOwnerValid || info.ManagedBy == managedByOMENative {
				node.OMEPods = append(node.OMEPods, info)
			} else {
				node.OtherOccupants = append(node.OtherOccupants, info)
			}
		}
	}

	// Retain every nonterminal Pod until owner-aware routing. This is transient
	// build evidence, not durable snapshot payload. Raw and LWS construction
	// filters back to scheduled Pods after routing.
	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		*podEvidence = append(*podEvidence, info)
	}

	// Pending pressure: unscheduled GPU demand.
	if gpus > 0 && pod.Spec.NodeName == "" && pod.Status.Phase == corev1.PodPending && pod.DeletionTimestamp == nil {
		s.PendingPods = append(s.PendingPods, PendingPod{
			Namespace:    pod.Namespace,
			Name:         pod.Name,
			ISVC:         info.ISVC,
			GPUsNeeded:   gpus,
			NodeSelector: pod.Spec.NodeSelector,
			PendingSince: pendingSince(pod),
			Virtual:      false,

			Component:          component,
			InstanceIndex:      info.InstanceIndex,
			InstanceIndexValid: info.InstanceIndexValid,
			NeverPreempts:      neverPreempts(pod),
			Tolerations:        pod.Spec.Tolerations,
			WaitsForRoom:       WaitsForRoom(pod),
			Priority:           info.Priority,
		})
		if a := pod.Spec.Affinity; a != nil && a.NodeAffinity != nil {
			s.PendingPods[len(s.PendingPods)-1].RequiredNodeAffinity = a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		}
	}
}

// gangSettle is how long a gang must have found no room before it counts as
// waiting. The scheduler may still place it in that time, for example once
// the pods of the Instance it replaces are gone.
const gangSettle = 15 * time.Second

// waitingGangs lists the gangs that wait for room: OMENative Instances of
// several pods whose every pod waits for room, for at least gangSettle. The
// time counts from the pods' scheduling condition, which a pod that was held
// by a gate keeps from its creation. A gang counts only when its Instance
// asks for exactly the pods that wait and its pods agree with its status, so
// a gang that is half placed, half deleted or between two incarnations does
// not. Nor does a gang whose workload is being deleted, has a migration in
// flight, or has migration state that cannot be read: its pending pods may
// be a replacement.
func waitingGangs(s *ClusterSnapshot) []WaitingGang {
	nodeGPUs := WholeNodeGPUs(s)
	gangs := map[string]*WaitingGang{}
	pods, out := map[string][]int64{}, map[string]bool{}
	for i := range s.PendingPods {
		p := &s.PendingPods[i]
		if p.Virtual || !p.InstanceIndexValid {
			continue
		}
		key := fmt.Sprintf("%s/%s/%d", p.ISVC, p.Component, p.InstanceIndex)
		g := gangs[key]
		if g == nil {
			g = &WaitingGang{Key: key, Workload: p.ISVC, Component: p.Component, Instance: p.InstanceIndex, GPUPool: p.GPUPool, Since: p.PendingSince, Priority: p.Priority}
			gangs[key] = g
		}
		g.Priority = min(g.Priority, p.Priority)
		if p.PendingSince.Before(g.Since) {
			g.Since = p.PendingSince
		}
		pods[key] = append(pods[key], p.GPUsNeeded)
		g.NeverPreempts = g.NeverPreempts || p.NeverPreempts
		rule := PodScheduling{NodeSelector: p.NodeSelector, RequiredNodeAffinity: p.RequiredNodeAffinity, Tolerations: p.Tolerations}
		if !slices.ContainsFunc(g.Scheduling, func(seen PodScheduling) bool { return reflect.DeepEqual(seen, rule) }) {
			g.Scheduling = append(g.Scheduling, rule)
		}
		if !p.WaitsForRoom || p.GPUPool != g.GPUPool {
			out[key] = true
		}
	}
	var waiting []WaitingGang
	for key, g := range gangs {
		w := s.Workloads[g.Workload]
		if out[key] || w == nil || !w.MigrationStateValid || len(w.ActiveMigrations) > 0 ||
			(w.ISVC != nil && w.ISVC.DeletionTimestamp != nil) {
			continue
		}
		inst := gangInstance(w, g)
		if inst == nil || !inst.ObservationValid || inst.Phase == v1beta1.OMENativeInstanceDeleting ||
			inst.DesiredPods < 2 || int(inst.DesiredPods) != len(pods[key]) {
			continue
		}
		if s.Timestamp.Sub(g.Since) < gangSettle {
			continue
		}
		if ir := w.Components[g.Component].IR; ir != nil && ir.Spec.TopologyKey != nil {
			g.TopologyKey = *ir.Spec.TopologyKey
		}
		g.Nodes = len(pods[key])
		if size := nodeGPUs[g.GPUPool]; g.GPUPool != "" && size > 0 {
			// A pod that asks for more than a node has waits for no room
			// that moves could make.
			if slices.Max(pods[key]) > size {
				continue
			}
			g.Nodes = nodesFor(pods[key], size)
		}
		waiting = append(waiting, *g)
	}
	sort.Slice(waiting, func(i, j int) bool { return waiting[i].Key < waiting[j].Key })
	return waiting
}

// nodesFor returns how many nodes of the size hold pods that ask for these
// GPUs, each pod whole on one node: the pods are placed largest first, each
// on the first node with room for it. No pod asks for more than the size.
func nodesFor(pods []int64, size int64) int {
	pods = slices.Clone(pods)
	slices.SortFunc(pods, func(a, b int64) int { return cmp.Compare(b, a) })
	var left []int64
	for _, gpus := range pods {
		i := slices.IndexFunc(left, func(room int64) bool { return room >= gpus })
		if i < 0 {
			i, left = len(left), append(left, size)
		}
		left[i] -= gpus
	}
	return len(left)
}

// neverPreempts reports whether the pod's preemption policy is Never.
func neverPreempts(pod *corev1.Pod) bool {
	return pod.Spec.PreemptionPolicy != nil && *pod.Spec.PreemptionPolicy == corev1.PreemptNever
}

// WholeNodeGPUs returns, per hardware pool, the GPU count of a whole node:
// the one most of the pool's nodes have, and the larger count on a tie.
func WholeNodeGPUs(s *ClusterSnapshot) map[string]int64 {
	counts := map[string]map[int64]int{}
	for _, n := range s.Nodes {
		if n.TotalGPUs == 0 {
			continue
		}
		if counts[n.GPUPool] == nil {
			counts[n.GPUPool] = map[int64]int{}
		}
		counts[n.GPUPool][n.TotalGPUs]++
	}
	common := map[string]int64{}
	for pool, sizes := range counts {
		for gpus, nodes := range sizes {
			if nodes > sizes[common[pool]] || (nodes == sizes[common[pool]] && gpus > common[pool]) {
				common[pool] = gpus
			}
		}
	}
	return common
}

// gangInstance returns the gang's Instance, or nil when the workload does
// not list it or a pod of it is bound to a node.
func gangInstance(w *Workload, g *WaitingGang) *Instance {
	comp := w.Components[g.Component]
	if comp == nil {
		return nil
	}
	for _, inst := range comp.Instances {
		if inst.Index != g.Instance {
			continue
		}
		if slices.ContainsFunc(inst.Pods, func(pod PodInfo) bool { return pod.Node != "" }) {
			return nil
		}
		return inst
	}
	return nil
}

// pendingSince prefers the PodScheduled=False transition time (when the
// scheduler first failed to place the pod) and falls back to creation time.
func pendingSince(pod *corev1.Pod) time.Time {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.Time
		}
	}
	return pod.CreationTimestamp.Time
}

func buildWorkload(
	isvc *v1beta1.InferenceService,
	pods map[v1beta1.ComponentType][]PodInfo,
	irIndex inferenceReplicaIndex,
	irListErr error,
	opts *Options,
) *Workload {
	w := &Workload{
		NamespacedName:      types.NamespacedName{Namespace: isvc.Namespace, Name: isvc.Name},
		ISVC:                isvc,
		Components:          map[v1beta1.ComponentType]*Component{},
		Movable:             opts.defaultMovable(),
		Priority:            defaultWorkloadPriority,
		MigrationStateValid: true,
	}
	applyWorkloadOverrides(w, isvc.Annotations)

	if isvc.Spec.Model != nil {
		kind := ModelKindClusterBaseModel
		if isvc.Spec.Model.Kind != nil && *isvc.Spec.Model.Kind != "" {
			kind = *isvc.Spec.Model.Kind
		}
		w.ModelKey = ModelKey{Kind: kind, Name: isvc.Spec.Model.Name}
		if kind == ModelKindBaseModel {
			w.ModelKey.Namespace = isvc.Namespace
		}
	}

	specComponents := workloadComponentSpecs(isvc)
	for _, sc := range specComponents {
		if !sc.present && len(pods[sc.ctype]) == 0 {
			continue
		}
		component := &Component{
			Type:             sc.ctype,
			DeploymentMode:   sc.mode,
			ObservationValid: true,
		}
		if sc.mode == constants.OMENative {
			component = buildOMENativeComponent(isvc, sc.ctype, pods[sc.ctype], irIndex, irListErr)
		} else {
			component.Instances = buildInstances(sc.mode, scheduledPods(pods[sc.ctype]))
		}
		w.Components[sc.ctype] = component
	}

	applyMigrationState(w, isvc)
	return w
}

func scheduledPods(pods []PodInfo) []PodInfo {
	result := make([]PodInfo, 0, len(pods))
	for _, pod := range pods {
		if pod.Node != "" {
			result = append(result, pod)
		}
	}
	return result
}

func parseOMENativePodIdentity(info *PodInfo, pod *corev1.Pod) {
	info.InstanceIndex, info.InstanceIndexPresent, info.InstanceIndexValid = parseInt32Identity(pod.Labels, constants.OMEInstanceIndexLabel, false)
	info.Incarnation, info.IncarnationPresent, info.IncarnationValid = parseInt64Identity(pod.Labels, labelInstanceIncarnation, true)
	rawRunner, runnerPresent := pod.Labels[labelRunner]
	info.Runner = v1beta1.RunnerName(rawRunner)
	info.RunnerPresent = runnerPresent
	switch info.Runner {
	case v1beta1.RunnerNameDefault, v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker:
		info.RunnerValid = runnerPresent
	}
	info.PodOrdinal, info.PodOrdinalPresent, info.PodOrdinalValid = parseInt32Identity(pod.Labels, labelPodOrdinal, false)

	for i := range pod.OwnerReferences {
		owner := &pod.OwnerReferences[i]
		if owner.Controller == nil || !*owner.Controller {
			continue
		}
		if info.ControllerOwnerPresent {
			info.ControllerOwnerValid = false
			return
		}
		info.ControllerOwnerPresent = true
		info.ControllerOwnerAPIVersion = owner.APIVersion
		info.ControllerOwnerKind = owner.Kind
		info.ControllerOwnerName = owner.Name
		info.ControllerOwnerUID = owner.UID
		info.ControllerOwnerValid = owner.APIVersion == v1beta1.SchemeGroupVersion.String() &&
			owner.Kind == "InferenceReplica" && owner.Name != "" && owner.UID != ""
	}
}

func parseInt32Identity(labels map[string]string, key string, positive bool) (int32, bool, bool) {
	raw, present := labels[key]
	if !present {
		return 0, false, false
	}
	value, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || value < 0 || (positive && value == 0) {
		return 0, true, false
	}
	return int32(value), true, true
}

func parseInt64Identity(labels map[string]string, key string, positive bool) (int64, bool, bool) {
	raw, present := labels[key]
	if !present {
		return 0, false, false
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 || (positive && value == 0) {
		return 0, true, false
	}
	return value, true, true
}

// buildInstances maps a component's pods onto Instances: one Instance per pod
// for RawDeployment (each replica moves alone), one atomic Instance holding
// every pod for multi-pod modes (the group must move together).
func buildInstances(mode constants.DeploymentModeType, pods []PodInfo) []*Instance {
	if len(pods) == 0 {
		return nil
	}
	sorted := make([]PodInfo, len(pods))
	copy(sorted, pods)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	if mode == constants.RawDeployment {
		instances := make([]*Instance, 0, len(sorted))
		for i, pod := range sorted {
			instances = append(instances, newInstance(int32(i), []PodInfo{pod}))
		}
		return instances
	}
	return []*Instance{newInstance(0, sorted)}
}

func newInstance(index int32, pods []PodInfo) *Instance {
	inst := &Instance{Index: index, Pods: pods, ObservationValid: true, NodesSet: map[string]int{}}
	for _, pod := range pods {
		inst.TotalGPUs += pod.GPUs
		inst.TotalTPUs += pod.TPUs
		if pod.Node != "" {
			inst.NodesSet[pod.Node]++
		}
		if pod.Ready {
			inst.ReadyPods++
		}
	}
	return inst
}

func applyWorkloadOverrides(w *Workload, annotations map[string]string) {
	w.Movable = movable(annotations, w.Movable)
	if value, ok := annotations[constants.AlfredPriorityAnnotationKey]; ok {
		if parsed, err := strconv.ParseFloat(value, 64); err == nil && parsed >= 0 && parsed <= 1 {
			w.Priority = parsed
		}
	}
	if value, ok := annotations[constants.AlfredCooldownMinutesAnnotationKey]; ok {
		if minutes, err := strconv.Atoi(value); err == nil && minutes >= 0 {
			d := time.Duration(minutes) * time.Minute
			w.CooldownOverride = &d
		}
	}
	w.TenantGroup = annotations[constants.AlfredTenantGroupAnnotationKey]
	w.SpotPolicy = annotations[constants.AlfredSpotPolicyAnnotationKey]
}

// applyMigrationState reconstructs cooldown and in-flight state from durable
// cluster state (request annotations + authoritative InferenceReplica status),
// so it survives Alfred leader failover by construction.
func applyMigrationState(w *Workload, isvc *v1beta1.InferenceService) {
	inFlight := map[string]InFlight{}
	pendingRequests := map[string]InFlight{}
	w.MigrationStateValid = true
	w.MigrationStateReason = ""

	for key, raw := range isvc.Annotations {
		if !strings.HasPrefix(key, migrationRequestAnnotationPrefix) {
			continue
		}
		uuid := strings.TrimPrefix(key, migrationRequestAnnotationPrefix)
		pending, err := parsePendingMigration(uuid, raw, w)
		if err != nil {
			// Malformed request annotations stay visible: any prefixed
			// write keeps the workload busy until the executor acknowledges
			// or rejects it.
			if w.MalformedRequests == nil {
				w.MalformedRequests = map[string]string{}
			}
			w.MalformedRequests[uuid] = migrationStateReasonRequestInvalid
			continue
		}
		inFlight[uuid] = pending
		pendingRequests[uuid] = pending
	}

	type migrationRow struct {
		component v1beta1.ComponentType
		status    *v1beta1.MigrationStatus
	}
	components := make([]v1beta1.ComponentType, 0, len(w.Components))
	for component := range w.Components {
		components = append(components, component)
	}
	sort.Slice(components, func(i, j int) bool { return components[i] < components[j] })
	var rows []migrationRow
	for _, component := range components {
		state := w.Components[component]
		if state == nil {
			continue
		}
		if state.IR == nil {
			if state.DeploymentMode == constants.OMENative {
				invalidateMigrationState(w, migrationStateReasonStatusInvalid)
			}
			continue
		}
		for i := range state.IR.Status.Migrations {
			rows = append(rows, migrationRow{component: component, status: &state.IR.Status.Migrations[i]})
		}
	}

	counts := map[string]int{}
	for _, row := range rows {
		if row.status.RequestUUID != "" {
			counts[row.status.RequestUUID]++
		}
	}
	for _, row := range rows {
		status := row.status
		delete(inFlight, status.RequestUUID)
		delete(w.MalformedRequests, status.RequestUUID)
		if status.RequestUUID == "" || counts[status.RequestUUID] != 1 || !validMigrationStatus(status) {
			invalidateMigrationState(w, migrationStateReasonStatusInvalid)
			continue
		}
		if status.Phase.Terminal() {
			at := MigrationEnd(*status)
			if w.LastMigration == nil || at.After(*w.LastMigration) {
				last := at
				w.LastMigration = &last
			}
			continue
		}
		source := currentMigrationInstance(w, row.component, status.SourceInstance)
		if source == nil {
			invalidateMigrationState(w, migrationStateReasonStatusInvalid)
			continue
		}
		if !source.ObservationValid {
			invalidateMigrationState(w, migrationStateReasonStatusInvalid)
		}
		requestedBy := ""
		var target *MigrationTarget
		if pending, ok := pendingRequests[status.RequestUUID]; ok &&
			pending.Component == row.component && pending.Instance == status.SourceInstance {
			requestedBy, target = pending.RequestedBy, pending.RequiredTarget
		}
		// The executor removes an accepted request, and keeps its target
		// on the record.
		if t := status.RequiredTarget; t != nil {
			target = &MigrationTarget{TopologyKey: t.TopologyKey, Values: t.Values}
		}
		inFlight[status.RequestUUID] = InFlight{
			UUID:        status.RequestUUID,
			Component:   row.component,
			Instance:    status.SourceInstance,
			FromNode:    status.FromNode,
			Phase:       status.Phase,
			RequestedAt: status.StartedAt.Time,
			RequestedBy: requestedBy,

			RequiredTarget: target,
			SurgeInstance:  status.SurgeInstance,
		}
	}

	if len(w.MalformedRequests) != 0 {
		invalidateMigrationState(w, migrationStateReasonRequestInvalid)
	}

	if len(inFlight) == 0 {
		return
	}
	w.ActiveMigrations = make([]InFlight, 0, len(inFlight))
	for _, f := range inFlight {
		w.ActiveMigrations = append(w.ActiveMigrations, f)
	}
	sort.Slice(w.ActiveMigrations, func(i, j int) bool { return w.ActiveMigrations[i].UUID < w.ActiveMigrations[j].UUID })
}

// resolveModels resolves availability for every model referenced by at least
// one workload. Failures are recorded per model, never fatal.
func resolveModels(ctx context.Context, r client.Reader, s *ClusterSnapshot) {
	for _, w := range s.Workloads {
		key := w.ModelKey
		if key.Zero() {
			continue
		}
		if _, done := s.Models[key]; done {
			continue
		}
		avail := &ModelAvailability{Key: key}
		s.Models[key] = avail

		var spec *v1beta1.BaseModelSpec
		switch key.Kind {
		case ModelKindBaseModel:
			var bm v1beta1.BaseModel
			if err := r.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: key.Name}, &bm); err != nil {
				avail.ResolveError = fmt.Sprintf("get basemodel: %v", err)
				continue
			}
			spec = &bm.Spec
		case ModelKindClusterBaseModel:
			var cbm v1beta1.ClusterBaseModel
			if err := r.Get(ctx, types.NamespacedName{Name: key.Name}, &cbm); err != nil {
				avail.ResolveError = fmt.Sprintf("get clusterbasemodel: %v", err)
				continue
			}
			spec = &cbm.Spec
		default:
			avail.ResolveError = fmt.Sprintf("unsupported model kind %q", key.Kind)
			continue
		}

		uri := ""
		if spec.Storage != nil && spec.Storage.StorageUri != nil {
			uri = *spec.Storage.StorageUri
		}
		if strings.HasPrefix(uri, storage.PVCStoragePrefix) {
			avail.Backend = BackendPVC
			resolvePVCAvailability(ctx, r, avail, key.Namespace, uri, s.Nodes)
			continue
		}
		avail.Backend = BackendPerNode
		avail.NodesReady = nodesReadyForModel(s.Nodes, key)
	}
}

// attributePendingPools attributes each pending pod's demand to a hardware
// pool: the pool is unambiguous when the pod's nodeSelector is satisfiable
// by exactly one pool's nodes. Ambiguous or unconstrained demand stays
// unattributed ("" — counted toward every pool by scoring). This is a
// documented heuristic; the candidate simulator, not the score, verifies
// real placements.
func attributePendingPools(s *ClusterSnapshot) {
	poolNodes := map[string][]*Node{}
	for _, n := range s.Nodes {
		if n.TotalGPUs > 0 {
			poolNodes[n.GPUPool] = append(poolNodes[n.GPUPool], n)
		}
	}
	if len(poolNodes) == 1 {
		for pool := range poolNodes {
			for i := range s.PendingPods {
				s.PendingPods[i].GPUPool = pool
			}
		}
		return
	}
	for i := range s.PendingPods {
		pending := &s.PendingPods[i]
		if len(pending.NodeSelector) == 0 && pending.RequiredNodeAffinity == nil {
			continue
		}
		var matches []string
		for pool, nodes := range poolNodes {
			for _, n := range nodes {
				if labelsSatisfy(n.Labels, pending.NodeSelector) && affinitySatisfied(n, pending.RequiredNodeAffinity) {
					matches = append(matches, pool)
					break
				}
			}
		}
		if len(matches) == 1 {
			pending.GPUPool = matches[0]
		}
	}
}

// affinitySatisfied reports whether the node matches the required node
// affinity. A nil affinity matches every node.
func affinitySatisfied(n *Node, affinity *corev1.NodeSelector) bool {
	if affinity == nil {
		return true
	}
	selector, err := nodeaffinity.NewNodeSelector(affinity)
	return err == nil && selector.Match(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: n.Name, Labels: n.Labels}})
}

func labelsSatisfy(labels, selector map[string]string) bool {
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}
