package inferencereplica

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/runtimeinheritance"
)

// irKind is the InferenceReplica Kind as it appears in owner references
// and in the owner-kind label of a provisioned TPU slice.
const irKind = "InferenceReplica"

// perRevisionServiceInfix is the segment PerRevisionServiceName inserts
// between the <namePrefix>-<component> prefix and the revision hash suffix
// (`<namePrefix>-<component>-rev-<hash>`). The EndpointSlice mapper strips
// it to recover the role; the InferenceService owns the per-revision
// Services, so their owner reference does not name a replica.
const perRevisionServiceInfix = "-rev-"

// headlessServiceSuffix is the trailing segment of the per-Component
// headless Service name (`<namePrefix>-<component>-headless`).
const headlessServiceSuffix = "-headless"

// podGroupPredicate ignores gang-scheduler status churn while preserving
// changes that can affect reconciliation or complete terminal cleanup.
func podGroupPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return true
			}
			return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				!equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				!equality.Semantic.DeepEqual(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) ||
				!equality.Semantic.DeepEqual(e.ObjectOld.GetOwnerReferences(), e.ObjectNew.GetOwnerReferences()) ||
				!equality.Semantic.DeepEqual(e.ObjectOld.GetFinalizers(), e.ObjectNew.GetFinalizers()) ||
				!equality.Semantic.DeepEqual(e.ObjectOld.GetDeletionTimestamp(), e.ObjectNew.GetDeletionTimestamp()) ||
				podGroupVerdictChanged(e.ObjectOld, e.ObjectNew)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// podGroupVerdictChanged reports whether a status update carries the one
// reading an Instance acts on: the gang scheduler's phase, which is what
// says a group has to be rebuilt. Everything else on the status is
// running member tallies nothing consults, and admitting those would
// wake the owner on every member transition.
func podGroupVerdictChanged(oldObj, newObj client.Object) bool {
	before, okOld := oldObj.(*schedulingv1alpha1.PodGroup)
	after, okNew := newObj.(*schedulingv1alpha1.PodGroup)
	if !okOld || !okNew {
		return false
	}
	return before.Status.Phase != after.Status.Phase
}

// endpointSliceToIR maps an EndpointSlice event onto the InferenceReplica
// whose drain Service the slice belongs to. A Service this controller
// created names the replica as its controller owner, which is authoritative
// for every naming form; the owner is matched by group and kind, so a
// same-kind owner from another API group does not count. Per-revision
// Services are owned by the InferenceService instead: the name parse yields
// the role, and the owning service resolves the role's replica, projected
// or referenced. Without a readable owner the parse alone names the
// projected replica (`<namePrefix>-<component>`). Slices of any other
// Service map to nothing.
func (r *Reconciler) endpointSliceToIR(ctx context.Context, obj client.Object) []reconcile.Request {
	slice, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok {
		return nil
	}
	serviceName := slice.Labels[discoveryv1.LabelServiceName]
	if serviceName == "" {
		return nil
	}
	var owner *metav1.OwnerReference
	svc := &corev1.Service{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: slice.Namespace, Name: serviceName}, svc); err == nil {
		owner = metav1.GetControllerOf(svc)
	}
	if owner != nil && schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).GroupKind() == irGVK.GroupKind() {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: slice.Namespace, Name: owner.Name}}}
	}
	namePrefix, component, ok := drainServiceRole(serviceName)
	if !ok {
		return nil
	}
	if owner != nil && schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).GroupKind() == isvcGVK.GroupKind() {
		isvc := &v1beta1.InferenceService{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: slice.Namespace, Name: owner.Name}, isvc); err == nil {
			return []reconcile.Request{{NamespacedName: irprojector.RoleReplicaKey(isvc, component)}}
		}
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: slice.Namespace, Name: irprojector.InferenceReplicaName(namePrefix, component)}}}
}

// replicasOnNode names the replicas with a pod bound to the Node that was
// deleted, so the pass that reads those pods as gone and rebuilds their
// Instances runs now rather than at the next pod event. The pods are read
// through the cache under the node-name index.
func (r *Reconciler) replicasOnNode(ctx context.Context, obj client.Object) []reconcile.Request {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil
	}
	pods, err := query.PodsOnNode(ctx, r.Client, node.Name)
	if err != nil {
		r.Log.V(1).Info("pods on the deleted node unreadable; its replicas wait for the next pod event", "node", node.Name, "error", err.Error())
		return nil
	}
	seen := sets.New[types.NamespacedName]()
	var requests []reconcile.Request
	for _, pod := range pods {
		owner := metav1.GetControllerOf(pod)
		if owner == nil || schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).GroupKind() != irGVK.GroupKind() {
			continue
		}
		key := types.NamespacedName{Namespace: pod.Namespace, Name: owner.Name}
		if seen.Has(key) {
			continue
		}
		seen.Insert(key)
		requests = append(requests, reconcile.Request{NamespacedName: key})
	}
	return requests
}

// nodeDeletePredicate passes a Node's deletion and nothing else: a Node's
// other transitions reach the pods through the node lifecycle controller,
// and the pod watch carries them.
func nodeDeletePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
	}
}

// drainServiceRole parses an OMENative drain Service name into the name
// prefix and the component it serves, or ok=false when the name isn't a
// recognized OMENative drain Service.
//
// Two shapes are recognized (query.HeadlessServiceName /
// query.PerRevisionServiceName):
//   - `<namePrefix>-<component>-headless`
//   - `<namePrefix>-<component>-rev-<hash>`
//
// The name prefix is the InferenceService name for a projected replica and
// the replica's own name for a standalone one, so the pair names the
// projected replica (irprojector.InferenceReplicaName) unless the Service's
// owner says otherwise. The `-<component>` suffix is matched against the
// known component-type set so an arbitrary `-headless` Service doesn't
// masquerade as OMENative-owned.
func drainServiceRole(name string) (string, v1beta1.ComponentType, bool) {
	if name == "" {
		return "", "", false
	}
	var prefix string
	switch {
	case strings.HasSuffix(name, headlessServiceSuffix):
		prefix = strings.TrimSuffix(name, headlessServiceSuffix)
	case strings.Contains(name, perRevisionServiceInfix):
		// Revision hashes are hex (no `-rev-` token) while a name prefix
		// may contain one, so the LAST occurrence bounds the
		// <namePrefix>-<component> prefix. The component-suffix match
		// below rejects any false positive.
		prefix = name[:strings.LastIndex(name, perRevisionServiceInfix)]
	default:
		return "", "", false
	}
	for _, component := range v1beta1.RoleTypes() {
		suffix := "-" + string(component)
		if !strings.HasSuffix(prefix, suffix) {
			continue
		}
		namePrefix := strings.TrimSuffix(prefix, suffix)
		if namePrefix == "" {
			return "", "", false
		}
		return namePrefix, component, true
	}
	return "", "", false
}

// tpuSliceToIR maps a TPU slice event to the InferenceReplica the slice was
// provisioned for.
func (r *Reconciler) tpuSliceToIR(_ context.Context, obj client.Object) []reconcile.Request {
	if r.TPUSliceProvisioning == nil || obj.GetLabels()[r.TPUSliceProvisioning.Slice.OwnerKindLabel] != irKind {
		return nil
	}
	owner, ok := sliceprovision.OwnerOf(obj)
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: owner}}
}

// tpuSliceEventHandler enqueues what tpuSliceToIR maps a slice event to. It
// also times the provisioning of the slices the controller created, and
// counts every provisioned slice the API server removes.
func (r *Reconciler) tpuSliceEventHandler() handler.EventHandler {
	h := tpuSliceEvents{EventHandler: handler.EnqueueRequestsFromMapFunc(r.tpuSliceToIR)}
	if r.TPUSliceProvisioning != nil {
		h.readyStates = r.TPUSliceProvisioning.Slice.ReadyStates
	}
	return h
}

type tpuSliceEvents struct {
	handler.EventHandler
	readyStates []string
}

func (h tpuSliceEvents) Create(ctx context.Context, evt event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	sliceprovision.ObserveReady(evt.Object, h.readyStates)
	h.EventHandler.Create(ctx, evt, q)
}

func (h tpuSliceEvents) Update(ctx context.Context, evt event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	sliceprovision.ObserveReady(evt.ObjectNew, h.readyStates)
	h.EventHandler.Update(ctx, evt, q)
}

func (h tpuSliceEvents) Delete(ctx context.Context, evt event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	sliceprovision.ObserveDeleted(evt.Object)
	h.EventHandler.Delete(ctx, evt, q)
}

// managedByOMENativePredicate keeps the pod watch to OMENative-managed
// pods only (`ome.io/managed-by=OMENative`), so non-OMENative pod churn
// in shared namespaces doesn't wake the handler.
//
// On Update it ADDITIONALLY drops events that don't touch any field the
// IR reconcile reacts to. At thousands of pods per cluster the kubelet emits a
// continuous stream of status heartbeats (timestamps, observedGeneration,
// resource metrics) whose only effect is bumping ResourceVersion;
// forwarding those produces a self-sustaining reconcile flood.
// ResourceVersionChangedPredicate can't help — RV always changes
// — so podReconcileRelevantChanged does a real field comparison.
// Create / Delete still always enqueue (they move the expectations
// counter and must reach the handler).
func managedByOMENativePredicate() predicate.Predicate {
	managed := func(obj client.Object) bool {
		return obj.GetLabels()[query.LabelManagedBy] == query.ManagedByOMENative
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return managed(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return managed(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return managed(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			// Honor the managed-by gate on the new object first; if the
			// label was just stripped (old managed, new not) we still want
			// the transition to reach the handler so it can react.
			if !managed(e.ObjectNew) && !managed(e.ObjectOld) {
				return false
			}
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				// Not a Pod pair (shouldn't happen on a Pod watch) — fail
				// open and enqueue rather than silently swallow.
				return true
			}
			return podReconcileRelevantChanged(oldPod, newPod)
		},
	}
}

// podReconcileRelevantChanged reports whether an old→new Pod transition
// touched any field the IR reconcile / workload dispatcher actually reads:
//
//   - Status.Phase — Instance phase aggregation.
//   - ContainersReady condition — CountReadyPods / AllPodsRuntimeReady.
//   - PodReady condition — the bar every path stamps Ready on
//     (query.PodSetPromotable) and half of the serving count
//     (CountServingPods). Kubelet folds the serving gate into it in a
//     status write that touches nothing else, so without this the promote
//     waits for the next poll instead of the observation; the node
//     lifecycle controller revokes it on a lost node the same way.
//   - ome.io/serving condition — CountServingPods / RatioBalanced gate.
//   - ContainerStatuses / InitContainerStatuses — terminal-failure
//     detection (CrashLoopBackOff / ImagePullBackOff escalation).
//   - DeletionTimestamp — drain / recreate ordering.
//   - Spec.SchedulingGates (via types.PodAdmissionGated) — drives the
//     edge-triggered InstanceReadyTimeout park/restart on Kueue gate-exit
//     (a gate-removal update changes only SchedulingGates, Phase stays
//     Pending, so without this it would be dropped).
//   - Spec.NodeName — feeds the current scheduling and placement
//     observation (a scheduler bind sets NodeName with Phase still Pending).
//   - OwnerReferences — enqueueOwner target.
//   - The OMENative routing labels (managed-by, isvc, component,
//     instance-index, revision-hash) the handler keys the expectations
//     cache and per-revision convergence on.
//
// Heartbeat-only updates (timestamps, hostIP/podIP refresh, resource
// metrics, observedGeneration) leave all of these untouched and are
// dropped. A miss only ever delays a reconcile until the next genuine
// change or the periodic resync, never drops state permanently.
func podReconcileRelevantChanged(oldPod, newPod *corev1.Pod) bool {
	if oldPod == nil || newPod == nil {
		return true
	}
	if oldPod.Status.Phase != newPod.Status.Phase {
		return true
	}
	if (oldPod.DeletionTimestamp == nil) != (newPod.DeletionTimestamp == nil) {
		return true
	}
	if workloadtypes.PodAdmissionGated(oldPod) != workloadtypes.PodAdmissionGated(newPod) {
		return true
	}
	if oldPod.Spec.NodeName != newPod.Spec.NodeName {
		return true
	}
	if podreadiness.IsContainersReady(oldPod) != podreadiness.IsContainersReady(newPod) {
		return true
	}
	if podreadiness.IsPodReady(oldPod) != podreadiness.IsPodReady(newPod) {
		return true
	}
	if podreadiness.IsServing(oldPod) != podreadiness.IsServing(newPod) {
		return true
	}
	if containerStatusesRelevantChanged(oldPod.Status.ContainerStatuses, newPod.Status.ContainerStatuses) {
		return true
	}
	if containerStatusesRelevantChanged(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses) {
		return true
	}
	if !equality.Semantic.DeepEqual(oldPod.OwnerReferences, newPod.OwnerReferences) {
		return true
	}
	return routingLabelsChanged(oldPod, newPod)
}

// containerStatusesRelevantChanged compares the fields whose change alone
// starts a replica pass: the container name, the image, the waiting reason
// and message, and the exit code, reason and message of the current and
// the last termination. RestartCount, per-container Ready, Started, the
// state timestamps, Resources and the image and container ids are not
// compared. The readers of the first four (the in-place transition record,
// the crash-loop, never-ran and restart-after-Ready readings, the canary's
// crash reading) run on a pass that a compared field, a pod condition or a
// requeue cadence starts, so a change in one of them alone waits for that
// pass. A container added, removed or renamed always starts a pass.
func containerStatusesRelevantChanged(oldCS, newCS []corev1.ContainerStatus) bool {
	if len(oldCS) != len(newCS) {
		return true
	}
	oldByName := make(map[string]*corev1.ContainerStatus, len(oldCS))
	for i := range oldCS {
		oldByName[oldCS[i].Name] = &oldCS[i]
	}
	for i := range newCS {
		n := &newCS[i]
		o, ok := oldByName[n.Name]
		if !ok {
			return true
		}
		if o.Image != n.Image {
			return true
		}
		if waitingRelevantChanged(o.State.Waiting, n.State.Waiting) {
			return true
		}
		if terminatedRelevantChanged(o.State.Terminated, n.State.Terminated) {
			return true
		}
		if terminatedRelevantChanged(o.LastTerminationState.Terminated, n.LastTerminationState.Terminated) {
			return true
		}
	}
	return false
}

// waitingRelevantChanged compares the Waiting fields the escalator reads.
// Both feed the terminal-state classification (types.IsTerminalWaiting): a
// CreateContainerError whose message moves from a create still running to
// one the runtime refused must wake the reconcile. Message also fills the
// LastFailure diagnostic record.
func waitingRelevantChanged(a, b *corev1.ContainerStateWaiting) bool {
	if (a == nil) != (b == nil) {
		return true
	}
	if a == nil {
		return false
	}
	return a.Reason != b.Reason || a.Message != b.Message
}

// terminatedRelevantChanged compares the Terminated fields the failure
// extractor reads (ExitCode + Reason + Message). StartedAt/FinishedAt and
// the signal/containerID are intentionally ignored.
func terminatedRelevantChanged(a, b *corev1.ContainerStateTerminated) bool {
	if (a == nil) != (b == nil) {
		return true
	}
	if a == nil {
		return false
	}
	return a.ExitCode != b.ExitCode || a.Reason != b.Reason || a.Message != b.Message
}

// routingLabelsChanged compares only the OMENative labels the handler
// routes / keys on. Comparing the full label map would re-flood on
// orthogonal label churn (e.g. a node-selector relabel) the reconcile
// doesn't care about.
func routingLabelsChanged(oldPod, newPod *corev1.Pod) bool {
	for _, k := range routingLabelKeys {
		if oldPod.Labels[k] != newPod.Labels[k] {
			return true
		}
	}
	return false
}

// routingLabelKeys are the labels podReconcileRelevantChanged diffs — the
// tuple workloadKeyFromPod / enqueueOwner / per-revision convergence read.
var routingLabelKeys = []string{
	query.LabelManagedBy,
	constants.InferenceServicePodLabelKey,
	constants.OMEComponentLabel,
	query.LabelInstanceIdx,
	query.LabelRevisionHash,
}

// newPodEventHandler returns an EventHandler that updates the
// Expectations cache on pod adds/deletes BEFORE enqueueing the owning
// InferenceReplica. The order matters: if the enqueue fired first the
// next reconcile could read a stale expectation entry and stay parked
// behind the create/delete gate until the 2-minute TTL.
//
// The IR controller owns this handler because it dispatches the
// workload pipeline (ops.surgeUpdate / recreateUpdate / Migrate) whose
// destructive steps gate on ExpectationsCache().Satisfied(); without an
// observer feeding the SAME cache the dispatcher reads, those gates only
// release on the TTL and every surge/recreate stalls (Instance pinned at
// Phase=Updating, readyReplicas=0).
func newPodEventHandler(exp *workloadtypes.Expectations) handler.EventHandler {
	return &podEventHandler{expectations: exp}
}

type podEventHandler struct {
	expectations *workloadtypes.Expectations
}

func (h *podEventHandler) Create(ctx context.Context, evt event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	pod, ok := evt.Object.(*corev1.Pod)
	if !ok {
		return
	}
	h.observe(pod, true)
	h.enqueueOwner(pod, q)
}

func (h *podEventHandler) Update(ctx context.Context, evt event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// Update events don't move the expectations counter (creates/deletes
	// do). Still enqueue so per-pod transitions like ContainersReady=True
	// and serving-gate flips drive the owning IR reconcile forward.
	if pod, ok := evt.ObjectNew.(*corev1.Pod); ok {
		h.enqueueOwner(pod, q)
	}
}

func (h *podEventHandler) Delete(ctx context.Context, evt event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	pod, ok := evt.Object.(*corev1.Pod)
	if !ok {
		return
	}
	h.observe(pod, false)
	h.enqueueOwner(pod, q)
}

func (h *podEventHandler) Generic(ctx context.Context, evt event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if pod, ok := evt.Object.(*corev1.Pod); ok {
		h.enqueueOwner(pod, q)
	}
}

// observe drives ObservedCreate / ObservedDelete on the expectations
// cache, keyed identically to the dispatcher's ExpectCreates /
// ExpectDeletes: (namespace, name prefix, component, instance). The
// name prefix is the pod's ome.io/inferenceservice label, which equals
// workload.ReconcileInput.Key.OwnerName on the IR path
// (inferencereplica/convert.go sets OwnerName = ir.NamePrefix()).
func (h *podEventHandler) observe(pod *corev1.Pod, isAdd bool) {
	isvc, component, idx, ok := workloadKeyFromPod(pod)
	if !ok {
		return
	}
	if isAdd {
		h.expectations.ObservedCreate(pod.Namespace, isvc, component, idx)
		return
	}
	h.expectations.ObservedDelete(pod.Namespace, isvc, component, idx)
}

// enqueueOwner pushes a reconcile request for the InferenceReplica that
// controls the pod, matched by group and kind. Pods under any other
// controller, including a same-kind one from another API group, are
// skipped; for creates and deletes observe has already run, and is a no-op
// against this controller's cache.
func (h *podEventHandler) enqueueOwner(obj client.Object, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if schema.FromAPIVersionAndKind(ref.APIVersion, ref.Kind).GroupKind() != irGVK.GroupKind() {
			continue
		}
		q.Add(reconcile.Request{
			NamespacedName: types.NamespacedName{
				Namespace: obj.GetNamespace(),
				Name:      ref.Name,
			},
		})
		return
	}
}

// workloadKeyFromPod pulls (name prefix, component, instanceIdx)
// from pod labels — the tuple the workload Expectations cache keys on.
// Returns ok=false when any required label is missing/unparsable.
func workloadKeyFromPod(pod *corev1.Pod) (string, workloadtypes.ComponentType, int32, bool) {
	if pod == nil || pod.Labels == nil {
		return "", "", 0, false
	}
	if pod.Labels[query.LabelManagedBy] != query.ManagedByOMENative {
		return "", "", 0, false
	}
	isvc := pod.Labels[constants.InferenceServicePodLabelKey]
	if isvc == "" {
		return "", "", 0, false
	}
	comp := pod.Labels[constants.OMEComponentLabel]
	if comp == "" {
		return "", "", 0, false
	}
	idx, ok := query.InstanceIdxFromLabels(pod)
	if !ok {
		return "", "", 0, false
	}
	return isvc, workloadtypes.ComponentType(comp), idx, true
}

// Cache field indexes over InferenceReplicas for the runtime and model
// watches. Like irUIDIndexField, the names are internal cache identifiers,
// not Kubernetes fields.
const (
	// irRuntimeRefIndexField indexes replicas by spec.runtimeRef.name.
	irRuntimeRefIndexField = "ome.io/inferencereplica-runtime-ref"
	// irModelRefIndexField indexes replicas by spec.modelRef.name.
	irModelRefIndexField = "ome.io/inferencereplica-model-ref"
	// irRuntimeAutoSelectIndexField indexes, under irRuntimeAutoSelected,
	// the replicas whose runtime is selected for their model: spec.modelRef
	// set and spec.runtimeRef absent. Any runtime change can change that
	// selection.
	irRuntimeAutoSelectIndexField = "ome.io/inferencereplica-runtime-auto-select"
	irRuntimeAutoSelected         = "true"
)

// irRuntimeRefIndexExtractor indexes a replica by the runtime it names.
func irRuntimeRefIndexExtractor(obj client.Object) []string {
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok || ir.Spec.RuntimeRef == nil || ir.Spec.RuntimeRef.Name == "" {
		return nil
	}
	return []string{ir.Spec.RuntimeRef.Name}
}

// irModelRefIndexExtractor indexes a replica by the model it names.
func irModelRefIndexExtractor(obj client.Object) []string {
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok || ir.Spec.ModelRef == nil || ir.Spec.ModelRef.Name == "" {
		return nil
	}
	return []string{ir.Spec.ModelRef.Name}
}

// irRuntimeAutoSelectIndexExtractor indexes a replica whose runtime is
// selected for its model.
func irRuntimeAutoSelectIndexExtractor(obj client.Object) []string {
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok || ir.Spec.ModelRef == nil || ir.Spec.RuntimeRef != nil {
		return nil
	}
	return []string{irRuntimeAutoSelected}
}

// RegisterReferenceIndexes installs the runtime and model reference indexes
// the watch mappers list through. It runs before the cache starts.
func RegisterReferenceIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	for field, extractor := range map[string]client.IndexerFunc{
		irRuntimeRefIndexField:        irRuntimeRefIndexExtractor,
		irModelRefIndexField:          irModelRefIndexExtractor,
		irRuntimeAutoSelectIndexField: irRuntimeAutoSelectIndexExtractor,
	} {
		if err := indexer.IndexField(ctx, &v1beta1.InferenceReplica{}, field, extractor); err != nil {
			return fmt.Errorf("register InferenceReplica index %s: %w", field, err)
		}
	}
	return nil
}

// The watch maps both versions of a service so replicas it stops referencing also get a turn.
func composerToReplicas(_ context.Context, obj client.Object) []reconcile.Request {
	isvc, ok := obj.(*v1beta1.InferenceService)
	if !ok {
		return nil
	}
	var reqs []reconcile.Request
	for _, name := range irprojector.ReferencedReplicaNames(isvc) {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: isvc.Namespace, Name: name}})
	}
	return reqs
}

// A referenced replica reads the service when its spec or active rollout changes.
func composerPredicate() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		oldISVC, ok1 := e.ObjectOld.(*v1beta1.InferenceService)
		newISVC, ok2 := e.ObjectNew.(*v1beta1.InferenceService)
		if !ok1 || !ok2 {
			return true
		}
		return oldISVC.Generation != newISVC.Generation || activeRunID(oldISVC) != activeRunID(newISVC)
	}}
}

// activeRunID is the id of the service's open rollout run, "" when none is
// open.
func activeRunID(isvc *v1beta1.InferenceService) string {
	if isvc.Status.Rollout == nil || isvc.Status.Rollout.ActiveRun == nil {
		return ""
	}
	return isvc.Status.Rollout.ActiveRun.RunID
}

// runtimeToReplicas maps a ServingRuntime or ClusterServingRuntime event
// onto the replicas that render from it: those naming it or a runtime that
// inherits from it (the chain is merged into what a replica renders), and
// those whose runtime is selected for their model, since any runtime change
// can change the selection. A namespaced runtime reaches only the replicas
// of its namespace; a cluster-scoped one reaches every namespace.
func (r *Reconciler) runtimeToReplicas(ctx context.Context, obj client.Object) []reconcile.Request {
	root := types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}
	sources := []types.NamespacedName{root}
	descendants, err := runtimeinheritance.Descendants(ctx, r.Client, root)
	if err != nil {
		// The direct consumers are still enqueued.
		r.Log.Error(err, "fan-out runtime event: resolve inheriting runtimes failed", "runtime", root)
	}
	sources = append(sources, descendants...)

	seen := sets.New[types.NamespacedName]()
	var reqs []reconcile.Request
	enqueue := func(list *v1beta1.InferenceReplicaList) {
		for i := range list.Items {
			key := client.ObjectKeyFromObject(&list.Items[i])
			if seen.Has(key) {
				continue
			}
			seen.Insert(key)
			reqs = append(reqs, reconcile.Request{NamespacedName: key})
		}
	}
	for _, source := range sources {
		named := &v1beta1.InferenceReplicaList{}
		opts := []client.ListOption{client.MatchingFields{irRuntimeRefIndexField: source.Name}}
		if source.Namespace != "" {
			opts = append(opts, client.InNamespace(source.Namespace))
		}
		if err := r.List(ctx, named, opts...); err != nil {
			r.Log.Error(err, "fan-out runtime event: list InferenceReplicas naming the runtime failed", "runtime", source)
			continue
		}
		enqueue(named)
	}
	auto := &v1beta1.InferenceReplicaList{}
	opts := []client.ListOption{client.MatchingFields{irRuntimeAutoSelectIndexField: irRuntimeAutoSelected}}
	if root.Namespace != "" {
		opts = append(opts, client.InNamespace(root.Namespace))
	}
	if err := r.List(ctx, auto, opts...); err != nil {
		r.Log.Error(err, "fan-out runtime event: list InferenceReplicas selecting a runtime failed", "runtime", root)
	} else {
		enqueue(auto)
	}
	return reqs
}

// modelToReplicas maps a BaseModel or ClusterBaseModel event onto the
// replicas whose modelRef names it. A namespaced model reaches only the
// replicas of its namespace; a cluster-scoped one reaches every namespace.
// Status changes count: a sharded model turning Ready is what lets a replica
// reported as ModelNotFound render.
func (r *Reconciler) modelToReplicas(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1beta1.InferenceReplicaList{}
	opts := []client.ListOption{client.MatchingFields{irModelRefIndexField: obj.GetName()}}
	if obj.GetNamespace() != "" {
		opts = append(opts, client.InNamespace(obj.GetNamespace()))
	}
	if err := r.List(ctx, list, opts...); err != nil {
		r.Log.Error(err, "fan-out model event: list InferenceReplicas naming the model failed", "model", client.ObjectKeyFromObject(obj))
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
	}
	return reqs
}
