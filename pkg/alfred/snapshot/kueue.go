package snapshot

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/placement/capacity"
)

// KueueQuota is how much more each Kueue queue could admit when the snapshot
// was built. A move starts the replacement Instance before it stops the
// original, so for a while the Component holds one Instance more; the TPU
// defragmentation policy moves an Instance only when its queue has room for
// that. It is read only when a TPU pod names a queue.
type KueueQuota struct {
	// Error records why Kueue's queues could not be listed, for example
	// because Kueue is not installed. Every queue is then unresolved.
	Error string
	// LocalQueues indexes every LocalQueue by namespace and name.
	LocalQueues map[types.NamespacedName]KueueLocalQueue
	// ClusterQueues indexes every ClusterQueue by name.
	ClusterQueues map[string]KueueClusterQueue
	// ResourceFlavors indexes every ResourceFlavor by name. Kueue assigns a
	// workload only flavors that match its pods' node selection and taints.
	ResourceFlavors map[string]KueueResourceFlavor
	// Templates indexes, by namespace and name, the ControllerRevision each
	// queued TPU Instance runs: its replacement renders from it.
	Templates map[types.NamespacedName]KueueTemplate
}

// KueueTemplate is what Kueue's flavor assigner reads from the pod templates
// one ControllerRevision records, with each template's RuntimeClass applied:
// Kubernetes adds a RuntimeClass's node selector and tolerations to a pod
// when it creates it, before Kueue assigns a flavor. A running pod is no
// substitute: when Kueue admits a pod it adds the assigned flavor's node
// labels and tolerations to it, and a replacement rendered from the template
// carries neither.
type KueueTemplate struct {
	// Error records why the revision could not be read. The template is
	// then unresolved.
	Error string
	// Leader is the template of every pod but a gang's workers.
	Leader PodScheduling
	// Worker is the template of a gang's worker pods; nil when the revision
	// records none, in which case workers render from Leader too.
	Worker *PodScheduling
}

// PodScheduling is the node selection and tolerations of one pod template.
type PodScheduling struct {
	NodeSelector         map[string]string
	RequiredNodeAffinity *corev1.NodeSelector
	Tolerations          []corev1.Toleration
}

// For returns the template a pod of runner renders from, as OME's renderer
// picks it: the worker template for a worker when the revision has one,
// else the leader template.
func (t *KueueTemplate) For(runner v1beta1.RunnerName) *PodScheduling {
	if runner == v1beta1.RunnerNameWorker && t.Worker != nil {
		return t.Worker
	}
	return &t.Leader
}

// podScheduling copies the scheduling fields of a pod template.
func podScheduling(spec *corev1.PodSpec) PodScheduling {
	var s PodScheduling
	if len(spec.NodeSelector) > 0 {
		s.NodeSelector = make(map[string]string, len(spec.NodeSelector))
		for k, v := range spec.NodeSelector {
			s.NodeSelector[k] = v
		}
	}
	if a := spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		s.RequiredNodeAffinity = a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.DeepCopy()
	}
	s.Tolerations = slices.Clone(spec.Tolerations)
	return s
}

// Template returns the pod templates of ControllerRevision namespace/name.
// resolved is false when the queues or the revision could not be read.
func (k *KueueQuota) Template(namespace, name string) (tmpl *KueueTemplate, resolved bool) {
	if k == nil || k.Error != "" || name == "" {
		return nil, false
	}
	t, ok := k.Templates[types.NamespacedName{Namespace: namespace, Name: name}]
	if !ok || t.Error != "" {
		return nil, false
	}
	return &t, true
}

// KueueLocalQueue is one LocalQueue.
type KueueLocalQueue struct {
	ClusterQueue string
	// Active mirrors the Active condition: the LocalQueue can submit new
	// workloads to its ClusterQueue.
	Active bool
}

// KueueClusterQueue is one ClusterQueue's admission headroom.
type KueueClusterQueue struct {
	// Active mirrors the Active condition: Kueue admits new workloads to the
	// queue. It is also false when the queue's cohort chain has a cycle,
	// which Kueue reports the same way.
	Active bool
	// TPUs maps each flavor in which the queue has TPU chip quota to the
	// chips Kueue could admit there now, borrowing from its cohorts
	// included; zero when the queue or its cohort is over-admitted.
	TPUs map[string]int64
	// GPUs maps each GPU resource the nodes offer, then each flavor in which
	// the queue has quota for it, to the GPUs Kueue could admit there now,
	// counted as TPUs are.
	GPUs map[corev1.ResourceName]map[string]int64
	// Cohort names the top of the queue's cohort chain. It is empty for a
	// queue that is in no cohort.
	Cohort string
}

// KueueResourceFlavor is what Kueue matches a workload's pods against before
// it assigns them a flavor.
type KueueResourceFlavor struct {
	NodeLabels  map[string]string
	NodeTaints  []corev1.Taint
	Tolerations []corev1.Toleration
}

// ClusterQueue resolves the LocalQueue namespace/name to the ClusterQueue it
// submits to. active is false when either queue is inactive. resolved is
// false when the queues could not be listed, or the LocalQueue or its
// ClusterQueue does not exist.
func (k *KueueQuota) ClusterQueue(namespace, name string) (clusterQueue string, active, resolved bool) {
	if k == nil || k.Error != "" {
		return "", false, false
	}
	lq, ok := k.LocalQueues[types.NamespacedName{Namespace: namespace, Name: name}]
	if !ok || lq.ClusterQueue == "" {
		return "", false, false
	}
	cq, ok := k.ClusterQueues[lq.ClusterQueue]
	if !ok {
		return "", false, false
	}
	return lq.ClusterQueue, lq.Active && cq.Active, true
}

// GPUHeadroom returns the most GPUs of the resource the ClusterQueue could
// admit now in one flavor, borrowing included. It is zero when the queue is
// inactive or unknown. Unlike TPUHeadroom it does not check that the pods
// could use that flavor.
func (k *KueueQuota) GPUHeadroom(clusterQueue string, resource corev1.ResourceName) int64 {
	if k == nil || k.Error != "" {
		return 0
	}
	cq, ok := k.ClusterQueues[clusterQueue]
	if !ok || !cq.Active {
		return 0
	}
	var gpus int64
	for _, available := range cq.GPUs[resource] {
		gpus = max(gpus, available)
	}
	return gpus
}

func projectClusterQueues(cohorts []kueue.Cohort, queues []kueue.ClusterQueue, gpus []corev1.ResourceName) map[string]KueueClusterQueue {
	parents := make(map[kueue.CohortReference]kueue.CohortReference, len(cohorts))
	for i := range cohorts {
		parents[kueue.CohortReference(cohorts[i].Name)] = cohorts[i].Spec.ParentName
	}
	tpus := kueueAvailable(cohorts, queues, constants.GoogleTPUResourceType)
	out := make(map[string]KueueClusterQueue, len(queues))
	for i := range queues {
		cq := &queues[i]
		chips, acyclic := tpus[cq.Name]
		out[cq.Name] = KueueClusterQueue{
			Active: acyclic && apimeta.IsStatusConditionTrue(cq.Status.Conditions, kueue.ClusterQueueActive),
			TPUs:   flavorCounts(chips),
			GPUs:   make(map[corev1.ResourceName]map[string]int64, len(gpus)),
			Cohort: topCohort(parents, cq.Spec.CohortName),
		}
	}
	for _, resource := range gpus {
		available := kueueAvailable(cohorts, queues, resource)
		for name, queue := range out {
			queue.GPUs[resource] = flavorCounts(available[name])
		}
	}
	return out
}

func flavorCounts(in map[kueue.ResourceFlavorReference]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for flavor, count := range in {
		out[string(flavor)] = count
	}
	return out
}

// gpuResources lists the GPU resources the nodes offer.
func gpuResources(nodes map[string]*Node) []corev1.ResourceName {
	seen := map[corev1.ResourceName]bool{}
	for _, n := range nodes {
		if n.TotalGPUs > 0 && n.GPUResource != "" {
			seen[corev1.ResourceName(n.GPUResource)] = true
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// TPUHeadroom returns the most TPU chips the ClusterQueue could admit now for
// one more workload made of pods, in a single flavor that Kueue could assign
// to every one of them: the flavor's node labels match each pod's node
// selector and required node affinity, and each pod tolerates the flavor's
// NoSchedule and NoExecute taints, as in Kueue's flavor assigner. Room in a
// flavor the pods cannot use does not count. It is zero when the queue is
// inactive or unknown, or tmpl is nil.
//
// pods describe the replacement by the pods it replaces, each rendered from
// tmpl, the revision they run: a pod's node selection and tolerations are
// its template's (KueueTemplate.For). A replacement that OME provisions a
// new TPU slice for (TPUSliceProvisioned) carries the new slice's name under
// sliceLabel, which is not known yet, so a flavor whose node labels name a
// slice never counts for it.
func (k *KueueQuota) TPUHeadroom(clusterQueue string, pods []PodInfo, tmpl *KueueTemplate, sliceLabel string) int64 {
	if k == nil || k.Error != "" || tmpl == nil {
		return 0
	}
	cq, ok := k.ClusterQueues[clusterQueue]
	if !ok || !cq.Active {
		return 0
	}
	var chips int64
	for name, available := range cq.TPUs {
		flavor, ok := k.ResourceFlavors[name]
		if ok && available > chips && flavor.usableBy(pods, tmpl, sliceLabel) {
			chips = available
		}
	}
	return chips
}

// usableBy reports whether Kueue v0.19's flavor assigner would let every pod
// rendered from tmpl use the flavor (checkFlavorForPodSets): no NoSchedule or
// NoExecute taint of the flavor is left untolerated by the template's and the
// flavor's tolerations, and the template's node selector and required node
// affinity, restricted to the label keys this flavor sets, match its node
// labels.
func (f KueueResourceFlavor) usableBy(pods []PodInfo, tmpl *KueueTemplate, sliceLabel string) bool {
	for i := range pods {
		pod := &pods[i]
		if _, sliced := f.NodeLabels[sliceLabel]; sliced && sliceLabel != "" && pod.TPUSliceProvisioned {
			return false
		}
		spec := tmpl.For(pod.Runner)
		tolerations := append(append([]corev1.Toleration(nil), spec.Tolerations...), f.Tolerations...)
		if _, untolerated := corev1helpers.FindMatchingUntoleratedTaint(klog.Background(), f.NodeTaints, tolerations, schedulingTaint, true); untolerated {
			return false
		}
		match, err := flavorSelector(spec, f.NodeLabels).Match(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Labels: f.NodeLabels}})
		if err != nil || !match {
			return false
		}
	}
	return true
}

func schedulingTaint(t *corev1.Taint) bool {
	return t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute
}

// flavorSelector is Kueue v0.19's flavorSelector: the template's node
// selector and required node affinity with every requirement on a key the
// flavor does not label dropped. A required term left empty matches any
// flavor, because terms are ORed.
func flavorSelector(pod *PodScheduling, labels map[string]string) nodeaffinity.RequiredNodeAffinity {
	var spec corev1.PodSpec
	if len(pod.NodeSelector) != 0 {
		spec.NodeSelector = map[string]string{}
		for k, v := range pod.NodeSelector {
			if _, ok := labels[k]; ok {
				spec.NodeSelector[k] = v
			}
		}
	}
	if pod.RequiredNodeAffinity != nil {
		var terms []corev1.NodeSelectorTerm
		for _, t := range pod.RequiredNodeAffinity.NodeSelectorTerms {
			var exprs []corev1.NodeSelectorRequirement
			for _, e := range t.MatchExpressions {
				if _, ok := labels[e.Key]; ok {
					exprs = append(exprs, e)
				}
			}
			if len(exprs) == 0 {
				terms = nil
				break
			}
			terms = append(terms, corev1.NodeSelectorTerm{MatchExpressions: exprs})
		}
		if len(terms) != 0 {
			spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
			}}
		}
	}
	return nodeaffinity.GetRequiredNodeAffinity(&corev1.Pod{Spec: spec})
}

// kueueReadTimeout bounds the Kueue reads of one snapshot. The observer holds
// its refresh lock while it builds a snapshot, so a list that never answers
// would otherwise stop all observation; past the deadline the queues are
// unresolved instead.
var kueueReadTimeout = 30 * time.Second

// observeKueue lists Kueue's queues and flavors when a TPU pod names a queue,
// and reads the ControllerRevision each Instance with such a pod runs.
// reader must be lossless: listing through Alfred's cache would start
// informers for Kueue's types, and a missing CRD would then hold up the cache.
func observeKueue(ctx context.Context, reader client.Reader, pods []PodInfo, workloads map[types.NamespacedName]*Workload, gpus []corev1.ResourceName) KueueQuota {
	named := false
	for i := range pods {
		if pods[i].KueueQueue != "" {
			named = true
			break
		}
	}
	if !named {
		return KueueQuota{}
	}
	if reader == nil {
		return KueueQuota{Error: "no Kueue reader configured"}
	}
	ctx, cancel := context.WithTimeout(ctx, kueueReadTimeout)
	defer cancel()
	var localQueues kueue.LocalQueueList
	if err := reader.List(ctx, &localQueues); err != nil {
		return KueueQuota{Error: fmt.Sprintf("list localqueues: %v", err)}
	}
	var clusterQueues kueue.ClusterQueueList
	if err := reader.List(ctx, &clusterQueues); err != nil {
		return KueueQuota{Error: fmt.Sprintf("list clusterqueues: %v", err)}
	}
	var cohorts kueue.CohortList
	if err := reader.List(ctx, &cohorts); err != nil {
		return KueueQuota{Error: fmt.Sprintf("list cohorts: %v", err)}
	}
	var flavors kueue.ResourceFlavorList
	if err := reader.List(ctx, &flavors); err != nil {
		return KueueQuota{Error: fmt.Sprintf("list resourceflavors: %v", err)}
	}

	q := KueueQuota{
		LocalQueues:     make(map[types.NamespacedName]KueueLocalQueue, len(localQueues.Items)),
		ClusterQueues:   projectClusterQueues(cohorts.Items, clusterQueues.Items, gpus),
		ResourceFlavors: make(map[string]KueueResourceFlavor, len(flavors.Items)),
	}
	for i := range localQueues.Items {
		lq := &localQueues.Items[i]
		q.LocalQueues[types.NamespacedName{Namespace: lq.Namespace, Name: lq.Name}] = KueueLocalQueue{
			ClusterQueue: string(lq.Spec.ClusterQueue),
			Active:       apimeta.IsStatusConditionTrue(lq.Status.Conditions, kueue.LocalQueueActive),
		}
	}
	for i := range flavors.Items {
		rf := &flavors.Items[i]
		q.ResourceFlavors[rf.Name] = KueueResourceFlavor{
			NodeLabels:  rf.Spec.NodeLabels,
			NodeTaints:  rf.Spec.NodeTaints,
			Tolerations: rf.Spec.Tolerations,
		}
	}
	q.Templates = readTemplates(ctx, reader, workloads)
	return q
}

func isQueuedTPU(p PodInfo) bool {
	return p.TPUs > 0 && p.KueueQueue != ""
}

// readTemplates reads the pod templates of the ControllerRevision each
// Instance runs when one of its pods names a queue. A move replaces an
// Instance only while its Component is on one revision (OMENativeEligibility),
// so the replacement renders from the revision the Instance runs. A revision
// that cannot be read is recorded with its error.
func readTemplates(ctx context.Context, reader client.Reader, workloads map[types.NamespacedName]*Workload) map[types.NamespacedName]KueueTemplate {
	templates := map[types.NamespacedName]KueueTemplate{}
	classes := newRuntimeClassReader(reader)
	for key, w := range workloads {
		for _, comp := range w.Components {
			for _, inst := range comp.Instances {
				name := types.NamespacedName{Namespace: key.Namespace, Name: inst.RunningRevision}
				if _, read := templates[name]; read || name.Name == "" {
					continue
				}
				if !slices.ContainsFunc(inst.Pods, isQueuedTPU) {
					continue
				}
				templates[name] = readTemplate(ctx, reader, classes, name)
			}
		}
	}
	return templates
}

// revisionTemplates is the part of an OME ControllerRevision's data that
// holds its pod templates. The data's JSON shape is fixed, because its bytes
// name the revision; Alfred decodes the two templates itself, since it does
// not import controller packages.
type revisionTemplates struct {
	PodSpec       *corev1.PodSpec `json:"podSpec"`
	WorkerPodSpec *corev1.PodSpec `json:"workerPodSpec,omitempty"`
}

// readTemplate reads one revision's pod templates and applies to each the
// RuntimeClass it names, as Kubernetes does when it creates the pod
// (capacity.ApplyRuntimeClass). A RuntimeClass that cannot be read, or that
// Kubernetes would refuse to apply, leaves the revision unresolved.
func readTemplate(ctx context.Context, reader client.Reader, classes client.Reader, name types.NamespacedName) KueueTemplate {
	var cr appsv1.ControllerRevision
	if err := reader.Get(ctx, name, &cr); err != nil {
		return KueueTemplate{Error: fmt.Sprintf("get controllerrevision %s: %v", name, err)}
	}
	var payload revisionTemplates
	if err := json.Unmarshal(cr.Data.Raw, &payload); err != nil {
		return KueueTemplate{Error: fmt.Sprintf("decode controllerrevision %s: %v", name, err)}
	}
	if payload.PodSpec == nil {
		return KueueTemplate{Error: fmt.Sprintf("controllerrevision %s records no pod template", name)}
	}
	leader, err := admittedScheduling(ctx, classes, payload.PodSpec)
	if err != nil {
		return KueueTemplate{Error: fmt.Sprintf("controllerrevision %s: %v", name, err)}
	}
	t := KueueTemplate{Leader: leader}
	if payload.WorkerPodSpec != nil {
		worker, err := admittedScheduling(ctx, classes, payload.WorkerPodSpec)
		if err != nil {
			return KueueTemplate{Error: fmt.Sprintf("controllerrevision %s worker template: %v", name, err)}
		}
		t.Worker = &worker
	}
	return t
}

// admittedScheduling is the scheduling of a pod created from spec, once its
// RuntimeClass is applied.
func admittedScheduling(ctx context.Context, classes client.Reader, spec *corev1.PodSpec) (PodScheduling, error) {
	spec = spec.DeepCopy()
	if _, err := capacity.ApplyRuntimeClass(ctx, classes, spec); err != nil {
		return PodScheduling{}, fmt.Errorf("apply RuntimeClass: %w", err)
	}
	return podScheduling(spec), nil
}

// runtimeClassReader reads each RuntimeClass once per snapshot: revisions
// of many Instances often name the same one. Every other read passes
// through.
type runtimeClassReader struct {
	client.Reader
	read map[string]runtimeClassRead
}

type runtimeClassRead struct {
	class *nodev1.RuntimeClass
	err   error
}

func newRuntimeClassReader(reader client.Reader) *runtimeClassReader {
	return &runtimeClassReader{Reader: reader, read: map[string]runtimeClassRead{}}
}

func (r *runtimeClassReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	class, ok := obj.(*nodev1.RuntimeClass)
	if !ok {
		return r.Reader.Get(ctx, key, obj, opts...)
	}
	got, ok := r.read[key.Name]
	if !ok {
		got.class = &nodev1.RuntimeClass{}
		got.err = r.Reader.Get(ctx, key, got.class, opts...)
		r.read[key.Name] = got
	}
	if got.err != nil {
		return got.err
	}
	got.class.DeepCopyInto(class)
	return nil
}

// quotaLimits is one flavor's quota for one resource, in Kueue's units.
type quotaLimits struct {
	nominal        int64
	borrowingLimit *int64
	lendingLimit   *int64
}

// quotaNode is a ClusterQueue or a Cohort in Kueue's cohort forest, for one
// resource. Amounts are in Kueue's units, keyed by flavor.
type quotaNode struct {
	parent   *quotaNode
	children []*quotaNode
	limits   map[kueue.ResourceFlavorReference]quotaLimits
	// subtree is the node's own nominal quota plus what its children make
	// visible to it; usage is what counts against subtree. A ClusterQueue's
	// usage is its reserved quota.
	subtree map[kueue.ResourceFlavorReference]int64
	usage   map[kueue.ResourceFlavorReference]int64
}

func newQuotaNode(groups []kueue.ResourceGroup, resource corev1.ResourceName) *quotaNode {
	n := &quotaNode{
		limits:  map[kueue.ResourceFlavorReference]quotaLimits{},
		subtree: map[kueue.ResourceFlavorReference]int64{},
		usage:   map[kueue.ResourceFlavorReference]int64{},
	}
	for _, group := range groups {
		for _, flavor := range group.Flavors {
			for _, r := range flavor.Resources {
				if r.Name != resource {
					continue
				}
				l := quotaLimits{nominal: resourceValue(resource, r.NominalQuota)}
				if r.BorrowingLimit != nil {
					v := resourceValue(resource, *r.BorrowingLimit)
					l.borrowingLimit = &v
				}
				if r.LendingLimit != nil {
					v := resourceValue(resource, *r.LendingLimit)
					l.lendingLimit = &v
				}
				n.limits[flavor.Name] = l
			}
		}
	}
	return n
}

// resourceValue counts a quantity as Kueue does (resources.ResourceValue):
// CPU in millicores, every other resource in whole units.
func resourceValue(name corev1.ResourceName, q resource.Quantity) int64 {
	if name == corev1.ResourceCPU {
		return q.MilliValue()
	}
	return q.Value()
}

// localQuota is the part of the node's quota that its lending limit keeps
// from its parent (Kueue's resourceNode.localQuota).
func (n *quotaNode) localQuota(f kueue.ResourceFlavorReference) int64 {
	if l := n.limits[f].lendingLimit; l != nil {
		return max(0, n.subtree[f]-*l)
	}
	return 0
}

// accumulate fills subtree and, for a Cohort, usage, children first (Kueue's
// updateCohortResourceNode and accumulateFromChild).
func (n *quotaNode) accumulate() {
	for f, l := range n.limits {
		n.subtree[f] = l.nominal
	}
	for _, c := range n.children {
		c.accumulate()
		for f, q := range c.subtree {
			n.subtree[f] += q - c.localQuota(f)
		}
		for f, u := range c.usage {
			n.usage[f] += max(0, u-c.localQuota(f))
		}
	}
}

// available is how much more the node could admit in flavor f: the unused
// quota at a root; otherwise its unused guaranteed quota plus what its parent
// has left, capped by its borrowing limit (Kueue's available).
func (n *quotaNode) available(f kueue.ResourceFlavorReference) int64 {
	if n.parent == nil {
		return n.subtree[f] - n.usage[f]
	}
	fromParent := n.parent.available(f)
	if bl := n.limits[f].borrowingLimit; bl != nil {
		lq := n.localQuota(f)
		storedInParent := n.subtree[f] - lq
		usedInParent := max(0, n.usage[f]-lq)
		fromParent = min(fromParent, storedInParent-usedInParent+*bl)
	}
	return max(0, n.localQuota(f)-n.usage[f]) + fromParent
}

// kueueAvailable mirrors how Kueue's scheduler computes, for each
// ClusterQueue and each flavor in which it lists resource, how much of
// resource it could admit now without preempting, in Kueue's units and never
// below zero (Kueue's ClusterQueueSnapshot.Available; a workload fits a
// flavor when its request is at most that). Usage is the queue's reserved
// quota from its status (flavorsReservation, else flavorsUsage), which is
// what admission counts against. A cohort that no Cohort object defines is an
// implicit one with no quota, as in Kueue. A ClusterQueue whose cohort chain
// has a cycle is left out: Kueue admits nothing to it.
func kueueAvailable(cohorts []kueue.Cohort, queues []kueue.ClusterQueue, resource corev1.ResourceName) map[string]map[kueue.ResourceFlavorReference]int64 {
	byName := make(map[kueue.CohortReference]*quotaNode, len(cohorts))
	for i := range cohorts {
		byName[kueue.CohortReference(cohorts[i].Name)] = newQuotaNode(cohorts[i].Spec.ResourceGroups, resource)
	}
	cohort := func(name kueue.CohortReference) *quotaNode {
		if n, ok := byName[name]; ok {
			return n
		}
		n := newQuotaNode(nil, resource)
		byName[name] = n
		return n
	}
	attach := func(child *quotaNode, parent kueue.CohortReference) {
		if parent == "" {
			return
		}
		child.parent = cohort(parent)
		child.parent.children = append(child.parent.children, child)
	}
	for i := range cohorts {
		attach(byName[kueue.CohortReference(cohorts[i].Name)], cohorts[i].Spec.ParentName)
	}
	leaves := make(map[string]*quotaNode, len(queues))
	for i := range queues {
		cq := &queues[i]
		n := newQuotaNode(cq.Spec.ResourceGroups, resource)
		usage := cq.Status.FlavorsReservation
		if len(usage) == 0 {
			usage = cq.Status.FlavorsUsage
		}
		for _, fu := range usage {
			for _, r := range fu.Resources {
				if r.Name == resource {
					n.usage[fu.Name] = resourceValue(resource, r.Total)
				}
			}
		}
		attach(n, cq.Spec.CohortName)
		leaves[cq.Name] = n
	}

	roots := map[*quotaNode]bool{}
	out := make(map[string]map[kueue.ResourceFlavorReference]int64, len(leaves))
	for name, leaf := range leaves {
		root, ok := rootOf(leaf)
		if !ok {
			continue
		}
		if !roots[root] {
			roots[root] = true
			root.accumulate()
		}
		available := make(map[kueue.ResourceFlavorReference]int64, len(leaf.limits))
		for f := range leaf.limits {
			available[f] = max(0, leaf.available(f))
		}
		out[name] = available
	}
	return out
}

// topCohort returns the name of the top of the cohort chain that starts at
// name, or the empty string when name is empty or the chain has a cycle.
func topCohort(parents map[kueue.CohortReference]kueue.CohortReference, name kueue.CohortReference) string {
	seen := map[kueue.CohortReference]bool{}
	for parents[name] != "" {
		if seen[name] {
			return ""
		}
		seen[name] = true
		name = parents[name]
	}
	return string(name)
}

// rootOf returns the top of n's cohort chain, or false when the chain has a
// cycle.
func rootOf(n *quotaNode) (*quotaNode, bool) {
	seen := map[*quotaNode]bool{}
	for n.parent != nil {
		if seen[n] {
			return nil, false
		}
		seen[n] = true
		n = n.parent
	}
	return n, true
}
