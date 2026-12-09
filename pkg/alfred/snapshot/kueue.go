package snapshot

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/constants"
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
}

// TPUHeadroom returns the most TPU chips one more workload submitted to the
// LocalQueue namespace/name could be admitted with now: the largest
// availability among its ClusterQueue's flavors. Asking for one flavor with
// room for every chip is conservative. It is zero when either queue is
// inactive. resolved is false when the queues could not be listed, or the
// LocalQueue or its ClusterQueue does not exist.
func (k *KueueQuota) TPUHeadroom(namespace, name string) (chips int64, resolved bool) {
	if k == nil || k.Error != "" {
		return 0, false
	}
	lq, ok := k.LocalQueues[types.NamespacedName{Namespace: namespace, Name: name}]
	if !ok || lq.ClusterQueue == "" {
		return 0, false
	}
	cq, ok := k.ClusterQueues[lq.ClusterQueue]
	if !ok {
		return 0, false
	}
	if !lq.Active || !cq.Active {
		return 0, true
	}
	for _, available := range cq.TPUs {
		chips = max(chips, available)
	}
	return chips, true
}

// observeKueue lists Kueue's queues when a TPU pod names one. reader must be
// lossless: listing through Alfred's cache would start informers for Kueue's
// types, and a missing CRD would then hold up the cache.
func observeKueue(ctx context.Context, reader client.Reader, pods []PodInfo) KueueQuota {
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

	q := KueueQuota{
		LocalQueues:   make(map[types.NamespacedName]KueueLocalQueue, len(localQueues.Items)),
		ClusterQueues: make(map[string]KueueClusterQueue, len(clusterQueues.Items)),
	}
	for i := range localQueues.Items {
		lq := &localQueues.Items[i]
		q.LocalQueues[types.NamespacedName{Namespace: lq.Namespace, Name: lq.Name}] = KueueLocalQueue{
			ClusterQueue: string(lq.Spec.ClusterQueue),
			Active:       apimeta.IsStatusConditionTrue(lq.Status.Conditions, kueue.LocalQueueActive),
		}
	}
	available := kueueAvailable(cohorts.Items, clusterQueues.Items, constants.GoogleTPUResourceType)
	for i := range clusterQueues.Items {
		cq := &clusterQueues.Items[i]
		byFlavor, acyclic := available[cq.Name]
		chips := make(map[string]int64, len(byFlavor))
		for flavor, v := range byFlavor {
			chips[string(flavor)] = v
		}
		q.ClusterQueues[cq.Name] = KueueClusterQueue{
			Active: acyclic && apimeta.IsStatusConditionTrue(cq.Status.Conditions, kueue.ClusterQueueActive),
			TPUs:   chips,
		}
	}
	return q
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
