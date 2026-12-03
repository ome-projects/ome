package acceleratorquota

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
)

// identityClusterClients refuses a connection established for another registry
// object, even when the cluster name and credentials are unchanged.
type identityClusterClients interface {
	ClientForUID(string, types.UID) (workloadcluster.SelectivelyCachingClient, bool)
}

type capacityPair struct {
	resource string
	flavor   string
}

type memberCapacity map[capacityPair]v1beta1.AcceleratorClusterCapacityStatus

// memberIdentity is one member registration: its name and the UID the
// registry assigned it. A report read under one registration never moves
// to another registration under the same name.
type memberIdentity struct {
	cluster string
	uid     types.UID
}

// reconcileFleetCapacity publishes member observations independently of quota
// projection. An unreachable member must not prevent healthy reports advancing.
func (r *Reconciler) reconcileFleetCapacity(ctx context.Context, rootUID types.UID) error {
	transport, ok := r.Project.Clusters.(identityClusterClients)
	if !ok || rootUID == "" {
		return nil
	}
	root, err := r.liveRoot(ctx, rootUID)
	if err != nil || root == nil {
		return err
	}
	return r.publishFleetCapacity(ctx, transport, rootUID, root)
}

// publishFleetCapacity collects one pass of member reports and publishes
// the sum onto the root. An unchanged sum writes nothing.
func (r *Reconciler) publishFleetCapacity(ctx context.Context, transport identityClusterClients, rootUID types.UID, root *v1beta1.AcceleratorQuota) error {
	collection, current, err := r.collectFleetReports(ctx, transport, rootUID, root)
	if err != nil {
		return err
	}
	updated := root.DeepCopy()
	updated.Status.Capacity = aggregateCapacity(collection.members, len(current))
	if apiequality.Semantic.DeepEqual(root.Status.Capacity, updated.Status.Capacity) {
		return nil
	}
	// The root version fences concurrent collectors and object recreation.
	return r.Status().Patch(ctx, updated, client.MergeFromWithOptions(root, client.MergeFromWithOptimisticLock{}))
}

// collectFleetReports reads the registry, keeps the published rows per
// registered member, reads every member, then drops the members that left
// or were replaced while the reads were in flight.
func (r *Reconciler) collectFleetReports(ctx context.Context, transport identityClusterClients, rootUID types.UID, root *v1beta1.AcceleratorQuota) (fleetCollection, map[string]types.UID, error) {
	registered, err := r.capacityRegistry(ctx)
	if err != nil {
		return fleetCollection{}, nil, err
	}
	collection := newFleetCollection(transport, rootUID, registered)
	collection.retain(root)
	r.readMembers(ctx, &collection)

	// The registry may change during remote reads. A replacement cannot
	// inherit a report fetched through the departed registration's client.
	current, err := r.capacityRegistry(ctx)
	if err != nil {
		return fleetCollection{}, nil, err
	}
	collection.dropDeparted(current)
	return collection, current, nil
}

// liveRoot reads the local root and returns nil when there is nothing to
// publish onto: the root is gone, it is another object than the one the
// pass built, or it is being deleted.
func (r *Reconciler) liveRoot(ctx context.Context, rootUID types.UID) (*v1beta1.AcceleratorQuota, error) {
	var root v1beta1.AcceleratorQuota
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: r.Options.RootName}, &root); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if root.UID != rootUID || !root.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	return &root, nil
}

// fleetCollection is one pass's gathering of member capacity: every
// registered identity with the report kept for it, or no report when the
// pass has not read the member.
type fleetCollection struct {
	transport identityClusterClients
	rootUID   types.UID
	members   map[memberIdentity]memberCapacity
}

// newFleetCollection starts one pass from the registry: every registered
// member present, each without a report yet.
func newFleetCollection(transport identityClusterClients, rootUID types.UID, registered map[string]types.UID) fleetCollection {
	members := make(map[memberIdentity]memberCapacity, len(registered))
	for cluster, uid := range registered {
		members[memberIdentity{cluster, uid}] = nil
	}
	return fleetCollection{transport: transport, rootUID: rootUID, members: members}
}

// retain keeps, per registered member, the rows the root already publishes
// for it, each marked unavailable until this pass reads the member again.
// Rows of a member whose registration changed are dropped.
func (c *fleetCollection) retain(root *v1beta1.AcceleratorQuota) {
	for _, cell := range root.Status.Capacity {
		pair := capacityPair{cell.ResourceName, cell.ResourceFlavor}
		for _, row := range cell.PerCluster {
			c.retainRow(pair, row)
		}
	}
}

// retainRow keeps one published row for its member when the row carries a
// registered identity, marked unavailable until this pass reads it again.
func (c *fleetCollection) retainRow(pair capacityPair, row v1beta1.AcceleratorClusterCapacityStatus) {
	id := memberIdentity{row.Cluster, row.ClusterUID}
	rows, ok := c.members[id]
	if !ok {
		return
	}
	if rows == nil {
		rows = memberCapacity{}
		c.members[id] = rows
	}
	retained := row.DeepCopy()
	retained.ReportAvailable = false
	rows[pair] = *retained
}

// readMembers replaces each member's retained report with a fresh read
// where the member is connected and its report is usable. A member that
// cannot be read keeps its retained rows, marked unavailable.
func (r *Reconciler) readMembers(ctx context.Context, c *fleetCollection) {
	for id := range c.members {
		remote, ok := c.transport.ClientForUID(id.cluster, id.uid)
		if !ok {
			continue
		}
		report, err := r.readMemberCapacity(ctx, remote, c.rootUID, id.cluster, id.uid)
		if err != nil {
			r.Log.V(1).Info("member capacity report unavailable", "cluster", id.cluster, "reason", err.Error())
			continue
		}
		c.members[id] = report
	}
}

// dropDeparted applies the registry as re-read after the member reads: a
// member whose registration is gone or replaced loses its report, and one
// whose connection is gone keeps its rows marked unavailable.
func (c *fleetCollection) dropDeparted(current map[string]types.UID) {
	for id, rows := range c.members {
		if current[id.cluster] != id.uid {
			delete(c.members, id)
			continue
		}
		if rows == nil {
			continue
		}
		if _, ok := c.transport.ClientForUID(id.cluster, id.uid); !ok {
			for key, row := range rows {
				row.ReportAvailable = false
				rows[key] = row
			}
		}
	}
}

func (r *Reconciler) capacityRegistry(ctx context.Context) (map[string]types.UID, error) {
	var list v1beta1.WorkloadClusterList
	if err := r.APIReader.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make(map[string]types.UID, len(list.Items))
	for _, cluster := range list.Items {
		if cluster.UID != "" && cluster.DeletionTimestamp.IsZero() {
			out[cluster.Name] = cluster.UID
		}
	}
	return out, nil
}

// readMemberCapacity reads one member's own capacity report and turns it
// into this pass's rows for the member.
func (r *Reconciler) readMemberCapacity(ctx context.Context, remote workloadcluster.SelectivelyCachingClient,
	localUID types.UID, cluster string, clusterUID types.UID,
) (memberCapacity, error) {
	key := client.ObjectKey{Name: r.Options.RootName}
	var root v1beta1.AcceleratorQuota
	if err := remote.Get(ctx, key, &root); err != nil {
		return nil, err
	}
	if !localCapacityReport(&root, localUID) {
		return nil, fmt.Errorf("member root is not an identified local capacity report")
	}
	// Metadata reads bypass the transport cache. A cached report is usable
	// only while the member still holds that exact source object version.
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(acceleratorQuotaGVK)
	if err := remote.Get(ctx, key, metadata); err != nil {
		return nil, err
	}
	if reportMoved(&root, metadata) {
		return nil, fmt.Errorf("member capacity report changed during collection")
	}
	return memberSamples(&root, cluster, clusterUID)
}

// localCapacityReport reports whether root is a member's own capacity
// report: an identified, versioned, live cohort root without a parent,
// which is neither this plane's root nor a copy this plane projected onto
// the member.
func localCapacityReport(root *v1beta1.AcceleratorQuota, localUID types.UID) bool {
	_, projected := root.Labels[v1beta1.AcceleratorQuotaOriginLabel]
	return root.UID != "" && root.UID != localUID && root.ResourceVersion != "" && root.DeletionTimestamp.IsZero() &&
		root.Spec.ParentRef == nil && root.Spec.Role == v1beta1.AcceleratorQuotaRoleCohort && !projected
}

// reportMoved reports whether the member's root is not the object version
// the report was read from: another UID, another version, or a deletion
// under way.
func reportMoved(root *v1beta1.AcceleratorQuota, metadata *metav1.PartialObjectMetadata) bool {
	return metadata.UID != root.UID || metadata.ResourceVersion != root.ResourceVersion || !metadata.DeletionTimestamp.IsZero()
}

// memberSamples turns the member root's capacity cells into rows for the
// member. Every cell must be one local sample of a resource and a flavor.
func memberSamples(root *v1beta1.AcceleratorQuota, cluster string, clusterUID types.UID) (memberCapacity, error) {
	report := memberCapacity{}
	for _, cell := range root.Status.Capacity {
		if len(cell.PerCluster) != 0 || cell.ResourceName == "" || cell.ResourceFlavor == "" {
			return nil, fmt.Errorf("member capacity is not a local resource/flavor sample")
		}
		pair := capacityPair{cell.ResourceName, cell.ResourceFlavor}
		if _, duplicate := report[pair]; duplicate {
			return nil, fmt.Errorf("member capacity contains duplicate resource/flavor samples")
		}
		report[pair] = v1beta1.AcceleratorClusterCapacityStatus{
			Cluster: cluster, ClusterUID: clusterUID, ReportUID: root.UID,
			ReportResourceVersion: root.ResourceVersion, ReportAvailable: true,
			Allocatable: cell.Allocatable.DeepCopy(), HighWaterMark: cell.HighWaterMark.DeepCopy(),
			ObservedAt: cell.ObservedAt.DeepCopy(), Attribution: cell.Attribution.DeepCopy(),
		}
	}
	return report, nil
}

// aggregateCapacity sums every member report per resource and flavor. A
// cell carries an observation time only when every registered member
// reported it with a time.
func aggregateCapacity[K comparable](reports map[K]memberCapacity, registered int) []v1beta1.AcceleratorCapacityStatus {
	byPair := sumCapacities(reports)
	var out []v1beta1.AcceleratorCapacityStatus
	for _, cell := range byPair {
		completeCapacity(cell, registered)
		out = append(out, *cell)
	}
	slices.SortFunc(out, compareCapacityRows)
	return out
}

// sumCapacities folds every member report into one cell per resource and
// flavor, with the member rows ordered by member name.
func sumCapacities[K comparable](reports map[K]memberCapacity) map[capacityPair]*v1beta1.AcceleratorCapacityStatus {
	byPair := map[capacityPair]*v1beta1.AcceleratorCapacityStatus{}
	for _, rows := range reports {
		for pair, row := range rows {
			addCapacityRow(byPair, pair, row)
		}
	}
	for _, cell := range byPair {
		slices.SortFunc(cell.PerCluster, func(a, b v1beta1.AcceleratorClusterCapacityStatus) int {
			return cmp.Compare(a.Cluster, b.Cluster)
		})
	}
	return byPair
}

// addCapacityRow folds one member row into its resource and flavor cell.
func addCapacityRow(byPair map[capacityPair]*v1beta1.AcceleratorCapacityStatus, pair capacityPair, row v1beta1.AcceleratorClusterCapacityStatus) {
	cell := byPair[pair]
	if cell == nil {
		cell = &v1beta1.AcceleratorCapacityStatus{ResourceName: pair.resource, ResourceFlavor: pair.flavor}
		byPair[pair] = cell
	}
	cell.Allocatable.Add(row.Allocatable)
	cell.HighWaterMark.Add(row.HighWaterMark)
	cell.PerCluster = append(cell.PerCluster, *row.DeepCopy())
}

// completeCapacity sets a summed cell's observation time to its oldest
// member observation, or clears it when a member is missing, unavailable,
// or timeless.
func completeCapacity(cell *v1beta1.AcceleratorCapacityStatus, registered int) {
	complete := len(cell.PerCluster) == registered
	for _, row := range cell.PerCluster {
		if !row.ReportAvailable || row.ObservedAt == nil {
			complete = false
			break
		}
		if cell.ObservedAt == nil || row.ObservedAt.Before(cell.ObservedAt) {
			cell.ObservedAt = row.ObservedAt.DeepCopy()
		}
	}
	if !complete {
		cell.ObservedAt = nil
	}
}
