package placement

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/placement/capacity"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/placement/resolution"
)

// CapacityConfig locates the shared-name quota roots and member configuration.
// Every duration is explicit; missing configuration holds capacity placement.
type CapacityConfig struct {
	RootName        string
	MaxAge          time.Duration
	StabilityWindow time.Duration
	RefreshInterval time.Duration
}

func (r *Reconciler) capacityNow() time.Time {
	if r.CapacityClock != nil {
		return r.CapacityClock.Now()
	}
	return time.Now()
}

func (c *CapacityConfig) Validate() error {
	if c == nil || strings.TrimSpace(c.RootName) == "" || c.MaxAge <= 0 || c.StabilityWindow <= 0 || c.RefreshInterval <= 0 {
		return fmt.Errorf("capacity placement requires root name and positive freshness, stability, and refresh durations")
	}
	if c.RefreshInterval >= c.MaxAge {
		return fmt.Errorf("capacity refresh interval must be shorter than maximum report age")
	}
	return nil
}

func (r *Reconciler) readSplitCapacity(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, now time.Time) (map[string]capacity.Sample, error) {
	if err := r.Capacity.Validate(); err != nil {
		return nil, err
	}
	members, err := r.resolveSplitDemands(ctx, source, clusters)
	if err != nil {
		return nil, err
	}
	var matched []v1beta1.WorkloadCluster
	demands := make(map[string]capacity.Demand, len(members))
	for _, member := range members {
		matched = append(matched, member.cluster)
		demands[member.cluster.Name] = member.resolved.Demand
	}
	reader := capacity.Reader{Client: r.APIReader, RootName: r.Capacity.RootName, MaxAge: r.Capacity.MaxAge}
	samples, err := reader.Read(ctx, matched, demands, now)
	if err != nil {
		return nil, err
	}
	if err := r.verifySplitSamples(ctx, members, samples); err != nil {
		return nil, err
	}
	return samples, nil
}

// splitMemberDemand is one matched member: its registration and the demand
// resolved on that member. Members stay in the order they were read.
type splitMemberDemand struct {
	cluster  v1beta1.WorkloadCluster
	resolved *resolution.ResolvedDemand
}

// resolveSplitDemands reads each live member that matches the service.
// A failed member read ends selection at that member.
func (r *Reconciler) resolveSplitDemands(parentContext context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster) ([]splitMemberDemand, error) {
	selector, err := placementSelector(source)
	if err != nil || selector == nil {
		return nil, fmt.Errorf("capacity placement requires valid cluster affinity: %v", err)
	}
	desired, err := r.derivedFor(source)
	if err != nil {
		return nil, err
	}
	var members []splitMemberDemand
	for _, cluster := range clusters {
		if _, matches := selector.Match(&cluster); !matches || !cluster.DeletionTimestamp.IsZero() {
			continue
		}
		members, err = r.addSplitMemberDemand(parentContext, source, desired, cluster, members)
		if err != nil {
			return nil, err
		}
	}
	return members, nil
}

// addSplitMemberDemand records a member once its accelerator demand is known.
// Two registrations with the same name cannot supply separate readings.
func (r *Reconciler) addSplitMemberDemand(parentContext context.Context, source, desired *v1beta1.InferenceService, cluster v1beta1.WorkloadCluster, members []splitMemberDemand) ([]splitMemberDemand, error) {
	if slices.ContainsFunc(members, func(member splitMemberDemand) bool { return member.cluster.Name == cluster.Name }) {
		return nil, fmt.Errorf("duplicate capacity registration %q", cluster.Name)
	}
	memberContext, cancel := context.WithTimeout(parentContext, r.placeTimeout())
	demand, err := r.resolveCapacityMember(memberContext, source, desired, cluster.Name, cluster.UID)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("cluster %q demand: %w", cluster.Name, err)
	}
	return append(members, splitMemberDemand{cluster: cluster, resolved: demand}), nil
}

// verifySplitSamples matches each hardware sample to its member demand,
// refuses samples read from changed inputs and attaches the demand contract
// that authorizes member workloads.
func (r *Reconciler) verifySplitSamples(ctx context.Context, members []splitMemberDemand, samples map[string]capacity.Sample) error {
	for _, member := range members {
		sample := samples[member.cluster.Name]
		if err := matchCapacityReport(sample, member.resolved); err != nil {
			return fmt.Errorf("cluster %q: %w", member.cluster.Name, err)
		}
		if err := r.recheckSplitInputs(ctx, member.cluster, member.resolved); err != nil {
			return err
		}
		sample.DemandContract = member.resolved.Contract.DeepCopy()
		samples[member.cluster.Name] = sample
	}
	return nil
}

// recheckSplitInputs checks the registration only after the member's demand
// still matches. Both reads share a deadline.
func (r *Reconciler) recheckSplitInputs(parentContext context.Context, cluster v1beta1.WorkloadCluster, demand *resolution.ResolvedDemand) error {
	memberContext, cancel := context.WithTimeout(parentContext, r.placeTimeout())
	err := demand.Check(memberContext)
	if err == nil {
		_, err = r.plannedClient(memberContext, cluster.Name, cluster.UID)
	}
	cancel()
	if err != nil {
		return fmt.Errorf("cluster %q capacity inputs changed: %w", cluster.Name, err)
	}
	return nil
}

func matchCapacityReport(sample capacity.Sample, demand *resolution.ResolvedDemand) error {
	if sample.DemandFingerprint != demand.Contract.Fingerprint || len(sample.Pools) == 0 {
		return fmt.Errorf("hardware sample and member demand do not share a fingerprint")
	}
	for _, pool := range sample.Pools {
		if pool.ReportUID != demand.Report.UID || pool.ReportResourceVersion != demand.Report.ResourceVersion {
			return fmt.Errorf("fleet hardware and member demand refer to different source reports")
		}
	}
	return nil
}

func (r *Reconciler) resolveCapacityMember(ctx context.Context, source, desired *v1beta1.InferenceService, name string, uid types.UID) (*resolution.ResolvedDemand, error) {
	cl, err := r.plannedClient(ctx, name, uid)
	if err != nil {
		return nil, err
	}
	return r.resolveCapacityOn(ctx, cl, source, desired)
}

func (r *Reconciler) resolveCapacityOn(ctx context.Context, cl client.Client, source, desired *v1beta1.InferenceService) (*resolution.ResolvedDemand, error) {
	if err := r.Capacity.Validate(); err != nil {
		return nil, err
	}
	standing := &v1beta1.InferenceService{}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(desired), standing); apierrors.IsNotFound(err) {
		standing = nil
	} else if err != nil {
		return nil, err
	} else if !isOurDerived(standing, source) || standing.UID == "" || !standing.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("capacity member is not an identified live derived service")
	}
	// The measured unit follows the source ratio; an unresolved fleet floor
	// measures one replica of each component and holds at planning instead.
	var units map[v1beta1.ComponentType]int64
	if minimums, err := splitComponentMinimums(source); err == nil {
		units = protocol.ReplicaUnitRatio(minimums.floors)
	}
	resolver := resolution.Resolver{Client: cl, OperatorNamespace: r.MemberOperatorNamespace, ComponentUnits: units}
	demand, err := resolver.ResolveDemand(ctx, desired, standing, r.Capacity.RootName)
	if err != nil {
		return nil, err
	}
	if err := protocol.ValidateNativeModes(demand.Unit.Modes); err != nil {
		return nil, err
	}
	if err := protocol.ValidateDemandComponents(desired, demand.Contract); err != nil {
		return nil, err
	}
	return demand, nil
}

// checkCapacityApplication resolves against the exact transport used to write.
// The member also checks the accepted demand against its actual rendering.
func (r *Reconciler) checkCapacityApplication(ctx context.Context, cl client.Client, source, desired *v1beta1.InferenceService, assignment *v1beta1.CandidateAllocationStatus) error {
	if assignment.Capacity == nil {
		return nil
	}
	demand, err := r.resolveCapacityOn(ctx, cl, source, desired)
	if err != nil {
		return err
	}
	if !equality.Semantic.DeepEqual(assignment.Capacity.DemandContract, sortedDemandContract(demand)) {
		return fmt.Errorf("member rendering differs from accepted capacity demand")
	}
	for _, pool := range assignment.Capacity.Pools {
		if err := r.checkAcceptedPool(pool, demand); err != nil {
			return err
		}
	}
	return nil
}

// sortedDemandContract is the resolved contract with its components in name
// order, the order the accepted sample stores them in.
func sortedDemandContract(demand *resolution.ResolvedDemand) *v1beta1.PlacementDemandContract {
	contract := demand.Contract.DeepCopy()
	slices.SortFunc(contract.Components, func(a, b v1beta1.PlacementComponentDemand) int { return cmp.Compare(a.Component, b.Component) })
	return contract
}

// checkAcceptedPool checks one accepted hardware pool against the member's
// current report: the same report, exactly one row of the pool's resource and
// flavor, with the accepted amount and attribution, observed recently enough.
func (r *Reconciler) checkAcceptedPool(pool v1beta1.PlacementCapacityPool, demand *resolution.ResolvedDemand) error {
	if pool.ReportUID != demand.Report.UID {
		return fmt.Errorf("accepted member capacity report changed before application")
	}
	matched := false
	for _, hardware := range demand.Hardware {
		if hardware.ResourceName != pool.ResourceName || hardware.ResourceFlavor != pool.ResourceFlavor {
			continue
		}
		if matched || !hardwareMatchesPool(hardware, pool, demand.Demand.PrimaryUnits) {
			return fmt.Errorf("accepted member hardware changed before application")
		}
		if !r.hardwareObservedWithinAge(hardware) {
			return fmt.Errorf("member hardware report is stale before application")
		}
		matched = true
	}
	if !matched {
		return fmt.Errorf("accepted member hardware pool is missing before application")
	}
	return nil
}

// hardwareMatchesPool reports whether a hardware row still carries the
// accepted amount, counted in primary units of the demand ratio, under the
// accepted attribution. An attribution without node labels equals one with
// an empty label set.
func hardwareMatchesPool(hardware v1beta1.AcceleratorCapacityStatus, pool v1beta1.PlacementCapacityPool, primaryUnits int64) bool {
	// Accepted evidence counts hardware in primary units of the ratio.
	units := max(primaryUnits, 1)
	scaled := hardware.Allocatable.DeepCopy()
	scaled.Mul(units)
	return scaled.Cmp(*resource.NewQuantity(pool.Allocatable, resource.DecimalSI)) == 0 &&
		equality.Semantic.DeepEqual(hardware.Attribution, &pool.Attribution)
}

// hardwareObservedWithinAge reports whether a row was observed at a known
// time that is not in the future and younger than the configured maximum age.
func (r *Reconciler) hardwareObservedWithinAge(hardware v1beta1.AcceleratorCapacityStatus) bool {
	now := r.capacityNow()
	return hardware.ObservedAt != nil && !hardware.ObservedAt.After(now) && now.Sub(hardware.ObservedAt.Time) < r.Capacity.MaxAge
}
