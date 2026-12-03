package placement

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/affinity"
	"sigs.k8s.io/ome/pkg/placement/plan"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/placement/resolution"
)

var errMemberAbsent = errors.New("standing member disappeared before refresh")

type backendContextKey struct{}
type backendTargetKey struct{}
type backendTarget struct {
	cluster   string
	uid       types.UID
	transport workloadcluster.SelectivelyCachingClient
}

type backendPreflight struct {
	sourceUID types.UID
	clusters  map[string]types.UID
	condition policyCondition
}

// resolvedBackend keeps one member's resolved backend with the registration
// identity it was read under, so the recheck reads both from one record.
type resolvedBackend struct {
	backend              *resolution.Runtime
	registrationIdentity types.UID
}

func backendCondition(status corev1.ConditionStatus, reason, message string) policyCondition {
	return policyCondition{condType: v1beta1.PlacementBackendReady, cond: apis.Condition{Type: v1beta1.PlacementBackendReady, Status: status, Reason: reason, Message: message}}
}

func unverifiedBackend(ctx context.Context, source *v1beta1.InferenceService) context.Context {
	return context.WithValue(ctx, backendContextKey{}, &backendPreflight{sourceUID: source.UID, condition: backendCondition(corev1.ConditionUnknown, "BackendNotObserved", "Member runtime backends have not been verified in this reconcile")})
}

// preflightBackends verifies runtime inputs independently of hardware reports.
// Per-member failures restrict eligibility; capacity needs the entire matched set.
func (r *Reconciler) preflightBackends(ctx context.Context, source *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, candidates []string) (context.Context, error) {
	state := &backendPreflight{sourceUID: source.UID, clusters: map[string]types.UID{}, condition: backendCondition(corev1.ConditionTrue, "OMENativeResolved", "Every target component resolves to OMENative")}
	desired, err := r.derivedFor(source)
	if err == nil {
		err = r.resolveBackendTargets(ctx, source, desired, clusters, candidates, state)
	}
	if err != nil {
		status, reason := corev1.ConditionUnknown, "BackendUnknown"
		if errors.Is(err, resolution.ErrUnsupportedBackend) {
			status, reason = corev1.ConditionFalse, "UnsupportedPlacementBackend"
		}
		state.condition = backendCondition(status, reason, err.Error())
		if placementMode(source) != v1beta1.PlacementModeSplitByCapacity && len(state.clusters) > 0 {
			err = nil
		}
	}
	return context.WithValue(ctx, backendContextKey{}, state), err
}

// resolveBackendTargets checks members before placement uses their connections.
// A duplicate name ends the first pass and leaves earlier records in place.
func (r *Reconciler) resolveBackendTargets(ctx context.Context, source, desired *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, candidates []string, state *backendPreflight) error {
	filter, err := backendTargetFilterFor(source, candidates)
	if err != nil {
		return err
	}
	resolved, failures, aborted := r.collectClusterBackends(ctx, source, desired, clusters, filter)
	if aborted == nil {
		failures = append(failures, r.recheckClusterBackends(ctx, resolved)...)
	}
	state.recordResolvedIdentities(resolved)
	if aborted != nil {
		return aborted
	}
	return errors.Join(failures...)
}

// recordResolvedIdentities stores the registration identity of every member
// that remains resolved, for the writes that follow in this pass.
func (s *backendPreflight) recordResolvedIdentities(resolved map[string]resolvedBackend) {
	for name, entry := range resolved {
		s.clusters[name] = entry.registrationIdentity
	}
}

// backendTargetFilter holds the selector and candidate rules shared by all members.
type backendTargetFilter struct {
	selector   *affinity.Selector
	split      bool
	candidates []string
}

// backendTargetFilterFor compiles the placement selector and reads whether
// the source splits traffic, which decides if candidates restrict the set.
func backendTargetFilterFor(source *v1beta1.InferenceService, candidates []string) (backendTargetFilter, error) {
	selector, err := placementSelector(source)
	if err != nil {
		return backendTargetFilter{}, err
	}
	mode := placementMode(source)
	return backendTargetFilter{
		selector:   selector,
		split:      mode == v1beta1.PlacementModeSplit || mode == v1beta1.PlacementModeSplitByCapacity,
		candidates: candidates,
	}, nil
}

// excludes checks the candidate list only outside the two split modes.
// Every mode skips deleting members and selector mismatches.
func (f backendTargetFilter) excludes(cluster *v1beta1.WorkloadCluster) bool {
	_, matched := f.selector.Match(cluster)
	return !cluster.DeletionTimestamp.IsZero() || !matched || (!f.split && !slices.Contains(f.candidates, cluster.Name))
}

// collectClusterBackends resolves one backend per eligible member and keeps
// it with its registration identity. A repeated member name aborts the pass.
func (r *Reconciler) collectClusterBackends(ctx context.Context, source, desired *v1beta1.InferenceService, clusters []v1beta1.WorkloadCluster, filter backendTargetFilter) (map[string]resolvedBackend, []error, error) {
	resolved := map[string]resolvedBackend{}
	seen := map[string]bool{}
	var failures []error
	for _, cluster := range clusters {
		if filter.excludes(&cluster) {
			continue
		}
		if seen[cluster.Name] {
			return resolved, failures, fmt.Errorf("duplicate backend target %q", cluster.Name)
		}
		seen[cluster.Name] = true
		backend, err := r.resolveOneBackend(ctx, source, desired, cluster)
		if err != nil {
			failures = append(failures, fmt.Errorf("cluster %q backend: %w", cluster.Name, err))
			continue
		}
		resolved[cluster.Name] = resolvedBackend{backend: backend, registrationIdentity: cluster.UID}
	}
	return resolved, failures, nil
}

// resolveOneBackend opens the member connection and resolves its runtime
// backend for the desired service.
func (r *Reconciler) resolveOneBackend(ctx context.Context, source, desired *v1beta1.InferenceService, cluster v1beta1.WorkloadCluster) (*resolution.Runtime, error) {
	memberContext, cancel := context.WithTimeout(ctx, r.placeTimeout())
	member, err := r.plannedClient(memberContext, cluster.Name, cluster.UID)
	var backend *resolution.Runtime
	if err == nil {
		backend, err = r.resolveMemberBackend(memberContext, member, source, desired)
	}
	cancel()
	return backend, err
}

// recheckClusterBackends verifies that resolved inputs did not change after
// resolution, in member name order. A changed member loses its entry.
func (r *Reconciler) recheckClusterBackends(ctx context.Context, resolved map[string]resolvedBackend) []error {
	var failures []error
	for _, name := range slices.Sorted(maps.Keys(resolved)) {
		if err := r.recheckOneBackend(ctx, name, resolved[name]); err != nil {
			delete(resolved, name)
			failures = append(failures, fmt.Errorf("cluster %q backend inputs changed: %w", name, err))
		}
	}
	return failures
}

// recheckOneBackend revalidates one resolved backend and its member
// connection against the registration identity recorded at resolution.
func (r *Reconciler) recheckOneBackend(ctx context.Context, name string, resolved resolvedBackend) error {
	memberContext, cancel := context.WithTimeout(ctx, r.placeTimeout())
	err := resolved.backend.Check(memberContext)
	if err == nil {
		_, err = r.plannedClient(memberContext, name, resolved.registrationIdentity)
	}
	cancel()
	return err
}

func (r *Reconciler) resolveMemberBackend(ctx context.Context, cl client.Client, source, desired *v1beta1.InferenceService) (*resolution.Runtime, error) {
	standing, err := getMemberService(ctx, cl, client.ObjectKeyFromObject(desired))
	if err != nil {
		return nil, err
	}
	if standing != nil && !isOurDerived(standing, source) {
		return nil, fmt.Errorf("backend target is not owned by this placement source")
	}
	return r.resolveStandingBackend(ctx, cl, desired, standing)
}

// resolveStandingBackend resolves the member runtime for desired against the
// owned member service standing, or against its absence when standing is nil.
func (r *Reconciler) resolveStandingBackend(ctx context.Context, cl client.Client, desired, standing *v1beta1.InferenceService) (*resolution.Runtime, error) {
	resolver := resolution.Resolver{Client: cl, OperatorNamespace: r.MemberOperatorNamespace}
	policy, err := protocol.FromDerived(desired)
	if err != nil {
		return nil, err
	}
	if policy != nil && len(policy.ReplicaFloors) > 0 {
		backend, _, err := resolver.ResolveAssignedCluster(ctx, desired, standing)
		if err != nil {
			return nil, err
		}
		if err := protocol.CheckReplicaFloors(policy.ReplicaFloors, backend.Engine, backend.Decoder, backend.Router); err != nil {
			return nil, err
		}
		return backend, nil
	}
	return resolver.ResolveNative(ctx, desired, standing)
}

// backendClient uses the registration identity checked before fan-out. Direct
// callers still require a currently identified registry entry and transport.
func (r *Reconciler) backendClient(ctx context.Context, source *v1beta1.InferenceService, name string) (client.WithWatch, backendTarget, error) {
	state, _ := ctx.Value(backendContextKey{}).(*backendPreflight)
	var uid types.UID
	if state != nil {
		if state.sourceUID != source.UID || state.clusters[name] == "" {
			return nil, backendTarget{}, fmt.Errorf("member backend preflight has no authority for this source")
		}
		uid = state.clusters[name]
	} else {
		if r.APIReader == nil {
			return nil, backendTarget{}, fmt.Errorf("backend verification requires a direct registry reader")
		}
		cluster := &v1beta1.WorkloadCluster{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, cluster); err != nil {
			return nil, backendTarget{}, err
		}
		uid = cluster.UID
	}
	cl, transport, err := r.plannedTransport(ctx, name, uid)
	return cl, backendTarget{cluster: name, uid: uid, transport: transport}, err
}

func (r *Reconciler) checkSourceSnapshot(ctx context.Context, source *v1beta1.InferenceService) error {
	if r.APIReader == nil {
		return fmt.Errorf("placement mutation requires a direct source reader")
	}
	current := &v1beta1.InferenceService{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(source), current); err != nil {
		return err
	}
	if !plan.SameSnapshot(source, current) || !equality.Semantic.DeepEqual(source.Spec, current.Spec) {
		return plan.ErrStaleSnapshot
	}
	return nil
}

func (r *Reconciler) checkBackendTransport(ctx context.Context, cluster string) error {
	target, ok := ctx.Value(backendTargetKey{}).(backendTarget)
	if !ok || target.cluster != cluster {
		return fmt.Errorf("member write has no verified transport")
	}
	_, current, err := r.plannedTransport(ctx, cluster, target.uid)
	if err != nil {
		return err
	}
	if current != target.transport {
		return fmt.Errorf("member connection changed during backend verification")
	}
	return nil
}

func verifiedBackendCandidates(ctx context.Context, candidates []string) []string {
	state, _ := ctx.Value(backendContextKey{}).(*backendPreflight)
	return slices.DeleteFunc(slices.Clone(candidates), func(name string) bool {
		return state == nil || state.clusters[name] == ""
	})
}
