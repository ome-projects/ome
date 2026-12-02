package routing

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// targetChecker remembers cluster names for one observation request.
type targetChecker struct {
	kind       string
	owner      types.UID
	mapKey     types.NamespacedName
	policyRule func(Target) error
	seen       map[string]struct{}
}

// normalizeTargets returns a sorted copy with canonical endpoints once every target passes.
// The callback sees the original targets in request order.
func normalizeTargets(kind string, ownerUID types.UID, mapKey types.NamespacedName, targets []Target, policyRule func(Target) error) ([]Target, error) {
	checker := targetChecker{
		kind:       kind,
		owner:      ownerUID,
		mapKey:     mapKey,
		policyRule: policyRule,
		seen:       make(map[string]struct{}, len(targets)),
	}
	normalized := make([]Target, len(targets))
	for i, target := range targets {
		checked, err := checker.normalizeTarget(target)
		if err != nil {
			return nil, err
		}
		normalized[i] = checked
	}
	slices.SortFunc(normalized, func(a, b Target) int { return strings.Compare(a.Cluster, b.Cluster) })
	return normalized, nil
}

// normalizeTarget returns the first error for this target.
func (checker targetChecker) normalizeTarget(target Target) (Target, error) {
	if err := checker.checkIdentity(target); err != nil {
		return Target{}, err
	}
	if err := checker.runPolicyRule(target); err != nil {
		return Target{}, err
	}
	if err := checker.recordClusterName(target.Cluster); err != nil {
		return Target{}, err
	}
	return checker.withCanonicalEndpoint(target)
}

// checkIdentity requires the target and request to name the same owner and TrafficMap.
func (checker targetChecker) checkIdentity(target Target) error {
	if target.OwnerUID == "" {
		return fmt.Errorf("%s target cluster %q has an empty owner UID", checker.kind, target.Cluster)
	}
	if target.OwnerUID != checker.owner {
		return fmt.Errorf("%s target cluster %q has owner UID %q, want %q",
			checker.kind, target.Cluster, target.OwnerUID, checker.owner)
	}
	if target.Map.Namespace == "" || target.Map.Name == "" {
		return fmt.Errorf("%s target cluster %q has an empty TrafficMap identity", checker.kind, target.Cluster)
	}
	if target.Map != checker.mapKey {
		return fmt.Errorf("%s target cluster %q belongs to TrafficMap %q, want %q",
			checker.kind, target.Cluster, target.Map.String(), checker.mapKey.String())
	}
	return nil
}

// runPolicyRule accepts the target when the caller supplies no rule.
func (checker targetChecker) runPolicyRule(target Target) error {
	if checker.policyRule == nil {
		return nil
	}
	return checker.policyRule(target)
}

// recordClusterName remembers each name so the request can detect a second target for that cluster.
func (checker targetChecker) recordClusterName(cluster string) error {
	if cluster == "" {
		return fmt.Errorf("%s target cluster is empty", checker.kind)
	}
	if _, found := checker.seen[cluster]; found {
		return fmt.Errorf("%s target cluster %q is duplicated", checker.kind, cluster)
	}
	checker.seen[cluster] = struct{}{}
	return nil
}

// withCanonicalEndpoint keeps the caller's target intact when it sets the canonical address.
func (checker targetChecker) withCanonicalEndpoint(target Target) (Target, error) {
	endpoint, err := CanonicalEndpoint(target.URL)
	if err != nil {
		return Target{}, fmt.Errorf("%s target cluster %q: %w", checker.kind, target.Cluster, err)
	}
	target.OwnerUID = checker.owner
	target.Map = checker.mapKey
	target.URL = endpoint
	return target, nil
}

// advanceDeadline returns the next deadline of a periodic observation: one
// period from now when none was set, the deadline itself while it is still
// ahead, and otherwise the first multiple of the period past now, so a missed
// deadline keeps its phase.
func advanceDeadline(deadline, now time.Time, period time.Duration) time.Time {
	if deadline.IsZero() {
		return now.Add(period)
	}
	if deadline.After(now) {
		return deadline
	}
	return deadline.Add((now.Sub(deadline)/period + 1) * period)
}
