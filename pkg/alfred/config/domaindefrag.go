package config

import (
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation"
)

// DomainDefragmentation is the topology-domain defragmentation policy's block
// (policies.domainDefragmentation). A domain is a group of nodes wired closely
// together, such as a rack, and a gang is an Instance whose pods need several
// nodes of one domain. The policy plans the Instance moves that leave more
// domains with room for a large gang, and reports the plan. With Execute it
// also requests the moves that a waiting gang needs.
type DomainDefragmentation struct {
	Enabled *bool `json:"enabled"`
	// TopologyKey is the node label whose value names a node's domain: the
	// label the scheduler places gangs by.
	TopologyKey string `json:"topologyKey"`
	// GangSizes are the gang sizes, in nodes, the reported plan makes room
	// for. A larger size ranks before a smaller one. A waiting gang is
	// served whatever its size.
	GangSizes []int `json:"gangSizes"`
	// MaxMoves bounds the Instances one plan moves in one hardware pool. It
	// also bounds the moves requested in one pass in one pool, and the
	// moves requested out of one domain for one waiting gang in a day.
	MaxMoves int `json:"maxMoves"`
	// MaxMovesPerWorkload bounds the Instances of one InferenceService one
	// plan moves.
	MaxMovesPerWorkload int `json:"maxMovesPerWorkload"`
	// ReclaimableBelowPriority counts a node as free when every accelerator
	// pod on it runs outside OME with a priority below this value. The
	// scheduler can preempt such a pod for a pod at or above this value, so
	// an Instance with a pod below it is not planned. Unset, only a node
	// with no accelerator pod is free.
	ReclaimableBelowPriority *int32 `json:"reclaimableBelowPriority"`

	// Execute lets Alfred request the moves that make room for a gang that
	// is waiting for it. It takes effect in execute mode with migration API
	// v2. Unset or false, the policy only reports.
	Execute *bool `json:"execute"`
	// PlacementTimeoutSeconds ends a requested move whose replacement is
	// not bound to nodes of the planned domain in this time. It is between
	// MinPlacementTimeoutSeconds and MaxPlacementTimeoutSeconds.
	PlacementTimeoutSeconds int `json:"placementTimeoutSeconds"`
	// MaxInFlight bounds the requested moves that run at once.
	MaxInFlight int `json:"maxInFlight"`
	// MaxMovesPerHour bounds the moves requested in any hour.
	MaxMovesPerHour int `json:"maxMovesPerHour"`
	// MaxDomainsPerGang bounds the domains freed for one waiting gang in a
	// day. A gang that got that many and still does not run gets no new
	// domain until the day has passed.
	MaxDomainsPerGang int `json:"maxDomainsPerGang"`
}

// The placement timeout a migration request may carry, in seconds.
const (
	MinPlacementTimeoutSeconds = 30
	MaxPlacementTimeoutSeconds = 7200
)

// Requests reports whether the policy is told to request moves.
func (d *DomainDefragmentation) Requests() bool {
	return d.Enabled != nil && *d.Enabled && d.Execute != nil && *d.Execute
}

func (d *DomainDefragmentation) applyDefaults() {
	if d.Enabled == nil {
		d.Enabled = boolPtr(false)
	}
	if len(d.GangSizes) == 0 {
		d.GangSizes = []int{16, 8, 4, 2}
	}
	defaultInt(&d.MaxMoves, 10)
	defaultInt(&d.MaxMovesPerWorkload, 1)
	if d.Execute == nil {
		d.Execute = boolPtr(false)
	}
	defaultInt(&d.PlacementTimeoutSeconds, 300)
	defaultInt(&d.MaxInFlight, 3)
	defaultInt(&d.MaxMovesPerHour, 20)
	defaultInt(&d.MaxDomainsPerGang, 2)
}

func (d *DomainDefragmentation) validate() error {
	if *d.Enabled && d.TopologyKey == "" {
		return fmt.Errorf("policies.domainDefragmentation.topologyKey must name a node label when the policy is enabled")
	}
	if d.TopologyKey != "" && len(validation.IsQualifiedName(d.TopologyKey)) != 0 {
		return fmt.Errorf("policies.domainDefragmentation.topologyKey is invalid: %q", d.TopologyKey)
	}
	seen := map[int]bool{}
	for _, size := range d.GangSizes {
		if size <= 0 {
			return fmt.Errorf("policies.domainDefragmentation.gangSizes entries must be positive, got %v", d.GangSizes)
		}
		if seen[size] {
			return fmt.Errorf("policies.domainDefragmentation.gangSizes has duplicate size %d", size)
		}
		seen[size] = true
	}
	for _, p := range []struct {
		name  string
		value int
	}{
		{"maxMoves", d.MaxMoves},
		{"maxMovesPerWorkload", d.MaxMovesPerWorkload},
		{"placementTimeoutSeconds", d.PlacementTimeoutSeconds},
		{"maxInFlight", d.MaxInFlight},
		{"maxMovesPerHour", d.MaxMovesPerHour},
		{"maxDomainsPerGang", d.MaxDomainsPerGang},
	} {
		if p.value <= 0 {
			return fmt.Errorf("policies.domainDefragmentation.%s must be positive, got %d", p.name, p.value)
		}
	}
	if d.PlacementTimeoutSeconds < MinPlacementTimeoutSeconds || d.PlacementTimeoutSeconds > MaxPlacementTimeoutSeconds {
		return fmt.Errorf("policies.domainDefragmentation.placementTimeoutSeconds must be between %d and %d, got %d",
			MinPlacementTimeoutSeconds, MaxPlacementTimeoutSeconds, d.PlacementTimeoutSeconds)
	}
	return nil
}
