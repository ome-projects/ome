package config

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestDomainDefragmentationDefaults(t *testing.T) {
	want := DomainDefragmentation{
		Enabled:                 boolPtr(false),
		Execute:                 boolPtr(false),
		GangSizes:               []int{16, 8, 4, 2},
		MaxMoves:                10,
		MaxMovesPerWorkload:     1,
		PlacementTimeoutSeconds: 300,
		MaxInFlight:             3,
		MaxMovesPerHour:         20,
		MaxDomainsPerGang:       2,
	}
	if diff := cmp.Diff(want, Default().Policies.DomainDefragmentation); diff != "" {
		t.Fatalf("defaults (-want +got):\n%s", diff)
	}
}

func TestDomainDefragmentationSignedPriority(t *testing.T) {
	cfg, err := Load([]byte("schemaVersion: 1\npolicies:\n  domainDefragmentation:\n    enabled: true\n    topologyKey: topology.example.com/rack\n    reclaimableBelowPriority: -10"))
	if err != nil {
		t.Fatalf("an enabled policy with a topology key rejected: %v", err)
	}
	if below := cfg.Policies.DomainDefragmentation.ReclaimableBelowPriority; below == nil || *below != -10 {
		t.Fatalf("reclaimableBelowPriority = %v, want -10", below)
	}
}

func TestDomainDefragmentationPlacementTimeout(t *testing.T) {
	load := func(seconds int) error {
		_, err := Load([]byte(fmt.Sprintf("schemaVersion: 1\npolicies:\n  domainDefragmentation:\n    placementTimeoutSeconds: %d", seconds)))
		return err
	}
	for _, seconds := range []int{MinPlacementTimeoutSeconds, 300, MaxPlacementTimeoutSeconds} {
		if err := load(seconds); err != nil {
			t.Errorf("placementTimeoutSeconds %d rejected: %v", seconds, err)
		}
	}
	// A migration request cannot carry these.
	for _, seconds := range []int{-1, MinPlacementTimeoutSeconds - 1, MaxPlacementTimeoutSeconds + 1} {
		if err := load(seconds); err == nil || !strings.Contains(err.Error(), "placementTimeoutSeconds") {
			t.Errorf("placementTimeoutSeconds %d: error = %v, want it rejected", seconds, err)
		}
	}
}

func TestDomainDefragmentationRequests(t *testing.T) {
	on, off := true, false
	for name, tc := range map[string]struct {
		enabled, execute *bool
		want             bool
	}{
		"enabled and told to": {&on, &on, true},
		"not told to":         {&on, &off, false},
		"disabled":            {&off, &on, false},
		"unset":               {nil, nil, false},
	} {
		d := DomainDefragmentation{Enabled: tc.enabled, Execute: tc.execute}
		if got := d.Requests(); got != tc.want {
			t.Errorf("%s: Requests = %t, want %t", name, got, tc.want)
		}
	}
}
