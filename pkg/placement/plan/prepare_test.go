package plan

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestPlanIdentity(t *testing.T) {
	for _, tt := range []struct {
		name      string
		mutate    func(*v1beta1.InferenceService, *Proposal)
		unchanged bool
	}{
		{name: "same input", unchanged: true},
		{name: "term order", unchanged: true, mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			a := p.Assignments["member-b"]
			a.MatchingTerms = []int32{0, 2}
			p.Assignments["member-b"] = a
		}},
		{name: "heartbeat", unchanged: true, mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			a := p.Assignments["member-a"]
			a.Capacity.Pools[0].ObservedAt.Time = a.Capacity.Pools[0].ObservedAt.Add(time.Minute)
			a.Capacity.Pools[0].ReportResourceVersion = "2"
		}},
		{name: "source incarnation", mutate: func(s *v1beta1.InferenceService, _ *Proposal) { s.UID = "source-b" }},
		{name: "source generation", mutate: func(s *v1beta1.InferenceService, _ *Proposal) { s.Generation++ }},
		{name: "resolved demand", mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			p.Assignments["member-a"].Capacity.DemandFingerprint = strings.Repeat("d", 64)
			p.Assignments["member-a"].Capacity.DemandContract.Fingerprint = strings.Repeat("d", 64)
		}},
		{name: "component order", unchanged: true, mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			slices.Reverse(p.Assignments["member-a"].Capacity.DemandContract.Components)
		}},
		{name: "component rendering", mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			p.Assignments["member-a"].Capacity.DemandContract.Components[0].RenderingHash = strings.Repeat("d", 64)
		}},
		{name: "hardware", mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			a := p.Assignments["member-a"]
			a.Capacity.Pools[0].Allocatable = 10
			a.Capacity.Replicas = 5
		}},
		{name: "report incarnation", mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			p.Assignments["member-a"].Capacity.Pools[0].ReportUID = "report-b"
		}},
		{name: "flavor incarnation", mutate: func(_ *v1beta1.InferenceService, p *Proposal) {
			p.Assignments["member-a"].Capacity.Pools[0].Attribution.FlavorUID = "flavor-b"
		}},
		{name: "unassigned floor", mutate: func(_ *v1beta1.InferenceService, p *Proposal) { p.UnassignedReplicas = 2 }},
		{name: "original unassigned floor", mutate: func(_ *v1beta1.InferenceService, p *Proposal) { p.OriginalUnassignedReplicas = 2 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			proposal := proposalFixture()
			a := proposal.Assignments["member-a"]
			a.Weight = nil
			a.Capacity = capacityFixture()
			proposal.Assignments["member-a"] = a
			first, err := prepare(source, proposal)
			if err != nil {
				t.Fatal(err)
			}
			before := first.DeepCopy()
			if tt.mutate != nil {
				tt.mutate(source, &proposal)
			}
			got, err := prepare(source, proposal)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.unchanged, first.Plan.ID == got.Plan.ID); diff != "" {
				t.Fatalf("stable identity:\n%s", diff)
			}
			if diff := cmp.Diff(before, first); diff != "" {
				t.Fatalf("input aliased output:\n%s", diff)
			}
			if tt.unchanged && tt.name == "heartbeat" {
				store := storeFixture(t, source)
				// Refreshing a report keeps the capacity sample the plan accepted.
				stored := mustPersist(t, store, source, proposal)
				proposal.Assignments["member-a"].Capacity.Pools[0].ReportResourceVersion = "3"
				again := mustPersist(t, store, stored, proposal)
				if diff := cmp.Diff(stored, again); diff != "" {
					t.Fatal(diff)
				}
			}
		})
	}
}

func TestInvalidProposal(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*Proposal, *v1beta1.CandidateAllocationStatus)
	}{
		{name: "missing input digest", mutate: func(p *Proposal, _ *v1beta1.CandidateAllocationStatus) { p.InputDigest = "" }},
		{name: "negative unassigned", mutate: func(p *Proposal, _ *v1beta1.CandidateAllocationStatus) { p.UnassignedReplicas = -1 }},
		{name: "negative original unassigned", mutate: func(p *Proposal, _ *v1beta1.CandidateAllocationStatus) { p.OriginalUnassignedReplicas = -1 }},
		{name: "empty cluster name", mutate: func(p *Proposal, _ *v1beta1.CandidateAllocationStatus) { p.Assignments[""] = p.Assignments["member-b"] }},
		{name: "missing cluster identity", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.ClusterUID = "" }},
		{name: "negative original", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.OriginalReplicas = -1 }},
		{name: "negative current", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas = -1 }},
		{name: "negative desired", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.DesiredReplicas = -1 }},
		{name: "negative weight", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity = nil
			a.Weight = ptr.To(int64(-1))
		}},
		{name: "ambiguous weight", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.Weight = ptr.To(int64(1)) }},
		{name: "negative term", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.MatchingTerms = []int32{-1} }},
		{name: "duplicate term", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.MatchingTerms = []int32{1, 1} }},
		{name: "missing demand fingerprint", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.Capacity.DemandFingerprint = "" }},
		{name: "missing rendering contract", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.Capacity.DemandContract = nil }},
		{name: "mismatched rendering contract", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity.DemandContract.Fingerprint = strings.Repeat("d", 64)
		}},
		{name: "invalid rendering hash", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity.DemandContract.Components[0].RenderingHash = "invalid"
		}},
		{name: "missing pool evidence", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.Capacity.Pools = nil }},
		{name: "incomplete attribution", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity.Pools[0].Attribution.Complete = false
		}},
		{name: "inconsistent capacity", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) { a.Capacity.Replicas++ }},
		{name: "duplicate pool", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity.Pools = append(a.Capacity.Pools, a.Capacity.Pools[0])
		}},
		{name: "incoherent report", mutate: func(_ *Proposal, a *v1beta1.CandidateAllocationStatus) {
			pool := a.Capacity.Pools[0]
			pool.ResourceName = "example.com/accelerator"
			pool.ReportUID = "report-b"
			a.Capacity.Pools = append(a.Capacity.Pools, pool)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			proposal := proposalFixture()
			a := proposal.Assignments["member-a"]
			a.Weight = nil
			a.Capacity = capacityFixture()
			tt.mutate(&proposal, &a)
			proposal.Assignments["member-a"] = a
			got, err := prepare(sourceFixture(), proposal)
			if err == nil || got != nil {
				t.Fatalf("want rejection, got %v, %v", got, err)
			}
		})
	}
}

// checkAssignment verifies that each decision preserves the input and returns either a complete copy or the expected error.
func checkAssignment(t *testing.T, source *v1beta1.InferenceService, proposal Proposal, input v1beta1.CandidateAllocationStatus, wantError string) *v1beta1.CandidateAllocationStatus {
	t.Helper()
	before := input.DeepCopy()
	got, err := validateAssignment(source, proposal, "member", input)
	if diff := cmp.Diff(before, &input); diff != "" {
		t.Fatalf("assignment changed during validation (-before +after):\n%s", diff)
	}
	if wantError == "" {
		if err != nil || got == nil {
			t.Fatalf("want a valid allocation, got %v, %v", got, err)
		}
	} else if got != nil || err == nil || !strings.HasPrefix(err.Error(), `cluster "member"`) || !strings.Contains(err.Error(), wantError) {
		t.Fatalf("want nil allocation and a cluster error containing %q, got %v, %v", wantError, got, err)
	}
	return got
}

// TestAssignmentReplicaPolicies checks which count or policy error the operator sees first.
func TestAssignmentReplicaPolicies(t *testing.T) {
	policy := fullHomeProposal().Assignments["member-a"].CurrentHome
	missingIntent := &v1beta1.PlacementHomePolicy{}
	missingComponents := &v1beta1.PlacementHomePolicy{InputDigest: "intent"}
	zeroRouter := policy.DeepCopy()
	zeroRouter.ReplicaFloors[1].Replicas = 0

	for _, row := range []struct {
		name       string
		allocation v1beta1.CandidateAllocationStatus
		pause      bool
		wantError  string
	}{
		{"negative count before missing policy", v1beta1.CandidateAllocationStatus{OriginalReplicas: -1, DesiredReplicas: 1}, false,
			"requires an identity and nonnegative"},
		{"missing desired policy before invalid current policy", v1beta1.CandidateAllocationStatus{DesiredReplicas: 1, CurrentHome: missingIntent}, false,
			"full-policy counts require resolved"},
		{"current policy before desired policy", v1beta1.CandidateAllocationStatus{CurrentHome: missingIntent, DesiredHome: missingComponents}, false,
			"requires source intent identity"},
		{"desired policy before reservation counts", v1beta1.CandidateAllocationStatus{CurrentHome: policy, DesiredHome: missingComponents}, false,
			"require an engine or decoder"},
		{"one current replica still needs the reserved count during drain", v1beta1.CandidateAllocationStatus{CurrentHome: policy, CurrentReplicas: 1, DrainRequested: true}, false,
			`cluster "member" current`},
		{"paused placement requires positive desired component counts", v1beta1.CandidateAllocationStatus{DesiredHome: zeroRouter, DesiredReplicas: 3}, true,
			"placement movement requires a positive router"},
		{"unpaused placement allows a zero desired component count", v1beta1.CandidateAllocationStatus{DesiredHome: zeroRouter, DesiredReplicas: 3}, false, ""},
		{"desired count before current count during drain", v1beta1.CandidateAllocationStatus{CurrentHome: policy, CurrentReplicas: 1, DesiredHome: policy, DrainRequested: true}, false,
			`cluster "member" desired`},
		{"current count before weight", v1beta1.CandidateAllocationStatus{CurrentHome: policy, Weight: ptr.To(int64(-1))}, false,
			`cluster "member" current`},
	} {
		t.Run(row.name, func(t *testing.T) {
			row.allocation.ClusterUID = "registration"
			checkAssignment(t, sourceFixture(), Proposal{Mode: v1beta1.PlacementModeAll, PauseSurge: row.pause}, row.allocation, row.wantError)
		})
	}
}

// TestAssignmentMatchesAndCapacity checks which errors a cluster's weights, affinity and capacity can produce.
func TestAssignmentMatchesAndCapacity(t *testing.T) {
	source := sourceFixture()
	source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
	source.Spec.Engine = &v1beta1.EngineSpec{}
	invalidComponent := []v1beta1.ComponentAffinityMatch{{Component: "other"}}
	invalidCapacity := capacityFixture()
	invalidCapacity.Replicas++

	for _, row := range []struct {
		name       string
		allocation v1beta1.CandidateAllocationStatus
		wantError  string
	}{
		{"zero static weight without capacity", v1beta1.CandidateAllocationStatus{Weight: ptr.To(int64(0))}, ""},
		{"zero static weight beside capacity before term checks", v1beta1.CandidateAllocationStatus{Weight: ptr.To(int64(0)), Capacity: invalidCapacity, MatchingTerms: []int32{-1}},
			`cluster "member" requires a nonnegative static weight or capacity, not both`},
		{"term indexes before component matches", v1beta1.CandidateAllocationStatus{MatchingTerms: []int32{2, 0, 2}, ComponentMatches: invalidComponent},
			`cluster "member" matching terms must be distinct nonnegative indexes`},
		{"unknown component before capacity", v1beta1.CandidateAllocationStatus{ComponentMatches: invalidComponent, Capacity: invalidCapacity},
			`cluster "member": component match names unsupported component "other"`},
		{"duplicate component", v1beta1.CandidateAllocationStatus{ComponentMatches: []v1beta1.ComponentAffinityMatch{{Component: v1beta1.RouterComponent}, {Component: v1beta1.RouterComponent}}},
			`cluster "member": component "router" has more than one match`},
		{"negative component weight", v1beta1.CandidateAllocationStatus{ComponentMatches: []v1beta1.ComponentAffinityMatch{{Component: v1beta1.DecoderComponent, Weight: ptr.To(int64(-1))}}},
			`cluster "member": component "decoder" requires a nonnegative static weight, and none beside capacity`},
		{"component weight beside capacity", v1beta1.CandidateAllocationStatus{ComponentMatches: []v1beta1.ComponentAffinityMatch{{Component: v1beta1.EngineComponent, Weight: ptr.To(int64(0))}}, Capacity: invalidCapacity},
			`cluster "member": component "engine" requires a nonnegative static weight, and none beside capacity`},
		{"zero desired replicas still require valid supplied capacity", v1beta1.CandidateAllocationStatus{Capacity: invalidCapacity},
			"capacity replicas do not match pool"},
		{"capacity sample before service component inventory", v1beta1.CandidateAllocationStatus{Capacity: invalidCapacity, DesiredReplicas: 1},
			"capacity replicas do not match pool"},
		{"positive desired replicas require capacity", v1beta1.CandidateAllocationStatus{DesiredReplicas: 1},
			`cluster "member" positive capacity allocation requires demand authority`},
		{"demand must match the declared service components", v1beta1.CandidateAllocationStatus{DesiredReplicas: 1, Capacity: capacityFixture()},
			`cluster "member": placement demand names an undeclared component "decoder"`},
	} {
		t.Run(row.name, func(t *testing.T) {
			row.allocation.ClusterUID = "registration"
			checkAssignment(t, source, Proposal{}, row.allocation, row.wantError)
		})
	}
}

// TestAssignmentWeightErrorNamesTheCluster checks which of two assignments the operator needs to correct.
func TestAssignmentWeightErrorNamesTheCluster(t *testing.T) {
	for _, member := range []string{"member-a", "member-b"} {
		t.Run(member, func(t *testing.T) {
			proposal := proposalFixture()
			input := proposal.Assignments[member]
			input.Weight = ptr.To(int64(-1))
			proposal.Assignments[member] = input

			result, err := prepare(sourceFixture(), proposal)
			want := `cluster "` + member + `" requires a nonnegative static weight or capacity, not both`
			if result != nil || err == nil || err.Error() != want {
				t.Fatalf("want a rejected plan with error %q, got %v, %v", want, result, err)
			}
		})
	}
}

// TestAssignmentOrdersAnIndependentCopy checks the stored order and the caller's ownership of the input.
func TestAssignmentOrdersAnIndependentCopy(t *testing.T) {
	proposal := fullHomeProposal()
	input := proposal.Assignments["member-a"]
	slices.Reverse(input.CurrentHome.ReplicaFloors)
	slices.Reverse(input.DesiredHome.ReplicaFloors)
	input.MatchingTerms = []int32{2, 0}
	input.ComponentMatches = []v1beta1.ComponentAffinityMatch{{Component: v1beta1.RouterComponent}, {Component: v1beta1.DecoderComponent}}
	input.Capacity = capacityFixture()
	before := input.DeepCopy()
	want := input.DeepCopy()
	slices.Reverse(want.CurrentHome.ReplicaFloors)
	slices.Reverse(want.DesiredHome.ReplicaFloors)
	slices.Reverse(want.MatchingTerms)
	slices.Reverse(want.ComponentMatches)
	slices.Reverse(want.Capacity.DemandContract.Components)

	got := checkAssignment(t, sourceFixture(), proposal, input, "")
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("stored assignment (-want +got):\n%s", diff)
	}
	got.Capacity.Pools[0].ReportUID = "different"
	if diff := cmp.Diff(before, &input); diff != "" {
		t.Fatalf("changing the result changed the input (-before +after):\n%s", diff)
	}
}

// TestAssignmentReturnsComponentError checks that the store lets callers inspect the component validation error.
func TestAssignmentReturnsComponentError(t *testing.T) {
	source := sourceFixture()
	proposal := proposalFixture()
	const member = "member-a"
	input := proposal.Assignments[member]
	input.ComponentMatches = []v1beta1.ComponentAffinityMatch{{Component: "other"}}
	proposal.Assignments[member] = input

	result, err := storeFixture(t, source).Persist(t.Context(), source, proposal)
	if result != nil || err == nil {
		t.Fatalf("want a rejected plan, got %v, %v", result, err)
	}
	const wantCause = `component match names unsupported component "other"`
	cause := errors.Unwrap(err)
	if cause == nil || cause.Error() != wantCause {
		t.Fatalf("want component error %q, got %v", wantCause, cause)
	}
}

// TestAssignmentStoresEmptyMatchesAsNil checks the representation used for a cluster without affinity terms.
func TestAssignmentStoresEmptyMatchesAsNil(t *testing.T) {
	input := v1beta1.CandidateAllocationStatus{ClusterUID: "registration", MatchingTerms: []int32{}, ComponentMatches: []v1beta1.ComponentAffinityMatch{}}
	got := checkAssignment(t, sourceFixture(), Proposal{}, input, "")
	if got.MatchingTerms != nil || got.ComponentMatches != nil {
		t.Fatalf("want nil term and component lists, got %#v and %#v", got.MatchingTerms, got.ComponentMatches)
	}
}

// extraPool returns a second identified pool with its own hardware on the same report.
func extraPool() v1beta1.PlacementCapacityPool {
	pool := capacityFixture().Pools[0]
	pool.ResourceName = "example.com/accelerator"
	return pool
}

const (
	reportNoun = "evidence"

	refuseHeader   = "capacity requires a demand fingerprint, nonnegative replicas, and pool " + reportNoun
	refuseContract = "placement demand requires a fingerprint and component renderings"
	refuseBinding  = "capacity and member rendering have different demand fingerprints"
	refusePool     = "capacity pool requires identified hardware, demand, and complete attribution"
	refuseRepeat   = "capacity contains duplicate resource/flavor " + reportNoun
	refuseReport   = "capacity pools must belong to one report and attribution mapping"
	refuseCount    = "capacity replicas do not match pool " + reportNoun
)

// capacityRefusalRow is one unusable sample and the error text it must fail with.
type capacityRefusalRow struct {
	name string
	edit func(*v1beta1.PlacementCapacitySample)
	want string
}

func runCapacityRefusals(t *testing.T, rows []capacityRefusalRow) {
	t.Helper()
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			input := capacityFixture()
			row.edit(input)
			if err := normalizeCapacity(input); err == nil || err.Error() != row.want {
				t.Fatalf("want error %q, got %v", row.want, err)
			}
		})
	}
}

// TestNormalizeCapacityHeaderRefusals holds the samples refused before any
// pool is read, with the error text of each.
func TestNormalizeCapacityHeaderRefusals(t *testing.T) {
	runCapacityRefusals(t, []capacityRefusalRow{
		{"sample without a demand fingerprint is refused", func(s *v1beta1.PlacementCapacitySample) { s.DemandFingerprint = "" }, refuseHeader},
		{"sample with negative replicas is refused", func(s *v1beta1.PlacementCapacitySample) { s.Replicas = -1 }, refuseHeader},
		{"sample without pools is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools = nil }, refuseHeader},
		{"sample without a demand contract is refused", func(s *v1beta1.PlacementCapacitySample) { s.DemandContract = nil }, refuseContract},
		{"contract without a fingerprint is refused", func(s *v1beta1.PlacementCapacitySample) { s.DemandContract.Fingerprint = "" }, refuseContract},
		{"contract without components is refused", func(s *v1beta1.PlacementCapacitySample) { s.DemandContract.Components = nil }, refuseContract},
		{"contract with a repeated component is refused", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandContract.Components[1] = s.DemandContract.Components[0]
		}, `placement demand has invalid or duplicate component "engine"`},
		{"contract with a bad rendering hash is refused", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandContract.Components[0].RenderingHash = "invalid"
		}, `placement demand has invalid or duplicate component "engine"`},
		{"contract with a router component is refused", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandContract.Components = []v1beta1.PlacementComponentDemand{{Component: v1beta1.RouterComponent, RenderingHash: strings.Repeat("b", 64)}}
		}, `placement demand has invalid or duplicate component "router"`},
		{"sample bound to another rendering is refused", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandContract.Fingerprint = strings.Repeat("d", 64)
		}, refuseBinding},
	})
}

// TestNormalizeCapacityPoolRefusals holds the samples refused pool by pool,
// with the error text of each.
func TestNormalizeCapacityPoolRefusals(t *testing.T) {
	runCapacityRefusals(t, []capacityRefusalRow{
		{"pool without a resource name is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].ResourceName = "" }, refusePool},
		{"pool without a resource flavor is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].ResourceFlavor = "" }, refusePool},
		{"pool with zero demand is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].Demand = 0 }, refusePool},
		{"pool with negative demand is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].Demand = -2 }, refusePool},
		{"pool with negative allocatable is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].Allocatable = -1 }, refusePool},
		{"pool without a report identity is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].ReportUID = "" }, refusePool},
		{"pool without a report version is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].ReportResourceVersion = "" }, refusePool},
		{"pool without an observation time is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].ObservedAt = metav1.Time{} }, refusePool},
		{"pool with incomplete attribution is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].Attribution.Complete = false }, refusePool},
		{"pool without a flavor identity is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].Attribution.FlavorUID = "" }, refusePool},
		{"pool without a flavor-set hash is refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools[0].Attribution.FlavorSetHash = "" }, refusePool},
		{"pools with repeated hardware are refused", func(s *v1beta1.PlacementCapacitySample) { s.Pools = append(s.Pools, s.Pools[0]) }, refuseRepeat},
		{"pools that repeat after sorting are refused", func(s *v1beta1.PlacementCapacitySample) {
			first, other := s.Pools[0], extraPool()
			s.Pools = []v1beta1.PlacementCapacityPool{first, other, first}
		}, refuseRepeat},
		{"pools from two reports are refused", func(s *v1beta1.PlacementCapacitySample) {
			other := extraPool()
			other.ReportUID = "report-b"
			s.Pools = append(s.Pools, other)
		}, refuseReport},
		{"pools from two report versions are refused", func(s *v1beta1.PlacementCapacitySample) {
			other := extraPool()
			other.ReportResourceVersion = "2"
			s.Pools = append(s.Pools, other)
		}, refuseReport},
		{"pools from two attribution mappings are refused", func(s *v1beta1.PlacementCapacitySample) {
			other := extraPool()
			other.Attribution.FlavorSetHash = "mapping-b"
			s.Pools = append(s.Pools, other)
		}, refuseReport},
		{"replicas above the pool quotient are refused", func(s *v1beta1.PlacementCapacitySample) { s.Replicas++ }, refuseCount},
		{"replicas below the pool quotient are refused", func(s *v1beta1.PlacementCapacitySample) { s.Replicas-- }, refuseCount},
		{"missing fingerprint wins over a missing contract", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandFingerprint, s.DemandContract = "", nil
		}, refuseHeader},
		{"bad contract wins over a fingerprint mismatch", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandContract.Fingerprint = "not-a-hash"
		}, refuseContract},
		{"fingerprint mismatch wins over an unidentified pool", func(s *v1beta1.PlacementCapacitySample) {
			s.DemandContract.Fingerprint = strings.Repeat("d", 64)
			s.Pools[0].ResourceName = ""
		}, refuseBinding},
		{"unidentified pool wins over a repeated pool", func(s *v1beta1.PlacementCapacitySample) {
			second := s.Pools[0]
			second.Demand = 0
			s.Pools = append(s.Pools, second)
		}, refusePool},
		{"repeated pool wins over a split report", func(s *v1beta1.PlacementCapacitySample) {
			second := s.Pools[0]
			second.ReportUID = "report-b"
			s.Pools = append(s.Pools, second)
		}, refuseRepeat},
	})
}

// poolWithHardware returns an identified pool with the given hardware on the fixture report.
func poolWithHardware(resource, flavor string, demand, allocatable int64) v1beta1.PlacementCapacityPool {
	pool := capacityFixture().Pools[0]
	pool.ResourceName, pool.ResourceFlavor, pool.Demand, pool.Allocatable = resource, flavor, demand, allocatable
	return pool
}

// TestNormalizeCapacityOrdersLists holds the storage order of a valid sample.
func TestNormalizeCapacityOrdersLists(t *testing.T) {
	t.Run("matching sample passes with sorted components", func(t *testing.T) {
		input := capacityFixture()
		want := input.DeepCopy()
		slices.Reverse(want.DemandContract.Components)
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(want, input); diff != "" {
			t.Fatalf("stored sample (-want +got):\n%s", diff)
		}
	})
	t.Run("components are stored by component name", func(t *testing.T) {
		input := capacityFixture()
		slices.Reverse(input.DemandContract.Components)
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
		want := []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent}
		var got []v1beta1.ComponentType
		for _, component := range input.DemandContract.Components {
			got = append(got, component.Component)
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatal(diff)
		}
	})
	t.Run("pools are stored by resource then flavor", func(t *testing.T) {
		input := capacityFixture()
		flavorB := poolWithHardware("example.com/gpu", "flavor-b", 2, 8)
		flavorA := poolWithHardware("example.com/gpu", "flavor-a", 1, 3)
		other := poolWithHardware("example.com/tpu", "flavor-a", 4, 20)
		input.Pools = []v1beta1.PlacementCapacityPool{other, flavorB, flavorA}
		input.Replicas = 3
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
		want := []v1beta1.PlacementCapacityPool{flavorA, flavorB, other}
		if diff := cmp.Diff(want, input.Pools); diff != "" {
			t.Fatalf("stored pools (-want +got):\n%s", diff)
		}
	})
}

// TestNormalizeCapacityCountsReplicas holds the replica figure of a valid sample.
func TestNormalizeCapacityCountsReplicas(t *testing.T) {
	t.Run("one unit per replica preserves the largest capacity count", func(t *testing.T) {
		input := capacityFixture()
		input.Pools[0].Demand = 1
		input.Pools[0].Allocatable = math.MaxInt64
		input.Replicas = math.MaxInt64
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("empty label set is stored as nil", func(t *testing.T) {
		input := capacityFixture()
		input.Pools[0].Attribution.NodeLabels = map[string]string{}
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
		if input.Pools[0].Attribution.NodeLabels != nil {
			t.Fatalf("want nil labels, got %#v", input.Pools[0].Attribution.NodeLabels)
		}
	})
	t.Run("kept label set stays", func(t *testing.T) {
		input := capacityFixture()
		input.Pools[0].Attribution.NodeLabels = map[string]string{"example.com/zone": "a"}
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(map[string]string{"example.com/zone": "a"}, input.Pools[0].Attribution.NodeLabels); diff != "" {
			t.Fatal(diff)
		}
	})
	t.Run("the second pool limits replicas", func(t *testing.T) {
		input := capacityFixture()
		input.Pools = []v1beta1.PlacementCapacityPool{
			poolWithHardware("example.com/accelerator", "flavor-a", 1, 9),
			poolWithHardware("example.com/accelerator", "flavor-b", 2, 4),
		}
		input.Replicas = 2
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("partial units do not make a replica", func(t *testing.T) {
		input := capacityFixture()
		input.Pools = []v1beta1.PlacementCapacityPool{
			poolWithHardware("example.com/gpu", "flavor-a", 2, 9),
			poolWithHardware("example.com/tpu", "flavor-a", 1, 10),
		}
		input.Replicas = 4
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("zero allocatable reports zero replicas", func(t *testing.T) {
		input := capacityFixture()
		input.Pools[0].Allocatable = 0
		input.Replicas = 0
		if err := normalizeCapacity(input); err != nil {
			t.Fatal(err)
		}
	})
}

// TestSinglePlacementDecisions checks which clusters may keep replicas and which invalid choice the operator sees first.
func TestSinglePlacementDecisions(t *testing.T) {
	policy := singleProposalFixture().Assignments["member-a"].DesiredHome
	original := v1beta1.CandidateAllocationStatus{OriginalReplicas: 3}
	current := v1beta1.CandidateAllocationStatus{CurrentHome: policy, CurrentReplicas: 3}
	serving := v1beta1.CandidateAllocationStatus{CurrentHome: policy, CurrentReplicas: 3, DesiredHome: policy, DesiredReplicas: 3}
	restoring := v1beta1.CandidateAllocationStatus{OriginalReplicas: 3, DesiredHome: policy, DesiredReplicas: 3}
	empty := v1beta1.CandidateAllocationStatus{}
	move := func(selected string, retained, replacement v1beta1.CandidateAllocationStatus) Proposal {
		return Proposal{
			Mode: v1beta1.PlacementModeSingle, Winner: "retained", PauseSurge: true,
			SingleMove:  &v1beta1.PlacementSingleMoveStatus{Selected: selected},
			Assignments: map[string]v1beta1.CandidateAllocationStatus{"retained": retained, "replacement": replacement},
		}
	}

	for _, row := range []struct {
		name      string
		proposal  Proposal
		wantError string
	}{
		{"commitment outside Single precedes a move error", Proposal{Mode: v1beta1.PlacementModeAll, Winner: "retained", SingleMove: &v1beta1.PlacementSingleMoveStatus{}},
			"only Single placement can commit"},
		{"move outside Single without a commitment", Proposal{Mode: v1beta1.PlacementModeSplit, SingleMove: &v1beta1.PlacementSingleMoveStatus{}, PauseSurge: true},
			"shared surge pause"},
		{"paused move still needs a commitment", Proposal{Mode: v1beta1.PlacementModeSingle, SingleMove: &v1beta1.PlacementSingleMoveStatus{}, PauseSurge: true},
			"shared surge pause"},
		{"pause before checking the committed cluster", Proposal{Mode: v1beta1.PlacementModeSingle, Winner: "absent", SingleMove: &v1beta1.PlacementSingleMoveStatus{}},
			"shared surge pause"},
		{"split placement ignores the race", Proposal{Mode: v1beta1.PlacementModeSplit, Assignments: map[string]v1beta1.CandidateAllocationStatus{"member": serving}}, ""},
		{"committed cluster before selected replacement", move("absent", empty, serving), "requires retained"},
		{"selection before desired replicas elsewhere", move("absent", original, serving), "selected Single replacement requires"},
		{"current count and policy can retain the committed cluster", move("replacement", current, serving), ""},
		{"search can keep desired replicas on the committed cluster", move("", serving, empty), ""},
		{"selected replacement needs positive desired replicas", move("replacement", original,
			v1beta1.CandidateAllocationStatus{CurrentHome: policy, CurrentReplicas: 3, DesiredHome: policy}), "selected Single replacement requires"},
		{"selected replacement needs a desired policy", move("replacement", original,
			v1beta1.CandidateAllocationStatus{CurrentHome: policy, CurrentReplicas: 3, DesiredReplicas: 3}), "selected Single replacement requires"},
		{"another cluster cannot resume on its original count alone", move("replacement", original, restoring), "selected Single replacement requires"},
		{"committed cluster can resume on its own original count", move("retained", restoring, empty), ""},
		{"selected replacement excludes desired replicas on the committed cluster", move("replacement", serving, serving), "neither a race candidate"},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := validateSingleMode(row.proposal)
			if row.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), row.wantError) {
				t.Fatalf("want error containing %q, got %v", row.wantError, err)
			}
		})
	}
}

// Capacity assignments require a complete specification of component demand.

func TestCanonicalCapacity(t *testing.T) {
	for _, tt := range []struct {
		name              string
		nilInput, invalid bool
	}{
		{name: "canonical copy"},
		{name: "nil evidence", nilInput: true},
		{name: "partial evidence", invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			input := capacityFixture()
			if tt.nilInput {
				input = nil
			}
			if tt.invalid {
				input.DemandContract.Fingerprint = "invalid"
			}
			before := input.DeepCopy()
			got, err := CanonicalCapacity(input)
			if diff := cmp.Diff(tt.nilInput || tt.invalid, err != nil); diff != "" {
				t.Fatalf("error: %s: %v", diff, err)
			}
			if err != nil {
				if diff := cmp.Diff((*v1beta1.PlacementCapacitySample)(nil), got); diff != "" {
					t.Fatal(diff)
				}
			} else {
				want := before.DeepCopy()
				slices.Reverse(want.DemandContract.Components)
				if diff := cmp.Diff(want, got); diff != "" {
					t.Fatal(diff)
				}
				got.DemandContract.Components[0].RenderingHash = "changed"
				got.Pools[0].Attribution.FlavorUID = "changed"
			}
			if diff := cmp.Diff(before, input); diff != "" {
				t.Fatalf("input changed: %s", diff)
			}
		})
	}
}

func TestCapacityPlanRequiresCompleteDemand(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*v1beta1.InferenceService, *v1beta1.CandidateAllocationStatus)
		wantErr bool
	}{
		{name: "engine and decoder"},
		{name: "missing capacity", edit: func(_ *v1beta1.InferenceService, a *v1beta1.CandidateAllocationStatus) { a.Capacity = nil }, wantErr: true},
		{name: "missing decoder contract", edit: func(_ *v1beta1.InferenceService, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity.DemandContract.Components = a.Capacity.DemandContract.Components[:1]
		}, wantErr: true},
		{name: "undeclared decoder", edit: func(s *v1beta1.InferenceService, _ *v1beta1.CandidateAllocationStatus) { s.Spec.Decoder = nil }, wantErr: true},
		{name: "outgoing home retains old inventory", edit: func(s *v1beta1.InferenceService, a *v1beta1.CandidateAllocationStatus) {
			s.Spec.Decoder = nil
			a.DesiredReplicas = 0
		}},
		{name: "outgoing static home has no contract", edit: func(_ *v1beta1.InferenceService, a *v1beta1.CandidateAllocationStatus) {
			a.Capacity = nil
			a.DesiredReplicas = 0
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			source.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity
			source.Spec.Engine, source.Spec.Decoder = &v1beta1.EngineSpec{}, &v1beta1.DecoderSpec{}
			a := v1beta1.CandidateAllocationStatus{ClusterUID: "registration-a", CurrentReplicas: 1, DesiredReplicas: 1, Capacity: capacityFixture()}
			if tt.edit != nil {
				tt.edit(source, &a)
			}
			proposal := Proposal{InputDigest: "intent", Assignments: map[string]v1beta1.CandidateAllocationStatus{"member-a": a}}
			got, err := prepare(source, proposal)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error: %s: %v", diff, err)
			}
			if err != nil && got != nil {
				t.Fatal("invalid plan returned authority")
			}
		})
	}
}

// Each assigned cluster retains the replica counts its components require.

func TestFullHomeReservationValidation(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*v1beta1.CandidateAllocationStatus)
		wantErr bool
	}{
		{name: "complete home"},
		{name: "partial current floor", edit: func(a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas = 2 }, wantErr: true},
		{name: "partial draining floor", edit: func(a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas = 2; a.DrainRequested = true }, wantErr: true},
		{name: "drained whole home", edit: func(a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas = 0; a.DrainRequested = true }},
		{name: "zero before drain", edit: func(a *v1beta1.CandidateAllocationStatus) { a.CurrentReplicas = 0 }, wantErr: true},
		{name: "wrong desired floor", edit: func(a *v1beta1.CandidateAllocationStatus) { a.DesiredReplicas = 4 }, wantErr: true},
		{name: "unidentified source policy", edit: func(a *v1beta1.CandidateAllocationStatus) { a.CurrentHome.InputDigest = "" }, wantErr: true},
		{name: "missing current policy", edit: func(a *v1beta1.CandidateAllocationStatus) { a.CurrentHome = nil }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			source.Spec.Placement.Mode = v1beta1.PlacementModeAll
			proposal := fullHomeProposal()
			a := proposal.Assignments["member-a"]
			if tt.edit != nil {
				tt.edit(&a)
			}
			proposal.Assignments["member-a"] = a
			_, err := prepare(source, proposal)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("%s: %v", diff, err)
			}
		})
	}
}
