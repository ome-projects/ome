package irstatus

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// groupColumnTestBound bounds the member sets of this file's tables. Every
// member set below holds ten members at most.
const groupColumnTestBound = 64

// membersForGroupTest parses the member set one row validates against.
func membersForGroupTest(t *testing.T, raw string) indexSet {
	t.Helper()
	set, err := parseIndexSet(raw, groupColumnTestBound)
	if err != nil {
		t.Fatalf("parseIndexSet(%q) error = %v", raw, err)
	}
	return set
}

func revisionGroupForTest(value, indexes string) v1beta1.InstanceStatusRevisionGroup {
	return v1beta1.InstanceStatusRevisionGroup{Value: value, Indexes: indexes}
}

// Rows with two invalid fields specify which error the decoder reports first.
var groupColumnRefusals = []struct {
	name       string
	members    string
	required   bool
	groups     []v1beta1.InstanceStatusRevisionGroup
	wantReason ErrorReason
	wantText   string
}{
	{name: "required column with no groups", members: "0-9", required: true, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "required column with an explicitly empty group list", members: "0-9", required: true, groups: []v1beta1.InstanceStatusRevisionGroup{}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "optional column with an explicitly empty group list", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "more groups than members", members: "0", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0"), revisionGroupForTest("rev-b", "0")}, wantReason: ErrorReasonCardinalityLimit, wantText: "instance status cardinality limit is invalid"},
	{name: "group count check runs before the value check", members: "0", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("", "0"), revisionGroupForTest("rev-b", "0")}, wantReason: ErrorReasonCardinalityLimit, wantText: "instance status cardinality limit is invalid"},
	{name: "value outside the domain", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("", "0-9")}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "equal values break the ascending order", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-4"), revisionGroupForTest("rev-a", "5-9")}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "descending values break the ascending order", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-b", "0-4"), revisionGroupForTest("rev-a", "5-9")}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "third value sorts between the first and second values", members: "0-2", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("a", "0"), revisionGroupForTest("c", "1"), revisionGroupForTest("b", "2")}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "value check runs before the order check", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-b", "0"), revisionGroupForTest("", "1")}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "order check runs before the index check", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-b", "0"), revisionGroupForTest("rev-a", "oops")}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "group index set with bad syntax", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "")}, wantReason: ErrorReasonRangeSyntax, wantText: "instance index set syntax is invalid"},
	{name: "group index set with a descending range", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "9-0")}, wantReason: ErrorReasonRangeOrder, wantText: "instance index set order is invalid"},
	{name: "group index set past the member count", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-10")}, wantReason: ErrorReasonCardinalityLimit, wantText: "instance status cardinality limit is invalid"},
	{name: "group index set with an overflowing number", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "99999999999999999999")}, wantReason: ErrorReasonRangeOverflow, wantText: "instance index set exceeds the supported index domain"},
	{name: "group index set that is not canonical", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-4,5-9")}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "group index set outside the members", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "10")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "groups covering more than the member count", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-6"), revisionGroupForTest("rev-b", "6-9")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "required column missing a member", members: "0-9", required: true, groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-8")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "required groups count the same member twice and miss another", members: "0-3", required: true, groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("a", "0-1"), revisionGroupForTest("b", "1-2")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "overlapping groups within the member count", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-1"), revisionGroupForTest("rev-b", "1-2")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "running coverage check runs before a later group's order check", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-6"), revisionGroupForTest("rev-b", "6-9"), revisionGroupForTest("rev-a", "0")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "first failing group decides the reason", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("", "0"), revisionGroupForTest("rev-b", "oops")}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "subset failure in an earlier group beats an order failure later", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "10"), revisionGroupForTest("rev-a", "0")}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
}

func TestValidateGroupColumnRefusesInvalidColumns(t *testing.T) {
	t.Parallel()
	for _, test := range groupColumnRefusals {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			sets, err := validateGroupColumn(test.groups, membersForGroupTest(t, test.members), test.required, revisionGroups)
			if err == nil {
				t.Fatalf("validateGroupColumn() = %v, want error %q", sets, test.wantReason)
			}
			assertCodecReason(t, err, test.wantReason)
			if err.Error() != test.wantText {
				t.Fatalf("validateGroupColumn() error = %q, want %q", err.Error(), test.wantText)
			}
		})
	}
}

// groupColumnAcceptances holds the valid shapes: an absent optional column,
// partial and full coverages, the group count bound met exactly, and the
// parsed sets each returns.
var groupColumnAcceptances = []struct {
	name      string
	members   string
	required  bool
	groups    []v1beta1.InstanceStatusRevisionGroup
	wantSets  []string
	wantEmpty bool
}{
	{name: "absent optional column", members: "0-9", wantEmpty: true},
	{name: "optional column covering some members", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-4")}, wantSets: []string{"0-4"}},
	{name: "optional column covering every member", members: "0-9", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-9")}, wantSets: []string{"0-9"}},
	{name: "as many groups as members", members: "0-1", groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0"), revisionGroupForTest("rev-b", "1")}, wantSets: []string{"0", "1"}},
	{name: "required column covering every member", members: "0-9", required: true, groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0-4"), revisionGroupForTest("rev-b", "5-9")}, wantSets: []string{"0-4", "5-9"}},
	{name: "single member required column", members: "0", required: true, groups: []v1beta1.InstanceStatusRevisionGroup{revisionGroupForTest("rev-a", "0")}, wantSets: []string{"0"}},
}

func TestValidateGroupColumnAcceptsValidColumns(t *testing.T) {
	t.Parallel()
	for _, test := range groupColumnAcceptances {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			sets, err := validateGroupColumn(test.groups, membersForGroupTest(t, test.members), test.required, revisionGroups)
			if err != nil {
				t.Fatalf("validateGroupColumn() error = %v", err)
			}
			if test.wantEmpty {
				if len(sets) != 0 {
					t.Fatalf("validateGroupColumn() = %v, want no sets", sets)
				}
				return
			}
			if len(sets) != len(test.wantSets) {
				t.Fatalf("validateGroupColumn() returned %d sets, want %d", len(sets), len(test.wantSets))
			}
			for i, set := range sets {
				if set.String() != test.wantSets[i] {
					t.Fatalf("validateGroupColumn() set %d = %q, want %q", i, set.String(), test.wantSets[i])
				}
			}
		})
	}
}

// TestValidateGroupColumnChecksEachValueDomain rejects the zero value of
// every group kind and accepts a negative recreate count, the one domain that
// holds negative numbers.
func TestValidateGroupColumnChecksEachValueDomain(t *testing.T) {
	t.Parallel()
	members := membersForGroupTest(t, "0-9")
	_, err := validateGroupColumn([]v1beta1.InstanceStatusPhaseGroup{{Value: "", Indexes: "0-9"}}, members, false, phaseGroups)
	assertCodecReason(t, err, ErrorReasonValueDomain)
	_, err = validateGroupColumn([]v1beta1.InstanceStatusRevisionGroup{{Value: "", Indexes: "0-9"}}, members, false, revisionGroups)
	assertCodecReason(t, err, ErrorReasonValueDomain)
	_, err = validateGroupColumn([]v1beta1.InstanceStatusIncarnationGroup{{Value: 0, Indexes: "0-9"}}, members, false, incarnationGroups)
	assertCodecReason(t, err, ErrorReasonValueDomain)
	_, err = validateGroupColumn([]v1beta1.InstanceStatusCountGroup{{Value: 0, Indexes: "0-9"}}, members, false, countGroups)
	assertCodecReason(t, err, ErrorReasonValueDomain)
	_, err = validateGroupColumn([]v1beta1.InstanceStatusCountGroup{{Value: -1, Indexes: "0-9"}}, members, false, countGroups)
	assertCodecReason(t, err, ErrorReasonValueDomain)
	sets, err := validateGroupColumn([]v1beta1.InstanceStatusIncarnationGroup{{Value: -5, Indexes: "0-9"}}, members, false, incarnationGroups)
	if err != nil {
		t.Fatalf("negative recreate count rejected: %v", err)
	}
	if len(sets) != 1 || sets[0].String() != "0-9" {
		t.Fatalf("negative recreate count returned %v", sets)
	}
}
