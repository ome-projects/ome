package irstatus

import (
	"encoding/json"
	"flag"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// decodeBaseColumns is a valid ten-member payload with two phases, two
// revisions, two incarnations, counts, admission, an ordinal, the readySince
// columns for one row, and two entries.
func decodeBaseColumns(t *testing.T) *v1beta1.InstanceStatusColumns {
	t.Helper()
	rows := uniformRows(10)
	rows[3].Phase = v1beta1.OMENativeInstanceUpdating
	rows[3].TargetRevision = fixtureOtherRevision
	rows[7].RunningRevision = fixtureOtherRevision
	rows[7].Incarnation = 2
	rows[7].ActiveOrdinal = 1
	rows[8].Admitted = false
	rows[2].ReadySince = &fixtureTime
	rows[2].Conditions = []metav1.Condition{{Type: "AllPodsReady", Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: fixtureTime}}
	rows[2].Announced = []string{"GangPodGroupRebuilt@1"}
	rows[5].LastFailure = &v1beta1.InstanceTermination{PodName: "example-engine-5-0", Reason: "Error", Time: fixtureTime}
	return mustEncode(t, rows, testLimit)
}

func TestDecodeColumnsRejectsInvalidPayloads(t *testing.T) {
	t.Parallel()
	phase := func(value v1beta1.OMENativeInstancePhase, indexes string) v1beta1.InstanceStatusPhaseGroup {
		return v1beta1.InstanceStatusPhaseGroup{Value: value, Indexes: indexes}
	}
	revision := func(value, indexes string) v1beta1.InstanceStatusRevisionGroup {
		return v1beta1.InstanceStatusRevisionGroup{Value: value, Indexes: indexes}
	}
	incarnation := func(value int64, indexes string) v1beta1.InstanceStatusIncarnationGroup {
		return v1beta1.InstanceStatusIncarnationGroup{Value: value, Indexes: indexes}
	}
	count := func(value int32, indexes string) v1beta1.InstanceStatusCountGroup {
		return v1beta1.InstanceStatusCountGroup{Value: value, Indexes: indexes}
	}
	str := func(s string) *string { return &s }

	tests := []struct {
		name       string
		mutate     func(*v1beta1.InstanceStatusColumns)
		limit      uint64
		wantReason ErrorReason
	}{
		// Members and the configured bound.
		{name: "zero limit", mutate: func(*v1beta1.InstanceStatusColumns) {}, limit: 0, wantReason: ErrorReasonCardinalityLimit},
		{name: "members above limit", mutate: func(*v1beta1.InstanceStatusColumns) {}, limit: 9, wantReason: ErrorReasonCardinalityLimit},
		{name: "empty members", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "" }, wantReason: ErrorReasonRangeSyntax},
		{name: "members whitespace", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "0-9 " }, wantReason: ErrorReasonRangeSyntax},
		{name: "members leading zero", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "00-9" }, wantReason: ErrorReasonRangeSyntax},
		{name: "members signed", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "+0-9" }, wantReason: ErrorReasonRangeSyntax},
		{name: "members trailing comma", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "0-9," }, wantReason: ErrorReasonRangeSyntax},
		{name: "members descending", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "9-0" }, wantReason: ErrorReasonRangeOrder},
		{name: "members degenerate range", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "0-8,9-9" }, wantReason: ErrorReasonRangeOrder},
		{name: "members overlap", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "0-5,5-9" }, wantReason: ErrorReasonRangeOrder},
		{name: "members adjacent", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "0-4,5-9" }, wantReason: ErrorReasonCanonicalOrder},
		{name: "members int32 boundary", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = "0-2147483648" }, wantReason: ErrorReasonRangeOverflow},
		{name: "members arithmetic overflow", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Members = strings.Repeat("9", 40) }, wantReason: ErrorReasonRangeOverflow},

		// Phases: required, exact, disjoint, canonical.
		{name: "missing phases", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Phases = nil }, wantReason: ErrorReasonCoverage},
		{name: "empty phases", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Phases = []v1beta1.InstanceStatusPhaseGroup{} }, wantReason: ErrorReasonCoverage},
		{name: "phase missing member", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceReady, "0-8")}
		}, wantReason: ErrorReasonCoverage},
		{name: "phase extra member", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceReady, "0-8,10")}
		}, wantReason: ErrorReasonCoverage},
		{name: "phase duplicate member", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceFailed, "3"), phase(v1beta1.OMENativeInstanceReady, "0-9")}
		}, wantReason: ErrorReasonCoverage},
		{name: "phase overlap within coverage", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceFailed, "0-4"), phase(v1beta1.OMENativeInstanceReady, "0-4")}
			c.Members = "0-4"
			c.RunningRevisions, c.TargetRevisions, c.Incarnations = nil, nil, nil
			c.PodCounts, c.ServingPodCounts, c.AvailablePodCounts = nil, nil, nil
			c.Admitted, c.ActiveOrdinalOne, c.Entries = nil, nil, nil
		}, wantReason: ErrorReasonCoverage},
		{name: "phase duplicate value", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceReady, "0-4"), phase(v1beta1.OMENativeInstanceReady, "5-9")}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "phase unsorted", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceUpdating, "3"), phase(v1beta1.OMENativeInstanceReady, "0-2,4-9")}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "phase unsupported", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase("Unknown", "0-9")}
		}, wantReason: ErrorReasonValueDomain},
		{name: "phase empty indexes", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceReady, "")}
		}, wantReason: ErrorReasonRangeSyntax},
		{name: "phase indexes noncanonical", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceReady, "0-2,3-9")}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "phase cardinality above members", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceReady, "0-10")}
			c.Members = "0-9"
		}, wantReason: ErrorReasonCardinalityLimit},
		{name: "more phase groups than members", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Members = "0"
			c.Phases = []v1beta1.InstanceStatusPhaseGroup{phase(v1beta1.OMENativeInstanceFailed, "0"), phase(v1beta1.OMENativeInstanceReady, "0")}
		}, wantReason: ErrorReasonCardinalityLimit},

		// Revisions.
		{name: "empty revision value", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RunningRevisions = []v1beta1.InstanceStatusRevisionGroup{revision("", "0-9")}
		}, wantReason: ErrorReasonValueDomain},
		{name: "explicit empty revisions", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RunningRevisions = []v1beta1.InstanceStatusRevisionGroup{}
		}, wantReason: ErrorReasonValueDomain},
		{name: "revision overlap", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RunningRevisions = []v1beta1.InstanceStatusRevisionGroup{revision("rev-a", "0-6"), revision("rev-b", "6-9")}
		}, wantReason: ErrorReasonCoverage},
		{name: "revision outside members", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.TargetRevisions = []v1beta1.InstanceStatusRevisionGroup{revision("rev-a", "10")}
		}, wantReason: ErrorReasonCoverage},
		{name: "revision unsorted", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RunningRevisions = []v1beta1.InstanceStatusRevisionGroup{revision("rev-b", "0-4"), revision("rev-a", "5-9")}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "revision duplicate value", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RunningRevisions = []v1beta1.InstanceStatusRevisionGroup{revision("rev-a", "0-4"), revision("rev-a", "5-9")}
		}, wantReason: ErrorReasonCanonicalOrder},

		// Incarnations and counts.
		{name: "zero incarnation group", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Incarnations = []v1beta1.InstanceStatusIncarnationGroup{incarnation(0, "0-9")}
		}, wantReason: ErrorReasonValueDomain},
		{name: "incarnations lexical not numeric", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Incarnations = []v1beta1.InstanceStatusIncarnationGroup{incarnation(10, "0-4"), incarnation(9, "5-9")}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "incarnation overlap", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Incarnations = []v1beta1.InstanceStatusIncarnationGroup{incarnation(1, "0-9"), incarnation(2, "7")}
		}, wantReason: ErrorReasonCoverage},
		{name: "zero count group", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.PodCounts = []v1beta1.InstanceStatusCountGroup{count(0, "0-9")}
		}, wantReason: ErrorReasonValueDomain},
		{name: "negative count group", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.ServingPodCounts = []v1beta1.InstanceStatusCountGroup{count(-1, "0-9")}
		}, wantReason: ErrorReasonValueDomain},
		{name: "counts unsorted", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.AvailablePodCounts = []v1beta1.InstanceStatusCountGroup{count(2, "0-4"), count(1, "5-9")}
		}, wantReason: ErrorReasonCanonicalOrder},

		// Admission and ordinal sets.
		{name: "explicit empty admitted", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Admitted = str("") }, wantReason: ErrorReasonRangeSyntax},
		{name: "admitted outside members", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Admitted = str("0-7,12") }, wantReason: ErrorReasonCoverage},
		{name: "admitted above members", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Admitted = str("0-10") }, wantReason: ErrorReasonCardinalityLimit},
		{name: "ordinal outside members", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ActiveOrdinalOne = str("10") }, wantReason: ErrorReasonCoverage},
		{name: "ordinal noncanonical", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ActiveOrdinalOne = str("7,8") }, wantReason: ErrorReasonCanonicalOrder},

		// Entries.
		{name: "explicit empty entries", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Entries = []v1beta1.InstanceStatusEntry{} }, wantReason: ErrorReasonValueDomain},
		{name: "entry outside members", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Entries[1].Index = 11 }, wantReason: ErrorReasonCoverage},
		{name: "duplicate entry", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Entries[1].Index = 2 }, wantReason: ErrorReasonCoverage},
		{name: "entries unsorted", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Entries[0], c.Entries[1] = c.Entries[1], c.Entries[0] }, wantReason: ErrorReasonCanonicalOrder},
		{name: "empty entry", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Entries[0] = v1beta1.InstanceStatusEntry{Index: 2} }, wantReason: ErrorReasonCoverage},
		{name: "entry with only empty conditions", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Entries[0] = v1beta1.InstanceStatusEntry{Index: 2, Conditions: []metav1.Condition{}}
		}, wantReason: ErrorReasonCoverage},
		{name: "more entries than members", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Entries = make([]v1beta1.InstanceStatusEntry, 11)
			for i := range c.Entries {
				c.Entries[i] = v1beta1.InstanceStatusEntry{Index: int32(i), ReadySince: &fixtureTime}
			}
		}, wantReason: ErrorReasonCardinalityLimit},

		// The readySince columns.
		{name: "readySince base missing", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceBase = nil }, wantReason: ErrorReasonValueDomain},
		{name: "readySince indexes missing", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceIndexes = nil }, wantReason: ErrorReasonValueDomain},
		{name: "readySince offsets missing", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceOffsets = nil }, wantReason: ErrorReasonValueDomain},
		{name: "explicit empty readySince offsets", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceOffsets = []int32{} }, wantReason: ErrorReasonValueDomain},
		{name: "readySince indexes outside members", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceIndexes = str("12") }, wantReason: ErrorReasonCoverage},
		{name: "readySince indexes above members", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.ReadySinceIndexes = str("0-10")
			c.ReadySinceOffsets = make([]int32, 11)
		}, wantReason: ErrorReasonCardinalityLimit},
		{name: "readySince indexes noncanonical", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.ReadySinceIndexes = str("2,3")
			c.ReadySinceOffsets = []int32{0, 1}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "fewer readySince offsets than indexes", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceIndexes = str("2,7") }, wantReason: ErrorReasonCoverage},
		{name: "more readySince offsets than indexes", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceOffsets = []int32{0, 5} }, wantReason: ErrorReasonCoverage},
		{name: "negative readySince offset", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.ReadySinceIndexes = str("2,7")
			c.ReadySinceOffsets = []int32{0, -1}
		}, wantReason: ErrorReasonValueDomain},
		{name: "readySince base later than the earliest time", mutate: func(c *v1beta1.InstanceStatusColumns) { c.ReadySinceOffsets = []int32{11} }, wantReason: ErrorReasonCanonicalOrder},
		{name: "an entry readySince beside the readySince columns", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Entries[1].ReadySince = &fixtureTime
		}, wantReason: ErrorReasonCoverage},

		// Row order.
		{name: "explicit empty row order", mutate: func(c *v1beta1.InstanceStatusColumns) { c.RowOrder = []int32{} }, wantReason: ErrorReasonValueDomain},
		{name: "redundant ascending row order", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RowOrder = []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
		}, wantReason: ErrorReasonCanonicalOrder},
		{name: "short row order", mutate: func(c *v1beta1.InstanceStatusColumns) { c.RowOrder = []int32{9, 0} }, wantReason: ErrorReasonCoverage},
		{name: "long row order", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RowOrder = []int32{9, 0, 1, 2, 3, 4, 5, 6, 7, 8, 8}
		}, wantReason: ErrorReasonCoverage},
		{name: "row order duplicate", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RowOrder = []int32{9, 0, 1, 2, 3, 4, 5, 6, 7, 7}
		}, wantReason: ErrorReasonCoverage},
		{name: "row order non-member", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RowOrder = []int32{10, 0, 1, 2, 3, 4, 5, 6, 7, 8}
		}, wantReason: ErrorReasonCoverage},
		{name: "row order negative", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RowOrder = []int32{-1, 0, 1, 2, 3, 4, 5, 6, 7, 8}
		}, wantReason: ErrorReasonCoverage},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			columns := decodeBaseColumns(t)
			test.mutate(columns)
			limit := test.limit
			if limit == 0 && test.name != "zero limit" {
				limit = testLimit
			}
			rows, err := DecodeColumns(columns, limit)
			if rows != nil {
				t.Fatalf("failed decode returned %d rows", len(rows))
			}
			assertCodecReason(t, err, test.wantReason)
		})
	}
}

func TestDecodeColumnsAcceptsCanonicalVariants(t *testing.T) {
	t.Parallel()
	str := func(s string) *string { return &s }
	tests := []struct {
		name   string
		mutate func(*v1beta1.InstanceStatusColumns)
		check  func(*testing.T, []v1beta1.OMENativeInstanceStatus)
	}{
		{name: "base payload", mutate: func(*v1beta1.InstanceStatusColumns) {}},
		{name: "negative incarnation", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Incarnations = []v1beta1.InstanceStatusIncarnationGroup{{Value: -5, Indexes: "0-6,8-9"}, {Value: 2, Indexes: "7"}}
		}, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			if rows[0].Incarnation != -5 || rows[7].Incarnation != 2 {
				t.Fatalf("incarnations = %d, %d", rows[0].Incarnation, rows[7].Incarnation)
			}
		}},
		{name: "int32 count boundary", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.PodCounts = []v1beta1.InstanceStatusCountGroup{{Value: math.MaxInt32, Indexes: "0-9"}}
		}, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			if rows[9].PodCount != math.MaxInt32 {
				t.Fatalf("podCount = %d", rows[9].PodCount)
			}
		}},
		{name: "entry with empty conditions and a record", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.Entries[0].Conditions = []metav1.Condition{}
		}, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			if rows[2].Conditions != nil || rows[2].ReadySince == nil || len(rows[2].Announced) != 1 {
				t.Fatalf("entry normalization failed: %+v", rows[2])
			}
		}},
		{name: "readySince columns over several Instances", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.ReadySinceIndexes = str("2,7,9")
			c.ReadySinceOffsets = []int32{0, 11, 3600}
		}, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			if rows[2].ReadySince == nil || !rows[2].ReadySince.Equal(&fixtureTime) {
				t.Fatalf("Instance 2 readySince = %v, want the base", rows[2].ReadySince)
			}
			for index, want := range map[int]metav1.Time{7: fixtureTimePlus(11 * time.Second), 9: fixtureTimePlus(time.Hour)} {
				if rows[index].ReadySince == nil || !rows[index].ReadySince.Equal(&want) {
					t.Fatalf("Instance %d readySince = %v, want %v", index, rows[index].ReadySince, want)
				}
			}
			if rows[3].ReadySince != nil {
				t.Fatalf("Instance 3 is outside readySinceIndexes and carries %v", rows[3].ReadySince)
			}
		}},
		{name: "non-ascending row order", mutate: func(c *v1beta1.InstanceStatusColumns) {
			c.RowOrder = []int32{9, 8, 7, 6, 5, 4, 3, 2, 1, 0}
		}, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			for i, row := range rows {
				if row.Index != int32(9-i) {
					t.Fatalf("row %d index = %d, want %d", i, row.Index, 9-i)
				}
			}
			if rows[2].ActiveOrdinal != 1 || rows[6].Phase != v1beta1.OMENativeInstanceUpdating || rows[7].ReadySince == nil {
				t.Fatalf("column values did not follow the row order: %+v", rows)
			}
		}},
		{name: "no optional columns", mutate: func(c *v1beta1.InstanceStatusColumns) {
			*c = v1beta1.InstanceStatusColumns{Members: c.Members, Phases: []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceDeleting, Indexes: "0-9"}}}
		}, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			for _, row := range rows {
				if row.Phase != v1beta1.OMENativeInstanceDeleting || row.Admitted || row.PodCount != 0 || row.RunningRevision != "" {
					t.Fatalf("defaults not applied: %+v", row)
				}
			}
		}},
		{name: "full admission", mutate: func(c *v1beta1.InstanceStatusColumns) { c.Admitted = str("0-9") }, check: func(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) {
			if !rows[8].Admitted {
				t.Fatal("admitted not applied")
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			columns := decodeBaseColumns(t)
			test.mutate(columns)
			rows := mustDecode(t, columns, testLimit)
			if len(rows) != 10 {
				t.Fatalf("decoded %d rows, want 10", len(rows))
			}
			if test.check != nil {
				test.check(t, rows)
			}
			assertColumnsEqual(t, columns, mustEncode(t, rows, testLimit))
		})
	}
}

func TestDecodeColumnsNilPayload(t *testing.T) {
	t.Parallel()
	rows, err := DecodeColumns(nil, testLimit)
	if rows != nil {
		t.Fatal("nil payload returned rows")
	}
	assertCodecReason(t, err, ErrorReasonRepresentationUnion)
}

func TestDecodeColumnsLimitBoundaries(t *testing.T) {
	t.Parallel()
	payload := func(members string) *v1beta1.InstanceStatusColumns {
		return &v1beta1.InstanceStatusColumns{Members: members, Phases: []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: members}}}
	}
	if rows := mustDecode(t, payload("0-4999"), 5000); len(rows) != 5000 {
		t.Fatalf("limit boundary decoded %d rows", len(rows))
	}
	if rows := mustDecode(t, payload("0-4998"), 5000); len(rows) != 4999 {
		t.Fatalf("limit minus one decoded %d rows", len(rows))
	}
	rows, err := DecodeColumns(payload("0-5000"), 5000)
	if rows != nil {
		t.Fatal("limit plus one returned rows")
	}
	assertCodecReason(t, err, ErrorReasonCardinalityLimit)
	rows, err = DecodeColumns(payload("0-4999"), 4999)
	if rows != nil {
		t.Fatal("lowered limit returned rows")
	}
	assertCodecReason(t, err, ErrorReasonCardinalityLimit)
}

// allocatedBytes measures the heap bytes one call allocates. The caller is a
// sequential test, so no parallel test allocates concurrently.
func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// The decoder must reject a decompression bomb on cardinality before it
// allocates or enumerates anything proportional to the claimed range.
func TestDecodeColumnsBoundsCardinalityBeforeExpansion(t *testing.T) {
	const budget = 16 << 10
	bombs := map[string]*v1beta1.InstanceStatusColumns{
		"members full domain": {
			Members: "0-2147483647",
			Phases:  []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: "0-2147483647"}},
		},
		"one member, full-domain phase": {
			Members: "0",
			Phases:  []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: "0-2147483647"}},
		},
		"one member, full-domain admitted": {
			Members:  "0",
			Phases:   []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: "0"}},
			Admitted: func() *string { s := "0-2147483647"; return &s }(),
		},
		"valid members, oversized trailing set": {
			Members:          "0-4999",
			Phases:           []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: "0-4999"}},
			ActiveOrdinalOne: func() *string { s := "0-5000"; return &s }(),
		},
	}
	for name, columns := range bombs {
		var rows []v1beta1.OMENativeInstanceStatus
		var err error
		bytes := allocatedBytes(func() { rows, err = DecodeColumns(columns, 5000) })
		if rows != nil {
			t.Fatalf("%s: returned %d rows", name, len(rows))
		}
		assertCodecReason(t, err, ErrorReasonCardinalityLimit)
		allocs := testing.AllocsPerRun(20, func() { _, _ = DecodeColumns(columns, 5000) })
		t.Logf("%s: %d bytes, %.0f allocations before rejection", name, bytes, allocs)
		if bytes > budget || allocs > 32 {
			t.Fatalf("%s: rejection allocated %d bytes in %.0f allocations, want under %d bytes", name, bytes, allocs, budget)
		}
	}

	// A valid payload of the same member count does allocate its rows, which
	// shows the bound above is a property of validation, not of the fixture.
	valid := &v1beta1.InstanceStatusColumns{
		Members: "0-4999",
		Phases:  []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: "0-4999"}},
	}
	bytes := allocatedBytes(func() { _, _ = DecodeColumns(valid, 5000) })
	t.Logf("valid 5000-row decode allocated %d bytes", bytes)
	if bytes < 5000*64 {
		t.Fatalf("valid decode allocated only %d bytes; the measurement is not observing row allocation", bytes)
	}
}

// The wire object still round-trips through typed JSON; a payload that is
// valid JSON but semantically corrupt fails after decoding with a reason.
func TestDecodeColumnsFromJSONFailsClosed(t *testing.T) {
	t.Parallel()
	tests := map[string]ErrorReason{
		`{"members":"0-2","phases":[{"value":"Ready","indexes":"0-2"}],"rowOrder":[0,1,2]}`:                         ErrorReasonCanonicalOrder,
		`{"members":"0-2","phases":[{"value":"Ready","indexes":"0-2"}],"entries":[{"index":1}]}`:                    ErrorReasonCoverage,
		`{"members":"0-2","phases":[{"value":"Ready","indexes":"0-2"}],"incarnations":[{"value":0,"indexes":"0"}]}`: ErrorReasonValueDomain,
		`{"members":"0-2","phases":[{"value":"Ready","indexes":"0-1"}]}`:                                            ErrorReasonCoverage,
		`{"members":"1,0","phases":[{"value":"Ready","indexes":"0-1"}]}`:                                            ErrorReasonRangeOrder,
		`{"members":"0-2"}`: ErrorReasonCoverage,
	}
	for raw, want := range tests {
		var columns v1beta1.InstanceStatusColumns
		if err := json.Unmarshal([]byte(raw), &columns); err != nil {
			t.Fatalf("unmarshal %s: %v", raw, err)
		}
		rows, err := DecodeColumns(&columns, testLimit)
		if rows != nil {
			t.Fatalf("%s: returned rows", raw)
		}
		assertCodecReason(t, err, want)
	}
}

// Decoded rows carry their defaults and own their nested data.

func TestDecodedRowsShareNothingWithThePayload(t *testing.T) {
	t.Parallel()
	rows := fullFeatureRows()
	columns := mustEncode(t, rows, testLimit)
	decoded := mustDecode(t, columns, testLimit)
	for i := range columns.Entries {
		entry := &columns.Entries[i]
		if entry.Operation != nil {
			entry.Operation.ID = "mutated"
		}
		if entry.LastFailure != nil {
			entry.LastFailure.PodName = "mutated"
		}
		if len(entry.Conditions) > 0 {
			entry.Conditions[0].Type = "mutated"
		}
		if entry.ReadySince != nil {
			*entry.ReadySince = fixtureTimePlus(48 * time.Hour)
		}
	}
	if columns.ReadySinceBase == nil || len(columns.ReadySinceOffsets) == 0 {
		t.Fatal("the fixture's readySince is not in the readySince columns")
	}
	*columns.ReadySinceBase = fixtureTimePlus(48 * time.Hour)
	columns.ReadySinceOffsets[0] = 7
	assertRowsEqual(t, rows, decoded)
}

func TestDecodeDefaultsMatchDenseV1(t *testing.T) {
	t.Parallel()
	columns := &v1beta1.InstanceStatusColumns{
		Members: "0-2,9",
		Phases:  []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstancePending, Indexes: "0-2,9"}},
	}
	rows := mustDecode(t, columns, testLimit)
	want := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstancePending},
		{Index: 1, Phase: v1beta1.OMENativeInstancePending},
		{Index: 2, Phase: v1beta1.OMENativeInstancePending},
		{Index: 9, Phase: v1beta1.OMENativeInstancePending},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("defaults differ:\n want %+v\n got  %+v", want, rows)
	}
	assertColumnsEqual(t, columns, mustEncode(t, rows, testLimit))
}

// Fuzz inputs exercise validation of column payloads.

// FuzzDecodeColumns feeds typed wire payloads to the decoder: every outcome
// is a catalogued error or a bounded, canonical, re-encodable row set.
func FuzzDecodeColumns(f *testing.F) {
	seeds := [][]v1beta1.OMENativeInstanceStatus{
		uniformRows(1), uniformRows(64), fullFeatureRows(), wireExampleRows(), representativeRows(300),
	}
	for _, rows := range seeds {
		columns, err := EncodeColumns(rows, fuzzLimit)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(mustJSON(f, columns))
	}
	for _, raw := range []string{
		`{}`,
		`{"members":""}`,
		`{"members":"0"}`,
		`{"members":"0","phases":[]}`,
		`{"members":"0","phases":[{"value":"Ready","indexes":"0-2147483647"}]}`,
		`{"members":"0-2147483647","phases":[{"value":"Ready","indexes":"0-2147483647"}]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"rowOrder":[3,2,1,0]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"rowOrder":[0,1,2,3]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"entries":[{"index":2}]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"entries":[{"index":2,"conditions":[]}]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"incarnations":[{"value":-9223372036854775808,"indexes":"1"}]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"podCounts":[{"value":2147483647,"indexes":"0-3"}]}`,
		`{"members":"0-3","phases":[{"value":"Ready","indexes":"0-3"}],"admitted":"","activeOrdinalOne":"0-3"}`,
	} {
		f.Add([]byte(raw))
	}

	f.Fuzz(func(t *testing.T, raw []byte) {
		var columns v1beta1.InstanceStatusColumns
		if err := json.Unmarshal(raw, &columns); err != nil {
			return
		}
		rows, err := DecodeColumns(&columns, fuzzLimit)
		if err != nil {
			if rows != nil {
				t.Fatalf("failed decode returned %d rows", len(rows))
			}
			if _, ok := ErrorReasonOf(err); !ok {
				t.Fatalf("uncatalogued error: %v", err)
			}
			return
		}
		if len(rows) == 0 || len(rows) > fuzzLimit {
			t.Fatalf("accepted payload decoded to %d rows", len(rows))
		}
		encoded, err := EncodeColumns(rows, fuzzLimit)
		if err != nil {
			t.Fatalf("decoded rows are not encodable: %v", err)
		}
		decodedAgain, err := DecodeColumns(encoded, fuzzLimit)
		if err != nil {
			t.Fatalf("re-encoded payload does not decode: %v", err)
		}
		assertRowsEqual(t, rows, decodedAgain)
		encodedAgain, err := EncodeColumns(decodedAgain, fuzzLimit)
		if err != nil {
			t.Fatal(err)
		}
		assertColumnsEqual(t, encoded, encodedAgain)
	})
}

// Stored statuses exercise each supported form of the payload.

// storedStatusesPath is the file of complete ColumnarV2 statuses as writers
// stored them, one per form of the payload and row fixture, kept verbatim:
// the decoder is checked against bytes an API server already holds, not
// against what the current encoder would write for the same rows.
const storedStatusesPath = "testdata/stored_statuses.json"

// storedStatusForms are the payload forms the file must hold for every row
// fixture. "entries" is the form whose entries carry every row's readySince;
// "columns" the form whose readySince columns carry them, the one the writer
// selects today.
var storedStatusForms = []string{"entries", "columns"}

// currentStoredStatusForm is the form the current writer selects.
const currentStoredStatusForm = "columns"

var updateStoredStatuses = flag.Bool("update-stored-statuses", false, "re-record the current writer's form in testdata/stored_statuses.json; every other form is kept verbatim")

// storedStatusRows maps the row fixture a stored status was written for to
// its rows, the ones the decode must return.
var storedStatusRows = map[string]func() []v1beta1.OMENativeInstanceStatus{
	"readySince/50": func() []v1beta1.OMENativeInstanceStatus { return readySinceRows(50) },
	"fullFeature":   fullFeatureRows,
}

// loadStoredStatuses reads the file: form/fixture name to the stored status
// JSON.
func loadStoredStatuses(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(filepath.FromSlash(storedStatusesPath))
	if err != nil {
		t.Fatalf("read %s: %v", storedStatusesPath, err)
	}
	stored := map[string]json.RawMessage{}
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatalf("parse %s: %v", storedStatusesPath, err)
	}
	return stored
}

// TestDecoderReadsEveryStoredStatusForm decodes each stored status, through
// DecodeStatus and through the Decoder a controller reads a fetched object
// with, and requires the row fixture it was written for, readySince
// included; the file must hold every form for every fixture.
func TestDecoderReadsEveryStoredStatusForm(t *testing.T) {
	t.Parallel()
	stored := loadStoredStatuses(t)
	for _, form := range storedStatusForms {
		for fixture := range storedStatusRows {
			if _, ok := stored[form+"/"+fixture]; !ok {
				t.Errorf("%s holds no %q status for %s", storedStatusesPath, form, fixture)
			}
		}
	}
	names := make([]string, 0, len(stored))
	for name := range stored {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		form, fixture, _ := strings.Cut(name, "/")
		rowsOf, ok := storedStatusRows[fixture]
		if !ok {
			t.Fatalf("%s names the unknown row fixture %q (form %s)", name, fixture, form)
		}
		raw := stored[name]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			want := rowsOf()
			ClearPodDerivedObservations(want)

			var status v1beta1.InferenceReplicaStatus
			if err := json.Unmarshal(raw, &status); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			rows, encoding, err := DecodeStatus(&status, testLimit)
			if err != nil || encoding != EncodingColumnarV2 {
				t.Fatalf("DecodeStatus() = (%q, %v), want ColumnarV2", encoding, err)
			}
			assertRowsEqual(t, want, rows)

			var ir v1beta1.InferenceReplica
			if err := json.Unmarshal(raw, &ir.Status); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if _, err := NewDecoder(testLimit).Decode(&ir); err != nil {
				t.Fatalf("Decode() error = %v", err)
			}
			if ir.Status.InstanceStatusColumns != nil || ir.Status.InstanceStatusEncoding != nil {
				t.Fatal("the decoded object still carries the columns")
			}
			assertRowsEqual(t, want, ir.Status.InstanceStatuses)
		})
	}
}

// TestStoredStatusesHoldTheCurrentWriterForm requires the file's entry for
// the current form of every row fixture to be the status the writer selects
// today, so the file follows the encoder; the other forms are never
// regenerated, which is what makes them worth decoding.
func TestStoredStatusesHoldTheCurrentWriterForm(t *testing.T) {
	stored := loadStoredStatuses(t)
	stale := false
	for fixture, rowsOf := range storedStatusRows {
		selection, err := SelectCandidate(logicalStatus(rowsOf()), testLimit)
		if err != nil || selection.ColumnarV2 == nil {
			t.Fatalf("%s: SelectCandidate() = %+v, %v", fixture, selection, err)
		}
		want := mustJSON(t, selection.ColumnarV2.Status)
		name := currentStoredStatusForm + "/" + fixture
		var got []byte
		if raw, ok := stored[name]; ok {
			got = mustJSON(t, json.RawMessage(raw))
		}
		if string(got) != string(want) {
			stale = true
			t.Errorf("%s: %q is not what the writer selects today", storedStatusesPath, name)
			stored[name] = want
		}
	}
	if !stale || !*updateStoredStatuses {
		return
	}
	data, err := json.MarshalIndent(stored, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.FromSlash(storedStatusesPath), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("re-recorded the %q entries of %s", currentStoredStatusForm, storedStatusesPath)
}

// The benchmarks measure expanding columns into rows.

func BenchmarkDecodeColumns(b *testing.B) {
	for _, bc := range benchmarkCases() {
		columns := mustEncode(b, bc.rows, testLimit)
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := DecodeColumns(columns, testLimit); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
