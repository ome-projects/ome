package irstatus

import (
	"math"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestReadySinceColumnsMatchTheWireExample records the wire form of the
// readySince columns: three Instances Ready eleven seconds apart become one
// base time, one index set and three offsets at the end of the document,
// and no entry.
func TestReadySinceColumnsMatchTheWireExample(t *testing.T) {
	t.Parallel()
	columns := mustEncode(t, readySinceRows(3), testLimit)
	if columns.Entries != nil {
		t.Fatalf("the readySince of a row at rest must not take an entry: %+v", columns.Entries)
	}
	got := string(mustJSON(t, columns))
	wantTail := `"admitted":"0-2","readySinceBase":"2026-03-04T05:06:07Z",` +
		`"readySinceIndexes":"0-2","readySinceOffsets":[0,11,22]}`
	if !strings.HasSuffix(got, wantTail) || strings.Count(got, "readySince") != 3 {
		t.Fatalf("wire JSON differs:\n want the tail %s\n got  %s", wantTail, got)
	}
	assertRowsEqual(t, readySinceRows(3), mustDecode(t, columns, testLimit))
}

// TestReadySinceColumnsCarryTheTimesExactlyOrNotAtAll states when the three
// columns are written: whole-second times whose span fits an int32 of
// seconds go to the columns, from any row order and however sparse; a
// sub-second time or a wider span keeps every time in the entries, so a
// decode returns the rows exactly either way.
func TestReadySinceColumnsCarryTheTimesExactlyOrNotAtAll(t *testing.T) {
	t.Parallel()
	timeAt := func(d time.Duration) *metav1.Time { at := fixtureTimePlus(d); return &at }
	tests := []struct {
		name        string
		rows        func() []v1beta1.OMENativeInstanceStatus
		wantColumns bool
		wantIndexes string
		wantOffsets []int32
	}{
		{name: "sparse times in a non-ascending order", rows: func() []v1beta1.OMENativeInstanceStatus {
			rows := uniformRows(12)
			rows[9].ReadySince = timeAt(5 * time.Second)
			rows[3].ReadySince = timeAt(time.Minute)
			rows[0], rows[11] = rows[11], rows[0]
			return rows
		}, wantColumns: true, wantIndexes: "3,9", wantOffsets: []int32{55, 0}},
		{name: "the widest span the columns carry", rows: func() []v1beta1.OMENativeInstanceStatus {
			rows := uniformRows(2)
			rows[0].ReadySince = timeAt(0)
			rows[1].ReadySince = timeAt(math.MaxInt32 * time.Second)
			return rows
		}, wantColumns: true, wantIndexes: "0-1", wantOffsets: []int32{0, math.MaxInt32}},
		{name: "a span one second too wide", rows: func() []v1beta1.OMENativeInstanceStatus {
			rows := uniformRows(2)
			rows[0].ReadySince = timeAt(0)
			rows[1].ReadySince = timeAt((math.MaxInt32 + 1) * time.Second)
			return rows
		}},
		{name: "a sub-second time", rows: func() []v1beta1.OMENativeInstanceStatus {
			rows := uniformRows(3)
			rows[0].ReadySince = timeAt(0)
			rows[1].ReadySince = timeAt(time.Second + time.Millisecond)
			return rows
		}},
		{name: "no time at all", rows: func() []v1beta1.OMENativeInstanceStatus { return uniformRows(3) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			rows := test.rows()
			columns := mustEncode(t, rows, testLimit)
			inColumns := columns.ReadySinceBase != nil
			if inColumns != test.wantColumns {
				t.Fatalf("readySince columns present = %t, want %t: %+v", inColumns, test.wantColumns, columns)
			}
			entryTimes := 0
			for _, entry := range columns.Entries {
				if entry.ReadySince != nil {
					entryTimes++
				}
			}
			rowTimes := 0
			for _, row := range rows {
				if row.ReadySince != nil {
					rowTimes++
				}
			}
			if test.wantColumns {
				if *columns.ReadySinceIndexes != test.wantIndexes || !equalInt32s(columns.ReadySinceOffsets, test.wantOffsets) || entryTimes != 0 {
					t.Fatalf("readySince columns = (%s, %v) with %d entry times, want (%s, %v) and none",
						*columns.ReadySinceIndexes, columns.ReadySinceOffsets, entryTimes, test.wantIndexes, test.wantOffsets)
				}
			} else if entryTimes != rowTimes {
				t.Fatalf("%d of %d times are in the entries", entryTimes, rowTimes)
			}
			assertRowsEqual(t, rows, mustDecode(t, columns, testLimit))
		})
	}
}

// readySinceColumnRefusals holds every column shape the readySince validator
// refuses: which columns are present, the index text, the offsets, and the
// error each shape reports. Rows with two faults state which check runs first.
var readySinceColumnRefusals = []struct {
	name       string
	base       bool
	hasIndexes bool
	indexes    string
	offsets    []int32
	wantReason ErrorReason
	wantText   string
}{
	{name: "only the base column", base: true, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "only the index column", hasIndexes: true, indexes: "2", wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "only the offset column", offsets: []int32{0}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "only an empty offset column", offsets: []int32{}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "base and indexes without offsets", base: true, hasIndexes: true, indexes: "2", wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "base and offsets without indexes", base: true, offsets: []int32{0}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "indexes and offsets without base", hasIndexes: true, indexes: "2", offsets: []int32{0}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "blank index text", base: true, hasIndexes: true, offsets: []int32{0}, wantReason: ErrorReasonRangeSyntax, wantText: "instance index set syntax is invalid"},
	{name: "descending range in the index text", base: true, hasIndexes: true, indexes: "9-0", offsets: []int32{0}, wantReason: ErrorReasonRangeOrder, wantText: "instance index set order is invalid"},
	{name: "overflowing number in the index text", base: true, hasIndexes: true, indexes: "99999999999999999999", offsets: []int32{0}, wantReason: ErrorReasonRangeOverflow, wantText: "instance index set exceeds the supported index domain"},
	{name: "missing base with blank index text", hasIndexes: true, offsets: []int32{0}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "indexes past the member count", base: true, hasIndexes: true, indexes: "0-10", offsets: []int32{0}, wantReason: ErrorReasonCardinalityLimit, wantText: "instance status cardinality limit is invalid"},
	{name: "adjacent indexes that are not canonical", base: true, hasIndexes: true, indexes: "2,3", offsets: []int32{0, 1}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "indexes outside the members", base: true, hasIndexes: true, indexes: "12", offsets: []int32{0}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "explicitly empty offsets", base: true, hasIndexes: true, indexes: "2", offsets: []int32{}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "fewer offsets than named Instances", base: true, hasIndexes: true, indexes: "2,7", offsets: []int32{0}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "more offsets than named Instances", base: true, hasIndexes: true, indexes: "2", offsets: []int32{0, 5}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "negative offset", base: true, hasIndexes: true, indexes: "2,7", offsets: []int32{0, -1}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
	{name: "no zero offset", base: true, hasIndexes: true, indexes: "2", offsets: []int32{11}, wantReason: ErrorReasonCanonicalOrder, wantText: "instance status column order is not canonical"},
	{name: "invalid index text is checked before empty offsets", base: true, hasIndexes: true, offsets: []int32{}, wantReason: ErrorReasonRangeSyntax, wantText: "instance index set syntax is invalid"},
	{name: "the offset count is checked before negative values", base: true, hasIndexes: true, indexes: "2,7", offsets: []int32{0, -1, 5}, wantReason: ErrorReasonCoverage, wantText: "instance status column coverage is invalid"},
	{name: "negative offsets are checked before a missing zero", base: true, hasIndexes: true, indexes: "2,7", offsets: []int32{3, -1}, wantReason: ErrorReasonValueDomain, wantText: "instance status value is outside its supported domain"},
}

// TestValidateReadySinceColumnsRefusesInvalidColumns locks every refusal of
// the readySince validator: the error reason and the exact error text.
func TestValidateReadySinceColumnsRefusesInvalidColumns(t *testing.T) {
	t.Parallel()
	for _, test := range readySinceColumnRefusals {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			plan, err := validateReadySinceColumns(readySinceColumnsForTest(test.base, test.hasIndexes, test.indexes, test.offsets), readySinceMembersForTest(t))
			if err == nil {
				t.Fatalf("validateReadySinceColumns() = %+v, want error %q", plan, test.wantReason)
			}
			if plan != nil {
				t.Fatalf("validateReadySinceColumns() returned a plan with error %v", err)
			}
			assertCodecReason(t, err, test.wantReason)
			if err.Error() != test.wantText {
				t.Fatalf("validateReadySinceColumns() error = %q, want %q", err.Error(), test.wantText)
			}
		})
	}
}

// readySinceColumnAcceptances holds the valid shapes: no column at all, one
// timed Instance, several timed Instances, and the zero offset past the
// first position, each with the plan it returns.
var readySinceColumnAcceptances = []struct {
	name        string
	base        bool
	hasIndexes  bool
	indexes     string
	offsets     []int32
	wantNil     bool
	wantIndexes string
	wantOffsets []int32
}{
	{name: "no column at all", wantNil: true},
	{name: "one timed Instance", base: true, hasIndexes: true, indexes: "2", offsets: []int32{0}, wantIndexes: "2", wantOffsets: []int32{0}},
	{name: "several timed Instances", base: true, hasIndexes: true, indexes: "2,7,9", offsets: []int32{0, 11, 3600}, wantIndexes: "2,7,9", wantOffsets: []int32{0, 11, 3600}},
	{name: "zero offset past the first position", base: true, hasIndexes: true, indexes: "2,7", offsets: []int32{5, 0}, wantIndexes: "2,7", wantOffsets: []int32{5, 0}},
}

// TestValidateReadySinceColumnsAcceptsValidColumns locks the valid column
// shapes: an absent set returns no plan, and a present set returns the
// parsed index set, the offsets and the base.
func TestValidateReadySinceColumnsAcceptsValidColumns(t *testing.T) {
	t.Parallel()
	for _, test := range readySinceColumnAcceptances {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			plan, err := validateReadySinceColumns(readySinceColumnsForTest(test.base, test.hasIndexes, test.indexes, test.offsets), readySinceMembersForTest(t))
			if err != nil {
				t.Fatalf("validateReadySinceColumns() error = %v", err)
			}
			if test.wantNil {
				if plan != nil {
					t.Fatalf("validateReadySinceColumns() = %+v, want no plan", plan)
				}
				return
			}
			if plan == nil {
				t.Fatal("validateReadySinceColumns() returned no plan")
			}
			if plan.indexes.String() != test.wantIndexes || !equalInt32s(plan.offsets, test.wantOffsets) || !plan.base.Equal(&fixtureTime) {
				t.Fatalf("validateReadySinceColumns() = (%s, %v, %v), want (%s, %v, %v)",
					plan.indexes.String(), plan.offsets, plan.base, test.wantIndexes, test.wantOffsets, fixtureTime)
			}
		})
	}
}

// readySinceMembersForTest parses the ten members every row validates against.
func readySinceMembersForTest(t *testing.T) indexSet {
	t.Helper()
	members, err := parseIndexSet("0-9", 64)
	if err != nil {
		t.Fatalf("parseIndexSet() error = %v", err)
	}
	return members
}

// readySinceColumnsForTest builds the three columns one row validates: a nil
// offset slice leaves the column absent, an empty one writes it empty.
func readySinceColumnsForTest(base, hasIndexes bool, indexes string, offsets []int32) *v1beta1.InstanceStatusColumns {
	columns := &v1beta1.InstanceStatusColumns{}
	if base {
		at := fixtureTime
		columns.ReadySinceBase = &at
	}
	if hasIndexes {
		columns.ReadySinceIndexes = &indexes
	}
	columns.ReadySinceOffsets = offsets
	return columns
}

func equalInt32s(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestDecodeTakesTheReadySinceOfAnEntryWithoutTheColumns: a payload with no
// readySince columns gives each row the readySince of its entry, and a row
// without an entry has none.
func TestDecodeTakesTheReadySinceOfAnEntryWithoutTheColumns(t *testing.T) {
	t.Parallel()
	later := fixtureTimePlus(22 * time.Second)
	columns := &v1beta1.InstanceStatusColumns{
		Members: "0-2",
		Phases:  []v1beta1.InstanceStatusPhaseGroup{{Value: v1beta1.OMENativeInstanceReady, Indexes: "0-2"}},
		Entries: []v1beta1.InstanceStatusEntry{{Index: 0, ReadySince: &fixtureTime}, {Index: 2, ReadySince: &later}},
	}
	for name, decode := range map[string]func(*v1beta1.InstanceStatusColumns, uint64) ([]v1beta1.OMENativeInstanceStatus, error){
		"copying": DecodeColumns, "taking": consumeColumns,
	} {
		rows, err := decode(columns, testLimit)
		if err != nil {
			t.Fatalf("%s decode: %v", name, err)
		}
		if rows[0].ReadySince == nil || !rows[0].ReadySince.Equal(&fixtureTime) || rows[1].ReadySince != nil ||
			rows[2].ReadySince == nil || !rows[2].ReadySince.Equal(&later) {
			t.Fatalf("%s decode read the entry times as %v, %v, %v", name, rows[0].ReadySince, rows[1].ReadySince, rows[2].ReadySince)
		}
	}
}

// TestReadySinceFormDecidesWhereTheTimesAreStored: the same rows encode to
// the three columns under ReadySinceInColumns and to one entry per timed
// row under ReadySinceInEntries, the form for a served schema without the
// columns; both decode to the rows exactly, and the writer's selection
// takes the entries form as a ColumnarV2 payload all the same.
func TestReadySinceFormDecidesWhereTheTimesAreStored(t *testing.T) {
	t.Parallel()
	rows := readySinceRows(50)
	inColumns, err := EncodeColumnsStoring(rows, testLimit, ReadySinceInColumns)
	if err != nil {
		t.Fatalf("EncodeColumnsStoring(columns): %v", err)
	}
	if inColumns.ReadySinceBase == nil || inColumns.Entries != nil {
		t.Fatalf("under ReadySinceInColumns the times take the columns and no entry: %s", mustJSON(t, inColumns))
	}
	if string(mustJSON(t, mustEncode(t, rows, testLimit))) != string(mustJSON(t, inColumns)) {
		t.Fatal("EncodeColumns stores the times in the columns")
	}
	inEntries, err := EncodeColumnsStoring(rows, testLimit, ReadySinceInEntries)
	if err != nil {
		t.Fatalf("EncodeColumnsStoring(entries): %v", err)
	}
	if inEntries.ReadySinceBase != nil || inEntries.ReadySinceIndexes != nil || inEntries.ReadySinceOffsets != nil {
		t.Fatalf("under ReadySinceInEntries no readySince column is written: %s", mustJSON(t, inEntries))
	}
	if len(inEntries.Entries) != len(rows) {
		t.Fatalf("under ReadySinceInEntries every timed row costs one entry: %d entries for %d rows", len(inEntries.Entries), len(rows))
	}
	for i, entry := range inEntries.Entries {
		if entry.Index != rows[i].Index || entry.ReadySince == nil || !entry.ReadySince.Equal(rows[i].ReadySince) {
			t.Fatalf("entry %d = %+v, want the readySince of row %d (%v)", i, entry, rows[i].Index, rows[i].ReadySince)
		}
	}
	assertRowsEqual(t, rows, mustDecode(t, inColumns, testLimit))
	assertRowsEqual(t, rows, mustDecode(t, inEntries, testLimit))

	selection, err := SelectCandidateStoring(logicalStatus(rows), testLimit, ReadySinceInEntries)
	if err != nil {
		t.Fatalf("SelectCandidateStoring: %v", err)
	}
	selected := selection.SelectedCandidate()
	if selected.Encoding != EncodingColumnarV2 || selected.Status.InstanceStatusColumns.ReadySinceBase != nil ||
		len(selected.Status.InstanceStatusColumns.Entries) != len(rows) {
		t.Fatalf("the selection under ReadySinceInEntries is the column form with one entry per timed row, got %s", mustJSON(t, selected.Status))
	}
	if ReadySinceInColumns.String() != "columns" || ReadySinceInEntries.String() != "entries" {
		t.Fatalf("the forms name themselves columns and entries, got %q and %q", ReadySinceInColumns, ReadySinceInEntries)
	}
}
