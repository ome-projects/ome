package irstatus

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
)

// The row fixtures live in irstatustest so the real-API-server suites measure
// the same deterministic inputs; these names keep the codec tests terse.
const (
	fixtureRevision      = irstatustest.Revision
	fixtureOtherRevision = irstatustest.OtherRevision
	fixtureContainer     = irstatustest.Container
)

var fixtureTime = irstatustest.Time

func fixtureTimePlus(d time.Duration) metav1.Time { return irstatustest.TimePlus(d) }

func uniformRows(n int) []v1beta1.OMENativeInstanceStatus { return irstatustest.UniformRows(n) }
func readySinceRows(n int) []v1beta1.OMENativeInstanceStatus {
	return irstatustest.ReadySinceRows(n)
}
func readySinceGangRows(n, podsPerInstance int) []v1beta1.OMENativeInstanceStatus {
	return irstatustest.ReadySinceGangRows(n, podsPerInstance)
}
func massFailureRows() []v1beta1.OMENativeInstanceStatus { return irstatustest.MassFailureRows() }
func representativeRows(n int) []v1beta1.OMENativeInstanceStatus {
	return irstatustest.RepresentativeRows(n)
}
func fullFeatureRows() []v1beta1.OMENativeInstanceStatus { return irstatustest.FullFeatureRows() }
func wireExampleRows() []v1beta1.OMENativeInstanceStatus { return irstatustest.WireExampleRows() }

func logicalStatus(rows []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplicaStatus {
	return irstatustest.LogicalStatus(rows)
}

func columnarStatus(columns *v1beta1.InstanceStatusColumns) *v1beta1.InferenceReplicaStatus {
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	return &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &encoding, InstanceStatusColumns: columns}
}

func mustEncode(t testing.TB, rows []v1beta1.OMENativeInstanceStatus, limit uint64) *v1beta1.InstanceStatusColumns {
	t.Helper()
	columns, err := EncodeColumns(rows, limit)
	if err != nil {
		t.Fatalf("EncodeColumns() error = %v", err)
	}
	return columns
}

func mustDecode(t testing.TB, columns *v1beta1.InstanceStatusColumns, limit uint64) []v1beta1.OMENativeInstanceStatus {
	t.Helper()
	rows, err := DecodeColumns(columns, limit)
	if err != nil {
		t.Fatalf("DecodeColumns() error = %v", err)
	}
	return rows
}

func mustJSON(t testing.TB, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return data
}

// assertRowsEqual compares rows with API semantics: nil and empty slices are
// the same, times compare by instant, and pointers compare by value.
func assertRowsEqual(t testing.TB, want, got []v1beta1.OMENativeInstanceStatus) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("row count = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if !equality.Semantic.DeepEqual(want[i], got[i]) {
			t.Fatalf("row %d differs:\n want %s\n got  %s", i, mustJSON(t, want[i]), mustJSON(t, got[i]))
		}
		if wantJSON, gotJSON := mustJSON(t, want[i]), mustJSON(t, got[i]); string(wantJSON) != string(gotJSON) {
			t.Fatalf("row %d wire differs:\n want %s\n got  %s", i, wantJSON, gotJSON)
		}
	}
}

func assertColumnsEqual(t testing.TB, want, got *v1beta1.InstanceStatusColumns) {
	t.Helper()
	if wantJSON, gotJSON := mustJSON(t, want), mustJSON(t, got); string(wantJSON) != string(gotJSON) {
		t.Fatalf("columns differ:\n want %s\n got  %s", wantJSON, gotJSON)
	}
}

// Status fixtures share a limit on the number of rows.

const testLimit = 5000

// The encoder and decoder use the same row limit for fuzz inputs.

const fuzzLimit = 4096

// rowsFromBytes is a deterministic row generator over fuzz input: each row
// consumes a few bytes that select its index, phase, values, and records.
func rowsFromBytes(raw []byte) []v1beta1.OMENativeInstanceStatus {
	phases := []v1beta1.OMENativeInstancePhase{
		v1beta1.OMENativeInstancePending, v1beta1.OMENativeInstanceCreating, v1beta1.OMENativeInstanceReady,
		v1beta1.OMENativeInstanceUpdating, v1beta1.OMENativeInstanceRestarting, v1beta1.OMENativeInstanceMigrating,
		v1beta1.OMENativeInstanceFailed, v1beta1.OMENativeInstanceDeleting, "", "Unknown",
	}
	const rowBytes = 8
	rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(raw)/rowBytes)
	for offset := 0; offset+rowBytes <= len(raw); offset += rowBytes {
		chunk := raw[offset : offset+rowBytes]
		index := int32(binary.LittleEndian.Uint16(chunk[0:2]))
		if chunk[2]&1 == 1 {
			index = -index
		}
		row := v1beta1.OMENativeInstanceStatus{
			Index:             index,
			Phase:             phases[int(chunk[3])%len(phases)],
			Incarnation:       int64(int8(chunk[4])),
			PodCount:          int32(int8(chunk[5])) / 16,
			ServingPodCount:   int32(chunk[5] % 3),
			AvailablePodCount: int32(chunk[5] % 2),
			Admitted:          chunk[6]&1 == 1,
			ActiveOrdinal:     int32(chunk[6]>>1) % 3,
			ReadyPodCount:     int32(chunk[7] % 5),
		}
		if chunk[6]&2 == 2 {
			row.RunningRevision = fmt.Sprintf("rev-%d", chunk[7]%4)
		}
		if chunk[6]&4 == 4 {
			row.TargetRevision = fmt.Sprintf("rev-%d", chunk[7]%3)
		}
		if chunk[6]&8 == 8 {
			row.ReadySince = &fixtureTime
		}
		if chunk[6]&16 == 16 {
			row.Operation = &v1beta1.InstanceOperation{ID: fmt.Sprintf("op-%d", chunk[7]), Type: v1beta1.InstanceOperationRestart, Step: "Drain", StartedAt: fixtureTime, LastProgressAt: fixtureTime}
		}
		if chunk[6]&32 == 32 {
			row.LastFailure = &v1beta1.InstanceTermination{PodName: fmt.Sprintf("pod-%d", chunk[7]), Reason: "Error", Time: fixtureTime}
		}
		if chunk[6]&64 == 64 {
			row.Conditions = []metav1.Condition{{Type: "AllPodsReady", Status: metav1.ConditionFalse, Reason: "Waiting", LastTransitionTime: fixtureTime}}
		}
		if chunk[6]&128 == 128 {
			row.NodesOccupied = []string{"node-a"}
		}
		rows = append(rows, row)
	}
	return rows
}

// Large replicas exercise the cost of reading and writing status.

// fleetRows is the benchmark's largest shape: 4,000 Instances on one
// InferenceReplica.
const fleetRows = 4000

// fleetFixture is one shape at fleet size with both stored forms built once:
// the name the benchmarks and the goldens share, the logical status, the
// writer's selection over it, and the serialized bytes of each form.
type fleetFixture struct {
	name      string
	logical   *v1beta1.InferenceReplicaStatus
	selection *Selection
	dense     []byte
	columnar  []byte
}

// fleetShape is one row set at one size: the name the benchmarks and the
// goldens share, and the rows.
type fleetShape struct {
	name string
	rows []v1beta1.OMENativeInstanceStatus
}

// fleetShapes are the shapes at n Instances: at rest with every row equal
// (uniform); at rest as a reference replica stores it, every row carrying
// its own readySince (readySince); and mid-roll with the representative mix
// of phases, revisions and records (representative).
func fleetShapes(n int) []fleetShape {
	return []fleetShape{
		{name: fmt.Sprintf("uniform/%d", n), rows: uniformRows(n)},
		{name: fmt.Sprintf("readySince/%d", n), rows: readySinceRows(n)},
		{name: fmt.Sprintf("representative/%d", n), rows: representativeRows(n)},
	}
}

// selectShape is the writer's selection over one shape's rows; every shape
// here is eligible for columns.
func selectShape(tb testing.TB, shape fleetShape) *Selection {
	tb.Helper()
	selection, err := SelectCandidate(logicalStatus(shape.rows), testLimit)
	if err != nil || selection.ColumnarV2 == nil {
		tb.Fatalf("%s: SelectCandidate() = %+v, %v", shape.name, selection, err)
	}
	return selection
}

// fleetFixtures are the shapes at 4,000 Instances with both stored forms
// built once.
func fleetFixtures(tb testing.TB) []fleetFixture {
	tb.Helper()
	shapes := fleetShapes(fleetRows)
	fixtures := make([]fleetFixture, 0, len(shapes))
	for _, shape := range shapes {
		selection := selectShape(tb, shape)
		fixtures = append(fixtures, fleetFixture{
			name:      shape.name,
			logical:   logicalStatus(shape.rows),
			selection: selection,
			dense:     mustJSON(tb, selection.DenseV1.Status),
			columnar:  mustJSON(tb, selection.ColumnarV2.Status),
		})
	}
	return fixtures
}

// fleetOp is one codec path at fleet size: the name the benchmark and the
// allocation golden share, the operation, and the stored bytes a decode reads.
type fleetOp struct {
	name  string
	op    func() error
	bytes int
}

// fleetDecodeOps is one read's decode per fixture and stored shape, and the
// columns once more through the Decoder a controller reads a fetched object
// with, which drops the payload once the rows exist.
func fleetDecodeOps(tb testing.TB) []fleetOp {
	tb.Helper()
	var ops []fleetOp
	for _, fixture := range fleetFixtures(tb) {
		ops = append(ops,
			fleetOp{name: fixture.name + "/denseV1", op: decodeStatusOp(fixture.dense), bytes: len(fixture.dense)},
			fleetOp{name: fixture.name + "/columnarV2", op: decodeStatusOp(fixture.columnar), bytes: len(fixture.columnar)},
			fleetOp{name: fixture.name + "/columnarV2/fetched", op: decodeFetchedOp(fixture.columnar), bytes: len(fixture.columnar)})
	}
	return ops
}

// decodeFetchedOp is the decode a controller runs on a fetched object: the
// stored bytes into the object, then the Decoder over it.
func decodeFetchedOp(data []byte) func() error {
	return func() error {
		var ir v1beta1.InferenceReplica
		if err := json.Unmarshal(data, &ir.Status); err != nil {
			return err
		}
		_, err := NewDecoder(testLimit).Decode(&ir)
		return err
	}
}

// Status sizes and costs are measured on the same row fixtures.

// adversarialRows defeats grouping: every revision, incarnation, and count is
// unique per row, admission and the active ordinal alternate, and the phase
// cycles through every value, so each group carries one or two indices and
// the dense rows win.
func adversarialRows(n int) []v1beta1.OMENativeInstanceStatus {
	phases := []v1beta1.OMENativeInstancePhase{
		v1beta1.OMENativeInstancePending, v1beta1.OMENativeInstanceCreating, v1beta1.OMENativeInstanceReady, v1beta1.OMENativeInstanceUpdating,
		v1beta1.OMENativeInstanceRestarting, v1beta1.OMENativeInstanceMigrating, v1beta1.OMENativeInstanceFailed, v1beta1.OMENativeInstanceDeleting,
	}
	rows := uniformRows(n)
	for i := range rows {
		rows[i].Phase = phases[i%len(phases)]
		rows[i].RunningRevision = fmt.Sprintf("example-engine-%08d", i)
		rows[i].TargetRevision = fmt.Sprintf("example-engine-%08d", n+i)
		rows[i].Incarnation = int64(i + 1)
		rows[i].PodCount, rows[i].ServingPodCount, rows[i].AvailablePodCount = int32(i+1), int32(i+2), int32(i+3)
		rows[i].Admitted = i%2 == 0
		rows[i].ActiveOrdinal = int32(i % 2)
	}
	return rows
}

func decodeStatusOp(data []byte) func() error {
	return func() error {
		var status v1beta1.InferenceReplicaStatus
		if err := json.Unmarshal(data, &status); err != nil {
			return err
		}
		_, _, err := DecodeStatus(&status, testLimit)
		return err
	}
}

// benchmarkOp drives op under the benchmark harness.
func benchmarkOp(b *testing.B, op func() error) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := op(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkCases() []struct {
	name string
	rows []v1beta1.OMENativeInstanceStatus
} {
	return []struct {
		name string
		rows []v1beta1.OMENativeInstanceStatus
	}{
		{name: "uniform/2000", rows: uniformRows(2000)},
		{name: "uniform/5000", rows: uniformRows(5000)},
		{name: "representative/2000", rows: representativeRows(2000)},
		{name: "representative/5000", rows: representativeRows(5000)},
		{name: "massFailure/4000", rows: massFailureRows()},
	}
}
