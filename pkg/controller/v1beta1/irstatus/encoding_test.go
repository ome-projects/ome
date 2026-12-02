package irstatus

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The stored fields determine which status format the reader accepts.

func TestObservedEncodingAndDecodeStatus(t *testing.T) {
	t.Parallel()
	columns := mustEncode(t, uniformRows(3), testLimit)
	marker := v1beta1.InstanceStatusEncodingColumnarV2
	unknown := v1beta1.InstanceStatusEncoding("ColumnarV3")
	empty := v1beta1.InstanceStatusEncoding("")
	tests := []struct {
		name         string
		status       *v1beta1.InferenceReplicaStatus
		limit        uint64
		wantEncoding Encoding
		wantRows     int
		wantReason   ErrorReason
	}{
		{name: "nil status", status: nil, limit: 1, wantEncoding: EncodingDenseV1},
		{name: "empty status", status: &v1beta1.InferenceReplicaStatus{}, limit: 1, wantEncoding: EncodingDenseV1},
		{name: "dense rows have no cardinality check", status: logicalStatus(uniformRows(10)), limit: 1, wantEncoding: EncodingDenseV1, wantRows: 10},
		{name: "columnar", status: columnarStatus(columns), limit: 3, wantEncoding: EncodingColumnarV2, wantRows: 3},
		{name: "columnar above limit", status: columnarStatus(columns), limit: 2, wantReason: ErrorReasonCardinalityLimit},
		{name: "unmarked with columns", status: &v1beta1.InferenceReplicaStatus{InstanceStatusColumns: columns}, limit: testLimit, wantReason: ErrorReasonRepresentationUnion},
		{name: "marker without columns", status: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &marker}, limit: testLimit, wantReason: ErrorReasonRepresentationUnion},
		{name: "marker with dense rows", status: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &marker, InstanceStatusColumns: columns, InstanceStatuses: uniformRows(1)}, limit: testLimit, wantReason: ErrorReasonRepresentationUnion},
		{name: "unknown marker", status: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &unknown, InstanceStatusColumns: columns}, limit: testLimit, wantReason: ErrorReasonUnknownEncoding},
		{name: "empty marker", status: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &empty, InstanceStatusColumns: columns}, limit: testLimit, wantReason: ErrorReasonUnknownEncoding},
		{name: "corrupt columns", status: columnarStatus(&v1beta1.InstanceStatusColumns{Members: "0-2"}), limit: testLimit, wantReason: ErrorReasonCoverage},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			rows, encoding, err := DecodeStatus(test.status, test.limit)
			if test.wantReason != "" {
				if rows != nil || encoding != "" {
					t.Fatalf("failed decode returned rows=%d encoding=%q", len(rows), encoding)
				}
				assertCodecReason(t, err, test.wantReason)
				if _, observeErr := ObservedEncoding(test.status); observeErr == nil && test.wantReason != ErrorReasonCardinalityLimit && test.wantReason != ErrorReasonCoverage {
					t.Fatal("ObservedEncoding accepted an invalid union")
				}
				return
			}
			if err != nil {
				t.Fatalf("DecodeStatus() error = %v", err)
			}
			if encoding != test.wantEncoding || len(rows) != test.wantRows {
				t.Fatalf("DecodeStatus() = (%d rows, %q), want (%d rows, %q)", len(rows), encoding, test.wantRows, test.wantEncoding)
			}
			observed, err := ObservedEncoding(test.status)
			if err != nil || observed != test.wantEncoding {
				t.Fatalf("ObservedEncoding() = (%q, %v), want %q", observed, err, test.wantEncoding)
			}
		})
	}
}

// The benchmarks measure status reads for large replicas.

// BenchmarkFleetDecodeStatus is the cost of one read's decode at fleet size
// for each stored shape, with the stored bytes of that shape reported beside
// the time.
func BenchmarkFleetDecodeStatus(b *testing.B) {
	for _, op := range fleetDecodeOps(b) {
		b.Run(op.name, func(b *testing.B) {
			b.ReportMetric(float64(op.bytes), "status-bytes")
			benchmarkOp(b, op.op)
		})
	}
}

// The benchmarks measure decoding a complete status in each format.

func BenchmarkDecodeStatusDenseV1Baseline(b *testing.B) {
	for _, bc := range benchmarkCases() {
		op := decodeStatusOp(mustJSON(b, logicalStatus(bc.rows)))
		b.Run(bc.name, func(b *testing.B) { benchmarkOp(b, op) })
	}
}

func BenchmarkDecodeStatusColumnarV2(b *testing.B) {
	for _, bc := range benchmarkCases() {
		selection, err := SelectCandidate(logicalStatus(bc.rows), testLimit)
		if err != nil || selection.ColumnarV2 == nil {
			b.Fatalf("SelectCandidate() = %+v, %v", selection, err)
		}
		op := decodeStatusOp(mustJSON(b, selection.ColumnarV2.Status))
		b.Run(bc.name, func(b *testing.B) { benchmarkOp(b, op) })
	}
}
