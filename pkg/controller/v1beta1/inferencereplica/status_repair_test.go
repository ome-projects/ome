package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
)

// repairFixture is a stored IR with a Ready condition and revision pointers
// that the repair must preserve, plus a raw live read of it.
func repairFixture(t *testing.T, stored *v1beta1.InferenceReplica) (client.Client, *v1beta1.InferenceReplica) {
	t.Helper()
	stored.Status.Conditions = []metav1.Condition{{Type: InferenceReplicaConditionReady, Status: metav1.ConditionTrue, Reason: ReasonAllInstancesReady, Message: "ready", LastTransitionTime: selectionFixtureTime}}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(stored).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(stored), live); err != nil {
		t.Fatalf("live read: %v", err)
	}
	return c, live
}

func replacementOf(rows []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplicaStatus {
	return &v1beta1.InferenceReplicaStatus{InstanceStatuses: rows}
}

func TestRepairInstanceStatusDryRunWritesNothing(t *testing.T) {
	ctx := context.Background()
	c, live := repairFixture(t, fixtureIRWithRows("model-engine", uniformFixtureRows(8)))
	before := live.DeepCopy()
	storedBytes, _ := json.Marshal(&live.Status)

	outcome, err := RepairInstanceStatus(ctx, nil, irstatus.EncodingColumnarV2, testColumnarBound, InstanceStatusRepair{
		Live: live, ResourceVersion: live.ResourceVersion, Replacement: replacementOf(uniformFixtureRows(64)),
	}, false)
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if outcome.Applied || outcome.ResourceVersion != live.ResourceVersion {
		t.Fatalf("dry run must not apply: %+v", outcome)
	}
	if outcome.StoredEncoding != string(irstatus.EncodingDenseV1) || outcome.StoredRows != 8 || outcome.StoredBytes != len(storedBytes) {
		t.Fatalf("dry run must describe the stored representation: %+v", outcome)
	}
	if outcome.ReplacementRows != 64 || outcome.SelectedEncoding != irstatus.EncodingColumnarV2 || outcome.SelectedBytes <= 0 || outcome.SelectedBytes >= outcome.StoredBytes {
		t.Fatalf("dry run must report the selected candidate and its size: %+v", outcome)
	}
	after := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(live), after); err != nil {
		t.Fatalf("re-read: %v", err)
	}
	if after.ResourceVersion != before.ResourceVersion || !equality.Semantic.DeepEqual(after.Status, before.Status) {
		t.Fatal("a dry run must not change the stored object")
	}
	if !equality.Semantic.DeepEqual(live.Status, before.Status) {
		t.Fatal("a dry run must not modify the caller's live object")
	}
}

func TestRepairInstanceStatusRefusesStaleResourceVersion(t *testing.T) {
	ctx := context.Background()
	c, live := repairFixture(t, fixtureIRWithRows("model-engine", uniformFixtureRows(8)))
	before := live.DeepCopy()

	// Another writer lands after the live read.
	moved := live.DeepCopy()
	moved.Status.ObservedGeneration = 5
	if err := c.Status().Update(ctx, moved); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	_, err := RepairInstanceStatus(ctx, c, irstatus.EncodingDenseV1, 0, InstanceStatusRepair{
		Live: live, ResourceVersion: live.ResourceVersion, Replacement: replacementOf(uniformFixtureRows(4)),
	}, true)
	if !errors.Is(err, ErrInstanceStatusRepairRefused) || !apierrors.IsConflict(err) {
		t.Fatalf("a stale resourceVersion must be refused as a conflict, got %v", err)
	}
	after := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(live), after); err != nil {
		t.Fatalf("re-read: %v", err)
	}
	if after.ResourceVersion != moved.ResourceVersion || after.Status.ObservedGeneration != 5 || len(after.Status.InstanceStatuses) != len(before.Status.InstanceStatuses) {
		t.Fatalf("a refused repair must leave the concurrent write in place: %+v", after.Status)
	}
}

func TestRepairInstanceStatusRefusesInvalidReplacements(t *testing.T) {
	ctx := context.Background()
	_, live := repairFixture(t, fixtureIRWithRows("model-engine", uniformFixtureRows(8)))
	marker := v1beta1.InstanceStatusEncodingColumnarV2
	columns, err := irstatus.EncodeColumns(uniformFixtureRows(4), testColumnarBound)
	if err != nil {
		t.Fatalf("encode columns: %v", err)
	}
	withReplicas := replacementOf(uniformFixtureRows(4))
	withReplicas.Replicas = 4

	cases := map[string]struct {
		replacement *v1beta1.InferenceReplicaStatus
		bound       uint64
		want        string
	}{
		"nil":                    {replacement: nil, want: "a replacement is required"},
		"marker without columns": {replacement: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &marker}, want: "not a valid per-Instance representation"},
		"columns without marker": {replacement: &v1beta1.InferenceReplicaStatus{InstanceStatusColumns: columns}, want: "not a valid per-Instance representation"},
		"valid ColumnarV2":       {replacement: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &marker, InstanceStatusColumns: columns}, bound: testColumnarBound, want: "DenseV1 row set only"},
		"marker next to rows":    {replacement: &v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: &marker, InstanceStatusColumns: columns, InstanceStatuses: uniformFixtureRows(4)}, bound: testColumnarBound, want: "not a valid per-Instance representation"},
		"no rows":                {replacement: replacementOf(nil), want: "carries no rows"},
		"above the bound":        {replacement: replacementOf(uniformFixtureRows(9)), bound: 8, want: "above the configured maxDecodedInstances 8"},
		"unrelated status field": {replacement: withReplicas, want: "must carry only instanceStatuses"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := RepairInstanceStatus(ctx, nil, irstatus.EncodingDenseV1, tc.bound, InstanceStatusRepair{
				Live: live, ResourceVersion: live.ResourceVersion, Replacement: tc.replacement,
			}, false)
			if !errors.Is(err, ErrInstanceStatusRepairRefused) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want a refusal containing %q", err, tc.want)
			}
		})
	}

	if _, err := RepairInstanceStatus(ctx, nil, irstatus.EncodingDenseV1, 0, InstanceStatusRepair{Live: live, Replacement: replacementOf(uniformFixtureRows(4))}, false); !errors.Is(err, ErrInstanceStatusRepairRefused) {
		t.Fatalf("a missing resourceVersion must be refused, got %v", err)
	}
	if _, err := RepairInstanceStatus(ctx, nil, irstatus.EncodingDenseV1, 0, InstanceStatusRepair{ResourceVersion: "1", Replacement: replacementOf(uniformFixtureRows(4))}, false); !errors.Is(err, ErrInstanceStatusRepairRefused) {
		t.Fatalf("a missing live object must be refused, got %v", err)
	}
	if _, err := RepairInstanceStatus(ctx, nil, irstatus.Encoding(""), 0, InstanceStatusRepair{Live: live, ResourceVersion: live.ResourceVersion, Replacement: replacementOf(uniformFixtureRows(4))}, false); !errors.Is(err, ErrInstanceStatusTargetUnset) {
		t.Fatalf("an unset target must be refused, got %v", err)
	}
}

// TestRepairInstanceStatusAppliesUnderEachTarget pins the write: the rows are
// replaced, every other status field is preserved from the live object, the
// representation is the one the target selects, and the object decodes back
// to the replacement rows.
func TestRepairInstanceStatusAppliesUnderEachTarget(t *testing.T) {
	cases := map[string]struct {
		target irstatus.Encoding
		rows   []v1beta1.OMENativeInstanceStatus
		want   irstatus.Encoding
	}{
		"DenseV1 target":                     {target: irstatus.EncodingDenseV1, rows: uniformFixtureRows(64), want: irstatus.EncodingDenseV1},
		"ColumnarV2 target, columns smaller": {target: irstatus.EncodingColumnarV2, rows: uniformFixtureRows(64), want: irstatus.EncodingColumnarV2},
		"ColumnarV2 target, dense fallback":  {target: irstatus.EncodingColumnarV2, rows: decodeFixtureIR().Status.InstanceStatuses, want: irstatus.EncodingDenseV1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c, live := repairFixture(t, fixtureIRWithRows("model-engine", uniformFixtureRows(8)))
			before := live.DeepCopy()
			decoder := irstatus.NewDecoder(testColumnarBound)

			outcome, err := RepairInstanceStatus(ctx, c, tc.target, testColumnarBound, InstanceStatusRepair{
				Live: live, ResourceVersion: live.ResourceVersion, Replacement: replacementOf(tc.rows),
			}, true)
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			if !outcome.Applied || outcome.SelectedEncoding != tc.want || outcome.ResourceVersion == before.ResourceVersion {
				t.Fatalf("apply outcome = %+v", outcome)
			}
			stored, encoding := storedEncoding(t, c, client.ObjectKeyFromObject(live))
			if encoding != tc.want || stored.ResourceVersion != outcome.ResourceVersion {
				t.Fatalf("stored as %s (rv %s), want %s (rv %s)", encoding, stored.ResourceVersion, tc.want, outcome.ResourceVersion)
			}
			written, _ := json.Marshal(&stored.Status)
			if len(written) != outcome.SelectedBytes {
				t.Fatalf("stored status is %d bytes, outcome reported %d", len(written), outcome.SelectedBytes)
			}
			decoded := &v1beta1.InferenceReplica{}
			if _, err := irstatus.GetDecoded(ctx, irstatus.NewReader(c, decoder), client.ObjectKeyFromObject(live), decoded); err != nil {
				t.Fatalf("decoded read: %v", err)
			}
			wantRows := make([]v1beta1.OMENativeInstanceStatus, len(tc.rows))
			for i := range tc.rows {
				tc.rows[i].DeepCopyInto(&wantRows[i])
			}
			irstatus.ClearPodDerivedObservations(wantRows)
			if !equality.Semantic.DeepEqual(decoded.Status.InstanceStatuses, wantRows) {
				t.Fatalf("repaired rows differ from the replacement")
			}
			preserved, expected := decoded.Status, before.Status
			preserved.InstanceStatuses, expected.InstanceStatuses = nil, nil
			if !equality.Semantic.DeepEqual(preserved, expected) {
				t.Fatalf("repair changed status outside the per-Instance representation:\n got:  %+v\n want: %+v", preserved, expected)
			}
			if !equality.Semantic.DeepEqual(live.Status, before.Status) || live.ResourceVersion != before.ResourceVersion {
				t.Fatal("the caller's live object must not be modified")
			}
		})
	}
}

// TestRepairInstanceStatusRepairsUndecodableObject pins the purpose of the
// entry point: a stored payload the codec refuses is replaced without being
// decoded, and the object reconciles again afterwards.
func TestRepairInstanceStatusRepairsUndecodableObject(t *testing.T) {
	ctx := context.Background()
	rows := uniformFixtureRows(8)
	corrupt := columnarTwin(t, fixtureIRWithRows("model-engine", rows))
	corrupt.Status.InstanceStatusColumns.Members = "1-0"
	c, live := repairFixture(t, corrupt)
	decoder := irstatus.NewDecoder(testColumnarBound)
	if _, err := irstatus.GetDecoded(ctx, irstatus.NewReader(c, decoder), client.ObjectKeyFromObject(live), &v1beta1.InferenceReplica{}); err == nil {
		t.Fatal("fixture must be undecodable")
	}

	outcome, err := RepairInstanceStatus(ctx, c, irstatus.EncodingColumnarV2, testColumnarBound, InstanceStatusRepair{
		Live: live, ResourceVersion: live.ResourceVersion, Replacement: replacementOf(rows),
	}, true)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !strings.HasPrefix(outcome.StoredEncoding, "undecodable (") || !strings.Contains(outcome.StoredEncoding, string(irstatus.ErrorReasonRangeOrder)) || outcome.StoredRows != -1 {
		t.Fatalf("outcome must name the codec reason for the stored payload: %+v", outcome)
	}
	decoded := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(ctx, irstatus.NewReader(c, decoder), client.ObjectKeyFromObject(live), decoded); err != nil {
		t.Fatalf("the repaired object must decode: %v", err)
	}
	if !equality.Semantic.DeepEqual(decoded.Status.InstanceStatuses, rows) || len(decoded.Status.Conditions) != 1 {
		t.Fatalf("repaired object differs from the replacement or lost unrelated status: %+v", decoded.Status)
	}
}

// A status repair reports whether its requested write succeeded.

func TestRepairInstanceStatusCancelsInFlightWrite(t *testing.T) {
	request, _ := repairWriteRequest(t)
	requestContext, cancel := context.WithCancel(t.Context())
	defer cancel()
	attempts := 0
	statusClient := interceptor.NewClient(nil, interceptor.Funcs{
		SubResourceUpdate: func(writeContext context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
			attempts++
			cancel()
			return writeContext.Err()
		},
	})

	outcome, err := RepairInstanceStatus(requestContext, statusClient, irstatus.EncodingDenseV1, 2, request, true)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, outcome)
	require.Equal(t, 1, attempts)
}

// TestRepairInstanceStatusRefusals checks which error the operator sees first when several inputs are invalid.
func TestRepairInstanceStatusRefusals(t *testing.T) {
	live := fixtureIRWithRows("example", uniformFixtureRows(1))
	columns := columnarTwin(t, live).Status
	mixed := &v1beta1.InferenceReplicaStatus{InstanceStatuses: uniformFixtureRows(1), InstanceStatusColumns: columns.InstanceStatusColumns}
	withCounts := &v1beta1.InferenceReplicaStatus{InstanceStatuses: uniformFixtureRows(1), Replicas: 1}
	cases := []struct {
		name        string
		live        *v1beta1.InferenceReplica
		version     string
		replacement *v1beta1.InferenceReplicaStatus
		want        string
	}{
		{"live object before version", nil, "", nil, "the live object is required"},
		{"version before rows", live, "", nil, "a live resourceVersion precondition is required"},
		{"missing replacement", live, "7", nil, "a replacement is required"},
		{"rows with columns", live, "7", mixed, "the replacement is not a valid per-Instance representation: instance status representation is invalid"},
		{"valid columns", live, "7", &columns, "the replacement is stored as ColumnarV2; the repair accepts a DenseV1 row set only"},
		{"empty rows", live, "7", replacementOf(nil), "the replacement carries no rows; the repair never clears the per-Instance representation"},
		{"above the bound", live, "7", replacementOf(uniformFixtureRows(2)), "the replacement carries 2 rows, above the configured maxDecodedInstances 1"},
		{"rows with replica count", live, "7", withCounts, "the replacement must carry only instanceStatuses; every other status field is preserved from the live object"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			outcome, err := RepairInstanceStatus(t.Context(), nil, "", 1, InstanceStatusRepair{Live: testCase.live, ResourceVersion: testCase.version, Replacement: testCase.replacement}, true)
			require.Nil(t, outcome)
			require.EqualError(t, err, "InferenceReplica status repair refused: "+testCase.want)
			require.ErrorIs(t, err, ErrInstanceStatusRepairRefused)
		})
	}
}

// TestRepairInstanceStatusRequiresTargetBeforeClient checks both refusals after the rows pass validation.
func TestRepairInstanceStatusRequiresTargetBeforeClient(t *testing.T) {
	request, _ := repairWriteRequest(t)
	cases := []struct {
		name   string
		target irstatus.Encoding
		cause  error
		want   string
	}{
		{"missing target", "", ErrInstanceStatusTargetUnset, `default/example (target ""): InferenceReplica status write refused: no per-Instance status write target is configured`},
		{"missing client", irstatus.EncodingDenseV1, ErrInstanceStatusRepairRefused, "InferenceReplica status repair refused: a client is required to apply"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			outcome, err := RepairInstanceStatus(t.Context(), nil, testCase.target, 0, request, true)
			require.Nil(t, outcome)
			require.EqualError(t, err, testCase.want)
			require.ErrorIs(t, err, testCase.cause)
		})
	}
}

// repairWriteRequest uses different versions for the supplied precondition and the live copy.
// The live object has three stored rows and the request supplies two replacements.
func repairWriteRequest(t *testing.T) (InstanceStatusRepair, *v1beta1.InferenceReplica) {
	t.Helper()
	live := columnarTwin(t, fixtureIRWithRows("example", uniformFixtureRows(3)))
	live.ResourceVersion = "11"
	request := InstanceStatusRepair{Live: live, ResourceVersion: "7", Replacement: replacementOf(uniformFixtureRows(2))}
	written := live.DeepCopy()
	written.ResourceVersion = request.ResourceVersion
	written.Status.InstanceStatusEncoding = nil
	written.Status.InstanceStatusColumns = nil
	written.Status.InstanceStatuses = uniformFixtureRows(2)
	request.Replacement.InstanceStatuses[0].ReadyPodCount = 1
	return request, written
}

func TestRepairInstanceStatusCountsStoredRowsAtLimit(t *testing.T) {
	request, _ := repairWriteRequest(t)
	outcome, err := RepairInstanceStatus(t.Context(), nil, irstatus.EncodingDenseV1, 3, request, false)
	require.NoError(t, err)
	require.Equal(t, string(irstatus.EncodingColumnarV2), outcome.StoredEncoding)
	require.Equal(t, 3, outcome.StoredRows)
	require.Equal(t, 2, outcome.ReplacementRows)
}

// TestRepairInstanceStatusWriteOutcome checks the full report and the single attempt allowed on apply.
func TestRepairInstanceStatusWriteOutcome(t *testing.T) {
	request, written := repairWriteRequest(t)
	storedBytes, err := json.Marshal(&request.Live.Status)
	require.NoError(t, err)
	selectedBytes, err := json.Marshal(&written.Status)
	require.NoError(t, err)
	preview := InstanceStatusRepairOutcome{
		StoredEncoding: "undecodable (cardinality_limit)", StoredRows: -1, StoredBytes: len(storedBytes),
		ReplacementRows: 2, SelectedEncoding: irstatus.EncodingDenseV1, SelectedBytes: len(selectedBytes), ResourceVersion: "7",
	}
	applied := preview
	applied.Applied, applied.ResourceVersion = true, "12"
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "inferencereplicas"}, "example", errors.New("version changed"))
	failed := errors.New("status update failed")
	cases := []repairWriteCase{
		{name: "dry run never calls the client", want: &preview},
		{name: "successful write reports the returned version", writes: 1, want: &applied},
		{name: "conflict refuses the repair after one write", writes: 1, writeError: conflict, refused: true,
			wantError: `InferenceReplica status repair refused: default/example changed since resourceVersion 7 was read; repeat the repair from a fresh live read: Operation cannot be fulfilled on inferencereplicas "example": version changed`},
		{name: "other write error passes through", writes: 1, writeError: failed, wantError: failed.Error()},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) { testCase.checkWriteOutcome(t, request, written) })
	}
}

type repairWriteCase struct {
	name       string
	writes     int
	writeError error
	want       *InstanceStatusRepairOutcome
	wantError  string
	refused    bool
}

// clientForWrite checks the submitted object. A preview fails on any call to its client.
func (testCase repairWriteCase) clientForWrite(t *testing.T, written *v1beta1.InferenceReplica, attempts *int) client.Client {
	t.Helper()
	if testCase.writes == 0 {
		return interceptor.NewClient(nil, interceptor.Funcs{SubResource: func(_ client.WithWatch, name string) client.SubResourceClient {
			t.Fatalf("preview requested subresource %q", name)
			return nil
		}})
	}
	return interceptor.NewClient(nil, interceptor.Funcs{
		SubResourceUpdate: func(_ context.Context, _ client.Client, subresource string, object client.Object, _ ...client.SubResourceUpdateOption) error {
			*attempts++
			require.Equal(t, "status", subresource)
			require.Equal(t, written, object)
			object.SetResourceVersion("12")
			return testCase.writeError
		},
	})
}

// checkWriteOutcome compares both caller-owned inputs, every report field and the error returned to the operator.
func (testCase repairWriteCase) checkWriteOutcome(t *testing.T, request InstanceStatusRepair, written *v1beta1.InferenceReplica) {
	t.Helper()
	beforeLive, beforeRows := request.Live.DeepCopy(), request.Replacement.DeepCopy()
	attempts := 0
	statusClient := testCase.clientForWrite(t, written, &attempts)
	outcome, err := RepairInstanceStatus(t.Context(), statusClient, irstatus.EncodingDenseV1, 2, request, testCase.writes != 0)
	require.Equal(t, testCase.want, outcome)
	require.Equal(t, testCase.writes, attempts)
	require.Equal(t, beforeLive, request.Live)
	require.Equal(t, beforeRows, request.Replacement)
	if testCase.writeError == nil {
		require.NoError(t, err)
		return
	}
	require.EqualError(t, err, testCase.wantError)
	require.ErrorIs(t, err, testCase.writeError)
	if testCase.refused {
		require.ErrorIs(t, err, ErrInstanceStatusRepairRefused)
	} else {
		require.Same(t, testCase.writeError, err)
	}
}
