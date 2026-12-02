package irprojector

import (
	"context"
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// projectedService is a service that projects its own replicas: its role
// readers resolve to the projected replica names in its namespace.
func projectedService(namespace, name string) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}

func TestComponentIRStatusFor_ReturnsAuthoritativeStatus(t *testing.T) {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: InferenceReplicaName("svc", v1beta1.EngineComponent)},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas: 3, ReadyReplicas: 2,
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}},
		},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(ir))

	got, err := ComponentIRStatusFor(context.Background(), c, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if got == nil || got.Replicas != 3 || len(got.InstanceStatuses) != 1 {
		t.Fatalf("want authoritative IR status (3 replicas, 1 instance); got %+v", got)
	}
}

func TestComponentIRStatusFor_MissingIRReturnsNil(t *testing.T) {
	c := fakeclient.New(t)
	got, err := ComponentIRStatusFor(context.Background(), c, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil {
		t.Fatalf("missing IR must not error; got %v", err)
	}
	if got != nil {
		t.Fatalf("missing IR must return nil status; got %+v", got)
	}
}

func TestComponentIRStatusFor_NilReaderReturnsNil(t *testing.T) {
	// A nil reader must degrade to "no authoritative status" (nil, nil)
	// rather than panicking a reconcile.
	got, err := ComponentIRStatusFor(context.Background(), nil, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil || got != nil {
		t.Fatalf("nil reader must return (nil, nil); got (%+v, %v)", got, err)
	}
}

// erroringReader fails every Get with a non-NotFound error.
func erroringReader(t *testing.T) client.Reader {
	return fakeclient.New(t, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("simulated apiserver failure")))
}

func TestComponentIRStatusFor_ReadErrorPropagatesWrapped(t *testing.T) {
	// Only NotFound maps to (nil, nil). Any other read failure must
	// surface as a wrapped error so gate callers can fail closed instead
	// of mistaking a flaky read for "no observation yet".
	got, err := ComponentIRStatusFor(context.Background(), erroringReader(t), projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err == nil || got != nil {
		t.Fatalf("read error must propagate with nil status; got (%+v, %v)", got, err)
	}
	if !strings.Contains(err.Error(), "get InferenceReplica ns/") || !strings.Contains(err.Error(), "simulated apiserver failure") {
		t.Errorf("error should wrap the IR key and cause: %v", err)
	}
}

func TestComponentIRPartitionFor_ReadsProjectedSpec(t *testing.T) {
	// The partition comes from the projected IR spec — the merged
	// ISVC↔runtime lifecycle — so a value the operator only set on the
	// ServingRuntime is still visible here.
	partition := int32(2)
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: InferenceReplicaName("svc", v1beta1.EngineComponent)},
		Spec: v1beta1.InferenceReplicaSpec{
			Lifecycle: &v1beta1.LifecycleSpec{
				UpdateStrategy: &v1beta1.UpdateStrategy{
					RollingUpdate: &v1beta1.RollingUpdate{Partition: &partition},
				},
			},
		},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(ir))

	got, err := ComponentIRPartitionFor(context.Background(), c, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if got != 2 {
		t.Fatalf("partition: got %d want 2", got)
	}
}

func TestComponentIRPartitionFor_UnsetLifecycleIsZero(t *testing.T) {
	// Every level of the lifecycle chain may be nil; all resolve to the
	// API-defined partition 0 ("update every Instance").
	for name, lc := range map[string]*v1beta1.LifecycleSpec{
		"nil lifecycle":      nil,
		"nil updateStrategy": {},
		"nil rollingUpdate":  {UpdateStrategy: &v1beta1.UpdateStrategy{}},
		"nil partition":      {UpdateStrategy: &v1beta1.UpdateStrategy{RollingUpdate: &v1beta1.RollingUpdate{}}},
	} {
		ir := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: InferenceReplicaName("svc", v1beta1.EngineComponent)},
			Spec:       v1beta1.InferenceReplicaSpec{Lifecycle: lc},
		}
		c := fakeclient.New(t, fakeclient.WithObjects(ir))
		got, err := ComponentIRPartitionFor(context.Background(), c, projectedService("ns", "svc"), v1beta1.EngineComponent)
		if err != nil || got != 0 {
			t.Errorf("%s: got (%d, %v) want (0, nil)", name, got, err)
		}
	}
}

func TestComponentIRPartitionFor_MissingIRIsZero(t *testing.T) {
	c := fakeclient.New(t)
	got, err := ComponentIRPartitionFor(context.Background(), c, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil || got != 0 {
		t.Fatalf("missing IR must return (0, nil); got (%d, %v)", got, err)
	}
}

func TestComponentIRPartitionFor_NilReaderIsZero(t *testing.T) {
	got, err := ComponentIRPartitionFor(context.Background(), nil, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil || got != 0 {
		t.Fatalf("nil reader must return (0, nil); got (%d, %v)", got, err)
	}
}

func TestComponentIRPartitionFor_ReadErrorPropagatesWrapped(t *testing.T) {
	// A transient read failure must not read as "no partition" — the
	// coordination callers fail closed on it.
	got, err := ComponentIRPartitionFor(context.Background(), erroringReader(t), projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err == nil {
		t.Fatalf("read error must propagate; got (%d, nil)", got)
	}
	if !strings.Contains(err.Error(), "get InferenceReplica ns/") || !strings.Contains(err.Error(), "simulated apiserver failure") {
		t.Errorf("error should wrap the IR key and cause: %v", err)
	}
}

// TestEffectivePartition_PacingWinsOverLifecycle pins the source order every
// partition reader shares with the engine: the projected pacing partition
// wins when set — including an explicit 0, which releases every Instance
// over a user partition — and only a nil pacing partition defers to the
// user's lifecycle rollingUpdate partition.
func TestEffectivePartition_PacingWinsOverLifecycle(t *testing.T) {
	p := func(v int32) *int32 { return &v }
	lifecycle := &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		RollingUpdate: &v1beta1.RollingUpdate{Partition: p(1)}}}
	cases := map[string]struct {
		lifecycle *v1beta1.LifecycleSpec
		pacing    *v1beta1.InferenceReplicaPacing
		want      *int32
	}{
		"neither":                         {nil, nil, nil},
		"lifecycle only":                  {lifecycle, nil, p(1)},
		"pacing only":                     {nil, &v1beta1.InferenceReplicaPacing{Partition: p(2)}, p(2)},
		"pacing wins":                     {lifecycle, &v1beta1.InferenceReplicaPacing{Partition: p(2)}, p(2)},
		"pacing 0 releases over user":     {lifecycle, &v1beta1.InferenceReplicaPacing{Partition: p(0)}, p(0)},
		"pacing without partition defers": {lifecycle, &v1beta1.InferenceReplicaPacing{}, p(1)},
	}
	for name, tc := range cases {
		got := EffectivePartition(tc.lifecycle, tc.pacing)
		switch {
		case got == nil && tc.want == nil:
		case got == nil || tc.want == nil || *got != *tc.want:
			t.Errorf("%s: EffectivePartition = %v, want %v", name, got, tc.want)
		}
	}
}

// TestComponentIRPartitionFor_ReadsPacingFirst pins that the coordination-side
// reader sees the same number the engine holds at: a projected canary
// partition on spec.pacing is reported even when the user's lifecycle
// carries a different partition.
func TestComponentIRPartitionFor_ReadsPacingFirst(t *testing.T) {
	user, canary := int32(1), int32(3)
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: InferenceReplicaName("svc", v1beta1.EngineComponent)},
		Spec: v1beta1.InferenceReplicaSpec{
			Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				RollingUpdate: &v1beta1.RollingUpdate{Partition: &user}}},
			Pacing: &v1beta1.InferenceReplicaPacing{Partition: &canary},
		},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(ir))
	got, err := ComponentIRPartitionFor(context.Background(), c, projectedService("ns", "svc"), v1beta1.EngineComponent)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if got != 3 {
		t.Fatalf("partition: got %d want 3 (the projected pacing partition)", got)
	}
}

// TestReadersFor_ResolveThroughRoleReplica pins that every role reader keys
// its read on the role's replica: a referenced role reads the replica the
// spec names, a projected role reads the projected name, a missing replica
// of either form is (nil, nil), a nil service reads nothing, and a read
// error names the key it failed on.
func TestReadersFor_ResolveThroughRoleReplica(t *testing.T) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "svc"},
		Spec: v1beta1.InferenceServiceSpec{
			ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}},
		},
	}
	partition := int32(2)
	referenced := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "pool-d"},
		Spec:       v1beta1.InferenceReplicaSpec{Pacing: &v1beta1.InferenceReplicaPacing{Partition: &partition}},
		Status:     v1beta1.InferenceReplicaStatus{Replicas: 5},
	}
	projected := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "svc-router"},
		Status:     v1beta1.InferenceReplicaStatus{Replicas: 3},
	}
	ctx := context.Background()
	c := fakeclient.New(t, fakeclient.WithObjects(referenced, projected))
	reads := irstatus.NewReader(c, irstatus.NewDecoder(4))

	decoder, err := ComponentIRFor(ctx, reads, isvc, v1beta1.DecoderComponent)
	if err != nil || decoder == nil || decoder.Name != "pool-d" {
		t.Fatalf("referenced decoder: got (%v, %v), want pool-d", decoder, err)
	}
	router, err := ComponentIRFor(ctx, reads, isvc, v1beta1.RouterComponent)
	if err != nil || router == nil || router.Name != "svc-router" {
		t.Fatalf("projected router: got (%v, %v), want svc-router", router, err)
	}
	if st, err := ComponentIRStatusFor(ctx, reads, isvc, v1beta1.DecoderComponent); err != nil || st == nil || st.Replicas != 5 {
		t.Fatalf("referenced decoder status: got (%+v, %v), want 5 replicas", st, err)
	}
	if ir, _, err := DecodedComponentIRFor(ctx, reads, isvc, v1beta1.DecoderComponent); err != nil || ir == nil || ir.Name != "pool-d" {
		t.Fatalf("decoded referenced decoder: got (%v, %v), want pool-d", ir, err)
	}
	if ir, _, err := DecodedComponentIRFor(ctx, reads, isvc, v1beta1.RouterComponent); err != nil || ir == nil || ir.Status.Replicas != 3 {
		t.Fatalf("decoded projected router: got (%+v, %v), want 3 replicas", ir, err)
	}
	if p, err := ComponentIRPartitionFor(ctx, reads, isvc, v1beta1.DecoderComponent); err != nil || p != 2 {
		t.Fatalf("referenced decoder partition: got (%d, %v), want 2", p, err)
	}
	if p, err := ComponentIRPartitionFor(ctx, reads, isvc, v1beta1.RouterComponent); err != nil || p != 0 {
		t.Fatalf("projected router partition: got (%d, %v), want 0", p, err)
	}

	// The referenced engine does not exist: a missing replica is not an error.
	if ir, err := ComponentIRFor(ctx, reads, isvc, v1beta1.EngineComponent); err != nil || ir != nil {
		t.Fatalf("missing referenced engine: got (%v, %v), want (nil, nil)", ir, err)
	}
	if ir, enc, err := DecodedComponentIRFor(ctx, reads, isvc, v1beta1.EngineComponent); err != nil || ir != nil || enc != "" {
		t.Fatalf("missing referenced engine (decoded): got (%v, %q, %v), want (nil, \"\", nil)", ir, enc, err)
	}
	if p, err := ComponentIRPartitionFor(ctx, reads, isvc, v1beta1.EngineComponent); err != nil || p != 0 {
		t.Fatalf("missing referenced engine partition: got (%d, %v), want (0, nil)", p, err)
	}

	if ir, err := ComponentIRFor(ctx, reads, nil, v1beta1.EngineComponent); err != nil || ir != nil {
		t.Fatalf("nil service: got (%v, %v), want (nil, nil)", ir, err)
	}
	if ir, enc, err := DecodedComponentIRFor(ctx, reads, nil, v1beta1.EngineComponent); err != nil || ir != nil || enc != "" {
		t.Fatalf("nil service (decoded): got (%v, %q, %v), want (nil, \"\", nil)", ir, enc, err)
	}
	if _, err := ComponentIRStatusFor(ctx, erroringReader(t), isvc, v1beta1.DecoderComponent); err == nil || !strings.Contains(err.Error(), "get InferenceReplica team-a/pool-d") {
		t.Fatalf("read error must wrap the referenced replica's key; got %v", err)
	}
}

// The status reader accepts both replica status encodings.

func decodedTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add scheme: %v", err)
	}
	return scheme
}

func decodedFixtureRows() []v1beta1.OMENativeInstanceStatus {
	return []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "svc-engine-aaaaaaaa", PodCount: 1, ServingPodCount: 1, Admitted: true},
		{Index: 2, Incarnation: 1, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: "svc-engine-aaaaaaaa", TargetRevision: "svc-engine-bbbbbbbb", PodCount: 1},
	}
}

func denseIR(rows []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: InferenceReplicaName("svc", v1beta1.EngineComponent)},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas:         2,
			UpdateRevision:   "svc-engine-bbbbbbbb",
			InstanceStatuses: rows,
		},
	}
}

func columnarIR(t *testing.T, rows []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	t.Helper()
	ir := denseIR(nil)
	columns, err := irstatus.EncodeColumns(rows, uint64(len(rows)))
	if err != nil {
		t.Fatalf("encode columns: %v", err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	ir.Status.InstanceStatusEncoding = &encoding
	ir.Status.InstanceStatusColumns = columns
	return ir
}

func TestDecodedComponentIRAgreesAcrossEncodings(t *testing.T) {
	ctx := context.Background()
	rows := decodedFixtureRows()
	dense := fake.NewClientBuilder().WithScheme(decodedTestScheme(t)).WithObjects(denseIR(rows)).Build()
	columnar := fake.NewClientBuilder().WithScheme(decodedTestScheme(t)).WithObjects(columnarIR(t, rows)).Build()
	decoder := irstatus.NewDecoder(uint64(len(rows)))

	denseIR, denseEncoding, err := DecodedComponentIRFor(ctx, irstatus.NewReader(dense, decoder), projectedService("prod", "svc"), v1beta1.EngineComponent)
	if err != nil || denseIR == nil || denseEncoding != irstatus.EncodingDenseV1 {
		t.Fatalf("dense read: ir=%v encoding=%q err=%v", denseIR != nil, denseEncoding, err)
	}
	columnarIR, columnarEncoding, err := DecodedComponentIRFor(ctx, irstatus.NewReader(columnar, decoder), projectedService("prod", "svc"), v1beta1.EngineComponent)
	if err != nil || columnarIR == nil || columnarEncoding != irstatus.EncodingColumnarV2 {
		t.Fatalf("columnar read: ir=%v encoding=%q err=%v", columnarIR != nil, columnarEncoding, err)
	}
	if !equality.Semantic.DeepEqual(columnarIR.Status, denseIR.Status) {
		t.Fatalf("decoded status differs by stored encoding:\n dense:    %+v\n columnar: %+v", denseIR.Status, columnarIR.Status)
	}
	if columnarIR.Status.InstanceStatusColumns != nil || columnarIR.Status.InstanceStatusEncoding != nil {
		t.Fatal("decoded object must carry the dense logical shape only")
	}

	ir, _, err := DecodedComponentIRFor(ctx, irstatus.NewReader(columnar, decoder), projectedService("prod", "svc"), v1beta1.EngineComponent)
	if err != nil || ir == nil || !equality.Semantic.DeepEqual(ir.Status.InstanceStatuses, rows) {
		t.Fatalf("DecodedComponentIRFor rows = %+v (err %v), want %+v", ir, err, rows)
	}
}

func TestDecodedComponentIRAbsentAndNilReader(t *testing.T) {
	ctx := context.Background()
	if ir, encoding, err := DecodedComponentIRFor(ctx, nil, projectedService("prod", "svc"), v1beta1.EngineComponent); ir != nil || encoding != "" || err != nil {
		t.Fatalf("nil reader must degrade to no observation, got ir=%v encoding=%q err=%v", ir, encoding, err)
	}
	empty := fake.NewClientBuilder().WithScheme(decodedTestScheme(t)).Build()
	if ir, _, err := DecodedComponentIRFor(ctx, irstatus.NewReader(empty, irstatus.NewDecoder(4)), projectedService("prod", "svc"), v1beta1.EngineComponent); ir != nil || err != nil {
		t.Fatalf("missing IR must be (nil, nil), got ir=%v err=%v", ir, err)
	}
	if ir, _, err := DecodedComponentIRFor(ctx, empty, projectedService("prod", "svc"), v1beta1.EngineComponent); ir != nil || err != nil {
		t.Fatalf("missing IR must be (nil, nil) through the role reader too, got %v err=%v", ir, err)
	}
}

func TestDecodedComponentIRFailsClosed(t *testing.T) {
	ctx := context.Background()
	rows := decodedFixtureRows()

	malformed := columnarIR(t, rows)
	malformed.Status.InstanceStatusColumns.Phases = nil
	c := fake.NewClientBuilder().WithScheme(decodedTestScheme(t)).WithObjects(malformed).Build()
	if ir, _, err := DecodedComponentIRFor(ctx, irstatus.NewReader(c, irstatus.NewDecoder(4)), projectedService("prod", "svc"), v1beta1.EngineComponent); err == nil || ir != nil {
		t.Fatalf("malformed payload must be an error with no object, got ir=%v err=%v", ir, err)
	} else if reason, ok := irstatus.ErrorReasonOf(err); !ok || reason != irstatus.ErrorReasonCoverage {
		t.Fatalf("malformed payload error reason = %q (%v), want %s", reason, err, irstatus.ErrorReasonCoverage)
	}

	c = fake.NewClientBuilder().WithScheme(decodedTestScheme(t)).WithObjects(columnarIR(t, rows)).Build()
	if _, _, err := DecodedComponentIRFor(ctx, c, projectedService("prod", "svc"), v1beta1.EngineComponent); err == nil {
		t.Fatal("a reader without a configured bound must fail closed on ColumnarV2")
	} else if reason, _ := irstatus.ErrorReasonOf(err); reason != irstatus.ErrorReasonCardinalityLimit {
		t.Fatalf("unbounded read error reason = %q, want %s", reason, irstatus.ErrorReasonCardinalityLimit)
	}

	// The raw accessor never decodes: it returns the stored representation
	// for callers that inspect no rows.
	raw, err := ComponentIRFor(ctx, c, projectedService("prod", "svc"), v1beta1.EngineComponent)
	if err != nil || raw == nil || raw.Status.InstanceStatusColumns == nil || len(raw.Status.InstanceStatuses) != 0 {
		t.Fatalf("raw accessor must leave the ColumnarV2 representation untouched: %+v err=%v", raw, err)
	}
}
