package inferencereplica

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
)

var conversionLabels = map[string]string{"from": obsmetrics.IRStatusEncodingColumnarV2, "to": obsmetrics.IRStatusEncodingDenseV1}

func conversionEvents(recorder *capturingRecorder) []capturedEvent {
	var events []capturedEvent
	for _, event := range recorder.events {
		if event.reason == EventReasonInstanceStatusConverted {
			events = append(events, event)
		}
	}
	return events
}

// TestReconcileConvertsStoredColumnarV2ToDenseV1 pins the transition gate: an
// object stored as ColumnarV2 is rewritten as DenseV1 with identical logical
// rows and no Pod effect on that pass, and the converted object then
// reconciles exactly like its dense twin.
func TestReconcileConvertsStoredColumnarV2ToDenseV1(t *testing.T) {
	ctx := context.Background()
	dense := decodeFixtureIR()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}

	rDense, cDense := newReconciler(t, dense.DeepCopy())
	rDense.InstanceStatusDecoder = irstatus.NewDecoder(8)
	denseResult, err := rDense.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("dense reconcile: %v", err)
	}
	densePods := listPods(t, cDense, dense.Namespace)

	r, c := newReconciler(t, columnarTwin(t, dense))
	r.InstanceStatusDecoder = irstatus.NewDecoder(8)
	recorder := &capturingRecorder{}
	r.Recorder = recorder
	conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels)

	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("conversion reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("conversion pass must requeue immediately, got %+v", result)
	}
	if pods := listPods(t, c, dense.Namespace); len(pods) != 0 {
		t.Fatalf("conversion pass must have no Pod effect, got %d Pods", len(pods))
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, stored); err != nil {
		t.Fatalf("get stored IR: %v", err)
	}
	if stored.Status.InstanceStatusEncoding != nil || stored.Status.InstanceStatusColumns != nil {
		t.Fatalf("converted object still carries the ColumnarV2 representation: %+v", stored.Status)
	}
	if !equality.Semantic.DeepEqual(stored.Status.InstanceStatuses, dense.Status.InstanceStatuses) {
		t.Fatalf("converted rows differ from the logical rows:\n got:  %+v\n want: %+v", stored.Status.InstanceStatuses, dense.Status.InstanceStatuses)
	}
	if stored.Status.Replicas != dense.Status.Replicas || stored.Status.CurrentRevision != dense.Status.CurrentRevision || stored.Status.UpdateRevision != dense.Status.UpdateRevision {
		t.Fatalf("conversion changed status outside the per-Instance representation: %+v", stored.Status)
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels) - conversionsBefore; got != 1 {
		t.Fatalf("conversions delta = %v, want 1", got)
	}
	events := conversionEvents(recorder)
	if len(events) != 1 || events[0].kind != corev1.EventTypeNormal {
		t.Fatalf("conversion must emit exactly one Normal %s event, got %+v", EventReasonInstanceStatusConverted, recorder.events)
	}
	if _, onIR := events[0].object.(*v1beta1.InferenceReplica); !onIR {
		t.Fatalf("conversion event must be recorded on the InferenceReplica, got %T", events[0].object)
	}

	// The converged object takes the fast path and reconciles like its
	// dense twin: same result, same Pod effect, no further conversion.
	nextResult, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("post-conversion reconcile: %v", err)
	}
	if nextResult != denseResult {
		t.Fatalf("post-conversion result %+v differs from the dense twin %+v", nextResult, denseResult)
	}
	if got, want := len(listPods(t, c, dense.Namespace)), len(densePods); got != want {
		t.Fatalf("post-conversion Pod effect = %d Pods, dense twin = %d", got, want)
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels) - conversionsBefore; got != 1 {
		t.Fatalf("a converged object must not convert again, conversions delta = %v", got)
	}
	if len(conversionEvents(recorder)) != 1 {
		t.Fatalf("a converged object must not emit another conversion event: %+v", recorder.events)
	}
}

// TestReconcileDenseV1PerformsNoConversionWrite pins the fast path: a
// DenseV1 object under the DenseV1 target is never rewritten for its
// representation.
func TestReconcileDenseV1PerformsNoConversionWrite(t *testing.T) {
	ctx := context.Background()
	dense := decodeFixtureIR()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}
	r, _ := newReconciler(t, dense)
	r.InstanceStatusDecoder = irstatus.NewDecoder(8)
	recorder := &capturingRecorder{}
	r.Recorder = recorder
	conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels)

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels) - conversionsBefore; got != 0 {
		t.Fatalf("DenseV1 object recorded %v conversions", got)
	}
	if events := conversionEvents(recorder); len(events) != 0 {
		t.Fatalf("DenseV1 object emitted conversion events: %+v", events)
	}
}

// TestConversionRetriesFromFreshReadOnConflict pins the conversion under a
// 409: the retry re-reads the live object through the decoded boundary and
// rebuilds the DenseV1 candidate from it, so a change that landed between
// the attempts survives the conversion.
func TestConversionRetriesFromFreshReadOnConflict(t *testing.T) {
	ctx := context.Background()
	dense := decodeFixtureIR()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}

	var writes int
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			if writes == 1 {
				stored := &v1beta1.InferenceReplica{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
					return err
				}
				stored.Status.Replicas = 9
				if err := c.SubResource(sub).Update(ctx, stored); err != nil {
					return err
				}
				return apierrors.NewConflict(schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"}, obj.GetName(), errors.New("the object has been modified"))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(columnarTwin(t, dense)).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build()
	live := &countingReader{Reader: c}
	r, _ := newReconciler(t)
	r.Client = c
	r.APIReader = live
	r.InstanceStatusDecoder = irstatus.NewDecoder(8)

	before := map[string]float64{}
	for _, result := range []string{obsmetrics.IRStatusWriteAttempt, obsmetrics.IRStatusWriteConflict, obsmetrics.IRStatusWriteCommitted} {
		before[result] = irStatusMetric(t, "ome_omenative_ir_status_writes_total", writeResultLabels(result))
	}
	conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels)

	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("conversion reconcile: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("conversion pass must requeue, got %+v", result)
	}
	if writes != 2 || live.gets != 2 {
		t.Fatalf("writes = %d, live reads = %d; want one conflict, one fresh live read, one commit", writes, live.gets)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, req.NamespacedName, stored); err != nil {
		t.Fatalf("get stored IR: %v", err)
	}
	if stored.Status.InstanceStatusEncoding != nil || stored.Status.InstanceStatusColumns != nil || stored.Status.Replicas != 9 {
		t.Fatalf("retry must convert the fresh object and keep the concurrent change: %+v", stored.Status)
	}
	if !equality.Semantic.DeepEqual(stored.Status.InstanceStatuses, dense.Status.InstanceStatuses) {
		t.Fatalf("converted rows differ from the logical rows:\n got:  %+v\n want: %+v", stored.Status.InstanceStatuses, dense.Status.InstanceStatuses)
	}
	for result, want := range map[string]float64{obsmetrics.IRStatusWriteAttempt: 2, obsmetrics.IRStatusWriteConflict: 1, obsmetrics.IRStatusWriteCommitted: 1} {
		if got := irStatusMetric(t, "ome_omenative_ir_status_writes_total", writeResultLabels(result)) - before[result]; got != want {
			t.Fatalf("%s delta = %v, want %v", result, got, want)
		}
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels) - conversionsBefore; got != 1 {
		t.Fatalf("conversions delta = %v, want 1", got)
	}
}

// TestConversionSkipsObjectsDeletedOrConvergedBeforeTheLiveRead covers the
// gate's no-write outcomes: the object vanished, or another writer already
// converted it, between the entry read and the live read.
func TestConversionSkipsObjectsDeletedOrConvergedBeforeTheLiveRead(t *testing.T) {
	ctx := context.Background()
	dense := decodeFixtureIR()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}

	t.Run("deleted", func(t *testing.T) {
		cached := fake.NewClientBuilder().WithScheme(testScheme(t)).
			WithObjects(columnarTwin(t, dense)).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
		liveEmpty := fake.NewClientBuilder().WithScheme(testScheme(t)).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
		r, _ := newReconciler(t)
		r.Client, r.APIReader = cached, liveEmpty
		r.InstanceStatusDecoder = irstatus.NewDecoder(8)
		result, err := r.Reconcile(ctx, req)
		if err != nil || result != (ctrl.Result{}) {
			t.Fatalf("a deleted object must end the pass quietly, got %+v / %v", result, err)
		}
	})

	t.Run("already converged", func(t *testing.T) {
		cached := fake.NewClientBuilder().WithScheme(testScheme(t)).
			WithObjects(columnarTwin(t, dense)).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
		liveDense := fake.NewClientBuilder().WithScheme(testScheme(t)).
			WithObjects(dense.DeepCopy()).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
		r, _ := newReconciler(t)
		r.Client, r.APIReader = cached, liveDense
		r.InstanceStatusDecoder = irstatus.NewDecoder(8)
		conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels)
		result, err := r.Reconcile(ctx, req)
		if err != nil || !result.Requeue {
			t.Fatalf("a converged live object must requeue without writing, got %+v / %v", result, err)
		}
		if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", conversionLabels) - conversionsBefore; got != 0 {
			t.Fatalf("no conversion may be counted for a converged object, delta = %v", got)
		}
	})
}

// TestConversionWriterRefusesConvergedSource pins the defensive invariants of
// the two writer entry points: a conversion of an object whose stored
// representation is already the selected one, and a DenseV1-target logical
// mutation of a ColumnarV2 source, are both refused before any request.
func TestConversionWriterRefusesConvergedSource(t *testing.T) {
	ctx := context.Background()
	dense := decodeFixtureIR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(dense).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()
	key := client.ObjectKeyFromObject(dense)
	before := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, key, before); err != nil {
		t.Fatalf("get IR: %v", err)
	}

	if err := convertInferenceReplicaStatus(ctx, testStatusWriter(c), before.DeepCopy(), irstatus.EncodingDenseV1); !errors.Is(err, ErrStatusConversionConverged) {
		t.Fatalf("DenseV1 target: conversion of a DenseV1 source must be refused, got %v", err)
	}
	// Two rows serialize smaller as a dense list, so the ColumnarV2 target
	// selects DenseV1 for this object and a DenseV1 source is converged.
	if err := convertInferenceReplicaStatus(ctx, columnarStatusWriter(c), before.DeepCopy(), irstatus.EncodingDenseV1); !errors.Is(err, ErrStatusConversionConverged) {
		t.Fatalf("ColumnarV2 target: conversion of a DenseV1 source that stays DenseV1 must be refused, got %v", err)
	}
	if err := updateInferenceReplicaStatus(ctx, testStatusWriter(c), before.DeepCopy(), irstatus.EncodingColumnarV2); !errors.Is(err, ErrColumnarV2StatusWrite) {
		t.Fatalf("logical mutation of a ColumnarV2 source must be refused, got %v", err)
	}
	after := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, key, after); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if after.ResourceVersion != before.ResourceVersion {
		t.Fatal("a refused write must not reach the API server")
	}
}

var denseToColumnarLabels = map[string]string{"from": obsmetrics.IRStatusEncodingDenseV1, "to": obsmetrics.IRStatusEncodingColumnarV2}

// TestReconcileConvertsStoredDenseV1ToColumnarV2 pins the forward direction
// of the transition gate: under a ColumnarV2 target an object stored as
// DenseV1 whose columns are strictly smaller is rewritten as ColumnarV2 with
// identical logical rows and no Pod effect on that pass, the conversion is
// counted once, and the converged object then reconciles exactly like its
// DenseV1-target twin.
func TestReconcileConvertsStoredDenseV1ToColumnarV2(t *testing.T) {
	ctx := context.Background()
	dense := fixtureIRWithRows("llama-engine", uniformFixtureRows(64))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}

	rDense, cDense := newReconciler(t, dense.DeepCopy())
	denseResult, err := rDense.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("dense-target reconcile: %v", err)
	}
	densePods := listPods(t, cDense, dense.Namespace)

	r, c := newColumnarReconciler(t, dense.DeepCopy())
	recorder := &capturingRecorder{}
	r.Recorder = recorder
	conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels)

	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("conversion reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("conversion pass must requeue immediately, got %+v", result)
	}
	if pods := listPods(t, c, dense.Namespace); len(pods) != 0 {
		t.Fatalf("conversion pass must have no Pod effect, got %d Pods", len(pods))
	}
	stored, encoding := storedEncoding(t, c, req.NamespacedName)
	if encoding != irstatus.EncodingColumnarV2 || len(stored.Status.InstanceStatuses) != 0 {
		t.Fatalf("converted object is not stored as ColumnarV2: %+v", stored.Status)
	}
	decoded := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(ctx, r.cachedReader(), req.NamespacedName, decoded); err != nil {
		t.Fatalf("decoded read: %v", err)
	}
	if !equality.Semantic.DeepEqual(decoded.Status.InstanceStatuses, dense.Status.InstanceStatuses) {
		t.Fatalf("converted rows differ from the logical rows")
	}
	if stored.Status.Replicas != dense.Status.Replicas || stored.Status.CurrentRevision != dense.Status.CurrentRevision || stored.Status.UpdateRevision != dense.Status.UpdateRevision {
		t.Fatalf("conversion changed status outside the per-Instance representation: %+v", stored.Status)
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels) - conversionsBefore; got != 1 {
		t.Fatalf("conversions delta = %v, want 1", got)
	}
	events := conversionEvents(recorder)
	if len(events) != 1 || events[0].kind != corev1.EventTypeNormal || !strings.Contains(events[0].message, "from DenseV1 to ColumnarV2") {
		t.Fatalf("conversion must emit exactly one Normal %s event naming both representations, got %+v", EventReasonInstanceStatusConverted, recorder.events)
	}

	nextResult, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("post-conversion reconcile: %v", err)
	}
	if nextResult != denseResult {
		t.Fatalf("post-conversion result %+v differs from the DenseV1-target twin %+v", nextResult, denseResult)
	}
	if got, want := len(listPods(t, c, dense.Namespace)), len(densePods); got != want {
		t.Fatalf("post-conversion Pod effect = %d Pods, DenseV1-target twin = %d", got, want)
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels) - conversionsBefore; got != 1 {
		t.Fatalf("a converged object must not convert again, conversions delta = %v", got)
	}
}

// TestReconcileKeepsDenseV1UnderColumnarV2TargetWhenColumnsAreNotSmaller pins
// the dense fallback at the gate: both candidates are built from the decoded
// object, DenseV1 is retained without any write or live read, no conversion
// is counted, and the pass proceeds exactly like the DenseV1-target twin.
func TestReconcileKeepsDenseV1UnderColumnarV2TargetWhenColumnsAreNotSmaller(t *testing.T) {
	ctx := context.Background()
	dense := decodeFixtureIR()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}
	if selection, err := irstatus.SelectCandidate(&dense.Status, testColumnarBound); err != nil || selection.Selected != irstatus.EncodingDenseV1 {
		t.Fatalf("fixture must select DenseV1 under strict-smaller selection: %+v %v", selection, err)
	}

	rDense, cDense := newReconciler(t, dense.DeepCopy())
	denseLive := &countingReader{Reader: cDense}
	rDense.APIReader = denseLive
	denseResult, err := rDense.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("dense-target reconcile: %v", err)
	}

	r, c := newColumnarReconciler(t, dense.DeepCopy())
	live := &countingReader{Reader: c}
	r.APIReader = live
	recorder := &capturingRecorder{}
	r.Recorder = recorder
	conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels)

	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("columnar-target reconcile: %v", err)
	}
	if result != denseResult {
		t.Fatalf("result %+v differs from the DenseV1-target twin %+v", result, denseResult)
	}
	if live.gets != denseLive.gets {
		t.Fatalf("dense fallback issued %d live reads, DenseV1-target twin issued %d; the gate must decide on the decoded object", live.gets, denseLive.gets)
	}
	if got, want := len(listPods(t, c, dense.Namespace)), len(listPods(t, cDense, dense.Namespace)); got != want {
		t.Fatalf("Pod effect = %d, DenseV1-target twin = %d", got, want)
	}
	if _, encoding := storedEncoding(t, c, req.NamespacedName); encoding != irstatus.EncodingDenseV1 {
		t.Fatalf("object must remain DenseV1, stored as %s", encoding)
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels) - conversionsBefore; got != 0 {
		t.Fatalf("dense fallback recorded %v conversions", got)
	}
	if events := conversionEvents(recorder); len(events) != 0 {
		t.Fatalf("dense fallback emitted conversion events: %+v", events)
	}
}

// TestDenseToColumnarConversionRetriesFromFreshReadOnConflict pins the
// forward conversion under a 409: the retry re-reads the live object through
// the decoded boundary and re-selects from it, so a change that landed
// between the attempts survives and the commit is counted once.
func TestDenseToColumnarConversionRetriesFromFreshReadOnConflict(t *testing.T) {
	ctx := context.Background()
	dense := fixtureIRWithRows("llama-engine", uniformFixtureRows(64))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(dense)}

	var writes int
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			if writes == 1 {
				stored := &v1beta1.InferenceReplica{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
					return err
				}
				stored.Status.ObservedGeneration = 9
				if err := c.SubResource(sub).Update(ctx, stored); err != nil {
					return err
				}
				return apierrors.NewConflict(schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"}, obj.GetName(), errors.New("the object has been modified"))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(dense.DeepCopy()).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build()
	live := &countingReader{Reader: c}
	r, _ := newColumnarReconciler(t)
	r.Client = c
	r.APIReader = live

	columnar := obsmetrics.IRStatusEncodingColumnarV2
	before := map[string]float64{}
	for _, result := range []string{obsmetrics.IRStatusWriteAttempt, obsmetrics.IRStatusWriteConflict, obsmetrics.IRStatusWriteCommitted} {
		before[result] = irStatusMetric(t, "ome_omenative_ir_status_writes_total", writeLabels(columnar, result))
	}
	conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels)

	result, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("conversion reconcile: %v", err)
	}
	if !result.Requeue {
		t.Fatalf("conversion pass must requeue, got %+v", result)
	}
	if writes != 2 || live.gets != 2 {
		t.Fatalf("writes = %d, live reads = %d; want one conflict, one fresh live read, one commit", writes, live.gets)
	}
	stored, encoding := storedEncoding(t, c, req.NamespacedName)
	if encoding != irstatus.EncodingColumnarV2 || stored.Status.ObservedGeneration != 9 {
		t.Fatalf("retry must convert the fresh object and keep the concurrent change: %+v", stored.Status)
	}
	decoded := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(ctx, r.cachedReader(), req.NamespacedName, decoded); err != nil {
		t.Fatalf("decoded read: %v", err)
	}
	if !equality.Semantic.DeepEqual(decoded.Status.InstanceStatuses, dense.Status.InstanceStatuses) {
		t.Fatalf("converted rows differ from the logical rows")
	}
	for result, want := range map[string]float64{obsmetrics.IRStatusWriteAttempt: 2, obsmetrics.IRStatusWriteConflict: 1, obsmetrics.IRStatusWriteCommitted: 1} {
		if got := irStatusMetric(t, "ome_omenative_ir_status_writes_total", writeLabels(columnar, result)) - before[result]; got != want {
			t.Fatalf("%s delta = %v, want %v", result, got, want)
		}
	}
	if got := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels) - conversionsBefore; got != 1 {
		t.Fatalf("conversions delta = %v, want 1", got)
	}
}

// TestUnchangedObjectIsNeverRewrittenAfterConvergence pins the no-loop
// contract under each target: repeated reconciles of an object whose logical
// state does not change perform no status write once it has converged, and
// the stored representation never alternates. The ColumnarV2 target may add
// exactly one leading conversion write relative to the DenseV1 target.
func TestUnchangedObjectIsNeverRewrittenAfterConvergence(t *testing.T) {
	const passes = 6
	ctx := context.Background()
	writesPerPass := map[irstatus.Encoding][]int{}
	for _, target := range []irstatus.Encoding{irstatus.EncodingDenseV1, irstatus.EncodingColumnarV2} {
		t.Run(string(target), func(t *testing.T) {
			ir := fixtureIRWithRows("llama-engine", uniformFixtureRows(64))
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
			var writes int
			funcs := interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					writes++
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			}
			c := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(ir).
				WithStatusSubresource(&v1beta1.InferenceReplica{}).
				WithInterceptorFuncs(funcs).
				Build()
			r, _ := newReconciler(t)
			r.Client, r.APIReader = c, c
			r.InstanceStatusTarget = target
			r.InstanceStatusDecoder = irstatus.NewDecoder(testColumnarBound)
			conversionsBefore := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels)

			var encodings []irstatus.Encoding
			for pass := 0; pass < passes; pass++ {
				writesBefore := writes
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatalf("pass %d: %v", pass+1, err)
				}
				writesPerPass[target] = append(writesPerPass[target], writes-writesBefore)
				_, encoding := storedEncoding(t, c, req.NamespacedName)
				encodings = append(encodings, encoding)
			}
			t.Logf("%s target: status writes per pass %v, stored %v", target, writesPerPass[target], encodings)

			for pass := passes - 3; pass < passes; pass++ {
				if writesPerPass[target][pass] != 0 {
					t.Fatalf("pass %d wrote status %d times after convergence: %v", pass+1, writesPerPass[target][pass], writesPerPass[target])
				}
			}
			for pass := 1; pass < passes; pass++ {
				if encodings[pass] != encodings[1] {
					t.Fatalf("stored representation alternated across passes: %v", encodings)
				}
			}
			conversions := irStatusMetric(t, "ome_omenative_ir_status_conversions_total", denseToColumnarLabels) - conversionsBefore
			switch target {
			case irstatus.EncodingDenseV1:
				if conversions != 0 || encodings[passes-1] != irstatus.EncodingDenseV1 {
					t.Fatalf("DenseV1 target converted %v times and stored %s", conversions, encodings[passes-1])
				}
			case irstatus.EncodingColumnarV2:
				if conversions != 1 {
					t.Fatalf("ColumnarV2 target must convert exactly once, converted %v times", conversions)
				}
			}
		})
	}
	dense, columnar := writesPerPass[irstatus.EncodingDenseV1], writesPerPass[irstatus.EncodingColumnarV2]
	if len(dense) != passes || len(columnar) != passes {
		t.Fatalf("both targets must complete every pass: dense %v, columnar %v", dense, columnar)
	}
	total := func(counts []int) int {
		sum := 0
		for _, count := range counts {
			sum += count
		}
		return sum
	}
	if total(columnar) != total(dense)+1 {
		t.Fatalf("ColumnarV2 target must add exactly the one conversion write: dense %v, columnar %v", dense, columnar)
	}
}

// Status conversion checks the current object before writing.

type conversionAttempt struct {
	stored     *v1beta1.InferenceReplica
	reply      *v1beta1.InferenceReplica
	readError  error
	writeError error
}

type conversionCalls struct {
	capturingRecorder
	actions []string
	logs    []string
	writes  []*v1beta1.InferenceReplica
}

// clients returns each attempt's live object and records the status submitted for that version.
func (calls *conversionCalls) clients(t *testing.T, key client.ObjectKey, attempts []conversionAttempt) (client.Reader, client.Client) {
	t.Helper()
	reads := 0
	live := interceptor.NewClient(nil, interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, got client.ObjectKey, object client.Object, _ ...client.GetOption) error {
			calls.actions = append(calls.actions, "read")
			require.Equal(t, key, got)
			require.Less(t, reads, len(attempts), "unexpected live read")
			attempt := attempts[reads]
			reads++
			if attempt.readError == nil {
				attempt.stored.DeepCopyInto(object.(*v1beta1.InferenceReplica))
			}
			return attempt.readError
		},
	})
	writes := interceptor.NewClient(nil, interceptor.Funcs{
		SubResourceUpdate: func(_ context.Context, _ client.Client, subresource string, object client.Object, _ ...client.SubResourceUpdateOption) error {
			calls.actions = append(calls.actions, "write")
			require.Equal(t, "status", subresource)
			replica := object.(*v1beta1.InferenceReplica)
			calls.writes = append(calls.writes, replica.DeepCopy())
			attempt := attempts[reads-1]
			if attempt.writeError == nil && attempt.reply != nil {
				attempt.reply.DeepCopyInto(replica)
			}
			return attempt.writeError
		},
	})
	return live, writes
}

// run starts with the caller's decoded object and records the reads, writes and announcements in one pass.
func (calls *conversionCalls) run(t *testing.T, entry *v1beta1.InferenceReplica, source, target irstatus.Encoding, record bool, attempts ...conversionAttempt) (ctrl.Result, error) {
	t.Helper()
	live, writes := calls.clients(t, client.ObjectKeyFromObject(entry), attempts)
	r := &Reconciler{Client: writes, APIReader: live, InstanceStatusTarget: target, InstanceStatusDecoder: irstatus.NewDecoder(testColumnarBound)}
	if record {
		r.Recorder = &calls.capturingRecorder
	}
	log := funcr.NewJSON(func(line string) {
		require.Empty(t, calls.events, "the conversion log precedes the event")
		calls.actions = append(calls.actions, "log")
		calls.logs = append(calls.logs, line)
	}, funcr.Options{})
	handled, result, err := r.reconcileStoredRepresentation(t.Context(), log, entry, source)
	require.True(t, handled)
	return result, err
}

// TestStoredConversionRechecksTheLiveObject covers the ways a fresh read can rule out a write.
func TestStoredConversionRechecksTheLiveObject(t *testing.T) {
	dense, columns := irstatus.EncodingDenseV1, irstatus.EncodingColumnarV2
	entry := fixtureIRWithRows("model", uniformFixtureRows(16))
	one := fixtureIRWithRows("model", uniformFixtureRows(1))
	replacement := columnarTwin(t, one)
	replacement.UID = "replacement"
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "inferencereplicas"}, entry.Name, errors.New("version changed"))
	for _, test := range []struct {
		name     string
		source   irstatus.Encoding
		target   irstatus.Encoding
		attempts []conversionAttempt
		actions  []string
	}{
		{"replacement keeps its columns", columns, dense, []conversionAttempt{{stored: replacement}}, []string{"read"}},
		{"target columns stay even when one row is smaller as a list", dense, columns, []conversionAttempt{{stored: columnarTwin(t, one)}}, []string{"read"}},
		{"empty list stays a list", dense, columns, []conversionAttempt{{stored: fixtureIRWithRows("model", nil)}}, []string{"read"}},
		{"replacement after a conflict ends the retry", columns, dense, []conversionAttempt{{stored: columnarTwin(t, entry), writeError: conflict}, {stored: replacement}}, []string{"read", "write", "read"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls conversionCalls
			result, err := calls.run(t, entry, test.source, test.target, true, test.attempts...)
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{Requeue: true}, result)
			require.Equal(t, test.actions, calls.actions)
			require.Empty(t, calls.events)
		})
	}
}

// TestStoredConversionReturnsReadAndWriteErrors checks what the caller and the operator see when a conversion stops.
func TestStoredConversionReturnsReadAndWriteErrors(t *testing.T) {
	entry := fixtureIRWithRows("model", uniformFixtureRows(2))
	stored := columnarTwin(t, entry)
	malformed := stored.DeepCopy()
	malformed.Status.InstanceStatusColumns = nil
	malformed.UID = "replacement"
	_, decodeError := irstatus.ObservedEncoding(&malformed.Status)
	require.Error(t, decodeError)
	resource := schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"}
	gone := apierrors.NewNotFound(resource, entry.Name)
	refused := errors.New("access denied")
	conflict := apierrors.NewConflict(resource, entry.Name, errors.New("version changed"))
	const rewrite = "InferenceReplica default/model: rewrite stored status as DenseV1: "
	const decode = "InferenceReplica default/model: decode per-Instance status: instance status representation is invalid"
	for _, test := range []struct {
		name     string
		attempts []conversionAttempt
		writes   int
		message  string
		cause    error
		warning  bool
	}{
		{"deleted before the read", []conversionAttempt{{readError: gone}}, 0, "", nil, false},
		{"deleted before the write", []conversionAttempt{{stored: stored, writeError: gone}}, 1, "", nil, false},
		{"deletion takes precedence over a decode error", []conversionAttempt{{readError: errors.Join(gone, decodeError)}}, 0, "", nil, false},
		{"read refused", []conversionAttempt{{readError: refused}}, 0, rewrite + refused.Error(), refused, false},
		{"read error naming convergence is still a failed read", []conversionAttempt{{readError: ErrStatusConversionConverged}}, 0, rewrite + ErrStatusConversionConverged.Error(), ErrStatusConversionConverged, false},
		{"write refused", []conversionAttempt{{stored: stored, writeError: refused}}, 1, rewrite + refused.Error(), refused, false},
		{"malformed columns on a replacement", []conversionAttempt{{stored: malformed}}, 0, decode, nil, true},
		{"write returns a decode error", []conversionAttempt{{stored: stored, writeError: decodeError}}, 1, decode, decodeError, true},
		{"every write conflicts", slices.Repeat([]conversionAttempt{{stored: stored, writeError: conflict}}, retry.DefaultRetry.Steps), retry.DefaultRetry.Steps, rewrite + conflict.Error(), conflict, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls conversionCalls
			result, err := calls.run(t, entry, irstatus.EncodingColumnarV2, irstatus.EncodingDenseV1, true, test.attempts...)
			require.Equal(t, ctrl.Result{}, result)
			if test.message == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, test.message)
			}
			if test.cause != nil {
				require.ErrorIs(t, err, test.cause)
			}
			require.Len(t, calls.actions, len(test.attempts)+test.writes)
			require.Len(t, calls.writes, test.writes)
			require.Empty(t, calls.logs)
			if test.warning {
				reason, ok := irstatus.ErrorReasonOf(err)
				require.True(t, ok)
				require.Equal(t, irstatus.ErrorReasonRepresentationUnion, reason)
				require.Equal(t, []capturedEvent{{entry, corev1.EventTypeWarning, EventReasonInstanceStatusDecodeFailed,
					"InferenceReplica default/model per-Instance status cannot be decoded (representation_union); reconciliation is suspended until the status is repaired"}}, calls.events)
			} else {
				require.Empty(t, calls.events)
			}
		})
	}
}

func TestStoredConversionCancelsInFlightRequests(t *testing.T) {
	entry := fixtureIRWithRows("model", uniformFixtureRows(2))
	stored := columnarTwin(t, entry)
	for _, test := range []struct {
		name       string
		cancelRead bool
		actions    []string
	}{
		{"cancel the live read", true, []string{"read"}},
		{"cancel the status write", false, []string{"read", "write"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			requestContext, cancel := context.WithCancel(t.Context())
			defer cancel()
			var actions []string
			requests := interceptor.NewClient(nil, interceptor.Funcs{
				Get: func(readContext context.Context, _ client.WithWatch, _ client.ObjectKey, object client.Object, _ ...client.GetOption) error {
					actions = append(actions, "read")
					stored.DeepCopyInto(object.(*v1beta1.InferenceReplica))
					if test.cancelRead {
						cancel()
					}
					return readContext.Err()
				},
				SubResourceUpdate: func(writeContext context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
					actions = append(actions, "write")
					cancel()
					if err := writeContext.Err(); err != nil {
						return err
					}
					actions = append(actions, "committed")
					return nil
				},
			})
			r := &Reconciler{Client: requests, APIReader: requests, InstanceStatusTarget: irstatus.EncodingDenseV1, InstanceStatusDecoder: irstatus.NewDecoder(testColumnarBound)}
			log := funcr.NewJSON(func(string) { actions = append(actions, "log") }, funcr.Options{})
			handled, result, err := r.reconcileStoredRepresentation(requestContext, log, entry, irstatus.EncodingColumnarV2)
			require.True(t, handled)
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{Requeue: true}, result)
			require.Equal(t, test.actions, actions)
		})
	}
}

// TestStoredConversionOnAnInterruptedRequest checks which result the retry returns after an interrupted read or write.
func TestStoredConversionOnAnInterruptedRequest(t *testing.T) {
	entry := fixtureIRWithRows("model", uniformFixtureRows(2))
	stored := columnarTwin(t, entry)
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "inferencereplicas"}, entry.Name, errors.New("version changed"))
	for _, test := range []struct {
		name     string
		attempts []conversionAttempt
		actions  []string
		want     error
	}{
		{"first read canceled", []conversionAttempt{{readError: context.Canceled}}, []string{"read"}, nil},
		{"first write timed out", []conversionAttempt{{stored: stored, writeError: context.DeadlineExceeded}}, []string{"read", "write"}, nil},
		{"read timed out after a conflict", []conversionAttempt{{stored: stored, writeError: conflict}, {readError: context.DeadlineExceeded}}, []string{"read", "write", "read"}, conflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls conversionCalls
			result, err := calls.run(t, entry, irstatus.EncodingColumnarV2, irstatus.EncodingDenseV1, true, test.attempts...)
			require.Equal(t, ctrl.Result{Requeue: test.want == nil}, result)
			require.ErrorIs(t, err, test.want)
			if test.want != nil {
				require.EqualError(t, err, "InferenceReplica default/model: rewrite stored status as DenseV1: "+test.want.Error())
			}
			require.Equal(t, test.actions, calls.actions)
			require.Empty(t, calls.events)
		})
	}
}

// TestStoredConversionRequiresAWriteTarget checks the error before an unconfigured writer can submit status.
func TestStoredConversionRequiresAWriteTarget(t *testing.T) {
	entry := fixtureIRWithRows("model", nil)
	var calls conversionCalls
	result, err := calls.run(t, entry, irstatus.EncodingDenseV1, "", true, conversionAttempt{stored: entry})
	require.Equal(t, ctrl.Result{}, result)
	require.ErrorIs(t, err, ErrInstanceStatusTargetUnset)
	require.EqualError(t, err, `InferenceReplica default/model: rewrite stored status as : default/model (target ""): `+ErrInstanceStatusTargetUnset.Error())
	require.Equal(t, []string{"read"}, calls.actions)
	require.Empty(t, calls.events)
}

// TestStoredConversionReportsTheWrittenRows checks the version and row count on the successful attempt.
func TestStoredConversionReportsTheWrittenRows(t *testing.T) {
	entry := fixtureIRWithRows("model", uniformFixtureRows(16))
	live := fixtureIRWithRows("model", uniformFixtureRows(8))
	live.ResourceVersion = "2"
	// A row repair preserves the replica count from the last observation.
	live.Status.Replicas = 6
	reply := live.DeepCopy()
	reply.ResourceVersion = "3"
	reply.Status.InstanceStatuses = uniformFixtureRows(3)
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "inferencereplicas"}, entry.Name, errors.New("version changed"))
	for _, test := range []struct {
		name     string
		source   irstatus.Encoding
		from     irstatus.Encoding
		target   irstatus.Encoding
		attempts []conversionAttempt
		record   bool
		actions  []string
	}{
		{"list to columns logs without an event recorder", irstatus.EncodingDenseV1, irstatus.EncodingDenseV1, irstatus.EncodingColumnarV2, []conversionAttempt{{stored: live}}, false, []string{"read", "write", "log"}},
		{"missing source uses the live columns", "", irstatus.EncodingColumnarV2, irstatus.EncodingDenseV1, []conversionAttempt{{stored: columnarTwin(t, live)}}, true, []string{"read", "write", "log"}},
		{"columns to list reports only the successful retry", irstatus.EncodingColumnarV2, irstatus.EncodingColumnarV2, irstatus.EncodingDenseV1,
			[]conversionAttempt{{stored: columnarTwin(t, entry), writeError: conflict}, {stored: columnarTwin(t, live), reply: reply}}, true, []string{"read", "write", "read", "write", "log"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls conversionCalls
			result, err := calls.run(t, entry, test.source, test.target, test.record, test.attempts...)
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{Requeue: true}, result)
			require.Equal(t, test.actions, calls.actions)
			written := calls.writes[len(calls.writes)-1]
			require.Equal(t, live.ResourceVersion, written.ResourceVersion)
			encoding, err := irstatus.NewDecoder(testColumnarBound).Decode(written)
			require.NoError(t, err)
			require.Equal(t, test.target, encoding)
			require.Equal(t, live.Status, written.Status)
			require.Len(t, calls.logs, 1)
			require.JSONEq(t, fmt.Sprintf(`{"logger":"","level":0,"msg":"Rewrote the stored per-Instance status representation","from":%q,"to":%q,"instances":8}`, test.from, test.target), calls.logs[0])
			if test.record {
				require.Equal(t, []capturedEvent{{entry, corev1.EventTypeNormal, EventReasonInstanceStatusConverted,
					"InferenceReplica default/model per-Instance status was rewritten from ColumnarV2 to DenseV1 (8 Instances); lifecycle reconciliation resumes on the next pass"}}, calls.events)
				require.Same(t, entry, calls.events[0].object)
			} else {
				require.Empty(t, calls.events)
			}
		})
	}
}
