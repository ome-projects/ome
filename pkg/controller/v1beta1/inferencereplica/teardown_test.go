package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// terminatingIR returns baselineIR stamped Terminating with the
// teardown finalizer, DeletionTimestamp at dt.
func terminatingIR(name, namespace string, replicas int32, dt time.Time) *v1beta1.InferenceReplica {
	ir := baselineIR(name, namespace, replicas)
	ts := metav1.NewTime(dt)
	ir.DeletionTimestamp = &ts
	ir.Finalizers = []string{TeardownFinalizer}
	return ir
}

// TestReconcile_AddsTeardownFinalizer pins the arm step: the first
// reconcile of a fresh (non-Terminating) IR must add the teardown
// finalizer so a later delete routes through the reconciled teardown
// path.
func TestReconcile_AddsTeardownFinalizer(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	r, c := newReconciler(t, ir)

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), got); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if !controllerutil.ContainsFinalizer(got, TeardownFinalizer) {
		t.Errorf("first reconcile must add finalizer %s; got %v", TeardownFinalizer, got.Finalizers)
	}
}

// TestTeardown_NoFinalizer_LeavesPodsToGC pins the hand-off contract: a
// Terminating IR WITHOUT the teardown finalizer is entirely GC's — no
// Delete op may fire, its pods stay untouched.
func TestTeardown_NoFinalizer_LeavesPodsToGC(t *testing.T) {
	ir := baselineIR("llama-engine", "prod", 1)
	now := metav1.Now()
	ir.DeletionTimestamp = &now
	ir.Finalizers = []string{"keep-for-test"}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady},
	}
	pod0 := podForIR(ir, 0, "default", 0, true, true)
	r, c := newReconciler(t, ir, pod0)

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Errorf("finalizer-less Terminating IR must be a clean no-op, got %+v", result)
	}
	got := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod0), got); err != nil {
		t.Fatalf("pod must be untouched (GC owns it): %v", err)
	}
	if got.DeletionTimestamp != nil {
		t.Errorf("pod must not be deleted by the controller when the finalizer is absent")
	}
}

// TestTeardown_DispatchesDeletes_RetainsFinalizer covers the in-flight
// shape (with the parent ISVC already gone — no ISVC object is seeded,
// so the parent resolve is NotFound → nil): teardown dispatches the
// Delete pipeline against the observed Instance, requeues at the
// Delete cadence, and keeps the finalizer while the pod survives
// Terminating. With no lifecycle.teardown.deadline configured the
// strict hold warns with TeardownBlocked.
func TestTeardown_DispatchesDeletes_RetainsFinalizer(t *testing.T) {
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady},
	}
	pod0 := podForIR(ir, 0, "default", 0, false, false)
	// Survive the graceful delete as Terminating, like a real pod with
	// a kubelet still shutting containers down.
	pod0.Finalizers = []string{"test.ome.io/hold"}
	r, c := newReconciler(t, ir, pod0)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Errorf("teardown admission must requeue immediately before effects, got %+v", result)
	}
	result, err = r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	if err != nil {
		t.Fatalf("effect reconcile: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval {
		t.Errorf("teardown effect pass must use the configured delete cadence, got %+v", result)
	}

	gotIR := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if !controllerutil.ContainsFinalizer(gotIR, TeardownFinalizer) {
		t.Errorf("finalizer must be retained while pods survive")
	}
	if len(gotIR.Status.InstanceStatuses) != 1 || gotIR.Status.InstanceStatuses[0].Phase != v1beta1.OMENativeInstanceDeleting {
		t.Errorf("instance must be stamped Deleting by the dispatched Delete op; got %+v", gotIR.Status.InstanceStatuses)
	}

	gotPod := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod0), gotPod); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if gotPod.DeletionTimestamp == nil {
		t.Errorf("teardown must graceful-delete the pod")
	}

	events := drainEvents(rec)
	if blocked := eventsContaining(events, ReasonTeardownBlocked); len(blocked) == 0 {
		t.Errorf("strict hold (nil deadline) must warn TeardownBlocked; events=%v", events)
	} else {
		msg := blocked[len(blocked)-1]
		for _, want := range []string{"selector:", TeardownFinalizer, "manual escape", "no lifecycle.teardown.deadline configured"} {
			if !strings.Contains(msg, want) {
				t.Errorf("TeardownBlocked message must contain %q; got %q", want, msg)
			}
		}
		if strings.Contains(msg, pod0.Name) {
			t.Errorf("TeardownBlocked message must remain bounded and omit Pod names: %q", msg)
		}
	}
}

// TestTeardown_StatusCommitsRequeueBeforeFinalizerCompletion keeps status
// admission and removal as durable pass boundaries. A podless Instance makes
// the live-resource completion predicate true throughout, so only the workload
// result can prevent the teardown finalizer from lifting in the commit pass.
func TestTeardown_StatusCommitsRequeueBeforeFinalizerCompletion(t *testing.T) {
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady,
	}}
	svcName := query.HeadlessServiceName(ir.Spec.ParentRef.Name, v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component))
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svcName, Namespace: ir.Namespace}}
	r, c := newReconciler(t, ir, svc)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass, wantStatuses := range []int{1, 0} {
		result, err := r.Reconcile(context.Background(), req)
		if err != nil {
			t.Fatalf("status commit pass %d: %v", pass+1, err)
		}
		if !result.Requeue || result.RequeueAfter != 0 {
			t.Fatalf("status commit pass %d must requeue immediately, got %+v", pass+1, result)
		}
		gotIR := &v1beta1.InferenceReplica{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
			t.Fatalf("status commit pass %d removed IR/finalizer: %v", pass+1, err)
		}
		if !controllerutil.ContainsFinalizer(gotIR, TeardownFinalizer) {
			t.Fatalf("status commit pass %d lifted teardown finalizer", pass+1)
		}
		if len(gotIR.Status.InstanceStatuses) != wantStatuses {
			t.Fatalf("status commit pass %d: got %d statuses want %d: %+v",
				pass+1, len(gotIR.Status.InstanceStatuses), wantStatuses, gotIR.Status.InstanceStatuses)
		}
		if err := c.Get(context.Background(), types.NamespacedName{Name: svcName, Namespace: ir.Namespace}, &corev1.Service{}); err != nil {
			t.Fatalf("status commit pass %d deleted headless Service: %v", pass+1, err)
		}
	}

	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if !result.IsZero() {
		t.Fatalf("completion pass must not requeue, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Fatalf("completion pass must remove the finalizer: %v", err)
	}
}

// TestTeardown_InvalidDeadlineConfig_WarnsInvalid pins the strict-hold
// diagnostics variant for configured-but-invalid config: a fleet that
// wrote "30" (no unit) gets the strict hold, but the TeardownBlocked
// message must say the deadline is invalid — and why — instead of
// claiming nothing is configured.
func TestTeardown_InvalidDeadlineConfig_WarnsInvalid(t *testing.T) {
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	orphan := podForIR(ir, 4, "default", 0, false, false)
	r, c := newReconciler(t, ir, orphan)
	withLifecycleConfig(r, `{"teardown":{"deadline":"30"}}`)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	gotIR := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if !controllerutil.ContainsFinalizer(gotIR, TeardownFinalizer) {
		t.Errorf("invalid deadline config must strict-hold (finalizer retained), not release")
	}
	blocked := eventsContaining(drainEvents(rec), ReasonTeardownBlocked)
	if len(blocked) != 1 {
		t.Fatalf("expected one TeardownBlocked warning, got %v", blocked)
	}
	msg := blocked[0]
	for _, want := range []string{"configured but invalid", "missing unit"} {
		if !strings.Contains(msg, want) {
			t.Errorf("invalid-config TeardownBlocked message must contain %q; got %q", want, msg)
		}
	}
	if strings.Contains(msg, "no lifecycle.teardown.deadline configured") {
		t.Errorf("invalid-config TeardownBlocked message must not claim the deadline is unconfigured; got %q", msg)
	}
}

// startedMigrationEntry is the ledger row an accepted-but-unfinished
// migration leaves behind: Phase=Started, source 0 → surge 7.
func startedMigrationEntry() audit.Entry {
	return audit.Entry{
		RequestUUID:    "mig-uuid-1",
		Component:      string(v1beta1.EngineComponent),
		SourceInstance: 0,
		SurgeInstance:  7,
		Phase:          audit.PhaseStarted,
		Reason:         "fragmentation",
		FromNode:       "node-a",
		StartedAt:      "2026-07-23T00:00:00Z",
	}
}

// TestTeardown_InFlightMigration_CompletesAndClosesLedger is the B1
// end-to-end: an IR deleted mid-migration (Phase=Migrating source +
// Operation.Type=Migrate surge, both with live pods) must still tear
// down — both pods Delete-dispatched, completion reached — and the
// parent-owned ledger's Started entry must be closed terminal so a
// projector-recreated fresh IR cannot resume it as a phantom
// migration (asserted through the real resume-path reader).
func TestTeardown_InFlightMigration_CompletesAndClosesLedger(t *testing.T) {
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llama", Namespace: "prod", UID: types.UID("llama-isvc-uid"),
	}}
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceMigrating},
		{Index: 7, Incarnation: 1, Phase: v1beta1.OMENativeInstanceCreating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationMigrate}},
	}
	sourcePod := podForIR(ir, 0, "default", 0, false, false)
	surgePod := podForIR(ir, 7, "default", 0, false, false)
	ledgerCM := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: []audit.Entry{startedMigrationEntry()}})
	r, c := newReconciler(t, ir, parent, sourcePod, surgePod, ledgerCM)

	// Drive to completion: the mid-migration pair must not wedge the
	// teardown, so a handful of passes suffices.
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}}
	done := false
	for i := 0; i < 5 && !done; i++ {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("Reconcile pass %d: %v", i, err)
		}
		done = apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}))
	}
	if !done {
		t.Fatalf("teardown over an in-flight migration must complete (IR gone); it is still present")
	}

	// The dangling Started entry is terminal with the teardown outcome.
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, parent)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if len(ledger.Entries) != 1 {
		t.Fatalf("expected the single closed entry, got %+v", ledger.Entries)
	}
	e := ledger.Entries[0]
	if e.Phase != audit.PhaseFailed || e.Outcome != audit.OutcomeOwnerTornDown || e.CompletedAt == "" {
		t.Errorf("Started entry must be closed (Phase=Failed, Outcome=%s, CompletedAt set); got %+v", audit.OutcomeOwnerTornDown, e)
	}

	// Fresh-IR-resume regression: the upgrade import a projector-
	// recreated IR runs against the surviving parent's ledger must NOT
	// synthesize work from the closed row.
	if imports := importableLedgerMigrations(ledger, string(v1beta1.EngineComponent), metav1.Now(), time.Minute); len(imports) != 0 {
		t.Errorf("closed entry must not import as migration work on a fresh IR; got %+v", imports)
	}
}

// TestTeardown_DeadlineRelease_ClosesLedger pins the same dangling-
// entry close on the deadline-release path: survivors past the
// configured deadline release the finalizer to background GC, and the
// Started ledger entry must be closed on the way out — the parent (and
// its ledger) outlive the IR here too.
func TestTeardown_DeadlineRelease_ClosesLedger(t *testing.T) {
	base := time.Now()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llama", Namespace: "prod", UID: types.UID("llama-isvc-uid"),
	}}
	ir := terminatingIR("llama-engine", "prod", 1, base.Add(-time.Hour))
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceMigrating},
	}
	survivor := podForIR(ir, 0, "default", 0, false, false)
	survivor.Finalizers = []string{"test.ome.io/hold"}
	ledgerCM := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: []audit.Entry{startedMigrationEntry()}})
	r, c := newReconciler(t, ir, parent, survivor, ledgerCM)
	r.Clock = clocktesting.NewFakeClock(base)
	withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Fatalf("finalizer must be released past the deadline; get returned %v", err)
	}
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, parent)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if len(ledger.Entries) != 1 || ledger.Entries[0].Phase != audit.PhaseFailed || ledger.Entries[0].Outcome != audit.OutcomeOwnerTornDown {
		t.Errorf("deadline release must close the dangling Started entry; got %+v", ledger.Entries)
	}
}

// TestTeardown_LedgerClose_RetriesOnConflict pins the conflict
// tolerance of the dangling-entry close: the ledger ConfigMap is
// shared across the parent's components, so a concurrent writer
// bumping its resourceVersion must not silently drop the close. One
// injected Conflict on the ledger update → the retry re-loads fresh,
// lands the close, and the finalizer still lifts.
func TestTeardown_LedgerClose_RetriesOnConflict(t *testing.T) {
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llama", Namespace: "prod", UID: types.UID("llama-isvc-uid"),
	}}
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	ledgerCM := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: []audit.Entry{startedMigrationEntry()}})
	ledgerName := ledgerCM.Name

	conflicted := false
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir, parent, ledgerCM).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Name == ledgerName && !conflicted {
					conflicted = true
					return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, errors.New("simulated concurrent ledger write"))
				}
				return cl.Update(ctx, obj, opts...)
			},
		}).
		Build()
	r := &Reconciler{Client: c, APIReader: c, Log: ctrl.Log.WithName("test"), Expectations: workloadtypes.NewExpectations(), InstanceStatusTarget: irstatus.EncodingDenseV1}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !conflicted {
		t.Fatalf("test wiring: no ledger ConfigMap update was intercepted")
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Errorf("finalizer must be removed despite the ledger conflict; get returned %v", err)
	}
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, parent)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if len(ledger.Entries) != 1 || ledger.Entries[0].Phase != audit.PhaseFailed || ledger.Entries[0].Outcome != audit.OutcomeOwnerTornDown {
		t.Errorf("close must land after the conflict retry; got %+v", ledger.Entries)
	}
}

// TestTeardown_LedgerClose_RebasesOverPeerComponentWrite is the
// lost-update regression: under a live parent, a PEER component's
// Migrate machinery can append a fresh Started entry to the shared
// ledger between our load and persist. Simulated as a first-Update
// Conflict whose stored state now also holds the peer entry — the
// retry must re-load fresh and rebase, closing OUR component's entry
// while the peer's Started entry survives (a whole-blob overwrite from
// the stale load would clobber it).
func TestTeardown_LedgerClose_RebasesOverPeerComponentWrite(t *testing.T) {
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llama", Namespace: "prod", UID: types.UID("llama-isvc-uid"),
	}}
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	ledgerCM := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: []audit.Entry{startedMigrationEntry()}})
	ledgerName := ledgerCM.Name
	peerEntry := audit.Entry{
		RequestUUID:    "mig-uuid-peer",
		Component:      string(v1beta1.DecoderComponent),
		SourceInstance: 1,
		SurgeInstance:  9,
		Phase:          audit.PhaseStarted,
		Reason:         "fragmentation",
		StartedAt:      "2026-07-23T00:00:01Z",
	}

	injected := false
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir, parent, ledgerCM).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				cm, ok := obj.(*corev1.ConfigMap)
				if !ok || cm.Name != ledgerName || injected {
					return cl.Update(ctx, obj, opts...)
				}
				// Peer write lands first: append its Started entry to the
				// STORED object (bumping resourceVersion), then reject the
				// caller's stale-blob update with the Conflict the real
				// apiserver would return.
				injected = true
				stored := &corev1.ConfigMap{}
				if err := cl.Get(ctx, client.ObjectKeyFromObject(cm), stored); err != nil {
					return err
				}
				var l audit.Ledger
				if err := json.Unmarshal([]byte(stored.Data[audit.LedgerKey]), &l); err != nil {
					return err
				}
				l.Entries = append(l.Entries, peerEntry)
				raw, err := json.Marshal(&l)
				if err != nil {
					return err
				}
				stored.Data[audit.LedgerKey] = string(raw)
				if err := cl.Update(ctx, stored); err != nil {
					return err
				}
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, errors.New("peer component wrote the ledger first"))
			},
		}).
		Build()
	r := &Reconciler{Client: c, APIReader: c, Log: ctrl.Log.WithName("test"), Expectations: workloadtypes.NewExpectations(), InstanceStatusTarget: irstatus.EncodingDenseV1}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !injected {
		t.Fatalf("test wiring: no ledger ConfigMap update was intercepted")
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Errorf("finalizer must be removed despite the ledger conflict; get returned %v", err)
	}
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, parent)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if len(ledger.Entries) != 2 {
		t.Fatalf("expected our closed entry plus the surviving peer entry, got %+v", ledger.Entries)
	}
	byUUID := map[string]audit.Entry{}
	for _, e := range ledger.Entries {
		byUUID[e.RequestUUID] = e
	}
	if ours := byUUID["mig-uuid-1"]; ours.Phase != audit.PhaseFailed || ours.Outcome != audit.OutcomeOwnerTornDown {
		t.Errorf("our component's entry must be closed after the rebase; got %+v", ours)
	}
	if peer := byUUID["mig-uuid-peer"]; peer.Phase != audit.PhaseStarted {
		t.Errorf("peer component's concurrent Started entry must survive the close (lost update); got %+v", peer)
	}
}

// TestTeardown_StaleParentNotFound_ClosesParentLedger pins the
// teardown parent resolve to the live reader: the cache can serve a
// stale NotFound for a still-live parent, which would aim the close at
// the empty IR-owned ledger and leave the parent-owned Started entry
// to resume as a phantom migration. The live view has the parent → the
// close must land on the parent-named ledger ConfigMap.
func TestTeardown_StaleParentNotFound_ClosesParentLedger(t *testing.T) {
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llama", Namespace: "prod", UID: types.UID("llama-isvc-uid"),
	}}
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	// The fake cached client and fake live reader hold separate stores:
	// seed the parent-owned ledger in both (loads go through the live
	// reader; the persist read-modify-writes through the cached client).
	cachedLedgerCM := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: []audit.Entry{startedMigrationEntry()}})
	liveLedgerCM := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: []audit.Entry{startedMigrationEntry()}})

	// Cache: IR + ledger, parent MISSING (stale NotFound).
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir, cachedLedgerCM).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		Build()
	// Live: parent exists. The IR is seeded here too — the live reader is
	// the apiserver, so it sees everything the cache does; only the parent
	// is deliberately absent from the CACHE to model the stale NotFound.
	reader := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(parent, liveLedgerCM, ir).
		Build()
	r := &Reconciler{Client: c, APIReader: reader, Log: ctrl.Log.WithName("test"), Expectations: workloadtypes.NewExpectations(), InstanceStatusTarget: irstatus.EncodingDenseV1}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Errorf("teardown must complete; get returned %v", err)
	}
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, parent)
	if err != nil {
		t.Fatalf("load parent-owned ledger: %v", err)
	}
	if len(ledger.Entries) != 1 || ledger.Entries[0].Phase != audit.PhaseFailed || ledger.Entries[0].Outcome != audit.OutcomeOwnerTornDown {
		t.Errorf("close must land on the parent-named ledger despite the stale cached NotFound; got %+v", ledger.Entries)
	}
}

// TestReconcile_FinalizerAddDeletionRace_NoError pins the noise fix for
// the deterministic add-vs-delete race: the cached IR shows no
// DeletionTimestamp, the apiserver copy is already Terminating, and the
// finalizer add is rejected ("no new finalizers can be added if the
// object is being deleted"). The reconciler re-reads live and, seeing
// Terminating, requeues without surfacing an error — the next pass
// routes to teardown. A rejection with a NON-Terminating live view is a
// real failure and must still surface.
func TestReconcile_FinalizerAddDeletionRace_NoError(t *testing.T) {
	reject := apierrors.NewInvalid(
		v1beta1.SchemeGroupVersion.WithKind("InferenceReplica").GroupKind(),
		"llama-engine",
		field.ErrorList{field.Forbidden(field.NewPath("metadata", "finalizers"),
			`no new finalizers can be added if the object is being deleted, found new finalizers ["ome.io/ir-teardown"]`)},
	)
	newStaleClient := func(t *testing.T) client.Client {
		return fake.NewClientBuilder().
			WithScheme(testScheme(t)).
			WithObjects(baselineIR("llama-engine", "prod", 1)).
			WithStatusSubresource(&v1beta1.InferenceReplica{}).
			WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if _, ok := obj.(*v1beta1.InferenceReplica); ok {
						return reject
					}
					return cl.Update(ctx, obj, opts...)
				},
			}).
			Build()
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "llama-engine", Namespace: "prod"}}

	// Live view Terminating (held by a foreign finalizer so the fake
	// client keeps the object) → swallowed, requeue.
	live := baselineIR("llama-engine", "prod", 1)
	now := metav1.Now()
	live.DeletionTimestamp = &now
	live.Finalizers = []string{"test.ome.io/hold"}
	r := &Reconciler{
		Client:               newStaleClient(t),
		APIReader:            fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(live).Build(),
		Log:                  ctrl.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("deletion-race finalizer add must not surface an error: %v", err)
	}
	if !result.Requeue {
		t.Errorf("deletion-race finalizer add must requeue onto the teardown path, got %+v", result)
	}

	// Live view NOT Terminating → the rejection is a real failure.
	r = &Reconciler{
		Client:               newStaleClient(t),
		APIReader:            fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(baselineIR("llama-engine", "prod", 1)).Build(),
		Log:                  ctrl.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	if _, err := r.Reconcile(context.Background(), req); err == nil {
		t.Errorf("finalizer-add rejection with a non-Terminating live view must surface an error")
	}
}

// TestTeardown_StatuslessOrphanBlocksCompletion is the load-bearing
// completion case: a live component pod with NO InstanceStatus entry —
// exactly the orphan teardown exists to prevent — must block finalizer
// removal even though the dispatcher has no Instance to delete.
func TestTeardown_StatuslessOrphanBlocksCompletion(t *testing.T) {
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	orphan := podForIR(ir, 7, "default", 0, false, false)
	r, c := newReconciler(t, ir, orphan)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval {
		t.Errorf("orphan pod must keep teardown polling, got %+v", result)
	}
	gotIR := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if !controllerutil.ContainsFinalizer(gotIR, TeardownFinalizer) {
		t.Errorf("statusless orphan must block finalizer removal (live list is the completion check)")
	}
	if blocked := eventsContaining(drainEvents(rec), ReasonTeardownBlocked); len(blocked) != 1 ||
		!strings.Contains(blocked[0], "selector:") || strings.Contains(blocked[0], orphan.Name) {
		t.Errorf("TeardownBlocked must use a bounded selector summary; events=%v", blocked)
	}
}

func TestTeardown_InvalidOwnedPodIndexBlocksAllEffects(t *testing.T) {
	ir := terminatingIR("llama-engine", "invalid-index", 1, time.Now())
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index:       0,
		Incarnation: 1,
		Phase:       v1beta1.OMENativeInstanceReady,
	}}
	pod := podForIR(ir, 0, "default", 0, false, false)
	pod.Labels[query.LabelInstanceIdx] = "malformed"
	pg := ownedPodGroupForIR(ir, "owned-pod-group", 0)
	r, c := newReconciler(t, ir, pod, pg)
	r.GangSchedulingAvailable = true
	reader := &teardownListReader{Reader: c}
	r.APIReader = reader

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err == nil || !strings.Contains(err.Error(), "without a valid "+query.LabelInstanceIdx+" label") {
		t.Fatalf("Reconcile error = %v, want invalid owned Pod index", err)
	}
	if reader.podLists != 1 || reader.podGroupLists != 0 {
		t.Fatalf("authoritative lists = pods:%d PodGroups:%d, want 1/0", reader.podLists, reader.podGroupLists)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
		t.Fatalf("invalid-index Pod changed: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), &schedulingv1alpha1.PodGroup{}); err != nil {
		t.Fatalf("PodGroup changed before Pod validation: %v", err)
	}
	gotIR := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), gotIR); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	if !controllerutil.ContainsFinalizer(gotIR, TeardownFinalizer) || len(gotIR.Status.InstanceStatuses) != 1 {
		t.Fatalf("teardown state changed after invalid Pod observation: finalizers=%v statuses=%+v",
			gotIR.Finalizers, gotIR.Status.InstanceStatuses)
	}
}

// TestTeardown_StatuslessPodGroupsDeleteInBoundedWaves covers resources with
// no remaining InstanceStatus owner. Empty owned PodGroups consume the same
// configured budget in deterministic waves, while groups referenced by a
// live owned Pod's name or owned Instance index remain intact.
func TestTeardown_StatuslessPodGroupsDeleteInBoundedWaves(t *testing.T) {
	for _, policy := range []intstr.IntOrString{intstr.FromInt32(2), intstr.FromString("40%")} {
		t.Run(policy.String(), func(t *testing.T) {
			ir := terminatingIR("llama-engine", "podgroup-waves", 1, time.Now())
			ir.Status.InstanceStatuses = nil
			liveGroupName := "zz-live"
			livePod := podForIR(ir, 9, "default", 0, false, false)
			livePod.Labels[query.LabelPodGroup] = liveGroupName
			indexOnlyGroupName := "yy-live-by-index"
			indexOnlyPod := podForIR(ir, 10, "default", 0, false, false)
			delete(indexOnlyPod.Labels, query.LabelPodGroup)
			emptyNames := []string{"aa-empty", "bb-empty", "cc-empty"}
			objects := []client.Object{
				ir,
				livePod,
				indexOnlyPod,
				ownedPodGroupForIR(ir, liveGroupName, 9),
				ownedPodGroupForIR(ir, indexOnlyGroupName, 10),
			}
			for idx, name := range emptyNames {
				objects = append(objects, ownedPodGroupForIR(ir, name, int32(idx)))
			}

			c := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(objects...).
				WithStatusSubresource(&v1beta1.InferenceReplica{}).
				Build()
			reader := &teardownListReader{Reader: c}
			recorder := record.NewFakeRecorder(16)
			r := &Reconciler{
				Client:                   c,
				APIReader:                reader,
				Log:                      ctrl.Log.WithName("test"),
				Recorder:                 recorder,
				Expectations:             workloadtypes.NewExpectations(),
				InstanceStatusTarget:     irstatus.EncodingDenseV1,
				GangSchedulingAvailable:  true,
				ScaleDownPodBatchSize:    &policy,
				ScaleDownRequeueInterval: testScaleDownRequeueInterval,
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

			result, err := r.Reconcile(context.Background(), req)
			if err != nil {
				t.Fatalf("first cleanup wave: %v", err)
			}
			if result.RequeueAfter != testScaleDownRequeueInterval {
				t.Fatalf("first cleanup wave must poll, got %+v", result)
			}
			for _, name := range emptyNames[:2] {
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: name}, &schedulingv1alpha1.PodGroup{}); !apierrors.IsNotFound(err) {
					t.Errorf("first cleanup wave must delete %s: %v", name, err)
				}
			}
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: emptyNames[2]}, &schedulingv1alpha1.PodGroup{}); err != nil {
				t.Errorf("first cleanup wave exceeded budget and deleted %s: %v", emptyNames[2], err)
			}
			for _, name := range []string{liveGroupName, indexOnlyGroupName} {
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: name}, &schedulingv1alpha1.PodGroup{}); err != nil {
					t.Errorf("live referenced PodGroup %s was deleted: %v", name, err)
				}
			}
			if reader.podLists != 1 || reader.podGroupLists != 1 {
				t.Fatalf("first pass authoritative list counts: pods=%d PodGroups=%d, want 1 each", reader.podLists, reader.podGroupLists)
			}
			blocked := eventsContaining(drainEvents(recorder), ReasonTeardownBlocked)
			if len(blocked) != 1 || !strings.Contains(blocked[0], "2 owned pod(s) and 5 owned PodGroup(s)") {
				t.Fatalf("first pass must report the bounded pending-resource summary; events=%v", blocked)
			}

			result, err = r.Reconcile(context.Background(), req)
			if err != nil {
				t.Fatalf("second cleanup wave: %v", err)
			}
			if result.RequeueAfter != testScaleDownRequeueInterval {
				t.Fatalf("second cleanup wave must poll, got %+v", result)
			}
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: emptyNames[2]}, &schedulingv1alpha1.PodGroup{}); !apierrors.IsNotFound(err) {
				t.Errorf("second cleanup wave must delete %s: %v", emptyNames[2], err)
			}
			for _, name := range []string{liveGroupName, indexOnlyGroupName} {
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: name}, &schedulingv1alpha1.PodGroup{}); err != nil {
					t.Errorf("live referenced PodGroup %s was deleted in second wave: %v", name, err)
				}
			}
			if reader.podLists != 2 || reader.podGroupLists != 2 {
				t.Fatalf("two-pass authoritative list counts: pods=%d PodGroups=%d, want 2 each", reader.podLists, reader.podGroupLists)
			}
		})
	}
}

func TestDeleteTeardownOrphanPodGroupsCountsTerminatingAgainstBudget(t *testing.T) {
	ir := baselineIR("llama-engine", "teardown-podgroup-budget", 1)
	names := []string{"aa-orphan", "bb-orphan", "cc-orphan", "dd-orphan"}
	objects := make([]client.Object, 0, len(names)+1)
	objects = append(objects, ir)
	for index, name := range names {
		pg := ownedPodGroupForIR(ir, name, int32(index))
		pg.Finalizers = []string{"test.ome.io/hold"}
		objects = append(objects, pg)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objects...).Build()
	budget := int32(2)
	observe := func() *workloadgang.PodGroupInventory {
		t.Helper()
		inventory, err := workloadgang.ObservePodGroups(context.Background(), c, ir)
		if err != nil {
			t.Fatalf("observe PodGroups: %v", err)
		}
		return inventory
	}

	deleted, err := deleteTeardownOrphanPodGroups(context.Background(), c, observe(), nil, &budget)
	if err != nil {
		t.Fatalf("first wave: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("first-wave deletes = %d, want 2", deleted)
	}
	deleted, err = deleteTeardownOrphanPodGroups(context.Background(), c, observe(), nil, &budget)
	if err != nil {
		t.Fatalf("held wave: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("held Terminating PodGroups admitted %d more deletes, want 0", deleted)
	}
	for index, name := range names {
		pg := &schedulingv1alpha1.PodGroup{}
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: ir.Namespace, Name: name}, pg); err != nil {
			t.Fatalf("get PodGroup %s: %v", name, err)
		}
		if got, want := pg.DeletionTimestamp != nil, index < int(budget); got != want {
			t.Errorf("PodGroup %s Terminating = %t, want %t", name, got, want)
		}
	}
}

func TestTeardown_StatuslessPodGroupDeleteWaitsForNextObservation(t *testing.T) {
	ir := terminatingIR("llama-engine", "podgroup-delete-observation", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	pg := ownedPodGroupForIR(ir, "orphan-pod-group", 0)
	r, c := newReconciler(t, ir, pg)
	r.GangSchedulingAvailable = true
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("delete admission pass: %v", err)
	}
	if result.RequeueAfter != testScaleDownRequeueInterval {
		t.Fatalf("delete admission pass must wait for a fresh observation, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), &schedulingv1alpha1.PodGroup{}); !apierrors.IsNotFound(err) {
		t.Fatalf("orphan PodGroup was not deleted: %v", err)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), stored); err != nil {
		t.Fatalf("delete admission pass lifted the IR finalizer: %v", err)
	}
	if !controllerutil.ContainsFinalizer(stored, TeardownFinalizer) {
		t.Fatal("delete admission was treated as authoritative PodGroup absence")
	}

	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("absence observation pass: %v", err)
	}
	if !result.IsZero() {
		t.Fatalf("completed teardown must not requeue, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Fatalf("fresh PodGroup absence did not release the IR: %v", err)
	}
}

// TestTeardown_Complete_DeletesServiceAndFinalizer pins completion: no
// live pods → the remaining InstanceStatus is removed, the IR-owned
// headless Service is deleted, the finalizer lifts, and the IR is gone.
func TestTeardown_Complete_DeletesServiceAndFinalizer(t *testing.T) {
	ir := terminatingIR("llama-engine", "prod", 1, time.Now())
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceDeleting},
	}
	component := string(ir.Spec.Component)
	obsmetrics.SetScaleDownActivePods(ir.Namespace, ir.Spec.ParentRef.Name, component, 7)
	obsmetrics.SetScaleDownDeferredInstances(ir.Namespace, ir.Spec.ParentRef.Name, component, 3)
	assertScaleDownGaugeSeries(t, true, ir.Namespace, ir.Spec.ParentRef.Name, component)
	svcName := query.HeadlessServiceName(ir.Spec.ParentRef.Name, v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component))
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svcName, Namespace: ir.Namespace}}
	r, c := newReconciler(t, ir, svc)

	req := ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}
	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("delete admission pass: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("delete admission commit must requeue immediately, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); err != nil {
		t.Fatalf("delete admission pass lifted finalizer: %v", err)
	}
	assertScaleDownGaugeSeries(t, true, ir.Namespace, ir.Spec.ParentRef.Name, component)

	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("status removal pass: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("status removal commit must requeue immediately, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); err != nil {
		t.Fatalf("status removal pass lifted finalizer: %v", err)
	}
	assertScaleDownGaugeSeries(t, true, ir.Namespace, ir.Spec.ParentRef.Name, component)

	result, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Errorf("completed teardown must not requeue, got %+v", result)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: svcName, Namespace: ir.Namespace}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Errorf("headless Service must be deleted on completion; get returned %v", err)
	}
	// Finalizer removed → the fake client (like the apiserver) finishes
	// the deletion.
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Errorf("IR must be gone after finalizer removal; get returned %v", err)
	}
	assertScaleDownGaugeSeries(t, false, ir.Namespace, ir.Spec.ParentRef.Name, component)
}

func TestTeardown_CleansMetricSeriesBeforeFinalizerRelease(t *testing.T) {
	ir := terminatingIR("llama-engine", "metric-order", 1, time.Now())
	ir.Status.InstanceStatuses = nil
	component := string(ir.Spec.Component)
	obsmetrics.SetScaleDownActivePods(ir.Namespace, ir.Spec.ParentRef.Name, component, 7)
	obsmetrics.SetScaleDownDeferredInstances(ir.Namespace, ir.Spec.ParentRef.Name, component, 3)
	assertScaleDownGaugeSeries(t, true, ir.Namespace, ir.Spec.ParentRef.Name, component)
	finalizerAttempted := false
	seriesPresentAtFinalizerWrite := false
	base := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				updated, ok := obj.(*v1beta1.InferenceReplica)
				if !ok || controllerutil.ContainsFinalizer(updated, TeardownFinalizer) {
					return cl.Update(ctx, obj, opts...)
				}
				finalizerAttempted = true
				seriesPresentAtFinalizerWrite =
					scaleDownGaugeSeriesExists(t, "ome_omenative_scale_down_active_pods", ir.Namespace, ir.Spec.ParentRef.Name, component) ||
						scaleDownGaugeSeriesExists(t, "ome_omenative_scale_down_deferred_instances", ir.Namespace, ir.Spec.ParentRef.Name, component)
				return errors.New("injected finalizer update failure")
			},
		}).
		Build()
	r := &Reconciler{Client: base, APIReader: base, Log: ctrl.Log.WithName("test"), Expectations: workloadtypes.NewExpectations(), InstanceStatusTarget: irstatus.EncodingDenseV1}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err == nil || !strings.Contains(err.Error(), "injected finalizer update failure") {
		t.Fatalf("reconcile error = %v", err)
	}
	if !finalizerAttempted {
		t.Fatal("test wiring: finalizer update was not attempted")
	}
	if seriesPresentAtFinalizerWrite {
		t.Fatal("scale-down metric series survived until the finalizer write")
	}
	assertScaleDownGaugeSeries(t, false, ir.Namespace, ir.Spec.ParentRef.Name, component)
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); err != nil {
		t.Fatalf("failed finalizer update must retain the IR: %v", err)
	}
}

func TestTeardown_DeadlineSchedulesExactWakeWithoutPollInterval(t *testing.T) {
	base := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	ir := terminatingIR("llama-engine", "deadline-wake", 1, base.Add(-10*time.Minute))
	ir.Status.InstanceStatuses = nil
	orphan := podForIR(ir, 3, "default", 0, false, false)
	r, _ := newReconciler(t, ir, orphan)
	r.Clock = clocktesting.NewFakeClock(base)
	r.ScaleDownRequeueInterval = 0
	withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)

	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 20*time.Minute+time.Nanosecond {
		t.Fatalf("result = %+v, want teardown deadline wake in 20m+1ns", result)
	}
}

func TestTeardown_DeadlineFoldsAheadOfLongPollInterval(t *testing.T) {
	base := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	ir := terminatingIR("llama-engine", "deadline-fold", 1, base.Add(-10*time.Minute))
	ir.Status.InstanceStatuses = nil
	orphan := podForIR(ir, 3, "default", 0, false, false)
	r, _ := newReconciler(t, ir, orphan)
	r.Clock = clocktesting.NewFakeClock(base)
	r.ScaleDownRequeueInterval = time.Hour
	withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)

	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 20*time.Minute+time.Nanosecond {
		t.Fatalf("result = %+v, want deadline to precede 1h poll", result)
	}
}

// TestTeardown_DeadlineExceeded_WarnsAndReleases pins the never-worse
// bound: past lifecycle.teardown.deadline with survivors, teardown
// warns TeardownDeadlineExceeded (naming them + the manual escape) and
// releases the finalizer to background GC — the pod itself is left
// alone.
func TestTeardown_DeadlineExceeded_WarnsAndReleases(t *testing.T) {
	base := time.Now()
	ir := terminatingIR("llama-engine", "prod", 1, base.Add(-time.Hour))
	orphan := podForIR(ir, 3, "default", 0, false, false)
	r, c := newReconciler(t, ir, orphan)
	r.Clock = clocktesting.NewFakeClock(base)
	withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if result.Requeue || result.RequeueAfter != 0 {
		t.Errorf("deadline release must return without requeue, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Errorf("finalizer must be released past the deadline (IR gone); get returned %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(orphan), &corev1.Pod{}); err != nil {
		t.Errorf("survivor pod is GC's problem after release, must not be touched: %v", err)
	}
	exceeded := eventsContaining(drainEvents(rec), ReasonTeardownDeadlineExceeded)
	if len(exceeded) != 1 {
		t.Fatalf("expected one TeardownDeadlineExceeded warning, got %v", exceeded)
	}
	for _, want := range []string{"selector:", "background GC", "manual escape"} {
		if !strings.Contains(exceeded[0], want) {
			t.Errorf("TeardownDeadlineExceeded message must contain %q; got %q", want, exceeded[0])
		}
	}
	if strings.Contains(exceeded[0], orphan.Name) {
		t.Errorf("TeardownDeadlineExceeded must omit Pod names: %q", exceeded[0])
	}
}

// TestTeardown_DeadlineExceeded_ReleasesFromEveryInstanceState walks the
// deadline release from every persisted (Phase, Operation) an Instance row
// can carry. The release is decided before the row is read at all — it is
// the owner's own deadline, not an Instance's — so each state must end the
// same way: the Warning, the finalizer released, and the row purged with
// the owner in one delete.
//
// Arrows: T-pending-teardown-deadline, T-ready-teardown-deadline, T-failed-teardown-deadline, T-create-teardown-deadline, T-surge-teardown-deadline, T-surgedrain-teardown-deadline, T-gangtarget-teardown-deadline, T-gangcleanup-teardown-deadline, T-inplace-teardown-deadline, T-drain-teardown-deadline, T-parked-teardown-deadline, T-restart-teardown-deadline, T-migrate-teardown-deadline, T-migratetarget-teardown-deadline, T-delete-teardown-deadline
func TestTeardown_DeadlineExceeded_ReleasesFromEveryInstanceState(t *testing.T) {
	op := func(opType v1beta1.InstanceOperationType, step string) *v1beta1.InstanceOperation {
		return &v1beta1.InstanceOperation{ID: "op-" + step, Type: opType, Step: step}
	}
	for _, tc := range []struct {
		state string
		phase v1beta1.OMENativeInstancePhase
		op    *v1beta1.InstanceOperation
	}{
		{state: "Pending", phase: v1beta1.OMENativeInstancePending},
		{state: "Ready", phase: v1beta1.OMENativeInstanceReady},
		{state: "Failed", phase: v1beta1.OMENativeInstanceFailed},
		{state: "Create/CreatePods", phase: v1beta1.OMENativeInstanceCreating, op: op(v1beta1.InstanceOperationCreate, "CreatePods")},
		{state: "Update/Surge", phase: v1beta1.OMENativeInstanceUpdating, op: op(v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepSurge)},
		{state: "Update/SurgeDrain", phase: v1beta1.OMENativeInstanceUpdating, op: op(v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepSurgeDrain)},
		{state: "Update/GangSurgeTarget", phase: v1beta1.OMENativeInstanceCreating, op: op(v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepGangSurgeTarget)},
		{state: "Update/GangSurgeTargetCleanup", phase: v1beta1.OMENativeInstanceCreating, op: op(v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepGangSurgeTargetCleanup)},
		{state: "Update/InPlace", phase: v1beta1.OMENativeInstanceUpdating, op: op(v1beta1.InstanceOperationUpdate, "InPlace")},
		{state: "Update/Drain", phase: v1beta1.OMENativeInstanceUpdating, op: op(v1beta1.InstanceOperationUpdate, "Drain")},
		{state: "Update/Parked", phase: v1beta1.OMENativeInstanceUpdating, op: op(v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepParked)},
		{state: "Restart/Drain", phase: v1beta1.OMENativeInstanceRestarting, op: op(v1beta1.InstanceOperationRestart, "Drain")},
		{state: "Migrate/CreateSurge", phase: v1beta1.OMENativeInstanceMigrating, op: op(v1beta1.InstanceOperationMigrate, "CreateSurge")},
		{state: "Migrate/SurgeTarget", phase: v1beta1.OMENativeInstanceCreating, op: op(v1beta1.InstanceOperationMigrate, "CreateSurge")},
		{state: "Delete/Drain", phase: v1beta1.OMENativeInstanceDeleting, op: op(v1beta1.InstanceOperationDelete, "Drain")},
	} {
		t.Run(tc.state, func(t *testing.T) {
			base := time.Now()
			ir := terminatingIR("llama-engine", "prod", 1, base.Add(-time.Hour))
			ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: tc.phase, Operation: tc.op},
			}
			survivor := podForIR(ir, 0, "default", 0, false, false)
			r, c := newReconciler(t, ir, survivor)
			r.Clock = clocktesting.NewFakeClock(base)
			withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)
			rec := record.NewFakeRecorder(32)
			r.Recorder = rec

			if _, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
			}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
				t.Errorf("owner and its %s row must be purged past the deadline; get returned %v", tc.state, err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(survivor), &corev1.Pod{}); err != nil {
				t.Errorf("survivor pod is background GC's problem after release, must not be touched: %v", err)
			}
			if got := eventsContaining(drainEvents(rec), ReasonTeardownDeadlineExceeded); len(got) != 1 {
				t.Errorf("expected one TeardownDeadlineExceeded warning, got %v", got)
			}
		})
	}
}

// TestTeardown_DeadlinePrecedesResourceObservationErrors proves the absolute
// deadline remains an escape hatch when authoritative resource observation is
// degraded. Pod observation contributes only a bounded diagnostic, and the
// PodGroup inventory is not consulted before the finalizer is released.
func TestTeardown_DeadlinePrecedesResourceObservationErrors(t *testing.T) {
	base := time.Now()
	ir := terminatingIR("llama-engine", "deadline-errors", 1, base.Add(-time.Hour))
	ir.Spec.ParentRef.Name = "deadline-parent"
	orphan := podForIR(ir, 3, "default", 0, false, false)
	pg := ownedPodGroupForIR(ir, "deadline-owned", 3)
	r, c := newReconciler(t, ir, orphan, pg)
	reader := &teardownListReader{
		Reader:        c,
		podError:      errors.New("injected Pod list failure"),
		podGroupError: errors.New("injected PodGroup list failure"),
	}
	r.APIReader = reader
	r.GangSchedulingAvailable = true
	r.Clock = clocktesting.NewFakeClock(base)
	withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)
	component := string(ir.Spec.Component)
	obsmetrics.SetScaleDownActivePods(ir.Namespace, ir.Spec.ParentRef.Name, component, 11)
	obsmetrics.SetScaleDownDeferredInstances(ir.Namespace, ir.Spec.ParentRef.Name, component, 5)
	assertScaleDownGaugeSeries(t, true, ir.Namespace, ir.Spec.ParentRef.Name, component)

	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)})
	if err != nil {
		t.Fatalf("deadline reconcile: %v", err)
	}
	if !result.IsZero() {
		t.Fatalf("deadline release must not requeue, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Fatalf("deadline must release the finalizer despite list failures: %v", err)
	}
	if reader.podLists != 1 || reader.podGroupLists != 0 {
		t.Fatalf("deadline list calls: pods=%d PodGroups=%d, want one best-effort Pod list and no PodGroup list",
			reader.podLists, reader.podGroupLists)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(orphan), &corev1.Pod{}); err != nil {
		t.Errorf("deadline path must leave surviving Pod to background GC: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), &schedulingv1alpha1.PodGroup{}); err != nil {
		t.Errorf("deadline path must leave surviving PodGroup to background GC: %v", err)
	}
	assertScaleDownGaugeSeries(t, false, ir.Namespace, ir.Spec.ParentRef.Name, component)
}

// recordedPodDelete captures one pod Delete RPC's grace period.
type recordedPodDelete struct {
	name  string
	grace *int64
}

// TestTeardown_ForceDeleteEscalation_UnwedgesDeadNodePod proves the
// dead-node force-delete pairing works under Teardown: a pod wedged
// Terminating on a node whose Node object is gone, with lifecycle.forceDelete
// configured, is grace-0 force-deleted during the teardown Delete
// pass; the audit ledger lands on the IR (parent ISVC gone — ledger
// owner falls back to the IR) and teardown completes.
func TestTeardown_ForceDeleteEscalation_UnwedgesDeadNodePod(t *testing.T) {
	base := time.Now()
	ir := terminatingIR("llama-engine", "prod", 1, base.Add(-time.Minute))
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceDeleting},
	}
	wedged := podForIR(ir, 0, "default", 0, false, false)
	wedged.UID = types.UID("wedged-pod-uid")
	wedged.Spec.NodeName = "dead-node" // no Node object seeded → evidenceNodeGone

	// The fake client cannot store DeletionTimestamp without finalizers,
	// so present the Terminating view via a List interceptor: the stored
	// pod is deletable, the listed view is 10m overdue.
	wedgedDT := metav1.NewTime(base.Add(-10 * time.Minute))
	var deletes []recordedPodDelete
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir, wedged).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := cl.List(ctx, list, opts...); err != nil {
					return err
				}
				if pl, ok := list.(*corev1.PodList); ok {
					for i := range pl.Items {
						if pl.Items[i].Name == wedged.Name {
							pl.Items[i].DeletionTimestamp = &wedgedDT
						}
					}
				}
				return nil
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					do := &client.DeleteOptions{}
					for _, o := range opts {
						o.ApplyToDelete(do)
					}
					deletes = append(deletes, recordedPodDelete{name: obj.GetName(), grace: do.GracePeriodSeconds})
				}
				return cl.Delete(ctx, obj, opts...)
			},
		}).
		Build()
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Log:                  ctrl.Log.WithName("test"),
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
		Clock:                clocktesting.NewFakeClock(base),
	}
	withLifecycleConfig(r, `{"forceDelete":{"overdueSlack":"2m","nodeUnreachableThreshold":"5m"}}`)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec

	// The admission pass commits the Delete operation and, with the
	// evidence already actionable, the Component-wide sweep force-deletes
	// the wedged pod in the same pass.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("admission Reconcile: %v", err)
	}

	// The escalation must have grace-0 force-deleted the wedged pod.
	var forced *recordedPodDelete
	for i := range deletes {
		if deletes[i].name == wedged.Name && deletes[i].grace != nil && *deletes[i].grace == 0 {
			forced = &deletes[i]
		}
	}
	if forced == nil {
		t.Fatalf("expected a grace-0 force-delete of %s during teardown; recorded deletes=%+v", wedged.Name, deletes)
	}
	if got := eventsContaining(drainEvents(rec), string(workloadtypes.EventReasonPodForceDeleted)); len(got) != 1 {
		t.Errorf("expected one PodForceDeleted warning, got %v", got)
	}

	// Ledger owner fell back to the IR (parent NotFound → nil).
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, ir)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	foundForceDelete := false
	for _, e := range ledger.Entries {
		if e.Reason == audit.ReasonForceDelete && e.RequestUUID == string(wedged.UID) {
			foundForceDelete = true
		}
	}
	if !foundForceDelete {
		t.Errorf("force-delete audit entry must land on the IR-owned ledger; entries=%+v", ledger.Entries)
	}
	cms := &corev1.ConfigMapList{}
	if err := c.List(context.Background(), cms, client.InNamespace(ir.Namespace)); err != nil {
		t.Fatalf("list configmaps: %v", err)
	}
	irOwnedLedger := false
	for _, cm := range cms.Items {
		for _, ref := range cm.OwnerReferences {
			if ref.Kind == "InferenceReplica" && ref.Name == ir.Name {
				irOwnedLedger = true
			}
		}
	}
	if !irOwnedLedger {
		t.Errorf("ledger ConfigMap must be owned by the IR when the parent is gone")
	}

	// The next authoritative pass observes the Pod absent and commits
	// InstanceStatus removal. Finalizer completion follows from the next
	// authoritative snapshot.
	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	if err != nil {
		t.Fatalf("status removal Reconcile: %v", err)
	}
	if !result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("status removal must requeue before finalizer completion, got %+v", result)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); err != nil {
		t.Fatalf("status removal pass lifted the finalizer: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	}); err != nil {
		t.Fatalf("completion Reconcile: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{}); !apierrors.IsNotFound(err) {
		t.Errorf("teardown must complete once the wedge is escalated; get returned %v", err)
	}
}

// terminatingSliceIR is optedInIR stamped Terminating with the teardown
// finalizer and no Instance left, DeletionTimestamp at dt.
func terminatingSliceIR(dt time.Time) *v1beta1.InferenceReplica {
	ir := optedInIR("llama-engine", "prod", 1)
	ts := metav1.NewTime(dt)
	ir.DeletionTimestamp = &ts
	ir.Finalizers = []string{TeardownFinalizer}
	return ir
}

// irGone reports whether ir's deletion finished.
func irGone(t *testing.T, c client.Client, ir *v1beta1.InferenceReplica) bool {
	t.Helper()
	err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), &v1beta1.InferenceReplica{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("get IR: %v", err)
	}
	return apierrors.IsNotFound(err)
}

// TestTeardown_TPUSlices_HoldTheFinalizerUntilReleased pins the slice
// completion gate: once the workload is gone the owned slices are
// released, and the finalizer holds, with a TeardownBlocked warning
// naming them, until a live read finds none.
func TestTeardown_TPUSlices_HoldTheFinalizerUntilReleased(t *testing.T) {
	const sliceHold = "example.com/hold"
	ctx := context.Background()
	ir := terminatingSliceIR(time.Now())
	r, c := newSliceReconciler(t, ir)
	rec := record.NewFakeRecorder(32)
	r.Recorder = rec
	name := seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)
	slice := getSlice(t, c, name)
	slice.SetFinalizers([]string{sliceHold})
	if err := c.Update(ctx, slice); err != nil {
		t.Fatalf("hold the slice: %v", err)
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}

	for pass := 0; pass < 2; pass++ {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if irGone(t, c, ir) {
			t.Fatalf("pass %d lifted the finalizer while an owned slice remains", pass)
		}
	}
	if slice = getSlice(t, c, name); slice == nil || slice.GetDeletionTimestamp() == nil {
		t.Fatalf("the owned slice must be released; got %v", slice)
	}
	blocked := eventsContaining(drainEvents(rec), ReasonTeardownBlocked)
	if len(blocked) == 0 {
		t.Fatal("a teardown held by its slices must warn TeardownBlocked")
	}
	for _, want := range []string{"owned TPU slices are being released", sliceprovision.LabelOwnerUID + "=" + string(ir.UID)} {
		if !strings.Contains(blocked[0], want) {
			t.Errorf("TeardownBlocked message must contain %q; got %q", want, blocked[0])
		}
	}

	slice.SetFinalizers(nil)
	if err := c.Update(ctx, slice); err != nil {
		t.Fatalf("finish the slice's deletion: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("completion pass: %v", err)
	}
	if !irGone(t, c, ir) {
		t.Fatal("the finalizer must lift once no owned slice remains")
	}
}

// TestTeardown_TPUSlices_OutliveTheirPods pins the teardown order: an
// Instance's slice is released only once the Instance's pod is gone.
func TestTeardown_TPUSlices_OutliveTheirPods(t *testing.T) {
	const podHold = "example.com/hold"
	ctx := context.Background()
	ir := terminatingSliceIR(time.Now())
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1},
	}
	r, c := newSliceReconciler(t, ir)
	name := seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)
	pod := podForIR(ir, 0, string(v1beta1.RunnerNameDefault), 0, true, true)
	pod.Spec.NodeSelector = map[string]string{sliceKeySlice: name}
	pod.Finalizers = []string{podHold}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("create pod: %v", err)
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}
	reconcile := func(stage string, pass int) {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("%s pass %d: %v", stage, pass, err)
		}
	}

	for pass := 0; pass < 10 && pod.DeletionTimestamp == nil; pass++ {
		reconcile("teardown", pass)
		if err := c.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
			t.Fatalf("get pod: %v", err)
		}
	}
	if pod.DeletionTimestamp == nil {
		t.Fatal("teardown must delete the pod")
	}
	for pass := 0; pass < 3; pass++ {
		reconcile("terminating", pass)
	}
	if getSlice(t, c, name) == nil {
		t.Fatal("a slice must outlive the pod confined to it")
	}
	if irGone(t, c, ir) {
		t.Fatal("the finalizer must hold while the pod terminates")
	}

	pod.Finalizers = nil
	if err := c.Update(ctx, pod); err != nil {
		t.Fatalf("release the pod: %v", err)
	}
	for pass := 0; pass < 10 && !irGone(t, c, ir); pass++ {
		reconcile("release", pass)
	}
	if !irGone(t, c, ir) {
		t.Fatal("teardown must complete once the pod is gone")
	}
	if got := sliceNames(t, c); len(got) != 0 {
		t.Fatalf("slices %v survive the teardown", got)
	}
}

// TestTeardown_TPUSlices_ReleaseIsConfirmedAPassLater pins the passes a
// teardown takes: a slice's release is confirmed by a later live read, so
// an owner holding a slice, opted in or not, completes one pass after an
// owner holding none.
func TestTeardown_TPUSlices_ReleaseIsConfirmedAPassLater(t *testing.T) {
	for _, tc := range []struct {
		name       string
		optedIn    bool
		holds      bool
		wantPasses int
	}{
		{name: "opted in, holding none", optedIn: true, wantPasses: 1},
		{name: "opted in, holding a slice", optedIn: true, holds: true, wantPasses: 2},
		{name: "opted out, holding a slice", holds: true, wantPasses: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ir := terminatingSliceIR(time.Now())
			if !tc.optedIn {
				ir.Spec.Runners[0].Template.Annotations = nil
			}
			r, c := newSliceReconciler(t, ir)
			if tc.holds {
				seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)
			}
			for pass := 1; pass <= tc.wantPasses; pass++ {
				if irGone(t, c, ir) {
					t.Fatalf("teardown completed in %d pass(es), want %d", pass-1, tc.wantPasses)
				}
				if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
					t.Fatalf("pass %d: %v", pass, err)
				}
			}
			if !irGone(t, c, ir) {
				t.Fatalf("teardown must complete in %d pass(es)", tc.wantPasses)
			}
			if got := sliceNames(t, c); len(got) != 0 {
				t.Fatalf("slices %v survive the teardown", got)
			}
		})
	}
}

// TestTeardown_TPUSlices_DeadlineReleasesSlicesUnderSurvivors pins the
// deadline release: past lifecycle.teardown.deadline the owned slices are
// released with the finalizer, a surviving pod's included, and a failed
// release is reported without keeping the finalizer.
func TestTeardown_TPUSlices_DeadlineReleasesSlicesUnderSurvivors(t *testing.T) {
	for _, tc := range []struct {
		name         string
		failRelease  bool
		wantExceeded int
	}{
		{name: "released", wantExceeded: 1},
		{name: "release fails", failRelease: true, wantExceeded: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			base := time.Now()
			ir := terminatingSliceIR(base.Add(-time.Hour))
			r, c := newSliceReconciler(t, ir)
			r.Clock = clocktesting.NewFakeClock(base)
			withLifecycleConfig(r, `{"teardown":{"deadline":"30m"}}`)
			rec := record.NewFakeRecorder(32)
			r.Recorder = rec
			name := seedSlice(t, r, c, ir, sliceprovision.Slot{Instance: 0}, sliceStateReady)
			survivor := podForIR(ir, 0, string(v1beta1.RunnerNameDefault), 0, true, true)
			survivor.Spec.NodeSelector = map[string]string{sliceKeySlice: name}
			if err := c.Create(ctx, survivor); err != nil {
				t.Fatalf("create pod: %v", err)
			}
			if tc.failRelease {
				r.Client = interceptor.NewClient(c, interceptor.Funcs{
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if _, ok := obj.(*unstructured.Unstructured); ok {
							return errors.New("injected slice delete failure")
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
			}

			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if !irGone(t, c, ir) {
				t.Fatal("the finalizer must lift past the deadline")
			}
			if released := getSlice(t, c, name) == nil; released == tc.failRelease {
				t.Fatalf("slice released = %v, want %v", released, !tc.failRelease)
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(survivor), &corev1.Pod{}); err != nil {
				t.Fatalf("the surviving pod is background GC's, must not be touched: %v", err)
			}
			exceeded := eventsContaining(drainEvents(rec), ReasonTeardownDeadlineExceeded)
			if len(exceeded) != tc.wantExceeded {
				t.Fatalf("TeardownDeadlineExceeded warnings = %v, want %d", exceeded, tc.wantExceeded)
			}
			if tc.failRelease {
				failed := eventsContaining(exceeded, "releasing owned TPU slices failed")
				if len(failed) != 1 || !strings.Contains(failed[0], "injected slice delete failure") ||
					!strings.Contains(failed[0], sliceprovision.LabelOwnerUID+"="+string(ir.UID)) {
					t.Fatalf("the failed release must be reported with its error and the slices' selector; got %v", exceeded)
				}
			}
		})
	}
}

// Workers use the replica's grace period when the leader is gone.

// TestTeardown_LeaderGone_WorkersTakeTheReplicasGrace: a service whose one
// gang has a leader and three workers is deleted. The leader's pod is gone
// already, and the three workers are still terminating with the 480 s they
// were deleted with, so they hold the owner's finalizer.
//
// With lifecycle.leaderGoneGracePeriod at 30 s on the replica, the teardown
// pass sends each worker one more delete with 30 s under the pod's UID, and
// says so in one event. With the field unset it sends no such delete and no
// such event.
func TestTeardown_LeaderGone_WorkersTakeTheReplicasGrace(t *testing.T) {
	cases := []struct {
		name      string
		grace     time.Duration
		shortened bool
	}{
		{name: "the field at 30 s", grace: 30 * time.Second, shortened: true},
		{name: "the field unset"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := time.Now()
			ir, objs, workers := deletedGangWithoutItsLeader(base, tc.grace)
			r, stored := newReconciler(t, objs...)
			var shortened []string
			c := watchingShorterGraceDeletes(t, stored, &shortened)
			r.Client, r.APIReader = c, c
			r.Clock = clocktesting.NewFakeClock(base)
			withLifecycleConfig(r, `{}`)
			rec := record.NewFakeRecorder(32)
			r.Recorder = rec

			if _, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
			}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			said := eventsContaining(drainEvents(rec), string(workloadtypes.EventReasonLeaderGoneGraceShortened))
			if tc.shortened {
				checkWorkersTookTheGrace(t, shortened, said, workers)
				return
			}
			if len(shortened)+len(said) != 0 {
				t.Fatalf("with the field unset every worker keeps its 480 s: shorter-grace deletes %v, events %v", shortened, said)
			}
		})
	}
}

// deletedGangWithoutItsLeader is the replica of a deleted service with one
// gang of a leader and three workers, as a teardown pass finds it 5 s after
// the pods were deleted: the leader's pod is gone, and each worker is still
// terminating with its own 480 s. A grace above zero is set as the replica's
// lifecycle.leaderGoneGracePeriod. It returns the replica, the objects to
// seed and the workers' names.
//
// A finalizer keeps each worker in the fake client, as a kubelet that is
// still stopping containers keeps it on a cluster. The workers' node
// exists: a pod on a node whose Node object is gone is freed at once by
// another rule, before this one reads it.
func deletedGangWithoutItsLeader(base time.Time, grace time.Duration) (*v1beta1.InferenceReplica, []client.Object, []string) {
	ir := terminatingIR("llama-engine", "prod", 1, base.Add(-time.Minute))
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		TerminationGracePeriodSeconds: ptr.To(int64(480)),
		Containers:                    []corev1.Container{{Name: "ome-container", Image: "registry.example.com/runtime:v1"}},
	}}
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
		{Name: v1beta1.RunnerNameWorker, Size: 3, Template: template},
	}
	if grace > 0 {
		setLeaderGoneGrace(ir, grace)
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceDeleting},
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		}},
	}
	deletionTime := metav1.NewTime(base.Add(475 * time.Second))
	objs := []client.Object{ir, node}
	var workers []string
	for ordinal := int32(0); ordinal < 3; ordinal++ {
		pod := podForIR(ir, 0, "worker", ordinal, false, false)
		pod.Spec.NodeName = node.Name
		pod.Spec.TerminationGracePeriodSeconds = ptr.To(int64(480))
		pod.DeletionTimestamp = &deletionTime
		pod.DeletionGracePeriodSeconds = ptr.To(int64(480))
		pod.Finalizers = []string{"test.ome.io/hold"}
		objs = append(objs, pod)
		workers = append(workers, pod.Name)
	}
	return ir, objs, workers
}

// watchingShorterGraceDeletes wraps the client so that every pod delete
// that names a grace is noted in shortened. Such a delete must name 30 s
// and carry the pod's UID.
func watchingShorterGraceDeletes(t *testing.T, stored client.Client, shortened *[]string) client.WithWatch {
	t.Helper()
	return interceptor.NewClient(stored.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			do := &client.DeleteOptions{}
			for _, o := range opts {
				o.ApplyToDelete(do)
			}
			if _, isPod := obj.(*corev1.Pod); isPod && do.GracePeriodSeconds != nil {
				if *do.GracePeriodSeconds != 30 {
					t.Errorf("pod %s is deleted with a grace of %d s, want 30 s", obj.GetName(), *do.GracePeriodSeconds)
				}
				if do.Preconditions == nil || do.Preconditions.UID == nil || *do.Preconditions.UID != obj.GetUID() {
					t.Errorf("the shorter-grace delete of pod %s must carry the pod's UID", obj.GetName())
				}
				*shortened = append(*shortened, obj.GetName())
			}
			return cl.Delete(ctx, obj, opts...)
		},
	})
}

// checkWorkersTookTheGrace reads that each worker got one shorter-grace
// delete, and that one event names the three, both graces and the field.
func checkWorkersTookTheGrace(t *testing.T, shortened, said, workers []string) {
	t.Helper()
	slices.Sort(shortened)
	if !slices.Equal(shortened, workers) {
		t.Fatalf("shorter-grace deletes went to %v, want one for each of %v", shortened, workers)
	}
	if len(said) != 1 {
		t.Fatalf("events = %v, want one that names the three workers", said)
	}
	for _, want := range append([]string{"from 480s to 30s", "lifecycle.leaderGoneGracePeriod"}, workers...) {
		if !strings.Contains(said[0], want) {
			t.Errorf("the event must say %q, got %q", want, said[0])
		}
	}
}
