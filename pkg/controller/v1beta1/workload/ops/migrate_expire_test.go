// Tests for the migration deadline consumer (ExpireMigrations): the
// record's Deadline — not the instance-op deadline — bounds a Manual
// migration; expiry closes the record, unpins the pair, restores the
// source phase from observation, and leaves the surge to the ordinary
// scale-down batch pipeline. Reuses the entry-lifecycle harness
// (migFixture) with an injected fake clock.

package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// expire runs one ExpireMigrations pass the way the dispatcher would
// and returns how many records reached a terminal phase.
func (f *migFixture) expire(t *testing.T) int {
	t.Helper()
	n, err := ExpireMigrations(context.Background(), f.deps(), f.input(t), f.plan)
	if err != nil {
		t.Fatalf("ExpireMigrations: %v", err)
	}
	return n
}

// TestMigrateExpiry_GangWedgeRegression verifies that an unschedulable
// three-Pod surge expires at its deadline. Expiry marks the record Failed,
// clears both operations, restores the source from live observation, leaves
// the unpinned surge to scale-down, frees migration capacity, and permits a
// subsequent migration.
func TestMigrateExpiry_GangWedgeRegression(t *testing.T) {
	f := newGangMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-wedge"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-b", clk.Now().Add(30*time.Minute)),
	}

	// Pass 1: allocation + pair stamps (gang PodGroup requeue);
	// pass 2: surge gang pods render; pass 3: still waiting. NO react —
	// the surge gang never becomes ready (unschedulable).
	for i := 0; i < 3; i++ {
		done, accepted := f.pass(t, uuid)
		if done || !accepted {
			t.Fatalf("pass %d: got done=%v accepted=%v, want in-flight", i+1, done, accepted)
		}
	}
	if rec := f.record(t, uuid); rec.Phase != workload.MigrationPhaseSurgePending {
		t.Fatalf("wedge setup: record phase = %s, want SurgePending", rec.Phase)
	}
	src := findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceMigrating || src.Operation == nil {
		t.Fatalf("wedge setup: source must be pinned Migrating; got %+v", src)
	}
	surge := findInstanceStatusOnIRForFixture(t, f, 1)
	if surge == nil || surge.Phase != v1beta1.OMENativeInstanceCreating || surge.Operation == nil {
		t.Fatalf("wedge setup: surge must be pinned Creating; got %+v", surge)
	}

	// Before the deadline: never a premature expiry.
	if n := f.expire(t); n != 0 {
		t.Fatalf("expiry before deadline: got %d, want 0", n)
	}

	clk.Step(30*time.Minute + time.Second)
	if n := f.expire(t); n != 1 {
		t.Fatalf("expiry past deadline: got %d, want 1", n)
	}

	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil {
		t.Fatalf("record must close Failed with CompletedAt; got %+v", *rec)
	}
	wantBlocker := "deadline exceeded in phase SurgePending: 0 of 3 replacement pods Available; " +
		"waiting on pods llama-70b-engine-1-leader-0, llama-70b-engine-1-worker-0, llama-70b-engine-1-worker-1 to be Ready"
	if rec.Message != wantBlocker {
		t.Errorf("record Message must name the SurgePending blocker with its waiting pods; got %q, want %q", rec.Message, wantBlocker)
	}
	// Source: op cleared, phase restored from observation (its 3 pods
	// are live + runtime-ready — it served throughout the wedge).
	src = findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceReady || src.Operation != nil {
		t.Fatalf("source must be restored to Ready with the op cleared; got %+v", src)
	}
	// Surge: op cleared but the status slot KEPT (unpinned extra).
	surge = findInstanceStatusOnIRForFixture(t, f, 1)
	if surge == nil || surge.Phase != v1beta1.OMENativeInstanceCreating || surge.Operation != nil {
		t.Fatalf("surge must keep its slot with the op cleared; got %+v", surge)
	}
	// Ledger mirrors the terminal Failed row.
	ledger, err := audit.LoadLedgerForOwner(context.Background(), f.c, f.isvc)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if !ledger.HasCompletedOrFailedRequest(uuid) {
		t.Errorf("ledger must mirror the terminal Failed row")
	}
	// Idempotent: the terminal record is never re-expired.
	if n := f.expire(t); n != 0 {
		t.Fatalf("re-expiry of a terminal record: got %d, want 0", n)
	}

	// The unpinned surge is an ordinary extra for the dispatcher's
	// step-1 scale-down — tear it down through the batch
	// pipeline (no bespoke teardown).
	deleted := false
	for i := 0; i < 8 && !deleted; i++ {
		deleted = f.deleteExtraBatch(t, 1)
		f.react(t)
	}
	if !deleted {
		t.Fatalf("surge scale-down batch did not converge")
	}
	for _, pod := range f.listPods(t) {
		if pod.Labels[query.LabelInstanceIdx] == "1" {
			t.Errorf("surge pod %s must be torn down", pod.Name)
		}
	}
	if s := findInstanceStatusOnIRForFixture(t, f, 1); s != nil {
		t.Errorf("surge InstanceStatus must be removed by the scale-down batch; got %+v", s)
	}

	// Capacity slot freed structurally (terminal records don't count).
	if ok, reason := audit.ValidateCapacity(fixtureMigrationAudit(), f.records, "mig-retry", clk.Now()); !ok {
		t.Fatalf("capacity must be free after expiry: %s", reason)
	}

	// A fresh migration on the restored source is accepted and
	// completes end-to-end.
	f.records = append(f.records,
		mkMigRecordWithDeadline("mig-retry", 0, "node-b", clk.Now().Add(30*time.Minute)))
	done, accepted := f.pass(t, "mig-retry")
	if done || !accepted {
		t.Fatalf("retry migration must be accepted: done=%v accepted=%v record=%+v",
			done, accepted, *f.record(t, "mig-retry"))
	}
	f.react(t)
	f.drive(t, "mig-retry", 12)
	if rec := f.record(t, "mig-retry"); rec.Phase != workload.MigrationPhaseCompleted {
		t.Fatalf("retry migration must complete; got %+v", *rec)
	}
}

// TestMigrateExpiry_NoPrematureExpiry_CompletesBeforeDeadline is the
// companion: an in-flight migration whose surge is merely slow is left
// alone right up to the Deadline and completes normally once the surge
// comes up.
func TestMigrateExpiry_NoPrematureExpiry_CompletesBeforeDeadline(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-slow"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}

	if done, accepted := f.pass(t, uuid); done || !accepted {
		t.Fatalf("pass 1: got done=%v accepted=%v, want in-flight", done, accepted)
	}

	// One second shy of the deadline: no expiry.
	clk.Step(30*time.Minute - time.Second)
	if n := f.expire(t); n != 0 {
		t.Fatalf("expiry before deadline: got %d, want 0", n)
	}
	if rec := f.record(t, uuid); rec.Phase.Terminal() {
		t.Fatalf("record must stay non-terminal before deadline; got %+v", *rec)
	}
	if src := findInstanceStatusOnIRForFixture(t, f, 0); src == nil || src.Operation == nil {
		t.Fatalf("in-flight pair must stay pinned before deadline; got %+v", src)
	}

	// The surge comes up — the migration completes normally.
	f.react(t)
	f.drive(t, uuid, 10)
	if rec := f.record(t, uuid); rec.Phase != workload.MigrationPhaseCompleted {
		t.Fatalf("slow migration must complete; got %+v", *rec)
	}
}

// TestMigrateExpiry_SourcePodsDead_SourceFailed pins the
// observation-not-stamp rule for the unhealthy direction: when the
// source pods are NOT runtime-ready at expiry, the source goes Failed
// (with a LastFailure) so its own escalation machinery takes over —
// never a blind Ready restore.
func TestMigrateExpiry_SourcePodsDead_SourceFailed(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-deadsource"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	if done, accepted := f.pass(t, uuid); done || !accepted {
		t.Fatalf("pass 1: got done=%v accepted=%v, want in-flight", done, accepted)
	}

	// The source pod dies while the surge is wedged.
	srcPod := &corev1.Pod{}
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	for i := range srcPod.Status.Conditions {
		if srcPod.Status.Conditions[i].Type == corev1.ContainersReady {
			srcPod.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	if err := f.c.Status().Update(context.Background(), srcPod); err != nil {
		t.Fatalf("mark source pod unready: %v", err)
	}
	// A drain key that landed before the pod died: a Failed-observed
	// source must be un-drained too, so a later recovery serves.
	if err := podreadiness.MarkPodNotServing(context.Background(), f.c, f.c, srcPod, podreadiness.WriterMigrateSourceDrain, uuid); err != nil {
		t.Fatalf("seed drain key: %v", err)
	}

	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 1 {
		t.Fatalf("expiry: got %d, want 1", n)
	}
	if rec := f.record(t, uuid); rec.Phase != workload.MigrationPhaseFailed {
		t.Fatalf("record must close Failed; got %+v", *rec)
	}
	src := findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceFailed || src.Operation != nil {
		t.Fatalf("dead source must restore to Failed with the op cleared; got %+v", src)
	}
	if src.LastFailure == nil || src.LastFailure.Reason != "MigrationExpired" || src.LastFailure.Message != "migration expired; source pods unhealthy" {
		t.Errorf("source LastFailure must name the unhealthy observation; got %+v", src.LastFailure)
	}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("re-get source pod: %v", err)
	}
	if podreadiness.ContainsNotReadyKey(srcPod, podreadiness.Message{UserAgent: podreadiness.WriterMigrateSourceDrain, Key: uuid}) {
		t.Errorf("expiry must remove the drain key from a Failed-observed source too; conditions=%+v", srcPod.Status.Conditions)
	}
}

// TestMigrateExpiry_CrashWindow_DrainKeysAppliedAtSurgeReady_UnDrained
// pins the SurgeReady→Draining crash window: the drive applied the
// source-drain keys but died before the record's Draining advance, so
// the record still reads SurgeReady while every source pod carries
// serving=False. Expiry must un-drain regardless — the fix keys on
// LIVE POD STATE, not the record's phase (a phase-gated un-drain would
// miss exactly this window).
func TestMigrateExpiry_CrashWindow_DrainKeysAppliedAtSurgeReady_UnDrained(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-crashdrain"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	// The real machinery applies the drain keys (drive to Draining),
	// then the record rewinds to SurgeReady — reconstructing the crash
	// window between the MarkPodNotServing loop and the record write.
	driveToDrainingDrainIncomplete(t, f, uuid)
	f.record(t, uuid).Phase = workload.MigrationPhaseSurgeReady

	drainKey := podreadiness.Message{UserAgent: podreadiness.WriterMigrateSourceDrain, Key: uuid}
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	srcPod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	if !podreadiness.ContainsNotReadyKey(srcPod, drainKey) {
		t.Fatalf("setup: drain key must be applied; conditions=%+v", srcPod.Status.Conditions)
	}

	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 1 {
		t.Fatalf("expiry: got %d, want 1", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || !strings.Contains(rec.Message, "SurgeReady") {
		t.Fatalf("record must close Failed with the SurgeReady blocker; got %+v", *rec)
	}
	src := findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceReady || src.Operation != nil {
		t.Fatalf("source must restore to Ready; got %+v", src)
	}
	srcPod = &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("re-get source pod: %v", err)
	}
	if podreadiness.ContainsNotReadyKey(srcPod, drainKey) || !podreadiness.IsServing(srcPod) {
		t.Fatalf("mid-loop-crash source must be un-drained despite the record never reaching Draining; conditions=%+v",
			srcPod.Status.Conditions)
	}
}

// TestMigrateExpiry_SurgeReadyButNotInRotation_Expires pins the
// parked-forever strand: a Draining record whose source is fully
// drained but whose surge fell out of rotation. The drive blocks at
// its rotation gate every pass; tailReady shares the drive's exact
// gates (surgeTailGatesPassed), so this state expires. A weaker tail
// check (surge ContainersReady + source drained only) would defer
// expiry every pass too and leave the record non-terminal past its
// deadline forever.
func TestMigrateExpiry_SurgeReadyButNotInRotation_Expires(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-parked"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	// Settle the drain: the source endpoint leaves rotation.
	f.react(t)

	// The surge falls out of rotation (its endpoint goes unready —
	// e.g. slice reprogramming) while the record is Draining.
	surgePodName := query.PodName(f.isvc.Name, f.component, 1, "default", 0)
	surgePod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: surgePodName}, surgePod); err != nil {
		t.Fatalf("get surge pod: %v", err)
	}
	surgeSvc := query.PerRevisionServiceName(f.isvc.Name, f.component, surgePod.Labels[query.LabelRevisionHash])
	slice := &discoveryv1.EndpointSlice{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: surgeSvc + "-slice"}, slice); err != nil {
		t.Fatalf("get surge slice: %v", err)
	}
	notReady := false
	for i := range slice.Endpoints {
		slice.Endpoints[i].Conditions.Ready = &notReady
	}
	if err := f.c.Update(context.Background(), slice); err != nil {
		t.Fatalf("knock surge out of rotation: %v", err)
	}

	clk.Step(31 * time.Minute)

	// The drive cannot finish the tail — it blocks at its rotation gate.
	done, accepted := f.pass(t, uuid)
	if done || !accepted {
		t.Fatalf("drive must block at the rotation gate: done=%v accepted=%v", done, accepted)
	}

	// The record expires because tailReady fails the same rotation gate;
	// a weaker tail check would return n=0 here, every pass, forever.
	if n := f.expire(t); n != 1 {
		t.Fatalf("ready-but-not-in-rotation surge past deadline must expire: got %d, want 0-fix-regression", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil {
		t.Fatalf("record must close Failed; got %+v", *rec)
	}
	// The drained source is un-drained and restored to Ready.
	src := findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceReady || src.Operation != nil {
		t.Fatalf("source must restore to Ready; got %+v", src)
	}
	srcPod := &corev1.Pod{}
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	if !podreadiness.IsServing(srcPod) {
		t.Fatalf("expired source must be serving again; conditions=%+v", srcPod.Status.Conditions)
	}
}

// TestMigrateExpiry_MirrorPersistFails_RetriesUntilTerminal pins the
// hard-mirror rule (the resurrection chain's first link): when the
// terminal ledger mirror cannot persist, the expiry pass ERRORS BEFORE
// the record's terminal write — the record stays non-terminal and the
// next pass re-runs the idempotent steps until the mirror lands. A
// best-effort mirror would close the record terminal with no ledger
// row; after the 1h status trim, the upgrade import would re-synthesize
// the UUID from its Started row as fresh Accepted work.
func TestMigrateExpiry_MirrorPersistFails_RetriesUntilTerminal(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-mirrorfail"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	// Pass 1 allocates + persists the Started ledger row (CM exists).
	if done, accepted := f.pass(t, uuid); done || !accepted {
		t.Fatalf("pass 1: got done=%v accepted=%v, want in-flight", done, accepted)
	}

	// Every ConfigMap write conflicts while failMirror holds.
	failMirror := true
	f.c = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && failMirror {
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("simulated conflict"))
			}
			return c.Update(ctx, obj, opts...)
		},
	})

	clk.Step(31 * time.Minute)

	// Expiry attempt with the failing mirror: hard error, record left
	// non-terminal, no terminal ledger row, no terminal record write.
	n, err := ExpireMigrations(context.Background(), f.deps(), f.input(t), f.plan)
	if err == nil {
		t.Fatalf("mirror persist failure must abort the expiry pass with an error")
	}
	if n != 0 {
		t.Fatalf("no record may go terminal while the mirror cannot land; got %d", n)
	}
	if rec := f.record(t, uuid); rec.Phase.Terminal() {
		t.Fatalf("record must stay non-terminal for retry; got %+v", *rec)
	}
	ledger, lerr := audit.LoadLedgerForOwner(context.Background(), f.c, f.isvc)
	if lerr != nil {
		t.Fatalf("load ledger: %v", lerr)
	}
	if ledger.HasCompletedOrFailedRequest(uuid) {
		t.Fatalf("no terminal ledger row may exist while persists fail")
	}

	// Heal: the next pass re-runs the idempotent steps and closes.
	failMirror = false
	if n := f.expire(t); n != 1 {
		t.Fatalf("healed expiry: got %d, want 1", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil {
		t.Fatalf("record must close Failed after the mirror lands; got %+v", *rec)
	}
	ledger, lerr = audit.LoadLedgerForOwner(context.Background(), f.c, f.isvc)
	if lerr != nil {
		t.Fatalf("re-load ledger: %v", lerr)
	}
	if !ledger.HasCompletedOrFailedRequest(uuid) {
		t.Fatalf("terminal ledger row must exist once the expiry closes")
	}
}

// TestMigrateExpiry_DrainingIncomplete_Expired pins the Draining
// precedence rule's expire side: past the Deadline with the source
// drain NOT complete, the record expires — the source is un-drained
// (serving key removed, back in rotation) as well as restored to
// Ready, and the surge, which WAS serving in rotation, is torn down
// through the drain-gated scale-down pipeline like any extra.
func TestMigrateExpiry_DrainingIncomplete_Expired(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-drainstuck"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)

	// The drive's real MarkPodNotServing loop drained the source: its
	// pod carries the {Migrate-source-drain, uuid} key, serving=False.
	drainKey := podreadiness.Message{UserAgent: podreadiness.WriterMigrateSourceDrain, Key: uuid}
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	srcPod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	if podreadiness.IsServing(srcPod) || !podreadiness.ContainsNotReadyKey(srcPod, drainKey) {
		t.Fatalf("setup: drive must have drained the source pod; serving=%v conditions=%+v",
			podreadiness.IsServing(srcPod), srcPod.Status.Conditions)
	}

	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 1 {
		t.Fatalf("Draining with incomplete drain must expire: got %d, want 1", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || !strings.Contains(rec.Message, "drain incomplete") {
		t.Fatalf("record must close Failed with the drain blocker; got %+v", *rec)
	}
	// Source pods are still runtime-ready (only their serving gate was
	// pulled for the drain) — restored to Ready.
	src := findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceReady || src.Operation != nil {
		t.Fatalf("source must restore to Ready; got %+v", src)
	}
	surge := findInstanceStatusOnIRForFixture(t, f, 1)
	if surge == nil || surge.Operation != nil {
		t.Fatalf("surge must be unpinned; got %+v", surge)
	}
	// Stranded-source guard: expiry must undo the drive's drain. If only
	// source-pod deletion removed the serving key — which an
	// expired-but-kept source never gets — the "restored Ready" source
	// would stay serving=False on every pod: permanently out of the
	// routed Service and invisible to the availability counters.
	srcPod = &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("re-get source pod: %v", err)
	}
	if podreadiness.ContainsNotReadyKey(srcPod, drainKey) {
		t.Fatalf("expiry must remove the drive's source-drain key; conditions=%+v", srcPod.Status.Conditions)
	}
	if !podreadiness.IsServing(srcPod) {
		t.Fatalf("un-drained source must be serving again; conditions=%+v", srcPod.Status.Conditions)
	}
	// Once the endpoint controller settles, the source is back in
	// rotation in its routed per-revision Service.
	f.react(t)
	srcSvc := query.PerRevisionServiceName(f.isvc.Name, f.component, testRevisionHashLegacy)
	inRotation, rerr := drain.IsPodInRotation(context.Background(), f.c, f.isvc.Namespace, srcSvc, srcPod)
	if rerr != nil {
		t.Fatalf("check source rotation: %v", rerr)
	}
	if !inRotation {
		t.Fatalf("un-drained source must re-enter rotation")
	}

	// The serving surge drains properly through the scale-down batch.
	deleted := false
	for i := 0; i < 8 && !deleted; i++ {
		deleted = f.deleteExtraBatch(t, 1)
		f.react(t)
	}
	if !deleted {
		t.Fatalf("serving-surge scale-down batch did not converge")
	}
	surgePod := &corev1.Pod{}
	surgePodName := query.PodName(f.isvc.Name, f.component, 1, "default", 0)
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: surgePodName}, surgePod); !apierrors.IsNotFound(err) {
		t.Errorf("surge pod must be gone; get returned %v", err)
	}
}

// TestMigrateExpiry_SourceStuckTerminating_Expires pins the
// record-level exit for a wedged source on a ForceDeletePolicy
// cluster: past the Deadline with the source pod Terminating beyond
// its deletion deadline + OverdueSlack, the Draining carve-out must
// NOT defer — the drive tail skips Terminating pods, so completion is
// unreachable and the record expires terminal instead of parking
// non-terminal forever.
func TestMigrateExpiry_SourceStuckTerminating_Expires(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	f.forceDelete = &workload.ForceDeletePolicy{
		OverdueSlack:             5 * time.Minute,
		NodeUnreachableThreshold: time.Minute,
	}
	const uuid = "mig-stuckdrain"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	// Settle the drain — without the wedge this state would be driven
	// to Completed (see the DrainingComplete test).
	f.react(t)

	// The source pod wedges Terminating (finalizer-pinned so the fake
	// client keeps the object, as a dead node's kubelet would).
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	srcPod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	srcPod.Finalizers = append(srcPod.Finalizers, "test.ome.io/block")
	if err := f.c.Update(context.Background(), srcPod); err != nil {
		t.Fatalf("pin source pod: %v", err)
	}
	if err := f.c.Delete(context.Background(), srcPod); err != nil {
		t.Fatalf("delete source pod: %v", err)
	}

	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 1 {
		t.Fatalf("stuck-Terminating source must expire, not defer: got %d expiries", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil {
		t.Fatalf("record must close Failed; got %+v", *rec)
	}
}

// TestMigrateExpiry_SourceOvershootWithinSlack_NotExpired pins the
// wedge heuristic's slack: a Draining record with a fully Ready surge
// whose source pod merely GRAZES its deletion deadline (routine on
// loaded nodes with large-grace pods) must NOT expire. The configured
// ForceDeletePolicy's OverdueSlack is the wedge window; only
// overshooting BEYOND it expires.
func TestMigrateExpiry_SourceOvershootWithinSlack_NotExpired(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	f.forceDelete = &workload.ForceDeletePolicy{
		OverdueSlack:             5 * time.Minute,
		NodeUnreachableThreshold: time.Minute,
	}
	const uuid = "mig-graze"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	// Settle the drain: surge Ready + in rotation, source out — one
	// idempotent drive tail from Completed.
	f.react(t)

	// The source pod goes Terminating right at the tail
	// (finalizer-pinned so the fake client keeps it past its deadline).
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	srcPod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	srcPod.Finalizers = append(srcPod.Finalizers, "test.ome.io/block")
	if err := f.c.Update(context.Background(), srcPod); err != nil {
		t.Fatalf("pin source pod: %v", err)
	}
	if err := f.c.Delete(context.Background(), srcPod); err != nil {
		t.Fatalf("delete source pod: %v", err)
	}

	// Past the record Deadline AND ~2m past the pod's own deletion
	// deadline — one overshot pass, within the 5m slack: the Ready
	// tail defers to the drive.
	clk.Step(2 * time.Minute)
	if n := f.expire(t); n != 0 {
		t.Fatalf("overshoot within slack with a Ready surge must defer, not expire: got %d", n)
	}
	if rec := f.record(t, uuid); rec.Phase.Terminal() {
		t.Fatalf("record must stay non-terminal within slack; got %+v", *rec)
	}

	// Beyond the slack the pod is genuinely wedged: expire terminal.
	clk.Step(10 * time.Minute)
	if n := f.expire(t); n != 1 {
		t.Fatalf("overshoot beyond slack must expire: got %d", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil {
		t.Fatalf("record must close Failed beyond slack; got %+v", *rec)
	}
}

// TestMigrateExpiry_SourceWedgedUnconfigured_Parks pins the wedge
// check's authority gate: with NO ForceDeletePolicy configured, a
// Draining record with a Ready serving surge and a source pod wedged
// Terminating arbitrarily far past its deletion deadline must DEFER,
// not expire — expiring would tear down the serving surge and stamp
// the source Failed with its stable pod name still occupied by the
// wedged object, with no escalation configured to ever clear it. The
// record parks non-terminal and the surge keeps serving.
func TestMigrateExpiry_SourceWedgedUnconfigured_Parks(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-wedge-nopolicy"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	// Settle the drain: surge Ready + in rotation, source drained out.
	f.react(t)

	// The source pod wedges Terminating (finalizer-pinned so the fake
	// client keeps the object, as a dead node's kubelet would).
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	srcPod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	srcPod.Finalizers = append(srcPod.Finalizers, "test.ome.io/block")
	if err := f.c.Update(context.Background(), srcPod); err != nil {
		t.Fatalf("pin source pod: %v", err)
	}
	if err := f.c.Delete(context.Background(), srcPod); err != nil {
		t.Fatalf("delete source pod: %v", err)
	}

	// Far past both the record Deadline and any per-pod grace window.
	clk.Step(6 * time.Hour)
	if n := f.expire(t); n != 0 {
		t.Fatalf("unconfigured wedged source must park, not expire: got %d expiries", n)
	}
	if rec := f.record(t, uuid); rec.Phase.Terminal() {
		t.Fatalf("record must stay non-terminal without a ForceDeletePolicy; got %+v", *rec)
	}
	// The serving surge is untouched: pod still present and its status
	// slot still pinned to this migration.
	surgePodName := query.PodName(f.isvc.Name, f.component, 1, "default", 0)
	surgePod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.isvc.Namespace, Name: surgePodName}, surgePod); err != nil {
		t.Fatalf("serving surge pod must survive: %v", err)
	}
	surge := findInstanceStatusOnIRForFixture(t, f, 1)
	if surge == nil || surge.Operation == nil || surge.Operation.RequestUUID != uuid {
		t.Fatalf("surge must stay pinned to the migration; got %+v", surge)
	}
}

// TestMigrateExpiry_DrainingComplete_DrivenToCompleted pins the
// Draining precedence rule's drive side: past the Deadline but with
// the source fully drained AND the surge fully runtime-ready,
// completion is one idempotent tail away — the record is NOT expired
// and the drive pass finishes it Completed.
func TestMigrateExpiry_DrainingComplete_DrivenToCompleted(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-draindone"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	// The environment settles the drain: the source endpoint leaves
	// rotation.
	f.react(t)

	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 0 {
		t.Fatalf("drain-complete Draining must be driven, not expired: got %d expiries", n)
	}
	f.drive(t, uuid, 10)
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseCompleted || rec.CompletedAt == nil {
		t.Fatalf("drain-complete Draining must complete; got %+v", *rec)
	}
	if src := findInstanceStatusOnIRForFixture(t, f, 0); src != nil {
		t.Errorf("source InstanceStatus must be removed on completion; got %+v", src)
	}
}

// Only a Draining record waits for normal completion. The same settled
// drain under a SurgeReady record still expires at its deadline.
func TestMigrateExpiry_SettledDrainBeforeDraining_Expires(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-settled-early"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	f.react(t)
	f.record(t, uuid).Phase = workload.MigrationPhaseSurgeReady
	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 1 {
		t.Fatalf("a SurgeReady record past its deadline must expire: got %d expiries", n)
	}
	if rec := f.record(t, uuid); rec.Phase != workload.MigrationPhaseFailed ||
		rec.Message != "deadline exceeded in phase SurgeReady: source drain never started" {
		t.Fatalf("record = %+v, want Failed naming SurgeReady", *rec)
	}
}

// A Draining record whose source pods are gone is one idempotent drive
// tail away from Completed whatever the surge's pods do: the handover
// happened when the source was drained and deleted, and nothing is left
// to restore. Past the Deadline the expiry pass defers to the drive
// instead of failing the record, which would tear down the Instance's
// only pod set and rebuild the source the move retired.
func TestMigrateExpiry_SourceGoneSurgeBroken_DrivenToCompleted(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-postdrain-broken"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	for _, pod := range migPodsForInstance(t, f, 0) {
		if err := f.c.Delete(context.Background(), pod); err != nil {
			t.Fatalf("delete source pod %s: %v", pod.Name, err)
		}
	}
	wedgePod(t, f, migPodsForInstance(t, f, 1)[0], "CrashLoopBackOff")

	clk.Step(31 * time.Minute)
	if n := f.expire(t); n != 0 {
		t.Fatalf("a Draining record with no source pods must be driven, not expired: got %d expiries", n)
	}
	f.drive(t, uuid, 4)
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseCompleted || rec.CompletedAt == nil {
		t.Fatalf("the handover must complete; got %+v", *rec)
	}
	if src := findInstanceStatusOnIRForFixture(t, f, 0); src != nil {
		t.Errorf("the source status must be removed on completion; got %+v", src)
	}
	if surge := findInstanceStatusOnIRForFixture(t, f, 1); surge == nil || surge.Phase != v1beta1.OMENativeInstanceReady || surge.Operation != nil {
		t.Errorf("the surge must be promoted with its pin cleared; got %+v", surge)
	}
}

// TestMigrateExpiry_CompletedTailCrash_ClosedCompleted pins the
// completed-tail crash edge: the completion tail already promoted the
// surge (Phase=Ready, op cleared) and removed the source status, but
// the process died before the record's terminal write. The migration
// SUCCEEDED — expiry must finish residual resource cleanup and close
// the record Completed without touching the promoted surge.
func TestMigrateExpiry_CompletedTailCrash_ClosedCompleted(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-tailcrash"
	resourcesAbsent := false
	finalizations := 0
	f.finalizeInstanceResources = func(_ context.Context, index int32) (bool, error) {
		finalizations++
		if index != 0 {
			t.Fatalf("finalized instance %d, want source 0", index)
		}
		if status := findInstanceStatusOnIRForFixture(t, f, index); status != nil {
			t.Fatalf("finalized resources while source status was live: %+v", status)
		}
		return resourcesAbsent, nil
	}

	// Reconstruct the crash window directly: source status gone, surge
	// promoted Ready at the source's revision.
	ir := f.getIR(t)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
		Index: 1, Incarnation: 1,
		Phase:           v1beta1.OMENativeInstanceReady,
		RunningRevision: "llama-70b-engine-abc123",
	}}
	if err := f.c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed crash-window IR: %v", err)
	}
	rec := mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(-time.Minute))
	surgeIdx := int32(1)
	rec.SurgeInstance = &surgeIdx
	rec.Phase = workload.MigrationPhaseDraining
	f.records = []workload.MigrationRecord{rec}

	if n := f.expire(t); n != 0 {
		t.Fatalf("expiry while resources remain: got %d terminal records, want 0", n)
	}
	if got := f.record(t, uuid); got.Phase != workload.MigrationPhaseDraining || got.CompletedAt != nil {
		t.Fatalf("pending finalization closed the migration record: %+v", *got)
	}
	if finalizations != 1 {
		t.Fatalf("pending finalizations = %d, want 1", finalizations)
	}

	resourcesAbsent = true
	if n := f.expire(t); n != 1 {
		t.Fatalf("expiry after resource absence: got %d, want 1", n)
	}
	if finalizations != 2 {
		t.Fatalf("finalizations = %d, want 2", finalizations)
	}
	got := f.record(t, uuid)
	if got.Phase != workload.MigrationPhaseCompleted || got.CompletedAt == nil {
		t.Fatalf("crash-window record must close COMPLETED; got %+v", *got)
	}
	if !strings.Contains(got.Message, "migrated to instance=1") {
		t.Errorf("record Message must name the promoted surge; got %q", got.Message)
	}
	surge := findInstanceStatusOnIRForFixture(t, f, 1)
	if surge == nil || surge.Phase != v1beta1.OMENativeInstanceReady ||
		surge.RunningRevision != "llama-70b-engine-abc123" || surge.Operation != nil {
		t.Fatalf("promoted surge must be untouched; got %+v", surge)
	}
}

func TestMigrateExpiry_CompletedTailCrashRejectsStatusDrift(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*v1beta1.InferenceReplica, v1beta1.OMENativeInstanceStatus)
	}{
		{
			name: "source index reappears",
			mutate: func(ir *v1beta1.InferenceReplica, source v1beta1.OMENativeInstanceStatus) {
				ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, source)
			},
		},
		{
			name: "surge index is repurposed",
			mutate: func(ir *v1beta1.InferenceReplica, _ v1beta1.OMENativeInstanceStatus) {
				ir.Status.InstanceStatuses[0].Incarnation++
				ir.Status.InstanceStatuses[0].RunningRevision = "replacement-revision"
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newSinglePodMigFixture(t)
			clk := f.withFakeClock()
			const uuid = "mig-expired-tail-drift"
			ir := f.getIR(t)
			source := ir.Status.InstanceStatuses[0]
			ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{
				Index: 1, Incarnation: 1,
				Phase:           v1beta1.OMENativeInstanceReady,
				RunningRevision: source.RunningRevision,
			}}
			if err := f.c.Status().Update(context.Background(), ir); err != nil {
				t.Fatalf("seed completion tail: %v", err)
			}
			surgeIdx := int32(1)
			record := mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(-time.Minute))
			record.SurgeInstance = &surgeIdx
			record.Phase = workload.MigrationPhaseDraining
			f.records = []workload.MigrationRecord{record}
			finalizations := 0
			f.finalizeInstanceResources = func(context.Context, int32) (bool, error) {
				finalizations++
				return true, nil
			}

			input := f.input(t)
			live := f.getIR(t)
			test.mutate(live, source)
			if err := f.c.Status().Update(context.Background(), live); err != nil {
				t.Fatalf("seed status drift: %v", err)
			}
			before := f.getIR(t).DeepCopy()

			n, err := ExpireMigrations(context.Background(), f.deps(), input, f.plan)
			if err != nil || n != 0 {
				t.Fatalf("expiry with drift: terminal=%d err=%v", n, err)
			}
			if finalizations != 0 {
				t.Fatalf("status drift triggered %d resource finalizations", finalizations)
			}
			got := f.record(t, uuid)
			if got.Phase != workload.MigrationPhaseDraining || got.CompletedAt != nil {
				t.Fatalf("status drift closed migration record: %+v", *got)
			}
			after := f.getIR(t)
			if !equality.Semantic.DeepEqual(before.Status, after.Status) {
				t.Fatalf("status drift changed IR status: before=%+v after=%+v", before.Status, after.Status)
			}
			ledger, err := audit.LoadLedgerForOwner(context.Background(), f.c, f.isvc)
			if err != nil {
				t.Fatalf("load ledger: %v", err)
			}
			if ledger.HasCompletedOrFailedRequest(uuid) {
				t.Fatalf("status drift wrote a terminal ledger row: %+v", ledger.Entries)
			}
		})
	}
}

// TestMigrateExpiry_AcceptedNeverAllocated pins the queued-record
// expiry: an Accepted record that never allocated a surge (here
// because the source never left an in-flight in-place Update) expires as
// a record-only transition — no instance ops exist to clear, no surge to
// tear down, and the source is left entirely alone.
func TestMigrateExpiry_AcceptedNeverAllocated(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	const uuid = "mig-queued"

	// The source is mid-Update — the reason the record never allocated.
	// An in-place attempt holds no surge replacement, so the record is
	// not waiting for a roll and its deadline runs.
	ir := f.getIR(t)
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceUpdating
	ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationType(workload.InstanceOperationUpdate),
		Step: workload.UpdateStepInPlace,
	}
	if err := f.c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("seed Updating source: %v", err)
	}
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(-time.Minute)),
	}

	if n := f.expire(t); n != 1 {
		t.Fatalf("expiry: got %d, want 1", n)
	}
	rec := f.record(t, uuid)
	if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil {
		t.Fatalf("queued record must close Failed; got %+v", *rec)
	}
	if !strings.Contains(rec.Message, "Accepted") || !strings.Contains(rec.Message, "surge never allocated") {
		t.Errorf("record Message must name the Accepted blocker; got %q", rec.Message)
	}
	// The source (and its in-flight Update) is untouched — pre-
	// allocation, the migration never stamped anything.
	src := findInstanceStatusOnIRForFixture(t, f, 0)
	if src == nil || src.Phase != v1beta1.OMENativeInstanceUpdating ||
		src.Operation == nil || src.Operation.Type != v1beta1.InstanceOperationType(workload.InstanceOperationUpdate) {
		t.Fatalf("source must be untouched by an Accepted-phase expiry; got %+v", src)
	}
	// No surge slot was ever created.
	if s := findInstanceStatusOnIRForFixture(t, f, 1); s != nil {
		t.Errorf("no surge status may exist; got %+v", s)
	}
	ledger, err := audit.LoadLedgerForOwner(context.Background(), f.c, f.isvc)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if !ledger.HasCompletedOrFailedRequest(uuid) {
		t.Errorf("ledger must mirror the terminal Failed row")
	}
}

// An Accepted record that expires names the cause it last waited on,
// not the surge it never allocated: the pause or the parked repair the
// drive wrote on it is the expiry's outcome on the record, in the ledger
// and in the event.
func TestMigrateExpiry_AcceptedRecordNamesTheCauseItWaitedOn(t *testing.T) {
	cases := []struct {
		name string
		seed func(t *testing.T, f *migFixture)
		want string
	}{
		{
			name: "placement pause",
			seed: func(_ *testing.T, f *migFixture) { f.pauseNewSurge = true },
			want: "placement pause",
		},
		{
			name: "parked repair",
			seed: func(t *testing.T, f *migFixture) {
				seedSourceFailedAtRunningRevision(t, f, 0, "CrashLoopBackOff", true, 0)
			},
			want: "repair is parked",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSinglePodMigFixture(t)
			clk := f.withFakeClock()
			f.recorder = record.NewFakeRecorder(16)
			const uuid = "mig-waited"
			f.records = []workload.MigrationRecord{mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(time.Hour))}
			tc.seed(t, f)

			if done, accepted := f.pass(t, uuid); done || accepted {
				t.Fatalf("the move must defer without ownership: done=%v accepted=%v", done, accepted)
			}
			waited := f.record(t, uuid).Message
			if !strings.Contains(waited, tc.want) {
				t.Fatalf("record Message = %q, want the cause %q named", waited, tc.want)
			}
			recordedEvents(t, f)
			sourceBefore := *findInstanceStatusOnIRForFixture(t, f, 0)

			clk.SetTime(clk.Now().Add(2 * time.Hour))
			if n := f.expire(t); n != 1 {
				t.Fatalf("expiry: got %d, want 1", n)
			}
			rec := f.record(t, uuid)
			if rec.Phase != workload.MigrationPhaseFailed || rec.CompletedAt == nil || rec.SurgeInstance != nil {
				t.Fatalf("the queued record must close Failed with no surge; got %+v", *rec)
			}
			if want := "deadline exceeded in phase Accepted while " + waited; rec.Message != want {
				t.Errorf("record Message = %q, want %q", rec.Message, want)
			}
			if row := ledgerRow(t, f, uuid); row.Phase != audit.PhaseFailed || row.Outcome != rec.Message {
				t.Errorf("the ledger row must carry the same outcome; got %+v", row)
			}
			events := recordedEvents(t, f)
			if countEventsWithReason(events, workload.EventReasonMigrationExpired) != 1 || !strings.Contains(events[0], waited) {
				t.Errorf("want one %s event naming the cause; got %v", workload.EventReasonMigrationExpired, events)
			}
			if diff := cmp.Diff(sourceBefore, *findInstanceStatusOnIRForFixture(t, f, 0)); diff != "" {
				t.Errorf("an Accepted-phase expiry must leave the source alone (-want +got):\n%s", diff)
			}
		})
	}
}

// A move requested while a roll's surge replacements are in flight waits
// for the roll, and its deadline stands still while it waits: thirty-one
// minutes after a thirty-minute acceptance the record is still Accepted,
// naming the roll. The first pass with no surge replacement in flight
// measures the same window again from then, whichever pass meets the
// record first: the expiry when
// the accepted window is already behind it, the drive otherwise. The move
// then starts with that deadline.
func TestMigrateExpiry_WaitForARollKeepsTheDeadlineStill_TheReleasedSurgeStartsIt(t *testing.T) {
	const window = 30 * time.Minute
	stories := []struct {
		name    string
		elapsed time.Duration
	}{
		{"the surge is released after the accepted window has passed", window + time.Minute},
		{"the surge is released before the accepted window has passed", 10 * time.Minute},
	}
	for _, story := range stories {
		t.Run(story.name, func(t *testing.T) {
			waitForRollStory(t, window, story.elapsed)
		})
	}
}

// waitForRollStory drives one story of the wait: a move accepted with the
// window while its source is one of the roll's surging Instances, elapsed
// passing with the roll in flight, then the surge released and the move
// started.
func waitForRollStory(t *testing.T, window, elapsed time.Duration) {
	t.Helper()
	const target = "svc-engine-bbbbbbbb"
	const uuid = "mig-waits-for-roll"
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	f.recorder = record.NewFakeRecorder(16)
	ctx := context.Background()

	// The source is one of the roll's surging Instances.
	waitForRollSetSourceOperation(ctx, t, f, v1beta1.OMENativeInstanceUpdating, &v1beta1.InstanceOperation{
		Type:           v1beta1.InstanceOperationType(workload.InstanceOperationUpdate),
		Step:           workload.UpdateStepSurge,
		TargetRevision: target,
	})
	accepted := clk.Now()
	rec := mkMigRecordWithDeadline(uuid, 0, "node-a", accepted.Add(window))
	rec.StartedAt = metav1.NewTime(accepted)
	f.records = []workload.MigrationRecord{rec}

	waiting := waitForRollRecordTheWaitTwice(ctx, t, f, uuid, target)

	// Time passes with the roll in flight: the record is not expiry work.
	clk.SetTime(accepted.Add(elapsed))
	waitForRollExpiryLeavesTheRecord(t, f, uuid, waiting, accepted.Add(window))

	// The surge is released. The first pass to meet the record starts
	// its deadline again from now; the drive then starts the move.
	waitForRollSetSourceOperation(ctx, t, f, v1beta1.OMENativeInstanceReady, nil)
	surgeReleased := clk.Now()
	waitForRollReleasedExpiryLeavesItOpen(t, f, uuid, surgeReleased.Add(window), elapsed > window)
	waitForRollDriveStartsTheMove(t, f, uuid, surgeReleased.Add(window))
}

// waitForRollSetSourceOperation writes the source Instance's phase and
// operation on the replica, as the roll would have.
func waitForRollSetSourceOperation(ctx context.Context, t *testing.T, f *migFixture, phase v1beta1.OMENativeInstancePhase, op *v1beta1.InstanceOperation) {
	t.Helper()
	ir := f.getIR(t)
	ir.Status.InstanceStatuses[0].Phase = phase
	ir.Status.InstanceStatuses[0].Operation = op
	if err := f.c.Status().Update(ctx, ir); err != nil {
		t.Fatalf("seed the source: %v", err)
	}
}

// waitForRollRecordTheWaitTwice runs the wait pass twice: the first names
// the wait on the record and in one event, the second writes nothing and
// says nothing. It returns the waiting record.
func waitForRollRecordTheWaitTwice(ctx context.Context, t *testing.T, f *migFixture, uuid, target string) *workload.MigrationRecord {
	t.Helper()
	for pass := 0; pass < 2; pass++ {
		if err := RecordMigrationWaitForRoll(ctx, f.deps(), f.input(t), uuid); err != nil {
			t.Fatalf("record the wait: %v", err)
		}
	}
	waiting := f.record(t, uuid)
	if waiting.Phase != workload.MigrationPhaseAccepted || !strings.Contains(waiting.Message, "waiting for the roll") || !strings.Contains(waiting.Message, target) {
		t.Fatalf("the record must say it waits for the roll to %s; got %+v", target, *waiting)
	}
	if events := recordedEvents(t, f); countEventsWithReason(events, workload.EventReasonMigrationDeferred) != 1 || !strings.Contains(events[0], "waiting for the roll") {
		t.Fatalf("want one %s event naming the roll; got %v", workload.EventReasonMigrationDeferred, events)
	}
	return waiting
}

// waitForRollExpiryLeavesTheRecord runs the expiry while the roll is in
// flight: it closes nothing, and the record keeps its message and the
// deadline it was accepted with.
func waitForRollExpiryLeavesTheRecord(t *testing.T, f *migFixture, uuid string, waiting *workload.MigrationRecord, deadline time.Time) {
	t.Helper()
	if n := f.expire(t); n != 0 {
		t.Fatalf("the expiry closed a move waiting for the roll: %+v", *f.record(t, uuid))
	}
	if got := f.record(t, uuid); got.Message != waiting.Message || !got.Deadline.Time.Equal(deadline) {
		t.Fatalf("a wait pass must leave the record as it was; got %+v", *got)
	}
}

// waitForRollReleasedExpiryLeavesItOpen runs the expiry in the pass the
// surge was released: it closes nothing, and when the accepted window is
// already behind the record it starts the deadline again from the release
// and leaves the record open.
func waitForRollReleasedExpiryLeavesItOpen(t *testing.T, f *migFixture, uuid string, deadline time.Time, windowPassed bool) {
	t.Helper()
	if n := f.expire(t); n != 0 {
		t.Fatalf("the expiry closed the move in the pass the surge was released: %+v", *f.record(t, uuid))
	}
	if !windowPassed {
		return
	}
	if got := f.record(t, uuid); got.Phase != workload.MigrationPhaseAccepted || got.Message != "" || !got.Deadline.Time.Equal(deadline) {
		t.Fatalf("the expiry must start the deadline again from the surge's release (%s) and leave the record open; got %+v", deadline, *got)
	}
}

// waitForRollDriveStartsTheMove runs the drive: the move starts once no
// surge is in flight, with the accepted window measured from the surge's
// release as its deadline.
func waitForRollDriveStartsTheMove(t *testing.T, f *migFixture, uuid string, deadline time.Time) {
	t.Helper()
	if done, acceptedByDrive := f.pass(t, uuid); done || !acceptedByDrive {
		t.Fatalf("the drive must start the move: done=%v accepted=%v record=%+v", done, acceptedByDrive, *f.record(t, uuid))
	}
	started := f.record(t, uuid)
	if started.Phase != workload.MigrationPhaseSurgePending || started.SurgeInstance == nil {
		t.Fatalf("the move must start once no surge is in flight; got %+v", *started)
	}
	if !started.Deadline.Time.Equal(deadline) {
		t.Fatalf("the move's deadline = %s, want the accepted window measured from the surge's release, %s", started.Deadline.Time, deadline)
	}
}

// The expiry pass consumes exactly the records the dispatcher's
// decision layer selects on: non-terminal Manual records with a set,
// elapsed Deadline. Everything else — Auto records (born terminal by
// contract, but the trigger filter must hold even for a malformed
// non-terminal one), zero Deadlines, unelapsed Deadlines, records
// already terminal, and a fresh record waiting for a roll's surge
// replacements — must never be treated as expiry work.
func TestHasExpiredMigrationCandidate_FiltersTriggerPhaseAndDeadline(t *testing.T) {
	now := time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
	past := metav1.NewTime(now.Add(-time.Minute))
	future := metav1.NewTime(now.Add(time.Minute))

	record := func(trigger workload.MigrationTrigger, phase workload.MigrationPhase, deadline metav1.Time) workload.MigrationRecord {
		return workload.MigrationRecord{
			RequestUUID: "expire-filter-uuid",
			Trigger:     trigger,
			Phase:       phase,
			Deadline:    deadline,
		}
	}
	allocated := func(deadline metav1.Time) workload.MigrationRecord {
		rec := record(workload.MigrationTriggerManual, workload.MigrationPhaseSurgePending, deadline)
		surge := int32(1)
		rec.SurgeInstance = &surge
		return rec
	}
	surging := []workload.InstanceStatus{{
		Index: 0, Phase: workload.InstancePhaseUpdating,
		Operation: &workload.InstanceOperation{Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepSurge},
	}}

	tests := []struct {
		name     string
		records  []workload.MigrationRecord
		statuses []workload.InstanceStatus
		want     bool
	}{
		{name: "no records", records: nil, want: false},
		{
			name:     "fresh record past deadline waits for the roll's surge",
			records:  []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseAccepted, past)},
			statuses: surging,
			want:     false,
		},
		{
			name:     "allocated record past deadline beside the roll's surge",
			records:  []workload.MigrationRecord{allocated(past)},
			statuses: surging,
			want:     true,
		},
		{
			name:    "manual non-terminal past deadline",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseSurgePending, past)},
			want:    true,
		},
		{
			name:    "manual accepted past deadline",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseAccepted, past)},
			want:    true,
		},
		{
			name:    "manual deadline not yet elapsed",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseSurgePending, future)},
			want:    false,
		},
		{
			name:    "manual deadline exactly now",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseSurgePending, metav1.NewTime(now))},
			want:    false,
		},
		{
			name:    "manual zero deadline never expires",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseSurgePending, metav1.Time{})},
			want:    false,
		},
		{
			name:    "manual terminal completed",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseCompleted, past)},
			want:    false,
		},
		{
			name:    "manual terminal failed",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerManual, workload.MigrationPhaseFailed, past)},
			want:    false,
		},
		{
			name:    "auto record past deadline",
			records: []workload.MigrationRecord{record(workload.MigrationTriggerAuto, workload.MigrationPhaseAccepted, past)},
			want:    false,
		},
		{
			name: "one candidate among non-candidates",
			records: []workload.MigrationRecord{
				record(workload.MigrationTriggerAuto, workload.MigrationPhaseRelocated, past),
				record(workload.MigrationTriggerManual, workload.MigrationPhaseCompleted, past),
				record(workload.MigrationTriggerManual, workload.MigrationPhaseDraining, past),
			},
			want: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := HasExpiredMigrationCandidate(test.records, test.statuses, now); got != test.want {
				t.Fatalf("HasExpiredMigrationCandidate = %v, want %v", got, test.want)
			}
		})
	}
}

type migrationCompletionCalls struct {
	calls          []string
	rejectAt       int
	refusal        error
	changeRevision bool
}

// attempt records each call up to the failure selected by the test.
func (c *migrationCompletionCalls) attempt(action string) error {
	c.calls = append(c.calls, action)
	if len(c.calls) == c.rejectAt {
		return c.refusal
	}
	return nil
}

// watchSource lets the replacement change version while OME finishes the source's resources.
func (c *migrationCompletionCalls) watchSource(f *migFixture, input *workload.ReconcileInput) {
	input.ApplyInstanceMutationsWithRetryBlock = func(ctx context.Context, mutations []workload.InstanceMutation, revision string, update func(*workload.RetryBlock) workload.RetryBlockDisposition) error {
		action := "check status"
		if mutations[0].Remove {
			action = "remove source status"
		}
		if err := c.attempt(action); err != nil {
			return err
		}
		return f.applyInstanceMutationsWithRetryBlock(ctx, mutations, revision, update)
	}
	input.FinalizeInstanceResources = func(ctx context.Context, index int32) (bool, error) {
		if err := c.attempt(fmt.Sprintf("finalize source %d", index)); err != nil {
			return false, err
		}
		if c.changeRevision {
			return true, f.mutateInstance()(ctx, 1, func(replacement *workload.InstanceStatus) bool {
				replacement.RunningRevision = "another-revision"
				return true
			})
		}
		return true, nil
	}
}

// watchCompletion records the audit and status writes in the order the controller requests them.
func (c *migrationCompletionCalls) watchCompletion(f *migFixture, input *workload.ReconcileInput, deps *workload.Deps) {
	deps.Client = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.attempt("read audit"); err != nil {
				return err
			}
			return cl.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := c.attempt("write audit"); err != nil {
				return err
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	write := input.MutateMigration
	input.MutateMigration = func(ctx context.Context, request string, mutate func(*workload.MigrationRecord) bool) error {
		if err := c.attempt("write " + request); err != nil {
			return err
		}
		return write(ctx, request, mutate)
	}
}

type migrationCompletionCase struct {
	name           string
	rejectAt       int
	errorText      string
	changeRevision bool
}

// TestExpiredMigrationCompletionOrder checks what OME can report after each read and write.
func TestExpiredMigrationCompletionOrder(t *testing.T) {
	cases := []migrationCompletionCase{
		{name: "the first read fails before cleanup", rejectAt: 1, errorText: "confirm completed migration pair: refused"},
		{name: "source cleanup fails before the second check", rejectAt: 3, errorText: "finalize completed migration source: refused"},
		{name: "the read after cleanup fails", rejectAt: 5, errorText: "recheck completed migration pair: refused"},
		{name: "the replacement changes version during cleanup", changeRevision: true},
		{name: "a refused audit read leaves the record open", rejectAt: 6},
		{name: "a refused audit write leaves the record open", rejectAt: 7},
		{name: "a refused record write keeps the completed audit entry", rejectAt: 8, errorText: "refused"},
		{name: "a ready replacement can complete before the record says draining"},
	}
	for _, test := range cases {
		t.Run(test.name, test.check)
	}
}

// check runs one expired request with a promoted replacement and an absent source.
func (test migrationCompletionCase) check(t *testing.T) {
	f := newSinglePodMigFixture(t)
	seedMigrationCompletionTailWindow(t, f, true, nil)
	f.recorder = record.NewFakeRecorder(4)
	replacement := int32(1)
	request := mkMigRecordWithDeadline("move", 0, "node-a", time.Now().Add(-time.Minute))
	request.SurgeInstance, request.Phase = &replacement, workload.MigrationPhaseSurgePending
	f.records = []workload.MigrationRecord{request}
	input, deps := f.input(t), f.deps()
	calls := migrationCompletionCalls{rejectAt: test.rejectAt, refusal: errors.New("refused"), changeRevision: test.changeRevision}
	calls.watchSource(f, &input)
	calls.watchCompletion(f, &input, &deps)

	move := migrationExpiry{dependencies: deps, input: input, plan: f.plan, record: &input.ObservedState.Migrations[0]}
	closed, err := expireMigrationRecord(t.Context(), move)
	if (err != nil) != (test.rejectAt > 0) || err != nil && !errors.Is(err, calls.refusal) {
		t.Fatalf("closed = %t, error = %v", closed, err)
	}
	if test.errorText != "" && err.Error() != test.errorText {
		t.Errorf("error = %q, want %q", err, test.errorText)
	}
	test.checkResult(t, f, calls.calls, closed)
}

// checkResult checks the last call, both saved records and the event the operator receives.
func (test migrationCompletionCase) checkResult(t *testing.T, f *migFixture, calls []string, closed bool) {
	t.Helper()
	order := []string{"check status", "check status", "finalize source 0", "remove source status", "check status", "read audit", "write audit", "write move"}
	if test.rejectAt > 0 {
		order = order[:test.rejectAt]
	} else if test.changeRevision {
		order = order[:5]
	}
	if diff := cmp.Diff(order, calls); diff != "" {
		t.Errorf("calls (-want +got)\n%s", diff)
	}
	wantClosed := test.rejectAt == 0 && !test.changeRevision
	record := f.record(t, "move")
	if closed != wantClosed || (record.CompletedAt != nil) != wantClosed {
		t.Fatalf("closed = %t, record = %+v, want closed = %t", closed, record, wantClosed)
	}
	var events []string
	if wantClosed {
		events = []string{"Normal MigrationCompleted OMENative migration uuid=move complete: component=engine instance=0 -> instance=1 (record closed at expiry after the completion tail)"}
		if record.Phase != workload.MigrationPhaseCompleted || record.Message != "migrated to instance=1" {
			t.Errorf("completed record = %+v", record)
		}
	} else if record.Phase != workload.MigrationPhaseSurgePending || record.Message != "" {
		t.Errorf("open record = %+v", record)
	}
	if diff := cmp.Diff(events, recordedEvents(t, f)); diff != "" {
		t.Errorf("events (-want +got)\n%s", diff)
	}
	checkExpiryCompletionHistory(t, f, wantClosed || test.rejectAt == 8)
}

// checkExpiryCompletionHistory checks whether the audit write succeeded before the request closed.
func checkExpiryCompletionHistory(t *testing.T, f *migFixture, wantEntry bool) {
	t.Helper()
	history, err := audit.LoadLedgerForOwner(t.Context(), f.c, f.isvc)
	if err != nil {
		t.Fatal(err)
	}
	if !wantEntry {
		if len(history.Entries) != 0 {
			t.Fatalf("unexpected audit entries %+v", history.Entries)
		}
		return
	}
	entry := ledgerRow(t, f, "move")
	if len(history.Entries) != 1 || entry.Phase != audit.PhaseCompleted || entry.Outcome != "migrated" ||
		entry.Component != "engine" || entry.SourceInstance != 0 || entry.SurgeInstance != 1 ||
		entry.FromNode != "node-a" || entry.Reason != "maintenance" {
		t.Errorf("completion history = %+v", history.Entries)
	}
}

// TestExpiredMigrationWithoutAWindowTakesTheReadyTimeout checks the deadline of a move that waited
// for a roll and recorded no window of its own: it runs for the plan's ready timeout from now.
func TestExpiredMigrationWithoutAWindowTakesTheReadyTimeout(t *testing.T) {
	f := newSinglePodMigFixture(t)
	clock := f.withFakeClock()
	f.plan.InstanceReadyTimeout = 45 * time.Minute
	request := mkMigRecordWithDeadline("move", 0, "node-a", clock.Now().Add(-time.Hour))
	request.StartedAt, request.Message = request.Deadline, migrationWaitsForRollMessage("")
	f.records = []workload.MigrationRecord{request}
	input := f.input(t)

	closed, err := ExpireMigrations(t.Context(), f.deps(), input, f.plan)
	if closed != 0 || err != nil {
		t.Fatalf("closed = %d, error = %v", closed, err)
	}
	want := clock.Now().Add(45 * time.Minute)
	if saved := f.record(t, "move"); saved.Message != "" || !saved.Deadline.Time.Equal(want) {
		t.Errorf("saved request = %+v, want no message and the deadline %s", *saved, want)
	}
	if held := input.ObservedState.Migrations[0]; held.Message != "" || !held.Deadline.Time.Equal(want) {
		t.Errorf("the record the caller holds = %+v, want the restarted deadline %s", held, want)
	}
}

func TestExpiredMoveCanAlreadyBeInRotation(t *testing.T) {
	cases := []struct {
		name   string
		window int32
		want   string
	}{
		// The replacement has been Ready for one hour. The plan asks for two.
		{name: "the ready window still runs", window: 2 * 60 * 60, want: "deadline exceeded in phase SurgePending: last status reported 1 of 1 replacement pods Available; " +
			"waiting on pod llama-70b-engine-1-default-0 to be Available"},
		// The plan asks for the one hour the replacement has already been Ready.
		{name: "the ready window ends exactly now", window: 60 * 60, want: "deadline exceeded in phase SurgePending: 1 of 1 replacement pods Available; " +
			"check the replacement's Service endpoints"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			checkExpiredMoveInRotation(t, test.window, test.want)
		})
	}
}

// checkExpiredMoveInRotation expires a move whose one replacement pod is routed and has been Ready for one hour.
func checkExpiredMoveInRotation(t *testing.T, window int32, want string) {
	t.Helper()
	f := newMultiInstanceMigFixture(t, 2)
	clock := f.withFakeClock()
	const index = int32(1)
	replacement := legacyPodForInstance(f.isvc, index, true, true)
	legacyFoldServingIntoPodReady(t, f.c, replacement, clock.Now().Add(-time.Hour))
	f.react(t)
	in := f.input(t)
	count, available := workload.AdapterPublished(in.ObservedState.Instance(index))
	service := drainServiceForPod(in, f.plan, replacement)
	routed, err := drain.IsPodInRotation(t.Context(), f.c, f.isvc.Namespace, service, replacement)
	if err != nil || !routed || count != 1 || available != 1 {
		t.Fatalf("replacement routed %t, available %d of %d, error %v", routed, available, count, err)
	}
	move := mkMigRecordWithDeadline("move", 0, "node-a", clock.Now().Add(-time.Minute))
	idx := index
	move.SurgeInstance, move.Phase = &idx, workload.MigrationPhaseSurgePending
	f.records = []workload.MigrationRecord{move}
	f.plan.MinReadySeconds = window
	if closed := f.expire(t); closed != 1 {
		t.Fatalf("closed %d moves, want 1", closed)
	}
	msg := f.record(t, "move").Message
	if msg != want || strings.Contains(msg, "waiting for the replacement to enter rotation") {
		t.Errorf("the replacement is already in rotation: %q, want %q", msg, want)
	}
	if outcome := ledgerRow(t, f, "move").Outcome; outcome != "move expired while waiting for the replacement" {
		t.Errorf("history for one available replacement in its Service reports %q", outcome)
	}
}

type migrationWarningCase struct {
	name             string
	source           int32
	replacement      *int32
	replacementPhase workload.InstancePhase
	phase            workload.MigrationPhase
	lastWait         string
	wantCause        string
	wantSuffix       string
}

func TestMoveHistoryFitsWhenManyReplacementPodsMissTheirDeadline(t *testing.T) {
	f := newGangMigFixture(t)
	clock := f.withFakeClock()
	f.plan.Instances[0].Runners[1].Size = 255
	f.records = []workload.MigrationRecord{mkMigRecordWithDeadline("move", 0, "node-b", clock.Now().Add(time.Minute))}
	f.pass(t, "move")
	f.pass(t, "move")
	clock.Step(time.Minute + time.Second)
	if closed := f.expire(t); closed != 1 {
		t.Fatalf("closed %d moves, want 1", closed)
	}
	msg := f.record(t, "move").Message
	lastWorker := query.PodName(f.isvc.Name, f.component, 1, "worker", 254)
	if !strings.Contains(msg, "0 of 256 replacement pods Available") || !strings.Contains(msg, lastWorker) {
		t.Fatalf("the expiry omitted part of the 256-pod group: %s", msg)
	}
	entry := ledgerRow(t, f, "move")
	history := &audit.Ledger{}
	for i := range 200 {
		entry.RequestUUID = fmt.Sprintf("move-%d", i)
		history.UpsertEntry(entry)
	}
	raw, err := json.Marshal(history)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("200 completed moves use %d bytes", len(raw))
	if len(raw) > corev1.MaxSecretSize {
		t.Fatalf("the move history needs %d bytes in a ConfigMap limited to %d", len(raw), corev1.MaxSecretSize)
	}
}

// TestExpiredMigrationWarningNamesItsReplacement checks the saved reason and both warning formats.
func TestExpiredMigrationWarningNamesItsReplacement(t *testing.T) {
	first, second, missing, unallocated := int32(0), int32(1), int32(2), int32(-1)
	const pending = "deadline exceeded in phase SurgePending: surge pods never became ready"
	const pendingPod0 = "deadline exceeded in phase SurgePending: 0 of 1 replacement pods Available; waiting on pod llama-70b-engine-0-default-0 to be Ready"
	const pendingPod1 = "deadline exceeded in phase SurgePending: 0 of 1 replacement pods Available; waiting on pod llama-70b-engine-1-default-0 to be Ready"
	const accepted = "deadline exceeded in phase Accepted: surge never allocated"
	cases := []migrationWarningCase{
		{"both instances still exist", 0, &second, workload.InstancePhaseReady, workload.MigrationPhaseSurgePending, "", pendingPod1, ". OME will remove replacement instance 1. Check its pod events before requesting another move."},
		{"both instances are absent", 3, &missing, "", workload.MigrationPhaseSurgePending, "", pending, ". OME will remove replacement instance 2. Check its pod events before requesting another move."},
		{"the replacement is still starting", 3, &first, workload.InstancePhaseCreating, workload.MigrationPhaseSurgePending, "", pendingPod0, ". OME will remove replacement instance 0. Check its pod events before requesting another move."},
		{"an allocated move ignores an old roll wait", 1, &first, workload.InstancePhaseReady, workload.MigrationPhaseSurgePending, "waiting for the roll", pendingPod0, ". OME will remove replacement instance 0. Check its pod events before requesting another move."},
		{"a negative index has no replacement", 0, &unallocated, "", workload.MigrationPhaseAccepted, "", accepted, ""},
		{"a missing index has no replacement", 0, nil, "", workload.MigrationPhaseAccepted, "", accepted, ""},
		{"draining never started", 0, &second, workload.InstancePhaseReady, workload.MigrationPhaseSurgeReady, "", "deadline exceeded in phase SurgeReady: source drain never started", "; tearing down surge instance=1"},
		{"draining did not finish", 0, &second, workload.InstancePhaseReady, workload.MigrationPhaseDraining, "", "deadline exceeded in phase Draining: source drain incomplete", "; tearing down surge instance=1"},
		{"an allocated move still names its wait", 0, &second, workload.InstancePhaseReady, workload.MigrationPhaseAccepted, "a wait", "deadline exceeded in phase Accepted while a wait", "; tearing down surge instance=1"},
		{"waiting with no replacement index", 0, nil, "", workload.MigrationPhaseSurgePending, "", pending, ""},
		{"draining with no replacement index", 0, nil, "", workload.MigrationPhaseDraining, "", "deadline exceeded in phase Draining: source drain incomplete", ""},
		{"a phase with no named cause", 0, nil, "", workload.MigrationPhase("Waiting"), "", "deadline exceeded in phase Waiting", ""},
	}
	for _, test := range cases {
		t.Run(test.name, test.check)
	}
}

// check runs expiry with the selected source and replacement and checks the recorded failure.
func (test migrationWarningCase) check(t *testing.T) {
	f := newMultiInstanceMigFixture(t, 2)
	f.recorder = record.NewFakeRecorder(4)
	request := mkMigRecordWithDeadline("move", test.source, "node-a", time.Now().Add(-time.Minute))
	request.SurgeInstance, request.Phase, request.Message = test.replacement, test.phase, test.lastWait
	f.records = []workload.MigrationRecord{request}
	input := f.input(t)
	if test.replacementPhase != "" {
		input.ObservedState.Instance(*test.replacement).Phase = test.replacementPhase
	}
	move := migrationExpiry{dependencies: f.deps(), input: input, plan: f.plan, record: &input.ObservedState.Migrations[0]}
	closed, err := expireMigrationRecord(t.Context(), move)
	if !closed || err != nil {
		t.Fatalf("closed = %t, error = %v", closed, err)
	}
	if saved := f.record(t, "move"); saved.Phase != workload.MigrationPhaseFailed || saved.Message != test.wantCause || saved.CompletedAt == nil {
		t.Errorf("expired record = %+v, want Failed with %q", saved, test.wantCause)
	}
	want := []string{"Warning MigrationExpired OMENative migration uuid=move expired: " + test.wantCause + test.wantSuffix}
	if diff := cmp.Diff(want, recordedEvents(t, f)); diff != "" {
		t.Errorf("warnings (-want +got)\n%s", diff)
	}
}

func TestDueMovesCloseWhenTheReplacementListFails(t *testing.T) {
	f := newGangMigFixture(t)
	clock := f.withFakeClock()
	deadline := clock.Now().Add(time.Minute)
	f.records = []workload.MigrationRecord{mkMigRecordWithDeadline("moving", 0, "node-b", deadline)}
	f.pass(t, "moving")
	f.pass(t, "moving")
	f.records = append(f.records, mkMigRecordWithDeadline("queued", 0, "node-b", deadline))
	clock.Step(time.Minute + time.Second)
	deps := f.deps()
	replacementRead := false
	deps.APIReader = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			selector := (&client.ListOptions{}).ApplyOptions(opts).LabelSelector
			if _, pods := list.(*corev1.PodList); pods && selector != nil {
				if index, ok := selector.RequiresExactMatch(query.LabelInstanceIdx); ok && index == "1" {
					replacementRead = true
					return errors.New("replacement list unavailable")
				}
			}
			return c.List(ctx, list, opts...)
		},
	})
	n, err := ExpireMigrations(t.Context(), deps, f.input(t), f.plan)
	if err != nil || n != 2 || !replacementRead {
		t.Fatalf("closed %d of 2 due moves, replacement read %t, error %v", n, replacementRead, err)
	}
	want := "deadline exceeded in phase SurgePending: OME could not read the replacement pods. Check the pod events for instance 1"
	if record := f.record(t, "moving"); record.Phase != workload.MigrationPhaseFailed || record.Message != want {
		t.Errorf("expired move has phase %s and message %q, want %q", record.Phase, record.Message, want)
	}
}

type migrationFailureCase struct {
	name           string
	phase          workload.MigrationPhase
	reason         string
	source         int32
	replacement    *int32
	rejectInstance int
	wantError      string
	wantCalls      []string
	wantOutcome    string
	wantSurge      int32
}

// TestFailingAMoveThroughItsRecord checks the write order and the history outcome of a failed move.
func TestFailingAMoveThroughItsRecord(t *testing.T) {
	one, two := int32(1), int32(2)
	full := []string{"instance 1", "instance 0", "read history", "write history", "record move"}
	cases := []migrationFailureCase{
		{"an expired move waiting for its replacement", workload.MigrationPhaseSurgePending, migrationExpiredReason, 0, &one, 0, "", full, "move expired while waiting for the replacement", 1},
		{"another failure waiting for its replacement", workload.MigrationPhaseSurgePending, migrationSourceUnhealthyReason, 0, &one, 0, "", full, "the cause in full", 1},
		{"an expired move past waiting", workload.MigrationPhaseSurgeReady, migrationExpiredReason, 0, &one, 0, "", full, "the cause in full", 1},
		{"a missing source is not restored", workload.MigrationPhaseSurgePending, migrationExpiredReason, 3, &two, 0, "", []string{"instance 2", "read history", "write history", "record move"}, "move expired while waiting for the replacement", 2},
		{"no replacement means history and record only", workload.MigrationPhaseAccepted, migrationExpiredReason, 0, nil, 0, "", []string{"read history", "write history", "record move"}, "the cause in full", -1},
		{"clearing the replacement fails first", workload.MigrationPhaseSurgePending, migrationExpiredReason, 0, &one, 1, "clear surge Migrate op (instance=1): refused", []string{"instance 1"}, "", 1},
		{"restoring the source fails before history", workload.MigrationPhaseSurgePending, migrationExpiredReason, 0, &one, 2, "restore source (instance=0): refused", []string{"instance 1", "instance 0"}, "", 1},
	}
	for _, test := range cases {
		t.Run(test.name, test.check)
	}
}

// check fails one move with an unhealthy source pod and records each status and history write.
func (test migrationFailureCase) check(t *testing.T) {
	f := newMultiInstanceMigFixture(t, 2)
	f.withFakeClock()
	if test.source < 2 {
		wedgePod(t, f, migPodsForInstance(t, f, test.source)[0], "CrashLoopBackOff")
	}
	request := mkMigRecordWithDeadline("move", test.source, "node-a", time.Now().Add(-time.Minute))
	request.SurgeInstance, request.Phase = test.replacement, test.phase
	request.HintTargetNodes = []string{"node-b", "node-c"}
	f.records = []workload.MigrationRecord{request}
	input, deps, calls, refusal := f.input(t), f.deps(), []string{}, errors.New("refused")
	test.watchWrites(f, &input, &deps, &calls, refusal)
	err := failMigrationThroughRecord(t.Context(), deps, input, f.plan, &input.ObservedState.Migrations[0],
		"the cause in full", test.reason, "the source is unhealthy")
	if test.wantError == "" && err != nil || test.wantError != "" && (!errors.Is(err, refusal) || err.Error() != test.wantError) {
		t.Fatalf("error = %v, want %q", err, test.wantError)
	}
	if diff := cmp.Diff(test.wantCalls, calls); diff != "" {
		t.Errorf("calls (-want +got)\n%s", diff)
	}
	test.checkSaved(t, f)
}

// watchWrites records instance, history and record writes in the order OME requests them.
func (test migrationFailureCase) watchWrites(f *migFixture, input *workload.ReconcileInput, deps *workload.Deps, calls *[]string, refusal error) {
	writeInstance, writeRecord, instances := input.MutateInstance, input.MutateMigration, 0
	input.MutateInstance = func(ctx context.Context, index int32, mutate func(*workload.InstanceStatus) bool) error {
		instances++
		*calls = append(*calls, fmt.Sprintf("instance %d", index))
		if instances == test.rejectInstance {
			return refusal
		}
		return writeInstance(ctx, index, mutate)
	}
	input.MutateMigration = func(ctx context.Context, request string, mutate func(*workload.MigrationRecord) bool) error {
		*calls = append(*calls, "record "+request)
		return writeRecord(ctx, request, mutate)
	}
	deps.Client = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, history := obj.(*corev1.ConfigMap); history {
				*calls = append(*calls, "read history through client")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, history := obj.(*corev1.ConfigMap); history {
				*calls = append(*calls, "write history")
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	deps.APIReader = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, history := obj.(*corev1.ConfigMap); history {
				*calls = append(*calls, "read history")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
}

// checkSaved checks the record, the history row and whether the source was restored.
func (test migrationFailureCase) checkSaved(t *testing.T, f *migFixture) {
	t.Helper()
	saved := f.record(t, "move")
	if test.wantError != "" {
		history, err := audit.LoadLedgerForOwner(t.Context(), f.c, f.isvc)
		if err != nil || saved.Phase != test.phase || saved.CompletedAt != nil || len(history.Entries) != 0 {
			t.Fatalf("saved = %+v, history = %+v, error = %v", saved, history.Entries, err)
		}
		return
	}
	entry := ledgerRow(t, f, "move")
	if saved.Phase != workload.MigrationPhaseFailed || saved.Message != "the cause in full" || saved.CompletedAt == nil ||
		entry.Phase != audit.PhaseFailed || entry.Outcome != test.wantOutcome || entry.Component != "engine" ||
		entry.SourceInstance != test.source || entry.SurgeInstance != test.wantSurge || entry.FromNode != "node-a" ||
		entry.Reason != "maintenance" || cmp.Diff([]string{"node-b", "node-c"}, entry.HintTargetNodes) != "" {
		t.Errorf("saved = %+v, history = %+v", saved, entry)
	}
	source := findInstanceStatusOnIRForFixture(t, f, test.source)
	if test.replacement == nil {
		if source == nil || source.Phase != v1beta1.OMENativeInstanceReady || source.LastFailure != nil {
			t.Errorf("a move with no replacement changed its source: %+v", source)
		}
	} else if test.source < 2 && (source == nil || source.Phase != v1beta1.OMENativeInstanceFailed ||
		source.LastFailure == nil || source.LastFailure.Reason != test.reason || source.LastFailure.Message != "the source is unhealthy") {
		t.Errorf("restored source = %+v", source)
	}
}

type migrationExpiryErrorCase struct {
	name        string
	phase       workload.MigrationPhase
	replacement *int32
	message     string
	wantError   string
}

// TestExpiredMigrationReturnsTheReadOrWriteError checks that a failed attempt leaves the request open.
func TestExpiredMigrationReturnsTheReadOrWriteError(t *testing.T) {
	replacement := int32(1)
	cases := []migrationExpiryErrorCase{
		{"restarting the deadline fails", workload.MigrationPhaseAccepted, nil, "waiting for the roll", "refused"},
		{"reading the draining source fails", workload.MigrationPhaseDraining, &replacement, "", "list source pods: refused"},
		{"closing the failed record fails", workload.MigrationPhaseAccepted, nil, "", "refused"},
	}
	for _, test := range cases {
		t.Run(test.name, test.check)
	}
}

// check refuses a read or write and verifies that no event reports the move as finished.
func (test migrationExpiryErrorCase) check(t *testing.T) {
	f := newSinglePodMigFixture(t)
	f.recorder = record.NewFakeRecorder(4)
	request := mkMigRecordWithDeadline("move", 0, "node-a", time.Now().Add(-time.Minute))
	request.SurgeInstance, request.Phase, request.Message = test.replacement, test.phase, test.message
	f.records = []workload.MigrationRecord{request}
	input, deps := f.input(t), f.deps()
	refusal := errors.New("refused")
	input.MutateMigration = func(context.Context, string, func(*workload.MigrationRecord) bool) error { return refusal }
	deps.APIReader = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return refusal },
	})
	move := migrationExpiry{dependencies: deps, input: input, plan: f.plan, record: &input.ObservedState.Migrations[0]}
	closed, err := expireMigrationRecord(t.Context(), move)
	if closed || !errors.Is(err, refusal) || err.Error() != test.wantError {
		t.Fatalf("closed = %t, error = %v, want %q", closed, err, test.wantError)
	}
	if diff := cmp.Diff(request, *f.record(t, "move")); diff != "" {
		t.Errorf("record (-want +got)\n%s", diff)
	}
	if events := recordedEvents(t, f); len(events) != 0 {
		t.Errorf("unexpected events %v", events)
	}
}

type migrationEventRecipientCase struct {
	name        string
	replacement *int32
	promoted    bool
	wantEvent   string
}

// TestExpiredMigrationEventsGoToTheParentService checks who receives each expiry event when a replica owns the pods.
func TestExpiredMigrationEventsGoToTheParentService(t *testing.T) {
	replacement := int32(1)
	cases := []migrationEventRecipientCase{
		{"the move completed", &replacement, true, "Normal MigrationCompleted "},
		{"the move expired with a replacement", &replacement, false, "Warning MigrationExpired "},
		{"the move expired without a replacement", nil, false, "Warning MigrationExpired "},
	}
	for _, test := range cases {
		t.Run(test.name, test.check)
	}
}

// check runs one expired request whose owner is the replica and whose event target is the parent service.
func (test migrationEventRecipientCase) check(t *testing.T) {
	f := newSinglePodMigFixture(t)
	if test.promoted {
		seedMigrationCompletionTailWindow(t, f, true, nil)
	}
	request := mkMigRecordWithDeadline("move", 0, "node-a", time.Now().Add(-time.Minute))
	request.SurgeInstance = test.replacement
	if test.replacement != nil {
		request.Phase = workload.MigrationPhaseSurgePending
	}
	f.records = []workload.MigrationRecord{request}
	input, deps := f.input(t), f.deps()
	input.OwnerObject, input.OwnerGVK = f.getIR(t), v1beta1.SchemeGroupVersion.WithKind("InferenceReplica")
	input.LedgerOwner, input.LedgerOwnerGVK = f.isvc, v1beta1.SchemeGroupVersion.WithKind("InferenceService")
	input.EventTarget = f.isvc
	events := &migrationEventRecipients{FakeRecorder: record.NewFakeRecorder(4)}
	deps.Recorder = events

	move := migrationExpiry{dependencies: deps, input: input, plan: f.plan, record: &input.ObservedState.Migrations[0]}
	closed, err := expireMigrationRecord(t.Context(), move)
	if !closed || err != nil {
		t.Fatalf("closed = %t, error = %v", closed, err)
	}
	if len(events.recipients) != 1 || events.recipients[0] != runtime.Object(f.isvc) {
		t.Fatalf("event recipients = %v, want only the service %s", events.recipients, f.isvc.Name)
	}
	if event := <-events.Events; !strings.HasPrefix(event, test.wantEvent) {
		t.Errorf("event = %q, want it to start with %q", event, test.wantEvent)
	}
}

// migrationTailReadyCase is one return path of migrationTailReady: the
// fixture drives a move to Draining with the drain settled, the row
// mutates that state, and the check calls the function directly.
type migrationTailReadyCase struct {
	name      string
	policy    *workload.ForceDeletePolicy
	setup     func(t *testing.T, f *migFixture, clk *clocktesting.FakeClock)
	tweak     func(*workload.ReconcileInput)
	failReads string
	wantReady bool
	wantError string
}

// TestMigrationTailReady locks every return path of migrationTailReady:
// the ready states, the waiting states, and the exact error of each
// failed read. The record-level tests above hold the same rules through
// ExpireMigrations; these rows hold the function itself.
func TestMigrationTailReady(t *testing.T) {
	cases := append(migrationTailReadyCases(), migrationCannotFinishCases()...)
	cases = append(cases, migrationTailErrorCases()...)
	for _, test := range cases {
		t.Run(test.name, test.check)
	}
}

// migrationTailReadyCases holds the states where the tail may close.
func migrationTailReadyCases() []migrationTailReadyCase {
	policy := tailForceDeletePolicy()
	return []migrationTailReadyCase{
		{name: "a drained source with a serving surge is ready", wantReady: true},
		{name: "no source pods is ready without asking the surge", setup: tailSetupSourceGoneSurgeBroken, failReads: "surge-pods", wantReady: true},
		{name: "a source grazing the deadline within the slack stays ready", policy: policy, setup: tailSetupWithinSlack, wantReady: true},
		{name: "a source past its deadline with no policy stays ready", setup: tailSetupPastSlackNoPolicy, wantReady: true},
		{name: "a policy with no terminating pod stays ready", policy: policy, wantReady: true},
		{name: "a source pod with no routed service is skipped", setup: tailSetupStripSourceHash, wantReady: true},
	}
}

// migrationCannotFinishCases lists the reasons an overdue move cannot finish.
func migrationCannotFinishCases() []migrationTailReadyCase {
	policy := tailForceDeletePolicy()
	return []migrationTailReadyCase{
		{name: "an unready replacement ends the check before the endpoint read", setup: tailSetupBrokenSurge, failReads: "surge-slices", wantReady: false},
		{name: "a replacement with no pods cannot finish the move", setup: tailSetupDeleteSurgePods, wantReady: false},
		{name: "a replacement outside traffic cannot finish the move", setup: tailSetupSurgeOutOfRotation, wantReady: false},
		{name: "the move needs all published replacement pods available", tweak: tailSurgeShortAvailable, wantReady: false},
		{name: "the move needs a published replacement pod", tweak: tailSurgeNoPublished, wantReady: false},
		{name: "a source still receiving traffic prevents completion", setup: tailSetupSourceStillRouted, wantReady: false},
		{name: "a source beyond the configured deletion allowance prevents completion", policy: policy, setup: tailSetupPastSlack, wantReady: false},
		{name: "the deletion allowance ends the check before the drain read", policy: policy, setup: tailSetupPastSlackRelabeled, failReads: "source-slices", wantReady: false},
		{name: "a replacement outside traffic ends the check before the drain read", setup: tailSetupGatesFailingDrainFailing, failReads: "source-slices", wantReady: false},
	}
}

// migrationTailErrorCases holds the failed reads and their exact errors.
func migrationTailErrorCases() []migrationTailReadyCase {
	return []migrationTailReadyCase{
		{name: "a failed source list reports the source read", failReads: "source-pods", wantError: "source-list"},
		{name: "failed reads name the source first", failReads: "all-pods", wantError: "source-list"},
		{name: "a failed surge list reports the surge read", failReads: "surge-pods", wantError: "surge-list"},
		{name: "a failed rotation read names the surge pod", failReads: "surge-slices", wantError: "rotation"},
		{name: "a failed drain read names the source pod", setup: tailSetupRelabelSourceHash, failReads: "source-slices", wantError: "drain"},
	}
}

// check drives the fixture to a settled Draining state, applies the
// row's mutation, and compares the function's answer and error text.
func (test migrationTailReadyCase) check(t *testing.T) {
	t.Helper()
	f := newSinglePodMigFixture(t)
	clk := f.withFakeClock()
	f.forceDelete = test.policy
	const uuid = "mig-tail-lock"
	f.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(uuid, 0, "node-a", clk.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, f, uuid)
	f.react(t)
	if test.setup != nil {
		test.setup(t, f, clk)
	}
	input := f.input(t)
	if test.tweak != nil {
		test.tweak(&input)
	}
	refusal := errors.New("refused")
	deps := test.readerWithRefusal(t, f, refusal)
	ready, err := migrationTailReady(context.Background(), deps, input, f.plan, 0, 1)
	if ready != test.wantReady {
		t.Fatalf("%s: ready = %v, want %v (error %v)", test.name, ready, test.wantReady, err)
	}
	if test.wantError == "" {
		if err != nil {
			t.Fatalf("%s: error = %v, want none", test.name, err)
		}
		return
	}
	want := expectedMigrationReadError(t, f, test.wantError)
	if !errors.Is(err, refusal) || err.Error() != want {
		t.Fatalf("%s: error = %v, want %q wrapping the refused read", test.name, err, want)
	}
}

// tailForceDeletePolicy is the Terminating-pod escalation the past-deadline rows run
// under: five minutes past a pod's deletion deadline it counts as past its deadline.
func tailForceDeletePolicy() *workload.ForceDeletePolicy {
	return &workload.ForceDeletePolicy{OverdueSlack: 5 * time.Minute, NodeUnreachableThreshold: time.Minute}
}

// tailSetupSourceGoneSurgeBroken deletes the source pods and breaks the
// surge, so only the no-source-pods rule can report ready.
func tailSetupSourceGoneSurgeBroken(t *testing.T, f *migFixture, clock *clocktesting.FakeClock) {
	t.Helper()
	tailDeleteInstancePods(t, f, 0)
	tailSetupBrokenSurge(t, f, clock)
}

// tailSetupBrokenSurge breaks the surge pod's containers.
func tailSetupBrokenSurge(t *testing.T, f *migFixture, _ *clocktesting.FakeClock) {
	t.Helper()
	for _, pod := range migPodsForInstance(t, f, 1) {
		wedgePod(t, f, pod, "CrashLoopBackOff")
	}
}

// tailSetupDeleteSurgePods removes every surge pod.
func tailSetupDeleteSurgePods(t *testing.T, f *migFixture, _ *clocktesting.FakeClock) {
	t.Helper()
	tailDeleteInstancePods(t, f, 1)
}

// tailSetupSurgeOutOfRotation marks the surge endpoint not ready while
// the surge pod itself stays runtime ready.
func tailSetupSurgeOutOfRotation(t *testing.T, f *migFixture, _ *clocktesting.FakeClock) {
	t.Helper()
	pods := migPodsForInstance(t, f, 1)
	tailFlipEndpointReady(t, f, pods[0].Name, false)
}

// tailSetupSourceStillRouted marks the source endpoint ready again, as
// before the endpoint controller settles the drain.
func tailSetupSourceStillRouted(t *testing.T, f *migFixture, _ *clocktesting.FakeClock) {
	t.Helper()
	pods := migPodsForInstance(t, f, 0)
	tailFlipEndpointReady(t, f, pods[0].Name, true)
}

// tailSetupPastSlack leaves the source pod Terminating far past
// its deletion deadline plus the policy's slack.
func tailSetupPastSlack(t *testing.T, f *migFixture, clk *clocktesting.FakeClock) {
	t.Helper()
	tailHoldSourceTerminating(t, f)
	clk.Step(31 * time.Minute)
}

// tailSetupPastSlackRelabeled leaves the source pod Terminating
// past the slack and moves it onto its own routed service, so the
// past-slack check answers before the drain read runs.
func tailSetupPastSlackRelabeled(t *testing.T, f *migFixture, clk *clocktesting.FakeClock) {
	t.Helper()
	tailSetupRelabelSourceHash(t, f, clk)
	tailSetupPastSlack(t, f, clk)
}

// tailSetupWithinSlack leaves the source pod Terminating just
// past its deletion deadline, inside the policy's slack.
func tailSetupWithinSlack(t *testing.T, f *migFixture, clk *clocktesting.FakeClock) {
	t.Helper()
	tailHoldSourceTerminating(t, f)
	clk.Step(2 * time.Minute)
}

// tailSetupPastSlackNoPolicy leaves the source pod Terminating with no
// policy configured: the past-slack check must not fire.
func tailSetupPastSlackNoPolicy(t *testing.T, f *migFixture, clk *clocktesting.FakeClock) {
	t.Helper()
	tailHoldSourceTerminating(t, f)
	clk.Step(6 * time.Hour)
}

// tailSetupGatesFailingDrainFailing marks the surge endpoint not ready
// and moves the source pod onto its own routed service, so the surge
// gates answer before the drain read runs.
func tailSetupGatesFailingDrainFailing(t *testing.T, f *migFixture, clk *clocktesting.FakeClock) {
	t.Helper()
	tailSetupRelabelSourceHash(t, f, clk)
	tailSetupSurgeOutOfRotation(t, f, clk)
}

// tailSetupStripSourceHash removes the source pod's revision label, so
// it has no routed service and the drain loop must skip it.
func tailSetupStripSourceHash(t *testing.T, f *migFixture, _ *clocktesting.FakeClock) {
	t.Helper()
	pods := migPodsForInstance(t, f, 0)
	delete(pods[0].Labels, query.LabelRevisionHash)
	if err := f.c.Update(context.Background(), pods[0]); err != nil {
		t.Fatalf("strip source pod hash label: %v", err)
	}
}

// tailSetupRelabelSourceHash moves the source pod onto its own routed
// service, so the drain read can fail while rotation still passes.
func tailSetupRelabelSourceHash(t *testing.T, f *migFixture, _ *clocktesting.FakeClock) {
	t.Helper()
	pods := migPodsForInstance(t, f, 0)
	pods[0].Labels[query.LabelRevisionHash] = "tailfailhash"
	if err := f.c.Update(context.Background(), pods[0]); err != nil {
		t.Fatalf("relabel source pod hash: %v", err)
	}
}

// tailSurgeShortAvailable publishes the surge short of its count.
func tailSurgeShortAvailable(input *workload.ReconcileInput) {
	for i := range input.ObservedState.InstanceStatuses {
		if input.ObservedState.InstanceStatuses[i].Index == 1 {
			input.ObservedState.InstanceStatuses[i].AvailablePodCount = 0
		}
	}
}

// tailSurgeNoPublished publishes the surge with no pods at all.
func tailSurgeNoPublished(input *workload.ReconcileInput) {
	for i := range input.ObservedState.InstanceStatuses {
		if input.ObservedState.InstanceStatuses[i].Index == 1 {
			input.ObservedState.InstanceStatuses[i].PodCount = 0
			input.ObservedState.InstanceStatuses[i].AvailablePodCount = 0
		}
	}
}

// tailDeleteInstancePods removes every live pod of one instance from
// the fake apiserver.
func tailDeleteInstancePods(t *testing.T, f *migFixture, idx int32) {
	t.Helper()
	for _, pod := range migPodsForInstance(t, f, idx) {
		if err := f.c.Delete(context.Background(), pod); err != nil {
			t.Fatalf("delete instance %d pod %s: %v", idx, pod.Name, err)
		}
	}
}

// tailHoldSourceTerminating holds the source pod with a finalizer and
// deletes it, so the fake client keeps it Terminating the way a kubelet that stopped reporting would.
func tailHoldSourceTerminating(t *testing.T, f *migFixture) {
	t.Helper()
	srcPodName := query.PodName(f.isvc.Name, f.component, 0, "default", 0)
	srcPod := &corev1.Pod{}
	key := types.NamespacedName{Namespace: f.isvc.Namespace, Name: srcPodName}
	if err := f.c.Get(context.Background(), key, srcPod); err != nil {
		t.Fatalf("get source pod: %v", err)
	}
	srcPod.Finalizers = append(srcPod.Finalizers, "test.ome.io/block")
	if err := f.c.Update(context.Background(), srcPod); err != nil {
		t.Fatalf("hold source pod: %v", err)
	}
	if err := f.c.Delete(context.Background(), srcPod); err != nil {
		t.Fatalf("delete source pod: %v", err)
	}
}

// tailFlipEndpointReady rewrites the Ready flag of the endpoint that
// names one pod.
func tailFlipEndpointReady(t *testing.T, f *migFixture, podName string, ready bool) {
	t.Helper()
	ctx := context.Background()
	slices := &discoveryv1.EndpointSliceList{}
	if err := f.c.List(ctx, slices, client.InNamespace(f.isvc.Namespace)); err != nil {
		t.Fatalf("list slices: %v", err)
	}
	for i := range slices.Items {
		for j := range slices.Items[i].Endpoints {
			if ref := slices.Items[i].Endpoints[j].TargetRef; ref != nil && ref.Name == podName {
				slices.Items[i].Endpoints[j].Conditions.Ready = &ready
				if err := f.c.Update(ctx, &slices.Items[i]); err != nil {
					t.Fatalf("update slice: %v", err)
				}
				return
			}
		}
	}
	t.Fatalf("no endpoint names pod %s", podName)
}

// readerWithRefusal fails the test if OME attempts a read the row expects it to skip.
func (test migrationTailReadyCase) readerWithRefusal(t *testing.T, f *migFixture, refusal error) workload.Deps {
	t.Helper()
	deps := f.deps()
	if test.failReads == "" {
		return deps
	}
	surgeSvc, sourceSvc := tailLiveServices(t, f)
	deps.APIReader = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, inner client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if !tailRefuseList(list, opts, test.failReads, surgeSvc, sourceSvc) {
				return inner.List(ctx, list, opts...)
			}
			if test.wantError == "" {
				t.Errorf("unexpected %s read", test.failReads)
			}
			return refusal
		},
	})
	return deps
}

// tailLiveServices names the routed services of the live surge and
// source pods, read from their revision labels.
func tailLiveServices(t *testing.T, f *migFixture) (surgeSvc, sourceSvc string) {
	t.Helper()
	if pods := migPodsForInstance(t, f, 1); len(pods) > 0 {
		surgeSvc = query.PerRevisionServiceName(f.isvc.Name, f.component, pods[0].Labels[query.LabelRevisionHash])
	}
	if pods := migPodsForInstance(t, f, 0); len(pods) > 0 {
		sourceSvc = query.PerRevisionServiceName(f.isvc.Name, f.component, pods[0].Labels[query.LabelRevisionHash])
	}
	return surgeSvc, sourceSvc
}

// tailRefuseList reports whether one list call is the row's refused
// read, matched on the call's label selector.
func tailRefuseList(list client.ObjectList, opts []client.ListOption, failReads, surgeSvc, sourceSvc string) bool {
	applied := &client.ListOptions{}
	for _, opt := range opts {
		opt.ApplyToList(applied)
	}
	selector := ""
	if applied.LabelSelector != nil {
		selector = applied.LabelSelector.String()
	}
	switch list.(type) {
	case *corev1.PodList:
		return tailRefusePodList(selector, failReads)
	case *discoveryv1.EndpointSliceList:
		return tailRefuseSliceList(selector, failReads, surgeSvc, sourceSvc)
	default:
		return false
	}
}

// tailRefusePodList matches a pod list against the refused instance.
func tailRefusePodList(selector, failReads string) bool {
	switch failReads {
	case "all-pods":
		return true
	case "source-pods":
		return strings.Contains(selector, query.LabelInstanceIdx+"=0")
	case "surge-pods":
		return strings.Contains(selector, query.LabelInstanceIdx+"=1")
	default:
		return false
	}
}

// tailRefuseSliceList matches a slice list against the refused service.
func tailRefuseSliceList(selector, failReads, surgeSvc, sourceSvc string) bool {
	switch failReads {
	case "surge-slices":
		return surgeSvc != "" && strings.Contains(selector, "="+surgeSvc)
	case "source-slices":
		return sourceSvc != "" && strings.Contains(selector, "="+sourceSvc)
	default:
		return false
	}
}

// expectedMigrationReadError builds the row's exact error text from the live pods
// and services.
func expectedMigrationReadError(t *testing.T, f *migFixture, kind string) string {
	t.Helper()
	surgeSvc, sourceSvc := tailLiveServices(t, f)
	switch kind {
	case "source-list":
		return "list source pods: refused"
	case "surge-list":
		return "list surge pods: refused"
	case "rotation":
		pods := migPodsForInstance(t, f, 1)
		return fmt.Sprintf("check rotation on surge pod %s: list EndpointSlices for service %s/%s: refused",
			pods[0].Name, f.isvc.Namespace, surgeSvc)
	case "drain":
		pods := migPodsForInstance(t, f, 0)
		return fmt.Sprintf("check drain on source pod %s: list EndpointSlices for service %s/%s: refused",
			pods[0].Name, f.isvc.Namespace, sourceSvc)
	default:
		t.Fatalf("unknown error kind %q", kind)
		return ""
	}
}

// Both halves of this move have one leader and two workers. The leader can serve
// while a worker's readiness or deletion prevents the move from finishing.
func TestMigrationChecksEveryPodAtExpiry(t *testing.T) {
	t.Run("a replacement worker loses readiness", func(t *testing.T) {
		fixture, _ := drainingMigrationWithWorkers(t)
		worker := secondMigrationWorker(t, fixture, 1)
		wedgePod(t, fixture, worker, "CrashLoopBackOff")
		requireMigrationCompletionDecision(t, fixture, false)
	})
	t.Run("a source worker exceeds its deletion allowance", func(t *testing.T) {
		fixture, clock := drainingMigrationWithWorkers(t)
		worker := secondMigrationWorker(t, fixture, 0)
		worker.Finalizers = append(worker.Finalizers, "example.com/hold")
		if err := fixture.c.Update(t.Context(), worker); err != nil {
			t.Fatal(err)
		}
		if err := fixture.c.Delete(t.Context(), worker); err != nil {
			t.Fatal(err)
		}
		deleting := secondMigrationWorker(t, fixture, 0)
		if deleting.DeletionTimestamp == nil {
			t.Fatal("the source worker must be terminating")
		}
		deadline := query.DeletionDeadline(deleting, fixture.input(t).DesiredSpec.Lifecycle)
		clock.SetTime(deadline.Add(fixture.forceDelete.OverdueSlack))
		requireMigrationCompletionDecision(t, fixture, true)
		clock.Step(time.Nanosecond)
		requireMigrationCompletionDecision(t, fixture, false)
	})
}

func drainingMigrationWithWorkers(t *testing.T) (*migFixture, *clocktesting.FakeClock) {
	t.Helper()
	fixture := newGangMigFixture(t)
	clock := fixture.withFakeClock()
	fixture.forceDelete = &workload.ForceDeletePolicy{OverdueSlack: 5 * time.Minute}
	const request = "move-workers"
	fixture.records = []workload.MigrationRecord{
		mkMigRecordWithDeadline(request, 0, "node-b", clock.Now().Add(30*time.Minute)),
	}
	driveToDrainingDrainIncomplete(t, fixture, request)
	fixture.react(t)
	requireMigrationCompletionDecision(t, fixture, true)
	return fixture, clock
}

func secondMigrationWorker(t *testing.T, fixture *migFixture, instance int32) *corev1.Pod {
	t.Helper()
	name := query.PodName(fixture.isvc.Name, fixture.component, instance, workload.RunnerWorker, 1)
	pod := &corev1.Pod{}
	if err := fixture.c.Get(t.Context(), client.ObjectKey{Namespace: fixture.isvc.Namespace, Name: name}, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func requireMigrationCompletionDecision(t *testing.T, fixture *migFixture, wantReady bool) {
	t.Helper()
	ready, err := migrationTailReady(t.Context(), fixture.deps(), fixture.input(t), fixture.plan, 0, 1)
	if err != nil || ready != wantReady {
		t.Fatalf("migration ready to finish = %t, want %t (error %v)", ready, wantReady, err)
	}
}

// Migration expiry allows time for a worker's kubelet to finish shutting it down.

func TestSourcePodPastSlack_AShortenedWorkerIsReadOnItsKubeletsCount(t *testing.T) {
	policy := &workload.ForceDeletePolicy{OverdueSlack: 10 * time.Second, NodeUnreachableThreshold: time.Minute}
	worker := func(past time.Duration) *corev1.Pod {
		return endingIn(memberPod("svc-engine-0-worker-0", workload.RunnerWorker, 1), 30, -past)
	}
	cases := []struct {
		name   string
		policy *workload.ForceDeletePolicy
		field  time.Duration
		pod    *corev1.Pod
		want   bool
	}{
		{name: "no policy", field: 30 * time.Second, pod: worker(10 * time.Minute)},
		{name: "the field unset, 20 s past the deletion time", policy: policy, pod: worker(20 * time.Second), want: true},
		{name: "the field at 30 s, 20 s past the deletion time", policy: policy, field: 30 * time.Second, pod: worker(20 * time.Second)},
		{name: "the field at 30 s, 40 s past the deletion time", policy: policy, field: 30 * time.Second, pod: worker(40 * time.Second)},
		{name: "the field at 30 s, 41 s past the deletion time", policy: policy, field: 30 * time.Second, pod: worker(41 * time.Second), want: true},
		{name: "a pod nobody deleted", policy: policy, pod: memberPod("svc-engine-0-worker-0", workload.RunnerWorker, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := fdInput(fdISVC("svc"), tc.policy)
			if tc.field > 0 {
				input.DesiredSpec.Lifecycle.LeaderGoneGracePeriod = &metav1.Duration{Duration: tc.field}
			}
			if got := sourcePodPastSlack(input, tc.pod); got != tc.want {
				t.Fatalf("sourcePodPastSlack = %v, want %v", got, tc.want)
			}
		})
	}
}
