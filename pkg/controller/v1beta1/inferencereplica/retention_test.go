package inferencereplica

import (
	"context"
	"flag"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// withRetentionConfig wires a fake clientset serving an
// inferenceservice-config ConfigMap whose lifecycle block carries the
// given revisionHistoryLimit, exercising the config-default resolution
// path of the retention sweep.
func withRetentionConfig(r *Reconciler, limit int32) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inferenceservice-config",
			Namespace: "ome",
		},
		Data: map[string]string{
			"lifecycle": fmt.Sprintf(`{"revisionHistoryLimit":%d}`, limit),
		},
	}
	r.Clientset = kubefake.NewSimpleClientset(cm)
}

// TestReconcile_RetainsControllerRevisions is the end-to-end retention
// wire-in test for the CONFIG-DEFAULT path: the retention cap comes from
// lifecycle.revisionHistoryLimit in the operator ConfigMap (no per-IR
// spec limit). It seeds far more than the cap in non-live
// ControllerRevisions plus one live revision (pinned via the IR's
// CurrentRevision), drives a reconcile, and asserts:
//
//   - the live revision survives even though it is the OLDEST seeded CR
//     (proving the live-name union, not just recency, protects it);
//   - non-live revisions beyond the configured cap are deleted;
//   - the newest cap-many non-live CRs remain, plus the 1 live one.
//
// This exercises the real reconcile defer path (sweepRevisions →
// resolveRevisionRetentionLimit → revision.RetainControllerRevisions +
// revision.LiveRevisionNames) against the fake client, so it
// covers the call-site wiring the unit tests in workload/revision/
// cannot reach. The per-Instance RunningRevision union is covered
// separately by TestSweepRevisions_HonorsRunningRevisionUnion below
// (kept off the reconcile path so the workload dispatcher doesn't try
// to load the pinned CR's payload).
func TestReconcile_RetainsControllerRevisions(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)

	// The live revision is the OLDEST (.Revision=1) so retention by
	// recency alone would delete it — only the live-name union saves it.
	liveCR := seedControllerRevision(ir, "live", 1)

	// Pin it live via the Component-level CurrentRevision. No
	// InstanceStatuses are set so the workload dispatcher stays on the
	// Create path and never tries to load the pinned CR's payload (which
	// the seed leaves empty); the retention assertion is unaffected.
	ir.Status.CurrentRevision = liveCR.Name

	// Seed testRevisionRetention+5 non-live CRs with strictly higher
	// (newer) revision numbers than the live one. Retention must keep the
	// newest testRevisionRetention of these and drop the oldest 5.
	const extra = 5
	nonLive := make([]*appsv1.ControllerRevision, 0, testRevisionRetention+extra)
	for i := 0; i < testRevisionRetention+extra; i++ {
		// .Revision starts at 2 (above the live CR's 1) and increases.
		cr := seedControllerRevision(ir, fmt.Sprintf("nonlive%02d", i), int64(i+2))
		nonLive = append(nonLive, cr)
	}

	objs := []client.Object{ir, liveCR}
	for _, cr := range nonLive {
		objs = append(objs, cr)
	}
	r, c := newReconciler(t, objs...)
	withRetentionConfig(r, testRevisionRetention)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"reconcile should not fail; retention is best-effort and non-fatal")

	survivors := listRevisionNames(t, c, ir.Namespace)

	// The live (oldest) CR must survive purely on the live-name union.
	g.Expect(survivors).To(gomega.HaveKey(liveCR.Name),
		"live revision (oldest) must never be swept even past the retention bound")

	// The oldest `extra` non-live CRs (lowest .Revision) must be gone.
	for i := 0; i < extra; i++ {
		g.Expect(survivors).NotTo(gomega.HaveKey(nonLive[i].Name),
			"oldest non-live revision %s should have been swept", nonLive[i].Name)
	}

	// The newest testRevisionRetention non-live CRs must remain.
	for i := extra; i < len(nonLive); i++ {
		g.Expect(survivors).To(gomega.HaveKey(nonLive[i].Name),
			"newest non-live revision %s must be retained", nonLive[i].Name)
	}

	// The reconcile may itself ensure one fresh CR for the live PodSpec.
	// Floor the count: at least the live + the retained non-live window.
	// Upper-bound it so a regression that disables the sweep (leaving all
	// testRevisionRetention+extra non-live CRs) fails loudly.
	g.Expect(len(survivors)).To(gomega.BeNumerically("<", 1+testRevisionRetention+extra),
		"retention must have deleted at least the oldest non-live revisions")
	g.Expect(len(survivors)).To(gomega.BeNumerically(">=", 1+testRevisionRetention),
		"live revision plus the newest retention window must all survive")
}

// TestReconcile_SpecLimitOverridesConfigDefault is the end-to-end test
// for the ANNOTATION path: Spec.RevisionHistoryLimit (projected from
// the parent ISVC's ome.io/revision-history-limit annotation) wins over
// the operator-level config default. With a spec limit of 1 and a
// config default of testRevisionRetention, at most ONE seeded non-live
// revision survives a reconcile — and the live revision still survives.
func TestReconcile_SpecLimitOverridesConfigDefault(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.RevisionHistoryLimit = ptr.To(int32(1))

	liveCR := seedControllerRevision(ir, "live", 1)
	ir.Status.CurrentRevision = liveCR.Name

	const seeded = 4
	nonLive := make([]*appsv1.ControllerRevision, 0, seeded)
	for i := 0; i < seeded; i++ {
		nonLive = append(nonLive, seedControllerRevision(ir, fmt.Sprintf("nonlive%02d", i), int64(i+2)))
	}

	objs := []client.Object{ir, liveCR}
	for _, cr := range nonLive {
		objs = append(objs, cr)
	}
	r, c := newReconciler(t, objs...)
	// The config default is present AND higher — the per-IR spec limit
	// must still win.
	withRetentionConfig(r, testRevisionRetention)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	survivors := listRevisionNames(t, c, ir.Namespace)
	g.Expect(survivors).To(gomega.HaveKey(liveCR.Name),
		"live revision must survive regardless of the limit")
	// All seeded non-live CRs except the newest must be gone. The
	// reconcile may mint one fresh CR for the live PodSpec, but that one
	// is live (UpdateRevision) — it never consumes the non-live budget.
	for i := 0; i < seeded-1; i++ {
		g.Expect(survivors).NotTo(gomega.HaveKey(nonLive[i].Name),
			"with limit 1, older non-live revision %s must be swept", nonLive[i].Name)
	}
	g.Expect(survivors).To(gomega.HaveKey(nonLive[seeded-1].Name),
		"the single newest non-live revision must be retained")
}

// TestSweepRevisions_UnconfiguredPrunesNothing pins the graceful-
// degradation contract: with no per-IR spec limit and no operator
// config (nil clientset), the sweep is a no-op — nothing is deleted,
// because the binary carries no baked-in retention default.
func TestSweepRevisions_UnconfiguredPrunesNothing(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)

	const seeded = 15
	nonLive := make([]*appsv1.ControllerRevision, 0, seeded)
	for i := 0; i < seeded; i++ {
		nonLive = append(nonLive, seedControllerRevision(ir, fmt.Sprintf("nl%02d", i), int64(i+1)))
	}
	objs := []client.Object{ir}
	for _, cr := range nonLive {
		objs = append(objs, cr)
	}
	r, c := newReconciler(t, objs...)
	// No withRetentionConfig, no Spec.RevisionHistoryLimit.

	r.sweepRevisions(context.Background(), ir)

	survivors := listRevisionNames(t, c, ir.Namespace)
	for _, cr := range nonLive {
		g.Expect(survivors).To(gomega.HaveKey(cr.Name),
			"unconfigured retention must not delete %s", cr.Name)
	}
}

// TestSweepRevisions_NonFatalOnNilRecorder pins the best-effort
// contract at the helper boundary: sweepRevisions must not panic when
// the Recorder is nil (the reconciler tolerates a nil Recorder) and must
// not return an error channel that could fail the reconcile — it returns
// nothing. Seeds no CRs so the sweep is a clean no-op.
func TestSweepRevisions_NonFatalOnNilRecorder(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.RevisionHistoryLimit = ptr.To(int32(testRevisionRetention))
	r, _ := newReconciler(t, ir)
	r.Recorder = nil // explicit: the helper must tolerate this

	g.Expect(func() {
		r.sweepRevisions(context.Background(), ir)
	}).NotTo(gomega.Panic(),
		"sweepRevisions must be a safe no-op with no history and a nil Recorder")
}

// TestSweepRevisions_HonorsRunningRevisionUnion pins the migration-
// safety case at the helper boundary: a revision pinned ONLY by a
// per-Instance RunningRevision (not CurrentRevision / UpdateRevision)
// must survive retention even when it is the oldest CR and the bound is
// exceeded, and so must a revision only a row's TargetRevision names. This
// proves sweepRevisions reads both names of every row into the names the
// sweep protects — the guard that stops an in-flight migration's source CR
// from being swept out from under it. Calls sweepRevisions directly so the workload
// dispatcher (which would try to load the pinned CR's payload) stays out
// of the picture. The limit rides the per-IR spec path here; the config
// path is covered by TestReconcile_RetainsControllerRevisions.
func TestSweepRevisions_HonorsRunningRevisionUnion(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Spec.RevisionHistoryLimit = ptr.To(int32(testRevisionRetention))

	// migrationSource is the OLDEST CR, pinned ONLY via a per-Instance
	// RunningRevision — recency would delete it; the union must save it.
	// moveTarget is the next oldest, named only by the row's TargetRevision:
	// no row runs it and neither revision field of the status names it.
	migrationSource := seedControllerRevision(ir, "migsrc", 1)
	moveTarget := seedControllerRevision(ir, "target", 2)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, RunningRevision: migrationSource.Name, TargetRevision: moveTarget.Name},
	}

	const extra = 3
	nonLive := make([]*appsv1.ControllerRevision, 0, testRevisionRetention+extra)
	for i := 0; i < testRevisionRetention+extra; i++ {
		nonLive = append(nonLive, seedControllerRevision(ir, fmt.Sprintf("nl%02d", i), int64(i+3)))
	}

	objs := []client.Object{ir, migrationSource, moveTarget}
	for _, cr := range nonLive {
		objs = append(objs, cr)
	}
	r, c := newReconciler(t, objs...)

	r.sweepRevisions(context.Background(), ir)

	survivors := listRevisionNames(t, c, ir.Namespace)
	g.Expect(survivors).To(gomega.HaveKey(migrationSource.Name),
		"a revision pinned only by InstanceStatus.RunningRevision must survive retention")
	g.Expect(survivors).To(gomega.HaveKey(moveTarget.Name),
		"a revision named only by InstanceStatus.TargetRevision must survive retention")
	// Oldest `extra` non-live trimmed; newest testRevisionRetention kept.
	for i := 0; i < extra; i++ {
		g.Expect(survivors).NotTo(gomega.HaveKey(nonLive[i].Name),
			"oldest non-live revision %s should have been swept", nonLive[i].Name)
	}
	for i := extra; i < len(nonLive); i++ {
		g.Expect(survivors).To(gomega.HaveKey(nonLive[i].Name),
			"newest non-live revision %s must be retained", nonLive[i].Name)
	}
}

// TestRowRevisions_CarryTheNamesTheSweepProtects: the names the sweep reads
// off the stored rows are the live names the fully converted rows yield,
// over rows that run one revision, move toward a second, record an attempt
// at a third, and run none.
func TestRowRevisions_CarryTheNamesTheSweepProtects(t *testing.T) {
	rows := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: "rev-a"},
		{Index: 1, RunningRevision: "rev-a", TargetRevision: "rev-b"},
		{Index: 2, RunningRevision: "rev-b", TargetRevision: "rev-b", Operation: &v1beta1.InstanceOperation{TargetRevision: "rev-c"}},
		{Index: 3},
	}
	want := revision.LiveRevisionNames("rev-cur", "rev-upd", revision.RowRevisions(v1beta1convert.InstanceStatusSliceToWorkload(rows)))
	got := revision.LiveRevisionNames("rev-cur", "rev-upd", rowRevisions(rows))
	sort.Strings(want)
	sort.Strings(got)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the sweep protects %v; the converted rows name %v", got, want)
	}
}

// TestRowRevisions_CostTheSameBytesWhateverTheRowCount: reading the names
// the sweep protects off 4,000 rows allocates the bytes it allocates off
// 1,000, over rows that carry a readySince and a node each: no row is
// copied to read its two names. A copy of the rows, however small its
// record, costs bytes per row and four times as many at 4,000.
func TestRowRevisions_CostTheSameBytesWhateverTheRowCount(t *testing.T) {
	now := metav1.Now()
	cost := map[int]int64{}
	for _, n := range []int{1000, 4000} {
		rows := make([]v1beta1.OMENativeInstanceStatus, n)
		for i := range rows {
			rows[i] = v1beta1.OMENativeInstanceStatus{Index: int32(i), RunningRevision: "rev-a", TargetRevision: "rev-a", ReadySince: &now, NodesOccupied: []string{"node-1"}}
		}
		cost[n] = allocbudget.Bytes(func() { _ = revision.LiveRevisionNames("rev-cur", "rev-upd", rowRevisions(rows)) })
	}
	if cost[1000] != cost[4000] {
		t.Errorf("reading the revision names of 1,000 rows allocates %d bytes and of 4,000 rows %d bytes; want the same, since no row is copied", cost[1000], cost[4000])
	}
}

// Sweeping a settled revision history stays within the measured limits.

var updateRevisionSweepGoldens = flag.Bool("update-revision-sweep", false, "re-record testdata/revision_sweep_allocations.json from this run")

// revisionSweepShape is one replica the revision sweep runs over: its
// Instances, each a row the sweep reads two revision names off.
type revisionSweepShape struct {
	name string
	rows int
}

// revisionSweepShapes are the budget's shapes: the largest reference
// replica at 4,000 Instances, a quarter of it, and 160 gangs of eight. The
// sweep reads rows, not pods, so the gang shape is 160 rows.
func revisionSweepShapes() []revisionSweepShape {
	return []revisionSweepShape{
		{name: "readySince/1000", rows: 1000},
		{name: "readySince/4000", rows: 4000},
		{name: "gang/160x8", rows: 160},
	}
}

// revisionSweepFixture is one replica at rest whose history is one
// revision, the one every row runs, behind the fake apiserver: the pass's
// copy the sweep reads, the reconciler wired over one store for the cache
// and the live reader, and the counts of the history's lists and the
// writes the sweep makes.
type revisionSweepFixture struct {
	reconciler *Reconciler
	recorder   *record.FakeRecorder
	passCopy   *v1beta1.InferenceReplica
	revision   client.ObjectKey
	store      client.Client
	lists      *fakeclient.Calls
	writes     *fakeclient.Calls
}

// newRevisionSweepFixture builds the pass's copy as a pass holds it after
// its status write, every row Ready on the one revision with its own
// readySince, the history limit the chart sets on the spec, and the one
// revision stored. The cache and the live reader are one store, so the
// sweep's own list costs the same whichever reader answers it; the revision
// package's lock prices the two readers apart.
func newRevisionSweepFixture(tb testing.TB, shape revisionSweepShape) *revisionSweepFixture {
	tb.Helper()
	ir := baselineIR("llama-engine", "default", int32(shape.rows))
	ir.Spec.RevisionHistoryLimit = ptr.To(int32(testRevisionRetention))
	running := seedControllerRevision(ir, "a", 1)
	ir.Status = *irstatustest.LogicalStatus(irstatustest.ReadySinceRows(shape.rows))
	for i := range ir.Status.InstanceStatuses {
		ir.Status.InstanceStatuses[i].RunningRevision = running.Name
	}
	ir.Status.CurrentRevision, ir.Status.UpdateRevision = running.Name, running.Name

	lists := fakeclient.CountingVerb(fakeclient.List).OnKind(&appsv1.ControllerRevisionList{})
	writes := fakeclient.CountingWrites()
	store := fakeclient.New(tb, fakeclient.WithObjects(running), lists, writes)
	recorder := record.NewFakeRecorder(16)
	return &revisionSweepFixture{
		reconciler: &Reconciler{
			Client:    store,
			APIReader: store,
			Log:       logf.Log.WithName("revision-sweep"),
			Recorder:  recorder,
		},
		recorder: recorder,
		passCopy: ir,
		revision: client.ObjectKeyFromObject(running),
		store:    store,
		lists:    lists,
		writes:   writes,
	}
}

// run is one revision sweep, as the replica pass makes it after its status
// write.
func (f *revisionSweepFixture) run() {
	f.reconciler.sweepRevisions(context.Background(), f.passCopy)
}

// runCounting runs one sweep and returns the history's lists and the writes
// it made.
func (f *revisionSweepFixture) runCounting() (lists, writes int) {
	listsBefore, writesBefore := f.lists.Count(), f.writes.Count()
	f.run()
	return f.lists.Count() - listsBefore, f.writes.Count() - writesBefore
}

// historyWhole reports whether the one revision is still stored.
func (f *revisionSweepFixture) historyWhole(tb testing.TB) bool {
	tb.Helper()
	err := f.store.Get(context.Background(), f.revision, &appsv1.ControllerRevision{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		tb.Fatalf("read the stored revision: %v", err)
	}
	return true
}

// BenchmarkRevisionSweepAtRest is the cost of the revision sweep at the end
// of one pass over a replica at rest at fleet size, with the history's
// lists it makes beside the time.
func BenchmarkRevisionSweepAtRest(b *testing.B) {
	for _, shape := range revisionSweepShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newRevisionSweepFixture(b, shape)
			b.ReportAllocs()
			start := f.lists.Count()
			b.ResetTimer()
			for b.Loop() {
				f.run()
			}
			b.StopTimer()
			b.ReportMetric(float64(f.lists.Count()-start)/float64(b.N), "history-lists/op")
		})
	}
}

// TestRevisionSweepAtRestStaysWithinBudget holds the allocations and the
// bytes of the revision sweep at the end of one pass over a replica at
// rest, at 1,000 and 4,000 single-pod Instances and at 160 gangs of eight,
// to the recorded golden. The sweep reads the two revision names every row
// carries and lists the history once to find nothing over the limit; a
// history at rest is neither written nor warned about.
func TestRevisionSweepAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "revision_sweep_allocations.json"), *updateRevisionSweepGoldens)
	defer golden.Close()
	for _, shape := range revisionSweepShapes() {
		f := newRevisionSweepFixture(t, shape)
		lists, writes := f.runCounting()
		switch {
		case lists != 1:
			t.Errorf("%s: the sweep listed the history %d times; want once", shape.name, lists)
		case writes != 0:
			t.Errorf("%s: the sweep wrote %d times; a history at rest is not written", shape.name, writes)
		case !f.historyWhole(t):
			t.Errorf("%s: the sweep deleted the revision every row runs", shape.name)
		}
		if events := fakeclient.RecordedEvents(f.recorder); len(events) != 0 {
			t.Errorf("%s: the sweep raised %v; a sweep at rest raises nothing", shape.name, events)
		}
		golden.Check(shape.name+"/allocations", f.run)
		golden.CheckBytes(shape.name+"/bytes", f.run)
	}
}
