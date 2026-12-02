package inferenceservice

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	knapis "knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/rolloutrun"
	"sigs.k8s.io/ome/pkg/render"
)

// The copy the pass read shows the phase written at zero; the live object
// holds the phase written at one minute; the pass runs at two minutes.
var (
	boundaryCopyAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
	boundaryLiveAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 1, 0, 0, time.UTC))
	boundaryPassAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 2, 0, 0, time.UTC))
)

func TestRunBoundaryRetryComparesTheTimesOfDifferentRuns(t *testing.T) {
	tc := runBoundaryCases()[0]
	tc.liveRun = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryCopyAt,
	}}
	f := newRunBoundaryFlush(t, tc)
	working := f.persisted()
	working.Status.Rollout.LastRun.ClosedAt = &boundaryPassAt
	writes := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			if writes == 1 {
				concurrent := f.persisted()
				concurrent.Status.Rollout.LastRun.RunID = "run-b"
				concurrent.Status.Rollout.LastRun.ClosedAt = &boundaryLiveAt
				f.g.Expect(c.Status().Update(ctx, concurrent)).To(gomega.Succeed())
			}
			return c.SubResource(name).Update(ctx, obj, opts...)
		},
	})

	err := f.reconciler.FlushRunBoundary(working, constants.OMENative, nil)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(writes).To(gomega.Equal(2))
	got := f.persisted().Status.Rollout.LastRun
	f.g.Expect(got.RunID).To(gomega.Equal("run-a"), "the retry compares the pass at minute two with run-b at minute one")
	f.g.Expect(got.ClosedAt.Equal(&boundaryPassAt)).To(gomega.BeTrue())
}

func TestRunBoundaryRetryKeepsARollbackAtTheSameSecond(t *testing.T) {
	tc := runBoundaryCases()[0]
	tc.liveRun = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{RunID: "run-b", OpenedAt: boundaryLiveAt, PinnedAt: boundaryLiveAt},
		LastRun:   &v1beta1.RolloutRunRecord{RunID: "first", Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &boundaryLiveAt},
	}
	f := newRunBoundaryFlush(t, tc)
	working := f.persisted()
	working.Status.Rollout.ActiveRun = &v1beta1.RolloutRun{RunID: "run-a", OpenedAt: boundaryCopyAt, PinnedAt: boundaryCopyAt}
	working.Status.Rollout.LastRun.ClosedAt = &boundaryCopyAt
	base := canary.NewBase(working)
	writes := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			if writes == 1 {
				concurrent := f.persisted()
				live := concurrent.Status.Rollout
				live.LastRun = &v1beta1.RolloutRunRecord{RunID: live.ActiveRun.RunID, Outcome: v1beta1.RolloutRunRolledBack, ClosedAt: &boundaryLiveAt}
				live.ActiveRun = nil
				f.g.Expect(c.Status().Update(ctx, concurrent)).To(gomega.Succeed())
			}
			err := c.SubResource(name).Update(ctx, obj, opts...)
			if writes == 1 {
				f.g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
			}
			return err
		},
	})

	f.g.Expect(f.reconciler.FlushRunBoundary(working, constants.OMENative, base)).To(gomega.Succeed())
	f.g.Expect(writes).To(gomega.Equal(2))
	for _, svc := range []*v1beta1.InferenceService{f.persisted(), working} {
		run := svc.Status.Rollout
		f.g.Expect(run.ActiveRun).To(gomega.BeNil(), "a retry must keep the rollback saved after its first write failed")
		f.g.Expect(run.LastRun.RunID).To(gomega.Equal("run-b"))
		f.g.Expect(run.LastRun.Outcome).To(gomega.Equal(v1beta1.RolloutRunRolledBack))
	}
}

func TestRunBoundaryPassUsesTheSavedClose(t *testing.T) {
	tc := runBoundaryCases()[0]
	tc.liveRun = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "run-a", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryLiveAt,
	}}
	f := newRunBoundaryFlush(t, tc)
	working := f.persisted()
	working.Status.Rollout.LastRun.ClosedAt = &boundaryPassAt

	err := f.reconciler.FlushRunBoundary(working, constants.OMENative, nil)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(working.Status.Rollout.LastRun.ClosedAt.Equal(&boundaryLiveAt)).To(gomega.BeTrue())
	f.g.Expect(f.persisted().Status.Rollout.LastRun.ClosedAt.Equal(&boundaryLiveAt)).To(gomega.BeTrue())
}

// The status write at the run boundary runs before the pass's coordination
// step, so the group entry and the readiness condition it carries are the
// ones its cached copy held, and that copy can trail the previous pass's
// write by one phase. Three engines and one decoder finish their first roll:
// the pass that sees every Instance Ready writes Idle, and the next pass,
// started on a copy from before that write, closes the run and flushes at
// once. That write records the run and keeps the live entry: the phase, the
// time it was entered and the readiness condition stay what the previous
// pass computed, and the pass's own copy reads them from here on, so its
// coordination step compares against the live entry. The same holds for a
// run opened on a copy from before the operator paused the group.
func TestRunBoundaryFlushKeepsTheLiveGroupEntryOverAStalePass(t *testing.T) {
	for _, tc := range runBoundaryCases() {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			f := newRunBoundaryFlush(t, tc)
			working := f.staleCopy(tc)
			pass := &servicePass{
				reconciler:     f.reconciler,
				isvc:           working,
				log:            logr.Discard(),
				deploymentMode: constants.OMENative,
				base:           canary.NewBase(working),
				runOutcome:     &rolloutrun.Outcome{StateChanged: true},
			}

			next, err := pass.flushRunBoundary(context.TODO())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(next).To(gomega.BeTrue())

			got := f.persisted()
			tc.runWritten(g, got.Status.Rollout)
			g.Expect(f.groupOf(got).Phase).To(gomega.Equal(tc.live.phase),
				"the live group entry outlives a boundary write from a copy that predates it")
			g.Expect(f.groupOf(got).LastTransitionTime.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time),
				"the time the group entered its live phase is kept")
			ready := got.Status.GetCondition(f.readyType)
			g.Expect(ready).NotTo(gomega.BeNil())
			g.Expect(ready.Status).To(gomega.Equal(tc.live.ready), "the live readiness condition is kept with the entry")
			g.Expect(ready.Reason).To(gomega.Equal(tc.live.reason))
			g.Expect(ready.LastTransitionTime.Inner.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
			g.Expect(f.groupOf(working).Phase).To(gomega.Equal(tc.live.phase),
				"the pass's copy reads the live entry from here on")
			g.Expect(working.Status.GetCondition(f.readyType).Reason).To(gomega.Equal(tc.live.reason))
		})
	}
}

// runBoundaryCase is one stale pass at a run boundary: the group entry and
// readiness condition the live object holds, the ones the pass's copy holds
// from before that write, the run each side records, and what the boundary
// write must record of the run.
type runBoundaryCase struct {
	name        string
	live        groupEntryShape
	copy        groupEntryShape
	liveRun     *v1beta1.RolloutStatus
	copyRun     *v1beta1.RolloutStatus
	annotations map[string]string
	runWritten  func(g *gomega.WithT, rollout *v1beta1.RolloutStatus)
}

// groupEntryShape is a group entry with the readiness condition it sets.
type groupEntryShape struct {
	phase  v1beta1.CoordinationPhase
	ready  v1.ConditionStatus
	reason string
	at     metav1.Time
}

func runBoundaryCases() []runBoundaryCase {
	openRun := func(opened metav1.Time) *v1beta1.RolloutStatus {
		return &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: opened, PinnedAt: opened,
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "b", StableRevision: "a"}},
		}}
	}
	closedRun := &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, RunID: "run-1", OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryPassAt,
	}}
	return []runBoundaryCase{
		{
			name:    "a run closed again on a copy from before the group read Idle keeps Idle",
			live:    groupEntryShape{phase: v1beta1.CoordinationPhaseIdle, ready: v1.ConditionTrue, reason: "Idle", at: boundaryLiveAt},
			copy:    groupEntryShape{phase: v1beta1.CoordinationPhaseSurging, ready: v1.ConditionFalse, reason: "InProgress", at: boundaryCopyAt},
			liveRun: openRun(boundaryCopyAt),
			copyRun: closedRun,
			runWritten: func(g *gomega.WithT, rollout *v1beta1.RolloutStatus) {
				g.Expect(rollout).NotTo(gomega.BeNil())
				g.Expect(rollout.ActiveRun).To(gomega.BeNil(), "the boundary write records the close")
				g.Expect(rollout.LastRun).NotTo(gomega.BeNil())
				g.Expect(rollout.LastRun.RunID).To(gomega.Equal("run-1"))
			},
		},
		{
			name:        "a run opened on a copy from before the operator paused keeps Paused",
			live:        groupEntryShape{phase: v1beta1.CoordinationPhasePaused, ready: v1.ConditionFalse, reason: "InProgress", at: boundaryLiveAt},
			copy:        groupEntryShape{phase: v1beta1.CoordinationPhaseIdle, ready: v1.ConditionTrue, reason: "Idle", at: boundaryCopyAt},
			copyRun:     openRun(boundaryPassAt),
			annotations: map[string]string{constants.PausedRolloutAnnotation: "true"},
			runWritten: func(g *gomega.WithT, rollout *v1beta1.RolloutStatus) {
				g.Expect(rollout).NotTo(gomega.BeNil())
				g.Expect(rollout.ActiveRun).NotTo(gomega.BeNil(), "the boundary write records the open")
				g.Expect(rollout.ActiveRun.RunID).To(gomega.Equal("run-1"))
			},
		},
	}
}

// runBoundaryFlush is the fixture of the boundary-write tests: a live
// service with one rolling group and a reconciler over it.
type runBoundaryFlush struct {
	g          *gomega.WithT
	nn         types.NamespacedName
	readyType  knapis.ConditionType
	live       client.WithWatch
	reconciler *InferenceServiceReconciler
}

func newRunBoundaryFlush(t *testing.T, tc runBoundaryCase) *runBoundaryFlush {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	f := &runBoundaryFlush{
		g:         g,
		nn:        types.NamespacedName{Name: "stale-boundary-isvc", Namespace: "default"},
		readyType: knapis.ConditionType(v1beta1.RolloutCoordinationReady),
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: f.nn.Name, Namespace: f.nn.Namespace, Annotations: tc.annotations},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
		Status:     v1beta1.InferenceServiceStatus{RolloutCoordination: f.entry(tc.live), Rollout: tc.liveRun},
	}
	isvc.Status.SetConditions(f.readiness(tc.live))
	f.live = ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	f.reconciler = &InferenceServiceReconciler{Client: f.live, APIReader: f.live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
	return f
}

func (f *runBoundaryFlush) entry(s groupEntryShape) *v1beta1.RolloutCoordinationStatus {
	at := s.at
	return &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{{
		Name:               "0",
		Components:         []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:             v1beta1.CoordinationPolicyRollingUpdate,
		Phase:              s.phase,
		CompositePhase:     string(s.phase),
		LastTransitionTime: &at,
	}}}
}

func (f *runBoundaryFlush) readiness(s groupEntryShape) knapis.Conditions {
	return knapis.Conditions{{Type: f.readyType, Status: s.ready, Reason: s.reason, LastTransitionTime: knapis.VolatileTime{Inner: s.at}}}
}

// staleCopy is the service as the pass read it: the live object with the
// group entry and the readiness condition from before the live write, and
// the run as this pass's run layer left it.
func (f *runBoundaryFlush) staleCopy(tc runBoundaryCase) *v1beta1.InferenceService {
	working := f.persisted()
	working.Status.RolloutCoordination = f.entry(tc.copy)
	working.Status.SetConditions(f.readiness(tc.copy))
	working.Status.Rollout = tc.copyRun.DeepCopy()
	return working
}

func (f *runBoundaryFlush) persisted() *v1beta1.InferenceService {
	got := &v1beta1.InferenceService{}
	f.g.Expect(f.live.Get(context.TODO(), f.nn, got)).NotTo(gomega.HaveOccurred())
	return got
}

func (f *runBoundaryFlush) groupOf(isvc *v1beta1.InferenceService) v1beta1.RolloutCoordinationGroupStatus {
	f.g.Expect(isvc.Status.RolloutCoordination).NotTo(gomega.BeNil())
	f.g.Expect(isvc.Status.RolloutCoordination.Groups).To(gomega.HaveLen(1))
	return isvc.Status.RolloutCoordination.Groups[0]
}

func TestCompletionKeepsTheRollbackSavedDuringARetry(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	key := types.NamespacedName{Name: "service", Namespace: "default"}
	active := &v1beta1.RolloutRun{
		RunID: "run-3", OpenedAt: boundaryLiveAt, PinnedAt: boundaryLiveAt,
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "v3", StableRevision: "v2"}},
	}
	completed := &v1beta1.RolloutRunRecord{RunID: "run-2", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryCopyAt}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	service.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: active, LastRun: completed}
	service.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "v3", StableRevisionHash: "v2"}
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {LatestRolledoutRevision: "v2", PreviousRolledoutRevision: "v1"},
	}
	// With both engines still on version 2, version 3 can open and roll back in the same recorded second.
	rolledBack := &v1beta1.RolloutRunRecord{
		RunID: active.RunID, Outcome: v1beta1.RolloutRunRolledBack, OpenedAt: &active.OpenedAt,
		ClosedAt: &boundaryLiveAt, TargetRevisions: active.TargetRevisions,
	}
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(gomega.Succeed())
	attempts := 0
	live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(service).WithStatusSubresource(service).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				attempts++
				if attempts == 1 {
					other := &v1beta1.InferenceService{}
					g.Expect(c.Get(ctx, key, other)).To(gomega.Succeed())
					other.Status.Rollout = &v1beta1.RolloutStatus{LastRun: rolledBack}
					other.Status.Canary.RolledBackRevisionHash = "v3"
					g.Expect(c.Status().Update(ctx, other)).To(gomega.Succeed())
				}
				err := c.SubResource(sub).Update(ctx, obj, opts...)
				if attempts == 1 {
					g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
				}
				return err
			},
		}).Build()
	r := &InferenceServiceReconciler{Client: live, APIReader: live, Recorder: record.NewFakeRecorder(4), Log: logr.Discard()}
	working := service.DeepCopy()
	working.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "v2", StableRevisionHash: "v1"}
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: completed.RunID}}
	base := canary.NewBase(working)
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: completed.DeepCopy()}
	g.Expect(r.FlushRunBoundary(working, constants.OMENative, base)).To(gomega.Succeed())
	g.Expect(attempts).To(gomega.Equal(2))
	stored := &v1beta1.InferenceService{}
	g.Expect(live.Get(t.Context(), key, stored)).To(gomega.Succeed())
	for _, got := range []*v1beta1.InferenceService{stored, working} {
		g.Expect(got.Status.Rollout).NotTo(gomega.BeNil())
		g.Expect(got.Status.Rollout.ActiveRun).To(gomega.BeNil())
		g.Expect(equality.Semantic.DeepEqual(got.Status.Rollout.LastRun, rolledBack)).To(gomega.BeTrue(), "saved rollback: %+v", got.Status.Rollout.LastRun)
		g.Expect(got.Status.Components).To(gomega.Equal(service.Status.Components))
	}
}

// A boundary write against a live object with no group entry writes none:
// a service that never coordinated gains no entry from a copy, and the
// pass's copy drops the entry it carried.
func TestRunBoundaryFlushWritesNoEntryTheLiveObjectLacks(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	nn := types.NamespacedName{Name: "plain-isvc", Namespace: "default"}
	live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(&v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: nn.Name, Namespace: nn.Namespace},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
	}).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	reconciler := &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}

	working := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, working)).NotTo(gomega.HaveOccurred())
	working.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{{
		Name: "0", Phase: v1beta1.CoordinationPhaseIdle, LastTransitionTime: &boundaryCopyAt,
	}}}
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: boundaryPassAt, PinnedAt: boundaryPassAt}}
	pass := &servicePass{
		reconciler:     reconciler,
		isvc:           working,
		log:            logr.Discard(),
		deploymentMode: constants.OMENative,
		base:           canary.NewBase(working),
		runOutcome:     &rolloutrun.Outcome{StateChanged: true},
	}

	next, err := pass.flushRunBoundary(context.TODO())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	got := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, got)).NotTo(gomega.HaveOccurred())
	g.Expect(got.Status.RolloutCoordination).To(gomega.BeNil())
	g.Expect(got.Status.Rollout).NotTo(gomega.BeNil())
	g.Expect(got.Status.Rollout.ActiveRun).NotTo(gomega.BeNil())
	g.Expect(working.Status.RolloutCoordination).To(gomega.BeNil())
}

// Closing a run must keep the policy, readiness and revisions another writer has already published.
func TestRunBoundaryFlushKeepsNewerLiveFieldsAtAClose(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	engineLive := v1beta1.ComponentStatusSpec{
		URL:                       &knapis.URL{Scheme: "https", Host: "narrow-boundary-isvc-engine.example.com"},
		LatestReadyRevision:       "narrow-boundary-isvc-engine-rev-bbb",
		LatestRolledoutRevision:   "narrow-boundary-isvc-engine-rev-bbb",
		PreviousRolledoutRevision: "narrow-boundary-isvc-engine-rev-aaa",
	}
	liveStatus := narrowLiveStatus(&v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-1", OpenedAt: boundaryCopyAt, PinnedAt: boundaryCopyAt,
	}}, engineLive)
	spec := v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}}
	f := newNarrowBoundaryFlush(t, spec, liveStatus)

	working := f.persisted()
	ageCopyToStale(working)
	aged := working.Status.Components[v1beta1.EngineComponent]
	aged.LatestReadyRevision = "narrow-boundary-isvc-engine-rev-aaa"
	aged.LatestRolledoutRevision = "narrow-boundary-isvc-engine-rev-aaa"
	aged.PreviousRolledoutRevision = ""
	working.Status.Components[v1beta1.EngineComponent] = aged
	base := canary.NewBase(working)
	// The run layer closed the run on this pass.
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, RunID: "run-1", OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryPassAt,
	}}

	next, err := runBoundaryStep(working, f.reconciler, base)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	g.Expect(base.Stale()).To(gomega.BeFalse(), "the newer live fields sit outside the canary record, so the pass goes on")

	got := f.persisted()
	g.Expect(got.Status.Rollout.ActiveRun).To(gomega.BeNil(), "the boundary write records the close")
	g.Expect(got.Status.Rollout.LastRun.RunID).To(gomega.Equal("run-1"))
	expectLiveTraffic(g, got.Status.Traffic)
	g.Expect(got.Status.URL).To(gomega.Equal(liveStatus.URL), "the published URL is kept with the traffic")
	ready := got.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.Status).To(gomega.Equal(v1.ConditionTrue), "the live Ready condition is kept with the traffic")
	g.Expect(ready.Reason).To(gomega.Equal("Ready"))
	g.Expect(ready.LastTransitionTime.Inner.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
	engineGot := got.Status.Components[v1beta1.EngineComponent]
	g.Expect(engineGot.URL).To(gomega.Equal(engineLive.URL), "the Component URL is kept with the traffic")
	g.Expect(engineGot.LatestReadyRevision).To(gomega.Equal(engineLive.LatestReadyRevision))
	g.Expect(engineGot.LatestRolledoutRevision).To(gomega.Equal("narrow-boundary-isvc-engine-rev-bbb"),
		"the revision record the coordination step wrote outlives the write")
	g.Expect(engineGot.PreviousRolledoutRevision).To(gomega.Equal("narrow-boundary-isvc-engine-rev-aaa"))
	f.expectNoEvent(t)
}

func TestRequeueAfterARunWriteKeepsTheAcceptedPolicy(t *testing.T) {
	algorithm := v1beta1.LoadBalancingTypeLeastRequest
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Traffic: &v1beta1.TrafficSpec{Algorithm: &algorithm}}
	status := narrowLiveStatus(nil, v1beta1.ComponentStatusSpec{})
	status.Traffic = translatingTraffic()
	f := newNarrowBoundaryFlush(t, spec, status)
	working := f.persisted()
	base := canary.NewBase(working)
	accepted := f.persisted()
	accepted.Status.Traffic = acceptedTraffic()
	f.g.Expect(f.live.Status().Update(t.Context(), accepted)).To(gomega.Succeed())

	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: boundaryPassAt}}
	pass := &servicePass{
		reconciler: f.reconciler, isvc: working, base: base, runOutcome: &rolloutrun.Outcome{StateChanged: true},
		deploymentMode: constants.OMENative, pendingRequeue: ctrl.Result{Requeue: true},
		resolved: &render.Resolved{Modes: map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.EngineComponent: constants.OMENative}},
	}
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	expectLiveTraffic(f.g, f.persisted().Status.Traffic)
	working.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Status: v1.ConditionFalse, Reason: "Starting"})
	next, err = pass.flushRequeueingPass(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeFalse())
	stored := f.persisted()
	expectLiveTraffic(f.g, stored.Status.Traffic)
	f.g.Expect(stored.Status.GetCondition(v1beta1.EngineReady).Reason).To(gomega.Equal("Starting"))
}

func TestRunBoundaryFlushCarriesTheBindingAtAnOpen(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	leftover := "narrow-boundary-isvc-engine-rev-old"
	stable := "narrow-boundary-isvc-engine-rev-a"
	engineLive := v1beta1.ComponentStatusSpec{
		URL:                       &knapis.URL{Scheme: "https", Host: "narrow-boundary-isvc-engine.example.com"},
		LatestReadyRevision:       leftover,
		LatestRolledoutRevision:   leftover,
		PreviousRolledoutRevision: "",
	}
	liveStatus := narrowLiveStatus(&v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, RunID: "run-0", OpenedAt: &boundaryCopyAt, ClosedAt: &boundaryCopyAt,
	}}, engineLive)
	spec := v1beta1.InferenceServiceSpec{
		Model:  &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")},
		Engine: &v1beta1.EngineSpec{},
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 25}, {Traffic: 100}}},
		}}},
	}
	f := newNarrowBoundaryFlush(t, spec, liveStatus)

	working := f.persisted()
	// The aged copy carries the live revision record; only the binding the
	// open stages changes it.
	ageCopyToStale(working)
	base := canary.NewBase(working)
	// The run layer opened the run on this pass and the binding reset the
	// step record toward revision b, moved the phase to Pending and
	// repointed the leftover revision record at the stable revision a.
	working.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: boundaryPassAt, PinnedAt: boundaryPassAt,
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "b", StableRevision: "a"}},
		},
		LastRun: liveStatus.Rollout.LastRun.DeepCopy(),
	}
	bound := working.Status.Components[v1beta1.EngineComponent]
	bound.Canary = &v1beta1.CanaryStatus{
		TargetID: "t-1", CanaryRevisionHash: "b", StableRevisionHash: "a",
		CurrentStep: 0, StepEnteredTime: &boundaryPassAt,
	}
	bound.RolloutPhase = v1beta1.RolloutPhasePending
	bound.LatestReadyRevision = stable
	bound.LatestRolledoutRevision = stable
	bound.PreviousRolledoutRevision = leftover
	working.Status.Components[v1beta1.EngineComponent] = bound

	next, err := runBoundaryStep(working, f.reconciler, base)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next).To(gomega.BeTrue())
	g.Expect(base.Stale()).To(gomega.BeFalse(), "the newer live fields sit outside the canary record, so the pass goes on")

	got := f.persisted()
	g.Expect(got.Status.Rollout.ActiveRun).NotTo(gomega.BeNil(), "the boundary write records the open")
	g.Expect(got.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("run-1"))
	engineGot := got.Status.Components[v1beta1.EngineComponent]
	g.Expect(engineGot.Canary).NotTo(gomega.BeNil(), "the boundary write records the binding")
	g.Expect(engineGot.Canary.TargetID).To(gomega.Equal("t-1"))
	g.Expect(engineGot.Canary.CanaryRevisionHash).To(gomega.Equal("b"))
	g.Expect(engineGot.RolloutPhase).To(gomega.Equal(v1beta1.RolloutPhasePending))
	g.Expect(engineGot.LatestReadyRevision).To(gomega.Equal(stable))
	g.Expect(engineGot.LatestRolledoutRevision).To(gomega.Equal(stable),
		"the stable revision the binding repointed is written with the record")
	g.Expect(engineGot.PreviousRolledoutRevision).To(gomega.Equal(leftover))
	expectLiveTraffic(g, got.Status.Traffic)
	g.Expect(got.Status.URL).To(gomega.Equal(liveStatus.URL), "the published URL is kept with the traffic")
	g.Expect(engineGot.URL).To(gomega.Equal(engineLive.URL), "the Component URL is kept with the traffic")
	ready := got.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.Status).To(gomega.Equal(v1.ConditionTrue), "the live Ready condition is kept with the traffic")
	g.Expect(ready.LastTransitionTime.Inner.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
	f.expectNoEvent(t)
}

func TestRunBoundaryKeepsTheTrafficHoldAfterRestart(t *testing.T) {
	t.Run("the pass reads the latest ready revision", func(t *testing.T) {
		checkTrafficAfterRestart(t, false)
	})
	t.Run("another writer publishes the ready revision", func(t *testing.T) {
		checkTrafficAfterRestart(t, true)
	})
}

func checkTrafficAfterRestart(t *testing.T, publishReady bool) {
	t.Helper()
	f := serviceWithTrafficPlan(t)
	pass := f.reloadTrafficPlan(t)
	if publishReady {
		current := f.persisted()
		engine := current.Status.Components[v1beta1.EngineComponent]
		engine.LatestReadyRevision = "narrow-boundary-isvc-engine-rev-new"
		current.Status.Components[v1beta1.EngineComponent] = engine
		f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	}
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.Equal(!publishReady))

	restarted := f.persisted()
	if publishReady {
		f.g.Expect(restarted.Status.Components[v1beta1.EngineComponent].LatestReadyRevision).To(gomega.Equal("narrow-boundary-isvc-engine-rev-new"))
	}
	f.expectTrafficAfterRestart(t, restarted, boundaryPassAt.Time)
}

func TestPlanReloadKeepsTheTrafficRestoredDuringARetry(t *testing.T) {
	f := serviceWithTrafficPlan(t)
	current := f.persisted()
	engine := current.Status.Components[v1beta1.EngineComponent]
	engine.LatestReadyRevision = "narrow-boundary-isvc-engine-rev-old"
	current.Status.Components[v1beta1.EngineComponent] = engine
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	pass := f.reloadTrafficPlan(t)

	current = f.persisted()
	approved := current.Status.DeepCopy()
	f.reconcileTraffic(t, current, 4, 0, boundaryPassAt.Time)
	f.reconcileTraffic(t, current, 4, 0, boundaryPassAt.Add(time.Second))
	f.g.Expect(current.Status.Canary.ObservedTrafficWeight).To(gomega.Equal(int32(100)))
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	attempts := f.restoreStatusDuringFirstWrite(t, approved)
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeFalse())
	f.g.Expect(*attempts).To(gomega.Equal(2))

	restarted := f.persisted()
	ready := restarted.Status.Components[v1beta1.EngineComponent].LatestReadyRevision
	f.expectTrafficAfterRestart(t, restarted, boundaryPassAt.Add(2*time.Second))
	f.g.Expect(ready).To(gomega.Equal(engine.LatestReadyRevision))
}

func (f *narrowBoundaryFlush) restoreStatusDuringFirstWrite(t *testing.T, saved *v1beta1.InferenceServiceStatus) *int {
	t.Helper()
	attempts := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			attempts++
			if attempts == 1 {
				current := f.persisted()
				current.Status = *saved.DeepCopy()
				f.g.Expect(c.Status().Update(ctx, current)).To(gomega.Succeed())
			}
			err := c.SubResource(sub).Update(ctx, obj, opts...)
			if attempts == 1 {
				f.g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
			}
			return err
		},
	})
	return &attempts
}

func (f *narrowBoundaryFlush) reloadTrafficPlan(t *testing.T) *servicePass {
	t.Helper()
	working := f.persisted()
	working.Annotations = map[string]string{constants.RolloutRepinAnnotation: "now"}
	f.g.Expect(f.live.Update(t.Context(), working)).To(gomega.Succeed())
	base := canary.NewBase(working)
	out, err := rolloutrun.Reconcile(t.Context(), rolloutrun.Inputs{
		Client: f.live, Reader: f.live, ISVC: working, Now: boundaryPassAt.Time, FeatureEnabled: true,
	})
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(out.StateChanged).To(gomega.BeTrue())
	f.g.Expect(working.Status.Canary.PreStepHold).To(gomega.BeTrue())
	return &servicePass{isvc: working, reconciler: f.reconciler, deploymentMode: constants.OMENative, base: base, runOutcome: &out}
}

func (f *narrowBoundaryFlush) expectTrafficAfterRestart(t *testing.T, restarted *v1beta1.InferenceService, now time.Time) {
	t.Helper()
	f.g.Expect(restarted.Annotations).NotTo(gomega.HaveKey(constants.RolloutRepinAnnotation))
	f.g.Expect(restarted.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary.Steps[0].Traffic).To(gomega.Equal(int32(75)))
	f.reconcileTraffic(t, restarted, 2, 2, now)
	targets := restarted.Status.Components[v1beta1.EngineComponent].Traffic
	f.g.Expect(targets).To(gomega.ConsistOf(
		gomega.And(gomega.HaveField("RevisionName", "narrow-boundary-isvc-engine-rev-new"), gomega.HaveField("Percent", int32(25))),
		gomega.And(gomega.HaveField("RevisionName", "narrow-boundary-isvc-engine-rev-old"), gomega.HaveField("Percent", int32(75))),
	))
	f.g.Expect(restarted.Status.Canary.ObservedTrafficWeight).To(gomega.Equal(int32(25)), "raising traffic requires a promotion")
	f.g.Expect(restarted.Status.Canary.PreStepHold).To(gomega.BeTrue())
}

func (f *narrowBoundaryFlush) reconcileTraffic(t *testing.T, service *v1beta1.InferenceService, newReady, oldReady int32, now time.Time) {
	t.Helper()
	_, err := canary.Reconcile(t.Context(), canary.ReconcileInputs{
		ISVC: service, Component: v1beta1.EngineComponent, CanaryRevisionHash: "new", StableRevisionHash: "old",
		DesiredReplicas: 4, PerRevisionPods: map[string]int32{"new": newReady, "old": oldReady},
		SecondaryCapacityReady: true, RunActive: true, Now: now,
	})
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
}

func serviceWithTrafficPlan(t *testing.T) *narrowBoundaryFlush {
	previous := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Traffic: 25, Capacity: intstr.FromString("50%")}, {Traffic: 100, Capacity: intstr.FromString("100%")},
		}},
	}
	current := previous.DeepCopy()
	current.Canary.Steps[0].Traffic = 75
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{*current}}}
	status := v1beta1.InferenceServiceStatus{
		Canary: &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 25},
		Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhasePaused, Traffic: []v1beta1.ComponentTrafficTarget{
				{RevisionName: "narrow-boundary-isvc-engine-rev-new", Percent: 25},
				{RevisionName: "narrow-boundary-isvc-engine-rev-old", Percent: 75},
			},
		}},
		Rollout: &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", PinnedAt: boundaryCopyAt, OpenedAt: boundaryCopyAt,
			Plan:            v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: previous}}},
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"}},
		}},
	}
	return newNarrowBoundaryFlush(t, spec, status)
}

// acceptedTraffic is the traffic policy status after the gateway took the
// policy: what the live object holds when the pass's copy predates it.
func acceptedTraffic() *v1beta1.TrafficStatus {
	return &v1beta1.TrafficStatus{
		Algorithm:             "LeastRequest",
		BackendPolicyResource: &v1beta1.BackendPolicyRef{APIVersion: "gateway.envoyproxy.io/v1alpha1", Kind: "BackendTrafficPolicy", Name: "narrow-boundary-isvc-policy"},
		TargetedHTTPRoutes:    []string{"narrow-boundary-isvc-route"},
		Conditions:            []metav1.Condition{{Type: "BackendPolicyReady", Status: metav1.ConditionTrue, Reason: "Accepted", LastTransitionTime: boundaryLiveAt}},
	}
}

// translatingTraffic is the traffic policy status before the gateway took
// the policy: what the pass's copy holds when it predates the live write.
func translatingTraffic() *v1beta1.TrafficStatus {
	return &v1beta1.TrafficStatus{
		Algorithm:  "LeastRequest",
		Conditions: []metav1.Condition{{Type: "BackendPolicyReady", Status: metav1.ConditionFalse, Reason: "Translating", LastTransitionTime: boundaryCopyAt}},
	}
}

// The API round trip preserves the acceptance time as an instant.
func expectLiveTraffic(g *gomega.WithT, traffic *v1beta1.TrafficStatus) {
	want := acceptedTraffic()
	g.Expect(traffic).NotTo(gomega.BeNil(),
		"the accepted policy the live object holds outlives a boundary write from a copy that predates it")
	g.Expect(traffic.Algorithm).To(gomega.Equal(want.Algorithm))
	g.Expect(traffic.BackendPolicyResource).To(gomega.Equal(want.BackendPolicyResource))
	g.Expect(traffic.TargetedHTTPRoutes).To(gomega.Equal(want.TargetedHTTPRoutes))
	g.Expect(traffic.Conditions).To(gomega.HaveLen(1))
	g.Expect(traffic.Conditions[0].Type).To(gomega.Equal(want.Conditions[0].Type))
	g.Expect(traffic.Conditions[0].Status).To(gomega.Equal(want.Conditions[0].Status))
	g.Expect(traffic.Conditions[0].Reason).To(gomega.Equal(want.Conditions[0].Reason))
	g.Expect(traffic.Conditions[0].LastTransitionTime.Time).To(gomega.BeTemporally("==", boundaryLiveAt.Time))
}

// narrowLiveStatus is the live object the narrow-write tests start from: a
// published URL, an accepted traffic policy, Ready conditions and the given
// engine entry beside the given run.
func narrowLiveStatus(rollout *v1beta1.RolloutStatus, engine v1beta1.ComponentStatusSpec) v1beta1.InferenceServiceStatus {
	live := v1beta1.InferenceServiceStatus{
		URL:        &knapis.URL{Scheme: "https", Host: "narrow-boundary-isvc.example.com"},
		Traffic:    acceptedTraffic(),
		Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: engine},
		Rollout:    rollout,
	}
	live.SetConditions(knapis.Conditions{
		{Type: knapis.ConditionReady, Status: v1.ConditionTrue, Reason: "Ready", LastTransitionTime: knapis.VolatileTime{Inner: boundaryLiveAt}},
		{Type: knapis.ConditionType(v1beta1.EngineReady), Status: v1.ConditionTrue, Reason: "Ready", LastTransitionTime: knapis.VolatileTime{Inner: boundaryLiveAt}},
	})
	return live
}

func TestRunBoundaryKeepsTheLivePolicyDigest(t *testing.T) {
	run := &v1beta1.RolloutRun{RunID: "run-1", OpenedAt: boundaryCopyAt}
	status := &v1beta1.RolloutStatus{
		ActiveRun: run,
		Groups:    []v1beta1.RolloutGroupResolution{{Source: v1beta1.RolloutPlanSourcePolicy, ObservedDigest: "first"}},
	}
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-plan", Progression: v1beta1.RolloutProgressionCanary},
	}}}}
	f := newNarrowBoundaryFlush(t, spec, narrowLiveStatus(status, v1beta1.ComponentStatusSpec{}))
	working := f.persisted()
	current := f.persisted()
	current.Status.Rollout.Groups[0].ObservedDigest = "second"
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	base := canary.NewBase(working)
	working.Status.Rollout.ActiveRun = nil
	working.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{RunID: run.RunID, Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryPassAt}
	next, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	got := f.persisted().Status.Rollout
	f.g.Expect(got.LastRun.RunID).To(gomega.Equal(run.RunID))
	f.g.Expect(got.Groups).To(gomega.Equal(current.Status.Rollout.Groups))
}

// ageCopyToStale turns the live object into the copy the pass read: the
// traffic, URLs and conditions from before the live write.
func ageCopyToStale(working *v1beta1.InferenceService) {
	working.Status.Traffic = translatingTraffic()
	working.Status.URL = nil
	working.Status.SetConditions(knapis.Conditions{
		{Type: knapis.ConditionReady, Status: v1.ConditionFalse, Reason: "InProgress", LastTransitionTime: knapis.VolatileTime{Inner: boundaryCopyAt}},
		{Type: knapis.ConditionType(v1beta1.EngineReady), Status: v1.ConditionFalse, Reason: "InProgress", LastTransitionTime: knapis.VolatileTime{Inner: boundaryCopyAt}},
	})
	engine := working.Status.Components[v1beta1.EngineComponent]
	engine.URL = nil
	working.Status.Components[v1beta1.EngineComponent] = engine
}

func TestRunWriteKeepsAComponentEntryAbsent(t *testing.T) {
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Decoder: &v1beta1.DecoderSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 100}}},
	}}}}
	status := narrowLiveStatus(nil, v1beta1.ComponentStatusSpec{})
	status.Components[v1beta1.DecoderComponent] = v1beta1.ComponentStatusSpec{URL: status.URL}
	f := newNarrowBoundaryFlush(t, spec, status)
	working := f.persisted()
	base := canary.NewBase(working)
	current := f.persisted()
	current.Spec.Decoder = nil
	current.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	f.g.Expect(f.live.Update(t.Context(), current)).To(gomega.Succeed())
	delete(current.Status.Components, v1beta1.DecoderComponent)
	f.g.Expect(f.live.Status().Update(t.Context(), current)).To(gomega.Succeed())
	working.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{RunID: "run-1", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &boundaryPassAt}}
	next, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	f.g.Expect(f.persisted().Status.Components).NotTo(gomega.HaveKey(v1beta1.DecoderComponent))
}

// narrowBoundaryFlush is the fixture of the narrow-write tests: a live
// service with newer traffic, URL, conditions and revision records, and a
// reconciler over it whose events the test reads back.
type narrowBoundaryFlush struct {
	g          *gomega.WithT
	nn         types.NamespacedName
	live       client.WithWatch
	events     chan string
	reconciler *InferenceServiceReconciler
}

func newNarrowBoundaryFlush(t *testing.T, spec v1beta1.InferenceServiceSpec, liveStatus v1beta1.InferenceServiceStatus) *narrowBoundaryFlush {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	f := &narrowBoundaryFlush{
		g:  g,
		nn: types.NamespacedName{Name: "narrow-boundary-isvc", Namespace: "default"},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: f.nn.Name, Namespace: f.nn.Namespace},
		Spec:       spec,
		Status:     liveStatus,
	}
	f.live = ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	rec := record.NewFakeRecorder(10)
	f.events = rec.Events
	f.reconciler = &InferenceServiceReconciler{Client: f.live, APIReader: f.live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: rec}
	return f
}

func (f *narrowBoundaryFlush) persisted() *v1beta1.InferenceService {
	got := &v1beta1.InferenceService{}
	f.g.Expect(f.live.Get(context.TODO(), f.nn, got)).NotTo(gomega.HaveOccurred())
	return got
}

// expectNoEvent fails the test when the flush fired an event: a boundary
// write flips no readiness, so it fires none.
func (f *narrowBoundaryFlush) expectNoEvent(t *testing.T) {
	t.Helper()
	select {
	case ev := <-f.events:
		t.Fatalf("the boundary write flips no readiness, so it fires no event, got %q", ev)
	default:
	}
}

func TestRunWriteKeepsANewerPlan(t *testing.T) {
	live := &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "second", PinnedAt: boundaryLiveAt}}
	f := newNarrowBoundaryFlush(t, v1beta1.InferenceServiceSpec{}, narrowLiveStatus(live, v1beta1.ComponentStatusSpec{}))
	working := f.persisted()
	base := canary.NewBase(working)
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "first", PinnedAt: boundaryCopyAt}}
	_, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(f.persisted().Status.Rollout.ActiveRun.RunID).To(gomega.Equal("second"))
	f.g.Expect(working.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("second"))
}

func TestRunWriteStopsAPassThatMissedAPromotion(t *testing.T) {
	status := narrowLiveStatus(nil, v1beta1.ComponentStatusSpec{Canary: &v1beta1.CanaryStatus{CurrentStep: 1}})
	f := newNarrowBoundaryFlush(t, v1beta1.InferenceServiceSpec{}, status)
	working := f.persisted()
	base := canary.NewBase(working)
	promoted := f.persisted()
	promoted.Status.Components[v1beta1.EngineComponent].Canary.CurrentStep = 2
	f.g.Expect(f.live.Status().Update(t.Context(), promoted)).To(gomega.Succeed())
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "first", OpenedAt: boundaryPassAt}}
	next, err := runBoundaryStep(working, f.reconciler, base)
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeFalse())
	f.g.Expect(f.persisted().Status.Components[v1beta1.EngineComponent].Canary.CurrentStep).To(gomega.Equal(int32(2)))
}

// runBoundaryStep runs the controller's own run-boundary step over a copy
// whose run the layer moved.
func runBoundaryStep(working *v1beta1.InferenceService, reconciler *InferenceServiceReconciler, base *canary.Base) (bool, error) {
	pass := &servicePass{
		reconciler:     reconciler,
		isvc:           working,
		log:            logr.Discard(),
		deploymentMode: constants.OMENative,
		base:           base,
		runOutcome:     &rolloutrun.Outcome{StateChanged: true},
	}
	return pass.flushRunBoundary(context.TODO())
}

func TestServicePassWaitsForTheGroupWhoseRunDisappeared(t *testing.T) {
	f := serviceWithTrafficPlan(t)
	service := f.persisted()
	oldID := service.Status.Rollout.ActiveRun.RunID
	oldTraffic := service.Status.DeepCopy().Components[v1beta1.EngineComponent].Traffic
	service.Status.Rollout.ActiveRun = nil
	f.g.Expect(f.live.Status().Update(t.Context(), service)).To(gomega.Succeed())
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: service.Name + "-engine", Namespace: service.Namespace},
		Status:     v1beta1.InferenceReplicaStatus{CurrentRevision: "engine-old", UpdateRevision: "engine-new"},
	}
	f.g.Expect(f.live.Create(t.Context(), replica)).To(gomega.Succeed())
	base := canary.NewBase(service)
	outcome, err := rolloutrun.Reconcile(t.Context(), rolloutrun.Inputs{
		Client: f.live, Reader: f.live, ISVC: service, Now: boundaryPassAt.Time,
	})
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	engine := &service.Spec.Rollout.Groups[0]
	f.g.Expect(outcome.AdoptedGroup(engine)).To(gomega.BeTrue())
	pass := &servicePass{isvc: service, reconciler: f.reconciler, base: base, runOutcome: &outcome}
	_, err = pass.bindCanaryToOpenedRun(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	next, err := pass.flushRunBoundary(t.Context())
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
	f.g.Expect(next).To(gomega.BeTrue())
	saved := f.persisted()
	f.g.Expect(saved.Status.Rollout.ActiveRun).NotTo(gomega.BeNil())
	f.g.Expect(saved.Status.Rollout.ActiveRun.RunID).NotTo(gomega.Equal(oldID))
	f.g.Expect(saved.Status.Canary.CurrentStep).To(gomega.Equal(int32(0)))
	f.g.Expect(saved.Status.Components[v1beta1.EngineComponent].Traffic).To(gomega.Equal(oldTraffic))
	config := &controllerconfig.CanaryAnalysisConfig{}
	f.g.Expect(pass.canaryDispatchDeps(engine, config).Adopted).To(gomega.BeTrue())
	other := &v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}}
	f.g.Expect(pass.canaryDispatchDeps(other, config).Adopted).To(gomega.BeFalse())
}
