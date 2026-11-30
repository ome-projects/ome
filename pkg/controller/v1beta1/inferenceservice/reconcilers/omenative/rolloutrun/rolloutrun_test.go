package rolloutrun

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const (
	oldRev = "llm-a-engine-aaaaaaaa"
	newRev = "llm-a-engine-bbbbbbbb"
)

func canaryBody(steps ...int32) *v1beta1.GroupCanary {
	c := &v1beta1.GroupCanary{}
	for _, traffic := range steps {
		capacity := intstr.FromString("100%")
		if traffic < 100 {
			capacity = intstr.FromString("50%")
		}
		c.Steps = append(c.Steps, v1beta1.RolloutGroupStep{Capacity: capacity, Traffic: traffic})
	}
	return c
}

func isvcFixture(group v1beta1.RolloutGroup) *v1beta1.InferenceService {
	one := 1
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "ns"},
		Spec: v1beta1.InferenceServiceSpec{
			Engine:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}},
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}},
		},
	}
}

// irFixture publishes a consistent IR snapshot; target != current is the
// divergence that opens a run.
func irFixture(current, target string) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    current,
			UpdateRevision:     target,
		},
	}
}

func testInputs(t *testing.T, isvc *v1beta1.InferenceService, objects ...runtime.Object) Inputs {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// Seed the ISVC itself so annotation consumption (a live Update) works,
	// and read it back so the local pointer carries the server's resource
	// version.
	c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(append([]runtime.Object{isvc}, objects...)...).Build()
	status := isvc.Status.DeepCopy()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), isvc); err != nil {
		t.Fatal(err)
	}
	isvc.Status = *status
	return Inputs{
		Client:         c,
		Reader:         c,
		ISVC:           isvc,
		Now:            time.Unix(1000, 0),
		FeatureEnabled: true,
		BoundProviders: map[string]struct{}{"cluster-prometheus": {}},
	}
}

func planReady(isvc *v1beta1.InferenceService) *apis.Condition {
	return isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition))
}

func TestOpenPinsInlinePlan(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev))

	out, err := Reconcile(context.Background(), in)
	if err != nil || out.Parked {
		t.Fatalf("unexpected: %v %+v", err, out)
	}
	if !out.Opened || out.Adopted {
		t.Fatalf("new rollout boundary = %+v, want fresh open", out)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil || len(active.Plan.Groups) != 1 {
		t.Fatalf("run not pinned: %+v", isvc.Status.Rollout)
	}
	g := active.Plan.Groups[0]
	if g.Source != v1beta1.RolloutPlanSourceInline || g.Group.Canary == nil || !strings.HasPrefix(g.PortableDigest, "rp1:") {
		t.Fatalf("pinned group = %+v", g)
	}
	if len(active.TargetRevisions) != 1 || active.TargetRevisions[0].Revision != "bbbbbbbb" ||
		active.TargetRevisions[0].StableRevision != "aaaaaaaa" {
		t.Fatalf("targets = %+v", active.TargetRevisions)
	}
	if cond := planReady(isvc); cond == nil || cond.Status != corev1.ConditionTrue || cond.Reason != v1beta1.RolloutPlanReasonPinned {
		t.Fatalf("condition = %+v", cond)
	}
}

func TestOpenPinsUnchangedGroupMemberAsStable(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	router := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a-router", Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    "llm-a-router-rrrrrrrr",
			UpdateRevision:     "llm-a-router-rrrrrrrr",
		},
	}
	in := testInputs(t, isvc, router, irFixture(oldRev, newRev))

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	got := map[v1beta1.ComponentType]v1beta1.RolloutRunTarget{}
	for _, target := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		got[target.Component] = target
	}
	if got[v1beta1.RouterComponent].Revision != "rrrrrrrr" || got[v1beta1.RouterComponent].StableRevision != "rrrrrrrr" {
		t.Fatalf("unchanged router identity = %+v", got[v1beta1.RouterComponent])
	}
	if got[v1beta1.EngineComponent].Revision != "bbbbbbbb" || got[v1beta1.EngineComponent].StableRevision != "aaaaaaaa" {
		t.Fatalf("changed engine identity = %+v", got[v1beta1.EngineComponent])
	}
}

func TestRefParksOnMissingPolicy(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev))

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Parked || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("must park with no run: %+v active=%v", out, v1beta1.RolloutRunActive(isvc))
	}
	if cond := planReady(isvc); cond == nil || cond.Status != corev1.ConditionFalse || cond.Reason != v1beta1.RolloutPlanReasonPolicyNotFound {
		t.Fatalf("condition = %+v", cond)
	}
}

func TestRefParksOnProgressionMismatch(t *testing.T) {
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "bg-std-v1", Namespace: "ns"},
		Spec:       v1beta1.RolloutPolicySpec{BlueGreen: &v1beta1.GroupBlueGreen{}},
	}
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "bg-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev), policy)

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Parked {
		t.Fatalf("mismatch must park: %+v", out)
	}
	if cond := planReady(isvc); cond == nil || cond.Reason != v1beta1.RolloutPlanReasonProgressionMismatch {
		t.Fatalf("condition = %+v", cond)
	}
}

func TestRefPinsPolicyBody(t *testing.T) {
	body := canaryBody(10, 100)
	body.Prometheus = &v1beta1.AnalysisPrometheus{ProviderRef: &v1beta1.MetricProviderRef{Name: "cluster-prometheus"}}
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-std-v1", Namespace: "ns", Generation: 4},
		Spec:       v1beta1.RolloutPolicySpec{Canary: body},
	}
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev), policy)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil {
		t.Fatal("run not pinned")
	}
	g := active.Plan.Groups[0]
	if g.Source != v1beta1.RolloutPlanSourcePolicy || g.PolicyRef == nil || g.PolicyGeneration != 4 {
		t.Fatalf("provenance = %+v", g)
	}
	if g.Group.PolicyRef != nil || g.Group.Canary == nil || len(g.Group.Canary.Steps) != 2 {
		t.Fatalf("pinned group must carry the resolved body, no ref: %+v", g.Group)
	}
}

func TestUnboundProviderParks(t *testing.T) {
	body := canaryBody(10, 100)
	body.Steps[0].Analysis = &v1beta1.RolloutAnalysis{
		Interval:     metav1.Duration{Duration: time.Minute},
		FailureLimit: 1,
		Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "1"}},
	}
	body.Prometheus = &v1beta1.AnalysisPrometheus{ProviderRef: &v1beta1.MetricProviderRef{Name: "unbound"}}
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-std-v1", Namespace: "ns"},
		Spec:       v1beta1.RolloutPolicySpec{Canary: body},
	}
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev), policy)

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Parked {
		t.Fatal("unbound provider must park at open — the gate could never sample")
	}
	if cond := planReady(isvc); cond == nil || cond.Reason != v1beta1.RolloutPlanReasonProviderUnbound {
		t.Fatalf("condition = %+v", cond)
	}
}

func TestMidRunEditIsInertWithDrift(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	pinnedDigest := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest

	// Edit the live ladder mid-run: the pinned plan must not move.
	isvc.Spec.Rollout.Groups[0].Canary = canaryBody(50, 100)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if got := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest; got != pinnedDigest {
		t.Fatalf("pinned plan drifted: %s -> %s", pinnedDigest, got)
	}
	drift := isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanDriftCondition))
	if drift == nil || drift.Status != corev1.ConditionTrue || drift.Reason != v1beta1.RolloutPlanDriftReasonSpecNewerThanRun {
		t.Fatalf("drift = %+v", drift)
	}
}

func TestRetargetClosesSupersededAndReopens(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	ir := irFixture(oldRev, newRev)
	in := testInputs(t, isvc, ir)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	firstID := isvc.Status.Rollout.ActiveRun.RunID

	// Retarget: the IR now points at a third revision; pending edits land in
	// the fresh run. Rebuild the reader with the updated IR snapshot.
	ir.Status.UpdateRevision = "llm-a-engine-cccccccc"
	isvc.Spec.Rollout.Groups[0].Canary = canaryBody(25, 100)
	in = testInputs(t, isvc, ir)
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil || active.RunID == firstID {
		t.Fatalf("retarget must open a fresh run: %+v", active)
	}
	if !out.Opened || out.Adopted {
		t.Fatalf("retarget boundary = %+v, want fresh open rather than adoption", out)
	}
	if isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("lastRun = %+v", isvc.Status.Rollout.LastRun)
	}
	if got := active.TargetRevisions[0].StableRevision; got != "aaaaaaaa" {
		t.Fatalf("retargeted run stable revision = %q, want original stable %q", got, "aaaaaaaa")
	}
	if got := isvc.Status.Rollout.LastRun.TargetRevisions[0].StableRevision; got != "aaaaaaaa" {
		t.Fatalf("superseded record stable revision = %q, want %q", got, "aaaaaaaa")
	}
	if active.Plan.Groups[0].Group.Canary.Steps[0].Traffic != 25 {
		t.Fatal("fresh run must render the edited plan")
	}
}

func TestStatusLossRecoveryReportsAdoption(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Canary = &v1beta1.CanaryStatus{
		CanaryRevisionHash: "bbbbbbbb",
		StableRevisionHash: "aaaaaaaa",
		CurrentStep:        0,
	}
	in := testInputs(t, isvc, irFixture(oldRev, newRev))

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Opened || !out.Adopted {
		t.Fatalf("status-loss recovery boundary = %+v, want adopted open", out)
	}
}

func TestRetargetDoesNotGuessMissingStableRevision(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	ir := irFixture(oldRev, newRev)
	in := testInputs(t, isvc, ir)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	firstID := isvc.Status.Rollout.ActiveRun.RunID
	isvc.Status.Rollout.ActiveRun.TargetRevisions[0].StableRevision = ""
	ir.Status.CurrentRevision = newRev
	ir.Status.UpdateRevision = "llm-a-engine-cccccccc"

	in = testInputs(t, isvc, ir)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active.RunID == firstID {
		t.Fatal("the changed target must supersede the legacy active run")
	}
	if got := active.TargetRevisions[0].StableRevision; got != "" {
		t.Fatalf("unknown original stable revision must remain unset, got %q", got)
	}
}

func TestCompletedCloseKeepsBoundedRecord(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	})
	ir := irFixture(oldRev, newRev)
	in := testInputs(t, isvc, ir)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if !v1beta1.RolloutRunActive(isvc) {
		t.Fatal("run must open on divergence")
	}

	// Convergence: the IR fully lands on the pinned target.
	ir.Status.CurrentRevision = newRev
	in = testInputs(t, isvc, ir)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if v1beta1.RolloutRunActive(isvc) {
		t.Fatal("converged run must close")
	}
	last := isvc.Status.Rollout.LastRun
	if last == nil || last.Outcome != v1beta1.RolloutRunCompleted || len(last.Groups) != 1 {
		t.Fatalf("lastRun = %+v", last)
	}
	if len(last.TargetRevisions) != 1 || last.TargetRevisions[0].Revision != "bbbbbbbb" ||
		last.TargetRevisions[0].StableRevision != "aaaaaaaa" {
		t.Fatalf("lastRun targets = %+v", last.TargetRevisions)
	}
}

func TestRepinCASAndClamp(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 30, 100),
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	// Mid-ladder with 30% programmed; the operator shrinks the ladder and
	// repins. The clamped index lands on the final 100% step, which must NOT
	// program traffic — pre-step hold instead.
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "bbbbbbbb", CurrentStep: 2, ObservedTrafficWeight: 30}
	isvc.Spec.Rollout.Groups[0].Canary = canaryBody(100)

	// CAS mismatch first: a stale expected digest is rejected and consumed.
	isvc.Annotations = map[string]string{constants.RolloutRepinAnnotation: "rp1:stale"}
	pinnedBefore := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if got := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest; got != pinnedBefore {
		t.Fatal("CAS-mismatched repin must not replace the plan")
	}
	if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
		t.Fatal("rejected repin must consume the annotation")
	}

	// "now" applies: plan replaced, step clamped, pre-step hold armed
	// (clamped step traffic 100 > programmed 30).
	isvc.Annotations[constants.RolloutRepinAnnotation] = "now"
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if len(active.Plan.Groups[0].Group.Canary.Steps) != 1 {
		t.Fatalf("plan not replaced: %+v", active.Plan.Groups[0].Group.Canary)
	}
	if isvc.Status.Canary.CurrentStep != 0 || !isvc.Status.Canary.PreStepHold {
		t.Fatalf("clamp = step %d hold %v; want step 0 with pre-step hold",
			isvc.Status.Canary.CurrentStep, isvc.Status.Canary.PreStepHold)
	}
}

// A repin reads a rewritten step the way the canary executor does before it
// clamps it into the new ladder: a unit that reads Stable with a negative
// step finished under the old ladder and stays finished, so the repin cannot
// restart it; a unit short of its end is placed at the last step its
// recorded weight reached and then clamped, with the pre-step hold armed
// when the clamped step would raise traffic.
func TestARepinReadsARewrittenStepBeforeTheClamp(t *testing.T) {
	repin := func(t *testing.T, phase v1beta1.RolloutPhase, weight int32, next *v1beta1.GroupCanary) *v1beta1.CanaryStatus {
		t.Helper()
		isvc := isvcFixture(v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     canaryBody(10, 30, 100),
		})
		in := testInputs(t, isvc, irFixture(oldRev, newRev))
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		setEngineUnit(isvc, phase, &v1beta1.CanaryStatus{CanaryRevisionHash: hashOf(t, newRev), CurrentStep: -1, ObservedTrafficWeight: weight})
		isvc.Spec.Rollout.Groups[0].Canary = next
		isvc.Annotations = map[string]string{constants.RolloutRepinAnnotation: "now"}
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		if got := len(isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary.Steps); got != len(next.Steps) {
			t.Fatalf("plan not replaced: %d steps pinned, want %d", got, len(next.Steps))
		}
		return isvc.Status.Components[v1beta1.EngineComponent].Canary
	}
	t.Run("finishedStaysFinished", func(t *testing.T) {
		cs := repin(t, v1beta1.RolloutPhaseStable, 100, canaryBody(100))
		if cs.CurrentStep != 1 || cs.PreStepHold {
			t.Fatalf("clamp = step %d hold %v; want the new ladder's end with no hold", cs.CurrentStep, cs.PreStepHold)
		}
	})
	t.Run("midLadderIsClampedWithAHold", func(t *testing.T) {
		cs := repin(t, v1beta1.RolloutPhasePaused, 30, canaryBody(100))
		if cs.CurrentStep != 0 || !cs.PreStepHold {
			t.Fatalf("clamp = step %d hold %v; want step 0 with pre-step hold", cs.CurrentStep, cs.PreStepHold)
		}
	})
}

func TestResolutionViewPublishesShadowedRef(t *testing.T) {
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-std-v1", Namespace: "ns"},
		Spec:       v1beta1.RolloutPolicySpec{Canary: canaryBody(10, 100)},
	}
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	in := testInputs(t, isvc, irFixture(oldRev, oldRev), policy)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	view := isvc.Status.Rollout.Groups
	if len(view) != 1 || view[0].Source != v1beta1.RolloutPlanSourceInline {
		t.Fatalf("view = %+v", view)
	}
	shadow := view[0].ShadowedPolicyRef
	if shadow == nil || shadow.Name != "canary-std-v1" || shadow.WouldPinDigest == "" {
		t.Fatalf("shadow preview missing: %+v", shadow)
	}
	// The inline body equals the policy body, so the preview digest must
	// equal the observed inline digest — the migration no-op proof.
	if shadow.WouldPinDigest != view[0].ObservedDigest {
		t.Fatalf("identical bodies must digest equal: %s vs %s", shadow.WouldPinDigest, view[0].ObservedDigest)
	}
}

func TestFeatureDisabledRefParks(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.FeatureEnabled = false

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Parked {
		t.Fatal("a stored ref on a non-feature cluster must park, never default-blueGreen")
	}
	if cond := planReady(isvc); cond == nil || cond.Reason != v1beta1.RolloutPlanReasonPlanInvalid {
		t.Fatalf("condition = %+v", cond)
	}
}

// The client.Object interface is exercised via consumeAnnotation on the live
// object; the fake client needs the object to exist for the repin test.
var _ = client.ObjectKeyFromObject

// A revert to the current revision mid-roll leaves stragglers with no
// target divergence — the straggler counters must still open a run, or the
// plan gate would hold the straggler updates forever.
func TestStragglersOpenARun(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	})
	ir := irFixture(oldRev, oldRev)
	ir.Status.Replicas = 2
	ir.Status.UpdatedReplicas = 1
	in := testInputs(t, isvc, ir)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if !v1beta1.RolloutRunActive(isvc) {
		t.Fatal("stragglers (updated < replicas) must open a run even with target == current")
	}

	// Converged counters close it.
	ir.Status.UpdatedReplicas = 2
	in = testInputs(t, isvc, ir)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if v1beta1.RolloutRunActive(isvc) {
		t.Fatal("counter convergence must close the run")
	}
}

// The move links the source and its copy. Both requested Instances stay on version 1.
func TestStragglersWithNoTrailerOpenNoRun(t *testing.T) {
	ir := replicaWithMoveCopy()
	checkCopyRun(t, ir, false)
}

func replicaWithMoveCopy() *v1beta1.InferenceReplica {
	ir := irFixture(oldRev, oldRev)
	asked, source, copyIndex := int32(2), int32(0), int32(2)
	ir.Spec.Replicas = &asked
	ir.Status.Replicas = 3
	ir.Status.UpdatedReplicas = 2
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: source, Phase: v1beta1.OMENativeInstanceMigrating, RunningRevision: oldRev, Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationMigrate, RequestUUID: "move-a", SurgeIndex: &copyIndex,
		}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: oldRev},
		{Index: copyIndex, Phase: v1beta1.OMENativeInstanceCreating, Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationMigrate, RequestUUID: "move-a", SurgeIndex: &source,
		}},
	}
	return ir
}

func serviceWithMovePeer() (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
	})
	two := 2
	isvc.Spec.Engine.MinReplicas = &two
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &two}}
	peer := updatedIR("llm-a-decoder", decoderRev, decoderRev, int32(two))
	wanted := int32(two)
	peer.Spec.Replicas = &wanted
	return isvc, peer
}

func checkCopyRun(t *testing.T, ir *v1beta1.InferenceReplica, wantOpen bool) {
	t.Helper()
	isvc, peer := serviceWithMovePeer()
	in := testInputs(t, isvc, ir, peer)
	in.Reader = irstatus.NewReader(in.Reader, irstatus.NewDecoder(uint64(ir.Status.Replicas)))
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if got := v1beta1.RolloutRunActive(isvc); got != wantOpen {
		t.Fatalf("run open = %v, want %v for the move and its peer", got, wantOpen)
	}
}

// A move accepted during the push keeps building version 2 when the operator asks for version 1 again.
func TestReturnToThePreviousVersionWhileAMoveBuilds(t *testing.T) {
	isvc, peer := serviceWithMovePeer()
	initial := replicaWithMoveCopy()
	initial.Status.InstanceStatuses = initial.Status.InstanceStatuses[:2]
	initial.Status.InstanceStatuses[0].Operation = nil
	initial.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceReady
	initial.Status.UpdateRevision = newRev
	initial.Status.Replicas, initial.Status.UpdatedReplicas = 2, 0
	if out := pass(t, isvc, initial, peer); !out.Opened {
		t.Fatalf("the push to version 2 did not open a run: %+v", out)
	}
	firstID := isvc.Status.Rollout.ActiveRun.RunID
	ir := replicaWithMoveCopy()
	ir.Status.UpdateRevision, ir.Status.UpdatedReplicas = newRev, 0
	ir.Status.InstanceStatuses[0].Operation.TargetRevision = newRev
	ir.Status.InstanceStatuses[2].Operation.TargetRevision = newRev
	if out := pass(t, isvc, ir, peer); out.Opened || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the move must keep the push open: %+v", out)
	}
	ir.Status.UpdateRevision, ir.Status.UpdatedReplicas = oldRev, 2
	out := pass(t, isvc, ir, peer)
	last, active := isvc.Status.Rollout.LastRun, isvc.Status.Rollout.ActiveRun
	if last == nil || last.RunID != firstID || last.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("the return did not close the first run: %+v", last)
	}
	if !out.Opened || active == nil || active.RunID == firstID || pinnedTargetFor(t, active, v1beta1.EngineComponent).Revision != hashOf(t, oldRev) {
		t.Fatalf("the two serving versions agree but the move still builds version 2: %+v", active)
	}
}

// When the live pods change before the next status report, the drain check
// still needs a plan to protect the only serving pair.
func TestTheReturnKeepsTheLastServingPartner(t *testing.T) {
	t.Run("only one pair serves", func(t *testing.T) {
		checkReturnDrain(t, false, "cannot pair")
	})
	t.Run("one of two prefills would lose its partner", func(t *testing.T) {
		checkReturnDrain(t, true, "with 1 pairable serving Instance(s)")
	})
}

func checkReturnDrain(t *testing.T, bothVersionsServe bool, why string) {
	t.Helper()
	isvc, peer := serviceWithMovePeer()
	zero := intstr.FromInt(0)
	isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = &zero
	ir := replicaWithMoveCopy()
	ir.Status.InstanceStatuses[0].Operation.TargetRevision = newRev
	ir.Status.InstanceStatuses[2].Operation.TargetRevision = newRev
	engineCopy := servingProtocolPod(isvc, v1beta1.EngineComponent, "2", newRev, "v2")
	decoderOld := servingProtocolPod(isvc, v1beta1.DecoderComponent, "0", decoderRev, "v1")
	decoderNew := servingProtocolPod(isvc, v1beta1.DecoderComponent, "1", decoderNewRev, "v2")
	objects := []runtime.Object{ir, peer, engineCopy, decoderOld, decoderNew}
	if bothVersionsServe {
		objects = append(objects, servingProtocolPod(isvc, v1beta1.EngineComponent, "1", oldRev, "v1"))
	}
	in := testInputs(t, isvc, objects...)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: decoderRev, Namespace: isvc.Namespace, Annotations: map[string]string{query.LabelPairingProtocol: "v1"},
	}}
	allowed, gate, reason := coordination.EvaluatePairingDrain(context.Background(), in.Reader, isvc,
		v1beta1.DecoderComponent, target, coordination.GroupDefaults{}, []string{decoderNew.Name})
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, why) {
		t.Fatalf("losing the one decoder that serves the prefill copy must wait: allowed=%t gate=%s reason=%s", allowed, gate, reason)
	}
}

func servingProtocolPod(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, index, revision, protocol string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: isvc.Name + "-" + string(comp) + "-" + index + "-default-0", Namespace: isvc.Namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name, constants.OMEComponentLabel: string(comp),
				query.LabelManagedBy: query.ManagedByOMENative, query.LabelRunner: "default",
				query.LabelInstanceIdx: index, query.LabelPodOrdinal: "0", query.LabelPairingProtocol: protocol,
				query.LabelRevisionHash: query.RevisionFromName(revision).Hash(),
			},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func TestRunWhenAMoveSharesTheTarget(t *testing.T) {
	tests := []struct {
		name     string
		change   func(*v1beta1.InferenceReplica)
		wantOpen bool
	}{
		{"move accepted for a different version", func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses[0].Operation.TargetRevision = newRev
			ir.Status.InstanceStatuses[2].Operation.TargetRevision = newRev
		}, true},
		{"another row runs the previous version", func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses[2].RunningRevision = newRev
			ir.Status.InstanceStatuses[2].Operation = nil
		}, true},
		{"create observed before the scale reaches the replica", func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses[2].Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate}
		}, true},
		{"the replica asks for a third Instance", func(ir *v1beta1.InferenceReplica) {
			*ir.Spec.Replicas = 3
		}, true},
		{"the counters outlast the move", func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses = ir.Status.InstanceStatuses[:2]
		}, false},
		{"the copy names itself as the source", func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses[2].Operation.SurgeIndex = &ir.Status.InstanceStatuses[2].Index
		}, true},
		{"the rows are missing", func(ir *v1beta1.InferenceReplica) {
			ir.Status.InstanceStatuses = nil
		}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ir := replicaWithMoveCopy()
			tc.change(ir)
			checkCopyRun(t, ir, tc.wantOpen)
		})
	}
}

func TestAnExpiredMoveLeavesItsCopyForDeletion(t *testing.T) {
	ir := replicaWithMoveCopy()
	copyRow := &ir.Status.InstanceStatuses[2]
	ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseFailed, SurgeInstance: &copyRow.Index}}
	ir.Status.InstanceStatuses[0].Operation = nil
	copyRow.Operation = nil
	checkCopyRun(t, ir, false)
	copyRow.Phase = v1beta1.OMENativeInstanceFailed
	checkCopyRun(t, ir, false)
	copyRow.Phase = v1beta1.OMENativeInstanceDeleting
	copyRow.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationDelete}
	checkCopyRun(t, ir, false)
	copyRow.Phase = v1beta1.OMENativeInstanceCreating
	copyRow.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationCreate}
	checkCopyRun(t, ir, true)
}

// An update building another version still needs a rollout when the target moves back.
func TestAnUpdateTowardAnotherRevisionOpensARun(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	})
	ir := irFixture(oldRev, oldRev)
	asked := int32(2)
	ir.Spec.Replicas = &asked
	ir.Status.Replicas = 3
	ir.Status.UpdatedReplicas = 2
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, RunningRevision: oldRev},
		{Index: 1, RunningRevision: oldRev},
		{Index: 2, RunningRevision: oldRev, Operation: &v1beta1.InstanceOperation{
			Type: v1beta1.InstanceOperationUpdate, TargetRevision: newRev,
		}},
	}
	in := testInputs(t, isvc, ir)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if !v1beta1.RolloutRunActive(isvc) {
		t.Fatal("an update toward another revision off the agreeing pair must open a run")
	}
}

func TestUnreadableCopyRowsWaitForAReadableReplica(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	})
	ir := replicaWithMoveCopy()
	limit := uint64(ir.Status.Replicas)
	columns, err := irstatus.EncodeColumns(ir.Status.InstanceStatuses, limit)
	if err != nil {
		t.Fatal(err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	ir.Status.InstanceStatusEncoding = &encoding
	ir.Status.InstanceStatusColumns = columns
	ir.Status.InstanceStatuses = nil
	in := testInputs(t, isvc, ir)
	in.Reader = irstatus.NewReader(in.Client, irstatus.NewDecoder(limit-1))
	if out, err := Reconcile(context.Background(), in); err == nil || out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("a replica over the configured limit changed the run: outcome=%+v error=%v", out, err)
	}
	in.Reader = irstatus.NewReader(in.Client, irstatus.NewDecoder(limit))
	if out, err := Reconcile(context.Background(), in); err != nil || out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the readable move opened a run: outcome=%+v error=%v", out, err)
	}
}

// The sticky-rejected canary target must not re-open runs: after a rollback
// hold, the IR keeps naming the rejected revision as its spec target and its
// instances sit on stable, so both divergence clauses would otherwise fire.
func TestStickyRejectSuppressesReopen(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Canary = &v1beta1.CanaryStatus{RolledBackRevisionHash: "bbbbbbbb"}
	// The primary reports the revert complete: a hold, not a revert in
	// flight for a run to adopt.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {RolloutPhase: v1beta1.RolloutPhaseRolledBack},
	}
	ir := irFixture(oldRev, newRev)
	ir.Status.Replicas = 2
	ir.Status.UpdatedReplicas = 0
	in := testInputs(t, isvc, ir)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if v1beta1.RolloutRunActive(isvc) {
		t.Fatal("a sticky-rejected target is a hold, not a pending roll — no run may open")
	}
}

// The reverse of the suppression above, and the half of ome.io/rollout-resume
// this layer owns. A completed rollback CLOSES its run, so resume cannot
// re-enter a pinned ladder — all it does in the canary layer is clear
// cs.RolledBackRevisionHash, and the escape only works if that makes the
// target read diverged again here so a fresh run opens over the same revision.
//
// The durable LastRun record is deliberately left standing: it is what would
// silently re-assert the hold if stickyRejectHashes ever consulted it without
// first checking the live cs field, and resume would then succeed on the
// canary side and stall here with no run and no event.
func TestClearedRejectReopensRunForResume(t *testing.T) {
	rolledBack := func(rejection string) *v1beta1.InferenceService {
		isvc := isvcFixture(v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     canaryBody(10, 100),
		})
		isvc.Status.Canary = &v1beta1.CanaryStatus{RolledBackRevisionHash: rejection}
		// The hold is settled while the rejection stands; resume re-arms the
		// unit at Pending as it clears the rejection.
		phase := v1beta1.RolloutPhaseRolledBack
		if rejection == "" {
			phase = v1beta1.RolloutPhasePending
		}
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {RolloutPhase: phase},
		}
		isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
			Outcome: v1beta1.RolloutRunRolledBack,
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
			},
		}}
		return isvc
	}
	heldIR := func() *v1beta1.InferenceReplica {
		// The hold leaves the IR naming the rejected revision as its spec
		// target with its instances back on stable.
		ir := irFixture(oldRev, newRev)
		ir.Status.Replicas = 2
		ir.Status.UpdatedReplicas = 0
		return ir
	}

	// Baseline: while the rejection stands, the hold suppresses the reopen.
	held := rolledBack(hashOf(t, newRev))
	if _, err := Reconcile(context.Background(), testInputs(t, held, heldIR())); err != nil {
		t.Fatal(err)
	}
	if v1beta1.RolloutRunActive(held) {
		t.Fatal("the rejection must still suppress the reopen — the baseline this test contrasts with")
	}

	// Resumed: the canary layer cleared the rejection, nothing else changed.
	resumed := rolledBack("")
	if _, err := Reconcile(context.Background(), testInputs(t, resumed, heldIR())); err != nil {
		t.Fatal(err)
	}
	if !v1beta1.RolloutRunActive(resumed) {
		t.Fatal("clearing the rejection must reopen a run over the same revision, or resume stalls on RolledBack with no ladder to re-enter")
	}
	if got := pinnedRevision(resumed.Status.Rollout.ActiveRun.TargetRevisions, v1beta1.EngineComponent); got != hashOf(t, newRev) {
		t.Fatalf("the reopened run must target the previously rejected revision, got %q", got)
	}
}

func TestStickyRejectUsesPerComponentTargets(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	isvc.Status.Canary = &v1beta1.CanaryStatus{RolledBackRevisionHash: "router-new"}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunRolledBack,
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.RouterComponent, Revision: "router-new", StableRevision: "router-old"},
			{Component: v1beta1.EngineComponent, Revision: "engine-new", StableRevision: "engine-old"},
		},
	}}
	targets := map[v1beta1.ComponentType]targetPair{
		v1beta1.RouterComponent: {current: "router-old", target: "router-new", replicas: 1},
		v1beta1.EngineComponent: {current: "engine-old", target: "engine-new", replicas: 2},
	}

	if divergedMember(isvc, targets) {
		t.Fatal("the exact rejected target set must suppress every group member")
	}
	targets[v1beta1.EngineComponent] = targetPair{current: "engine-old", target: "engine-next", replicas: 2}
	if !divergedMember(isvc, targets) {
		t.Fatal("a different secondary target must open a new rollout")
	}
}

func TestRetargetDuringRollbackUsesActiveComponentTargets(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	isvc.Status.Canary = &v1beta1.CanaryStatus{RolledBackRevisionHash: "router-new"}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.RouterComponent, Revision: "router-new", StableRevision: "router-old"},
			{Component: v1beta1.EngineComponent, Revision: "engine-new", StableRevision: "engine-old"},
		},
		Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{
			Group: *isvc.Spec.Rollout.Groups[0].DeepCopy(),
		}}},
	}}
	targets := map[v1beta1.ComponentType]targetPair{
		v1beta1.RouterComponent: {current: "router-old", target: "router-new"},
		v1beta1.EngineComponent: {current: "engine-old", target: "engine-next"},
	}

	if !retargeted(isvc, isvc.Status.Rollout.ActiveRun, targets) {
		t.Fatal("a new secondary target during rollback must supersede the active run")
	}
}

// A conflict retry re-bases an in-memory status onto the fresher live
// object; a stale writer must not roll the pinned plan back to a
// predecessor, and must not disarm the pre-step hold.
func TestPreserveNewerRunKeepsFresherPin(t *testing.T) {
	older := metav1.NewTime(time.Unix(1000, 0))
	newer := metav1.NewTime(time.Unix(2000, 0))

	stale := &v1beta1.InferenceServiceStatus{
		Canary: &v1beta1.CanaryStatus{},
		Rollout: &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: older, PinnedAt: older,
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{PortableDigest: "rp1:old"}}},
		}},
	}
	live := &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-1", OpenedAt: older, PinnedAt: newer,
		Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{PortableDigest: "rp1:new"}}},
	}}

	PreserveNewerRun(stale, live, true)
	if stale.Rollout.ActiveRun.Plan.Groups[0].PortableDigest != "rp1:new" {
		t.Fatalf("stale writer must keep the fresher pin, got %s", stale.Rollout.ActiveRun.Plan.Groups[0].PortableDigest)
	}
	if !stale.Canary.PreStepHold {
		t.Fatal("an armed pre-step hold must survive the re-base")
	}

	// The reverse direction keeps dst: the current pass's boundary is newer.
	dst := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-2", OpenedAt: newer, PinnedAt: newer,
		Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{PortableDigest: "rp1:current"}}},
	}}}
	liveOld := &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-1", OpenedAt: older, PinnedAt: older,
	}}
	PreserveNewerRun(dst, liveOld, false)
	if dst.Rollout.ActiveRun.RunID != "run-2" {
		t.Fatal("a newer dst boundary must win over an older live state")
	}

	// A closed live run (fresher ClosedAt) beats a stale still-open copy.
	closedAt := metav1.NewTime(time.Unix(3000, 0))
	staleOpen := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-2", OpenedAt: newer, PinnedAt: newer,
	}}}
	liveClosed := &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &closedAt,
	}}
	PreserveNewerRun(staleOpen, liveClosed, false)
	if staleOpen.Rollout.ActiveRun != nil || staleOpen.Rollout.LastRun == nil {
		t.Fatal("a fresher close must not be resurrected by a stale open copy")
	}
}

// A second write for the same run and outcome keeps the first recorded close.
func TestPreserveNewerRunKeepsTheFirstCloseOfARun(t *testing.T) {
	first := metav1.NewTime(time.Unix(1000, 0))
	later := metav1.NewTime(time.Unix(2000, 0))

	// The stale pass re-closes run-7 Completed a thousand seconds after
	// the live object closed it; no run is open on either side.
	stale := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{
		LastRun: &v1beta1.RolloutRunRecord{RunID: "run-7", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &later},
	}}
	live := &v1beta1.RolloutStatus{
		LastRun: &v1beta1.RolloutRunRecord{RunID: "run-7", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &first},
	}
	PreserveNewerRun(stale, live, false)
	if got := stale.Rollout.LastRun.ClosedAt; !got.Equal(&first) {
		t.Fatalf("the first close of run-7 stands, got %v want %v", got, &first)
	}

	// Both passes close run-7 and open another run.
	staleRetarget := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{RunID: "run-9", OpenedAt: later, PinnedAt: later},
		LastRun:   &v1beta1.RolloutRunRecord{RunID: "run-7", Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &later},
	}}
	liveRetarget := &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{RunID: "run-8", OpenedAt: first, PinnedAt: first},
		LastRun:   &v1beta1.RolloutRunRecord{RunID: "run-7", Outcome: v1beta1.RolloutRunSuperseded, ClosedAt: &first},
	}
	PreserveNewerRun(staleRetarget, liveRetarget, false)
	if got := staleRetarget.Rollout.LastRun.ClosedAt; !got.Equal(&first) {
		t.Fatalf("the first close of run-7 stands beside a successor, got %v want %v", got, &first)
	}

	// Another outcome for the same run is a genuine conflict, not a
	// re-close: the newer clock wins.
	conflict := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{
		LastRun: &v1beta1.RolloutRunRecord{RunID: "run-7", Outcome: v1beta1.RolloutRunRolledBack, ClosedAt: &later},
	}}
	PreserveNewerRun(conflict, live, false)
	if got := conflict.Rollout.LastRun.ClosedAt; !got.Equal(&later) {
		t.Fatalf("a conflicting outcome keeps the newer clock, got %v want %v", got, &later)
	}

	// Another run's close is a newer boundary, not a re-close: the newer
	// clock wins.
	other := &v1beta1.InferenceServiceStatus{Rollout: &v1beta1.RolloutStatus{
		LastRun: &v1beta1.RolloutRunRecord{RunID: "run-8", Outcome: v1beta1.RolloutRunCompleted, ClosedAt: &later},
	}}
	PreserveNewerRun(other, live, false)
	if got := other.Rollout.LastRun; got.RunID != "run-8" || !got.ClosedAt.Equal(&later) {
		t.Fatalf("another run's close keeps the newer clock, got %+v", got)
	}
}

func TestFirstCloseNeedsAnIDAndARecordedTime(t *testing.T) {
	first := metav1.NewTime(time.Unix(10, 0))
	later := metav1.NewTime(time.Unix(20, 0))
	for _, tc := range []struct {
		name string
		id   string
		at   *metav1.Time
	}{
		{"missing time", "run-a", nil},
		{"zero time", "run-a", &metav1.Time{}},
		{"missing ID", "", &first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
				RunID: tc.id, Outcome: v1beta1.RolloutRunCompleted, ClosedAt: tc.at,
			}}
			pass := &v1beta1.InferenceServiceStatus{Rollout: live.DeepCopy()}
			pass.Rollout.LastRun.ClosedAt = &later
			PreserveNewerRun(pass, live, false)
			if got := pass.Rollout.LastRun.ClosedAt; !got.Equal(&later) {
				t.Fatalf("the pass has a close time of %v, the write kept %v", later, got)
			}
		})
	}
}

func TestMatchingRollbackKeepsTheRecordedDecoderRevision(t *testing.T) {
	first := metav1.NewTime(time.Unix(10, 0))
	later := metav1.NewTime(time.Unix(20, 0))
	live := &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		RunID: "run-a", Outcome: v1beta1.RolloutRunRolledBack, ClosedAt: &first,
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.DecoderComponent, Revision: "v2"}},
	}}
	pass := &v1beta1.InferenceServiceStatus{Rollout: live.DeepCopy()}
	pass.Rollout.LastRun.ClosedAt = &later
	pass.Rollout.LastRun.TargetRevisions[0].Revision = "v3"
	PreserveNewerRun(pass, live, false)
	if got := pass.Rollout.LastRun.TargetRevisions[0].Revision; got != "v2" {
		t.Fatalf("the decoder rolled back from v2, the record now says %s", got)
	}
}

// twoUnitRun pins a run over two canary groups, one per unit, whose stable
// revisions were unknown when it opened (the shape a run has at creation).
func twoUnitRun(isvc *v1beta1.InferenceService, routerRev, engineRev string) {
	groups := []v1beta1.RolloutRunGroup{
		{Source: v1beta1.RolloutPlanSourceInline, Group: v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, Canary: canaryBody(50, 100)}},
		{Source: v1beta1.RolloutPlanSourceInline, Group: v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: canaryBody(25, 100)}},
	}
	concurrent := v1beta1.RolloutGroupOrderingConcurrent
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{GroupOrdering: &concurrent, Groups: []v1beta1.RolloutGroup{groups[0].Group, groups[1].Group}}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "creation",
		OpenedAt: metav1.NewTime(time.Unix(900, 0)),
		PinnedAt: metav1.NewTime(time.Unix(900, 0)),
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.RouterComponent, Revision: routerRev},
			{Component: v1beta1.EngineComponent, Revision: engineRev},
		},
		Plan: v1beta1.RolloutRunPlan{Groups: groups},
	}}
}

func routerIR(current, target string) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a-router", Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    current,
			UpdateRevision:     target,
			Replicas:           1,
			UpdatedReplicas:    1,
		},
	}
}

// A retarget of one unit supersedes the open run and carries its stable
// revisions forward. An unknown stable stays unknown only for the component
// that moved; a component that stayed put is on the revision it targets, and
// that is its stable. Carrying the unknown would make the idle unit look
// retargeted and arm its ladder.
func TestRetargetKeepsUnmovedComponentStableKnown(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{})
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	twoUnitRun(isvc, "rrrrrrrr", "aaaaaaaa")
	in := testInputs(t, isvc, routerIR("llm-a-router-rrrrrrrr", "llm-a-router-ssssssss"), irFixture(oldRev, oldRev))

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil || active.RunID == "creation" {
		t.Fatalf("the router retarget must open a fresh run, got %+v", active)
	}
	got := map[v1beta1.ComponentType]v1beta1.RolloutRunTarget{}
	for _, target := range active.TargetRevisions {
		got[target.Component] = target
	}
	if got[v1beta1.RouterComponent].Revision != "ssssssss" || got[v1beta1.RouterComponent].StableRevision != "" {
		t.Fatalf("moved router keeps its unknown stable: %+v", got[v1beta1.RouterComponent])
	}
	if got[v1beta1.EngineComponent].Revision != "aaaaaaaa" || got[v1beta1.EngineComponent].StableRevision != "aaaaaaaa" {
		t.Fatalf("unmoved engine must record its current revision as stable: %+v", got[v1beta1.EngineComponent])
	}
}

// A known pinned stable is carried through a retarget for a Component that
// stayed on its pinned revision as much as for one that moved; the fresh run
// resolves a stable afresh only where the pin recorded none.
func TestRetargetCarriesAKnownStableForAnUnmovedComponent(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{})
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	twoUnitRun(isvc, "rrrrrrrr", "aaaaaaaa")
	isvc.Status.Rollout.ActiveRun.TargetRevisions[1].StableRevision = "zzzzzzzz"
	in := testInputs(t, isvc, routerIR("llm-a-router-rrrrrrrr", "llm-a-router-ssssssss"), irFixture(oldRev, oldRev))

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil || active.RunID == "creation" {
		t.Fatalf("the router retarget must open a fresh run, got %+v", active)
	}
	for _, target := range active.TargetRevisions {
		if target.Component != v1beta1.EngineComponent {
			continue
		}
		if target.Revision != "aaaaaaaa" || target.StableRevision != "zzzzzzzz" {
			t.Fatalf("unmoved engine must carry its pinned stable: %+v", target)
		}
		return
	}
	t.Fatal("the fresh run pins no engine target")
}

// A run opened with no stable revision (creation) whose canary unit never
// armed must still close once the unit converges; otherwise the creation
// plan stays pinned and later spec edits are ignored.
func TestCreationRunClosesWithoutCanaryState(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{})
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	twoUnitRun(isvc, "rrrrrrrr", "aaaaaaaa")
	engine := irFixture(oldRev, oldRev)
	engine.Status.Replicas, engine.Status.UpdatedReplicas = 1, 1
	in := testInputs(t, isvc, routerIR("llm-a-router-rrrrrrrr", "llm-a-router-rrrrrrrr"), engine)

	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatalf("a converged run with no canary state must close, still active: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("last run = %+v, want Completed", last)
	}
}

// Concurrent groups: revisions for the two-group isolation fixtures.
const (
	routerStableRev   = "llm-a-router-11111111"
	routerRejectedRev = "llm-a-router-22222222"
	engineStableRev   = "llm-a-engine-33333333"
	engineNewRev      = "llm-a-engine-44444444"
)

func hashOf(t *testing.T, revName string) string {
	t.Helper()
	h := query.RevisionFromName(revName).Hash()
	if h == "" {
		t.Fatalf("revision %q has no hash", revName)
	}
	return h
}

// concurrentCanaryISVC is the two-independent-canaries shape: a router group
// and an engine group over disjoint Components, declared Concurrent. The
// router carries a standing rollback; the engine has never failed.
func concurrentCanaryISVC(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	one := 1
	ordering := v1beta1.RolloutGroupOrderingConcurrent
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "ns"},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}},
			Router: &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}},
			Rollout: &v1beta1.RolloutSpec{
				GroupOrdering: &ordering,
				Groups: []v1beta1.RolloutGroup{
					{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, Canary: canaryBody(10, 100)},
					{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: canaryBody(10, 100)},
				},
			},
		},
	}
	// The router's ladder failed and settled on its sticky hold; the engine's
	// has no failure of its own.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.RouterComponent: {
			RolloutPhase: v1beta1.RolloutPhaseRolledBack,
			Canary: &v1beta1.CanaryStatus{
				CurrentStep:            2,
				RolledBackRevisionHash: hashOf(t, routerRejectedRev),
				StableRevisionHash:     hashOf(t, routerStableRev),
			},
		},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{
		LastRun: &v1beta1.RolloutRunRecord{
			Outcome: v1beta1.RolloutRunRolledBack,
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.RouterComponent, Revision: hashOf(t, routerRejectedRev), StableRevision: hashOf(t, routerStableRev)},
				{Component: v1beta1.EngineComponent, Revision: hashOf(t, engineStableRev), StableRevision: hashOf(t, engineStableRev)},
			},
		},
	}
	return isvc
}

func namedIR(name, current, target string) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    current,
			UpdateRevision:     target,
		},
	}
}

func pinnedTargetFor(t *testing.T, run *v1beta1.RolloutRun, comp v1beta1.ComponentType) v1beta1.RolloutRunTarget {
	t.Helper()
	for _, target := range run.TargetRevisions {
		if target.Component == comp {
			return target
		}
	}
	t.Fatalf("run pins no target for %s (pinned: %+v)", comp, run.TargetRevisions)
	return v1beta1.RolloutRunTarget{}
}

func TestOpenDoesNotRearmAnotherGroupsRejectedRevision(t *testing.T) {
	// An engine-only retarget opens the run. The router's IR target still
	// points at the revision the router's own canary rejected — that is the
	// sticky hold, not a fresh ask. Pinning it would re-present a revision
	// already known to fail, and its rollback would close the shared run and
	// throw away the engine's progress.
	isvc := concurrentCanaryISVC(t)
	in := testInputs(t, isvc,
		namedIR("llm-a-router", routerStableRev, routerRejectedRev),
		namedIR("llm-a-engine", engineStableRev, engineNewRev),
	)

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !out.Opened {
		t.Fatalf("engine retarget did not open a run (outcome %+v, planReady %+v)", out, planReady(isvc))
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil {
		t.Fatal("no ActiveRun after open")
	}

	router := pinnedTargetFor(t, active, v1beta1.RouterComponent)
	if router.Revision == hashOf(t, routerRejectedRev) {
		t.Errorf("router re-armed at its rejected revision %s", router.Revision)
	}
	if router.Revision != hashOf(t, routerStableRev) {
		t.Errorf("router Revision: got %s want its stable %s", router.Revision, hashOf(t, routerStableRev))
	}
	if engine := pinnedTargetFor(t, active, v1beta1.EngineComponent); engine.Revision != hashOf(t, engineNewRev) {
		t.Errorf("engine Revision: got %s want the retarget %s", engine.Revision, hashOf(t, engineNewRev))
	}
}

func TestStandingRollbackDoesNotCloseAnotherGroupsRun(t *testing.T) {
	// The router's rollback is settled and this run never presented the
	// rejected revision. Closing the run on it would end the engine's rollout
	// for a failure that is not the engine's and that this run did not cause —
	// the loop that makes a broken group block every other group forever.
	isvc := concurrentCanaryISVC(t)
	in := testInputs(t, isvc,
		namedIR("llm-a-router", routerStableRev, routerRejectedRev),
		namedIR("llm-a-engine", engineStableRev, engineNewRev),
	)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("open: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun == nil {
		t.Fatal("no ActiveRun after open")
	}

	// Next pass, same observed state: the run must still be open and driving.
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun == nil {
		last := isvc.Status.Rollout.LastRun
		t.Fatalf("run closed on the router's standing rollback (lastRun %+v, outcome %+v)", last, out)
	}
}

func TestStickyRejectIsScopedToTheGroupThatRolledBack(t *testing.T) {
	// The rejection belongs to the router's ladder. Crediting it to the engine
	// would read the engine's live target as a hold and stall it behind a
	// failure it had no part in.
	isvc := concurrentCanaryISVC(t)
	targets := map[v1beta1.ComponentType]targetPair{
		v1beta1.RouterComponent: {current: hashOf(t, routerStableRev), target: hashOf(t, routerRejectedRev)},
		v1beta1.EngineComponent: {current: hashOf(t, engineStableRev), target: hashOf(t, engineNewRev)},
	}
	rejected := stickyRejectHashes(isvc, targets)
	if got := rejected[v1beta1.RouterComponent]; got != hashOf(t, routerRejectedRev) {
		t.Errorf("router reject: got %q want %q", got, hashOf(t, routerRejectedRev))
	}
	if got, ok := rejected[v1beta1.EngineComponent]; ok {
		t.Errorf("engine carries a reject %q it never earned", got)
	}
	if !divergedMember(isvc, targets) {
		t.Error("engine retarget must count as divergence; it is held behind the router's rollback")
	}
}

func TestRolledBackRunStillClosesForTheGroupThatFailed(t *testing.T) {
	// Per-group reject scoping must not swallow a real rollback: when the run
	// pinned the revision the canary rejected, it closes RolledBack.
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhaseRolledBack,
			Canary: &v1beta1.CanaryStatus{
				CurrentStep:            1,
				RolledBackRevisionHash: hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
			},
		},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID: "llm-a-run",
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
			},
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{
				Group: v1beta1.RolloutGroup{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					Canary:     canaryBody(10, 100),
				},
			}}},
		},
	}
	in := testInputs(t, isvc, namedIR("llm-a-engine", oldRev, newRev))
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatal("run stayed open through its own rollback")
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunRolledBack {
		t.Errorf("lastRun outcome: got %+v want RolledBack", last)
	}
}

// A hub-derived ISVC carries its policy identity only in the derive-time
// annotation, which has no progression field, and the hub drops the spec ref
// in favour of the inlined body. The pinned ref must still name a
// progression: status.rollout.activeRun's policyRef.progression is a required
// CRD enum, so a zero value fails every status write for the life of the run
// and the canary machinery never sees an ActiveRun.
func TestDerivedGroupPinsProgressionFromComposedBody(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group v1beta1.RolloutGroup
		want  v1beta1.RolloutProgressionKind
	}{
		{
			name: "canary",
			group: v1beta1.RolloutGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary:     canaryBody(10, 100),
			},
			want: v1beta1.RolloutProgressionCanary,
		},
		{
			name: "blueGreen",
			group: v1beta1.RolloutGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				BlueGreen:  &v1beta1.GroupBlueGreen{},
			},
			want: v1beta1.RolloutProgressionBlueGreen,
		},
		{
			name: "rollingUpdate",
			group: v1beta1.RolloutGroup{
				Components:    []v1beta1.ComponentType{v1beta1.EngineComponent},
				RollingUpdate: &v1beta1.GroupRollingUpdate{},
			},
			want: v1beta1.RolloutProgressionRollingUpdate,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := isvcFixture(tc.group)
			isvc.Annotations = map[string]string{
				constants.RolloutPlanSourceAnnotation: "0=vllm-engine-standard@rp1:8b734048103c",
			}
			in := testInputs(t, isvc, irFixture(oldRev, newRev))

			out, err := Reconcile(context.Background(), in)
			if err != nil || out.Parked {
				t.Fatalf("unexpected: %v %+v", err, out)
			}
			active := isvc.Status.Rollout.ActiveRun
			if active == nil || len(active.Plan.Groups) != 1 {
				t.Fatalf("run not pinned: %+v", isvc.Status.Rollout)
			}
			g := active.Plan.Groups[0]
			if g.Source != v1beta1.RolloutPlanSourcePolicy {
				t.Fatalf("source = %q, want the derived group to report policy provenance", g.Source)
			}
			if g.PolicyRef == nil || g.PolicyRef.Name != "vllm-engine-standard" {
				t.Fatalf("policyRef = %+v", g.PolicyRef)
			}
			if g.PolicyRef.Progression != tc.want {
				t.Fatalf("policyRef.progression = %q, want %q; an empty value is rejected by the status subresource enum",
					g.PolicyRef.Progression, tc.want)
			}
			if g.PortableDigest == "" || g.Group.PolicyRef != nil {
				t.Fatalf("pinned group must carry the resolved body and a digest, no ref: %+v", g)
			}
		})
	}
}

// The provenance the plan pins must survive into the closed-run record, which
// is the other status surface that serialises a RolloutPolicyRef.
func TestDerivedGroupProgressionSurvivesIntoRunRecord(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Annotations = map[string]string{
		constants.RolloutPlanSourceAnnotation: "0=vllm-engine-standard@rp1:8b734048103c",
	}
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil {
		t.Fatal("run not pinned")
	}
	closeRun(isvc, active, v1beta1.RolloutRunCompleted, metav1.NewTime(time.Unix(2000, 0)))

	last := isvc.Status.Rollout.LastRun
	if last == nil || len(last.Groups) != 1 {
		t.Fatalf("record = %+v", last)
	}
	ref := last.Groups[0].PolicyRef
	if ref == nil || ref.Progression != v1beta1.RolloutProgressionCanary {
		t.Fatalf("lastRun.groups[0].policyRef = %+v, want progression %q", ref, v1beta1.RolloutProgressionCanary)
	}
}

// derivedProvenance's annotation format is "<idx>=<name>@<digest>" — it has no
// progression field, so the refs it returns deliberately leave Progression
// unset. This pins that contract: a caller putting one of these on status must
// fill Progression itself.
func TestDerivedProvenanceLeavesProgressionUnset(t *testing.T) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llm-a", Namespace: "ns",
		Annotations: map[string]string{
			constants.RolloutPlanSourceAnnotation: "0=example-router-standard@rp1:aaf48b2c4d29;1=vllm-engine-standard@rp1:8b734048103c",
		},
	}}

	got := derivedProvenance(isvc)
	if len(got) != 2 {
		t.Fatalf("parsed %d entries, want 2: %+v", len(got), got)
	}
	for idx, p := range got {
		if p.Source != v1beta1.RolloutPlanSourcePolicy {
			t.Errorf("groups[%d].source = %q", idx, p.Source)
		}
		if p.PolicyRef == nil {
			t.Fatalf("groups[%d]: nil policyRef", idx)
		}
		if p.PolicyRef.Progression != "" {
			t.Errorf("groups[%d].policyRef.progression = %q, want unset; the annotation carries no progression",
				idx, p.PolicyRef.Progression)
		}
	}
	if got[0].PolicyRef.Name != "example-router-standard" || got[0].PortableDigest != "rp1:aaf48b2c4d29" {
		t.Errorf("groups[0] = %+v", got[0])
	}
	if got[1].PolicyRef.Name != "vllm-engine-standard" || got[1].PortableDigest != "rp1:8b734048103c" {
		t.Errorf("groups[1] = %+v", got[1])
	}
}

// A rollback in progress keeps its run open: the run closes on the primary's
// phase, and RollingBack is the unit still reverting (the primary's own pods
// or a member's), so the members' reverts stay licensed by the pin.
func TestRollingBackRunStaysOpen(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhaseRollingBack,
			Canary: &v1beta1.CanaryStatus{
				CurrentStep:            1,
				RolledBackRevisionHash: hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
			},
		},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID: "llm-a-run",
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
			},
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{
				Group: v1beta1.RolloutGroup{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					Canary:     canaryBody(10, 100),
				},
			}}},
		},
	}
	in := testInputs(t, isvc, namedIR("llm-a-engine", oldRev, newRev))
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun == nil {
		t.Fatalf("a rollback still in progress must keep its run pinned, got lastRun=%+v", isvc.Status.Rollout.LastRun)
	}
}

// A canary run at the done sentinel stays open while its unit still reads
// Promoting: the sentinel released the last held instance, and the unit
// reports Stable only once that instance has rolled. The run closes Completed
// on that report, so a plan resolved only through the pin keeps driving the
// unit until then.
func TestCanaryRunClosesOnceTheUnitReadsStable(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhasePromoting,
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash:    hashOf(t, newRev),
				StableRevisionHash:    hashOf(t, oldRev),
				CurrentStep:           2,
				ObservedTrafficWeight: 100,
			},
		},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID: "llm-a-run",
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
			},
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{
				Group: v1beta1.RolloutGroup{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					Canary:     canaryBody(10, 100),
				},
			}}},
		},
	}
	converged := namedIR("llm-a-engine", newRev, newRev)
	converged.Status.Replicas, converged.Status.UpdatedReplicas = 4, 4
	in := testInputs(t, isvc, converged)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun == nil {
		t.Fatalf("a unit still Promoting at the done sentinel must keep its run pinned, got lastRun=%+v", isvc.Status.Rollout.LastRun)
	}

	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseStable
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatalf("a unit that reads Stable on a converged workload must close its run, still active: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
}

// A run adopted around an in-flight canary finds the IRs already advanced
// to their targets, so the current revision names no stable. The unit's
// record may carry none either, and a secondary has no record at all; each
// Component's LatestRolledoutRevision, the revision that last owned its
// traffic, is what the pin then records as its stable revision.
func TestAdoptedRunPinsStableFromTheRolledOutRevision(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Canary:                  &v1beta1.CanaryStatus{CanaryRevisionHash: "bbbbbbbb", CurrentStep: 0},
			RolloutPhase:            v1beta1.RolloutPhasePending,
			LatestRolledoutRevision: "llm-a-engine-rev-aaaaaaaa",
		},
		v1beta1.DecoderComponent: {LatestRolledoutRevision: "llm-a-decoder-rev-cccccccc"},
	}
	in := testInputs(t, isvc, irFixture(newRev, newRev), namedIR("llm-a-decoder", "llm-a-decoder-dddddddd", "llm-a-decoder-dddddddd"))

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Opened || !out.Adopted {
		t.Fatalf("run boundary = %+v, want adopted open", out)
	}
	engine := pinnedTargetFor(t, isvc.Status.Rollout.ActiveRun, v1beta1.EngineComponent)
	if engine.Revision != "bbbbbbbb" || engine.StableRevision != "aaaaaaaa" {
		t.Fatalf("engine pin = %+v, want stable aaaaaaaa from its rolled-out revision", engine)
	}
	decoder := pinnedTargetFor(t, isvc.Status.Rollout.ActiveRun, v1beta1.DecoderComponent)
	if decoder.Revision != "dddddddd" || decoder.StableRevision != "cccccccc" {
		t.Fatalf("decoder pin = %+v, want stable cccccccc from its rolled-out revision", decoder)
	}
}

// refCanaryAtStep is a ref-sourced canary group whose unit reads Stable at
// the given step of the policy's two-step ladder, on converged IRs with no
// run pinned.
func refCanaryAtStep(t *testing.T, step int32) (*v1beta1.InferenceService, Inputs) {
	t.Helper()
	body := canaryBody(10, 100)
	body.Prometheus = &v1beta1.AnalysisPrometheus{ProviderRef: &v1beta1.MetricProviderRef{Name: "cluster-prometheus"}}
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-std-v1", Namespace: "ns", Generation: 1},
		Spec:       v1beta1.RolloutPolicySpec{Canary: body},
	}
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhaseStable,
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash:    hashOf(t, newRev),
				StableRevisionHash:    hashOf(t, oldRev),
				CurrentStep:           step,
				ObservedTrafficWeight: 100,
			},
		},
	}
	converged := namedIR("llm-a-engine", newRev, newRev)
	converged.Status.Replicas, converged.Status.UpdatedReplicas = 4, 4
	return isvc, testInputs(t, isvc, converged, policy)
}

// A finished ref-sourced ladder is judged against the composed policy body,
// as an inline one is against its own: no run opens, so none closes and
// reopens on alternate passes.
func TestFinishedRefCanaryOpensNoRun(t *testing.T) {
	isvc, in := refCanaryAtStep(t, 2)
	for pass := 0; pass < 4; pass++ {
		out, err := Reconcile(context.Background(), in)
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if out.Opened {
			t.Fatalf("pass %d opened run %s around a finished ref-sourced canary", pass, isvc.Status.Rollout.ActiveRun.RunID)
		}
		if isvc.Status.Rollout != nil && isvc.Status.Rollout.ActiveRun != nil {
			t.Fatalf("pass %d left a run pinned: %+v", pass, isvc.Status.Rollout.ActiveRun)
		}
	}
	if c := planReady(isvc); c == nil || c.Reason != v1beta1.RolloutPlanReasonNoRun {
		t.Fatalf("RolloutPlanReady = %+v, want reason %s", c, v1beta1.RolloutPlanReasonNoRun)
	}
}

// A ref-sourced ladder short of the composed body's last step is still
// in flight and is adopted in place.
func TestMidLadderRefCanaryIsAdopted(t *testing.T) {
	isvc, in := refCanaryAtStep(t, 1)
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Opened || !out.Adopted {
		t.Fatalf("outcome = %+v, want an adopted run", out)
	}
	if isvc.Status.Rollout == nil || isvc.Status.Rollout.ActiveRun == nil {
		t.Fatal("run not pinned")
	}
}

// A finished unit whose recorded step was rewritten below zero is still
// finished. Status is a subresource nothing validates, so a hand edit or another
// writer can leave a negative step on a unit that reads Stable
// with its replica converged; the step is read back as past the last step,
// the same reading the canary executor makes, so no run opens around it:
// whether completion dropped the stable identity or a later write set it
// equal to the canary hash, under an inline or a referenced plan, with or
// without a closed run on file. A drain at 100% given the same write is
// read at its last step, still in flight, and is adopted.
func TestAFinishedCanaryWithANegativeStepOpensNoRun(t *testing.T) {
	rewritten := func(stable string) *v1beta1.CanaryStatus {
		return &v1beta1.CanaryStatus{CanaryRevisionHash: hashOf(t, newRev), StableRevisionHash: stable, CurrentStep: -1, ObservedTrafficWeight: 100}
	}
	cases := map[string]struct {
		group  v1beta1.RolloutGroup
		stable string
		closed bool
	}{
		"Closed/inline/stableDropped":      {inlineCanary(), "", true},
		"Closed/inline/stableEqualsCanary": {inlineCanary(), hashOf(t, newRev), true},
		"Closed/ref/stableEqualsCanary":    {refCanary(policyName), hashOf(t, newRev), true},
		"NoRun/inline/stableEqualsCanary":  {inlineCanary(), hashOf(t, newRev), false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			isvc := isvcFixture(tc.group)
			setEngineUnit(isvc, v1beta1.RolloutPhaseStable, rewritten(tc.stable))
			if tc.closed {
				isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunCompleted}}
			}
			objects := []runtime.Object{settledIR(newRev)}
			if tc.group.PolicyRef != nil {
				objects = append(objects, canaryPolicy(policyName))
			}
			for i := 0; i < 3; i++ {
				if out := pass(t, isvc, objects...); out.Opened || out.Adopted || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("pass %d opened a run around a finished unit: %+v %+v", i, out, isvc.Status.Rollout.ActiveRun)
				}
			}
			requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			if tc.closed && (isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted) {
				t.Fatalf("the closed record was touched: %+v", isvc.Status.Rollout.LastRun)
			}
			if cs := isvc.Status.Components[v1beta1.EngineComponent].Canary; cs == nil || cs.CurrentStep != -1 {
				t.Fatalf("the run layer rewrote the unit's record, which is the canary executor's: %+v", cs)
			}
		})
	}
	t.Run("Closed/drainIsAdopted", func(t *testing.T) {
		isvc := isvcFixture(inlineCanary())
		setEngineUnit(isvc, v1beta1.RolloutPhasePromoting, rewritten(hashOf(t, oldRev)))
		isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunSuperseded}}
		if out := pass(t, isvc, stragglingIR(newRev)); !out.Opened || !out.Adopted {
			t.Fatalf("outcome = %+v, want the drain adopted in place", out)
		}
	})
	t.Run("Open/finishedUnitClosesTheRun", func(t *testing.T) {
		isvc, _ := openInlineCanary(t)
		setEngineUnit(isvc, v1beta1.RolloutPhaseStable, rewritten(""))
		if out := pass(t, isvc, settledIR(newRev)); !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("outcome = %+v active=%v, want the Completed close", out, v1beta1.RolloutRunActive(isvc))
		}
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
			t.Fatalf("lastRun = %+v, want Completed", last)
		}
	})
}

// A canary unit with a prefill and a decode member: the engine is the
// primary the step machine runs through, the decoder a secondary member.
func pdCanaryGroup() v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     canaryBody(10, 100),
	}
}

// finishedCanaryRun pins a run whose unit is past its last step and reads
// Stable: group is the unit, primary its step machine's Component, and
// targets what the run pinned.
func finishedCanaryRun(t *testing.T, group v1beta1.RolloutGroup, primary v1beta1.ComponentType, primaryRev string, targets ...v1beta1.RolloutRunTarget) *v1beta1.InferenceService {
	t.Helper()
	isvc := isvcFixture(group)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		primary: {
			RolloutPhase: v1beta1.RolloutPhaseStable,
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash:    hashOf(t, primaryRev),
				CurrentStep:           int32(len(group.Canary.Steps)),
				ObservedTrafficWeight: 100,
			},
		},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID:           "llm-a-run",
			TargetRevisions: targets,
			Plan:            v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: group}}},
		},
	}
	return isvc
}

// A canary unit reads Stable as soon as every member serves on its target
// revision. The member's replica promotes its current revision only once
// every Instance is Ready on it, and an Instance still leaving in a
// scale-down delays that by a pass. Closing on the Stable read alone would
// reopen a run toward the same revision on the next pass, because the
// member's revision pair still diverges. The run stays pinned until the
// member's current revision reaches the pin, closes Completed once, and the
// pass after opens nothing. Both shapes: the lagging member is the primary
// itself, or a secondary beside a primary that never moved.
func TestACompletedCanaryWaitsForTheMemberToPromoteItsCurrentRevision(t *testing.T) {
	type shape struct {
		isvc     func(t *testing.T) *v1beta1.InferenceService
		lagging  []runtime.Object
		promoted []runtime.Object
	}
	shapes := map[string]shape{
		"the primary promotes last": {
			isvc: func(t *testing.T) *v1beta1.InferenceService {
				return finishedCanaryRun(t, inlineCanary(), v1beta1.EngineComponent, newRev,
					v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)})
			},
			lagging:  []runtime.Object{updatedIR("llm-a-engine", oldRev, newRev, 4)},
			promoted: []runtime.Object{updatedIR("llm-a-engine", newRev, newRev, 4)},
		},
		"the decoder promotes after the engine reads Stable": {
			isvc: func(t *testing.T) *v1beta1.InferenceService {
				return finishedCanaryRun(t, pdCanaryGroup(), v1beta1.EngineComponent, oldRev,
					v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: hashOf(t, oldRev), StableRevision: hashOf(t, oldRev)},
					v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: hashOf(t, decoderNewRev), StableRevision: hashOf(t, decoderRev)})
			},
			lagging:  []runtime.Object{updatedIR("llm-a-engine", oldRev, oldRev, 8), updatedIR("llm-a-decoder", decoderRev, decoderNewRev, 6)},
			promoted: []runtime.Object{updatedIR("llm-a-engine", oldRev, oldRev, 8), updatedIR("llm-a-decoder", decoderNewRev, decoderNewRev, 6)},
		},
	}
	for name, s := range shapes {
		t.Run(name, func(t *testing.T) {
			isvc := s.isvc(t)
			id := isvc.Status.Rollout.ActiveRun.RunID

			if out := pass(t, isvc, s.lagging...); out.StateChanged {
				t.Fatalf("outcome = %+v, want the run kept pinned while the member's current revision trails the pin; lastRun=%+v", out, isvc.Status.Rollout.LastRun)
			}
			requireSameRun(t, isvc, id)

			if out := pass(t, isvc, s.promoted...); !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("outcome = %+v active=%v, want the run closed once the member's current revision reached the pin", out, v1beta1.RolloutRunActive(isvc))
			}
			if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
				t.Fatalf("lastRun = %+v, want Completed", last)
			}

			if out := pass(t, isvc, s.promoted...); out.Opened || out.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("outcome = %+v active=%v, want no second run after a completed canary", out, v1beta1.RolloutRunActive(isvc))
			}
		})
	}
}

// updatedIR is a replica whose every Instance counts on the target revision;
// current is whatever the replica has promoted so far.
func updatedIR(name, current, target string, replicas int32) *v1beta1.InferenceReplica {
	ir := namedIR(name, current, target)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = replicas, replicas
	return ir
}

// The wait for a member's current revision cannot outlive the pin it waits
// on: a member whose target moves to a third revision before its replica
// promoted the second is a retarget, so the run closes Superseded and a
// fresh run opens toward the third revision in the same pass.
func TestACompletedCanaryWhoseMemberMovesOnClosesSuperseded(t *testing.T) {
	const decoderThirdRev = "llm-a-decoder-ffffffff"
	isvc := finishedCanaryRun(t, pdCanaryGroup(), v1beta1.EngineComponent, oldRev,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: hashOf(t, oldRev), StableRevision: hashOf(t, oldRev)},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: hashOf(t, decoderNewRev), StableRevision: hashOf(t, decoderRev)})
	id := isvc.Status.Rollout.ActiveRun.RunID

	out := pass(t, isvc, updatedIR("llm-a-engine", oldRev, oldRev, 8), decoderIR(decoderRev, decoderThirdRev, 6, 0))
	if !out.StateChanged || !out.Opened {
		t.Fatalf("outcome = %+v, want the moved target to supersede the run and open a fresh one", out)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("lastRun = %+v, want Superseded", last)
	}
	run := requirePinned(t, isvc)
	if run.RunID == id {
		t.Fatalf("the superseded run kept its id %s", id)
	}
	requireTarget(t, run.TargetRevisions, v1beta1.DecoderComponent, "ffffffff", "dddddddd")
	requireTarget(t, run.TargetRevisions, v1beta1.EngineComponent, "aaaaaaaa", "aaaaaaaa")
}
