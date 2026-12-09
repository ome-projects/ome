package rolloutrun

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/rolloutpolicy"
	"sigs.k8s.io/ome/pkg/validation"
)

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
//
// Cells: run/RepinPending/canary.completed/before, run/RepinPending/canary.progress/before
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
// Cells: revision/Pinned/Stable/run.retarget[unmoved]/before, revision/Pinned/Disagrees/run.retarget[unmoved]/before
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
//
// Cells: run/Closed/ctrl.runLost/before, run/NoRun/ctrl.runLost/before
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
//
// Cells: run/Open/canary.completed/before, run/Open/ir.converged/before, run/Closed/ir.converged/before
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
//
// Cells: run/Open/spec.revision[new]/before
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

// A rollout waits for the horizontal autoscaler to apply the fixed size that placement allows.
func TestRunWaitsForTheHorizontalAutoscalerToApplyAFixedSize(t *testing.T) {
	for _, tc := range []struct {
		name    string
		class   v1beta1.AutoscalerClass
		minimum int
		capped  bool
		wait    bool
	}{
		{"fixed size", v1beta1.AutoscalerHPA, 3, false, true},
		{"room to grow", v1beta1.AutoscalerHPA, 2, false, false},
		{"placement allows two", v1beta1.AutoscalerHPA, 3, true, false},
		{"external scale request", v1beta1.AutoscalerExternal, 3, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := isvcFixture(inlineBlueGreen())
			pass(t, service, irFixture(oldRev, newRev))
			id := requirePinned(t, service).RunID
			service.Spec.Engine.MinReplicas, service.Spec.Engine.MaxReplicas = &tc.minimum, 3
			replica := irFixture(newRev, newRev)
			replica.Spec.Autoscaler = &v1beta1.ComponentAutoscaler{Class: tc.class}
			replica.Spec.Replicas = ptr.To[int32](2)
			replica.Status.Replicas, replica.Status.UpdatedReplicas = 2, 2
			if tc.capped {
				replica.Spec.PlacementReplicaLimit = ptr.To[int32](2)
				replica.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{
					PlanID: "plan-a", Revision: 1, SourceUID: "service-a", ClusterUID: "cluster-a", PauseSurge: true,
				}
			}
			pass(t, service, replica)
			if tc.wait {
				if v1beta1.ActiveRolloutRunID(service) != id {
					t.Fatal("the rollout closed at two instances before the autoscaler applied the request for three")
				}
				replica.Spec.Replicas = ptr.To[int32](3)
				replica.Status.Replicas, replica.Status.UpdatedReplicas = 3, 3
				pass(t, service, replica)
			}
			if last := requireClosed(t, service, v1beta1.RolloutRunCompleted); last.RunID != id {
				t.Fatalf("run %q completed, want %q", last.RunID, id)
			}
		})
	}
}

// A rollout can finish when every instance allowed by the active placement plan runs the new version.
func TestRunClosesAtTheCountPlacementAllows(t *testing.T) {
	for _, tc := range []struct {
		name   string
		group  v1beta1.RolloutGroup
		stable bool
		from   string
	}{
		{"blue-green", inlineBlueGreen(), false, oldRev},
		{"canary without a previous version", inlineCanary(), false, ""},
		{"canary at its last step", inlineCanary(), true, oldRev},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := isvcFixture(tc.group)
			if !pass(t, service, irFixture(tc.from, newRev)).Opened {
				t.Fatal("the rollout did not open")
			}
			if tc.stable {
				setEngineUnit(service, v1beta1.RolloutPhaseStable, &v1beta1.CanaryStatus{
					CanaryRevisionHash: hashOf(t, newRev), CurrentStep: int32(len(tc.group.Canary.Steps)),
				})
			}
			checkRunAtPlacementLimit(t, service)
		})
	}
}

func checkRunAtPlacementLimit(t *testing.T, service *v1beta1.InferenceService) {
	t.Helper()
	replica := irFixture(newRev, newRev)
	replica.Spec.Replicas = ptr.To[int32](3)
	replica.Spec.PlacementReplicaLimit = ptr.To[int32](2)
	replica.Status.Replicas, replica.Status.UpdatedReplicas = 2, 2
	openID := v1beta1.ActiveRolloutRunID(service)
	pass(t, service, replica)
	if v1beta1.ActiveRolloutRunID(service) != openID {
		t.Fatal("only two of the three requested instances reached the new version")
	}
	replica.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{
		PlanID: "plan-a", Revision: 1, SourceUID: "service-a", ClusterUID: "cluster-a", PauseSurge: true,
	}
	pass(t, service, replica)
	if v1beta1.RolloutRunActive(service) {
		t.Fatal("both allowed instances reached the new version, but the rollout still waits for a third")
	}
	if last := requireClosed(t, service, v1beta1.RolloutRunCompleted); last.RunID != openID {
		t.Fatalf("run %q completed, want %q", last.RunID, openID)
	}
}

// Opening a run preserves the revision of each group already serving its target.

// A run opens for the whole InferenceService, so one group's retarget records
// a target for every grouped Component. The tests here cover the Components
// that did not move: their stable revision is read from the InferenceReplica
// they stand on, and the status records answer only where the IR cannot.

const (
	// The revision the engine fleet stands on, current and target alike.
	engineSettledRev = "llm-a-engine-cccccccc"
	// A rolled-out record that names a revision no Instance runs any more.
	engineStaleRecord = "llm-a-engine-99999999"
	routerOldRev      = "llm-a-router-r1111111"
	routerNewRev      = "llm-a-router-r2222222"
)

// groupedFixture is isvcFixture over several rollout groups, with a router
// so a router group has a Component to record.
func groupedFixture(groups ...v1beta1.RolloutGroup) *v1beta1.InferenceService {
	isvc := isvcFixture(groups[0])
	concurrent := v1beta1.RolloutGroupOrderingConcurrent
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{GroupOrdering: &concurrent, Groups: groups}
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	return isvc
}

// irCounted publishes one Component's IR snapshot with explicit replica
// counters: updated < replicas is a Component whose revision pair agrees
// while Instances still trail it.
func irCounted(comp v1beta1.ComponentType, current, target string, replicas, updated int32) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a-" + string(comp), Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    current,
			UpdateRevision:     target,
			Replicas:           replicas,
			UpdatedReplicas:    updated,
		},
	}
}

func recordedByComponent(t *testing.T, isvc *v1beta1.InferenceService) map[v1beta1.ComponentType]v1beta1.RolloutRunTarget {
	t.Helper()
	if isvc.Status.Rollout == nil || isvc.Status.Rollout.ActiveRun == nil {
		t.Fatal("no run recorded")
	}
	out := map[v1beta1.ComponentType]v1beta1.RolloutRunTarget{}
	for _, target := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		out[target.Component] = target
	}
	return out
}

// openRouterRunBesideEngine opens the run a router-only change produces on a
// service with a router group and an engine group, where the engine's IR
// pair agrees on engineSettledRev and its status records are engineStatus.
func openRouterRunBesideEngine(t *testing.T, engineStatus v1beta1.ComponentStatusSpec, engineReplicas, engineUpdated int32) *v1beta1.InferenceService {
	t.Helper()
	isvc := groupedFixture(
		v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, Canary: canaryBody(10, 100)},
		v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: canaryBody(10, 100)},
	)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: engineStatus,
	}
	in := testInputs(t, isvc,
		irCounted(v1beta1.RouterComponent, routerOldRev, routerNewRev, 2, 0),
		irCounted(v1beta1.EngineComponent, engineSettledRev, engineSettledRev, engineReplicas, engineUpdated),
	)
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Opened || out.Adopted {
		t.Fatalf("the router change must open a fresh run, got %+v", out)
	}
	return isvc
}

// unitIdleInRun mirrors the canary executor's arming rule: a unit whose
// every recorded member has revision == stable has no work in the run.
func unitIdleInRun(active *v1beta1.RolloutRun, g *v1beta1.RolloutGroup) bool {
	members := map[v1beta1.ComponentType]bool{}
	for _, c := range g.Components {
		members[c] = true
	}
	seen := false
	for _, target := range active.TargetRevisions {
		if !members[target.Component] {
			continue
		}
		seen = true
		if target.Revision != target.StableRevision {
			return false
		}
	}
	return seen
}

// The engine fleet stands whole on one revision and only the router moved.
// The engine's recorded stable is the revision it stands on, not the one its
// rolled-out record remembers: the record would make a revision with no
// Instance the engine's rollback target and start a canary with no work.
func TestOpenPinsSettledUnitAtItsOwnRevisionOverStaleRolledOutRecord(t *testing.T) {
	isvc := openRouterRunBesideEngine(t, v1beta1.ComponentStatusSpec{
		LatestRolledoutRevision: engineStaleRecord,
	}, 4, 4)

	recorded := recordedByComponent(t, isvc)
	engine := recorded[v1beta1.EngineComponent]
	if engine.Revision != "cccccccc" || engine.StableRevision != "cccccccc" {
		t.Fatalf("engine recorded %+v, want revision and stable both at the revision it stands on", engine)
	}
	router := recorded[v1beta1.RouterComponent]
	if router.Revision != "r2222222" || router.StableRevision != "r1111111" {
		t.Fatalf("router recorded %+v, want r2222222 over stable r1111111", router)
	}
}

// The same with the stale identity in the unit's canary record.
func TestOpenPinsSettledUnitAtItsOwnRevisionOverStaleCanaryRecord(t *testing.T) {
	isvc := openRouterRunBesideEngine(t, v1beta1.ComponentStatusSpec{
		Canary: &v1beta1.CanaryStatus{StableRevisionHash: "99999999"},
	}, 4, 4)

	engine := recordedByComponent(t, isvc)[v1beta1.EngineComponent]
	if engine.Revision != "cccccccc" || engine.StableRevision != "cccccccc" {
		t.Fatalf("engine recorded %+v, want revision and stable both at the revision it stands on", engine)
	}
}

// Recording revision == stable is what keeps the unit out of the run: the
// executor starts a canary only for a unit whose recorded revision differs from
// its recorded stable.
func TestSettledUnitHasNoWorkInAnotherGroupsRun(t *testing.T) {
	isvc := openRouterRunBesideEngine(t, v1beta1.ComponentStatusSpec{
		LatestRolledoutRevision: engineStaleRecord,
	}, 4, 4)

	active := isvc.Status.Rollout.ActiveRun
	if !unitIdleInRun(active, &isvc.Spec.Rollout.Groups[1]) {
		t.Fatal("the settled engine unit must read idle in the router's run")
	}
	if unitIdleInRun(active, &isvc.Spec.Rollout.Groups[0]) {
		t.Fatal("the router unit retargeted and must start")
	}
}

// A revision pair that agrees while Instances trail is a pending roll, the
// state a mid-roll revert leaves behind, not a settled unit: its stable
// still comes from the record, so the revert starts.
func TestStragglingUnitResolvesStableFromItsRecord(t *testing.T) {
	isvc := openRouterRunBesideEngine(t, v1beta1.ComponentStatusSpec{
		LatestRolledoutRevision: engineStaleRecord,
	}, 4, 1)

	engine := recordedByComponent(t, isvc)[v1beta1.EngineComponent]
	if engine.StableRevision != "99999999" {
		t.Fatalf("straggling engine stable = %q, want the recorded 99999999", engine.StableRevision)
	}
}

// A run adopting a canary in flight keeps the records only for the unit
// whose canary it adopts. The router, rolled fully onto its canary revision
// mid-canary, resolves the stable it shifts traffic from out of its canary
// record; the engine, settled on its revision in another unit, is recorded
// where it stands and sits the run out, whatever its rolled-out record says.
func TestAdoptingRunKeepsRecordsOnlyForTheUnitInFlight(t *testing.T) {
	isvc := groupedFixture(
		v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, Canary: canaryBody(10, 100)},
		v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: canaryBody(10, 100)},
	)
	// The router's canary is live with no run recorded: the open adopts it.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.RouterComponent: {Canary: &v1beta1.CanaryStatus{CanaryRevisionHash: "r2222222", StableRevisionHash: "r1111111", CurrentStep: 0}},
		v1beta1.EngineComponent: {LatestRolledoutRevision: engineStaleRecord},
	}
	in := testInputs(t, isvc,
		irCounted(v1beta1.RouterComponent, routerNewRev, routerNewRev, 1, 1),
		irCounted(v1beta1.EngineComponent, engineSettledRev, engineSettledRev, 4, 4),
	)
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Opened || !out.Adopted {
		t.Fatalf("a live canary with no run must be adopted, got %+v", out)
	}
	recorded := recordedByComponent(t, isvc)
	router := recorded[v1beta1.RouterComponent]
	if router.Revision != "r2222222" || router.StableRevision != "r1111111" {
		t.Fatalf("adopted router recorded %+v, want r2222222 over the stable its record names, r1111111", router)
	}
	engine := recorded[v1beta1.EngineComponent]
	if engine.Revision != "cccccccc" || engine.StableRevision != "cccccccc" {
		t.Fatalf("engine recorded %+v, want revision and stable both at the revision it stands on", engine)
	}
	active := isvc.Status.Rollout.ActiveRun
	if !unitIdleInRun(active, &isvc.Spec.Rollout.Groups[1]) {
		t.Fatal("the settled engine unit must read idle in the adopted run")
	}
	if unitIdleInRun(active, &isvc.Spec.Rollout.Groups[0]) {
		t.Fatal("the adopted router unit has its canary to finish")
	}
}

// Cells: revision/Empty/run.open[stableFromCurrentOffPin]/before, revision/Empty/run.open[stableFromSettledCurrent]/before, revision/Empty/run.open[stableFromCurrentFallback]/before, revision/Empty/run.open[stableFromCanaryRecord]/before, revision/Empty/run.open[stableUnknown]/before, revision/Empty/read.pinStable[none]/before, revision/Settled/run.open[stableFromLatestRolledout]/before, revision/Settled/read.pinStable[latestRolledout]/before
func TestComponentStableRevision(t *testing.T) {
	withRecord := func() *v1beta1.InferenceService {
		isvc := isvcFixture(v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     canaryBody(10, 100),
		})
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {LatestRolledoutRevision: engineStaleRecord},
		}
		return isvc
	}
	// withoutRecord is a Component nothing has recorded yet: no rolled-out
	// revision fields and no canary record.
	withoutRecord := func() *v1beta1.InferenceService {
		return isvcFixture(v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     canaryBody(10, 100),
		})
	}
	// withCanaryRecord carries both records, so the unit's stable identity
	// is asked before the rolled-out revision.
	withCanaryRecord := func() *v1beta1.InferenceService {
		isvc := withRecord()
		isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "cccccccc", StableRevisionHash: "77777777"}
		return isvc
	}

	cases := []struct {
		name     string
		isvc     func() *v1beta1.InferenceService
		recorded string
		target   targetPair
		adopting bool
		want     string
	}{{
		name:     "a current revision off the pin is the stable",
		recorded: "bbbbbbbb",
		target:   targetPair{current: "aaaaaaaa", target: "bbbbbbbb", replicas: 2, updated: 0},
		want:     "aaaaaaaa",
	}, {
		name:     "settled on the pin: the IR, not the record",
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc", replicas: 4, updated: 4},
		want:     "cccccccc",
	}, {
		name:     "settled with no Instance at all is still settled",
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc"},
		want:     "cccccccc",
	}, {
		name:     "stragglers are a pending roll: the record stands",
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc", replicas: 4, updated: 1},
		want:     "99999999",
	}, {
		name:     "an adopting run keeps the record",
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc", replicas: 4, updated: 4},
		adopting: true,
		want:     "99999999",
	}, {
		name:     "no IR revision falls through to the record",
		recorded: "cccccccc",
		target:   targetPair{},
		want:     "99999999",
	}, {
		name:     "stragglers with no record fall back to the current revision",
		isvc:     withoutRecord,
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc", replicas: 4, updated: 1},
		want:     "cccccccc",
	}, {
		name:     "no IR revision and no record pins no stable",
		isvc:     withoutRecord,
		recorded: "cccccccc",
		target:   targetPair{},
		want:     "",
	}, {
		name:     "an adopting run with nothing on record pins no stable",
		isvc:     withoutRecord,
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc", replicas: 4, updated: 4},
		adopting: true,
		want:     "",
	}, {
		name:     "an adopting unit's stable identity answers before the record",
		isvc:     withCanaryRecord,
		recorded: "cccccccc",
		target:   targetPair{current: "cccccccc", target: "cccccccc", replicas: 4, updated: 4},
		adopting: true,
		want:     "77777777",
	}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := withRecord
			if tc.isvc != nil {
				isvc = tc.isvc
			}
			got := componentStableRevision(isvc(), v1beta1.EngineComponent, tc.recorded, tc.target, tc.adopting)
			if got != tc.want {
				t.Fatalf("componentStableRevision = %q, want %q", got, tc.want)
			}
		})
	}
}

// Inline canary settings and policy references produce the same run decisions.

// The run layer decides the same thing for a canary declared inline and for
// the same canary supplied through a policy reference, in every phase of a
// run's life and under every operator verb. Provenance (source, policy
// identity, digest) is the one thing that legitimately differs, so it is
// left out of the comparison.

// runForm is one declaration of the same canary plus the objects a
// pass must find in the cluster for it.
type runForm struct {
	name    string
	isvc    *v1beta1.InferenceService
	objects []runtime.Object
}

func runForms() []runForm {
	inline := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(50, 100),
	})
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-policy", Namespace: "ns", Generation: 2},
		Spec:       v1beta1.RolloutPolicySpec{Canary: canaryBody(50, 100)},
	}
	referenced := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: policy.Name, Progression: v1beta1.RolloutProgressionCanary},
	})
	return []runForm{{name: "inline", isvc: inline}, {name: "referenced", isvc: referenced, objects: []runtime.Object{policy}}}
}

// holdingIR is the IR a completed rollback leaves: the rejected revision is
// still its spec target while every instance is back on stable.
func holdingIR() *v1beta1.InferenceReplica {
	ir := irFixture(oldRev, newRev)
	ir.Status.Replicas = 2
	ir.Status.UpdatedReplicas = 0
	return ir
}

func rolledBackRecord(t *testing.T, isvc *v1beta1.InferenceService, rejection string, phase v1beta1.RolloutPhase) {
	t.Helper()
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: phase,
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash:     hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
				RolledBackRevisionHash: rejection,
			},
		},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunRolledBack,
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
		},
	}}
}

// runPhases shape a form into one phase of a run's life. Each returns the
// inputs for the pass under test, after any pass needed to reach the phase.
var runPhases = []struct {
	name string
	// runAfter is whether the pass under test leaves a run recorded.
	runAfter bool
	build    func(t *testing.T, f runForm) Inputs
}{
	{"no run, target diverged", true, func(t *testing.T, f runForm) Inputs {
		return testInputs(t, f.isvc, append([]runtime.Object{holdingIR()}, f.objects...)...)
	}},
	{"open run, nothing moved", true, func(t *testing.T, f runForm) Inputs {
		in := testInputs(t, f.isvc, append([]runtime.Object{irFixture(oldRev, newRev)}, f.objects...)...)
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		return in
	}},
	{"open run, target moved", true, func(t *testing.T, f runForm) Inputs {
		ir := irFixture(oldRev, newRev)
		in := testInputs(t, f.isvc, append([]runtime.Object{ir}, f.objects...)...)
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		live := &v1beta1.InferenceReplica{}
		if err := in.Client.Get(context.Background(), client.ObjectKeyFromObject(ir), live); err != nil {
			t.Fatal(err)
		}
		live.Status.UpdateRevision = "llm-a-engine-cccccccc"
		if err := in.Client.Update(context.Background(), live); err != nil {
			t.Fatal(err)
		}
		return in
	}},
	{"closed after rollback, hold standing", false, func(t *testing.T, f runForm) Inputs {
		rolledBackRecord(t, f.isvc, hashOf(t, newRev), v1beta1.RolloutPhaseRolledBack)
		return testInputs(t, f.isvc, append([]runtime.Object{holdingIR()}, f.objects...)...)
	}},
	// The executor applied a resume: the hold is cleared, nothing else moved.
	{"closed after rollback, hold cleared", true, func(t *testing.T, f runForm) Inputs {
		rolledBackRecord(t, f.isvc, "", v1beta1.RolloutPhasePending)
		return testInputs(t, f.isvc, append([]runtime.Object{holdingIR()}, f.objects...)...)
	}},
}

var runVerbs = []struct {
	name  string
	apply func(isvc *v1beta1.InferenceService)
}{
	{"read", func(*v1beta1.InferenceService) {}},
	{"promote", func(isvc *v1beta1.InferenceService) {
		annotateRun(isvc, constants.RolloutPromoteAnnotation, "bbbbbbbb")
	}},
	{"pause", func(isvc *v1beta1.InferenceService) { annotateRun(isvc, constants.PausedRolloutAnnotation, "true") }},
	{"rollback", func(isvc *v1beta1.InferenceService) { annotateRun(isvc, constants.RolloutRollbackAnnotation, "true") }},
	{"resume", func(isvc *v1beta1.InferenceService) { annotateRun(isvc, constants.RolloutResumeAnnotation, "bbbbbbbb") }},
}

func annotateRun(isvc *v1beta1.InferenceService, key, value string) {
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	isvc.Annotations[key] = value
}

// runDecision is what one run-layer pass decided and left behind, without
// the provenance fields.
type runDecision struct {
	Outcome        Outcome
	RunActive      bool
	RecordedCanary *v1beta1.GroupCanary
	RecordedGroups []v1beta1.ComponentType
	Targets        []v1beta1.RolloutRunTarget
	LastOutcome    v1beta1.RolloutRunOutcome
	PlanReady      string
	Drift          string
}

func decideRun(t *testing.T, in Inputs) (runDecision, string) {
	t.Helper()
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	isvc := in.ISVC
	// The observed policies are the pass's reading, not a decision; the two
	// forms observe different sets by construction. The run a retarget
	// closed is a reading too: its group bodies are compared, its provenance
	// and its id differ by form.
	out.Policies = rollout.Policies{}
	out.Closed = closedGroupBodies(out.Closed)
	d := runDecision{Outcome: out, RunActive: v1beta1.RolloutRunActive(isvc)}
	if isvc.Status.Rollout != nil {
		if active := isvc.Status.Rollout.ActiveRun; active != nil {
			d.Targets = active.TargetRevisions
			for i := range active.Plan.Groups {
				g := &active.Plan.Groups[i].Group
				d.RecordedGroups = append(d.RecordedGroups, g.Components...)
				if g.Canary != nil {
					d.RecordedCanary = g.Canary
				}
				if g.PolicyRef != nil {
					t.Fatalf("a recorded group must never carry a reference: %+v", g)
				}
			}
		}
		if last := isvc.Status.Rollout.LastRun; last != nil {
			d.LastOutcome = last.Outcome
		}
	}
	d.PlanReady = conditionLabel(isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition)))
	d.Drift = conditionLabel(isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanDriftCondition)))
	raw, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return d, string(raw)
}

// closedGroupBodies keeps only the group bodies of a closed run.
func closedGroupBodies(closed *v1beta1.RolloutRun) *v1beta1.RolloutRun {
	if closed == nil {
		return nil
	}
	bodies := &v1beta1.RolloutRun{}
	for i := range closed.Plan.Groups {
		bodies.Plan.Groups = append(bodies.Plan.Groups, v1beta1.RolloutRunGroup{Group: closed.Plan.Groups[i].Group})
	}
	return bodies
}

func conditionLabel(c *apis.Condition) string {
	if c == nil {
		return ""
	}
	return string(c.Status) + "/" + c.Reason
}

func TestReconcile_ReferencedCanaryRunDecidesLikeInline(t *testing.T) {
	for _, phase := range runPhases {
		for _, verb := range runVerbs {
			t.Run(phase.name+"/"+verb.name, func(t *testing.T) {
				decisions := map[string]runDecision{}
				readings := map[string]string{}
				for _, f := range runForms() {
					in := phase.build(t, f)
					verb.apply(f.isvc)
					decisions[f.name], readings[f.name] = decideRun(t, in)
				}
				if readings["inline"] != readings["referenced"] {
					t.Fatalf("the referenced canary's run decided differently from its inline form\ninline:\n%s\nreferenced:\n%s", readings["inline"], readings["referenced"])
				}
				// The comparison is not vacuous: the inline form's plan is ready,
				// the phase leaves the run it should, and an open run records the canary.
				inline := decisions["inline"]
				if inline.PlanReady == "" || inline.PlanReady == string(corev1.ConditionFalse)+"/"+v1beta1.RolloutPlanReasonPolicyNotFound {
					t.Fatalf("the inline form's plan must resolve, got %q", inline.PlanReady)
				}
				if inline.RunActive != phase.runAfter {
					t.Fatalf("the inline form must leave run recorded=%v, got %+v", phase.runAfter, inline)
				}
				if inline.RunActive && inline.RecordedCanary == nil {
					t.Fatalf("an open run must record the inline canary, got %+v", inline)
				}
			})
		}
	}
}

// A change to one group member preserves the other member's target.

// rollingIR is the engine's replica mid-roll: one of two Instances on the target.
func rollingIR(current, target string) *v1beta1.InferenceReplica {
	ir := irFixture(current, target)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 1
	return ir
}

func requireTarget(t *testing.T, targets []v1beta1.RolloutRunTarget, comp v1beta1.ComponentType, revision, stable string) {
	t.Helper()
	for _, target := range targets {
		if target.Component != comp {
			continue
		}
		if target.Revision != revision || target.StableRevision != stable {
			t.Fatalf("%s recorded at %+v, want revision %q with stable %q", comp, target, revision, stable)
		}
		return
	}
	t.Fatalf("no %s target among %+v", comp, targets)
}

// Only the engine's template changed: the run records the decoder at the
// revision it runs, stays open while the engine rolls, and closes Completed
// once the engine's pair agrees with its record and every Instance is updated,
// the decoder never having moved.
//
// Cells: run/NoRun/spec.revision[new]/before, run/Open/ir.converged/before
func TestOneMemberChangeOpensARunThatPinsTheOtherAtItsOwnRevision(t *testing.T) {
	isvc := isvcFixture(pdRollingGroup())
	settledDecoder := decoderIR(decoderRev, decoderRev, 2, 2)

	if out := pass(t, isvc, divergedIR(oldRev, newRev), settledDecoder); !out.Opened {
		t.Fatalf("outcome = %+v, want the engine's new target to open a run", out)
	}
	run := requirePinned(t, isvc)
	requireTarget(t, run.TargetRevisions, v1beta1.EngineComponent, "bbbbbbbb", "aaaaaaaa")
	requireTarget(t, run.TargetRevisions, v1beta1.DecoderComponent, "dddddddd", "dddddddd")

	if out := pass(t, isvc, rollingIR(oldRev, newRev), settledDecoder); out.StateChanged || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the run kept open while the engine rolls", out, v1beta1.RolloutRunActive(isvc))
	}

	out := pass(t, isvc, settledIR(newRev), settledDecoder)
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the converged engine to close the run", out, v1beta1.RolloutRunActive(isvc))
	}
	last := isvc.Status.Rollout.LastRun
	if last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	requireTarget(t, last.TargetRevisions, v1beta1.EngineComponent, "bbbbbbbb", "aaaaaaaa")
	requireTarget(t, last.TargetRevisions, v1beta1.DecoderComponent, "dddddddd", "dddddddd")
}

// The decoder's template changes while the engine is still rolling toward
// its own target. The recorded run closes Superseded and a fresh one opens in
// the same pass: the engine keeps its in-flight target and its stable, the
// decoder is recorded at its new target with the revision it runs as stable,
// and the fresh run closes only when both rest on their records.
//
// Cells: run/Open/spec.revision[new]/before, run/Open/ir.converged/before
func TestASecondMemberChangeMidRollKeepsTheFirstMembersTarget(t *testing.T) {
	isvc := isvcFixture(pdRollingGroup())
	if out := pass(t, isvc, divergedIR(oldRev, newRev), decoderIR(decoderRev, decoderRev, 2, 2)); !out.Opened {
		t.Fatalf("outcome = %+v, want the engine's new target to open a run", out)
	}
	first := requirePinned(t, isvc).RunID

	out := pass(t, isvc, rollingIR(oldRev, newRev), decoderIR(decoderRev, decoderNewRev, 2, 0))
	if !out.Opened || !out.StateChanged {
		t.Fatalf("outcome = %+v, want the decoder's new target to open a fresh run", out)
	}
	run := requirePinned(t, isvc)
	if run.RunID == first {
		t.Fatal("the decoder's new target must replace the engine's run, not continue it")
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("lastRun = %+v, want the first run closed Superseded", last)
	}
	requireTarget(t, run.TargetRevisions, v1beta1.EngineComponent, "bbbbbbbb", "aaaaaaaa")
	requireTarget(t, run.TargetRevisions, v1beta1.DecoderComponent, "eeeeeeee", "dddddddd")

	if out := pass(t, isvc, settledIR(newRev), decoderIR(decoderRev, decoderNewRev, 2, 1)); out.StateChanged || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the run kept open while the decoder rolls", out, v1beta1.RolloutRunActive(isvc))
	}
	out = pass(t, isvc, settledIR(newRev), decoderIR(decoderNewRev, decoderNewRev, 2, 2))
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want both converged members to close the run", out, v1beta1.RolloutRunActive(isvc))
	}
	last := isvc.Status.Rollout.LastRun
	if last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	requireTarget(t, last.TargetRevisions, v1beta1.EngineComponent, "bbbbbbbb", "aaaaaaaa")
	requireTarget(t, last.TargetRevisions, v1beta1.DecoderComponent, "eeeeeeee", "dddddddd")
}

// A rollback waits for the last instance updating in place.

func readyOn(index int32, running string) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{Index: index, Phase: workloadtypes.InstancePhaseReady, RunningRevision: running}
}

func patchingTo(index int32, running, recorded string) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{
		Index:           index,
		Phase:           workloadtypes.InstancePhaseUpdating,
		RunningRevision: running,
		Operation: &workloadtypes.InstanceOperation{
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           workloadtypes.UpdateStepInPlace,
			TargetRevision: recorded,
		},
	}
}

// TestRevertAtTheLastInPlaceInstanceClosesTheRunSuperseded: a rolling
// group rolls four Instances in place. With three Ready on the new
// revision and the last mid-patch, the spec returns to the old revision.
// The Component's current revision is retired while Instances still run
// the replaced one, so the run that targeted it closes Superseded
// and a fresh run recorded at the old revision carries the group back; once
// every Instance is Ready on the old revision that run closes Completed
// and nothing reopens.
func TestRevertAtTheLastInPlaceInstanceClosesTheRunSuperseded(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
	})
	// current mirrors the IR controller's rollup: it follows
	// CurrentRevisionFor over the rows the pass publishes, with the
	// retired revision carried from pass to pass as the stored record is.
	current, retired := oldRev, ""
	pass := func(t *testing.T, target string, rows []workloadtypes.InstanceStatus) {
		t.Helper()
		next := workloadstatus.CurrentRevisionFor(rows, current, target, nil, retired, nil)
		retired = workloadstatus.WithdrawnRevisionAfter(retired, current, next, target)
		current = next
		local := isvc.DeepCopy()
		local.ObjectMeta.ResourceVersion = ""
		if _, err := Reconcile(context.Background(), testInputs(t, local, irPublished(t, current, target, rows))); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		isvc.Status = local.Status
	}
	active := func() *v1beta1.RolloutRun {
		if isvc.Status.Rollout == nil {
			return nil
		}
		return isvc.Status.Rollout.ActiveRun
	}
	lastOutcome := func() v1beta1.RolloutRunOutcome {
		if isvc.Status.Rollout == nil || isvc.Status.Rollout.LastRun == nil {
			return ""
		}
		return isvc.Status.Rollout.LastRun.Outcome
	}
	runID := func(t *testing.T, step string) string {
		t.Helper()
		if active() == nil {
			t.Fatalf("%s: no run open", step)
		}
		return active().RunID
	}

	pass(t, oldRev, []workloadtypes.InstanceStatus{readyOn(0, oldRev), readyOn(1, oldRev), readyOn(2, oldRev), readyOn(3, oldRev)})
	if active() != nil {
		t.Fatalf("converged workload opened a run: %+v", active())
	}

	pass(t, newRev, []workloadtypes.InstanceStatus{patchingTo(0, oldRev, newRev), readyOn(1, oldRev), readyOn(2, oldRev), readyOn(3, oldRev)})
	rolling := runID(t, "roll to the new revision")
	if got := active().TargetRevisions[0].Revision; got != query.RevisionFromName(newRev).Hash() {
		t.Fatalf("roll recorded %q, want the new revision %q", got, query.RevisionFromName(newRev).Hash())
	}

	pass(t, newRev, []workloadtypes.InstanceStatus{readyOn(0, newRev), readyOn(1, newRev), readyOn(2, newRev), patchingTo(3, oldRev, newRev)})
	if got := runID(t, "at the last Instance"); got != rolling {
		t.Fatalf("the roll changed runs before any retarget: got %s want %s", got, rolling)
	}

	// The revert lands with the last Instance mid-patch: its attempt is
	// re-aimed at the old revision while the other three still run the
	// new one.
	pass(t, oldRev, []workloadtypes.InstanceStatus{readyOn(0, newRev), readyOn(1, newRev), readyOn(2, newRev), patchingTo(3, oldRev, oldRev)})
	if got := lastOutcome(); got != v1beta1.RolloutRunSuperseded {
		t.Fatalf("the run that targeted the new revision closed %q, want %q", got, v1beta1.RolloutRunSuperseded)
	}
	reverting := runID(t, "revert at the last Instance")
	if reverting == rolling {
		t.Fatalf("the revert kept the run that targeted the new revision open: %s", reverting)
	}
	if got := active().TargetRevisions[0].Revision; got != query.RevisionFromName(oldRev).Hash() {
		t.Fatalf("the fresh run recorded %q, want the old revision %q", got, query.RevisionFromName(oldRev).Hash())
	}

	// The group comes back one Instance at a time under the fresh run.
	pass(t, oldRev, []workloadtypes.InstanceStatus{patchingTo(0, newRev, oldRev), readyOn(1, newRev), readyOn(2, newRev), readyOn(3, oldRev)})
	pass(t, oldRev, []workloadtypes.InstanceStatus{readyOn(0, oldRev), patchingTo(1, newRev, oldRev), readyOn(2, newRev), readyOn(3, oldRev)})
	pass(t, oldRev, []workloadtypes.InstanceStatus{readyOn(0, oldRev), readyOn(1, oldRev), patchingTo(2, newRev, oldRev), readyOn(3, oldRev)})
	if got := runID(t, "rolling back"); got != reverting {
		t.Fatalf("the rollback changed runs mid-way: got %s want %s", got, reverting)
	}

	for i := 0; i < 3; i++ {
		pass(t, oldRev, []workloadtypes.InstanceStatus{readyOn(0, oldRev), readyOn(1, oldRev), readyOn(2, oldRev), readyOn(3, oldRev)})
		if active() != nil {
			t.Fatalf("pass %d: a converged rollback keeps a run open: %+v", i, active())
		}
		if got := lastOutcome(); got != v1beta1.RolloutRunCompleted {
			t.Fatalf("pass %d: the fresh run closed %q, want %q", i, got, v1beta1.RolloutRunCompleted)
		}
	}
}

// TestRevertAtTheLastInstanceWaitsForTheProjectionBeforeJudgingTheRun: the
// service reverts to the old revision in the moment the last Instance
// promotes onto the new one. The run pass sees the revert as a service
// generation its members have not yet been projected from, and the
// members report the roll complete. A run judged against them would
// close Completed and a fresh run would open for the revert; instead the
// pass waits, and once the projection reaches the members and their
// target returns to the old revision the run closes Superseded.
func TestRevertAtTheLastInstanceWaitsForTheProjectionBeforeJudgingTheRun(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
	})
	isvc.Generation = 1
	current, retired := oldRev, ""
	pass := func(t *testing.T, target string, projectedFrom int64, rows []workloadtypes.InstanceStatus) {
		t.Helper()
		next := workloadstatus.CurrentRevisionFor(rows, current, target, nil, retired, nil)
		retired = workloadstatus.WithdrawnRevisionAfter(retired, current, next, target)
		current = next
		local := isvc.DeepCopy()
		local.ObjectMeta.ResourceVersion = ""
		ir := irPublished(t, current, target, rows)
		ir.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: strconv.FormatInt(projectedFrom, 10)}
		if _, err := Reconcile(context.Background(), testInputs(t, local, ir)); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		isvc.Status = local.Status
	}
	active := func() *v1beta1.RolloutRun {
		if isvc.Status.Rollout == nil {
			return nil
		}
		return isvc.Status.Rollout.ActiveRun
	}
	lastOutcome := func() v1beta1.RolloutRunOutcome {
		if isvc.Status.Rollout == nil || isvc.Status.Rollout.LastRun == nil {
			return ""
		}
		return isvc.Status.Rollout.LastRun.Outcome
	}

	pass(t, oldRev, 1, []workloadtypes.InstanceStatus{readyOn(0, oldRev), readyOn(1, oldRev), readyOn(2, oldRev), readyOn(3, oldRev)})
	if active() != nil {
		t.Fatalf("converged workload opened a run: %+v", active())
	}

	// The push: generation 2, projected onto the member.
	isvc.Generation = 2
	pass(t, newRev, 2, []workloadtypes.InstanceStatus{patchingTo(0, oldRev, newRev), readyOn(1, oldRev), readyOn(2, oldRev), readyOn(3, oldRev)})
	if active() == nil {
		t.Fatalf("the push opened no run")
	}
	rolling := active().RunID

	// The revert lands as generation 3 while the member, still projected
	// from generation 2, reports every Instance Ready on the new revision.
	isvc.Generation = 3
	pass(t, newRev, 2, []workloadtypes.InstanceStatus{readyOn(0, newRev), readyOn(1, newRev), readyOn(2, newRev), readyOn(3, newRev)})
	if active() == nil || active().RunID != rolling {
		t.Fatalf("the run was judged against a member not yet projected from the service's spec: active=%+v last=%q", active(), lastOutcome())
	}

	// The projection reaches the member: its target returns to the old
	// revision while its Instances still run the new one.
	pass(t, oldRev, 3, []workloadtypes.InstanceStatus{readyOn(0, newRev), readyOn(1, newRev), readyOn(2, newRev), readyOn(3, newRev)})
	if got := lastOutcome(); got != v1beta1.RolloutRunSuperseded {
		t.Fatalf("the run that targeted the new revision closed %q, want %q", got, v1beta1.RolloutRunSuperseded)
	}
	if active() == nil || active().RunID == rolling {
		t.Fatalf("the revert opened no fresh run: %+v", active())
	}
	if got := active().TargetRevisions[0].Revision; got != query.RevisionFromName(oldRev).Hash() {
		t.Fatalf("the fresh run recorded %q, want the old revision %q", got, query.RevisionFromName(oldRev).Hash())
	}
}

// A rollback keeps the run open while extra instances finish updating.

// irPublished builds the IR snapshot the run reconciler reads by running
// the same publication the InferenceReplica controller runs, so the
// counters under test are the published ones rather than hand-written
// numbers.
func irPublished(t *testing.T, current, target string, rows []workloadtypes.InstanceStatus) *v1beta1.InferenceReplica {
	t.Helper()
	observation, err := workload.NewOwnedPublicationObservation(
		append([]workloadtypes.InstanceStatus(nil), rows...),
		workload.NewCachedSelectorPodObservation(nil, nil),
		nil,
		workloadstatus.AvailabilityWindow{},
	)
	if err != nil {
		t.Fatalf("NewOwnedPublicationObservation: %v", err)
	}
	desired := map[int32]int32{}
	for _, row := range rows {
		desired[row.Index] = 1
	}
	_, counters, err := observation.TakeInlineV1Publication(fixture.PlanWithDesiredPods(desired), target)
	if err != nil {
		t.Fatalf("TakeInlineV1Publication: %v", err)
	}
	ir := irFixture(current, target)
	ir.Status.Replicas = counters.Replicas
	ir.Status.UpdatedReplicas = counters.UpdatedReplicas
	return ir
}

func rowOn(index int32, running string) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{Index: index, RunningRevision: running}
}

func rowRollingTo(index int32, running, recorded string) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{
		Index:           index,
		RunningRevision: running,
		Operation:       &workloadtypes.InstanceOperation{Type: workloadtypes.InstanceOperationUpdate, TargetRevision: recorded},
	}
}

// A revert issued while one Instance is mid-surge must not read as
// converged. The surging row still runs the revision the revert restores,
// but it owes a roll: its runtime-ready replacement promotes onto the
// recorded revision first and only then rolls back. Closing the run on that
// false convergence hands the promote-then-roll-back sequence to a second
// run, which is the churn this test guards against.
func TestRevertMidSurgeKeepsOneRunOpen(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	})

	pass := func(t *testing.T, ir *v1beta1.InferenceReplica) {
		t.Helper()
		local := isvc.DeepCopy()
		local.ObjectMeta.ResourceVersion = ""
		if _, err := Reconcile(context.Background(), testInputs(t, local, ir)); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		isvc.Status = local.Status
	}
	active := func() *v1beta1.RolloutRun {
		if isvc.Status.Rollout == nil {
			return nil
		}
		return isvc.Status.Rollout.ActiveRun
	}
	runID := func(t *testing.T, step string) string {
		t.Helper()
		if active() == nil {
			t.Fatalf("%s: no run open", step)
		}
		return active().RunID
	}

	// Converged on the old revision.
	pass(t, irPublished(t, oldRev, oldRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, oldRev), rowOn(2, oldRev),
	}))
	if active() != nil {
		t.Fatalf("converged workload opened a run: %+v", active())
	}

	// Roll toward the new revision; index 1 surges first.
	pass(t, irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowRollingTo(1, oldRev, newRev), rowOn(2, oldRev),
	}))
	rolling := runID(t, "roll to the new revision")

	// Revert while index 1 is still surging. Every row runs the restored
	// revision, so only the recorded target distinguishes this from convergence.
	pass(t, irPublished(t, oldRev, oldRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowRollingTo(1, oldRev, newRev), rowOn(2, oldRev),
	}))
	reverting := runID(t, "revert mid-surge")

	// The surge promotes its replacement onto the recorded revision, then
	// rolls that replacement back. Both steps belong to the run the
	// revert is already running.
	pass(t, irPublished(t, oldRev, oldRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, newRev), rowOn(2, oldRev),
	}))
	if got := runID(t, "surge promoted"); got != reverting {
		t.Fatalf("promote opened a second run: got %s want %s (replaced %s)", got, reverting, rolling)
	}
	pass(t, irPublished(t, oldRev, oldRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowRollingTo(1, newRev, oldRev), rowOn(2, oldRev),
	}))
	if got := runID(t, "rolling back"); got != reverting {
		t.Fatalf("rollback opened a second run: got %s want %s", got, reverting)
	}

	// Genuine convergence closes the run, and it stays closed.
	for i := 0; i < 5; i++ {
		pass(t, irPublished(t, oldRev, oldRev, []workloadtypes.InstanceStatus{
			rowOn(0, oldRev), rowOn(1, oldRev), rowOn(2, oldRev),
		}))
		if active() != nil {
			t.Fatalf("pass %d reopened a run on a converged workload: %+v", i, active())
		}
	}
}

// The controller recovers a missing run from the state of its members.

// rejectedISVC is a canary unit whose steps rejected the new revision, with
// the primary reporting the given phase and no run recorded: the state a
// status loss leaves behind during or after the revert.
func rejectedISVC(t *testing.T, phase v1beta1.RolloutPhase) *v1beta1.InferenceService {
	t.Helper()
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: phase,
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash:     hashOf(t, newRev),
				RolledBackRevisionHash: hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
			},
		},
	}
	return isvc
}

// passOver runs one run-layer pass against the IR snapshot and carries the
// resulting status forward on isvc, the way the controller's flush does.
func passOver(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) Outcome {
	t.Helper()
	local := isvc.DeepCopy()
	local.ObjectMeta.ResourceVersion = ""
	out, err := Reconcile(context.Background(), testInputs(t, local, ir))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	isvc.Status = local.Status
	return out
}

// A run lost while a canary unit is rolling back is adopted in place. The
// revert is an update the plan gate admits only under a recorded run, and the
// rejected target opens no run of its own, so without adoption the rejected
// pods would never drain. The adopted run records the rejected revision, which
// is what lets it close RolledBack once the revert completes; the settled
// hold then opens nothing.
func TestRunLostWhileRollingBackIsAdopted(t *testing.T) {
	isvc := rejectedISVC(t, v1beta1.RolloutPhaseRollingBack)

	// The loss finds one Instance still on the rejected revision; the IR
	// names that revision as its spec target for the whole revert.
	draining := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, newRev),
	})
	out := passOver(t, isvc, draining)
	if !out.Opened || !out.Adopted {
		t.Fatalf("revert in flight with no run: got %+v, want an adopted open", out)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil {
		t.Fatal("no run recorded after the adopted open")
	}
	if engine := pinnedTargetFor(t, active, v1beta1.EngineComponent); engine.Revision != hashOf(t, newRev) || engine.StableRevision != hashOf(t, oldRev) {
		t.Fatalf("adopted record = %+v, want the rejected revision %s over stable %s", engine, hashOf(t, newRev), hashOf(t, oldRev))
	}
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.RolledBackRevisionHash != hashOf(t, newRev) || cs.CurrentStep != 0 {
		t.Fatalf("adoption touched the canary state: %+v", cs)
	}

	// The straggler rolls back under the adopted run, which stays recorded.
	reverting := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowRollingTo(1, newRev, oldRev),
	})
	if out := passOver(t, isvc, reverting); out.StateChanged || isvc.Status.Rollout.ActiveRun == nil || isvc.Status.Rollout.ActiveRun.RunID != active.RunID {
		t.Fatalf("the adopted run did not stay recorded through the revert: outcome %+v, rollout %+v", out, isvc.Status.Rollout)
	}

	// The rejected pods are gone: the executor reports RolledBack and the
	// run closes on it.
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseRolledBack
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	settled := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, oldRev),
	})
	passOver(t, isvc, settled)
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatalf("run stayed open past the completed revert: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunRolledBack {
		t.Fatalf("lastRun = %+v, want RolledBack", last)
	}

	// The settled hold is terminal: nothing reopens toward the rejected
	// revision the IR still names as its target.
	for i := 0; i < 3; i++ {
		if out := passOver(t, isvc, settled); out.Opened || isvc.Status.Rollout.ActiveRun != nil {
			t.Fatalf("pass %d opened a run for a settled rollback: %+v", i, out)
		}
	}
}

// twoCanaryUnitISVC is a service of two canary groups, the router's first in
// plan order and the engine's second, with no run on record: the state a
// status loss leaves behind.
func twoCanaryUnitISVC(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	isvc := concurrentCanaryISVC(t)
	isvc.Status = v1beta1.InferenceServiceStatus{}
	return isvc
}

// Recovery keeps the engine's saved step and rollback version when only the
// second group is rolling. It reports that the existing rollout resumed.
func TestRunLostWhileOnlyTheSecondUnitIsMidFlightIsAdopted(t *testing.T) {
	engineNew := namedIR("llm-a-engine", oldRev, newRev)
	engineNew.Status.Replicas, engineNew.Status.UpdatedReplicas = 2, 0
	engineConverged := namedIR("llm-a-engine", newRev, newRev)
	engineConverged.Status.Replicas, engineConverged.Status.UpdatedReplicas = 2, 2
	for name, engine := range map[string]*v1beta1.InferenceReplica{"targets diverged": engineNew, "pods converged ahead of the steps": engineConverged} {
		t.Run(name, func(t *testing.T) {
			isvc := twoCanaryUnitISVC(t)
			setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
			router := namedIR("llm-a-router", routerStableRev, routerStableRev)
			router.Status.Replicas, router.Status.UpdatedReplicas = 2, 2

			out, events := passWith(t, isvc, nil, router, engine)
			if !out.Opened || !out.Adopted {
				t.Fatalf("second unit mid-flight with no run: got %+v, want an adopted open", out)
			}
			if !hasEvent(events, EventPlanRepinned) || hasEvent(events, EventRunOpened) {
				t.Fatalf("events = %v, want the takeover reported and no fresh open", events)
			}
			active := isvc.Status.Rollout.ActiveRun
			if active == nil {
				t.Fatal("no run recorded after the adopted open")
			}
			if engine := pinnedTargetFor(t, active, v1beta1.EngineComponent); engine.Revision != hashOf(t, newRev) || engine.StableRevision != hashOf(t, oldRev) {
				t.Fatalf("adopted engine record = %+v, want target %s over stable %s", engine, hashOf(t, newRev), hashOf(t, oldRev))
			}
			if router := pinnedTargetFor(t, active, v1beta1.RouterComponent); router.Revision != hashOf(t, routerStableRev) || router.StableRevision != hashOf(t, routerStableRev) {
				t.Fatalf("adopted router record = %+v, want the idle unit held at its own revision", router)
			}
			if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.CurrentStep != 0 || cs.CanaryRevisionHash != hashOf(t, newRev) {
				t.Fatalf("adoption touched the engine's record: %+v", cs)
			}
		})
	}
}

// A record that names only a stable identity is a leftover, not a roll in
// flight: the divergence opens a fresh run around it, and the unit is
// recorded from its replica, never from the stale identity.
func TestABareStableOnlyRecordDoesNotAdopt(t *testing.T) {
	isvc := isvcFixture(inlineCanary())
	setEngineUnit(isvc, "", &v1beta1.CanaryStatus{StableRevisionHash: "99999999"})

	out, events := passWith(t, isvc, nil, divergedIR(oldRev, newRev))
	if !out.Opened || out.Adopted {
		t.Fatalf("bare record with diverged targets: got %+v, want a fresh open", out)
	}
	if !hasEvent(events, EventRunOpened) || hasEvent(events, EventPlanRepinned) {
		t.Fatalf("events = %v, want a fresh open and no takeover", events)
	}
	if engine := pinnedTargetFor(t, isvc.Status.Rollout.ActiveRun, v1beta1.EngineComponent); engine.Revision != hashOf(t, newRev) || engine.StableRevision != hashOf(t, oldRev) {
		t.Fatalf("fresh record = %+v, want target %s over the replica's %s", engine, hashOf(t, newRev), hashOf(t, oldRev))
	}
}

func TestRecoveryRecognizesTheRecordedGroupTarget(t *testing.T) {
	isvc := isvcFixture(inlineCanary())
	group := &isvc.Spec.Rollout.Groups[0]
	targetID := rollout.CanaryTargetID(group.Components, func(v1beta1.ComponentType) string { return hashOf(t, newRev) })
	setEngineUnit(isvc, v1beta1.RolloutPhasePaused, &v1beta1.CanaryStatus{
		TargetID:              targetID,
		StableRevisionHash:    hashOf(t, oldRev),
		ObservedTrafficWeight: 10,
	})
	out := pass(t, isvc, irCounted(v1beta1.EngineComponent, newRev, newRev, 2, 2))
	if !out.Adopted {
		t.Fatal("both engines have updated, but the recorded group still serves version 2 at ten percent")
	}
}

// A settled rollback with no run and no closed-run record on file is the
// terminal hold, not a revert to adopt: every Instance rests on stable, so
// there is no update left for a run to admit.
func TestSettledRollbackWithoutRunOpensNothing(t *testing.T) {
	isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
	settled := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{
		rowOn(0, oldRev), rowOn(1, oldRev),
	})
	for i := 0; i < 3; i++ {
		if out := passOver(t, isvc, settled); out.Opened || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("pass %d opened a run for a settled rollback: %+v", i, out)
		}
	}
	if cond := planReady(isvc); cond == nil || cond.Reason != v1beta1.RolloutPlanReasonNoRun {
		t.Fatalf("plan condition = %+v, want NoRun", cond)
	}
}

func TestRecoveredEngineKeepsOtherRouterVersionsSeparate(t *testing.T) {
	router, engine := v1beta1.RouterComponent, v1beta1.EngineComponent
	for _, revision := range []string{"", hashOf(t, routerNewRev)} {
		t.Run("router-target-"+revision, func(t *testing.T) {
			isvc := twoCanaryUnits(canaryBody(10, 100), canaryBody(10, 100))
			setEngineUnit(isvc, v1beta1.RolloutPhasePaused, midLadderRecord(t))
			setUnitRecord(isvc, router, v1beta1.RolloutPhasePaused, &v1beta1.CanaryStatus{
				CanaryRevisionHash: revision,
				StableRevisionHash: hashOf(t, routerOldRev),
			})
			settled := irCounted(router, routerStableRev, routerStableRev, 2, 2)
			if out := pass(t, isvc, settled, irCounted(engine, oldRev, newRev, 2, 1)); !out.Opened {
				t.Fatal("the engine has a rollout to finish")
			}
			target := pinnedTargetFor(t, isvc.Status.Rollout.ActiveRun, router)
			if target.StableRevision != hashOf(t, routerStableRev) {
				t.Fatalf("two routers serve %s, but the run records %s for rollback", routerStableRev, target.StableRevision)
			}
		})
	}
}

func TestRouterPushStartsAtTheFirstStepWhenTheEngineResumes(t *testing.T) {
	router, engine := v1beta1.RouterComponent, v1beta1.EngineComponent
	isvc := twoCanaryUnits(canaryBody(10, 60, 100), canaryBody(10, 100))
	group := &isvc.Spec.Rollout.Groups[0]
	group.Canary.Steps[0].Capacity = intstr.FromString("10%")
	group.Canary.Steps[1].Capacity = intstr.FromString("60%")
	setUnitRecord(isvc, router, v1beta1.RolloutPhasePaused, &v1beta1.CanaryStatus{
		CanaryRevisionHash: hashOf(t, routerNewRev),
		StableRevisionHash: hashOf(t, routerOldRev),
		CurrentStep:        1,
	})
	setEngineUnit(isvc, v1beta1.RolloutPhasePaused, midLadderRecord(t))
	out := pass(t, isvc, irCounted(router, routerOldRev, routerStableRev, 10, 0), irCounted(engine, oldRev, newRev, 2, 1))
	if !out.Opened {
		t.Fatal("the two changes need a run")
	}
	for _, g := range rollout.CanaryGroups(isvc, out.Policies) {
		if err := canary.BindRun(t.Context(), nil, isvc, g, canary.RunOpen{Adopted: out.AdoptedGroup(g), Closed: out.Closed}); err != nil {
			t.Fatal(err)
		}
	}
	p := canary.StepPartition(isvc, out.Policies, router, 10)
	if p == nil {
		t.Fatal("the router has no partition")
	}
	if *p != 9 {
		t.Fatalf("the new router version can start on %d of ten instances, want one", 10-*p)
	}
}

func TestRecoveredRollbackBelongsToTheRejectedEngineVersion(t *testing.T) {
	isvc := twoCanaryUnits(canaryBody(10, 100), canaryBody(10, 100))
	record := midLadderRecord(t)
	record.RolledBackRevisionHash = hashOf(t, newRev)
	setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, record)
	out := pass(t, isvc, irCounted(v1beta1.RouterComponent, routerStableRev, routerStableRev, 2, 2),
		irCounted(v1beta1.EngineComponent, oldRev, thirdRev, 2, 0))
	if !out.Opened || out.Adopted {
		t.Fatalf("version 3 needs a new run after the engine rejected version 2: %+v", out)
	}
}

func TestLostRollbackChecksTheDecoderVersion(t *testing.T) {
	const nextDecoder = "example-decoder-ffffffff"
	for _, tc := range []struct {
		name        string
		version     string
		resumes     bool
		previousRun bool
	}{
		{"same decoder", decoderNewRev, true, false},
		{"new decoder", nextDecoder, false, false},
		{"new decoder with an earlier rollback", nextDecoder, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := irCounted(v1beta1.EngineComponent, oldRev, oldRev, 2, 2)
			isvc := lostDecoderRollback(t, engine)
			if tc.previousRun {
				isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{
					Outcome: v1beta1.RolloutRunRolledBack,
					TargetRevisions: []v1beta1.RolloutRunTarget{
						{Component: v1beta1.EngineComponent, Revision: hashOf(t, oldRev)},
						{Component: v1beta1.DecoderComponent, Revision: hashOf(t, nextDecoder)},
					},
				}
			}
			out := pass(t, isvc, engine, decoderIR(decoderRev, tc.version, 2, 0))
			if !out.Opened || out.Adopted != tc.resumes {
				t.Fatalf("decoder %s needs an open run with recovery %t, got %+v", tc.version, tc.resumes, out)
			}
			requireTarget(t, requirePinned(t, isvc).TargetRevisions, v1beta1.DecoderComponent, hashOf(t, tc.version), hashOf(t, decoderRev))
		})
	}
}

func lostDecoderRollback(t *testing.T, engine *v1beta1.InferenceReplica) *v1beta1.InferenceService {
	t.Helper()
	group := pdCanaryGroup()
	isvc := isvcFixture(group)
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	if out := pass(t, isvc, engine, decoderIR(decoderRev, decoderNewRev, 2, 1)); !out.Opened {
		t.Fatal("the first decoder update needs a run")
	}
	if err := canary.BindRun(t.Context(), nil, isvc, &group, canary.RunOpen{}); err != nil {
		t.Fatal(err)
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs == nil || cs.TargetID == "" {
		t.Fatal("the group needs a recorded target before rollback")
	}
	cs.RolledBackRevisionHash = cs.CanaryRevisionHash
	setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, cs)
	isvc.Status.Rollout.ActiveRun = nil
	return isvc
}

func TestMissingReplicaKeepsASettledDecoderRollbackClosed(t *testing.T) {
	const encoderVersion = "example-encoder-11111111"
	group := pdCanaryGroup()
	group.Components = append(group.Components, v1beta1.EncoderComponent)
	isvc := isvcFixture(group)
	mode := constants.OMENative
	isvc.Spec.DeploymentMode = &mode
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.Encoder = &v1beta1.EncoderSpec{}
	versions := map[v1beta1.ComponentType]string{
		v1beta1.EngineComponent:  hashOf(t, oldRev),
		v1beta1.DecoderComponent: hashOf(t, decoderNewRev),
		v1beta1.EncoderComponent: hashOf(t, encoderVersion),
	}
	setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, &v1beta1.CanaryStatus{
		CanaryRevisionHash:     hashOf(t, oldRev),
		StableRevisionHash:     hashOf(t, oldRev),
		RolledBackRevisionHash: hashOf(t, oldRev),
		TargetID:               rollout.CanaryTargetID(group.Components, func(c v1beta1.ComponentType) string { return versions[c] }),
	})
	engine := settledIR(oldRev)
	decoder := decoderIR(decoderRev, decoderNewRev, 2, 0)
	encoder := irCounted(v1beta1.EncoderComponent, encoderVersion, encoderVersion, 2, 2)
	nextEngine := divergedIR(oldRev, newRev)
	nextDecoder := decoderIR(decoderRev, "example-decoder-ffffffff", 2, 0)
	for _, tc := range []struct {
		name     string
		replicas []runtime.Object
		opens    bool
	}{
		{"encoder missing", []runtime.Object{engine, decoder}, false},
		{"engine missing", []runtime.Object{encoder, decoder}, false},
		{"all versions known", []runtime.Object{engine, decoder, encoder}, false},
		{"new engine while encoder is missing", []runtime.Object{nextEngine, decoder}, true},
		{"new decoder with all versions known", []runtime.Object{engine, nextDecoder, encoder}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := pass(t, isvc.DeepCopy(), tc.replicas...)
			if out.Opened != tc.opens || out.Adopted {
				t.Fatalf("opened %t, resumed %t, want fresh run %t", out.Opened, out.Adopted, tc.opens)
			}
		})
	}
}

// A group at its partition records each component's serving revision.

const (
	oldRecord = "llm-a-engine-rev-aaaaaaaa"
	newRecord = "llm-a-engine-rev-bbbbbbbb"
)

// The partition keeps the lowest instance indexes on the old version.
func partitionedIR(held, total int32, previous, target string) *v1beta1.InferenceReplica {
	ir := irFixture("", target)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = total, total-held
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{RollingUpdate: &v1beta1.RollingUpdate{Partition: &held}}}
	for i := int32(0); i < total; i++ {
		rev := target
		if i < held {
			rev = previous
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev, TargetRevision: target,
		})
	}
	return ir
}

func engineRecord(isvc *v1beta1.InferenceService) v1beta1.ComponentStatusSpec {
	return isvc.Status.Components[v1beta1.EngineComponent]
}

// Cells: run/Open/coord.staged/before, run/Open/coord.staged/after@T-open-staged, revision/Pinned/Stable/run.close[completed]/before, revision/Pinned/Stable/run.close[completed]/after@T-pinned-close-completed, revision/Pinned/NoStable/run.close[completed]/before, revision/Pinned/NoStable/run.close[completed]/after@T-nostable-close
func TestACloseOnAPartitionRestRecordsTheRevisionMostInstancesRun(t *testing.T) {
	cases := []struct {
		name         string
		held, total  int32
		recordBefore string
		openCurrent  string
		wantLatest   string
		wantPrevious string
	}{
		{name: "two Instances split evenly choose the target", held: 1, total: 2, recordBefore: oldRecord, openCurrent: oldRev, wantLatest: newRecord, wantPrevious: oldRecord},
		{name: "eight Instances with two held record the target", held: 2, total: 8, openCurrent: "", wantLatest: newRecord},
		{name: "eight Instances with six held record the old revision", held: 6, total: 8, openCurrent: "", wantLatest: oldRecord},
		{name: "eight Instances with six held keep the existing record", held: 6, total: 8, recordBefore: oldRecord, openCurrent: oldRev, wantLatest: oldRecord},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := isvcFixture(inlineBlueGreen())
			if tc.recordBefore != "" {
				isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
					v1beta1.EngineComponent: {LatestRolledoutRevision: tc.recordBefore, LatestReadyRevision: tc.recordBefore},
				}
			}
			diverged := divergedIR(tc.openCurrent, newRev)
			diverged.Status.Replicas = tc.total
			if out := pass(t, isvc, diverged); !out.Opened {
				t.Fatalf("open = %+v", out)
			}

			resting := partitionedIR(tc.held, tc.total, oldRev, newRev)
			setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
			out := pass(t, isvc, resting)
			if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("outcome = %+v active=%v, want the partition rest to close the run", out, v1beta1.RolloutRunActive(isvc))
			}
			if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
				t.Fatalf("lastRun = %+v, want Completed", last)
			}
			if got := engineRecord(isvc); got.LatestRolledoutRevision != tc.wantLatest || got.PreviousRolledoutRevision != tc.wantPrevious {
				t.Fatalf("record after the close = latest %q previous %q, want latest %q previous %q",
					got.LatestRolledoutRevision, got.PreviousRolledoutRevision, tc.wantLatest, tc.wantPrevious)
			}

			recorded := engineRecord(isvc)
			if recorded.LatestReadyRevision != tc.recordBefore {
				t.Fatalf("ready revision = %q, want %q", recorded.LatestReadyRevision, tc.recordBefore)
			}
			requireClosedRunStands(t, isvc, resting)
			if got := engineRecord(isvc); !reflect.DeepEqual(got, recorded) {
				t.Fatalf("the record moved after the close: %+v -> %+v", recorded, got)
			}
		})
	}
}

func TestFinalTrafficNamesTheComponentService(t *testing.T) {
	engine := "service-engine-rev-new"
	previous := v1beta1.ComponentTrafficTarget{RevisionName: "service-engine-rev-old"}
	for _, tc := range []struct {
		name   string
		shares []v1beta1.ComponentTrafficTarget
		ready  bool
	}{
		{"all on the engine", []v1beta1.ComponentTrafficTarget{{RevisionName: engine, Percent: 100}, previous}, true},
		{"the decoder has the same revision", []v1beta1.ComponentTrafficTarget{{RevisionName: "service-decoder-rev-new", Percent: 100}}, false},
		{"two versions serve", []v1beta1.ComponentTrafficTarget{{RevisionName: engine, Percent: 60}, {RevisionName: previous.RevisionName, Percent: 40}}, false},
		{"a partial table", []v1beta1.ComponentTrafficTarget{{RevisionName: engine, Percent: 60}}, false},
		{"no shares published", nil, false},
	} {
		if got := allTrafficOnService(tc.shares, engine); got != tc.ready {
			t.Errorf("%s: shares %v ready = %t, want %t", tc.name, tc.shares, got, tc.ready)
		}
	}
}

func createRevisionServices(t *testing.T, in Inputs, component v1beta1.ComponentType, revision string, ports []corev1.ContainerPort) coordination.PerRevisionService {
	t.Helper()
	for _, add := range []func(*runtime.Scheme) error{appsv1.AddToScheme, discoveryv1.AddToScheme} {
		if err := add(in.Client.Scheme()); err != nil {
			t.Fatal(err)
		}
	}
	services, err := coordination.EnsurePerRevisionServices(t.Context(), in.Client, in.ISVC, component,
		hashOf(t, revision), coordination.RevisionRoutingSelector{}, ports, nil)
	if err != nil {
		t.Fatal(err)
	}
	return services
}

func TestFirstDecoderShareWaitsForItsEndpoint(t *testing.T) {
	engine := v1beta1.EngineComponent
	isvc := isvcFixture(pdRollingGroup())
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	prefill := irFixture(newRev, newRev)
	prefill.Status.Replicas, prefill.Status.UpdatedReplicas, prefill.Status.ServingReplicas = 1, 1, 1
	if !pass(t, isvc, prefill, decoderIR(decoderRev, decoderNewRev, 1, 0)).Opened {
		t.Fatal("the decoder rollout did not start")
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{engine: {Traffic: []v1beta1.ComponentTrafficTarget{{
		RevisionName: coordination.PerRevisionServiceName(isvc.Name, engine, hashOf(t, newRev)), Percent: 100,
	}}}}
	completeAfterDecoderEndpoint(t, isvc, engine, prefill, decoderIR(decoderNewRev, decoderNewRev, 1, 1))
}

func finishedRouterWithDecoder(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	router, decoder := v1beta1.RouterComponent, v1beta1.DecoderComponent
	canaryGroup := v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{router}, Canary: canaryBody(10, 100)}
	isvc := finishedCanaryRun(t, canaryGroup, router, routerNewRev,
		v1beta1.RolloutRunTarget{Component: router, Revision: hashOf(t, routerNewRev), StableRevision: hashOf(t, routerOldRev)},
		v1beta1.RolloutRunTarget{Component: decoder, Revision: hashOf(t, decoderNewRev), StableRevision: hashOf(t, decoderRev)})
	group := v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{decoder}, BlueGreen: &v1beta1.GroupBlueGreen{}}
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.DeploymentMode = ptr.To(constants.OMENative)
	isvc.Spec.Rollout.GroupOrdering = ptr.To(v1beta1.RolloutGroupOrderingConcurrent)
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, group)
	if err := validation.ValidateCanary(&isvc.Spec); err != nil {
		t.Fatal(err)
	}
	run := requirePinned(t, isvc)
	run.Plan.Groups = append(run.Plan.Groups, v1beta1.RolloutRunGroup{Group: group})
	isvc.Status.Components[decoder] = v1beta1.ComponentStatusSpec{Traffic: []v1beta1.ComponentTrafficTarget{{
		RevisionName: coordination.PerRevisionServiceName(isvc.Name, decoder, hashOf(t, decoderRev)), Percent: 100,
	}}}
	return isvc
}

func TestFinishedCanaryWaitsForTheDecodersEndpoint(t *testing.T) {
	isvc := finishedRouterWithDecoder(t)
	run := requirePinned(t, isvc)
	router := v1beta1.RouterComponent
	nextRouter := isvc.Name + "-router-33333333"
	nextDecoder := isvc.Name + "-decoder-ffffffff"
	for _, tc := range []struct {
		name, routerTarget, decoderTarget string
		updatedDecoders                   int32
	}{
		{"new router", nextRouter, decoderNewRev, 1},
		{"new decoder", routerNewRev, nextDecoder, 0},
		{"new router and decoder", nextRouter, nextDecoder, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readyDecoder := decoderIR(decoderNewRev, tc.decoderTarget, 1, tc.updatedDecoders)
			readyDecoder.Spec.Replicas = ptr.To[int32](1)
			readyDecoder.Status.ReadyReplicas, readyDecoder.Status.ServingReplicas = 1, 1
			out := completeAfterDecoderEndpoint(t, isvc.DeepCopy(), router, routerIR(routerNewRev, tc.routerTarget), readyDecoder)
			if out.FinishedCanary == nil || out.FinishedCanary.RunID != run.RunID || out.RequeueAfter != shortRequeue || len(out.FinalTraffic) != 1 {
				t.Fatalf("want the finished router canary, the decoder's shares and a retry for the next push, got %+v", out)
			}
		})
	}
}

func TestFinishedCanaryKeepsTheDecodersNextTraffic(t *testing.T) {
	isvc := finishedRouterWithDecoder(t)
	router, decoder := v1beta1.RouterComponent, v1beta1.DecoderComponent
	next := isvc.Name + "-decoder-ffffffff"
	replica := decoderIR(decoderNewRev, next, 2, 1)
	replica.Spec.Replicas = ptr.To[int32](2)
	replica.Status.ReadyReplicas, replica.Status.ServingReplicas = 2, 2
	currentPod := servingProtocolPod(isvc, decoder, "0", decoderNewRev, "")
	nextPod := servingProtocolPod(isvc, decoder, "1", next, "")
	currentPod.Status.Phase, currentPod.UID, currentPod.Status.PodIP = corev1.PodRunning, "current-pod", "192.0.2.1"
	nextPod.Status.Phase, nextPod.UID, nextPod.Status.PodIP = corev1.PodRunning, "next-pod", "192.0.2.2"
	in := testInputs(t, isvc, routerIR(routerNewRev, routerNewRev), replica, currentPod, nextPod)
	in.ComponentDeploymentModes = map[v1beta1.ComponentType]constants.DeploymentModeType{router: constants.OMENative, decoder: constants.OMENative}
	ports := []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}}
	in.ComponentRunnerPorts = map[v1beta1.ComponentType][]corev1.ContainerPort{decoder: ports}
	currentService := createRevisionServices(t, in, decoder, decoderNewRev, ports).RoutingName
	nextService := createRevisionServices(t, in, decoder, next, ports).RoutingName
	listDecoderPod(t, in, currentService, currentPod, currentPod.Status.PodIP)
	listDecoderPod(t, in, nextService, nextPod, nextPod.Status.PodIP)
	checkNewDecoderShares(t, in, currentService, nextService)
}

func checkNewDecoderShares(t *testing.T, in Inputs, currentService, nextService string) {
	t.Helper()
	decoder := v1beta1.DecoderComponent
	for _, saved := range []bool{false, true} {
		service := in.ISVC.DeepCopy()
		runID := requirePinned(t, service).RunID
		split := []v1beta1.ComponentTrafficTarget{{RevisionName: currentService, Percent: 60}, {RevisionName: nextService, Percent: 40}}
		if saved {
			service.Status.Components[decoder] = v1beta1.ComponentStatusSpec{Traffic: split}
		}
		pass := in
		pass.ISVC = service
		out, err := Reconcile(t.Context(), pass)
		if err != nil || !out.StateChanged || out.FinishedCanary == nil || len(out.FinalTraffic) != 1 {
			t.Fatalf("two listed decoders, saved split %t: outcome %+v, error %v", saved, out, err)
		}
		traffic := out.FinalTraffic[0]
		if traffic.Component != decoder || traffic.AlreadyPublished != saved || len(traffic.Targets) != 2 {
			t.Fatalf("saved split %t: decoder traffic %+v", saved, traffic)
		}
		if saved && !reflect.DeepEqual(traffic.Targets, split) {
			t.Fatalf("decoder traffic %+v, want the published split %+v", traffic.Targets, split)
		}
		if !saved && (traffic.ReadTargets == nil || !reflect.DeepEqual(*traffic.ReadTargets, in.ISVC.Status.Components[decoder].Traffic)) {
			t.Fatal("the new decoder shares must name the table they can replace")
		}
		matches, err := CompletionTrafficMatchesPods(t.Context(), in.Client, in.Reader, in.ISVC, service.Status.Rollout.LastRun, out.FinalTraffic)
		if err != nil || !matches {
			t.Fatalf("an unrelated service write must let the same two listed decoders finish, got %t, error %v", matches, err)
		}
		if !saved {
			weights := map[string]int32{}
			for _, target := range traffic.Targets {
				weights[target.RevisionName] = target.Percent
			}
			if weights[currentService] != 50 || weights[nextService] != 50 {
				t.Fatalf("one listed decoder per version, want 50 percent each, got %+v", traffic.Targets)
			}
		}
		if got := requireClosed(t, service, v1beta1.RolloutRunCompleted).RunID; got != runID {
			t.Fatalf("completed run %s, want %s", got, runID)
		}
	}
}

func listDecoderPod(t *testing.T, in Inputs, service string, pod *corev1.Pod, address string) {
	t.Helper()
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: pod.Name + "-endpoints", Namespace: pod.Namespace,
			Labels: map[string]string{discoveryv1.LabelServiceName: service}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{address},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID}}},
	}
	if err := in.Client.Create(t.Context(), slice); err != nil {
		t.Fatal(err)
	}
}

func completeAfterDecoderEndpoint(t *testing.T, isvc *v1beta1.InferenceService, peer v1beta1.ComponentType, peerReplica, decoderReplica *v1beta1.InferenceReplica) Outcome {
	t.Helper()
	decoder := v1beta1.DecoderComponent
	runID := requirePinned(t, isvc).RunID
	read := isvc.Status.Components[decoder].Traffic
	pod := servingProtocolPod(isvc, decoder, "0", decoderNewRev, "")
	pod.Status.Phase, pod.UID = corev1.PodRunning, "decoder-pod"
	in := testInputs(t, isvc, peerReplica, decoderReplica, pod)
	in.ComponentDeploymentModes = map[v1beta1.ComponentType]constants.DeploymentModeType{peer: constants.OMENative, decoder: constants.OMENative}
	ports := []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}}
	in.ComponentRunnerPorts = map[v1beta1.ComponentType][]corev1.ContainerPort{peer: ports, decoder: ports}
	services := createRevisionServices(t, in, decoder, decoderNewRev, ports)
	if services.RoutingName == "" {
		t.Fatal("the decoder has no routing Service")
	}
	out, err := Reconcile(t.Context(), in)
	if err != nil || out.StateChanged || out.FinishedCanary != nil || len(out.FinalTraffic) != 0 || v1beta1.ActiveRolloutRunID(isvc) != runID {
		t.Fatalf("decoder endpoint is absent: last run = %+v, traffic = %+v, outcome = %+v, err = %v",
			isvc.Status.Rollout.LastRun, isvc.Status.Components[decoder].Traffic, out, err)
	}
	listDecoderPod(t, in, services.RoutingName, pod, "192.0.2.1")
	out, err = Reconcile(t.Context(), in)
	if err != nil || !out.StateChanged {
		t.Fatalf("decoder endpoint is listed: outcome = %+v, err = %v", out, err)
	}
	if got := requireClosed(t, isvc, v1beta1.RolloutRunCompleted).RunID; got != runID {
		t.Fatalf("completed run %s, want %s", got, runID)
	}
	for _, share := range out.FinalTraffic {
		if share.Component == decoder && len(share.Targets) == 1 && share.Targets[0].Percent == 100 && share.Targets[0].RevisionName == services.RoutingName {
			if share.ReadTargets == nil || !reflect.DeepEqual(*share.ReadTargets, read) {
				t.Fatal("saving the decoder's final shares must check the table this pass read")
			}
			return out
		}
	}
	t.Fatalf("completed without sending 100%% of decoder traffic to %s: %+v", services.RoutingName, out.FinalTraffic)
	return out
}

func TestRunCompletesWithOnlyAHeadlessService(t *testing.T) {
	isvc := isvcFixture(inlineBlueGreen())
	if !pass(t, isvc, divergedIR(oldRev, newRev)).Opened {
		t.Fatal("the engine rollout did not start")
	}
	ir := irFixture(newRev, newRev)
	ir.Spec.Replicas = ptr.To[int32](1)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 1, 1
	ir.Status.ReadyReplicas, ir.Status.ServingReplicas = 1, 1
	engine := v1beta1.EngineComponent
	pod := servingProtocolPod(isvc, engine, "0", newRev, "")
	pod.Status.Phase = corev1.PodRunning
	in := testInputs(t, isvc, ir, pod)
	in.ComponentDeploymentModes = map[v1beta1.ComponentType]constants.DeploymentModeType{engine: constants.OMENative}
	services := createRevisionServices(t, in, engine, newRev, nil)
	if services.RoutingName != "" || services.HeadlessName == "" {
		t.Fatalf("revision Services = %+v, want only peer discovery", services)
	}
	for range 2 {
		if _, err := Reconcile(t.Context(), in); err != nil {
			t.Fatal(err)
		}
	}
	run := isvc.Status.Rollout
	if run.ActiveRun != nil || run.LastRun == nil || run.LastRun.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatal("one serving engine with no declared port still has an open rollout after two passes")
	}
}

// Cells: run/Open/ir.converged/before, revision/Pinned/Stable/run.close[completed]/before
func TestACloseOnAConvergedMemberLeavesTheRecordToCoordination(t *testing.T) {
	isvc := isvcFixture(inlineBlueGreen())
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {LatestRolledoutRevision: oldRecord, LatestReadyRevision: oldRecord},
	}
	if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened {
		t.Fatalf("open = %+v", out)
	}

	converged := partitionedIR(0, 2, oldRev, newRev)
	converged.Status.CurrentRevision = newRev
	out := pass(t, isvc, converged)
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the converged member to close the run", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	if got := engineRecord(isvc); got.LatestRolledoutRevision != oldRecord || got.PreviousRolledoutRevision != "" {
		t.Fatalf("record after the close = %+v, want the old revision left for coordination to move", got)
	}
}

func TestPartitionedCloseSavesEachComponentsRollbackVersion(t *testing.T) {
	group := inlineBlueGreen()
	group.Components = append(group.Components, v1beta1.DecoderComponent)
	isvc := isvcFixture(group)
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	engine := divergedIR(oldRev, newRev)
	decoderOld, decoderNew := isvc.Name+"-decoder-cccccccc", isvc.Name+"-decoder-dddddddd"
	decoder := divergedIR(decoderOld, decoderNew)
	decoder.Name = isvc.Name + "-decoder"
	if out := pass(t, isvc, engine, decoder); !out.Opened {
		t.Fatalf("open = %+v", out)
	}

	engine = partitionedIR(1, 2, oldRev, newRev)
	decoder = partitionedIR(3, 4, decoderOld, decoderNew)
	decoder.Name = isvc.Name + "-decoder"
	columns, err := irstatus.EncodeColumns(decoder.Status.InstanceStatuses, 4)
	if err != nil {
		t.Fatal(err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	decoder.Status.InstanceStatusEncoding = &encoding
	decoder.Status.InstanceStatusColumns = columns
	decoder.Status.InstanceStatuses = nil
	setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
	in := testInputs(t, isvc, engine, decoder)
	if _, err := Reconcile(t.Context(), in); err == nil {
		t.Fatal("close accepted decoder rows without a configured decoding limit")
	}
	if !v1beta1.RolloutRunActive(isvc) || engineRecord(isvc).LatestRolledoutRevision != "" {
		t.Fatal("a failed close must keep the run open and preserve the engine record")
	}

	in.Reader = irstatus.NewReader(in.Reader, irstatus.NewDecoder(4))
	out, err := Reconcile(t.Context(), in)
	if err != nil || !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("retry = %+v, error = %v", out, err)
	}
	if got := engineRecord(isvc).LatestRolledoutRevision; got != newRecord {
		t.Fatalf("engine version = %q, want %q for the tie", got, newRecord)
	}
	wantDecoder := isvc.Name + "-decoder-rev-cccccccc"
	if got := isvc.Status.Components[v1beta1.DecoderComponent].LatestRolledoutRevision; got != wantDecoder {
		t.Fatalf("decoder version = %q, want %q for the three held instances", got, wantDecoder)
	}

	engine = divergedIR("", isvc.Name+"-engine-eeeeeeee")
	decoder = divergedIR("", isvc.Name+"-decoder-ffffffff")
	decoder.Name = isvc.Name + "-decoder"
	if out := pass(t, isvc, engine, decoder); !out.Opened {
		t.Fatalf("next rollout = %+v", out)
	}
	fallbacks := map[v1beta1.ComponentType]string{}
	for _, target := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		fallbacks[target.Component] = target.StableRevision
	}
	if fallbacks[v1beta1.EngineComponent] != "bbbbbbbb" || fallbacks[v1beta1.DecoderComponent] != "cccccccc" {
		t.Fatalf("next rollout's rollback versions = %v", fallbacks)
	}
}

func TestEngineCutoverKeepsTheDecodersLastCompletedVersion(t *testing.T) {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	decoderNext := "llm-a-decoder-ffffffff"
	isvc := finishedCanaryRun(t, inlineCanary(), engine, newRev,
		v1beta1.RolloutRunTarget{Component: engine, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
		v1beta1.RolloutRunTarget{Component: decoder, Revision: hashOf(t, decoderNewRev), StableRevision: hashOf(t, decoderRev)})
	group := inlineBlueGreen()
	group.Components = []v1beta1.ComponentType{decoder}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, group)
	run := requirePinned(t, isvc)
	run.Plan.Groups = append(run.Plan.Groups, v1beta1.RolloutRunGroup{Group: group})
	record := v1beta1.ComponentStatusSpec{
		LatestRolledoutRevision:   isvc.Name + "-decoder-rev-" + hashOf(t, decoderNewRev),
		PreviousRolledoutRevision: isvc.Name + "-decoder-rev-" + hashOf(t, decoderRev),
	}
	isvc.Status.Components[decoder] = record

	// The decoder has no partition. Two of its three instances already run the next version.
	moving := partitionedIR(1, 3, decoderNewRev, decoderNext)
	moving.Name = isvc.Name + "-decoder"
	moving.Spec.Lifecycle = nil
	moving.Status.CurrentRevision = decoderNewRev
	engines := updatedIR(isvc.Name+"-engine", newRev, newRev, 2)
	if out := pass(t, isvc, engines, moving); out.FinishedCanary == nil {
		t.Fatal("the completed engine canary must finish when the decoder changes version")
	}
	requireClosed(t, isvc, v1beta1.RolloutRunCompleted)
	got := isvc.Status.Components[decoder]
	if got.LatestRolledoutRevision != record.LatestRolledoutRevision || got.PreviousRolledoutRevision != record.PreviousRolledoutRevision {
		t.Fatalf("decoder history = %q, %q after the engine cutover, want %q, %q",
			got.LatestRolledoutRevision, got.PreviousRolledoutRevision, record.LatestRolledoutRevision, record.PreviousRolledoutRevision)
	}
}

// A return to the stable revision waits for each instance to finish.

// pushedBackDuringRevertISVC is eight engines under a four-step manual
// canary, rolled back at the second step with three engines on version 2,
// whose template the operator then set back to version 1 while the three
// still drained: the unit holds the rejection of version 2 and reads
// RollingBack, and the fresh run the push back opened records version 1 as
// the engine's target and as its stable revision.
func pushedBackDuringRevertISVC(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	group := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 30, 60, 100),
	}
	isvc := isvcFixture(group)
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhaseRollingBack,
			Canary: &v1beta1.CanaryStatus{
				CurrentStep:            1,
				CanaryRevisionHash:     hashOf(t, newRev),
				RolledBackRevisionHash: hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
			},
		},
	}
	digest, err := rolloutpolicy.ProgressionDigest(&group)
	if err != nil {
		t.Fatalf("ProgressionDigest: %v", err)
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{
		ActiveRun: &v1beta1.RolloutRun{
			RunID: "llm-a-run-back-to-version-1",
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: hashOf(t, oldRev), StableRevision: hashOf(t, oldRev)},
			},
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{
				Source:         v1beta1.RolloutPlanSourceInline,
				PortableDigest: digest,
				Group:          *group.DeepCopy(),
			}}},
		},
	}
	return isvc
}

// engineRows is eight engine rows, the first onStable of them running
// version 1 and the rest still running version 2.
func engineRows(onStable int) []workloadtypes.InstanceStatus {
	rows := make([]workloadtypes.InstanceStatus, 0, 8)
	for index := int32(0); index < 8; index++ {
		running := newRev
		if int(index) < onStable {
			running = oldRev
		}
		rows = append(rows, rowOn(index, running))
	}
	return rows
}

// Eight engines, three of them still on the rejected version 2 while the
// operator's template is back on version 1: the run that records version 1
// for the engine stays open until all eight run version 1 and the unit
// reads the revert complete, then closes Completed once, and no later pass
// opens or adopts a run.
// Cells: revision/Pinned/Stable/run.retarget[backToStableDuringRevert]/before, revision/Pinned/Stable/run.close[completed]/before
func TestAPushBackToTheStableDuringARevertKeepsTheRunOpenUntilEveryInstanceLands(t *testing.T) {
	isvc := pushedBackDuringRevertISVC(t)
	run := isvc.Status.Rollout.ActiveRun.RunID

	threeTrailing := irPublished(t, oldRev, oldRev, engineRows(5))
	for pass := 1; pass <= 3; pass++ {
		out := passOver(t, isvc, threeTrailing)
		if out.StateChanged || out.Opened || isvc.Status.Rollout.ActiveRun == nil || isvc.Status.Rollout.ActiveRun.RunID != run {
			t.Fatalf("pass %d with three engines still on version 2: outcome %+v, rollout %+v; want run %s still open", pass, out, isvc.Status.Rollout, run)
		}
	}

	// Every engine runs version 1 again. The unit's phase still reads
	// RollingBack from the pass before, because the dispatch reads the
	// revert complete after the run layer decided, so the run stays open
	// for this pass too.
	landed := irPublished(t, oldRev, oldRev, engineRows(8))
	if out := passOver(t, isvc, landed); out.StateChanged || isvc.Status.Rollout.ActiveRun == nil {
		t.Fatalf("the pass that reads every engine on version 1 while the unit still reads RollingBack: outcome %+v, rollout %+v; want the run still open", out, isvc.Status.Rollout)
	}

	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseRolledBack
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	passOver(t, isvc, landed)
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatalf("run stayed open after every engine landed on version 1 and the unit read RolledBack: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted || last.RunID != run {
		t.Fatalf("lastRun = %+v, want run %s closed Completed", last, run)
	}

	for pass := 1; pass <= 3; pass++ {
		if out := passOver(t, isvc, landed); out.Opened || isvc.Status.Rollout.ActiveRun != nil {
			t.Fatalf("pass %d after the close opened a run again: %+v", pass, out)
		}
	}
}

// A unit whose settled rejection is of a revision the run does not name
// holds the run open for nothing: its replica keeps the rejected revision
// as its target, which says nothing about the revision the run recorded,
// and every other member converged, so the run closes Completed.
func TestASettledRejectionOfAnotherRevisionLetsTheRunClose(t *testing.T) {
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

	converged := testInputs(t, isvc,
		namedIR("llm-a-router", routerStableRev, routerRejectedRev),
		namedIR("llm-a-engine", engineNewRev, engineNewRev),
	)
	if _, err := Reconcile(context.Background(), converged); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if isvc.Status.Rollout.ActiveRun != nil {
		t.Fatalf("run stayed open with the engine converged and the router's rejection settled: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
}

// Opening a run checks whether the route supports the requested traffic weights.

var (
	weightedProvider = validation.RouteProviderCapabilities{Provider: "GatewayAPI", Capabilities: []string{constants.RouteCapabilityWeightedRevisionRouting}, Known: true}
	bareProvider     = validation.RouteProviderCapabilities{Provider: "KubernetesIngress", Known: true}
	undeclared       = validation.RouteProviderCapabilities{Provider: "None"}
)

func trafficIntent(isvc *v1beta1.InferenceService) *apis.Condition {
	return isvc.Status.GetCondition(v1beta1.TrafficIntentReady)
}

func engineCanary() v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary:     canaryBody(10, 100),
	}
}

func drainEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// The hold event the run layer records when a plan cannot open; the text
// stands for the event's reason, which the test does not name.
const planHeldEvent = "the new revision is held, the previous revision keeps serving"

func TestOpenHoldsWhenRouteProviderCannotWeightRevisions(t *testing.T) {
	isvc := isvcFixture(engineCanary())
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.RouteCapabilities = bareProvider
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("a canary the route provider cannot carry must be held at open, got %+v active=%v", out, v1beta1.RolloutRunActive(isvc))
	}
	cond := planReady(isvc)
	if cond == nil || cond.Status != corev1.ConditionFalse || cond.Reason != v1beta1.RolloutPlanReasonRouteProviderUnsupported {
		t.Fatalf("RolloutPlanReady = %+v", cond)
	}
	for _, want := range []string{"groups[0].canary.steps[].traffic", `"KubernetesIngress"`, constants.RouteCapabilityWeightedRevisionRouting} {
		if !strings.Contains(cond.Message, want) {
			t.Fatalf("hold message %q should name %q", cond.Message, want)
		}
	}
	intent := trafficIntent(isvc)
	if intent == nil || intent.Status != corev1.ConditionFalse || intent.Reason != v1beta1.TrafficIntentReasonUnsupported {
		t.Fatalf("TrafficIntentReady = %+v", intent)
	}
	if ready := isvc.Status.GetCondition(apis.ConditionReady); ready != nil {
		t.Fatalf("the advisory condition must not touch the aggregate Ready, got %+v", ready)
	}
	events := strings.Join(drainEvents(rec), "\n")
	if !strings.Contains(events, EventTrafficIntentUnsupported) || !strings.Contains(events, planHeldEvent) {
		t.Fatalf("expected a %s event and the hold event, got:\n%s", EventTrafficIntentUnsupported, events)
	}
}

func TestOpenReportsUndeclaredRouteProvider(t *testing.T) {
	isvc := isvcFixture(engineCanary())
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.RouteCapabilities = undeclared
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec

	out, err := Reconcile(context.Background(), in)
	if err != nil || !out.Opened {
		t.Fatalf("an undeclared provider must not gate the run: err=%v out=%+v", err, out)
	}
	intent := trafficIntent(isvc)
	if intent == nil || intent.Status != corev1.ConditionUnknown || intent.Reason != v1beta1.TrafficIntentReasonCapabilitiesUnknown {
		t.Fatalf("TrafficIntentReady = %+v", intent)
	}
	if !strings.Contains(intent.Message, `"None"`) || !strings.Contains(intent.Message, "spec.rollout.groups[0].canary.steps[].traffic") {
		t.Fatalf("message %q should name the provider and the field", intent.Message)
	}
	if events := strings.Join(drainEvents(rec), "\n"); !strings.Contains(events, EventTrafficIntentUnverified) {
		t.Fatalf("expected %s event, got:\n%s", EventTrafficIntentUnverified, events)
	}

	// Re-running with the same standing is quiet: the condition is unchanged
	// and no event repeats.
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if events := drainEvents(rec); len(events) != 0 {
		t.Fatalf("unchanged standing must not re-emit, got %v", events)
	}
}

// The report is advisory: on its own it writes exactly one condition and
// never creates or moves the aggregate Ready, whatever the standing.
func TestReportTrafficIntentWritesOnlyItsOwnCondition(t *testing.T) {
	for name, caps := range map[string]validation.RouteProviderCapabilities{
		"unsupported": bareProvider,
		"unknown":     undeclared,
		"supported":   weightedProvider,
	} {
		t.Run(name, func(t *testing.T) {
			isvc := isvcFixture(engineCanary())
			in := Inputs{ISVC: isvc, RouteCapabilities: caps}
			reportTrafficIntent(in, metav1.Time{Time: in.Now})
			conds := isvc.Status.GetConditions()
			if len(conds) != 1 || conds[0].Type != v1beta1.TrafficIntentReady || conds[0].Severity != apis.ConditionSeverityInfo {
				t.Fatalf("conditions = %+v, want only an Info-severity TrafficIntentReady", conds)
			}
			if ready := isvc.Status.GetCondition(apis.ConditionReady); ready != nil {
				t.Fatalf("aggregate Ready must stay untouched, got %+v", ready)
			}
		})
	}
}

func TestOpenProceedsWhenRouteProviderWeightsRevisions(t *testing.T) {
	isvc := isvcFixture(engineCanary())
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.RouteCapabilities = weightedProvider

	out, err := Reconcile(context.Background(), in)
	if err != nil || !out.Opened {
		t.Fatalf("a capable provider must open the run: err=%v out=%+v", err, out)
	}
	intent := trafficIntent(isvc)
	if intent == nil || intent.Status != corev1.ConditionTrue || intent.Reason != v1beta1.TrafficIntentReasonSupported {
		t.Fatalf("TrafficIntentReady = %+v", intent)
	}
}

func TestCanaryBehindRouterAsksNothingOfRouteProvider(t *testing.T) {
	isvc := isvcFixture(engineCanary())
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.RouteCapabilities = bareProvider

	out, err := Reconcile(context.Background(), in)
	if err != nil || !out.Opened {
		t.Fatalf("an engine canary behind a router shifts traffic by capacity and must open: err=%v out=%+v", err, out)
	}
	if intent := trafficIntent(isvc); intent != nil {
		t.Fatalf("no per-revision route intent, condition must stay absent, got %+v", intent)
	}
}

func TestTrafficIntentClearsWhenIntentRemoved(t *testing.T) {
	isvc := isvcFixture(engineCanary())
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.RouteCapabilities = bareProvider
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if intent := trafficIntent(isvc); intent == nil || intent.Status != corev1.ConditionFalse {
		t.Fatalf("TrafficIntentReady = %+v", intent)
	}

	isvc.Spec.Rollout.Groups[0] = v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	}
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	intent := trafficIntent(isvc)
	if intent == nil || intent.Status != corev1.ConditionTrue || intent.Reason != v1beta1.TrafficIntentReasonNoIntent {
		t.Fatalf("TrafficIntentReady after the canary is removed = %+v", intent)
	}
}

// A plan reread (the ome.io/rollout-repin verb) onto a canary the provider
// cannot carry is refused: the run keeps the plan it recorded and the
// refusal names the reason.
func TestAPlanRereadOntoUnsupportedRouteIntentIsRefused(t *testing.T) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		BlueGreen:  &v1beta1.GroupBlueGreen{},
	})
	in := testInputs(t, isvc, irFixture(oldRev, newRev))
	in.RouteCapabilities = bareProvider
	if out, err := Reconcile(context.Background(), in); err != nil || !out.Opened {
		t.Fatalf("blueGreen must open on any provider: err=%v out=%+v", err, out)
	}
	recorded := isvc.Status.Rollout.ActiveRun.RunID

	isvc.Spec.Rollout.Groups[0] = engineCanary()
	annotate(isvc, "ome.io/rollout-repin", "now")
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	active := isvc.Status.Rollout.ActiveRun
	if active == nil || active.RunID != recorded || active.Plan.Groups[0].Group.Canary != nil {
		t.Fatalf("a plan reread onto intent the provider cannot carry must keep the recorded plan, got %+v", active)
	}
	refused := "the current source does not render (" + v1beta1.RolloutPlanReasonRouteProviderUnsupported + ")"
	if events := strings.Join(drainEvents(rec), "\n"); !strings.Contains(events, refused) {
		t.Fatalf("expected the reread refused with reason %s, got:\n%s", v1beta1.RolloutPlanReasonRouteProviderUnsupported, events)
	}
}

// The run checks changes to group membership, pacing and budgets.

// openPairRun opens a fresh run over a rolling group of the engine and the
// decoder under a ratio rule at tolerance 5, both members diverged.
func openPairRun(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
		MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(5))},
	})
	if out := pass(t, isvc, namedIR("llm-a-engine", oldRev, newRev), namedIR("llm-a-decoder", decoderRev, decoderNewRev)); !out.Opened || out.Adopted {
		t.Fatalf("fixture: %+v, want a fresh open", out)
	}
	return isvc
}

// A ratio rule edited while the run is open leaves the run as it is: the
// same run, the plan it recorded, and no drift, since the rule is read from
// the spec by the coordination gates and is not plan content.
//
// Cells: run/Open/spec.planEdit[pacing]/before
func TestARatioRuleEditKeepsTheRunAndReadsInSync(t *testing.T) {
	isvc := openPairRun(t)
	id := isvc.Status.Rollout.ActiveRun.RunID
	engine, decoder := namedIR("llm-a-engine", oldRev, newRev), namedIR("llm-a-decoder", decoderRev, decoderNewRev)

	isvc.Spec.Rollout.Groups[0].MaintainRatio.Tolerance = ptr.To(int32(20))
	if out := pass(t, isvc, engine, decoder); !emptyOutcome(out) {
		t.Fatalf("the tolerance raised: outcome = %+v, want nothing", out)
	}
	run := requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	if got := run.Plan.Groups[0].Group.MaintainRatio.Tolerance; got == nil || *got != 5 {
		t.Fatalf("the recorded plan reads tolerance %v, want the 5 it was opened with", got)
	}
	if got := rollout.EffectiveCoordination(isvc, rollout.Policies{}).Groups[0].MaintainRatio.Tolerance; got == nil || *got != 20 {
		t.Fatalf("the coordination view reads tolerance %v, want the spec's 20", got)
	}

	isvc.Spec.Rollout.Groups[0].MaintainRatio = nil
	if out := pass(t, isvc, engine, decoder); !emptyOutcome(out) {
		t.Fatalf("the rule removed: outcome = %+v, want nothing", out)
	}
	run = requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	if run.Plan.Groups[0].Group.MaintainRatio == nil {
		t.Fatal("the recorded plan lost the rule it was opened with")
	}
	if rollout.EffectiveCoordination(isvc, rollout.Policies{}).Groups[0].MaintainRatio != nil {
		t.Fatal("the coordination view keeps a rule the spec no longer names")
	}
}

// A rolling group removed while its run is open leaves the run on its
// recorded revisions, reported as drift with the removed-group warning;
// the run closes Completed once, when both members rest on them, and the
// pass after opens nothing.
//
// Cells: run/Open/spec.planEdit[allGroupsRemoved]/before, run/Open/ir.converged/before
func TestARunWhoseRollingGroupLeftTheSpecClosesOnceBothSidesConverge(t *testing.T) {
	isvc := openPairRun(t)
	id := isvc.Status.Rollout.ActiveRun.RunID

	isvc.Spec.Rollout = nil
	out, events := passWith(t, isvc, nil, namedIR("llm-a-engine", oldRev, newRev), namedIR("llm-a-decoder", decoderRev, decoderNewRev))
	if out.StateChanged || out.RequeueAfter != shortRequeue || !hasEvent(events, EventGroupRemoved) {
		t.Fatalf("outcome = %+v events = %v, want the run kept with the removed-group warning", out, events)
	}
	requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
	if len(rollout.EffectiveCoordination(isvc, rollout.Policies{}).Groups[0].Components) != 0 {
		t.Fatal("the coordination view still lists the removed group's members")
	}

	// The engine finishes first; the run waits for the decoder.
	out = pass(t, isvc, namedIR("llm-a-engine", newRev, newRev), namedIR("llm-a-decoder", decoderRev, decoderNewRev))
	if out.StateChanged {
		t.Fatalf("outcome = %+v, want the run kept while the decoder still rolls", out)
	}
	requireSameRun(t, isvc, id)

	out = pass(t, isvc, namedIR("llm-a-engine", newRev, newRev), namedIR("llm-a-decoder", decoderNewRev, decoderNewRev))
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the Completed close", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)

	if out := pass(t, isvc, namedIR("llm-a-engine", newRev, newRev), namedIR("llm-a-decoder", decoderNewRev, decoderNewRev)); !emptyOutcome(out) || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want nothing after the close", out, v1beta1.RolloutRunActive(isvc))
	}
}

// A rolling group's budget edited while the run is open leaves the run as
// it is and reads no drift: the budgets are read from the spec by the
// coordination gates. A change of the group's progression kind is still
// drift: the recorded kind runs to the end of the run.
//
// Cells: run/Open/spec.planEdit[pacing]/before, run/Open/spec.planEdit[inlineBody]/before
func TestAGroupBudgetEditKeepsTheRunAndAProgressionChangeIsDrift(t *testing.T) {
	isvc := openPairRun(t)
	id := isvc.Status.Rollout.ActiveRun.RunID
	engine, decoder := namedIR("llm-a-engine", oldRev, newRev), namedIR("llm-a-decoder", decoderRev, decoderNewRev)

	isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = ptr.To(intstr.FromString("5%"))
	if out := pass(t, isvc, engine, decoder); !emptyOutcome(out) {
		t.Fatalf("the budget lowered: outcome = %+v, want nothing", out)
	}
	run := requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	if got := run.Plan.Groups[0].Group.RollingUpdate.MaxUnavailable; got != nil {
		t.Fatalf("the recorded plan reads maxUnavailable %v, want the unset budget it was opened with", got)
	}
	if got := rollout.EffectiveCoordination(isvc, rollout.Policies{}).Groups[0].RollingUpdate.MaxUnavailable; got == nil || got.String() != "5%" {
		t.Fatalf("the coordination view reads maxUnavailable %v, want the spec's 5%%", got)
	}

	isvc.Spec.Rollout.Groups[0].RollingUpdate = nil
	isvc.Spec.Rollout.Groups[0].BlueGreen = &v1beta1.GroupBlueGreen{}
	if out := pass(t, isvc, engine, decoder); !emptyOutcome(out) {
		t.Fatalf("the progression changed: outcome = %+v, want nothing", out)
	}
	run = requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
	if run.Plan.Groups[0].Group.RollingUpdate == nil {
		t.Fatal("the recorded plan lost the rolling progression it was opened with")
	}
	if view := rollout.EffectiveCoordination(isvc, rollout.Policies{}); view.Groups[0].RollingUpdate == nil || view.Groups[0].BlueGreen != nil {
		t.Fatal("the coordination view must keep the recorded progression until the next run")
	}
}

// A staged group waits for each member to reach its partition.

// stagedPairFixture is a prefill/decode rollingUpdate group whose engine
// rests at a partition of one (Instance 0 on the old revision, Instance 1
// on the new one), whose group status reads Staged, and whose run is open
// toward the new revision on both members. The decoder is the caller's.
func stagedPairFixture(decoder *v1beta1.InferenceReplica) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	isvc := isvcFixture(v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
	})
	isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{
		{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Phase: v1beta1.CoordinationPhaseStaged},
	}}
	decoderTarget := decoder.Status.UpdateRevision
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "llm-a-run",
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.EngineComponent, Revision: "bbbbbbbb", StableRevision: "aaaaaaaa"},
			{Component: v1beta1.DecoderComponent, Revision: revisionHashOf(decoderTarget), StableRevision: "aaaaaaaa"},
		},
		Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: isvc.Spec.Rollout.Groups[0]}}},
	}}
	engine := irFixture(oldRev, newRev)
	engine.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{RollingUpdate: &v1beta1.RollingUpdate{Partition: ptr.To(int32(1))}}}
	engine.Status.Replicas = 2
	engine.Status.UpdatedReplicas = 1
	engine.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: oldRev},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: newRev},
	}
	return isvc, engine
}

// revisionHashOf is the trailing segment of a revision name, the hash the
// run records.
func revisionHashOf(name string) string {
	for i := len(name) - 1; i >= 0; i-- {
		if name[i] == '-' {
			return name[i+1:]
		}
	}
	return name
}

// A prefill/decode group rests at the prefill side's partition and the
// operator scales the decoder up. While the new decoder is being created
// (no running revision until it is Ready) the run stays open; it closes
// Completed once the Instance serves. A run that closed Completed on the
// Staged group before the decoder converged would reopen on the decoder's
// trailing Instance every pass, two status writes and two events each,
// until the Instance served.
//
// Cells: run/Open/coord.staged/before
func TestAStagedGroupExcusesOnlyTheMemberRestingAtItsPartition(t *testing.T) {
	decoderRev := "llm-a-decoder-bbbbbbbb"
	decoder := irFixture(decoderRev, decoderRev)
	decoder.Name = "llm-a-decoder"
	decoder.Status.Replicas = 3
	decoder.Status.UpdatedReplicas = 2
	decoder.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: decoderRev},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: decoderRev},
		{Index: 2, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: decoderRev,
			Operation: &v1beta1.InstanceOperation{ID: "create", Type: v1beta1.InstanceOperationCreate, TargetRevision: decoderRev}},
	}
	isvc, engine := stagedPairFixture(decoder)
	in := testInputs(t, isvc, engine, decoder)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the decoder's new Instance is still being created, so the run stays open; it closed: %+v", isvc.Status.Rollout.LastRun)
	}
	// The Instance serves: the decoder converges and the run closes.
	decoder.Status.UpdatedReplicas = 3
	decoder.Status.InstanceStatuses[2] = v1beta1.OMENativeInstanceStatus{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: decoderRev}
	in = testInputs(t, isvc, engine, decoder)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if v1beta1.RolloutRunActive(isvc) || isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("once the Instance serves the run closes Completed; got %+v", isvc.Status.Rollout)
	}
}

// The same group, and the decoder's every Instance runs the new revision
// while a retry record of a failed attempt keeps its current revision at
// the old one (the status writer promotes the current revision only once
// no record names the update revision). The run stays open until the
// record is removed: the Staged group excuses only the member resting at
// its partition, so no pass closes on the group and opens again on the
// decoder's revisions.
//
// Cells: run/Open/coord.staged/before
func TestAStagedGroupDoesNotExcuseAMemberWhoseRecordKeepsItsCurrentRevisionBehind(t *testing.T) {
	oldDecoderRev, newDecoderRev := "llm-a-decoder-aaaaaaaa", "llm-a-decoder-bbbbbbbb"
	decoder := irFixture(oldDecoderRev, newDecoderRev)
	decoder.Name = "llm-a-decoder"
	decoder.Status.Replicas = 2
	decoder.Status.UpdatedReplicas = 2
	decoder.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: newDecoderRev},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: newDecoderRev},
	}
	decoder.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: newDecoderRev, State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1}}
	isvc, engine := stagedPairFixture(decoder)
	in := testInputs(t, isvc, engine, decoder)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the decoder's current revision is behind its target, so the run stays open; it closed: %+v", isvc.Status.Rollout.LastRun)
	}
	// The record is removed and the current revision promoted: the run closes.
	decoder.Status.RetryBlocks = nil
	decoder.Status.CurrentRevision = newDecoderRev
	in = testInputs(t, isvc, engine, decoder)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if v1beta1.RolloutRunActive(isvc) || isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("once the decoder's current revision reaches the target the run closes Completed; got %+v", isvc.Status.Rollout)
	}
}

// The controller retains the rejection of a revision after its run closes.

// Tests for a rejected revision that stays rejected: no run is pinned and a
// canary unit's record holds a rejected revision a member still targets.
// The divergence toward that revision is a hold, so the passes below open
// nothing and park nothing whatever else moved around the hold.

// A standing hold is left alone by everything that is not a different
// target, a cleared hold or a straggler outside the rejection: a target
// back on the stable revision ends the hold with nothing to roll, a plan or
// policy edit, a reference that stops or starts resolving, a missing or
// converged replica, a coordination phase, the rollback verb and the
// executor parking the unit for want of its stable revision all leave the
// service with no run and RolloutPlanReady True NoActiveRun.
//
// Cells: run/RejectedSticky/spec.revision[revert]/before, run/RejectedSticky/spec.planEdit[inlineBody]/before, run/RejectedSticky/policy.changed/before, run/RejectedSticky/policy.unresolved[notFound]/before, run/RejectedSticky/policy.resolved/before, run/RejectedSticky/ir.missing/before, run/RejectedSticky/ir.converged/before, run/RejectedSticky/coord.staged/before, run/RejectedSticky/coord.settled/before, run/RejectedSticky/verb.rollback/before, run/RejectedSticky/canary.parked/before
func TestAStandingHoldOpensNothing(t *testing.T) {
	held := func() *v1beta1.InferenceReplica { return divergedIR(oldRev, newRev) }
	refHeld := func(t *testing.T) *v1beta1.InferenceService {
		isvc := isvcFixture(refCanary(policyName))
		setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
		return isvc
	}
	cases := []struct {
		name  string
		setup func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object)
		check func(t *testing.T, isvc *v1beta1.InferenceService)
	}{
		{
			name: "spec.revision[revert]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return rejectedISVC(t, v1beta1.RolloutPhaseRolledBack), []runtime.Object{settledIR(oldRev)}
			},
		},
		{
			name: "spec.planEdit",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				requireNoRunAfter(t, isvc, held())
				isvc.Spec.Rollout.Groups[0].Canary = canaryBody(50, 100)
				return isvc, []runtime.Object{held()}
			},
		},
		{
			name: "policy.changed",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := refHeld(t)
				requireNoRunAfter(t, isvc, held(), canaryPolicy(policyName))
				return isvc, []runtime.Object{held(), canaryPolicy(policyName, 50, 100)}
			},
		},
		{
			name: "policy.unresolved",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := refHeld(t)
				requireNoRunAfter(t, isvc, held(), canaryPolicy(policyName))
				return isvc, []runtime.Object{held()}
			},
		},
		{
			name: "policy.resolved",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := refHeld(t)
				requireNoRunAfter(t, isvc, held())
				return isvc, []runtime.Object{held(), canaryPolicy(policyName)}
			},
		},
		{
			name: "ir.missing",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return rejectedISVC(t, v1beta1.RolloutPhaseRolledBack), nil
			},
		},
		{
			// The engine converged on its own revision while the router's hold stands.
			name: "ir.converged",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				engine := namedIR("llm-a-engine", engineStableRev, engineStableRev)
				engine.Status.Replicas, engine.Status.UpdatedReplicas = 2, 2
				return concurrentCanaryISVC(t), []runtime.Object{namedIR("llm-a-router", routerStableRev, routerRejectedRev), engine}
			},
		},
		{
			name: "coord.staged",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
				return isvc, []runtime.Object{held()}
			},
		},
		{
			name: "coord.settled",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseIdle)
				return isvc, []runtime.Object{held()}
			},
		},
		{
			name: "verb.rollback",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				annotate(isvc, constants.RolloutRollbackAnnotation, "true")
				return isvc, []runtime.Object{held()}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if isvc.Annotations[constants.RolloutRollbackAnnotation] != "true" {
					t.Fatal("the run layer consumed the rollback verb")
				}
			},
		},
		{
			// The settled hold's stable revision left the replica's history and
			// the executor parked the unit Failed for want of it; the member
			// still targets the rejected revision.
			name: "canary.parked",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseFailed)
				isvc.Status.Rollout = rolledBackRunOnFile(t)
				rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureStableRevisionMissing}
				return isvc, []runtime.Object{held()}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.Failed == nil || cs.RolledBackRevisionHash != hashOf(t, newRev) {
					t.Fatalf("the run layer touched the parked unit's record: %+v", cs)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, objects := tc.setup(t)
			for i := 0; i < 2; i++ {
				out := pass(t, isvc, objects...)
				if out.Parked || out.Opened || out.StateChanged {
					t.Fatalf("pass %d: outcome = %+v, want the hold left alone", i, out)
				}
				requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			}
			if tc.check != nil {
				tc.check(t, isvc)
			}
		})
	}
}

// rolledBackRunOnFile is the run record a settled rejection of newRev leaves
// on file: the run closed RolledBack with the engine recorded at newRev over
// its stable oldRev.
func rolledBackRunOnFile(t *testing.T) *v1beta1.RolloutStatus {
	t.Helper()
	return &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome: v1beta1.RolloutRunRolledBack,
		TargetRevisions: []v1beta1.RolloutRunTarget{
			{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
		},
	}}
}

// The hold ended and the rejected revision comes back. The unit rolled the
// new revision back, the operator set the spec back to the stable revision,
// and the hold ended with nothing to roll: the service reads Closed with the
// unit's record still naming the rejection and the rolled-back run on file.
// A push back to the rejected revision meets the standing rejection again:
// no run opens, no plan is held back, and the service reads RejectedSticky
// on every later pass. The member set of the rejection is read from the rolled-back
// run record; with no run record on file (a status written by a controller
// without the run model) it is rebuilt from the observed targets, with the
// same reading.
//
// Cells: run/Closed/spec.revision[rejected]/before, run/Closed/spec.revision[rejected]/after@T-closed-hold
func TestTheRejectedRevisionPushedAgainAfterTheHoldEndedIsHeldAgain(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record *v1beta1.RolloutStatus
	}{
		{name: "the member set comes from the rolled-back run record", record: rolledBackRunOnFile(t)},
		{name: "the member set comes from the observed targets", record: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
			isvc.Status.Rollout = tc.record
			// The spec is back on the stable revision: the hold ends with
			// nothing to roll and the record keeps the rejection.
			requireNoRunAfter(t, isvc, settledIR(oldRev))
			if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs.RolledBackRevisionHash != hashOf(t, newRev) {
				t.Fatalf("the ended hold dropped the rejection from the record: %+v", cs)
			}
			// The rejected revision is pushed again.
			for i := 0; i < 2; i++ {
				out := pass(t, isvc, divergedIR(oldRev, newRev))
				if out.Parked || out.Opened || out.StateChanged || out.RequeueAfter != 0 {
					t.Fatalf("pass %d: outcome = %+v, want the push read as a hold", i, out)
				}
				requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			}
			if tc.record != nil && (isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunRolledBack) {
				t.Fatalf("the hold touched the run record: %+v", isvc.Status.Rollout.LastRun)
			}
			// The hold names the member: a target off the rejected revision would open a run.
			if out := pass(t, isvc, divergedIR(oldRev, thirdRev)); !out.Opened {
				t.Fatalf("a different target must open a run, got %+v", out)
			}
		})
	}
}

// A resume written after the hold ended. The unit rolled the new revision
// back, the operator set the spec back to the stable revision, and then
// wrote the resume verb naming the rejected revision. No member targets that
// revision any more, so the executor refuses the verb and writes nothing:
// the record keeps its rejection, the phase stays RolledBack, only the
// annotation is removed. The run layer then reads a settled hold with
// nothing to roll, on this pass and the next: no run opens, nothing is
// adopted.
//
// Cells: run/Closed/canary.resumed/before
func TestARefusedResumeAfterTheHoldEndedOpensNothing(t *testing.T) {
	isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
	isvc.Status.Rollout = rolledBackRunOnFile(t)
	requireNoRunAfter(t, isvc, settledIR(oldRev))
	for i := 1; i <= 2; i++ {
		out := pass(t, isvc, settledIR(oldRev))
		if out.Opened || out.Adopted || out.StateChanged || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("pass %d after the refused resume: outcome = %+v, want nothing opened or adopted", i, out)
		}
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs == nil || cs.RolledBackRevisionHash != hashOf(t, newRev) || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhaseRolledBack {
		t.Fatalf("the run layer must leave the refused unit's hold as it found it, got %+v", cs)
	}
}

// The controller decides whether to open a run from the service and its replicas.

func refCanary(name string) v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: name, Progression: v1beta1.RolloutProgressionCanary},
	}
}

func refBlueGreen(name string) v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: name, Progression: v1beta1.RolloutProgressionBlueGreen},
	}
}

func canaryPolicy(name string, steps ...int32) *v1beta1.RolloutPolicy {
	if len(steps) == 0 {
		steps = []int32{10, 100}
	}
	return &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Generation: 1},
		Spec:       v1beta1.RolloutPolicySpec{Canary: canaryBody(steps...)},
	}
}

func blueGreenPolicy(name string) *v1beta1.RolloutPolicy {
	return &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Generation: 1},
		Spec:       v1beta1.RolloutPolicySpec{BlueGreen: &v1beta1.GroupBlueGreen{}},
	}
}

// settledIR is a replica resting on one revision with nothing trailing.
func settledIR(rev string) *v1beta1.InferenceReplica {
	ir := irFixture(rev, rev)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 2
	return ir
}

// stragglingIR is a replica whose pair agrees while one Instance trails.
func stragglingIR(rev string) *v1beta1.InferenceReplica {
	ir := irFixture(rev, rev)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 1
	return ir
}

// stagedIR is a replica of two Instances resting at the shape its partition
// of one asks for: the higher Instance on the new revision, the lower held
// on the old one, so its current revision stays unpromoted while its target
// is the new one.
func stagedIR() *v1beta1.InferenceReplica {
	ir := stragglingIR(oldRev)
	ir.Status.UpdateRevision = newRev
	one := int32(1)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{RollingUpdate: &v1beta1.RollingUpdate{Partition: &one}}}
	return ir
}

// midLadderRecord is a unit armed toward newRev and short of its ladder's end.
func midLadderRecord(t *testing.T) *v1beta1.CanaryStatus {
	t.Helper()
	return &v1beta1.CanaryStatus{CanaryRevisionHash: hashOf(t, newRev), StableRevisionHash: hashOf(t, oldRev), CurrentStep: 0}
}

// rejectedRecord is a unit whose ladder rejected newRev.
func rejectedRecord(t *testing.T) *v1beta1.CanaryStatus {
	t.Helper()
	return &v1beta1.CanaryStatus{CanaryRevisionHash: hashOf(t, newRev), StableRevisionHash: hashOf(t, oldRev), RolledBackRevisionHash: hashOf(t, newRev)}
}

// A lifecycle partition holds Instances off the target by design, so a
// member whose rows rest at the shape its partition asks for owes no roll:
// its current revision is not promoted and its held Instances trail the
// target, and still no run opens, whether no run was ever recorded or the
// last one closed Completed on that rest. The pass settles RolloutPlanReady
// True NoActiveRun and keeps the record. The rest is read on the rows, not
// on the group's phase: a new pod losing readiness or a pause moves the
// group off Staged and opens nothing. Clearing the partition is the spec
// change that makes the held Instance a roll to do, and the next pass opens
// over it.
//
// Cells: run/NoRun/coord.staged/before, run/Closed/coord.staged/before, run/NoRun/ir.staged[grouped]/before, run/Closed/ir.staged[grouped]/before
func TestAStagedGroupOpensNoRun(t *testing.T) {
	staged := stagedIR
	// The same rows once the partition is cleared: the held Instance trails
	// a target the spec now asks every Instance to run.
	released := func() *v1beta1.InferenceReplica {
		ir := staged()
		ir.Spec.Lifecycle = nil
		return ir
	}
	for _, state := range []string{"NoRun", "Closed"} {
		t.Run(state, func(t *testing.T) {
			isvc := isvcFixture(inlineBlueGreen())
			if state == "Closed" {
				if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened {
					t.Fatalf("open = %+v", out)
				}
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
				if out := pass(t, isvc, staged()); !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("close = %+v active=%v, want the staged rest to close the run", out, v1beta1.RolloutRunActive(isvc))
				}
			}
			// The group reads Staged, then Waiting while the new pod is not
			// Ready, then Paused, then Staged again; the rows never move.
			for i, phase := range []v1beta1.CoordinationPhase{
				v1beta1.CoordinationPhaseStaged, v1beta1.CoordinationPhaseStaged,
				v1beta1.CoordinationPhaseWaiting, v1beta1.CoordinationPhasePaused, v1beta1.CoordinationPhaseStaged,
			} {
				setCoordinationPhase(isvc, phase)
				if out := pass(t, isvc, staged()); out.Opened || out.StateChanged || out.RequeueAfter != 0 {
					t.Fatalf("pass %d under a %s group = %+v, want the staged member to open nothing", i+1, phase, out)
				}
				requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			}
			last := isvc.Status.Rollout.LastRun
			if state == "Closed" && (last == nil || last.Outcome != v1beta1.RolloutRunCompleted) {
				t.Fatalf("lastRun = %+v, want the Completed close kept", last)
			}
			if state == "NoRun" && last != nil {
				t.Fatalf("lastRun = %+v, want none", last)
			}
			if out := pass(t, isvc, released()); !out.Opened {
				t.Fatalf("pass after the partition is cleared = %+v, want a run over the held Instance", out)
			}
		})
	}
}

func setCoordinationPhase(isvc *v1beta1.InferenceService, phase v1beta1.CoordinationPhase) {
	isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{
		Groups: []v1beta1.RolloutCoordinationGroupStatus{{Name: "0", Phase: phase, CompositePhase: string(phase)}},
	}
}

func annotate(isvc *v1beta1.InferenceService, key, value string) {
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	isvc.Annotations[key] = value
}

func driftCondition(isvc *v1beta1.InferenceService) *apis.Condition {
	return isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanDriftCondition))
}

// emptyOutcome reports a pass that decided nothing: no boundary, no park,
// no requeue.
func emptyOutcome(out Outcome) bool {
	return !out.Parked && !out.StateChanged && !out.Opened && !out.Adopted && out.RequeueAfter == 0
}

func requireNoRun(t *testing.T, isvc *v1beta1.InferenceService, reason string) {
	t.Helper()
	if v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("a run is pinned: %+v", isvc.Status.Rollout.ActiveRun)
	}
	if c := planReady(isvc); c == nil || c.Status != corev1.ConditionTrue || c.Reason != reason {
		t.Fatalf("RolloutPlanReady = %+v, want True with reason %s", c, reason)
	}
}

func requirePinned(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.RolloutRun {
	t.Helper()
	if !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("no run pinned: %+v", isvc.Status.Rollout)
	}
	return isvc.Status.Rollout.ActiveRun
}

func requireParked(t *testing.T, out Outcome, isvc *v1beta1.InferenceService, reason string) {
	t.Helper()
	if !out.Parked || out.RequeueAfter != parkRequeue || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want parked with the one-minute requeue and no run", out, v1beta1.RolloutRunActive(isvc))
	}
	if c := planReady(isvc); c == nil || c.Status != corev1.ConditionFalse || c.Reason != reason {
		t.Fatalf("RolloutPlanReady = %+v, want False with reason %s", c, reason)
	}
}

// replicaEditReader changes the stored replica after the pass reads its first copy.
type replicaEditReader struct {
	client.Reader
	writer client.Client
	name   string
	edit   func(*v1beta1.InferenceReplica)
	moved  bool
}

func (r *replicaEditReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if ir, ok := obj.(*v1beta1.InferenceReplica); ok && key.Name == r.name && !r.moved {
		r.moved = true
		live := ir.DeepCopy()
		r.edit(live)
		return r.writer.Update(ctx, live)
	}
	return nil
}

func moveTargetAfterRead(to string) func(*Inputs) {
	return editEngineAfterRead(func(ir *v1beta1.InferenceReplica) { ir.Status.UpdateRevision = to })
}

func editEngineAfterRead(edit func(*v1beta1.InferenceReplica)) func(*Inputs) {
	return func(in *Inputs) {
		key := irprojector.RoleReplicaKey(in.ISVC, v1beta1.EngineComponent)
		in.Reader = &replicaEditReader{Reader: in.Reader, writer: in.Client, name: key.Name, edit: edit}
	}
}

// --- NoRun ---------------------------------------------------------------

// A service with no run pinned and nothing diverging is settled: the pass
// re-derives RolloutPlanReady True NoActiveRun and opens nothing, whatever
// else moved (a target back on the running revision, a plan edit, a
// reference resolving or not, a missing or converged replica, a coordination
// phase, a rollback verb).
//
// Cells: run/NoRun/spec.revision[revert]/before, run/NoRun/spec.planEdit[inlineBody]/before, run/NoRun/policy.unresolved[notFound]/before, run/NoRun/policy.resolved/before, run/NoRun/ir.missing/before, run/NoRun/ir.converged/before, run/NoRun/coord.staged/before, run/NoRun/coord.settled/before, run/NoRun/verb.rollback/before, run/Closed/spec.revision[revert]/before, run/Closed/spec.planEdit[inlineBody]/before, run/Closed/policy.unresolved[notFound]/before, run/Closed/policy.resolved/before, run/Closed/ir.missing/before, run/Closed/ir.converged/before, run/Closed/coord.staged/before, run/Closed/coord.settled/before, run/Closed/verb.rollback/before
func TestNoRunLeavesASettledServiceAlone(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object)
		check func(t *testing.T, isvc *v1beta1.InferenceService)
	}{
		{
			name: "spec.revision[revert]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(inlineBlueGreen()), []runtime.Object{settledIR(oldRev)}
			},
		},
		{
			name: "spec.planEdit",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(inlineCanary(10, 100))
				pass(t, isvc, settledIR(oldRev))
				isvc.Spec.Rollout.Groups[0].Canary = canaryBody(50, 100)
				return isvc, []runtime.Object{settledIR(oldRev)}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				want, err := liveSourceDigest(&isvc.Spec.Rollout.Groups[0], Outcome{}.Policies)
				if err != nil {
					t.Fatal(err)
				}
				if got := isvc.Status.Rollout.Groups[0].ObservedDigest; got != want {
					t.Fatalf("resolution view digest = %s, want the edited body's %s", got, want)
				}
			},
		},
		{
			name: "policy.unresolved",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(refCanary(policyName)), []runtime.Object{settledIR(oldRev)}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if got := isvc.Status.Rollout.Groups[0].ObservedDigest; got != "" {
					t.Fatalf("resolution view digest = %q for a missing policy, want empty", got)
				}
			},
		},
		{
			name: "policy.resolved",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(refCanary(policyName)), []runtime.Object{settledIR(oldRev), canaryPolicy(policyName)}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if got := isvc.Status.Rollout.Groups[0].ObservedDigest; got == "" {
					t.Fatal("resolution view carries no digest for a policy that resolves")
				}
			},
		},
		{
			name: "ir.missing",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(inlineBlueGreen()), nil
			},
		},
		{
			name: "ir.converged",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(inlineBlueGreen()), []runtime.Object{settledIR(newRev)}
			},
		},
		{
			name: "coord.staged",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(inlineBlueGreen())
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
				return isvc, []runtime.Object{settledIR(oldRev)}
			},
		},
		{
			name: "coord.settled",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(inlineBlueGreen())
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseIdle)
				return isvc, []runtime.Object{settledIR(oldRev)}
			},
		},
		{
			name: "verb.rollback",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(inlineCanary())
				annotate(isvc, constants.RolloutRollbackAnnotation, "true")
				return isvc, []runtime.Object{settledIR(oldRev)}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if isvc.Annotations[constants.RolloutRollbackAnnotation] != "true" {
					t.Fatal("the run layer consumed the rollback verb, which is the canary executor's")
				}
			},
		},
	}
	for _, prefix := range []string{"", "Closed/"} {
		for _, tc := range cases {
			t.Run(prefix+tc.name, func(t *testing.T) {
				isvc, objects := tc.setup(t)
				if prefix != "" {
					// A closed record on file changes nothing about the settled reading.
					if isvc.Status.Rollout == nil {
						isvc.Status.Rollout = &v1beta1.RolloutStatus{}
					}
					isvc.Status.Rollout.LastRun = &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunCompleted}
				}
				out := pass(t, isvc, objects...)
				if out.Parked || out.Opened || out.StateChanged {
					t.Fatalf("outcome = %+v, want nothing to happen", out)
				}
				requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
				if prefix != "" && (isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted) {
					t.Fatalf("the settled pass touched the record: %+v", isvc.Status.Rollout.LastRun)
				}
				if d := driftCondition(isvc); d == nil || d.Status != corev1.ConditionFalse {
					t.Fatalf("RolloutPlanDrift = %+v, want False", d)
				}
				if tc.check != nil {
					tc.check(t, isvc)
				}
			})
		}
	}
}

// A policy deleted after a canary completed changes nothing. Two engines
// rolled to version 2 under a referenced canary: the unit finished its
// cutover and reads Stable with its record kept as the done mark, the
// replica rests on version 2 and the run closed Completed. The policy is
// then deleted. Nothing is left to roll, so no open is attempted and
// RolloutPlanReady keeps reading True NoActiveRun on this pass and the next,
// with the closed record untouched. The same record with its cutover still
// rolling (the unit Promoting) is a canary short of its last step: its open
// is attempted and held on the missing reference until a body resolves.
//
// Cells: run/Closed/policy.unresolved[notFound]/before
func TestAFinishedCanaryIgnoresALostPolicy(t *testing.T) {
	finished := func(t *testing.T, phase v1beta1.RolloutPhase) *v1beta1.InferenceService {
		t.Helper()
		isvc := isvcFixture(refCanary(policyName))
		setEngineUnit(isvc, phase, &v1beta1.CanaryStatus{CanaryRevisionHash: hashOf(t, newRev), CurrentStep: 2, ObservedTrafficWeight: 100})
		isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
			Outcome:         v1beta1.RolloutRunCompleted,
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)}},
		}}
		return isvc
	}
	t.Run("the unit reads Stable", func(t *testing.T) {
		isvc := finished(t, v1beta1.RolloutPhaseStable)
		for i := 1; i <= 2; i++ {
			if out := pass(t, isvc, settledIR(newRev)); !emptyOutcome(out) {
				t.Fatalf("pass %d: outcome = %+v, want nothing to happen", i, out)
			}
			requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
		}
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
			t.Fatalf("the settled pass touched the record: %+v", last)
		}
	})
	t.Run("the cutover is still rolling", func(t *testing.T) {
		isvc := finished(t, v1beta1.RolloutPhasePromoting)
		if out := pass(t, isvc, settledIR(newRev)); out.Opened || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("outcome = %+v, want the open held on the missing policy", out)
		}
		if c := planReady(isvc); c == nil || c.Status != corev1.ConditionFalse || c.Reason != v1beta1.RolloutPlanReasonPolicyNotFound {
			t.Fatalf("RolloutPlanReady = %+v, want False with reason %s", c, v1beta1.RolloutPlanReasonPolicyNotFound)
		}
	})
}

// A replica whose status trails its generation, or whose projection trails
// the service's, describes an older workload: with no run pinned the pass
// decides nothing, writes no condition and comes back in ten seconds.
//
// Cells: run/NoRun/ir.stale/before, run/Closed/ir.stale/before, run/RejectedSticky/ir.stale/before
func TestNoRunWaitsOnAStaleReplica(t *testing.T) {
	stale := func(t *testing.T) *v1beta1.InferenceReplica {
		ir := divergedIR(oldRev, newRev)
		ir.Status.ObservedGeneration = 0
		return ir
	}
	trailing := func(t *testing.T) *v1beta1.InferenceReplica {
		ir := divergedIR(oldRev, newRev)
		ir.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: "1"}
		return ir
	}
	starts := map[string]func(t *testing.T) *v1beta1.InferenceService{
		"NoRun": func(t *testing.T) *v1beta1.InferenceService { return isvcFixture(inlineBlueGreen()) },
		"Closed": func(t *testing.T) *v1beta1.InferenceService {
			isvc := isvcFixture(inlineBlueGreen())
			isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunCompleted}}
			return isvc
		},
		"RejectedSticky": func(t *testing.T) *v1beta1.InferenceService { return rejectedISVC(t, v1beta1.RolloutPhaseRolledBack) },
	}
	for name, build := range map[string]func(*testing.T) *v1beta1.InferenceReplica{"statusTrails": stale, "projectionTrails": trailing} {
		for startName, start := range starts {
			t.Run(startName+"/"+name, func(t *testing.T) {
				isvc := start(t)
				isvc.Generation = 2
				out := pass(t, isvc, build(t))
				if out.RequeueAfter != shortRequeue || out.Parked || out.Opened || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("outcome = %+v active=%v, want a ten-second wait with no decision", out, v1beta1.RolloutRunActive(isvc))
				}
				if planReady(isvc) != nil {
					t.Fatalf("a pass waiting on a stale replica wrote RolloutPlanReady %+v", planReady(isvc))
				}
			})
		}
	}
}

// A pass with nothing changed re-derives the same conditions and view and
// writes nothing: the status is byte-identical and the outcome empty. The
// one exception is the first pass after a close, which replaces the close's
// RolloutPlanReady message ("last run closed ...") with the settled one
// ("no rollout in progress") and so re-stamps the condition once.
//
// Cells: run/NoRun/ctrl.resync/before, run/Closed/ctrl.resync/before
func TestNoRunResyncWritesNothing(t *testing.T) {
	for _, closed := range []bool{false, true} {
		isvc := isvcFixture(inlineCanary())
		if closed {
			pass(t, isvc, divergedIR(oldRev, newRev))
			pass(t, isvc, settledIR(newRev))
			if isvc.Status.Rollout.LastRun == nil {
				t.Fatal("fixture: the run did not close")
			}
			closeMessage := planReady(isvc).Message
			pass(t, isvc, settledIR(newRev))
			if got := planReady(isvc).Message; got == closeMessage {
				t.Fatalf("the first pass after the close kept the close's message %q; the settle rewrites it", got)
			}
		} else {
			passAt(t, isvc, time.Unix(1000, 0), settledIR(newRev))
		}
		before := isvc.Status.DeepCopy()
		out := passAt(t, isvc, time.Unix(5000, 0), settledIR(newRev))
		if !emptyOutcome(out) {
			t.Fatalf("closed=%v: resync outcome = %+v, want nothing", closed, out)
		}
		if !reflect.DeepEqual(before, &isvc.Status) {
			t.Fatalf("closed=%v: a resync rewrote the status:\nbefore %+v\nafter  %+v", closed, before, isvc.Status)
		}
	}
}

// The repin verb is read only under a pinned run. Written while none is,
// the annotation stays where it is through the park or the idle passes and
// through the pass that opens the next run; the first pass under that run
// renders to exactly the pinned digests and removes it as cleanup, with no
// re-stamp of the pin.
//
// Cells: run/NoRun/verb.repin[matching]/before, run/Parked/verb.repin[matching]/before, run/Closed/verb.repin[matching]/before, run/RejectedSticky/verb.repin[matching]/before
func TestARepinWrittenWithNoRunWaitsForTheNextRun(t *testing.T) {
	cases := []struct {
		name string
		// idle builds the service and the objects of the idle passes; diverge
		// returns the objects that open the run.
		idle    func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object)
		diverge func(t *testing.T) []runtime.Object
	}{
		{
			name: "NoRun",
			idle: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(inlineCanary()), []runtime.Object{settledIR(oldRev)}
			},
			diverge: func(t *testing.T) []runtime.Object { return []runtime.Object{divergedIR(oldRev, newRev)} },
		},
		{
			name: "Parked",
			idle: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(refCanary(policyName)), []runtime.Object{divergedIR(oldRev, newRev)}
			},
			diverge: func(t *testing.T) []runtime.Object {
				return []runtime.Object{divergedIR(oldRev, newRev), canaryPolicy(policyName)}
			},
		},
		{
			name: "Closed",
			idle: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(inlineCanary())
				pass(t, isvc, divergedIR(oldRev, newRev))
				pass(t, isvc, settledIR(newRev))
				return isvc, []runtime.Object{settledIR(newRev)}
			},
			diverge: func(t *testing.T) []runtime.Object { return []runtime.Object{divergedIR(newRev, thirdRev)} },
		},
		{
			name: "RejectedSticky",
			idle: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				return isvc, []runtime.Object{divergedIR(oldRev, newRev)}
			},
			diverge: func(t *testing.T) []runtime.Object { return []runtime.Object{divergedIR(oldRev, thirdRev)} },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, objects := tc.idle(t)
			annotate(isvc, constants.RolloutRepinAnnotation, "now")
			for i := 0; i < 2; i++ {
				pass(t, isvc, objects...)
				if v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("idle pass %d pinned a run", i)
				}
				if isvc.Annotations[constants.RolloutRepinAnnotation] != "now" {
					t.Fatalf("idle pass %d consumed the repin verb with no run to apply it to", i)
				}
			}
			opened := pass(t, isvc, tc.diverge(t)...)
			if !opened.Opened {
				t.Fatalf("the divergence did not open a run: %+v", opened)
			}
			run := requirePinned(t, isvc)
			if isvc.Annotations[constants.RolloutRepinAnnotation] != "now" {
				t.Fatal("the opening pass read the repin verb; it is read only under a run that was already pinned")
			}
			id, pinnedAt := run.RunID, run.PinnedAt
			next := pass(t, isvc, tc.diverge(t)...)
			if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
				t.Fatal("the first pass under the run left the lingering repin verb in place")
			}
			if next.StateChanged || next.Opened {
				t.Fatalf("the cleanup claimed a state change: %+v", next)
			}
			if run = requirePinned(t, isvc); run.RunID != id || !run.PinnedAt.Equal(&pinnedAt) {
				t.Fatalf("the cleanup re-stamped the pin: %s@%v -> %s@%v", id, pinnedAt, run.RunID, run.PinnedAt)
			}
		})
	}
}

// Every opener pins once: the pass after an open, a straggler open, an
// adoption or a park that lifted finds the pin it wrote and reports no new
// boundary.
//
// Cells: run/NoRun/spec.revision[new]/after@T-norun-open, run/NoRun/ir.straggling/after@T-norun-straggle, run/NoRun/ctrl.runLost/after@T-norun-adopt, run/Parked/policy.resolved/after@T-parked-open, run/Closed/spec.revision[new]/after@T-closed-open, run/Closed/ir.straggling/after@T-closed-straggle, run/Closed/ctrl.runLost/after@T-closed-adopt, run/Closed/canary.rolledBack[inFlight]/after@T-closed-adopt-revert, run/RejectedSticky/ir.straggling/before, run/RejectedSticky/ir.straggling/after@T-rejected-straggle, run/RejectedSticky/canary.resumed/after@T-rejected-resume
func TestASecondPassFindsThePinTheFirstOneWrote(t *testing.T) {
	closedRecord := func(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
		isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunCompleted}}
		return isvc
	}
	cases := []struct {
		name    string
		setup   func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object)
		adopted bool
		check   func(t *testing.T, isvc *v1beta1.InferenceService)
	}{
		{
			name: "spec.revision[new]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(inlineBlueGreen()), []runtime.Object{divergedIR(oldRev, newRev)}
			},
		},
		{
			name: "ir.straggling",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return isvcFixture(inlineBlueGreen()), []runtime.Object{stragglingIR(oldRev)}
			},
		},
		{
			name: "ctrl.runLost",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(inlineCanary())
				setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
				return isvc, []runtime.Object{divergedIR(oldRev, newRev)}
			},
			adopted: true,
		},
		{
			name: "Closed/spec.revision[new]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return closedRecord(isvcFixture(inlineBlueGreen())), []runtime.Object{divergedIR(oldRev, newRev)}
			},
		},
		{
			name: "Closed/ir.straggling",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return closedRecord(isvcFixture(inlineBlueGreen())), []runtime.Object{stragglingIR(oldRev)}
			},
		},
		{
			name: "Closed/ctrl.runLost",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := closedRecord(isvcFixture(inlineCanary()))
				setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
				return isvc, []runtime.Object{divergedIR(oldRev, newRev)}
			},
			adopted: true,
		},
		{
			name: "Closed/canary.rolledBack[inFlight]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRollingBack)
				isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunCompleted}}
				draining := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{rowOn(0, oldRev), rowOn(1, newRev)})
				return isvc, []runtime.Object{draining}
			},
			adopted: true,
		},
		{
			name: "Parked/policy.resolved",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(refCanary(policyName))
				requireParked(t, pass(t, isvc, divergedIR(oldRev, newRev)), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
				return isvc, []runtime.Object{divergedIR(oldRev, newRev), canaryPolicy(policyName)}
			},
		},
		{
			// The router's own hold is skipped before the straggler check;
			// the engine trailing outside the rejection opens the run, with
			// the router pinned at its stable revision.
			name: "RejectedSticky/ir.straggling",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := concurrentCanaryISVC(t)
				router := namedIR("llm-a-router", routerStableRev, routerRejectedRev)
				engine := namedIR("llm-a-engine", engineStableRev, engineStableRev)
				engine.Status.Replicas, engine.Status.UpdatedReplicas = 2, 1
				return isvc, []runtime.Object{router, engine}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				run := requirePinned(t, isvc)
				if got := pinnedRevision(run.TargetRevisions, v1beta1.RouterComponent); got != hashOf(t, routerStableRev) {
					t.Fatalf("router pinned at %s, want its stable %s", got, hashOf(t, routerStableRev))
				}
				if got := pinnedRevision(run.TargetRevisions, v1beta1.EngineComponent); got != hashOf(t, engineStableRev) {
					t.Fatalf("engine pinned at %s, want its agreeing revision %s", got, hashOf(t, engineStableRev))
				}
			},
		},
		{
			// The executor re-arms the unit at step zero as it clears the
			// rejection, so the record the open finds is mid-ladder and the
			// open reports Adopted.
			name: "RejectedSticky/canary.resumed",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				requireNoRunAfter(t, isvc, divergedIR(oldRev, newRev))
				cs := rejectedRecord(t)
				cs.RolledBackRevisionHash = ""
				setEngineUnit(isvc, v1beta1.RolloutPhasePending, cs)
				return isvc, []runtime.Object{divergedIR(oldRev, newRev)}
			},
			adopted: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, objects := tc.setup(t)
			first := pass(t, isvc, objects...)
			if !first.Opened || first.Adopted != tc.adopted || !first.StateChanged {
				t.Fatalf("first pass = %+v, want an open with adopted=%v", first, tc.adopted)
			}
			run := requirePinned(t, isvc)
			id := run.RunID
			if tc.check != nil {
				tc.check(t, isvc)
			}
			second := pass(t, isvc, objects...)
			if second.Opened || second.Adopted || second.StateChanged || second.Parked {
				t.Fatalf("second pass = %+v, want the pin found as is", second)
			}
			if run = requirePinned(t, isvc); run.RunID != id {
				t.Fatalf("second pass re-minted the run: %s -> %s", id, run.RunID)
			}
			if c := planReady(isvc); c == nil || c.Reason != v1beta1.RolloutPlanReasonPinned {
				t.Fatalf("RolloutPlanReady = %+v, want Pinned", c)
			}
		})
	}
}

// requireNoRunAfter runs one pass and asserts it pinned nothing.
func requireNoRunAfter(t *testing.T, isvc *v1beta1.InferenceService, objects ...runtime.Object) {
	t.Helper()
	if out := pass(t, isvc, objects...); out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("fixture pass opened a run: %+v", out)
	}
}

// The pass composes its targets from one live read. A target that moves
// between that read and the flush is invisible to the pass, which pins what
// it read; the next pass sees the move against the pin and retargets, closing
// the run Superseded and opening a fresh one at the moved target.
//
// Cells: run/NoRun/spec.revision[new]/boundary@T-norun-open, run/Closed/spec.revision[new]/boundary@T-closed-open, run/RejectedSticky/spec.revision[new]/boundary@T-rejected-open, run/Open/spec.revision[new]/boundary@T-open-retarget, run/Adopted/spec.revision[new]/boundary@T-adopted-retarget
func TestATargetThatMovesAfterTheReadIsTheNextPassesRetarget(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica)
		// pinnedFirst is the engine revision the first pass pins: what it read.
		pinnedFirst string
	}{
		{
			name: "NoRun",
			setup: func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
				return isvcFixture(inlineBlueGreen()), divergedIR(oldRev, newRev)
			},
			pinnedFirst: hashOf(t, newRev),
		},
		{
			name: "Closed",
			setup: func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
				isvc := isvcFixture(inlineBlueGreen())
				isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{Outcome: v1beta1.RolloutRunCompleted}}
				return isvc, divergedIR(oldRev, newRev)
			},
			pinnedFirst: hashOf(t, newRev),
		},
		{
			name: "RejectedSticky",
			setup: func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
				isvc := rejectedISVC(t, v1beta1.RolloutPhaseRolledBack)
				requireNoRunAfter(t, isvc, divergedIR(oldRev, newRev))
				return isvc, divergedIR(oldRev, "llm-a-engine-dddddddd")
			},
			pinnedFirst: "dddddddd",
		},
		{
			name: "Open",
			setup: func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
				isvc := isvcFixture(inlineBlueGreen())
				pass(t, isvc, divergedIR(oldRev, "llm-a-engine-dddddddd"))
				requirePinned(t, isvc)
				return isvc, divergedIR(oldRev, newRev)
			},
			pinnedFirst: hashOf(t, newRev),
		},
		{
			name: "Adopted",
			setup: func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
				isvc := isvcFixture(inlineCanary())
				setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
				return isvc, divergedIR(oldRev, newRev)
			},
			pinnedFirst: hashOf(t, newRev),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, ir := tc.setup(t)
			first, _ := passWith(t, isvc, moveTargetAfterRead(thirdRev), ir)
			if !first.Opened {
				t.Fatalf("first pass = %+v, want an open", first)
			}
			run := requirePinned(t, isvc)
			if got := pinnedRevision(run.TargetRevisions, v1beta1.EngineComponent); got != tc.pinnedFirst {
				t.Fatalf("first pass pinned %s, want the revision it read, %s", got, tc.pinnedFirst)
			}
			id := run.RunID

			ir.Status.UpdateRevision = thirdRev
			second := pass(t, isvc, ir)
			if !second.Opened || second.Adopted {
				t.Fatalf("second pass = %+v, want a fresh open after the retarget", second)
			}
			run = requirePinned(t, isvc)
			if run.RunID == id || pinnedRevision(run.TargetRevisions, v1beta1.EngineComponent) != hashOf(t, thirdRev) {
				t.Fatalf("second pass pinned %+v, want a new run at the moved target", run)
			}
			if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded || pinnedRevision(last.TargetRevisions, v1beta1.EngineComponent) != tc.pinnedFirst {
				t.Fatalf("lastRun = %+v, want the first pin closed Superseded", last)
			}
		})
	}
}

// --- Parked --------------------------------------------------------------

// parkedOnMissingPolicy parks a referenced canary group whose policy does
// not exist, with the engine diverged toward newRev.
func parkedOnMissingPolicy(t *testing.T) *v1beta1.InferenceService {
	t.Helper()
	isvc := isvcFixture(refCanary(policyName))
	requireParked(t, pass(t, isvc, divergedIR(oldRev, newRev)), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
	return isvc
}

// While the plan does not compose the open is re-attempted on every pass
// and parks again, whatever else moved: a further target, trailing
// Instances, a coordination phase, a verb the run layer does not read. The
// park lifts, pinning the newest target, once the plan renders.
//
// Cells: run/Parked/spec.revision[new]/before, run/Parked/ir.straggling/before, run/Parked/coord.settled/before, run/Parked/verb.repin[matching]/before, run/Parked/verb.rollback/before
func TestParkedReattemptsTheOpenEveryPass(t *testing.T) {
	cases := []struct {
		name  string
		apply func(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica
		check func(t *testing.T, isvc *v1beta1.InferenceService)
	}{
		{
			name: "spec.revision[new]",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				return divergedIR(oldRev, thirdRev)
			},
		},
		{
			name: "ir.straggling",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				return stragglingIR(newRev)
			},
		},
		{
			name: "coord.settled",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseIdle)
				return divergedIR(oldRev, newRev)
			},
		},
		{
			name: "verb.repin",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				annotate(isvc, constants.RolloutRepinAnnotation, "now")
				return divergedIR(oldRev, newRev)
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if isvc.Annotations[constants.RolloutRepinAnnotation] != "now" {
					t.Fatal("a parked pass consumed the repin verb")
				}
			},
		},
		{
			name: "verb.rollback",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				annotate(isvc, constants.RolloutRollbackAnnotation, "true")
				return divergedIR(oldRev, newRev)
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService) {
				if isvc.Annotations[constants.RolloutRollbackAnnotation] != "true" {
					t.Fatal("a parked pass consumed the rollback verb")
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := parkedOnMissingPolicy(t)
			ir := tc.apply(t, isvc)
			requireParked(t, pass(t, isvc, ir), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
			if tc.check != nil {
				tc.check(t, isvc)
			}
			lifted := pass(t, isvc, ir, canaryPolicy(policyName))
			if !lifted.Opened || lifted.Adopted {
				t.Fatalf("with the policy present the park did not lift: %+v", lifted)
			}
			want := hashOf(t, ir.Status.UpdateRevision)
			if got := pinnedRevision(requirePinned(t, isvc).TargetRevisions, v1beta1.EngineComponent); got != want {
				t.Fatalf("the open pinned %s, want the target read at the open, %s", got, want)
			}
		})
	}
}

// A plan edit while the open is held is composed again on the next pass:
// an inline body added to the unresolvable reference, a changed member
// list, or a reshaped group list that renders, opens the run; the edited
// body is what gets recorded.
//
// Cells: run/Parked/spec.planEdit[inlineBody]/before, run/Parked/spec.planEdit[groupShape]/before
func TestParkedPlanEditIsComposedOnTheNextPass(t *testing.T) {
	t.Run("inlineBody", func(t *testing.T) {
		isvc := parkedOnMissingPolicy(t)
		isvc.Spec.Rollout.Groups[0].Canary = canaryBody(25, 100)
		out := pass(t, isvc, divergedIR(oldRev, newRev))
		if !out.Opened {
			t.Fatalf("outcome = %+v, want the inline arm to open the run", out)
		}
		g := requirePinned(t, isvc).Plan.Groups[0]
		if g.Source != v1beta1.RolloutPlanSourceInline || g.Group.Canary == nil || g.Group.Canary.Steps[0].Traffic != 25 {
			t.Fatalf("pinned group = %+v, want the inline body", g)
		}
	})
	t.Run("membersChanged", func(t *testing.T) {
		isvc := parkedOnMissingPolicy(t)
		isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
		decoder := namedIR("llm-a-decoder", "llm-a-decoder-dddddddd", "llm-a-decoder-dddddddd")
		if out := pass(t, isvc, divergedIR(oldRev, newRev), decoder); out.Opened {
			t.Fatalf("outcome = %+v, want the open held while the policy is missing", out)
		}
		isvc.Spec.Rollout.Groups[0].Canary = canaryBody(25, 100)
		out := pass(t, isvc, divergedIR(oldRev, newRev), decoder)
		if !out.Opened {
			t.Fatalf("outcome = %+v, want the plan with the added member to open the run once it renders", out)
		}
		if run := requirePinned(t, isvc); len(run.Plan.Groups[0].Group.Components) != 2 || len(run.TargetRevisions) != 2 {
			t.Fatalf("recorded run = %+v, want both members", run)
		}
	})
	t.Run("groupShape", func(t *testing.T) {
		isvc := parkedOnMissingPolicy(t)
		isvc.Spec.Rollout.Groups = []v1beta1.RolloutGroup{
			inlineBlueGreen(),
			{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
		}
		decoder := namedIR("llm-a-decoder", "llm-a-decoder-dddddddd", "llm-a-decoder-dddddddd")
		out := pass(t, isvc, divergedIR(oldRev, newRev), decoder)
		if !out.Opened {
			t.Fatalf("outcome = %+v, want the reshaped plan to open the run", out)
		}
		if run := requirePinned(t, isvc); len(run.Plan.Groups) != 2 || len(run.TargetRevisions) != 2 {
			t.Fatalf("pinned run = %+v, want both groups and both members", run)
		}
	})
}

// A referenced body that still resolves and changes while another reference
// keeps the plan parked is composed again on the next pass, which parks for
// the same reason and writes nothing.
//
// Cells: run/Parked/policy.changed/before
func TestParkedIgnoresAnEditToAPolicyThatStillResolves(t *testing.T) {
	isvc := isvcFixture(refCanary(policyName))
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.DecoderComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "decoder-canary", Progression: v1beta1.RolloutProgressionCanary},
	})
	decoder := namedIR("llm-a-decoder", "llm-a-decoder-dddddddd", "llm-a-decoder-dddddddd")
	requireParked(t, passAt(t, isvc, time.Unix(1000, 0), divergedIR(oldRev, newRev), decoder, canaryPolicy("decoder-canary", 10, 100)), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
	before := isvc.Status.DeepCopy()

	out, events := passWith(t, isvc, func(in *Inputs) { in.Now = time.Unix(2000, 0) },
		divergedIR(oldRev, newRev), decoder, canaryPolicy("decoder-canary", 50, 100))
	requireParked(t, out, isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
	if len(events) != 0 {
		t.Fatalf("the same park re-emitted %v", events)
	}
	if !reflect.DeepEqual(before.Conditions, isvc.Status.Conditions) || isvc.Status.Rollout.LastRun != nil {
		t.Fatalf("the same park rewrote the conditions:\nbefore %+v\nafter  %+v", before.Conditions, isvc.Status.Conditions)
	}
	// The resolution view is the one thing that follows the edit between runs.
	if before.Rollout.Groups[1].ObservedDigest == isvc.Status.Rollout.Groups[1].ObservedDigest {
		t.Fatal("the resolution view did not pick up the edited body's digest")
	}
}

// The park ends when nothing diverges any more: a target back on the
// running revision with nothing trailing, a replica that disappeared, a
// roll that converged on its own, a member whose group rests Staged under
// a partition, a target that moved onto the revision its unit rolled back,
// or a revert that settled on its hold. The pass then settles
// RolloutPlanReady True NoActiveRun with no pin, keeping whatever record
// stood.
//
// Cells: run/Parked/spec.revision[revert]/before, run/Parked/spec.revision[rejected]/before, run/Parked/ir.missing/before, run/Parked/ir.converged/before, run/Parked/coord.staged/before, run/Parked/canary.rolledBack[settled]/before
func TestParkSettlesWhenNothingDivergesAnyMore(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object)
	}{
		{
			name: "spec.revision[revert]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return parkedOnMissingPolicy(t), []runtime.Object{settledIR(oldRev)}
			},
		},
		{
			name: "ir.missing",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return parkedOnMissingPolicy(t), nil
			},
		},
		{
			name: "ir.converged",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				return parkedOnMissingPolicy(t), []runtime.Object{settledIR(newRev)}
			},
		},
		{
			// A blueGreen group behind a reference that does not resolve,
			// its member rolling toward a target under a partition: once the
			// rows rest at the shape the partition asks for, the member is no
			// divergence to hold the open on, whatever the group reads.
			name: "coord.staged",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(refBlueGreen(policyName))
				if out := pass(t, isvc, divergedIR(oldRev, newRev)); out.Opened || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("outcome = %+v, want the open held on the missing policy", out)
				}
				if c := planReady(isvc); c == nil || c.Status != corev1.ConditionFalse || c.Reason != v1beta1.RolloutPlanReasonPolicyNotFound {
					t.Fatalf("RolloutPlanReady = %+v, want False with reason %s", c, v1beta1.RolloutPlanReasonPolicyNotFound)
				}
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
				return isvc, []runtime.Object{stagedIR()}
			},
		},
		{
			name: "spec.revision[rejected]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				// The unit rejected newRev under an earlier run; a third target
				// parked on the missing policy, and now moves back onto the
				// rejected revision.
				isvc := isvcFixture(refCanary(policyName))
				setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
				isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
					Outcome:         v1beta1.RolloutRunRolledBack,
					TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)}},
				}}
				requireParked(t, pass(t, isvc, divergedIR(oldRev, thirdRev)), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
				return isvc, []runtime.Object{divergedIR(oldRev, newRev)}
			},
		},
		{
			name: "canary.rolledBack[settled]",
			setup: func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
				isvc := isvcFixture(refCanary(policyName))
				setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, rejectedRecord(t))
				draining := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{rowOn(0, oldRev), rowOn(1, newRev)})
				requireParked(t, pass(t, isvc, draining), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
				setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
				settled := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{rowOn(0, oldRev), rowOn(1, oldRev)})
				return isvc, []runtime.Object{settled}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc, objects := tc.setup(t)
			last := isvc.Status.Rollout.LastRun
			out := passAt(t, isvc, time.Unix(2000, 0), objects...)
			if out.Parked || out.Opened || out.RequeueAfter != 0 {
				t.Fatalf("outcome = %+v, want the park to settle", out)
			}
			requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			if !reflect.DeepEqual(last, isvc.Status.Rollout.LastRun) {
				t.Fatalf("the settle touched the record: %+v -> %+v", last, isvc.Status.Rollout.LastRun)
			}
			before := isvc.Status.DeepCopy()
			if again := passAt(t, isvc, time.Unix(3000, 0), objects...); again.Parked || again.Opened || !reflect.DeepEqual(before, &isvc.Status) {
				t.Fatalf("the settle wrote more than once: %+v\nbefore %+v\nafter  %+v", again, before, isvc.Status)
			}
		})
	}
}

// With no spec groups and no pin the pass returns before any condition is
// touched: the park condition keeps reading False with its reason although
// nothing is parked any more, and the plan gate holds no one since no member
// is grouped.
//
// Cells: run/Parked/spec.planEdit[allGroupsRemoved]/before
func TestRemovingEveryGroupLeavesTheParkConditionStanding(t *testing.T) {
	isvc := parkedOnMissingPolicy(t)
	isvc.Spec.Rollout = nil
	out := passAt(t, isvc, time.Unix(2000, 0), divergedIR(oldRev, newRev))
	if !emptyOutcome(out) {
		t.Fatalf("outcome = %+v, want nothing", out)
	}
	if c := planReady(isvc); c == nil || c.Status != corev1.ConditionFalse || c.Reason != v1beta1.RolloutPlanReasonPolicyNotFound {
		t.Fatalf("RolloutPlanReady = %+v; want the park condition left standing with no spec group", c)
	}
	if isvc.Status.Rollout.Groups != nil {
		t.Fatalf("resolution view = %+v, want cleared with the groups", isvc.Status.Rollout.Groups)
	}
}

// A parked plan makes no open decision on a replica whose status trails its
// spec: the pass requeues in ten seconds and leaves the park condition as it
// was.
//
// Cells: run/Parked/ir.stale/before
func TestParkedWaitsOnAStaleReplica(t *testing.T) {
	isvc := parkedOnMissingPolicy(t)
	before := isvc.Status.DeepCopy()
	stale := divergedIR(oldRev, newRev)
	stale.Status.ObservedGeneration = 0
	out := passAt(t, isvc, time.Unix(2000, 0), stale)
	if out.RequeueAfter != shortRequeue || out.Parked || out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v, want a ten-second wait with no decision", out)
	}
	if !reflect.DeepEqual(before, &isvc.Status) {
		t.Fatalf("the wait rewrote the status:\nbefore %+v\nafter  %+v", before, isvc.Status)
	}
}

// A revert still draining under a reference that does not resolve counts as
// in flight: the adoption is attempted and parks again; so does a ladder
// found short of its end, which is adopted once the plan composes. A record
// whose rejection was cleared reads as a divergence again and parks the same
// way.
//
// Cells: run/Parked/canary.rolledBack[inFlight]/before, run/Parked/ctrl.runLost/before, run/Parked/canary.resumed/before
func TestParkedAdoptionIsReattemptedUntilThePlanComposes(t *testing.T) {
	t.Run("canary.rolledBack[inFlight]", func(t *testing.T) {
		isvc := isvcFixture(refCanary(policyName))
		setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, rejectedRecord(t))
		draining := irPublished(t, oldRev, newRev, []workloadtypes.InstanceStatus{rowOn(0, oldRev), rowOn(1, newRev)})
		for i := 0; i < 2; i++ {
			requireParked(t, pass(t, isvc, draining), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
		}
		out := pass(t, isvc, draining, canaryPolicy(policyName))
		if !out.Opened || !out.Adopted {
			t.Fatalf("outcome = %+v, want the revert adopted once the plan composes", out)
		}
	})
	t.Run("ctrl.runLost", func(t *testing.T) {
		isvc := isvcFixture(refCanary(policyName))
		setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
		for i := 0; i < 2; i++ {
			requireParked(t, pass(t, isvc, divergedIR(oldRev, newRev)), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
		}
		out := pass(t, isvc, divergedIR(oldRev, newRev), canaryPolicy(policyName))
		if !out.Opened || !out.Adopted {
			t.Fatalf("outcome = %+v, want the ladder adopted once the plan composes", out)
		}
		if cs := isvc.Status.Components[v1beta1.EngineComponent].Canary; cs.CurrentStep != 0 || cs.CanaryRevisionHash != hashOf(t, newRev) {
			t.Fatalf("adoption touched the record: %+v", cs)
		}
	})
	t.Run("canary.resumed", func(t *testing.T) {
		isvc := isvcFixture(refCanary(policyName))
		setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
		isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{},
		})
		held := divergedIR(oldRev, newRev)
		decoder := namedIR("llm-a-decoder", "llm-a-decoder-dddddddd", "llm-a-decoder-eeeeeeee")
		requireParked(t, pass(t, isvc, held, decoder), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)

		resumed := rejectedRecord(t)
		resumed.RolledBackRevisionHash = ""
		setEngineUnit(isvc, v1beta1.RolloutPhasePending, resumed)
		requireParked(t, pass(t, isvc, held, decoder), isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
		// The re-armed record is mid-ladder, so the open that lifts the
		// park reports Adopted and leaves the record as the executor set it.
		out := pass(t, isvc, held, decoder, canaryPolicy(policyName))
		if !out.Opened || !out.Adopted {
			t.Fatalf("outcome = %+v, want an open toward the resumed target", out)
		}
		if got := pinnedRevision(requirePinned(t, isvc).TargetRevisions, v1beta1.EngineComponent); got != hashOf(t, newRev) {
			t.Fatalf("pinned %s, want the formerly rejected revision %s", got, hashOf(t, newRev))
		}
	})
}

// unboundProviderCanary is an inline canary whose first step samples a
// metric through a provider this cluster does not bind, so the plan never
// composes and every open parks with the reason ProviderUnbound. The body
// still executes without a pin, because an inline group keeps its body in
// the live plan.
func unboundProviderCanary() v1beta1.RolloutGroup {
	body := canaryBody(10, 100)
	body.Steps[0].Analysis = &v1beta1.RolloutAnalysis{
		Interval:     metav1.Duration{Duration: time.Minute},
		FailureLimit: 1,
		Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "1"}},
	}
	body.Prometheus = &v1beta1.AnalysisPrometheus{ProviderRef: &v1beta1.MetricProviderRef{Name: "unbound"}}
	return v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: body}
}

// A parked plan settles once its unit parked for want of a stable revision.
// A canary of version 2 is half done when the operator edits its inline
// body to sample a metric through a provider the cluster does not bind and
// pushes version 3: the retarget closes the run and the open that follows
// parks on the unbound provider. The unit's record is still mid-ladder, and
// an inline body executes without a pin, so the executor still runs the
// unit: it holds at the run-lost hold but reads a rollback request before
// it, and with no retained ControllerRevision for version 1 the request
// parks the unit Failed with the reason StableRevisionMissing and version 2
// recorded as rejected. The next pass finds the member's target on that
// rejected revision, which is a hold and not work, so the park settles: no
// run opens, RolloutPlanReady reads True NoActiveRun, the pass after writes
// nothing, and the service reads RejectedSticky. A different target is work
// again: its open is attempted and parks on the unbound provider.
//
// Cells: run/Parked/canary.parked/before, run/Parked/canary.parked/after@T-parked-park
func TestAParkedPlanSettlesOnceItsUnitParkedForWantOfAStableRevision(t *testing.T) {
	isvc := isvcFixture(unboundProviderCanary())
	isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
		Outcome:         v1beta1.RolloutRunSuperseded,
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)}},
	}}
	setEngineUnit(isvc, v1beta1.RolloutPhasePaused, midLadderRecord(t))
	held := divergedIR(oldRev, newRev)
	requireParked(t, pass(t, isvc, held), isvc, v1beta1.RolloutPlanReasonProviderUnbound)

	// The executor took the rollback request and parked the unit for want
	// of a retained stable revision.
	parked := rejectedRecord(t)
	parked.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureStableRevisionMissing}
	setEngineUnit(isvc, v1beta1.RolloutPhaseFailed, parked)
	for i := 1; i <= 2; i++ {
		out := pass(t, isvc, held)
		if !emptyOutcome(out) {
			t.Fatalf("pass %d after the park: outcome = %+v, want the park settled with nothing opened", i, out)
		}
		requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
	}
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs == nil || cs.RolledBackRevisionHash != hashOf(t, newRev) || cs.Failed == nil {
		t.Fatalf("the settle touched the unit's record: %+v", cs)
	}
	requireParked(t, pass(t, isvc, divergedIR(oldRev, thirdRev)), isvc, v1beta1.RolloutPlanReasonProviderUnbound)
}

// A parked pass with nothing changed composes the plan again, parks for the
// same reason, writes nothing and emits nothing; the one-minute requeue is
// re-armed.
//
// Cells: run/Parked/ctrl.resync/before
func TestParkedResyncRewritesNothing(t *testing.T) {
	isvc := isvcFixture(refCanary(policyName))
	first, events := passWith(t, isvc, func(in *Inputs) { in.Now = time.Unix(1000, 0) }, divergedIR(oldRev, newRev))
	requireParked(t, first, isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
	if len(events) != 1 {
		t.Fatalf("the park emitted %v, want one RolloutPlanParked event", events)
	}
	before := isvc.Status.DeepCopy()
	again, events := passWith(t, isvc, func(in *Inputs) { in.Now = time.Unix(2000, 0) }, divergedIR(oldRev, newRev))
	requireParked(t, again, isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
	if len(events) != 0 {
		t.Fatalf("the same park re-emitted %v", events)
	}
	if !reflect.DeepEqual(before, &isvc.Status) {
		t.Fatalf("the same park rewrote the status:\nbefore %+v\nafter  %+v", before, isvc.Status)
	}
}

// A plan that cannot compose because its referenced policy is missing holds
// every grouped member and opens no run; the pass that finds the policy
// composes the plan and opens the run under it, so the condition reads True
// with the reason RolloutPlanReasonPinned from then on.
func TestAPlanHeldForAMissingPolicyOpensOnceThePolicyExists(t *testing.T) {
	isvc := isvcFixture(refCanary(policyName))
	first := pass(t, isvc, divergedIR(oldRev, newRev))
	if first.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v, want no run while the policy is missing", first)
	}
	if c := planReady(isvc); c == nil || c.Status != corev1.ConditionFalse || c.Reason != v1beta1.RolloutPlanReasonPolicyNotFound {
		t.Fatalf("RolloutPlanReady = %+v, want False with reason %s", c, v1beta1.RolloutPlanReasonPolicyNotFound)
	}
	second := pass(t, isvc, divergedIR(oldRev, newRev), canaryPolicy(policyName))
	if !second.Opened || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v, want the run opened once the policy exists", second)
	}
	if c := planReady(isvc); c == nil || c.Status != corev1.ConditionTrue || c.Reason != v1beta1.RolloutPlanReasonPinned {
		t.Fatalf("RolloutPlanReady = %+v, want True with reason %s", c, v1beta1.RolloutPlanReasonPinned)
	}
}

// A unit past its last step whose primary has not read Stable is still in
// flight: the last held Instance is rolling and the executor lands the
// cutover on a later pass. A run lost at that moment is adopted in place,
// so the cutover lands under an open run and the close is recorded once the
// unit reads Stable with its replica promoted: the last run on file reads
// Completed and RolloutPlanReady names it.
//
// Cells: run/NoRun/ctrl.runLost/before, run/Adopted/canary.completed/before
func TestARunLostPastTheLastStepIsAdoptedAndClosesWithTheCutover(t *testing.T) {
	isvc := isvcFixture(inlineCanary())
	setEngineUnit(isvc, v1beta1.RolloutPhasePromoting, &v1beta1.CanaryStatus{
		CanaryRevisionHash:    hashOf(t, newRev),
		StableRevisionHash:    hashOf(t, oldRev),
		CurrentStep:           2,
		ObservedTrafficWeight: 100,
	})
	ir := settledIR(newRev)

	out := pass(t, isvc, ir)
	if !out.Opened || !out.Adopted || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the lost run was not adopted around the pending cutover: %+v active=%v", out, v1beta1.RolloutRunActive(isvc))
	}
	if cs := isvc.Status.Components[v1beta1.EngineComponent].Canary; cs == nil || cs.CurrentStep != 2 {
		t.Fatalf("the adoption moved the unit's record: %+v", cs)
	}
	if next := pass(t, isvc, ir); next.Opened || next.StateChanged || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the adopted run did not wait for the cutover: %+v", next)
	}

	// The executor lands the cutover: the primary reads Stable.
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseStable
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	out = pass(t, isvc, ir)
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the cutover did not close the adopted run: %+v", out)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
}

// A unit found finished with no run on file, its record past the last
// step with the pre-canary identity dropped and the replica promoted, opens
// nothing: the run that presented the revision was lost after the cutover
// landed, so no close is recorded. RolloutPlanReady reads True NoActiveRun
// with no last run, and the record stands as the unit's done mark. The
// phase a later write left on it does not matter: a finished unit whose
// phase an outside writer set to Failed is still finished.
//
// Cells: run/NoRun/canary.completed/before
func TestACanaryThatCompletedWithNoRunOnFileOpensNothing(t *testing.T) {
	for name, phase := range map[string]v1beta1.RolloutPhase{"reading Stable": v1beta1.RolloutPhaseStable, "written Failed from outside": v1beta1.RolloutPhaseFailed} {
		t.Run(name, func(t *testing.T) {
			isvc := isvcFixture(inlineCanary())
			setEngineUnit(isvc, phase, &v1beta1.CanaryStatus{
				CanaryRevisionHash:    hashOf(t, newRev),
				CurrentStep:           2,
				ObservedTrafficWeight: 100,
			})
			ir := settledIR(newRev)
			for i := 0; i < 3; i++ {
				if out := pass(t, isvc, ir); out.Opened || out.Adopted || out.StateChanged || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("pass %d opened a run around a finished unit: %+v", i, out)
				}
			}
			requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			if isvc.Status.Rollout != nil && isvc.Status.Rollout.LastRun != nil {
				t.Fatalf("a run was recorded for a cutover no run presented: %+v", isvc.Status.Rollout.LastRun)
			}
			if cs := isvc.Status.Components[v1beta1.EngineComponent].Canary; cs == nil || cs.CurrentStep != 2 {
				t.Fatalf("the run layer rewrote the unit's record: %+v", cs)
			}
		})
	}
}

// An open run follows changes to the requested revisions and the rollout plan.

// Tests for a pinned run, fresh (Open) or adopted around a ladder that
// was already in flight (Adopted). From the pass after the one that pinned
// it an adopted run is judged exactly as a fresh one, so most cases run the
// same story from both starts.

// pinnedStart opens a run and returns the service with its diverged replica.
type pinnedStart func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica)

// adoptInlineCanary opens a run around a unit found short of its last step with no run on record.
func adoptInlineCanary(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	t.Helper()
	isvc, ir := isvcFixture(inlineCanary()), divergedIR(oldRev, newRev)
	setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
	if out := pass(t, isvc, ir); !out.Opened || !out.Adopted {
		t.Fatalf("fixture: %+v, want an adopted open", out)
	}
	return isvc, ir
}

var pinnedStarts = map[string]pinnedStart{"Open": openInlineCanary, "Adopted": adoptInlineCanary}

// openRefCanary pins a run over a referenced canary group, fresh or adopted.
func openRefCanary(t *testing.T, adopted bool) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	t.Helper()
	isvc, ir := isvcFixture(refCanary(policyName)), divergedIR(oldRev, newRev)
	if adopted {
		setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
	}
	if out := pass(t, isvc, ir, canaryPolicy(policyName)); !out.Opened || out.Adopted != adopted {
		t.Fatalf("fixture: %+v, want an open with adopted=%v", out, adopted)
	}
	return isvc, ir
}

func requireSameRun(t *testing.T, isvc *v1beta1.InferenceService, id string) *v1beta1.RolloutRun {
	t.Helper()
	run := requirePinned(t, isvc)
	if run.RunID != id {
		t.Fatalf("the run was re-minted: %s -> %s", id, run.RunID)
	}
	return run
}

func requireDrift(t *testing.T, isvc *v1beta1.InferenceService, status corev1.ConditionStatus, reason string) {
	t.Helper()
	if d := driftCondition(isvc); d == nil || d.Status != status || d.Reason != reason {
		t.Fatalf("RolloutPlanDrift = %+v, want %s/%s", d, status, reason)
	}
}

func hasEvent(events []string, reason string) bool {
	for _, e := range events {
		if strings.Contains(e, reason) {
			return true
		}
	}
	return false
}

// A pinned run continues on its pin through everything that does not move
// its targets or converge them: a reshaped or removed group list (drift,
// and a warning when the canary group left), a replica that disappeared, a
// ladder short of its end, a unit parked Failed, a unit re-armed by the
// resume verb, an Idle coordination group, the rollback verb (the
// executor's), and a pass with nothing changed.
//
// Cells: run/Open/spec.planEdit[groupShape]/before, run/Open/spec.planEdit[allGroupsRemoved]/before, run/Open/ir.missing/before, run/Open/canary.progress/before, run/Open/canary.failed/before, run/Open/canary.resumed/before, run/Open/coord.settled/before, run/Open/verb.rollback/before, run/Open/ctrl.resync/before, run/Adopted/spec.planEdit[inlineBody]/before, run/Adopted/spec.planEdit[groupShape]/before, run/Adopted/spec.planEdit[allGroupsRemoved]/before, run/Adopted/ir.missing/before, run/Adopted/canary.progress/before, run/Adopted/canary.failed/before, run/Adopted/canary.parked/before, run/Adopted/canary.resumed/before, run/Adopted/coord.settled/before, run/Adopted/verb.rollback/before, run/Adopted/ctrl.resync/before
func TestAPinnedRunContinuesOnItsPin(t *testing.T) {
	type story struct {
		name string
		// apply changes the service or the objects the next pass reads.
		apply func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object
		check func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string)
	}
	stories := []story{
		{
			name: "spec.planEdit[inlineBody]",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				isvc.Spec.Rollout.Groups[0].Canary = canaryBody(50, 100)
				return []runtime.Object{ir}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string) {
				requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
				if isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary.Steps[0].Traffic != 10 {
					t.Fatal("the pinned body moved with the edit")
				}
			},
		},
		{
			name: "spec.planEdit[groupShape]",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				isvc.Spec.Rollout.Groups = []v1beta1.RolloutGroup{
					inlineBlueGreen(),
					{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
				}
				return []runtime.Object{ir}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string) {
				requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
				if !hasEvent(events, EventGroupRemoved) {
					t.Fatalf("events = %v, want %s for the canary group that left the spec", events, EventGroupRemoved)
				}
				if len(isvc.Status.Rollout.ActiveRun.Plan.Groups) != 1 || isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary == nil {
					t.Fatal("the pinned plan followed the reshaped spec")
				}
			},
		},
		{
			name: "spec.planEdit[allGroupsRemoved]",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				isvc.Spec.Rollout = nil
				return []runtime.Object{ir}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string) {
				requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
				if out.RequeueAfter != shortRequeue || !hasEvent(events, EventGroupRemoved) {
					t.Fatalf("outcome = %+v events = %v, want the ten-second requeue and the removed-group warning", out, events)
				}
				if isvc.Status.Rollout.LastRun != nil {
					t.Fatal("a roll still pending closed the run")
				}
			},
		},
		{
			name: "ir.missing",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				return nil
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string) {
				if !emptyOutcome(out) || isvc.Status.Rollout.LastRun != nil {
					t.Fatalf("outcome = %+v lastRun = %+v, want the run kept with no decision", out, isvc.Status.Rollout.LastRun)
				}
			},
		},
		{
			name: "canary.progress",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				cs := midLadderRecord(t)
				cs.CurrentStep, cs.ObservedTrafficWeight = 1, 10
				setEngineUnit(isvc, v1beta1.RolloutPhasePaused, cs)
				return []runtime.Object{settledIR(newRev)}
			},
		},
		{
			name: "canary.failed",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				cs := midLadderRecord(t)
				cs.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureCapacityTimeout}
				setEngineUnit(isvc, v1beta1.RolloutPhaseFailed, cs)
				return []runtime.Object{ir}
			},
		},
		{
			name: "canary.parked",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				cs := rejectedRecord(t)
				cs.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureStableRevisionMissing}
				setEngineUnit(isvc, v1beta1.RolloutPhaseFailed, cs)
				return []runtime.Object{ir}
			},
		},
		{
			name: "canary.resumed",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				setEngineUnit(isvc, v1beta1.RolloutPhaseRollingBack, rejectedRecord(t))
				id := isvc.Status.Rollout.ActiveRun.RunID
				pass(t, isvc, ir)
				requireSameRun(t, isvc, id)
				resumed := midLadderRecord(t)
				setEngineUnit(isvc, v1beta1.RolloutPhasePending, resumed)
				return []runtime.Object{ir}
			},
		},
		{
			name: "coord.settled",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseIdle)
				return []runtime.Object{ir}
			},
		},
		{
			name: "verb.rollback",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				annotate(isvc, constants.RolloutRollbackAnnotation, "true")
				return []runtime.Object{ir}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string) {
				if isvc.Annotations[constants.RolloutRollbackAnnotation] != "true" {
					t.Fatal("the run layer consumed the rollback verb")
				}
			},
		},
		{
			name: "ctrl.resync",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) []runtime.Object {
				return []runtime.Object{ir}
			},
			check: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome, events []string) {
				if !emptyOutcome(out) || len(events) != 0 {
					t.Fatalf("outcome = %+v events = %v, want nothing", out, events)
				}
			},
		},
	}
	for startName, start := range pinnedStarts {
		for _, s := range stories {
			t.Run(startName+"/"+s.name, func(t *testing.T) {
				isvc, ir := start(t)
				pass(t, isvc, ir) // the pass after the open; an adopted run is Open from here on
				id := isvc.Status.Rollout.ActiveRun.RunID
				objects := s.apply(t, isvc, ir)
				before := isvc.Status.DeepCopy()
				out, events := passWith(t, isvc, func(in *Inputs) { in.Now = time.Unix(5000, 0) }, objects...)
				if out.Opened || out.Parked || out.StateChanged {
					t.Fatalf("outcome = %+v, want the run left on its pin", out)
				}
				requireSameRun(t, isvc, id)
				if s.check != nil {
					s.check(t, isvc, out, events)
				} else if !reflect.DeepEqual(before.Rollout.ActiveRun, isvc.Status.Rollout.ActiveRun) || isvc.Status.Rollout.LastRun != nil {
					t.Fatalf("the pin moved:\nbefore %+v\nafter  %+v", before.Rollout, isvc.Status.Rollout)
				}
			})
		}
	}
}

// A run whose groups left the spec is judged by the members it recorded, so
// it still reaches its end: Completed once its unit finishes, RolledBack
// once its unit's revert settles, and Superseded when a recorded member
// retargets. No run opens after the close, since nothing is declared.
//
// Cells: run/Open/canary.completed/before, run/Open/canary.rolledBack[settled]/before, run/Open/spec.revision[new]/before, run/Adopted/canary.completed/before, run/Adopted/canary.rolledBack[settled]/before, run/Adopted/spec.revision[new]/before
func TestARunWhoseGroupsLeftTheSpecStillCloses(t *testing.T) {
	type story struct {
		name    string
		apply   func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object
		outcome v1beta1.RolloutRunOutcome
	}
	stories := []story{
		{
			name: "canary.completed",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				cs := midLadderRecord(t)
				cs.CurrentStep, cs.ObservedTrafficWeight, cs.StableRevisionHash = 2, 100, ""
				setEngineUnit(isvc, v1beta1.RolloutPhaseStable, cs)
				return []runtime.Object{settledIR(newRev)}
			},
			outcome: v1beta1.RolloutRunCompleted,
		},
		{
			name: "canary.rolledBack[settled]",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				// Every Instance is back on the stable revision while the
				// replica's spec target still names the rejected one.
				setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			outcome: v1beta1.RolloutRunRolledBack,
		},
		{
			name: "spec.revision[new]",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				return []runtime.Object{divergedIR(oldRev, thirdRev)}
			},
			outcome: v1beta1.RolloutRunSuperseded,
		},
	}
	for startName, start := range pinnedStarts {
		for _, s := range stories {
			t.Run(startName+"/"+s.name, func(t *testing.T) {
				isvc, ir := start(t)
				pass(t, isvc, ir) // the pass after the open; an adopted run is Open from here on
				id := isvc.Status.Rollout.ActiveRun.RunID
				isvc.Spec.Rollout = nil
				pass(t, isvc, ir) // the removal is read: drift, and the roll still pending keeps the run open
				requireSameRun(t, isvc, id)
				requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
				objects := s.apply(t, isvc)
				out, events := passWith(t, isvc, nil, objects...)
				if !out.StateChanged || out.Opened || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("outcome = %+v active=%v, want the run closed and nothing opened", out, v1beta1.RolloutRunActive(isvc))
				}
				if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != s.outcome {
					t.Fatalf("lastRun = %+v, want the %s close", last, s.outcome)
				}
				if !hasEvent(events, EventRunClosed) {
					t.Fatalf("events = %v, want %s", events, EventRunClosed)
				}
				requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
				requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
				if out := pass(t, isvc, objects...); !emptyOutcome(out) || v1beta1.RolloutRunActive(isvc) {
					t.Fatalf("the pass after the close = %+v active=%v, want nothing: no group is declared", out, v1beta1.RolloutRunActive(isvc))
				}
			})
		}
	}
}

// A run whose groups left the spec before its unit ever armed closes
// Completed once every recorded member rests on the recorded revision.
//
// Cells: run/Open/ir.converged/before
func TestARunWhoseGroupsLeftTheSpecClosesOnceItsRecordedMembersConverge(t *testing.T) {
	isvc, ir := openInlineCanary(t)
	pass(t, isvc, ir)
	isvc.Spec.Rollout = nil
	pass(t, isvc, ir)
	requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
	out := pass(t, isvc, settledIR(newRev))
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the Completed close", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
}

// A referenced body that changes, stops resolving or resolves again while
// its run is pinned never parks the run: the pin keeps executing and
// RolloutPlanDrift reports the live render against the pinned one.
//
// Cells: run/Open/policy.changed/before, run/Open/policy.unresolved[notFound]/before, run/Open/policy.resolved/before, run/Adopted/policy.changed/before, run/Adopted/policy.unresolved[notFound]/before, run/Adopted/policy.resolved/before
func TestAPinnedRunReportsPolicyDriftAndKeepsExecuting(t *testing.T) {
	for _, adopted := range []bool{false, true} {
		name := "Open"
		if adopted {
			name = "Adopted"
		}
		t.Run(name, func(t *testing.T) {
			isvc, ir := openRefCanary(t, adopted)
			id := isvc.Status.Rollout.ActiveRun.RunID
			pinned := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest

			out := pass(t, isvc, ir, canaryPolicy(policyName, 50, 100))
			if !emptyOutcome(out) {
				t.Fatalf("policy.changed: outcome = %+v, want nothing", out)
			}
			requireSameRun(t, isvc, id)
			requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonPolicyNewerThanRun)

			out = pass(t, isvc, ir)
			if !emptyOutcome(out) {
				t.Fatalf("policy.unresolved: outcome = %+v, want the pin kept rather than a park", out)
			}
			requireSameRun(t, isvc, id)
			requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonPolicyNewerThanRun)
			if !strings.Contains(driftCondition(isvc).Message, "(unresolvable)") {
				t.Fatalf("drift message = %q, want the live render reported unresolvable", driftCondition(isvc).Message)
			}
			if c := planReady(isvc); c == nil || c.Status != corev1.ConditionTrue || c.Reason != v1beta1.RolloutPlanReasonPinned {
				t.Fatalf("RolloutPlanReady = %+v, want Pinned", c)
			}

			pass(t, isvc, ir, canaryPolicy(policyName))
			run := requireSameRun(t, isvc, id)
			requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
			if run.Plan.Groups[0].PortableDigest != pinned {
				t.Fatal("the pin changed across the policy's edits")
			}
		})
	}
}

// A member whose observed target lands on the revision its own unit rolled
// back is a hold, not a retarget: the retarget check skips it and the run
// continues on its pin.
//
// Cells: run/Open/spec.revision[rejected]/before, run/Adopted/spec.revision[rejected]/before
func TestATargetOnItsUnitsRejectedRevisionIsAHoldUnderAPinnedRun(t *testing.T) {
	for _, adopted := range []bool{false, true} {
		name := "Open"
		if adopted {
			name = "Adopted"
		}
		t.Run(name, func(t *testing.T) {
			isvc := concurrentCanaryISVC(t)
			if adopted {
				// Adoption reads the first canary group's unit only, so the
				// engine group goes first for its ladder to be adopted.
				groups := isvc.Spec.Rollout.Groups
				groups[0], groups[1] = groups[1], groups[0]
				setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, &v1beta1.CanaryStatus{
					CanaryRevisionHash: hashOf(t, engineNewRev), StableRevisionHash: hashOf(t, engineStableRev), CurrentStep: 0,
				})
			}
			router := namedIR("llm-a-router", routerStableRev, routerStableRev)
			engine := namedIR("llm-a-engine", engineStableRev, engineNewRev)
			out := pass(t, isvc, router, engine)
			if !out.Opened || out.Adopted != adopted {
				t.Fatalf("open = %+v, want adopted=%v", out, adopted)
			}
			id := isvc.Status.Rollout.ActiveRun.RunID

			router.Status.UpdateRevision = routerRejectedRev
			out = pass(t, isvc, router, engine)
			if out.Opened || out.StateChanged || out.Parked {
				t.Fatalf("outcome = %+v, want the run left on its pin", out)
			}
			run := requireSameRun(t, isvc, id)
			if got := pinnedRevision(run.TargetRevisions, v1beta1.RouterComponent); got != hashOf(t, routerStableRev) {
				t.Fatalf("router pinned at %s, want its stable %s", got, hashOf(t, routerStableRev))
			}
		})
	}
}

// A lifecycle partition deliberately holds mixed revisions: a run whose
// unconverged members all belong to a coordination group resting Staged
// closes Completed. The staged member stays off its target under the
// partition, and the passes after the close read a member whose rows rest
// at the shape its partition asks for as no pending work, so no run opens
// again and the record of the close stands until the spec changes.
//
// Cells: run/Open/coord.staged/before, run/Open/coord.staged/after@T-open-staged, run/Adopted/coord.staged/before, run/Adopted/coord.staged/after@T-adopted-staged
func TestAStagedGroupClosesAPinnedRun(t *testing.T) {
	t.Run("Open", func(t *testing.T) {
		isvc := isvcFixture(inlineBlueGreen())
		if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened {
			t.Fatalf("open = %+v", out)
		}
		staged := stagedIR()
		setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
		out := pass(t, isvc, staged)
		if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("outcome = %+v active=%v, want the staged rest to close the run", out, v1beta1.RolloutRunActive(isvc))
		}
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
			t.Fatalf("lastRun = %+v, want Completed", last)
		}
		requireClosedRunStands(t, isvc, staged)
	})
	t.Run("Adopted", func(t *testing.T) {
		isvc := isvcFixture(inlineCanary())
		isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{},
		})
		setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
		decoder := namedIR("llm-a-decoder", "llm-a-decoder-dddddddd", "llm-a-decoder-eeeeeeee")
		decoder.Status.Replicas, decoder.Status.UpdatedReplicas = 2, 1
		decoder.Spec.Lifecycle = stagedIR().Spec.Lifecycle
		if out := pass(t, isvc, divergedIR(oldRev, newRev), decoder); !out.Adopted {
			t.Fatalf("open = %+v, want adopted", out)
		}
		done := midLadderRecord(t)
		done.CurrentStep, done.ObservedTrafficWeight = 2, 100
		setEngineUnit(isvc, v1beta1.RolloutPhaseStable, done)
		isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{
			{Name: "1", Phase: v1beta1.CoordinationPhaseStaged, CompositePhase: string(v1beta1.CoordinationPhaseStaged)},
		}}
		out := pass(t, isvc, settledIR(newRev), decoder)
		if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("outcome = %+v active=%v, want the staged rest to close the adopted run", out, v1beta1.RolloutRunActive(isvc))
		}
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
			t.Fatalf("lastRun = %+v, want Completed", last)
		}
		requireClosedRunStands(t, isvc, settledIR(newRev), decoder)
	})
}

// requireClosedRunStands runs two passes over a service whose last run
// closed on a group resting Staged and holds the run closed: nothing opens,
// no boundary moves, and the record of the close is the same afterwards.
func requireClosedRunStands(t *testing.T, isvc *v1beta1.InferenceService, objects ...runtime.Object) {
	t.Helper()
	closed := isvc.Status.Rollout.LastRun.DeepCopy()
	for i := 1; i <= 2; i++ {
		if out := pass(t, isvc, objects...); out.Opened || out.StateChanged || out.RequeueAfter != 0 {
			t.Fatalf("pass %d after the close = %+v; want the staged member to open nothing", i, out)
		}
		requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
	}
	if !reflect.DeepEqual(closed, isvc.Status.Rollout.LastRun) {
		t.Fatalf("the record of the close moved: %+v -> %+v", closed, isvc.Status.Rollout.LastRun)
	}
}

// A repin applied to an adopted run keeps the run's identity and progress:
// the plan is replaced under the same RunID with PinnedAt advanced and the
// unit's step clamped into the new ladder. The consuming pass reads the
// annotation's latest value, so a rewrite before it runs is what applies.
//
// Cells: run/Adopted/verb.repin[matching]/before, run/Open/verb.repin[matching]/after@T-open-repin
func TestARepinOnAnAdoptedRunKeepsItsIdentity(t *testing.T) {
	isvc, ir := adoptInlineCanary(t)
	run := requirePinned(t, isvc)
	id, pinnedAt := run.RunID, run.PinnedAt
	isvc.Spec.Rollout.Groups[0].Canary = canaryBody(25, 100)
	annotate(isvc, constants.RolloutRepinAnnotation, "rp1:stale")
	annotate(isvc, constants.RolloutRepinAnnotation, "now")

	out := passAt(t, isvc, time.Unix(2000, 0), ir)
	if !out.StateChanged || out.Opened {
		t.Fatalf("outcome = %+v, want the repin applied as a boundary", out)
	}
	if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
		t.Fatal("the applied repin left its annotation")
	}
	run = requireSameRun(t, isvc, id)
	if !run.PinnedAt.After(pinnedAt.Time) || run.Plan.Groups[0].Group.Canary.Steps[0].Traffic != 25 {
		t.Fatalf("run = %+v, want the new ladder pinned with PinnedAt advanced", run)
	}
	if cs := isvc.Status.Components[v1beta1.EngineComponent].Canary; cs.CurrentStep != 0 || cs.CanaryRevisionHash != hashOf(t, newRev) {
		t.Fatalf("record = %+v, want the adopted progress kept", cs)
	}
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
}

// A pinned run, fresh or adopted, retargets the same way: a target that
// moves off the pin closes it Superseded and opens a fresh run (never an
// adoption) with the unit's ladder restarted by the bind; a revert that
// leaves Instances trailing opens the fresh run toward the restored
// revision. The pass after finds the fresh pin as it is.
//
// Cells: run/Adopted/spec.revision[new]/before, run/Adopted/spec.revision[revert]/before, run/Open/spec.revision[revert]/after@T-open-retarget, run/Adopted/spec.revision[new]/after@T-adopted-retarget, run/Adopted/spec.revision[revert]/after@T-adopted-retarget
func TestAPinnedRunRetargetsAndTheNextPassFindsTheFreshPin(t *testing.T) {
	moves := map[string]func(t *testing.T) (*v1beta1.InferenceReplica, string){
		"new": func(t *testing.T) (*v1beta1.InferenceReplica, string) {
			return divergedIR(oldRev, thirdRev), hashOf(t, thirdRev)
		},
		"revert": func(t *testing.T) (*v1beta1.InferenceReplica, string) {
			return irPublished(t, oldRev, oldRev, []workloadtypes.InstanceStatus{rowOn(0, oldRev), rowOn(1, newRev)}), hashOf(t, oldRev)
		},
	}
	for startName, start := range pinnedStarts {
		for moveName, move := range moves {
			t.Run(startName+"/"+moveName, func(t *testing.T) {
				isvc, _ := start(t)
				id := isvc.Status.Rollout.ActiveRun.RunID
				ir, want := move(t)
				out := pass(t, isvc, ir)
				if !out.Opened || out.Adopted {
					t.Fatalf("outcome = %+v, want a fresh open", out)
				}
				run := requirePinned(t, isvc)
				if run.RunID == id || pinnedRevision(run.TargetRevisions, v1beta1.EngineComponent) != want {
					t.Fatalf("run = %+v, want a new run at %s", run, want)
				}
				if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
					t.Fatalf("lastRun = %+v, want Superseded", last)
				}
				fresh := run.RunID
				if out := pass(t, isvc, ir); out.Opened || out.StateChanged {
					t.Fatalf("the pass after the retarget = %+v, want the fresh pin found", out)
				}
				requireSameRun(t, isvc, fresh)
			})
		}
	}
}

// An adopted canary run closes Completed only once its unit is done and
// reads Stable with nothing trailing: a converged replica under a ladder
// still short of its end keeps the run pinned, trailing Instances keep it
// pinned past the done sentinel, and a replica whose status trails its spec
// defers the judgement for ten seconds. After the close a pass finds the
// record and opens nothing.
//
// Cells: run/Adopted/ir.converged/before, run/Adopted/ir.converged/after@T-adopted-complete, run/Adopted/ir.straggling/before, run/Adopted/ir.stale/before, run/Adopted/canary.completed/after@T-adopted-canary-complete
func TestAnAdoptedRunClosesOnceItsUnitIsDone(t *testing.T) {
	isvc, _ := adoptInlineCanary(t)
	id := isvc.Status.Rollout.ActiveRun.RunID

	if out := pass(t, isvc, settledIR(newRev)); out.StateChanged {
		t.Fatalf("ir.converged under a canary mid-flight closed the run: %+v", out)
	}
	requireSameRun(t, isvc, id)

	done := midLadderRecord(t)
	done.CurrentStep, done.ObservedTrafficWeight = 2, 100
	setEngineUnit(isvc, v1beta1.RolloutPhaseStable, done)
	if out := pass(t, isvc, stragglingIR(newRev)); out.StateChanged {
		t.Fatalf("ir.straggling past the done sentinel closed the run: %+v", out)
	}
	requireSameRun(t, isvc, id)

	stale := settledIR(newRev)
	stale.Status.ObservedGeneration = 0
	before := isvc.Status.DeepCopy()
	if out := passAt(t, isvc, time.Unix(5000, 0), stale); out.RequeueAfter != shortRequeue || out.StateChanged || !reflect.DeepEqual(before, &isvc.Status) {
		t.Fatalf("ir.stale: outcome = %+v, want a ten-second wait with nothing written", out)
	}

	out := pass(t, isvc, settledIR(newRev))
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the Completed close", out, v1beta1.RolloutRunActive(isvc))
	}
	last := isvc.Status.Rollout.LastRun
	if last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	if out := pass(t, isvc, settledIR(newRev)); out.Opened || !reflect.DeepEqual(last, isvc.Status.Rollout.LastRun) {
		t.Fatalf("the pass after the close reopened or rewrote the record: %+v %+v", out, isvc.Status.Rollout.LastRun)
	}
	requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
}

// A closed run stays closed: the pass after a Completed close (by
// convergence or by the unit's completion) or a RolledBack close finds the
// record, opens nothing and leaves it untouched.
//
// Cells: run/Open/ir.converged/after@T-open-complete, run/Open/canary.completed/after@T-open-canary-complete, run/Open/canary.rolledBack[settled]/after@T-open-rolledback
func TestAClosedRunStaysClosedOnTheNextPass(t *testing.T) {
	cases := map[string]func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object){
		"ir.converged": func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
			isvc := isvcFixture(inlineBlueGreen())
			pass(t, isvc, divergedIR(oldRev, newRev))
			return isvc, []runtime.Object{settledIR(newRev)}
		},
		"canary.completed": func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
			isvc, _ := openInlineCanary(t)
			done := midLadderRecord(t)
			done.CurrentStep, done.ObservedTrafficWeight = 2, 100
			setEngineUnit(isvc, v1beta1.RolloutPhaseStable, done)
			return isvc, []runtime.Object{settledIR(newRev)}
		},
		"canary.rolledBack[settled]": func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
			isvc, _ := openInlineCanary(t)
			setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
			return isvc, []runtime.Object{divergedIR(oldRev, newRev)}
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			isvc, objects := setup(t)
			if out := pass(t, isvc, objects...); !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("close = %+v active=%v", out, v1beta1.RolloutRunActive(isvc))
			}
			last := isvc.Status.Rollout.LastRun.DeepCopy()
			for i := 0; i < 2; i++ {
				if out := pass(t, isvc, objects...); out.Opened || out.StateChanged || !reflect.DeepEqual(last, isvc.Status.Rollout.LastRun) {
					t.Fatalf("pass %d after the close = %+v, lastRun %+v", i, out, isvc.Status.Rollout.LastRun)
				}
			}
			requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
		})
	}
}

// A run that records no stable revision for a member, a decoder created in
// the same change that put it in the canary group, closes RolledBack when the
// unit's revert settles like any other, and the close writes nothing on the
// member: it leaves the open run with its record as the dispatch left it.
// The dispatch records such a member on the revision its replica settled on
// while the unit rests on the rejection, in the pass the revert completes,
// so a member whose replica settled by then leaves the run recorded; one
// whose replica has not settled leaves it with no rolled-out revision and
// is recorded once it does. Either way the closed run's record carries the
// member with no stable revision.
//
// Cells: revision/Pinned/NoStable/run.close[rolledBack]/before, revision/Pinned/NoStable/run.close[rolledBack]/after@T-nostable-close-rolledback
func TestARolledBackCloseKeepsAStableLessMembersRecordAsTheDispatchLeftIt(t *testing.T) {
	const decoderRev = "llm-a-decoder-dddddddd"
	const decoderRecord = "llm-a-decoder-rev-dddddddd"
	for name, recorded := range map[string]bool{"recorded before the close": true, "not settled by the close": false} {
		t.Run(name, func(t *testing.T) {
			isvc := isvcFixture(v1beta1.RolloutGroup{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				Canary:     canaryBody(10, 100),
			})
			one := 1
			isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}}
			setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, &v1beta1.CanaryStatus{
				CanaryRevisionHash:     hashOf(t, newRev),
				StableRevisionHash:     hashOf(t, oldRev),
				RolledBackRevisionHash: hashOf(t, newRev),
			})
			want := v1beta1.ComponentStatusSpec{}
			if recorded {
				want = v1beta1.ComponentStatusSpec{LatestRolledoutRevision: decoderRecord, LatestReadyRevision: decoderRecord}
			}
			isvc.Status.Components[v1beta1.DecoderComponent] = want
			isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
				RunID: "llm-a-run",
				TargetRevisions: []v1beta1.RolloutRunTarget{
					{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
					{Component: v1beta1.DecoderComponent, Revision: hashOf(t, decoderRev)},
				},
				Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: isvc.Spec.Rollout.Groups[0]}}},
			}}
			engine := namedIR("llm-a-engine", oldRev, newRev)
			decoder := namedIR("llm-a-decoder", decoderRev, decoderRev)
			decoder.Status.Replicas, decoder.Status.UpdatedReplicas = 1, 1

			out := pass(t, isvc, engine, decoder)
			if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("the settled revert did not close the run: %+v", out)
			}
			last := isvc.Status.Rollout.LastRun
			if last == nil || last.Outcome != v1beta1.RolloutRunRolledBack {
				t.Fatalf("lastRun = %+v, want RolledBack", last)
			}
			if got := pinnedRevision(last.TargetRevisions, v1beta1.DecoderComponent); got != hashOf(t, decoderRev) {
				t.Fatalf("the record names the decoder at %q, want its only revision %s", got, hashOf(t, decoderRev))
			}
			for _, target := range last.TargetRevisions {
				if target.Component == v1beta1.DecoderComponent && target.StableRevision != "" {
					t.Fatalf("the record gave the decoder a stable revision it never had: %+v", target)
				}
			}
			if rec := isvc.Status.Components[v1beta1.DecoderComponent]; !reflect.DeepEqual(rec, want) {
				t.Fatalf("the close moved the stable-less member's record: %+v, want %+v", rec, want)
			}
			// The pass after the close finds the hold and the record as they are.
			if next := pass(t, isvc, engine, decoder); next.Opened || next.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("the pass after the close reopened: %+v", next)
			}
			if rec := isvc.Status.Components[v1beta1.DecoderComponent]; !reflect.DeepEqual(rec, want) {
				t.Fatalf("the pass after the close moved the member's record: %+v, want %+v", rec, want)
			}
		})
	}
}

// modesWith is the deployment-mode map the controller resolves for a pass:
// the engine and the decoder in the OMENative mode, except the Components
// named as left, which run as RawDeployment.
func modesWith(left ...v1beta1.ComponentType) map[v1beta1.ComponentType]constants.DeploymentModeType {
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.DecoderComponent: constants.OMENative,
	}
	for _, c := range left {
		modes[c] = constants.RawDeployment
	}
	return modes
}

// passUnderModes is a pass that reads the given deployment modes.
func passUnderModes(t *testing.T, isvc *v1beta1.InferenceService, modes map[v1beta1.ComponentType]constants.DeploymentModeType, objects ...runtime.Object) (Outcome, []string) {
	t.Helper()
	return passWith(t, isvc, func(in *Inputs) { in.ComponentDeploymentModes = modes }, objects...)
}

// withDecoder declares a decoder beside the fixture's engine.
func withDecoder(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	one := 1
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}}
	return isvc
}

const decoderCurrentRev, decoderTargetRev = "llm-a-decoder-dddddddd", "llm-a-decoder-eeeeeeee"

// pairStart opens a run over an engine and a decoder in one group, both
// diverged: fresh over a blueGreen group, or adopted around the engine's
// canary record short of its last step.
type pairStart func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica, *v1beta1.InferenceReplica)

var pairStarts = map[string]pairStart{
	"Open": func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica, *v1beta1.InferenceReplica) {
		t.Helper()
		isvc := withDecoder(isvcFixture(v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}}))
		engine, decoder := divergedIR(oldRev, newRev), divergedDecoderIR()
		if out := pass(t, isvc, engine, decoder); !out.Opened || out.Adopted {
			t.Fatalf("fixture: %+v, want a fresh open", out)
		}
		return isvc, engine, decoder
	},
	"Adopted": func(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica, *v1beta1.InferenceReplica) {
		t.Helper()
		isvc := withDecoder(isvcFixture(v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}, Canary: canaryBody(10, 100)}))
		setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
		engine, decoder := divergedIR(oldRev, newRev), divergedDecoderIR()
		if out := pass(t, isvc, engine, decoder); !out.Opened || !out.Adopted {
			t.Fatalf("fixture: %+v, want an adopted open", out)
		}
		return isvc, engine, decoder
	},
}

// divergedDecoderIR is the decoder's replica with its target moved off its
// current revision and nothing rolled yet.
func divergedDecoderIR() *v1beta1.InferenceReplica {
	ir := namedIR("llm-a-decoder", decoderCurrentRev, decoderTargetRev)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 0
	return ir
}

// settledDecoderIR is the decoder's replica resting on one revision.
func settledDecoderIR(rev string) *v1beta1.InferenceReplica {
	ir := namedIR("llm-a-decoder", rev, rev)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 2
	return ir
}

// engineConverged is the engine's replica settled on newRev; under a canary
// start the unit's record reads done and the phase Stable, as the executor
// leaves them once the cutover lands.
func engineConverged(t *testing.T, isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
	t.Helper()
	if cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent); cs != nil {
		cs.CurrentStep = 2
		setEngineUnit(isvc, v1beta1.RolloutPhaseStable, cs)
	}
	return settledIR(newRev)
}

// requireClosed checks that no run is open and the last run closed with
// the outcome.
func requireClosed(t *testing.T, isvc *v1beta1.InferenceService, outcome v1beta1.RolloutRunOutcome) *v1beta1.RolloutRunRecord {
	t.Helper()
	if v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("a run is still open: %+v", isvc.Status.Rollout.ActiveRun)
	}
	last := isvc.Status.Rollout.LastRun
	if last == nil || last.Outcome != outcome {
		t.Fatalf("lastRun = %+v, want %s", last, outcome)
	}
	return last
}

// A run whose only recorded member leaves the OMENative mode closes. The
// engine rolls to version 2 under a run; the operator switches the engine
// to another deployment mode and, as admission requires of a member that
// is not OMENative, takes it out of the rollout group in the same write,
// putting a decoder group in its place. Nothing of the engine can retarget
// or converge again: the cleanup deletes its replica. So the run layer
// reads the engine as departed from the deployment modes resolved for the
// pass and closes the run as replaced on that pass, ahead of the cleanup
// and without reading the engine's replica. The record's shape under the
// run does not change the reading: a stable the history carries, no
// stable, and a stable the history does not carry close the same way, as
// does a run adopted around the engine's canary. The next pass finds
// nothing to roll, and the decoder's own push then opens the decoder
// group's run.
//
// Cells: run/Open/spec.modeSwitch[lastMember]/before, run/Adopted/spec.modeSwitch[lastMember]/before, revision/Pinned/Stable/write.modeSwitch/before, revision/Pinned/NoStable/write.modeSwitch/before, revision/Pinned/Disagrees/write.modeSwitch/before
func TestARunClosesOnceItsOnlyMemberLeftTheMode(t *testing.T) {
	const unretainedRev = "llm-a-engine-0badc0de"
	firstRollout := func() *v1beta1.InferenceReplica {
		ir := irFixture("", newRev)
		ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 0
		return ir
	}
	shapes := []struct {
		name    string
		group   v1beta1.RolloutGroup
		open    func(isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica
		stable  string
		adopted bool
	}{
		{
			name:   "Open/a stable the history carries",
			group:  inlineBlueGreen(),
			open:   func(*v1beta1.InferenceService) *v1beta1.InferenceReplica { return divergedIR(oldRev, newRev) },
			stable: hashOf(t, oldRev),
		},
		{
			// The engine's first rollout: no current revision and nothing on record.
			name:   "Open/no stable",
			group:  inlineBlueGreen(),
			open:   func(*v1beta1.InferenceService) *v1beta1.InferenceReplica { return firstRollout() },
			stable: "",
		},
		{
			// No current revision; the record names a hash no ControllerRevision carries.
			name:  "Open/a stable the history does not carry",
			group: inlineBlueGreen(),
			open: func(isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
					v1beta1.EngineComponent: {LatestRolledoutRevision: unretainedRev},
				}
				return firstRollout()
			},
			stable: hashOf(t, unretainedRev),
		},
		{
			name:  "Adopted",
			group: inlineCanary(),
			open: func(isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
				setEngineUnit(isvc, v1beta1.RolloutPhaseCanarying, midLadderRecord(t))
				return divergedIR(oldRev, newRev)
			},
			stable:  hashOf(t, oldRev),
			adopted: true,
		},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			isvc := withDecoder(isvcFixture(shape.group))
			engine := shape.open(isvc)
			if out := pass(t, isvc, engine); !out.Opened || out.Adopted != shape.adopted {
				t.Fatalf("fixture: %+v, want an open with adopted=%v", out, shape.adopted)
			}
			id := requirePinned(t, isvc).RunID
			if got := pinnedTargetFor(t, requirePinned(t, isvc), v1beta1.EngineComponent); got.Revision != hashOf(t, newRev) || got.StableRevision != shape.stable {
				t.Fatalf("fixture recorded %+v, want %s over stable %q", got, hashOf(t, newRev), shape.stable)
			}
			// The engine leaves the mode: taken out of the rollout group, a
			// decoder group in its place. The run layer runs ahead of the
			// cleanup, so the engine's replica and status are still there.
			isvc.Spec.Rollout.Groups = []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}}}
			decoder := settledDecoderIR(decoderCurrentRev)
			out, events := passUnderModes(t, isvc, modesWith(v1beta1.EngineComponent), engine, decoder)
			if !out.StateChanged || out.Opened || out.Parked {
				t.Fatalf("the switch pass: outcome = %+v, want the run closed", out)
			}
			last := requireClosed(t, isvc, v1beta1.RolloutRunSuperseded)
			if got := pinnedRevision(last.TargetRevisions, v1beta1.EngineComponent); got != hashOf(t, newRev) {
				t.Fatalf("the record names the engine at %q, want %s", got, hashOf(t, newRev))
			}
			requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
			requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
			if !hasEvent(events, EventRunClosed) || !hasEvent(events, "left the OMENative mode") {
				t.Fatalf("events = %v, want the close naming the engine that left the mode", events)
			}
			// The cleanup deletes the engine's replica and clears its status.
			if isvc.Status.Components == nil {
				isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
			}
			isvc.Status.Components[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{}
			// The pass after the close finds nothing to roll: the decoder's
			// pair agrees and no record is left to adopt.
			if out, _ := passUnderModes(t, isvc, modesWith(v1beta1.EngineComponent), decoder); !emptyOutcome(out) || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("the pass after the close: outcome = %+v, want nothing opened", out)
			}
			if id == "" || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunSuperseded {
				t.Fatalf("the close was rewritten: %+v", isvc.Status.Rollout.LastRun)
			}
			// The decoder's push opens the decoder group's own run.
			if out, _ := passUnderModes(t, isvc, modesWith(v1beta1.EngineComponent), divergedDecoderIR()); !out.Opened {
				t.Fatalf("the decoder's push: outcome = %+v, want a run opened for the decoder", out)
			}
			run := requirePinned(t, isvc)
			if run.RunID == id || len(run.TargetRevisions) != 1 {
				t.Fatalf("the fresh run = %+v, want a new run over the decoder alone", run)
			}
			if got := pinnedTargetFor(t, run, v1beta1.DecoderComponent); got.Revision != hashOf(t, decoderTargetRev) || got.StableRevision != hashOf(t, decoderCurrentRev) {
				t.Fatalf("the fresh run records %+v, want the decoder at %s over %s", got, hashOf(t, decoderTargetRev), hashOf(t, decoderCurrentRev))
			}
		})
	}
}

// A run with two recorded members is decided on the one that stays in the
// mode. The engine and the decoder roll to version 2 in one group; the
// operator switches the decoder to another deployment mode and takes it
// out of the group. The run stays open under drift, since the group lost a
// member, and the decoder is read neither for freshness nor for the close:
// its replica, still being deleted with a projection generation behind the
// service, holds no pass. Once the engine converges the run closes
// Completed.
//
// Cells: run/Open/spec.modeSwitch[otherMembersRemain]/before, run/Adopted/spec.modeSwitch[otherMembersRemain]/before
func TestARunIsDecidedOnTheMembersThatStayedInTheMode(t *testing.T) {
	for name, start := range pairStarts {
		t.Run(name, func(t *testing.T) {
			isvc, engine, decoder := start(t)
			id := requirePinned(t, isvc).RunID
			isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
			isvc.Generation = 3
			decoder.Annotations = map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: "2"}
			out, _ := passUnderModes(t, isvc, modesWith(v1beta1.DecoderComponent), engine, decoder)
			if out.StateChanged || out.Opened || out.RequeueAfter != 0 {
				t.Fatalf("the switch pass: outcome = %+v, want the run kept with no wait on the decoder", out)
			}
			requireSameRun(t, isvc, id)
			requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
			// The engine converges; the decoder is not waited on.
			out, _ = passUnderModes(t, isvc, modesWith(v1beta1.DecoderComponent), engineConverged(t, isvc), decoder)
			if !out.StateChanged || out.Opened {
				t.Fatalf("the engine's convergence: outcome = %+v, want the run closed", out)
			}
			requireClosed(t, isvc, v1beta1.RolloutRunCompleted)
		})
	}
}

// A group whose members change under an unchanged progression body is
// drift, and a plan reread takes it. The engine and the decoder roll to
// version 2 in one group; the operator takes the decoder out of the group,
// both still OMENative. The digests cover the bodies alone, so the drift
// reads the members: RolloutPlanDrift names the members before and after.
// A plan reread replaces the plan under the same run with the members the
// spec names now, and the decoder, in no recorded group any more, is no
// longer read: the run closes Completed once the engine converges, and the
// decoder's divergence, in no group, opens nothing.
//
// Cells: run/Open/spec.planEdit[membersChanged]/before, run/Adopted/spec.planEdit[membersChanged]/before, run/RepinPending/verb.repin[matching]/before
func TestAMemberSwapUnderAnUnchangedBodyIsDriftAndAPlanRereadTakesIt(t *testing.T) {
	for name, start := range pairStarts {
		t.Run(name, func(t *testing.T) {
			isvc, engine, decoder := start(t)
			run := requirePinned(t, isvc)
			id, recordedAt, oldDigest := run.RunID, run.PinnedAt, run.Plan.Groups[0].PortableDigest
			isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
			out, _ := passUnderModes(t, isvc, modesWith(), engine, decoder)
			if out.StateChanged || out.Opened {
				t.Fatalf("the swap: outcome = %+v, want the run kept under drift", out)
			}
			requireSameRun(t, isvc, id)
			requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
			if msg := driftCondition(isvc).Message; !strings.Contains(msg, "members changed from [engine, decoder] to [engine]") {
				t.Fatalf("drift message = %q, want the members before and after", msg)
			}
			// A plan reread takes the swap: the plan is replaced under the same run.
			annotate(isvc, constants.RolloutRepinAnnotation, "now")
			out, events := passWith(t, isvc, func(in *Inputs) {
				in.Now = time.Unix(2000, 0)
				in.ComponentDeploymentModes = modesWith()
			}, engine, decoder)
			if !out.StateChanged || out.Opened {
				t.Fatalf("the plan reread: outcome = %+v, want the plan replaced", out)
			}
			if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
				t.Fatal("the plan reread left its annotation")
			}
			run = requireSameRun(t, isvc, id)
			if !run.PinnedAt.After(recordedAt.Time) || run.Plan.Groups[0].PortableDigest != oldDigest || !sameMembers(run.Plan.Groups[0].Group.Components, []v1beta1.ComponentType{v1beta1.EngineComponent}) {
				t.Fatalf("run = %+v, want the same body recorded again over the engine alone", run)
			}
			if !hasEvent(events, EventPlanRepinned) || !hasEvent(events, "members are now groups[0]=[engine]") {
				t.Fatalf("events = %v, want the plan reread naming the members", events)
			}
			if out, _ := passUnderModes(t, isvc, modesWith(), engine, decoder); out.StateChanged || out.Opened {
				t.Fatalf("the pass after the plan reread: outcome = %+v, want the run kept", out)
			}
			requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
			// The engine converges: the decoder, in no recorded group, is not waited on.
			out, _ = passUnderModes(t, isvc, modesWith(), engineConverged(t, isvc), decoder)
			if !out.StateChanged || out.Opened {
				t.Fatalf("the engine's convergence: outcome = %+v, want the run closed", out)
			}
			requireClosed(t, isvc, v1beta1.RolloutRunCompleted)
			// The decoder diverges in no group: nothing opens for it.
			if out, _ := passUnderModes(t, isvc, modesWith(), settledIR(newRev), decoder); out.Opened || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("the pass after the close: outcome = %+v, want nothing opened for an ungrouped decoder", out)
			}
		})
	}
}

// A referenced policy whose body changes while its run is open changes
// nothing about the run: the same run id, the recorded body executing, and
// the drift condition naming the newer policy until the next open composes
// it.
//
// Cells: run/Open/policy.changed/before
func TestAnOpenRunKeepsItsRecordedPlanWhenThePolicyBodyChanges(t *testing.T) {
	isvc, ir := openRefCanary(t, false)
	id := isvc.Status.Rollout.ActiveRun.RunID
	out := pass(t, isvc, ir, canaryPolicy(policyName, 50, 100))
	if !emptyOutcome(out) {
		t.Fatalf("outcome = %+v, want nothing after a policy body change", out)
	}
	requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonPolicyNewerThanRun)
}

// A close that opens nothing is a run boundary like any other: the pass
// reports the state change, so the controller writes the close before
// anything fallible runs, and the close event says what follows it. Two
// engines in a blueGreen group: version 2 is pushed and the run opens;
// before any pod moved the template returns to version 1, so the target is
// back on the revision every Instance runs with nothing trailing. The run
// closes as replaced, the event says nothing diverges and no run opens, the
// plan conditions read NoActiveRun and InSync, and the next pass finds the
// record and decides nothing. A retarget whose plan no longer composes
// closes the same way: the outcome reports the boundary beside the hold,
// and the event says the plan for the new target does not compose.
//
// Cells: run/Open/spec.revision[revert]/before, run/Open/spec.revision[revert]/after@T-open-revert-settle, run/Open/spec.revision[new]/before
func TestACloseWithNoFreshRunReportsItsBoundary(t *testing.T) {
	t.Run("a revert with nothing trailing", func(t *testing.T) {
		isvc := isvcFixture(inlineBlueGreen())
		if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened {
			t.Fatalf("fixture: %+v, want an open", out)
		}
		id := isvc.Status.Rollout.ActiveRun.RunID
		out, events := passWith(t, isvc, nil, settledIR(oldRev))
		if !out.StateChanged || out.Opened || out.Parked || out.RequeueAfter != 0 {
			t.Fatalf("outcome = %+v, want the close reported as a state change and nothing else", out)
		}
		requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
			t.Fatalf("lastRun = %+v, want Superseded", last)
		}
		if d := driftCondition(isvc); d == nil || d.Status != corev1.ConditionFalse {
			t.Fatalf("RolloutPlanDrift = %+v, want False", d)
		}
		if len(events) != 1 || !strings.Contains(events[0], EventRunClosed+" run "+id+" ") || !strings.Contains(events[0], "; nothing diverges, so no run opens") {
			t.Fatalf("events = %q, want one close event naming the run and saying nothing diverges and no run opens", events)
		}
		if again := pass(t, isvc, settledIR(oldRev)); !emptyOutcome(again) {
			t.Fatalf("the pass after the close = %+v, want nothing decided", again)
		}
	})
	t.Run("a retarget whose plan does not compose", func(t *testing.T) {
		isvc := isvcFixture(refBlueGreen(policyName))
		if out := pass(t, isvc, divergedIR(oldRev, newRev), blueGreenPolicy(policyName)); !out.Opened {
			t.Fatalf("fixture: %+v, want an open", out)
		}
		id := isvc.Status.Rollout.ActiveRun.RunID
		out, events := passWith(t, isvc, nil, divergedIR(oldRev, thirdRev))
		if !out.StateChanged || out.Opened {
			t.Fatalf("outcome = %+v, want the close reported as a state change beside the hold", out)
		}
		requireParked(t, out, isvc, v1beta1.RolloutPlanReasonPolicyNotFound)
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
			t.Fatalf("lastRun = %+v, want Superseded", last)
		}
		if len(events) != 2 || !strings.Contains(events[0], EventRunClosed+" run "+id+" ") || !strings.Contains(events[0], "; the plan for the new target does not compose, so no run opens") || !strings.Contains(events[1], EventPlanParked) {
			t.Fatalf("events = %q, want the close naming the run and saying the plan for the new target does not compose, then the hold", events)
		}
	})
}

// A push reverted before any Instance moved ends with its run. Two engines
// under an inline canary: version 2 is pushed, the run opens and the unit's
// record is written at step 0 toward it. The template returns to version 1
// while every Instance still runs it. The run closes with nothing to roll
// and no fresh run opens: the record, written for a target no member has
// any more, is not a roll in flight, so it neither keeps the run nor opens
// another, and the executor ends it on the same pass. The same record found
// with no run on file opens nothing either. A record toward the revision
// the member still targets is in flight and is taken over.
//
// Cells: run/Open/spec.revision[revert]/before, run/Open/spec.revision[revert]/after@T-open-revert-settle, run/NoRun/ctrl.runLost/before, run/Closed/ctrl.runLost/before
func TestARevertBeforeAnyInstanceMovedOpensNoRunOverItsRecord(t *testing.T) {
	recordToward := func(t *testing.T, targetID string) *v1beta1.CanaryStatus {
		t.Helper()
		return &v1beta1.CanaryStatus{TargetID: targetID, CanaryRevisionHash: hashOf(t, newRev), StableRevisionHash: hashOf(t, oldRev)}
	}
	t.Run("under the run it closes", func(t *testing.T) {
		isvc, _ := openInlineCanary(t)
		recorded := isvc.Status.Rollout.ActiveRun.TargetRevisions
		id := rollout.CanaryTargetID([]v1beta1.ComponentType{v1beta1.EngineComponent}, func(c v1beta1.ComponentType) string { return pinnedRevision(recorded, c) })
		setEngineUnit(isvc, v1beta1.RolloutPhasePending, recordToward(t, id))
		out := pass(t, isvc, settledIR(oldRev))
		if !out.StateChanged || out.Opened {
			t.Fatalf("outcome = %+v, want the close with no fresh run", out)
		}
		requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
		if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
			t.Fatalf("lastRun = %+v, want the closed run", last)
		}
	})
	t.Run("with no run on file", func(t *testing.T) {
		isvc := isvcFixture(inlineCanary())
		setEngineUnit(isvc, v1beta1.RolloutPhasePending, recordToward(t, ""))
		if out := pass(t, isvc, settledIR(oldRev)); !emptyOutcome(out) || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("outcome = %+v, want nothing opened over a record toward a target the member no longer has", out)
		}
		requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
	})
	t.Run("a record toward the target the member still has is taken over", func(t *testing.T) {
		isvc := isvcFixture(inlineCanary())
		setEngineUnit(isvc, v1beta1.RolloutPhasePending, recordToward(t, ""))
		if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened || !out.Adopted {
			t.Fatalf("outcome = %+v, want the in-flight record taken over", out)
		}
	})
}

// sequentialChainISVC is a Sequential roll written as two single-member
// groups with no progression body, the decoder before the engine. Each
// group resolves to the default blueGreen when a run opens.
func sequentialChainISVC() *v1beta1.InferenceService {
	isvc := isvcFixture(v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}})
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
	})
	return isvc
}

// sequentialChainReplicas are the chain's two replicas, both pushed to a
// new revision with no Instance rolled yet.
func sequentialChainReplicas() []runtime.Object {
	return []runtime.Object{decoderIR(decoderRev, decoderNewRev, 2, 0), divergedIR(oldRev, newRev)}
}

// askPlanReread runs one pass with the plan reread asked for and checks
// that the pass consumed the request.
func askPlanReread(t *testing.T, isvc *v1beta1.InferenceService, objects ...runtime.Object) Outcome {
	t.Helper()
	key := constants.RolloutRepinAnnotation
	annotate(isvc, key, "now")
	out := passAt(t, isvc, time.Unix(2000, 0), objects...)
	if _, still := isvc.Annotations[key]; still {
		t.Fatal("the reread request was not consumed")
	}
	return out
}

// A Sequential roll written as single-member groups with no progression
// body: two decoders then two engines, version 2 pushed on both. The run
// opens on the first pass, and every pass after reads the plan InSync
// while nothing is edited: the live groups are digested as the open
// digested them, each resolved to the default blueGreen, so the two
// digests agree and the condition names no edit nobody made. A plan
// reread asked for with nothing edited is pure cleanup and leaves the
// same reading.
//
// Cells: run/Open/ctrl.resync/before
func TestASequentialPlanWithNoBodiesReadsInSyncWhileNothingIsEdited(t *testing.T) {
	isvc := sequentialChainISVC()
	replicas := sequentialChainReplicas()
	if out := pass(t, isvc, replicas...); !out.Opened || out.Adopted {
		t.Fatalf("outcome = %+v, want a fresh open", out)
	}
	id := isvc.Status.Rollout.ActiveRun.RunID
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	for i := 1; i <= 3; i++ {
		if out := pass(t, isvc, replicas...); !emptyOutcome(out) {
			t.Fatalf("pass %d with nothing edited: outcome = %+v, want nothing decided", i, out)
		}
		requireSameRun(t, isvc, id)
		requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	}
	if out := askPlanReread(t, isvc, replicas...); out.StateChanged || out.Opened {
		t.Fatalf("the reread with nothing edited: outcome = %+v, want pure cleanup", out)
	}
	requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
}

// Under the same run, spelling the default out is no edit and a changed
// body is one the reread takes. The engine group gains an explicit
// blueGreen body: it resolves to the body the run recorded, so the plan
// reads InSync. The decoder group then gains a rollingUpdate body with a
// surge budget of one: the next pass reads SpecNewerThanRun with the run
// still on its recorded plan, the reread replaces the plan under the same
// run id with the new body and the drift reads InSync, and the pass after
// reads nothing new.
//
// Cells: run/Open/spec.planEdit[inlineBody]/before
func TestASequentialPlanWithNoBodiesReadsAnEditedBodyAsDriftUntilTheReread(t *testing.T) {
	isvc := sequentialChainISVC()
	replicas := sequentialChainReplicas()
	if out := pass(t, isvc, replicas...); !out.Opened {
		t.Fatalf("outcome = %+v, want a fresh open", out)
	}
	run := isvc.Status.Rollout.ActiveRun
	id, recorded := run.RunID, run.Plan.Groups[0].PortableDigest

	isvc.Spec.Rollout.Groups[1].BlueGreen = &v1beta1.GroupBlueGreen{}
	if out := pass(t, isvc, replicas...); !emptyOutcome(out) {
		t.Fatalf("the default spelled out: outcome = %+v, want nothing decided", out)
	}
	requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)

	one := intstr.FromInt32(1)
	isvc.Spec.Rollout.Groups[0].RollingUpdate = &v1beta1.GroupRollingUpdate{MaxSurge: &one}
	if out := pass(t, isvc, replicas...); !emptyOutcome(out) {
		t.Fatalf("the body edit: outcome = %+v, want the run left on its recorded plan", out)
	}
	run = requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonSpecNewerThanRun)
	if got := run.Plan.Groups[0].PortableDigest; got != recorded {
		t.Fatalf("the edit moved the recorded plan: %s -> %s", recorded, got)
	}

	if out := askPlanReread(t, isvc, replicas...); !out.StateChanged || out.Opened {
		t.Fatalf("the reread: outcome = %+v, want the plan replaced under the same run", out)
	}
	run = requireSameRun(t, isvc, id)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	if got := run.Plan.Groups[0].Group.RollingUpdate; got == nil || got.MaxSurge == nil || got.MaxSurge.IntValue() != 1 {
		t.Fatalf("the reread recorded %+v, want the rollingUpdate body with a surge budget of one", run.Plan.Groups[0].Group)
	}
	if out := pass(t, isvc, replicas...); !emptyOutcome(out) {
		t.Fatalf("the pass after the reread: outcome = %+v, want nothing decided", out)
	}
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
}

// A member still in the OMENative mode whose replica is missing keeps the
// run open: the projector recreates the replica, and only a member that
// left the mode is read as departed.
//
// Cells: run/Open/ir.missing/before
func TestAMissingReplicaOfAMemberStillInTheModeKeepsTheRunOpen(t *testing.T) {
	isvc, _ := openInlineCanary(t)
	id := requirePinned(t, isvc).RunID
	if out, _ := passUnderModes(t, isvc, modesWith()); !emptyOutcome(out) || isvc.Status.Rollout.LastRun != nil {
		t.Fatalf("outcome = %+v lastRun = %+v, want the run kept with no decision", out, isvc.Status.Rollout.LastRun)
	}
	requireSameRun(t, isvc, id)
}

// Two engines reached version 2 before version 3 was requested. The next run can roll back to version 2.
func TestAPushOverAFinishedCanaryClosesItCompletedAndOpensWithThePromotedStable(t *testing.T) {
	const thirdRev = "llm-a-engine-cccccccc"
	isvc := isvcFixture(inlineCanary())
	setEngineUnit(isvc, v1beta1.RolloutPhasePromoting, &v1beta1.CanaryStatus{
		CanaryRevisionHash:    hashOf(t, newRev),
		StableRevisionHash:    hashOf(t, oldRev),
		CurrentStep:           2,
		ObservedTrafficWeight: 100,
	})
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:           "llm-a-run",
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)}},
		Plan:            v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: isvc.Spec.Rollout.Groups[0]}}},
	}}
	ir := twoEnginesServingAtPush()

	t.Run("compact replica status", func(t *testing.T) {
		service, replica := isvc.DeepCopy(), ir.DeepCopy()
		bound := uint64(len(replica.Status.InstanceStatuses))
		columns, err := irstatus.EncodeColumns(replica.Status.InstanceStatuses, bound)
		if err != nil {
			t.Fatal(err)
		}
		encoding := v1beta1.InstanceStatusEncodingColumnarV2
		replica.Status.InstanceStatusEncoding = &encoding
		replica.Status.InstanceStatusColumns = columns
		replica.Status.InstanceStatuses = nil
		out, _ := passWith(t, service, func(in *Inputs) {
			in.Reader = irstatus.NewReader(in.Reader, irstatus.NewDecoder(bound))
		}, replica)
		if out.Opened || !out.StateChanged || service.Status.Rollout.LastRun == nil || service.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted {
			t.Fatalf("both engines serve version 2: %+v", service.Status.Rollout)
		}
	})

	short := ir.DeepCopy()
	short.Status.InstanceStatuses[0].ServingPodCount = 0
	pending := isvc.DeepCopy()
	if out := pass(t, pending, short); !out.Opened || pending.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("one serving engine out of two cannot complete the canary: %+v", pending.Status.Rollout)
	}
	other := isvc.DeepCopy()
	other.Status.Components[v1beta1.EngineComponent].Canary.TargetID = "another-target"
	if out := pass(t, other, ir.DeepCopy()); !out.Opened || other.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("a final step from another target cannot complete this run: %+v", out)
	}
	out := pass(t, isvc, ir)
	if !out.StateChanged || out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the push over the finished roll must close the run and open nothing this pass: %+v active=%v", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}

	// The executor lands the cutover in the same pass: the unit reads Stable.
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseStable
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	out = pass(t, isvc, ir)
	if !out.Opened || out.Adopted || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the next pass must open a fresh run toward the new target: %+v", out)
	}
	requireTarget(t, isvc.Status.Rollout.ActiveRun.TargetRevisions, v1beta1.EngineComponent, hashOf(t, thirdRev), hashOf(t, newRev))
}

func TestCanaryWaitsForAConcurrentReplicaScale(t *testing.T) {
	t.Run("with a template hash", func(t *testing.T) {
		checkCanaryDuringReplicaScale(t, withTemplateHash(twoEnginesServingAtPush(), "templates-3", "templates-3"))
	})
	t.Run("without a template hash", func(t *testing.T) {
		checkCanaryDuringReplicaScale(t, twoEnginesServingAtPush())
	})
}

func checkCanaryDuringReplicaScale(t *testing.T, replica *v1beta1.InferenceReplica) {
	t.Helper()
	engine := v1beta1.EngineComponent
	target := v1beta1.RolloutRunTarget{Component: engine, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)}
	isvc := finishedCanaryRun(t, inlineCanary(), engine, newRev, target)
	record := isvc.Status.Components[engine].Canary
	record.StableRevisionHash = target.StableRevision
	setEngineUnit(isvc, v1beta1.RolloutPhasePromoting, record)

	var scaled *v1beta1.InferenceReplica
	resize := editEngineAfterRead(func(ir *v1beta1.InferenceReplica) {
		one := int32(1)
		ir.Spec.Replicas = &one
		ir.Generation++
		scaled = ir.DeepCopy()
	})
	in := testInputs(t, isvc, replica)
	resize(&in)
	out, err := Reconcile(t.Context(), in)
	if scaled == nil {
		t.Fatal("the autoscaler did not change the replica")
	}
	if out.Opened {
		t.Fatalf("two engines still serve version 2, but the run closed as %s and the next run opened with %+v",
			isvc.Status.Rollout.LastRun.Outcome, requirePinned(t, isvc).TargetRevisions)
	}
	if !apierrors.IsConflict(err) || out.StateChanged || isvc.Status.Rollout.LastRun != nil {
		t.Fatalf("expected a retry with the run still open, got outcome %+v and error %v", out, err)
	}

	out = pass(t, isvc, scaled)
	if out.Opened {
		t.Fatalf("version 3 opened before the replica reported the scale from 2 engines to 1, with targets %+v",
			requirePinned(t, isvc).TargetRevisions)
	}
	if out.RequeueAfter <= 0 || out.StateChanged || isvc.Status.Rollout.LastRun != nil {
		t.Fatalf("expected the version 2 run to wait for the serving count, got %+v", out)
	}

	scaled.Status.ObservedGeneration = scaled.Generation
	scaled.Status.Replicas = 1
	scaled.Status.InstanceStatuses = scaled.Status.InstanceStatuses[:1]
	if out := pass(t, isvc, scaled); out.FinishedCanary == nil {
		t.Fatalf("one engine serves the requested one on version 2, got %+v", out)
	}
	requireClosed(t, isvc, v1beta1.RolloutRunCompleted)
	setEngineUnit(isvc, v1beta1.RolloutPhaseStable, record)
	if out := pass(t, isvc, scaled); !out.Opened {
		t.Fatalf("expected version 3 to start after the cutover, got %+v", out)
	}
	requireTarget(t, requirePinned(t, isvc).TargetRevisions, engine, hashOf(t, thirdRev), target.Revision)
}

func TestAPushAfterTheEngineCutoverWithAnIdleRouter(t *testing.T) {
	engine := v1beta1.EngineComponent
	router := v1beta1.RouterComponent
	engineGroup := inlineCanary()
	isvc := finishedCanaryRun(t, engineGroup, engine, newRev,
		v1beta1.RolloutRunTarget{Component: engine, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
		v1beta1.RolloutRunTarget{Component: router, Revision: "dddddddd", StableRevision: "dddddddd"})
	routerGroup := inlineCanary()
	routerGroup.Components = []v1beta1.ComponentType{router}
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	concurrent := v1beta1.RolloutGroupOrderingConcurrent
	isvc.Spec.Rollout.GroupOrdering = &concurrent
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, routerGroup)
	run := isvc.Status.Rollout.ActiveRun
	run.Plan.Groups = append(run.Plan.Groups, v1beta1.RolloutRunGroup{Group: routerGroup})
	engineIR := divergedIR(newRev, thirdRev)
	routerIR := updatedIR("llm-a-router", "llm-a-router-dddddddd", "llm-a-router-dddddddd", 1)

	if out := pass(t, isvc, engineIR, routerIR); out.Opened || isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("two engines finished version 2 while the router stayed on version 1: %+v", isvc.Status.Rollout)
	}
	if out := pass(t, isvc, engineIR, routerIR); !out.Opened || out.Adopted {
		t.Fatalf("expected a new run for version 3, got %+v", out)
	}
	requireTarget(t, isvc.Status.Rollout.ActiveRun.TargetRevisions, engine, hashOf(t, thirdRev), hashOf(t, newRev))
}

// A recovered run also closes as Completed when every engine has reached its recorded version.
func TestAnAdoptedRunOverAFinishedRollClosesCompletedOnAPush(t *testing.T) {
	const thirdRev = "llm-a-engine-cccccccc"
	isvc := isvcFixture(inlineCanary())
	setEngineUnit(isvc, v1beta1.RolloutPhasePromoting, &v1beta1.CanaryStatus{
		CanaryRevisionHash:    hashOf(t, newRev),
		StableRevisionHash:    hashOf(t, oldRev),
		CurrentStep:           1,
		ObservedTrafficWeight: 100,
	})
	draining := namedIR("llm-a-engine", oldRev, newRev)
	draining.Status.Replicas, draining.Status.UpdatedReplicas = 2, 1
	if out := pass(t, isvc, draining); !out.Opened || !out.Adopted {
		t.Fatalf("the unit at its last step was not adopted: %+v", out)
	}

	// The replica finishes version 2 as the next push arrives.
	cs := isvc.Status.Components[v1beta1.EngineComponent].Canary
	cs.CurrentStep = 2
	promoted := twoEnginesServingAtPush()
	out := pass(t, isvc, promoted)
	if !out.StateChanged || out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the push over the finished roll must close the adopted run and open nothing this pass: %+v active=%v", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = v1beta1.RolloutPhaseStable
	isvc.Status.Components[v1beta1.EngineComponent] = engine
	if out := pass(t, isvc, promoted); !out.Opened || out.Adopted {
		t.Fatalf("the next pass must open a fresh run toward the new target: %+v", out)
	}
	requireTarget(t, isvc.Status.Rollout.ActiveRun.TargetRevisions, v1beta1.EngineComponent, hashOf(t, thirdRev), hashOf(t, newRev))
}

func twoEnginesServingAtPush() *v1beta1.InferenceReplica {
	ir := divergedIR(newRev, thirdRev)
	desired := ir.Status.Replicas
	ir.Spec.Replicas = &desired
	for i := int32(0); i < desired; i++ {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: newRev,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1,
		})
	}
	return ir
}

// A request to read the plan again can update an active run.

// Tests for RepinPending: a run is pinned and the repin annotation is
// present. The pass consumes the verb before it reads replica freshness,
// retargets or closes, so everything else waits one pass.

// The repin verb is consumed first and the pass returns: whatever else the
// pass could have judged (a moved target, a converged, trailing, stale or
// missing replica, a unit that finished, rolled back, failed, parked or was
// re-armed, a staged or idle group, a rollback verb) is judged on the pass
// after, against the repinned plan.
//
// Cells: run/RepinPending/spec.revision[new]/before, run/RepinPending/spec.planEdit[inlineBody]/before, run/RepinPending/ir.stale/before, run/RepinPending/ir.missing/before, run/RepinPending/ir.converged/before, run/RepinPending/ir.straggling/before, run/RepinPending/canary.rolledBack[settled]/before, run/RepinPending/canary.failed/before, run/RepinPending/canary.parked/before, run/RepinPending/canary.resumed/before, run/RepinPending/coord.staged/before, run/RepinPending/coord.settled/before, run/RepinPending/verb.rollback/before, run/RepinPending/ctrl.resync/before
func TestTheRepinVerbIsConsumedBeforeTheRunIsJudged(t *testing.T) {
	type story struct {
		name string
		// canary selects the inline canary start; otherwise a blueGreen run
		// whose group is edited to a rolling update.
		canary bool
		apply  func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object
		// modes is the deployment modes the pass after the plan reread reads; nil
		// reads every member as OMENative.
		modes map[v1beta1.ComponentType]constants.DeploymentModeType
		// after is what the pass after the repin does.
		after func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome)
	}
	stillPinned := func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
		t.Helper()
		if out.StateChanged || out.Opened || !v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("pass after the repin = %+v active=%v, want the run kept", out, v1beta1.RolloutRunActive(isvc))
		}
	}
	closes := func(outcome v1beta1.RolloutRunOutcome) func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
		return func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
			t.Helper()
			if !out.StateChanged || v1beta1.RolloutRunActive(isvc) || isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != outcome {
				t.Fatalf("pass after the repin = %+v rollout=%+v, want the %s close", out, isvc.Status.Rollout, outcome)
			}
		}
	}
	stories := []story{
		{
			name: "spec.revision", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				return []runtime.Object{divergedIR(oldRev, thirdRev)}
			},
			after: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
				if !out.Opened || isvc.Status.Rollout.LastRun == nil || isvc.Status.Rollout.LastRun.Outcome != v1beta1.RolloutRunSuperseded {
					t.Fatalf("pass after the repin = %+v, want the retarget", out)
				}
			},
		},
		{
			name: "spec.planEdit", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: stillPinned,
		},
		{
			name: "ir.stale", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				stale := divergedIR(oldRev, newRev)
				stale.Status.ObservedGeneration = 0
				return []runtime.Object{stale}
			},
			after: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
				if out.RequeueAfter != shortRequeue || out.StateChanged {
					t.Fatalf("pass after the repin = %+v, want the ten-second wait", out)
				}
			},
		},
		{
			name: "ir.missing", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object { return nil },
			after: stillPinned,
		},
		{
			name: "ir.converged", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				return []runtime.Object{settledIR(newRev)}
			},
			after: closes(v1beta1.RolloutRunCompleted),
		},
		{
			name: "ir.straggling", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				return []runtime.Object{stragglingIR(newRev)}
			},
			after: stillPinned,
		},
		{
			name: "canary.rolledBack", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, rejectedRecord(t))
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: closes(v1beta1.RolloutRunRolledBack),
		},
		{
			name: "canary.failed", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				cs := midLadderRecord(t)
				cs.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureCapacityTimeout}
				setEngineUnit(isvc, v1beta1.RolloutPhaseFailed, cs)
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: stillPinned,
		},
		{
			name: "canary.parked", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				cs := rejectedRecord(t)
				cs.Failed = &v1beta1.CanaryFailure{Reason: v1beta1.CanaryFailureStableRevisionMissing}
				setEngineUnit(isvc, v1beta1.RolloutPhaseFailed, cs)
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: stillPinned,
		},
		{
			name: "canary.resumed", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				setEngineUnit(isvc, v1beta1.RolloutPhasePending, midLadderRecord(t))
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: stillPinned,
		},
		{
			name: "coord.staged",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
				return []runtime.Object{stagedIR()}
			},
			after: closes(v1beta1.RolloutRunCompleted),
		},
		{
			name: "coord.settled",
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				setCoordinationPhase(isvc, v1beta1.CoordinationPhaseIdle)
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: stillPinned,
		},
		{
			name: "verb.rollback", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				annotate(isvc, constants.RolloutRollbackAnnotation, "true")
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: func(t *testing.T, isvc *v1beta1.InferenceService, out Outcome) {
				stillPinned(t, isvc, out)
				if isvc.Annotations[constants.RolloutRollbackAnnotation] != "true" {
					t.Fatal("the run layer consumed the rollback verb")
				}
			},
		},
		{
			name: "ctrl.resync", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				return []runtime.Object{divergedIR(oldRev, newRev)}
			},
			after: stillPinned,
		},
		{
			// The engine leaves the mode with the plan reread written in the same
			// pass: the verb is read first and the plan replaced with the
			// decoder group that took the engine's place; the next pass
			// reads the engine as departed and closes the run.
			name: "spec.modeSwitch", canary: true,
			apply: func(t *testing.T, isvc *v1beta1.InferenceService) []runtime.Object {
				isvc.Spec.Rollout.Groups = []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, Canary: canaryBody(25, 100)}}
				return []runtime.Object{divergedIR(oldRev, newRev), settledDecoderIR(decoderCurrentRev)}
			},
			modes: modesWith(v1beta1.EngineComponent),
			after: closes(v1beta1.RolloutRunSuperseded),
		},
	}
	for _, s := range stories {
		t.Run(s.name, func(t *testing.T) {
			var isvc *v1beta1.InferenceService
			if s.canary {
				isvc, _ = openInlineCanary(t)
				isvc.Spec.Rollout.Groups[0].Canary = canaryBody(25, 100)
			} else {
				isvc = isvcFixture(inlineBlueGreen())
				pass(t, isvc, divergedIR(oldRev, newRev))
				isvc.Spec.Rollout.Groups[0] = v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, RollingUpdate: &v1beta1.GroupRollingUpdate{}}
			}
			run := requirePinned(t, isvc)
			id, pinnedAt, oldDigest := run.RunID, run.PinnedAt, run.Plan.Groups[0].PortableDigest
			objects := s.apply(t, isvc)
			annotate(isvc, constants.RolloutRepinAnnotation, "now")

			out := passAt(t, isvc, time.Unix(2000, 0), objects...)
			if !out.StateChanged || out.Opened || out.Parked || out.RequeueAfter != shortRequeue {
				t.Fatalf("repin pass = %+v, want the applied repin as the only boundary", out)
			}
			if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
				t.Fatal("the verb was not consumed")
			}
			run = requireSameRun(t, isvc, id)
			if !run.PinnedAt.After(pinnedAt.Time) || run.Plan.Groups[0].PortableDigest == oldDigest {
				t.Fatalf("run = %+v, want the plan replaced with PinnedAt advanced", run)
			}
			if isvc.Status.Rollout.LastRun != nil {
				t.Fatalf("the repin pass closed or retargeted the run: %+v", isvc.Status.Rollout.LastRun)
			}
			after, _ := passWith(t, isvc, func(in *Inputs) {
				in.Now = time.Unix(3000, 0)
				in.ComponentDeploymentModes = s.modes
			}, objects...)
			s.after(t, isvc, after)
		})
	}
}

// A repin whose fresh render equals the pinned digests is pure cleanup: the
// annotation is removed, nothing is re-stamped and no state change is
// claimed; the next pass has nothing left to read.
//
// Cells: run/RepinPending/verb.repin[unchanged]/before, run/RepinPending/verb.repin[unchanged]/after@T-repin-noop
func TestAnUnchangedRepinIsPureCleanup(t *testing.T) {
	isvc, ir := openInlineCanary(t)
	before := isvc.Status.DeepCopy()
	annotate(isvc, constants.RolloutRepinAnnotation, "now")
	out, events := passWith(t, isvc, func(in *Inputs) { in.Now = time.Unix(2000, 0) }, ir)
	if out.StateChanged || out.Opened || len(events) != 0 {
		t.Fatalf("outcome = %+v events = %v, want no state change claimed", out, events)
	}
	if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
		t.Fatal("the cleanup left the annotation")
	}
	if !reflect.DeepEqual(before.Rollout.ActiveRun, isvc.Status.Rollout.ActiveRun) {
		t.Fatalf("the cleanup re-stamped the pin:\nbefore %+v\nafter  %+v", before.Rollout.ActiveRun, isvc.Status.Rollout.ActiveRun)
	}
	if out, events := passWith(t, isvc, nil, ir); out.StateChanged || len(events) != 0 {
		t.Fatalf("the pass after the cleanup = %+v events = %v, want nothing", out, events)
	}
}

// A repin whose source does not render, or whose expected digest is not
// the fresh render's, is refused with a RolloutRepinRejected event: the pin
// is unchanged, no state change is claimed and the annotation is removed so
// a rejected repin never retries; the next pass has nothing left to read
// and reports the drift as usual.
//
// Cells: run/RepinPending/verb.repin[unrenderable]/before, run/RepinPending/verb.repin[unrenderable]/after@T-repin-unrenderable, run/RepinPending/verb.repin[mismatched]/after@T-repin-reject, run/RepinPending/policy.unresolved[notFound]/before
func TestARefusedRepinIsConsumedWithoutTouchingThePin(t *testing.T) {
	refusals := map[string]func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object){
		"unrenderable": func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
			isvc, ir := openInlineCanary(t)
			isvc.Spec.Rollout.Groups[0] = refCanary(policyName)
			return isvc, []runtime.Object{ir}
		},
		"policy.unresolved": func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
			isvc, ir := openRefCanary(t, false)
			return isvc, []runtime.Object{ir}
		},
		"mismatched": func(t *testing.T) (*v1beta1.InferenceService, []runtime.Object) {
			isvc, ir := openInlineCanary(t)
			isvc.Spec.Rollout.Groups[0].Canary = canaryBody(25, 100)
			return isvc, []runtime.Object{ir}
		},
	}
	for name, setup := range refusals {
		t.Run(name, func(t *testing.T) {
			isvc, objects := setup(t)
			before := isvc.Status.Rollout.ActiveRun.DeepCopy()
			value := "now"
			if name == "mismatched" {
				value = "rp1:stale"
			}
			annotate(isvc, constants.RolloutRepinAnnotation, value)
			out, events := passWith(t, isvc, func(in *Inputs) { in.Now = time.Unix(2000, 0) }, objects...)
			if out.StateChanged || out.Opened || out.Parked {
				t.Fatalf("outcome = %+v, want the refusal to claim no state change", out)
			}
			if !hasEvent(events, EventRepinRejected) {
				t.Fatalf("events = %v, want %s", events, EventRepinRejected)
			}
			if _, still := isvc.Annotations[constants.RolloutRepinAnnotation]; still {
				t.Fatal("the refusal left the annotation")
			}
			if !reflect.DeepEqual(before, isvc.Status.Rollout.ActiveRun) {
				t.Fatalf("the refusal touched the pin:\nbefore %+v\nafter  %+v", before, isvc.Status.Rollout.ActiveRun)
			}
			out, events = passWith(t, isvc, nil, objects...)
			if out.StateChanged || out.Parked || hasEvent(events, EventRepinRejected) {
				t.Fatalf("the pass after the refusal = %+v events = %v, want the run on its pin with drift", out, events)
			}
			requireDrift(t, isvc, corev1.ConditionTrue, driftCondition(isvc).Reason)
		})
	}
}

// A repin with no spec group left renders the empty plan and closes the run
// Superseded in the pass that reads it: the annotation is removed, the plan
// conditions read NoActiveRun and InSync, and the passes after find nothing
// open and open nothing, since nothing is declared.
//
// Cells: run/RepinPending/verb.repin[emptyPlan]/before, run/RepinPending/verb.repin[emptyPlan]/after@T-repin-close
func TestARepinToTheEmptyPlanClosesTheRun(t *testing.T) {
	isvc, ir := openInlineCanary(t)
	isvc.Spec.Rollout = nil
	annotate(isvc, constants.RolloutRepinAnnotation, "now")
	out, events := passWith(t, isvc, nil, ir)
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the run closed by the repin", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("lastRun = %+v, want the Superseded close", last)
	}
	if !hasEvent(events, "closed by repin to an empty plan") {
		t.Fatalf("events = %v, want the close named after the repin", events)
	}
	if _, ok := isvc.Annotations[constants.RolloutRepinAnnotation]; ok {
		t.Fatal("the repin annotation was not removed with the close")
	}
	requireNoRun(t, isvc, v1beta1.RolloutPlanReasonNoRun)
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
	for i := 0; i < 2; i++ {
		if out := pass(t, isvc, ir); !emptyOutcome(out) || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("pass %d after the close = %+v active=%v, want nothing: no group is declared", i, out, v1beta1.RolloutRunActive(isvc))
		}
	}
}

// A reference that resolves again, with a new body, is what the next pass
// renders and pins when the annotation names now or that render's digest.
//
// Cells: run/RepinPending/policy.resolved/before
func TestARepinPinsTheBodyThatResolvesAgain(t *testing.T) {
	isvc, ir := openRefCanary(t, false)
	id := isvc.Status.Rollout.ActiveRun.RunID
	pass(t, isvc, ir) // the reference is gone: drift, no park
	requireDrift(t, isvc, corev1.ConditionTrue, v1beta1.RolloutPlanDriftReasonPolicyNewerThanRun)
	annotate(isvc, constants.RolloutRepinAnnotation, "now")
	out := pass(t, isvc, ir, canaryPolicy(policyName, 50, 100))
	if !out.StateChanged {
		t.Fatalf("outcome = %+v, want the repin applied", out)
	}
	run := requireSameRun(t, isvc, id)
	if run.Plan.Groups[0].Group.Canary.Steps[0].Traffic != 50 {
		t.Fatalf("pinned body = %+v, want the body that resolved again", run.Plan.Groups[0].Group.Canary)
	}
	requireDrift(t, isvc, corev1.ConditionFalse, v1beta1.RolloutPlanDriftReasonInSync)
}

// twoCanaryUnits is a router unit and an engine unit, each its own canary
// group with the given step lists, declared Concurrent.
func twoCanaryUnits(router, engine *v1beta1.GroupCanary) *v1beta1.InferenceService {
	one := 1
	ordering := v1beta1.RolloutGroupOrderingConcurrent
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "ns"},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}},
			Router: &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}},
			Rollout: &v1beta1.RolloutSpec{
				GroupOrdering: &ordering,
				Groups: []v1beta1.RolloutGroup{
					{Components: []v1beta1.ComponentType{v1beta1.RouterComponent}, Canary: router},
					{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: engine},
				},
			},
		},
	}
}

// setUnitRecord writes a unit's record and its primary's phase.
func setUnitRecord(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, phase v1beta1.RolloutPhase, cs *v1beta1.CanaryStatus) {
	if isvc.Status.Components == nil {
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	status := isvc.Status.Components[c]
	status.RolloutPhase = phase
	status.Canary = cs
	isvc.Status.Components[c] = status
}

// A plan verb clamps every canary unit against the list that unit ran
// under. Two units holding records whose lists shrink to a single 100
// percent step are both held before the raise; a router sitting the run out
// under a two-step list does not make an engine at the third step of its
// four-step list read as finished.
//
// Cells: run/RepinPending/verb.repin[matching]/before
func TestAPlanReloadClampsEachCanaryUnitAgainstItsOwnList(t *testing.T) {
	router, engine := v1beta1.RouterComponent, v1beta1.EngineComponent
	type want struct {
		step int32
		hold bool
	}
	for _, tc := range []struct {
		name       string
		routerIR   *v1beta1.InferenceReplica
		router     *v1beta1.CanaryStatus
		editRouter *v1beta1.GroupCanary
		editEngine *v1beta1.GroupCanary
		engine     v1beta1.CanaryStatus
		wantRouter *want
		wantEngine want
	}{
		{
			name:       "two units with records are each held before their own raise",
			routerIR:   namedIR("llm-a-router", routerStableRev, routerNewRev),
			router:     &v1beta1.CanaryStatus{CurrentStep: 0, ObservedTrafficWeight: 50},
			editRouter: canaryBody(100),
			editEngine: canaryBody(10, 100),
			engine:     v1beta1.CanaryStatus{CurrentStep: 1, ObservedTrafficWeight: 30},
			wantRouter: &want{step: 0, hold: true},
			wantEngine: want{step: 1, hold: true},
		},
		{
			name:       "a router sitting the run out leaves the engine's third step where it is",
			routerIR:   namedIR("llm-a-router", routerStableRev, routerStableRev),
			editRouter: canaryBody(20, 100),
			editEngine: canaryBody(10, 30, 60, 100),
			engine:     v1beta1.CanaryStatus{CurrentStep: 2, ObservedTrafficWeight: 60},
			wantEngine: want{step: 2, hold: false},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := twoCanaryUnits(canaryBody(50, 100), canaryBody(10, 30, 60, 100))
			engineIR := namedIR("llm-a-engine", engineStableRev, engineNewRev)
			if out := pass(t, isvc, tc.routerIR, engineIR); !out.Opened {
				t.Fatalf("fixture: %+v, want an open", out)
			}
			if tc.router != nil {
				tc.router.CanaryRevisionHash, tc.router.StableRevisionHash = hashOf(t, routerNewRev), hashOf(t, routerStableRev)
				setUnitRecord(isvc, router, v1beta1.RolloutPhasePaused, tc.router)
			}
			cs := tc.engine
			cs.CanaryRevisionHash, cs.StableRevisionHash = hashOf(t, engineNewRev), hashOf(t, engineStableRev)
			setUnitRecord(isvc, engine, v1beta1.RolloutPhasePaused, &cs)
			isvc.Spec.Rollout.Groups[0].Canary, isvc.Spec.Rollout.Groups[1].Canary = tc.editRouter, tc.editEngine
			annotate(isvc, constants.RolloutRepinAnnotation, "now")
			if out := pass(t, isvc, tc.routerIR, engineIR); !out.StateChanged {
				t.Fatalf("the plan verb must apply: %+v", out)
			}
			got := rollout.CanaryStatusFor(&isvc.Status, engine)
			if got.CurrentStep != tc.wantEngine.step || got.PreStepHold != tc.wantEngine.hold {
				t.Errorf("engine step %d hold %v, want step %d hold %v", got.CurrentStep, got.PreStepHold, tc.wantEngine.step, tc.wantEngine.hold)
			}
			if tc.wantRouter != nil {
				got := rollout.CanaryStatusFor(&isvc.Status, router)
				if got.CurrentStep != tc.wantRouter.step || got.PreStepHold != tc.wantRouter.hold {
					t.Errorf("router step %d hold %v, want step %d hold %v", got.CurrentStep, got.PreStepHold, tc.wantRouter.step, tc.wantRouter.hold)
				}
			}
		})
	}
}
