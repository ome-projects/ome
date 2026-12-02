package canary

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	"knative.dev/pkg/apis"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary/analysis"
	"sigs.k8s.io/ome/pkg/rollout"
)

// A unit held with no run says why the run layer cannot take it over. The
// unit serves its first step under the manual pause when its run is lost;
// the run layer holds the plan because the inline body names a metric
// provider the cluster does not bind (RolloutPlanReady False,
// ProviderUnbound). The hold's event names that reason and the message, so
// the operator learns what to fix, and says that a rollback still applies
// under the hold while a promote waits for the plan. The unit itself holds
// as before: Serving at step 0, the split as written.
func TestReconcile_RunLostUnderAPlanThatDoesNotComposeNamesThePlanError(t *testing.T) {
	isvc, in := fixtureServingManual(t)
	in.RunActive = false
	isvc.Status.SetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition), &apis.Condition{
		Type:    apis.ConditionType(v1beta1.RolloutPlanReadyCondition),
		Status:  corev1.ConditionFalse,
		Reason:  v1beta1.RolloutPlanReasonProviderUnbound,
		Message: "groups[0]: metric provider \"unbound\" is not bound in this cluster",
	})
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec

	res := mustReconcile(t, isvc, in)
	if !res.Active || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhasePaused {
		t.Fatalf("the unit must hold where it is: %+v phase=%s", res, isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
	event := strings.Join(drainEvents(rec), "\n")
	for _, want := range []string{EventReasonCanaryRunLost, "ProviderUnbound", "not bound in this cluster", "promote", "rollback"} {
		if !strings.Contains(event, want) {
			t.Fatalf("the hold's event must name %q, got %q", want, event)
		}
	}
}

// A unit held with no run while the plan composes names no plan error: the
// run layer takes the record over on its next pass.
func TestReconcile_RunLostUnderAPlanThatComposesNamesNoPlanError(t *testing.T) {
	isvc, in := fixtureServingManual(t)
	in.RunActive = false
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	mustReconcile(t, isvc, in)
	event := strings.Join(drainEvents(rec), "\n")
	if !strings.Contains(event, EventReasonCanaryRunLost) || strings.Contains(event, "does not compose") {
		t.Fatalf("the hold's event must not name a plan error while the plan composes, got %q", event)
	}
}

func TestReconcile_AdoptedRunHoldsTheStepWithoutWarning(t *testing.T) {
	isvc, in := fixtureServingManual(t)
	in.AdoptedRun = true
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	rec := record.NewFakeRecorder(8)
	in.Recorder = rec
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs == nil || cs.CurrentStep != 0 {
		t.Fatalf("the adopted run must resume at step 0, got %+v", cs)
	}
	if !res.Active || isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhasePaused {
		t.Fatalf("the unit must hold where it is: %+v phase=%s", res, isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
	if event := strings.Join(drainEvents(rec), "\n"); strings.Contains(event, EventReasonCanaryRunLost) {
		t.Fatalf("the adopting pass must warn about nothing, got %q", event)
	}
	in.AdoptedRun = false
	mustReconcile(t, isvc, in)
	if got := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CurrentStep; got != 1 {
		t.Fatalf("the pending promotion moved to step %d on the next pass, want 1", got)
	}
}

func TestDispatchRecoveredRunNeedsBothServingPartners(t *testing.T) {
	f := newPDCanary(t, "paired-service", true)
	f.dispatch("both versions serve")
	if got := revisionPercent(f.isvc, v1beta1.EngineComponent, "engnew"); got != 50 {
		t.Fatalf("new engine receives %d percent before the decoder loss, want 50", got)
	}
	pod := canaryPod(f.ns, f.name, "decoder", "decnew", f.name+"-decoder-1")
	if err := f.c.Delete(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	f.deps.Adopted = true
	f.dispatch("recover the run with no new decoder")
	for _, side := range []struct {
		component v1beta1.ComponentType
		stable    string
	}{{v1beta1.EngineComponent, "engold"}, {v1beta1.DecoderComponent, "decold"}} {
		if got := revisionPercent(f.isvc, side.component, side.stable); got != 100 {
			t.Errorf("stable %s receives %d percent with no new decoder, want 100", side.component, got)
		}
	}
}

func TestRecoveredRunChecksTheCurrentStep(t *testing.T) {
	t.Run("a passing sample remains available on the next pass", func(t *testing.T) {
		service, in := fixtureServingAnalysis(t)
		in.Now = in.Now.Add(time.Hour)
		withSampler(analysis.Pass)(&in)
		in.AdoptedRun = true
		mustReconcile(t, service, in)
		cs := rollout.CanaryStatusFor(&service.Status, v1beta1.EngineComponent)
		if cs.CurrentStep != 0 {
			t.Fatalf("the new run opened at step %d, want 0", cs.CurrentStep)
		}
		in.AdoptedRun = false
		mustReconcile(t, service, in)
		if cs.CurrentStep != 1 {
			t.Fatalf("the available sample kept the rollout at step %d, want 1", cs.CurrentStep)
		}
	})
	t.Run("a failing sample can start a rollback", func(t *testing.T) {
		service, in := fixtureServingAnalysis(t)
		evSampleAtLimit(service, &in)
		in.AdoptedRun = true
		result := mustReconcile(t, service, in)
		if !result.RolledBack {
			t.Fatal("the failed check must start rollback while OME restores the run")
		}
	})
}
