package rollout

import (
	"encoding/json"
	"sort"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/rolloutpolicy"
)

// A canary group owns every one of its members, whether the spec declares it
// inline or by policyRef, or the pinned plan alone still carries it; a
// blueGreen group owns none.
func TestCanaryOwnedComponentsCoverEveryMember(t *testing.T) {
	isvc := &v1beta1.InferenceService{}
	if got := CanaryOwnedComponents(isvc); len(got) != 0 {
		t.Fatalf("no rollout block owns nothing, got %v", got)
	}

	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
		{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 100}}},
		},
		{
			Components: []v1beta1.ComponentType{v1beta1.RouterComponent},
			BlueGreen:  &v1beta1.GroupBlueGreen{},
		},
	}}
	got := CanaryOwnedComponents(isvc)
	for _, c := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		if _, ok := got[c]; !ok {
			t.Fatalf("%s is a member of the declared canary group, got %v", c, got)
		}
	}
	if _, ok := got[v1beta1.RouterComponent]; ok {
		t.Fatalf("a blueGreen member is not canary-owned, got %v", got)
	}

	// A policyRef canary group has no inline ladder yet still governs its
	// members.
	isvc.Spec.Rollout.Groups[0] = v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "p", Progression: v1beta1.RolloutProgressionCanary},
	}
	if got := CanaryOwnedComponents(isvc); len(got) != 2 {
		t.Fatalf("a policyRef canary group owns its members, got %v", got)
	}

	// The spec no longer carries the group; the open run still pins it.
	pinned := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.EngineComponent},
		Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 100}}},
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: pinned}}},
	}}
	got = CanaryOwnedComponents(isvc)
	if _, ok := got[v1beta1.RouterComponent]; !ok || len(got) != 2 {
		t.Fatalf("a pinned canary group owns its members for the life of the run, got %v", got)
	}
}

// Inline and referenced canary policies produce the same effective rollout.

// A canary declared inline and the same canary supplied through a policy
// reference are one plan to every reader of the effective view, whether no
// run has opened, a run is open, or the last run closed.

// viewForm is one declaration of the same canary body: the inline group, or
// a group whose only progression is a reference to policy.
type viewForm struct {
	name   string
	isvc   *v1beta1.InferenceService
	policy *v1beta1.RolloutPolicy
}

func viewForms() []viewForm {
	inline := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns"},
		Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary:     &v1beta1.GroupCanary{Steps: viewSteps()},
		}}}},
	}
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-policy", Namespace: "ns", Generation: 3},
		Spec:       v1beta1.RolloutPolicySpec{Canary: &v1beta1.GroupCanary{Steps: viewSteps()}},
	}
	referenced := inline.DeepCopy()
	referenced.Spec.Rollout.Groups[0].Canary = nil
	referenced.Spec.Rollout.Groups[0].PolicyRef = &v1beta1.RolloutPolicyRef{Name: policy.Name, Progression: v1beta1.RolloutProgressionCanary}
	return []viewForm{{name: "inline", isvc: inline}, {name: "referenced", isvc: referenced, policy: policy}}
}

// composedGroup is the group a run pins for the form: the inline body, or
// the referenced policy's body composed onto the group.
func composedGroup(t *testing.T, f viewForm) v1beta1.RolloutGroup {
	t.Helper()
	var spec *v1beta1.RolloutPolicySpec
	if f.policy != nil {
		spec = &f.policy.Spec
	}
	composed, err := rolloutpolicy.ComposeGroup(&f.isvc.Spec.Rollout.Groups[0], spec)
	if err != nil {
		t.Fatal(err)
	}
	return composed
}

func servingStatus() *v1beta1.CanaryStatus {
	return &v1beta1.CanaryStatus{TargetID: "t1", CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50}
}

// viewPhases shape the ISVC into each phase of a run's life.
var viewPhases = []struct {
	name  string
	apply func(t *testing.T, f viewForm)
}{
	{"no run", func(t *testing.T, f viewForm) {
		SetCanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent, servingStatus())
	}},
	{"open run", func(t *testing.T, f viewForm) {
		SetCanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent, servingStatus())
		source := v1beta1.RolloutPlanSourceInline
		if f.policy != nil {
			source = v1beta1.RolloutPlanSourcePolicy
		}
		f.isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1",
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
			},
			Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: source, Group: composedGroup(t, f)}}},
		}}
	}},
	{"closed after rollback", func(t *testing.T, f viewForm) {
		cs := servingStatus()
		cs.RolledBackRevisionHash = "new"
		SetCanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent, cs)
		f.isvc.Status.Components[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{
			RolloutPhase: v1beta1.RolloutPhaseRolledBack, Canary: cs,
		}
		f.isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
			Outcome: v1beta1.RolloutRunRolledBack,
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
			},
		}}
	}},
}

// viewReading is everything the executors read off the effective view.
type viewReading struct {
	Groups    int
	GroupFor  *v1beta1.RolloutGroup
	First     *v1beta1.RolloutGroup
	Status    *v1beta1.CanaryStatus
	Effective *v1beta1.RolloutSpec
	Owned     []string
}

func readView(t *testing.T, isvc *v1beta1.InferenceService, policies Policies) string {
	t.Helper()
	var owned []string
	for c := range CanaryOwnedComponents(isvc) {
		owned = append(owned, string(c))
	}
	sort.Strings(owned)
	raw, err := json.MarshalIndent(viewReading{
		Groups:    len(CanaryGroups(isvc, policies)),
		GroupFor:  CanaryGroupFor(isvc, policies, v1beta1.EngineComponent),
		First:     CanaryGroup(isvc, policies),
		Status:    GroupCanaryStatusFor(isvc, policies, v1beta1.EngineComponent),
		Effective: Effective(isvc, policies),
		Owned:     owned,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestEffectiveView_ReferencedCanaryReadsLikeInline(t *testing.T) {
	for _, phase := range viewPhases {
		t.Run(phase.name, func(t *testing.T) {
			readings := map[string]string{}
			for _, f := range viewForms() {
				phase.apply(t, f)
				readings[f.name] = readView(t, f.isvc, PoliciesOf(f.isvc.Namespace, f.policy))
			}
			if readings["inline"] != readings["referenced"] {
				t.Fatalf("the referenced canary reads differently from its inline twin\ninline:\n%s\nreferenced:\n%s", readings["inline"], readings["referenced"])
			}
			// The comparison is not vacuous: the inline form carries the ladder.
			if g := CanaryGroupFor(viewForms()[0].isvc, Policies{}, v1beta1.EngineComponent); g == nil || g.Canary == nil {
				t.Fatal("the inline twin must read as a canary group")
			}
		})
	}
}

// Coordination reads the rule and the component group from the service.

// recordedPairAndRouter is a service with an open run that recorded the two
// groups the spec declares: a rolling engine-and-decoder pair under a ratio
// rule at tolerance 5, and a router canary.
func recordedPairAndRouter() *v1beta1.InferenceService {
	pair := v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
		MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(5))},
	}
	router := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent},
		Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Traffic: 100}}},
	}
	isvc := &v1beta1.InferenceService{}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{*pair.DeepCopy(), *router.DeepCopy()}}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{Plan: v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{
		{Source: v1beta1.RolloutPlanSourceInline, Group: *pair.DeepCopy()},
		{Source: v1beta1.RolloutPlanSourceInline, Group: *router.DeepCopy()},
	}}}}
	return isvc
}

// coordinationViewCase is one edit of recordedPairAndRouter and what the
// coordination view must read after it.
type coordinationViewCase struct {
	name  string
	edit  func(isvc *v1beta1.InferenceService)
	check func(t *testing.T, view *v1beta1.RolloutSpec, isvc *v1beta1.InferenceService)
}

var coordinationViewCases = []coordinationViewCase{
	{name: "no run open: the live view",
		edit: func(isvc *v1beta1.InferenceService) { isvc.Status.Rollout = nil },
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if len(view.Groups) != 2 || view.Groups[0].MaintainRatio == nil || *view.Groups[0].MaintainRatio.Tolerance != 5 {
				t.Fatalf("view = %+v, want the spec as declared", view.Groups)
			}
		}},
	{name: "the tolerance raised",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups[0].MaintainRatio.Tolerance = ptr.To(int32(20))
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, isvc *v1beta1.InferenceService) {
			if got := view.Groups[0].MaintainRatio.Tolerance; got == nil || *got != 20 {
				t.Fatalf("the view reads tolerance %v, want 20 from the spec", got)
			}
			if got := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.MaintainRatio.Tolerance; *got != 5 {
				t.Fatalf("the recorded plan moved to %d", *got)
			}
			if plan := Effective(isvc, Policies{}); *plan.Groups[0].MaintainRatio.Tolerance != 5 {
				t.Fatal("the executors' view must keep the recorded tolerance")
			}
		}},
	{name: "the group's budget lowered",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups[0].RollingUpdate.MaxUnavailable = ptr.To(intstr.FromString("5%"))
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, isvc *v1beta1.InferenceService) {
			if got := view.Groups[0].RollingUpdate.MaxUnavailable; got == nil || got.String() != "5%" {
				t.Fatalf("the view reads maxUnavailable %v, want 5%% from the spec", got)
			}
			if got := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.RollingUpdate.MaxUnavailable; got != nil {
				t.Fatalf("the recorded plan moved to %v", got)
			}
		}},
	{name: "the progression changed to blue-green",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups[0].RollingUpdate = nil
			isvc.Spec.Rollout.Groups[0].BlueGreen = &v1beta1.GroupBlueGreen{}
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if view.Groups[0].RollingUpdate == nil || view.Groups[0].BlueGreen != nil {
				t.Fatalf("a progression change waits for the next run; the view reads %+v", view.Groups[0])
			}
		}},
	{name: "the rule removed",
		edit: func(isvc *v1beta1.InferenceService) { isvc.Spec.Rollout.Groups[0].MaintainRatio = nil },
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if view.Groups[0].MaintainRatio != nil {
				t.Fatalf("the view keeps a rule the spec no longer names: %+v", view.Groups[0].MaintainRatio)
			}
		}},
	{name: "the members reordered",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.DecoderComponent, v1beta1.EngineComponent}
			isvc.Spec.Rollout.Groups[0].MaintainRatio.Tolerance = ptr.To(int32(20))
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if got := view.Groups[0].MaintainRatio.Tolerance; got == nil || *got != 20 {
				t.Fatalf("a group is found by its members in any order; the view reads %v", got)
			}
		}},
	{name: "the decoder removed from the group",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
			isvc.Spec.Rollout.Groups[0].MaintainRatio.Tolerance = ptr.To(int32(20))
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if got := view.Groups[0].Components; len(got) != 2 || got[0] != v1beta1.EngineComponent || got[1] != v1beta1.DecoderComponent {
				t.Fatalf("the recorded group keeps the members it recorded; the view reads %v", got)
			}
			if got := view.Groups[0].MaintainRatio.Tolerance; got == nil || *got != 20 {
				t.Fatalf("the rule is read from the spec group that still lists a recorded member; the view reads %v", got)
			}
		}},
	{name: "the router moved into the pair's group",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups = isvc.Spec.Rollout.Groups[:1]
			isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent}
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if len(view.Groups) != 2 || len(view.Groups[0].Components) != 2 || view.Groups[1].Canary == nil {
				t.Fatalf("the recorded pair keeps its two members and the recorded canary group stays; the view reads %+v", view.Groups)
			}
		}},
	{name: "the pair's group replaced by one over the engine and the router",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout.Groups = []v1beta1.RolloutGroup{{
				Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent},
				RollingUpdate: &v1beta1.GroupRollingUpdate{},
				MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(20))},
			}}
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if got := view.Groups[0].Components; len(got) != 2 || got[0] != v1beta1.EngineComponent || got[1] != v1beta1.DecoderComponent {
				t.Fatalf("a spec group sharing one recorded member is the same group; the view keeps the recorded members, got %v", got)
			}
			if got := view.Groups[0].MaintainRatio.Tolerance; got == nil || *got != 20 {
				t.Fatalf("that group's rule is read from the spec; the view reads %v", got)
			}
		}},
	{name: "the pair's group removed",
		edit: func(isvc *v1beta1.InferenceService) { isvc.Spec.Rollout.Groups = isvc.Spec.Rollout.Groups[1:] },
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if len(view.Groups) != 2 {
				t.Fatalf("the removed group keeps its place so the groups after it keep their names; got %d groups", len(view.Groups))
			}
			if len(view.Groups[0].Components) != 0 {
				t.Fatalf("the removed group must be handed over with no members; got %v", view.Groups[0].Components)
			}
			if view.Groups[1].Canary == nil || len(view.Groups[1].Components) != 1 {
				t.Fatalf("the canary group stays as recorded; got %+v", view.Groups[1])
			}
		}},
	{name: "the canary group removed",
		edit: func(isvc *v1beta1.InferenceService) { isvc.Spec.Rollout.Groups = isvc.Spec.Rollout.Groups[:1] },
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if len(view.Groups) != 2 || view.Groups[1].Canary == nil || len(view.Groups[1].Components) != 1 {
				t.Fatalf("a canary group stays as recorded until the run closes; got %+v", view.Groups)
			}
		}},
	{name: "the whole rollout block removed",
		edit: func(isvc *v1beta1.InferenceService) { isvc.Spec.Rollout = nil },
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if len(view.Groups) != 2 || len(view.Groups[0].Components) != 0 || view.Groups[1].Canary == nil {
				t.Fatalf("with no rollout block the pair's group is handed over empty and the canary stays; got %+v", view.Groups)
			}
		}},
	{name: "a group added beside the recorded ones waits for the next run",
		edit: func(isvc *v1beta1.InferenceService) {
			isvc.Status.Rollout.ActiveRun.Plan.Groups = isvc.Status.Rollout.ActiveRun.Plan.Groups[1:]
		},
		check: func(t *testing.T, view *v1beta1.RolloutSpec, _ *v1beta1.InferenceService) {
			if len(view.Groups) != 1 || view.Groups[0].Canary == nil {
				t.Fatalf("a group the run did not record is not read until the next run; got %+v", view.Groups)
			}
		}},
}

// While a run is open the coordination view is the recorded plan with the
// ratio rule and the group's presence read from the spec as it is now: a
// raised tolerance and a removed rule reach the view at once, a group the
// spec no longer declares is handed over with no members and keeps its
// place, and a canary group stays as recorded whatever the spec says.
func TestEffectiveCoordinationReadsTheRuleAndTheGroupFromTheSpec(t *testing.T) {
	for _, tc := range coordinationViewCases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := recordedPairAndRouter()
			tc.edit(isvc)
			tc.check(t, EffectiveCoordination(isvc, Policies{}), isvc)
		})
	}
}
